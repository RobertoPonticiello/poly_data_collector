#!/usr/bin/env python3
"""
Polymarket BTC 1h "above strike" tick collector for backtesting.

Differences vs the 5m/15m Up/Down collectors:
- Polymarket does NOT have a deterministic "Up or Down 1h" market. Instead,
  each hour they list ~10-12 binary markets of the form
  `bitcoin-above-<STRIKE>-on-<MONTH>-<DAY>-<YEAR>-<HOUR><AMPM>-et`
  e.g. `bitcoin-above-76400-on-may-25-2026-1pm-et`.
  Strikes are spaced every $400 around the spot price at the start of the hour.
- We discover ALL the active markets for the current hour (typically 10-12),
  subscribe to all their CLOB token IDs in a single WebSocket subscription,
  and write one JSONL row per CLOB event (tagged with `market_slug` + `strike`).
- BTC price ticks (Chainlink / Coinbase / Bybit / synth) are written ONCE
  per tick with `market_slug=null` — they're global and shared by all
  concurrent strike markets.

Same exit/restart strategy as the 5m/15m collectors: a hard exit on the
hour boundary (or on watchdog timeout) lets the external wrapper restart
us cleanly. Inside the hour we don't try to handle new strike markets
appearing mid-hour (rare; restart catches it on the next boundary).

Run
---
    python polymarket_btc60m_collector.py --out ./data/60m --hours 24
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import os
import re
import signal
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional
from zoneinfo import ZoneInfo

import aiohttp
import websockets
from websockets.exceptions import ConnectionClosed

# ---------------------------------------------------------------------------
# Endpoints / constants
# ---------------------------------------------------------------------------

RTDS_WS_URL = "wss://ws-live-data.polymarket.com"
CLOB_MARKET_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
GAMMA_API = "https://gamma-api.polymarket.com"
COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"
COINBASE_WS_IDLE_TIMEOUT = 45.0
BYBIT_WS_URL = "wss://stream.bybit.com/v5/public/spot"
BYBIT_WS_IDLE_TIMEOUT = 45.0

WINDOW_SECONDS = 3600  # 1 hour
ET = ZoneInfo("America/New_York")

# Slug pattern for hourly "above strike" markets:
#   bitcoin-above-<STRIKE>-on-<MONTH>-<DAY>-<YEAR>-<HOUR><AMPM>-et
# Built from the current ET hour. Used as a regex to filter Gamma's
# /markets list for the current hour.
SLUG_RE = re.compile(
    r"^bitcoin-above-(\d+)-on-([a-z]+)-(\d{1,2})-(\d{4})-(\d{1,2})(am|pm)-et$"
)

MARKET_DISCOVERY_INTERVAL = 10.0
WINDOW_GRACE_SECONDS = 5.0
RTDS_PING_INTERVAL = 5.0
CLOB_PING_INTERVAL = 10.0
RECONNECT_BACKOFF_INITIAL = 1.0
RECONNECT_BACKOFF_MAX = 30.0
WS_IDLE_TIMEOUT = 15.0
WATCHDOG_TIMEOUT = 30.0
WATCHDOG_CHECK_INTERVAL = 5.0


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("btc60m")


# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------


@dataclass
class OrderbookSide:
    levels: dict[float, float] = field(default_factory=dict)

    def best(self, reverse: bool) -> Optional[float]:
        prices = [p for p, s in self.levels.items() if s > 0]
        if not prices:
            return None
        return max(prices) if reverse else min(prices)


@dataclass
class Book:
    bids: OrderbookSide = field(default_factory=OrderbookSide)
    asks: OrderbookSide = field(default_factory=OrderbookSide)
    last_trade_price: Optional[float] = None
    last_trade_ts_ms: Optional[int] = None

    def best_bid(self) -> Optional[float]:
        return self.bids.best(reverse=True)

    def best_ask(self) -> Optional[float]:
        return self.asks.best(reverse=False)

    def mid(self) -> Optional[float]:
        bb, ba = self.best_bid(), self.best_ask()
        if bb is None or ba is None:
            return None
        return (bb + ba) / 2.0


@dataclass
class MarketContext:
    """A single 'bitcoin-above-<strike>' hourly market."""
    market_id: str
    market_slug: str
    condition_id: str
    strike: float                   # e.g. 76400.0
    yes_token_id: str               # YES = above strike
    no_token_id: str
    window_start_ms: Optional[int]
    window_end_ms: Optional[int]
    target_price: Optional[float]   # first Chainlink tick >= window_start


@dataclass
class CollectorState:
    """Shared state across all async tasks. Multi-market: dicts keyed by
    market_slug (for MarketContext) and by token_id (for Book)."""
    markets: dict[str, MarketContext] = field(default_factory=dict)
    books: dict[str, Book] = field(default_factory=dict)
    # token_id -> market_slug, for fast lookup in CLOB event handler.
    token_to_slug: dict[str, str] = field(default_factory=dict)
    # token_id -> "yes" | "no"
    token_side: dict[str, str] = field(default_factory=dict)
    latest_btc_price: Optional[float] = None
    latest_btc_ts_ms: Optional[int] = None
    latest_btc_coinbase_price: Optional[float] = None
    latest_btc_coinbase_ts_ms: Optional[int] = None
    latest_btc_bybit_price: Optional[float] = None
    latest_btc_bybit_ts_ms: Optional[int] = None
    # Chainlink BTC/USD — Polymarket's RESOLUTION feed (drives target_price).
    # ~1 tick/sec, second-aligned. https://data.chain.link/streams/btc-usd
    latest_btc_chainlink_price: Optional[float] = None
    latest_btc_chainlink_ts_ms: Optional[int] = None
    out_fp = None  # type: ignore
    out_path: Optional[Path] = None
    out_dir: Optional[Path] = None
    write_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    markets_changed: asyncio.Event = field(default_factory=asyncio.Event)
    last_write_ts: float = field(default_factory=time.monotonic)


# ---------------------------------------------------------------------------
# Output writer
# ---------------------------------------------------------------------------


def _utc_date_str(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")


async def rotate_output_if_needed(state: CollectorState) -> None:
    assert state.out_dir is not None
    today = _utc_date_str(time.time())
    target = state.out_dir / f"polymarket_btc60m_{today}.jsonl"
    if state.out_path != target:
        if state.out_fp is not None:
            state.out_fp.close()
        state.out_path = target
        state.out_fp = open(target, "a", buffering=1, encoding="utf-8")
        log.info("Output file: %s", target)


async def emit_global_tick(state: CollectorState, event_source: str,
                           event_ts_ms: Optional[int] = None) -> None:
    """Emit a 'global' BTC tick (Chainlink, Coinbase, Bybit, synth) — shared
    across all concurrent strike markets. market_slug/strike/CLOB cols are null."""
    if not state.markets:
        # No discovered market yet — wait for discovery to populate. (We
        # could emit anyway, but downstream backtester won't have anything
        # to join with.)
        return
    now_ms = event_ts_ms if event_ts_ms is not None else int(time.time() * 1000)
    ts_iso = datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc).isoformat(
        timespec="milliseconds").replace("+00:00", "Z")
    row = {
        "timestamp_utc": ts_iso,
        "event_source": event_source,
        "market_slug": None,
        "strike": None,
        "btc_price": state.latest_btc_price,
        "btc_ts_ms": state.latest_btc_ts_ms,
        "btc_price_coinbase": state.latest_btc_coinbase_price,
        "btc_ts_ms_coinbase": state.latest_btc_coinbase_ts_ms,
        "btc_price_bybit": state.latest_btc_bybit_price,
        "btc_ts_ms_bybit": state.latest_btc_bybit_ts_ms,
        "btc_price_chainlink": state.latest_btc_chainlink_price,
        "btc_ts_ms_chainlink": state.latest_btc_chainlink_ts_ms,
        "target_price": None,
        "window_start_ms": None,
        "window_end_ms": None,
        "yes_best_bid": None, "yes_best_ask": None, "yes_mid": None, "yes_last_trade": None,
        "no_best_bid": None, "no_best_ask": None, "no_mid": None, "no_last_trade": None,
    }
    async with state.write_lock:
        await rotate_output_if_needed(state)
        state.out_fp.write(json.dumps(row, separators=(",", ":")) + "\n")
        state.last_write_ts = time.monotonic()


async def emit_market_row(state: CollectorState, market_slug: str,
                          event_source: str, event_ts_ms: Optional[int] = None) -> None:
    """Emit a CLOB-driven row for one specific market."""
    m = state.markets.get(market_slug)
    if m is None:
        return
    yes_book = state.books.get(m.yes_token_id, Book())
    no_book = state.books.get(m.no_token_id, Book())
    now_ms = event_ts_ms if event_ts_ms is not None else int(time.time() * 1000)
    ts_iso = datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc).isoformat(
        timespec="milliseconds").replace("+00:00", "Z")
    row = {
        "timestamp_utc": ts_iso,
        "event_source": event_source,
        "market_slug": m.market_slug,
        "strike": m.strike,
        "btc_price": state.latest_btc_price,
        "btc_ts_ms": state.latest_btc_ts_ms,
        "btc_price_coinbase": state.latest_btc_coinbase_price,
        "btc_ts_ms_coinbase": state.latest_btc_coinbase_ts_ms,
        "btc_price_bybit": state.latest_btc_bybit_price,
        "btc_ts_ms_bybit": state.latest_btc_bybit_ts_ms,
        "btc_price_chainlink": state.latest_btc_chainlink_price,
        "btc_ts_ms_chainlink": state.latest_btc_chainlink_ts_ms,
        "target_price": m.target_price,
        "window_start_ms": m.window_start_ms,
        "window_end_ms": m.window_end_ms,
        "yes_best_bid": yes_book.best_bid(),
        "yes_best_ask": yes_book.best_ask(),
        "yes_mid": yes_book.mid(),
        "yes_last_trade": yes_book.last_trade_price,
        "no_best_bid": no_book.best_bid(),
        "no_best_ask": no_book.best_ask(),
        "no_mid": no_book.mid(),
        "no_last_trade": no_book.last_trade_price,
    }
    async with state.write_lock:
        await rotate_output_if_needed(state)
        state.out_fp.write(json.dumps(row, separators=(",", ":")) + "\n")
        state.last_write_ts = time.monotonic()


# ---------------------------------------------------------------------------
# Gamma API: discover all hourly strike markets for the current ET hour
# ---------------------------------------------------------------------------

MONTH_NAMES = ["january", "february", "march", "april", "may", "june",
               "july", "august", "september", "october", "november", "december"]


def current_hour_window_unix(now_s: Optional[float] = None) -> tuple[int, int]:
    """(window_start_unix, window_end_unix) for the current 1h boundary (UTC)."""
    if now_s is None:
        now_s = time.time()
    ws = int(now_s) - (int(now_s) % WINDOW_SECONDS)
    return ws, ws + WINDOW_SECONDS


def current_hour_slug_suffix(now_s: Optional[float] = None) -> str:
    """Build the 'on-<month>-<day>-<year>-<hour><ampm>-et' tail for the
    market that settles at the END of the current ET hour.

    Polymarket names these markets by their settlement time, not their
    start time: a market labeled '8am-et' on a given day is the one that
    settles at 8:00 ET (i.e. covers the 7am-8am window). So during 7:xx ET
    the active market is '8am-et', not '7am-et'."""
    if now_s is None:
        now_s = time.time()
    dt_close = datetime.fromtimestamp(now_s, tz=ET).replace(
        minute=0, second=0, microsecond=0) + timedelta(hours=1)
    month = MONTH_NAMES[dt_close.month - 1]
    day = dt_close.day
    year = dt_close.year
    hour12 = dt_close.hour % 12 or 12
    ampm = "am" if dt_close.hour < 12 else "pm"
    return f"on-{month}-{day}-{year}-{hour12}{ampm}-et"


def _parse_market_payload(m: dict, window_start_ms: int, window_end_ms: int) -> Optional[MarketContext]:
    clob_token_ids_raw = m.get("clobTokenIds") or m.get("clob_token_ids")
    if isinstance(clob_token_ids_raw, str):
        try:
            clob_token_ids = json.loads(clob_token_ids_raw)
        except Exception:
            clob_token_ids = []
    else:
        clob_token_ids = clob_token_ids_raw or []
    if len(clob_token_ids) < 2:
        return None

    outcomes_raw = m.get("outcomes")
    if isinstance(outcomes_raw, str):
        try:
            outcomes = json.loads(outcomes_raw)
        except Exception:
            outcomes = ["Yes", "No"]
    else:
        outcomes = outcomes_raw or ["Yes", "No"]

    yes_idx, no_idx = 0, 1
    if len(outcomes) >= 2 and str(outcomes[0]).lower() in ("no", "down"):
        yes_idx, no_idx = 1, 0

    slug = m.get("slug") or ""
    mo = SLUG_RE.match(slug)
    if not mo:
        return None
    strike = float(mo.group(1))

    return MarketContext(
        market_id=str(m.get("id") or m.get("conditionId") or slug),
        market_slug=slug,
        condition_id=m.get("conditionId") or "",
        strike=strike,
        yes_token_id=str(clob_token_ids[yes_idx]),
        no_token_id=str(clob_token_ids[no_idx]),
        window_start_ms=window_start_ms,
        window_end_ms=window_end_ms,
        target_price=None,
    )


async def _fetch_market_by_slug(session: aiohttp.ClientSession, slug: str) -> Optional[dict]:
    """Direct slug lookup. Returns the market dict or None if not found."""
    url = f"{GAMMA_API}/markets"
    params = {"slug": slug}
    try:
        async with session.get(url, params=params,
                               timeout=aiohttp.ClientTimeout(total=8)) as r:
            if r.status != 200:
                return None
            data = await r.json()
    except Exception:
        return None
    entries = data if isinstance(data, list) else [data]
    for m in entries:
        if isinstance(m, dict) and m.get("slug") == slug and not m.get("closed") and not m.get("archived"):
            return m
    return None


async def fetch_current_markets(session: aiohttp.ClientSession,
                                btc_hint: Optional[float] = None) -> list[MarketContext]:
    """Discover all 'bitcoin-above-<strike>-<suffix>' markets for the current ET hour.

    Gamma's paginated /markets list does NOT include these markets (they live
    under a different listing). We instead probe slugs directly: for the current
    ET hour, generate candidate strikes in a wide band (default ±$3000 around
    a hint, $200 steps which is the smallest Polymarket uses) and query each
    slug in parallel. Found markets come back, missing ones return None.
    """
    ws_unix, we_unix = current_hour_window_unix()
    suffix = current_hour_slug_suffix()
    # Strike band: if we know BTC price, narrow to ±$3000; otherwise probe
    # a wide static band (covers $70k–$85k, step $200).
    if btc_hint is not None and btc_hint > 0:
        center = int(btc_hint // 200) * 200
        strikes = list(range(center - 3000, center + 3201, 200))
    else:
        strikes = list(range(70000, 85001, 200))
    slugs = [f"bitcoin-above-{s}-{suffix}" for s in strikes]

    # Query all slugs in parallel
    results = await asyncio.gather(*[_fetch_market_by_slug(session, s) for s in slugs],
                                    return_exceptions=True)
    markets: list[MarketContext] = []
    for m in results:
        if isinstance(m, dict):
            ctx = _parse_market_payload(m, ws_unix * 1000, we_unix * 1000)
            if ctx is not None:
                markets.append(ctx)
    markets.sort(key=lambda x: x.strike)
    return markets


async def market_discovery_loop(state: CollectorState, stop: asyncio.Event) -> None:
    none_streak = 0
    async with aiohttp.ClientSession() as session:
        while not stop.is_set():
            try:
                ms = await fetch_current_markets(session, state.latest_btc_price)
                if not ms:
                    none_streak += 1
                    if none_streak == 1 or none_streak % 5 == 0:
                        log.warning("No hourly markets found (streak=%d, suffix=%s).",
                                    none_streak, current_hour_slug_suffix())
                else:
                    none_streak = 0
                    current_slugs = set(state.markets.keys())
                    new_slugs = {m.market_slug for m in ms}
                    if new_slugs != current_slugs:
                        if not current_slugs:
                            # First discovery
                            log.info("Discovered %d hourly markets (strikes: %s)",
                                     len(ms), [int(m.strike) for m in ms])
                        else:
                            log.info("Hourly market set changed (was %d, now %d) — exiting for clean restart",
                                     len(current_slugs), len(new_slugs))
                            os._exit(0)
                        # Reset state and populate
                        state.markets = {m.market_slug: m for m in ms}
                        state.books = {}
                        state.token_to_slug = {}
                        state.token_side = {}
                        for m in ms:
                            state.token_to_slug[m.yes_token_id] = m.market_slug
                            state.token_to_slug[m.no_token_id] = m.market_slug
                            state.token_side[m.yes_token_id] = "yes"
                            state.token_side[m.no_token_id] = "no"
                            state.books[m.yes_token_id] = Book()
                            state.books[m.no_token_id] = Book()
                        state.markets_changed.set()
            except Exception as e:
                log.exception("discovery error: %s", e)
            try:
                await asyncio.wait_for(stop.wait(), timeout=MARKET_DISCOVERY_INTERVAL)
            except asyncio.TimeoutError:
                pass


# ---------------------------------------------------------------------------
# Chainlink BTC price stream (RTDS) — shared global tick
# ---------------------------------------------------------------------------


async def rtds_loop(state: CollectorState, stop: asyncio.Event) -> None:
    backoff = RECONNECT_BACKOFF_INITIAL
    while not stop.is_set():
        try:
            log.info("RTDS: connecting %s", RTDS_WS_URL)
            async with websockets.connect(RTDS_WS_URL, ping_interval=None,
                                          close_timeout=5, max_size=2**22) as ws:
                sub = {"action": "subscribe",
                       "subscriptions": [{"topic": "crypto_prices", "type": "update"}]}
                await ws.send(json.dumps(sub))
                log.info("RTDS: subscribed to crypto_prices (filtering btcusdt client-side)")

                async def pinger():
                    while True:
                        await asyncio.sleep(RTDS_PING_INTERVAL)
                        try:
                            await ws.send("PING")
                        except Exception:
                            return
                ping_task = asyncio.create_task(pinger())
                backoff = RECONNECT_BACKOFF_INITIAL

                try:
                    while True:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=WS_IDLE_TIMEOUT)
                        except asyncio.TimeoutError:
                            log.warning("RTDS: idle, reconnecting")
                            break
                        if raw == "PONG" or raw == b"PONG":
                            continue
                        try:
                            msg = json.loads(raw)
                        except Exception:
                            continue
                        if msg.get("topic") != "crypto_prices":
                            continue
                        payload = msg.get("payload") or {}
                        if str(payload.get("symbol", "")).lower() != "btcusdt":
                            continue
                        value = payload.get("full_accuracy_value") or payload.get("value")
                        ts_ms = payload.get("timestamp") or msg.get("timestamp")
                        if value is None:
                            continue
                        try:
                            state.latest_btc_price = float(value)
                            state.latest_btc_ts_ms = int(ts_ms) if ts_ms else int(time.time()*1000)
                        except (ValueError, TypeError):
                            continue
                        # NOTE: target_price ("Price To Beat") is locked from the
                        # Chainlink feed (chainlink_loop), NOT this btcusdt firehose —
                        # Polymarket resolves on Chainlink BTC/USD. btcusdt is kept
                        # for extra sub-second coverage.
                        await emit_global_tick(state, "btc_price", state.latest_btc_ts_ms)
                finally:
                    ping_task.cancel()
                    # NB: CancelledError is BaseException (not Exception) in py3.8+,
                    # so it must be listed explicitly or it escapes and kills this
                    # loop's task — which is exactly what silently broke CLOB capture.
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await ping_task
        except (ConnectionClosed, OSError, asyncio.TimeoutError) as e:
            log.warning("RTDS: disconnected (%s). Reconnect in %.1fs", e, backoff)
        except Exception as e:
            log.exception("RTDS: error: %s. Reconnect in %.1fs", e, backoff)
        try:
            await asyncio.wait_for(stop.wait(), timeout=backoff)
        except asyncio.TimeoutError:
            pass
        backoff = min(RECONNECT_BACKOFF_MAX, backoff * 2)


# ---------------------------------------------------------------------------
# Chainlink BTC/USD stream (RTDS) — Polymarket's RESOLUTION feed.
# Source of target_price ("Price To Beat") = Chainlink tick at window_start.
# ~1 tick/sec, second-aligned. Locks target for every concurrent market.
# ---------------------------------------------------------------------------


async def chainlink_loop(state: CollectorState, stop: asyncio.Event) -> None:
    backoff = RECONNECT_BACKOFF_INITIAL
    while not stop.is_set():
        try:
            log.info("CHAINLINK: connecting %s", RTDS_WS_URL)
            async with websockets.connect(RTDS_WS_URL, ping_interval=None,
                                          close_timeout=5, max_size=2**23) as ws:
                sub = {"action": "subscribe",
                       "subscriptions": [{"topic": "crypto_prices_chainlink", "type": "update"}]}
                await ws.send(json.dumps(sub))
                log.info("CHAINLINK: subscribed to crypto_prices_chainlink (filtering btc/usd client-side)")

                async def pinger():
                    while True:
                        await asyncio.sleep(RTDS_PING_INTERVAL)
                        try:
                            await ws.send("PING")
                        except Exception:
                            return
                ping_task = asyncio.create_task(pinger())
                backoff = RECONNECT_BACKOFF_INITIAL

                try:
                    while True:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=WS_IDLE_TIMEOUT)
                        except asyncio.TimeoutError:
                            log.warning("CHAINLINK: idle, reconnecting")
                            break
                        if raw == "PONG" or raw == b"PONG":
                            continue
                        try:
                            msg = json.loads(raw)
                        except Exception:
                            continue
                        if msg.get("topic") != "crypto_prices_chainlink":
                            continue
                        payload = msg.get("payload") or {}
                        if str(payload.get("symbol", "")).lower() != "btc/usd":
                            continue
                        value = payload.get("value")
                        if value is None:
                            value = payload.get("full_accuracy_value")
                        ts_ms = payload.get("timestamp") or msg.get("timestamp")
                        if value is None:
                            continue
                        try:
                            state.latest_btc_chainlink_price = float(value)
                            state.latest_btc_chainlink_ts_ms = int(ts_ms) if ts_ms else int(time.time()*1000)
                        except (ValueError, TypeError):
                            continue
                        # Lock target_price (Chainlink) for every market still missing it.
                        # NOTE: inline lock can be a few seconds late after a rollover
                        # restart; the authoritative exact :00 strike comes from the
                        # continuous chainlink recorder.
                        for m in state.markets.values():
                            if (m.target_price is None and m.window_start_ms is not None
                                    and state.latest_btc_chainlink_ts_ms >= m.window_start_ms):
                                m.target_price = state.latest_btc_chainlink_price
                                log.info("target_price (CHAINLINK) locked for %s: %s @ %s",
                                         m.market_slug, m.target_price, state.latest_btc_chainlink_ts_ms)
                        await emit_global_tick(state, "btc_chainlink", state.latest_btc_chainlink_ts_ms)
                finally:
                    ping_task.cancel()
                    # NB: CancelledError is BaseException (not Exception) in py3.8+,
                    # so it must be listed explicitly or it escapes and kills this
                    # loop's task — which is exactly what silently broke CLOB capture.
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await ping_task
        except (ConnectionClosed, OSError, asyncio.TimeoutError) as e:
            log.warning("CHAINLINK: disconnected (%s). Reconnect in %.1fs", e, backoff)
        except Exception as e:
            log.exception("CHAINLINK: error: %s. Reconnect in %.1fs", e, backoff)
        try:
            await asyncio.wait_for(stop.wait(), timeout=backoff)
        except asyncio.TimeoutError:
            pass
        backoff = min(RECONNECT_BACKOFF_MAX, backoff * 2)


# ---------------------------------------------------------------------------
# Coinbase / Bybit — same as 5m, just emit global ticks
# ---------------------------------------------------------------------------


async def coinbase_loop(state: CollectorState, stop: asyncio.Event) -> None:
    backoff = RECONNECT_BACKOFF_INITIAL
    while not stop.is_set():
        try:
            log.info("COINBASE: connecting")
            async with websockets.connect(COINBASE_WS_URL, ping_interval=None,
                                          close_timeout=5, max_size=2**22) as ws:
                sub = {"type": "subscribe", "product_ids": ["BTC-USD"],
                       "channels": ["matches", "heartbeat"]}
                await ws.send(json.dumps(sub))
                log.info("COINBASE: subscribed")
                backoff = RECONNECT_BACKOFF_INITIAL
                while True:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=COINBASE_WS_IDLE_TIMEOUT)
                    except asyncio.TimeoutError:
                        log.warning("COINBASE: idle, reconnecting")
                        break
                    try:
                        msg = json.loads(raw)
                    except Exception:
                        continue
                    mtype = msg.get("type")
                    if mtype not in ("match", "last_match"):
                        continue
                    price = msg.get("price")
                    ts = msg.get("time")
                    if price is None or ts is None:
                        continue
                    try:
                        state.latest_btc_coinbase_price = float(price)
                        # Coinbase time is ISO8601
                        ts_dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                        state.latest_btc_coinbase_ts_ms = int(ts_dt.timestamp() * 1000)
                    except (ValueError, TypeError):
                        continue
                    await emit_global_tick(state, "btc_coinbase",
                                           state.latest_btc_coinbase_ts_ms)
        except (ConnectionClosed, OSError, asyncio.TimeoutError) as e:
            log.warning("COINBASE: disconnected (%s). Reconnect in %.1fs", e, backoff)
        except Exception as e:
            log.exception("COINBASE: error: %s", e)
        try:
            await asyncio.wait_for(stop.wait(), timeout=backoff)
        except asyncio.TimeoutError:
            pass
        backoff = min(RECONNECT_BACKOFF_MAX, backoff * 2)


async def bybit_loop(state: CollectorState, stop: asyncio.Event) -> None:
    backoff = RECONNECT_BACKOFF_INITIAL
    while not stop.is_set():
        try:
            log.info("BYBIT: connecting")
            async with websockets.connect(BYBIT_WS_URL, ping_interval=20,
                                          ping_timeout=10, close_timeout=5,
                                          max_size=2**22, open_timeout=10) as ws:
                await ws.send(json.dumps({"op": "subscribe", "args": ["publicTrade.BTCUSDT"]}))
                log.info("BYBIT: subscribed")
                backoff = RECONNECT_BACKOFF_INITIAL

                async def pinger():
                    while True:
                        await asyncio.sleep(20)
                        try:
                            await ws.send(json.dumps({"op": "ping"}))
                        except Exception:
                            return
                ping_task = asyncio.create_task(pinger())
                try:
                    while True:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=BYBIT_WS_IDLE_TIMEOUT)
                        except asyncio.TimeoutError:
                            log.warning("BYBIT: idle, reconnecting")
                            break
                        try:
                            msg = json.loads(raw)
                        except Exception:
                            continue
                        if msg.get("op") in ("pong", "subscribe"):
                            continue
                        if not msg.get("topic", "").startswith("publicTrade"):
                            continue
                        for t in (msg.get("data") or []):
                            price = t.get("p"); ts_ms = t.get("T")
                            if price is None or ts_ms is None:
                                continue
                            try:
                                state.latest_btc_bybit_price = float(price)
                                state.latest_btc_bybit_ts_ms = int(ts_ms)
                            except (ValueError, TypeError):
                                continue
                            await emit_global_tick(state, "btc_bybit",
                                                   state.latest_btc_bybit_ts_ms)
                finally:
                    ping_task.cancel()
                    # NB: CancelledError is BaseException (not Exception) in py3.8+,
                    # so it must be listed explicitly or it escapes and kills this
                    # loop's task — which is exactly what silently broke CLOB capture.
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await ping_task
        except (ConnectionClosed, OSError, asyncio.TimeoutError) as e:
            log.warning("BYBIT: disconnected (%s). Reconnect in %.1fs", e, backoff)
        except Exception as e:
            log.exception("BYBIT: error: %s", e)
        try:
            await asyncio.wait_for(stop.wait(), timeout=backoff)
        except asyncio.TimeoutError:
            pass
        backoff = min(RECONNECT_BACKOFF_MAX, backoff * 2)


async def synth_tick_loop(state: CollectorState, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=0.2)
        except asyncio.TimeoutError:
            pass
        if stop.is_set():
            break
        if (state.latest_btc_price is not None
                or state.latest_btc_coinbase_price is not None
                or state.latest_btc_bybit_price is not None):
            await emit_global_tick(state, "btc_synth")


# ---------------------------------------------------------------------------
# CLOB market — subscribe to ALL token IDs of all current strikes
# ---------------------------------------------------------------------------


def _apply_book_snapshot(book: Book, bids: list[dict], asks: list[dict]) -> None:
    book.bids = OrderbookSide()
    book.asks = OrderbookSide()
    for lvl in bids or []:
        try:
            p = float(lvl["price"]); s = float(lvl["size"])
            if s > 0:
                book.bids.levels[p] = s
        except (KeyError, ValueError, TypeError):
            continue
    for lvl in asks or []:
        try:
            p = float(lvl["price"]); s = float(lvl["size"])
            if s > 0:
                book.asks.levels[p] = s
        except (KeyError, ValueError, TypeError):
            continue


def _apply_price_change(book: Book, changes: list[dict]) -> None:
    for ch in changes or []:
        try:
            p = float(ch["price"]); s = float(ch["size"])
        except (KeyError, ValueError, TypeError):
            continue
        side = (ch.get("side") or "").upper()
        target = book.bids if side == "BUY" else book.asks
        if s <= 0:
            target.levels.pop(p, None)
        else:
            target.levels[p] = s


async def clob_loop(state: CollectorState, stop: asyncio.Event) -> None:
    backoff = RECONNECT_BACKOFF_INITIAL
    while not stop.is_set():
        if not state.markets:
            try:
                await asyncio.wait_for(state.markets_changed.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                continue

        token_ids = list(state.token_to_slug.keys())
        if not token_ids:
            await asyncio.sleep(1.0)
            continue
        state.markets_changed.clear()

        try:
            log.info("CLOB: connecting (subscribing to %d token ids)", len(token_ids))
            async with websockets.connect(CLOB_MARKET_WS_URL, ping_interval=None,
                                          close_timeout=5, max_size=2**22) as ws:
                sub = {"type": "market", "assets_ids": token_ids,
                       "custom_feature_enabled": True}
                await ws.send(json.dumps(sub))
                log.info("CLOB: subscribed to %d assets", len(token_ids))

                async def pinger():
                    while True:
                        await asyncio.sleep(CLOB_PING_INTERVAL)
                        try:
                            await ws.send("PING")
                        except Exception:
                            return
                ping_task = asyncio.create_task(pinger())
                backoff = RECONNECT_BACKOFF_INITIAL
                last_msg_ts = time.time()

                try:
                    while True:
                        # If the set of token_ids changed (discovery saw a new
                        # hour), discovery will os._exit(0). So if we see a
                        # stale token set here, ignore and continue.
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
                        except asyncio.TimeoutError:
                            if time.time() - last_msg_ts > WS_IDLE_TIMEOUT:
                                log.warning("CLOB: idle, reconnecting")
                                break
                            continue
                        last_msg_ts = time.time()
                        if raw == "PONG" or raw == b"PONG":
                            continue
                        try:
                            payload = json.loads(raw)
                        except Exception:
                            continue
                        events = payload if isinstance(payload, list) else [payload]
                        for evt in events:
                            await _handle_clob_event(state, evt)
                finally:
                    ping_task.cancel()
                    # NB: CancelledError is BaseException (not Exception) in py3.8+,
                    # so it must be listed explicitly or it escapes and kills this
                    # loop's task — which is exactly what silently broke CLOB capture.
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await ping_task
        except (ConnectionClosed, OSError, asyncio.TimeoutError) as e:
            log.warning("CLOB: disconnected (%s). Reconnect in %.1fs", e, backoff)
        except Exception as e:
            log.exception("CLOB: error: %s", e)
        try:
            await asyncio.wait_for(stop.wait(), timeout=backoff)
        except asyncio.TimeoutError:
            pass
        backoff = min(RECONNECT_BACKOFF_MAX, backoff * 2)


async def _handle_clob_event(state: CollectorState, evt: dict) -> None:
    etype = evt.get("event_type")
    asset_id = str(evt.get("asset_id") or "")
    if not etype or not asset_id:
        return
    slug = state.token_to_slug.get(asset_id)
    if slug is None:
        return  # stale token from a previous hour
    side = state.token_side.get(asset_id, "yes")
    book = state.books.get(asset_id)
    if book is None:
        book = Book()
        state.books[asset_id] = book

    ts_ms = evt.get("timestamp")
    try:
        ts_ms = int(ts_ms) if ts_ms is not None else None
    except (ValueError, TypeError):
        ts_ms = None

    if etype == "book":
        _apply_book_snapshot(book, evt.get("bids", []), evt.get("asks", []))
        await emit_market_row(state, slug, f"{side}_book", ts_ms)
    elif etype == "price_change":
        changes = evt.get("changes") or evt.get("price_changes") or []
        if not changes and evt.get("price") is not None:
            changes = [{"price": evt.get("price"), "size": evt.get("size"),
                        "side": evt.get("side")}]
        _apply_price_change(book, changes)
        await emit_market_row(state, slug, f"{side}_price_change", ts_ms)
    elif etype == "last_trade_price":
        try:
            book.last_trade_price = float(evt["price"])
            book.last_trade_ts_ms = ts_ms
        except (KeyError, ValueError, TypeError):
            pass
        await emit_market_row(state, slug, f"{side}_trade", ts_ms)


# ---------------------------------------------------------------------------
# Hour-boundary watcher + Watchdog
# ---------------------------------------------------------------------------


async def hour_boundary_loop(state: CollectorState, stop: asyncio.Event) -> None:
    """Exit cleanly a few seconds after the hour boundary so the wrapper
    restarts and discovers the new hour's strike markets."""
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=5.0)
        except asyncio.TimeoutError:
            pass
        ws_unix, we_unix = current_hour_window_unix()
        now_s = time.time()
        # If we've passed the end of the current hour (plus a small grace
        # to let the new hour's markets get indexed by Gamma), exit.
        if now_s > we_unix + 3:
            # Only do this if we already have markets (don't exit on cold start)
            if state.markets:
                log.info("Hour boundary reached, exiting for clean restart")
                os._exit(0)


async def _watchdog(state: CollectorState, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=WATCHDOG_CHECK_INTERVAL)
        except asyncio.TimeoutError:
            pass
        idle = time.monotonic() - state.last_write_ts
        if idle > WATCHDOG_TIMEOUT:
            log.error("watchdog: %.0fs since last write; exiting for restart", idle)
            os._exit(1)


async def _deadline(stop: asyncio.Event, hours: float) -> None:
    if hours <= 0:
        return
    try:
        await asyncio.sleep(hours * 3600)
        log.info("Deadline reached (%sh). Stopping.", hours)
        stop.set()
    except asyncio.CancelledError:
        pass


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


async def run(out_dir: Path, hours: float) -> None:
    state = CollectorState()
    state.out_dir = out_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    await rotate_output_if_needed(state)

    stop = asyncio.Event()
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)

    tasks = [
        asyncio.create_task(_deadline(stop, hours)),
        asyncio.create_task(market_discovery_loop(state, stop)),
        asyncio.create_task(rtds_loop(state, stop)),
        asyncio.create_task(chainlink_loop(state, stop)),
        asyncio.create_task(coinbase_loop(state, stop)),
        asyncio.create_task(bybit_loop(state, stop)),
        asyncio.create_task(synth_tick_loop(state, stop)),
        asyncio.create_task(clob_loop(state, stop)),
        asyncio.create_task(hour_boundary_loop(state, stop)),
        asyncio.create_task(_watchdog(state, stop)),
    ]
    try:
        await stop.wait()
    finally:
        for t in tasks:
            t.cancel()
        for t in tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t
        if state.out_fp is not None:
            state.out_fp.close()
        log.info("Shutdown complete. Output dir: %s", out_dir)


def main() -> int:
    ap = argparse.ArgumentParser(description="Polymarket BTC 1h hourly-strike collector")
    ap.add_argument("--out", type=Path, default=Path("./data"))
    ap.add_argument("--hours", type=float, default=24.0)
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    try:
        asyncio.run(run(args.out, args.hours))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
