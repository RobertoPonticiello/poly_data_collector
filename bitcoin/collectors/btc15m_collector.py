#!/usr/bin/env python3
"""
Polymarket BTC 5m Up/Down — realtime tick collector for backtesting.

What it does
------------
1. Subscribes to Polymarket RTDS (wss://ws-live-data.polymarket.com) on the
   `crypto_prices_chainlink` topic with `btc/usd` filter. This is the SAME
   feed Polymarket uses to resolve the 5m markets. The first tick at/after
   a 5m window boundary IS the "Price To Beat" for that window.

2. Polls Gamma API every ~20s to discover the *currently active* 5m BTC
   Up/Down market (slug pattern: bitcoin-up-or-down-<date>-<time>-et).
   When a new market opens, it pulls the two CLOB token IDs (YES + NO) and
   the on-chain target/strike if exposed by Gamma.

3. Opens a CLOB market WebSocket (wss://ws-subscriptions-clob.polymarket.com/ws/market)
   subscribed to those two token IDs. Handles `book`, `price_change`, and
   `last_trade_price` events. Maintains a local orderbook per token so it
   can derive yes_price / no_price (mid + best bid/ask + last trade) at
   every update.

4. On every event from either WS, writes a JSONL line with the latest known
   state of each field. event_source tells you which stream fired.

5. Auto-reconnects with exponential backoff on disconnect. PING/PONG kept
   alive per Polymarket's required cadence (RTDS: ping every 5s; CLOB: PING
   every 10s).

6. Daily file rotation (UTC) and graceful shutdown on SIGINT/SIGTERM.

Run
---
    pip install websockets aiohttp
    python polymarket_btc5m_collector.py --out ./data --hours 24

Notes / caveats
---------------
- The "btc_price" field is the Chainlink feed value as it arrives. The
  target_price for a given 5m window is conventionally the FIRST chainlink
  tick whose timestamp >= window_start. We record both: target_price is
  fixed once the window opens; btc_price keeps streaming.

- yes_price / no_price are derived from the orderbook. We emit three
  variants per side: best_bid, best_ask, mid (=(bid+ask)/2). The "price"
  Polymarket UI shows is closer to mid, but in backtesting you should use
  the side you'd actually transact at. Pick in post-processing.

- This script is meant to run on YOUR machine (VPS, server, tmux session).
  Not in a Claude sandbox — those reset.

License: do what you want, no warranty.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import os
import signal
import sys
import time
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Optional

import aiohttp
import websockets
from websockets.exceptions import ConnectionClosed

# ---------------------------------------------------------------------------
# Endpoints / constants
# ---------------------------------------------------------------------------

RTDS_WS_URL = "wss://ws-live-data.polymarket.com"
CLOB_MARKET_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
GAMMA_API = "https://gamma-api.polymarket.com"
# Coinbase BTC-USD matches — sub-second BTC price feed. Polymarket's
# Chainlink feed is 1Hz; Coinbase matches stream is ~5/sec on average.
# We throttle the emission to ~4Hz to stay readable. The "canonical"
# settlement price is still Chainlink (Polymarket resolves on that);
# Coinbase is for microstructure / sub-second backtesting.
# Coinbase was chosen over Binance because Binance closes the handshake
# from EU IPs (geo-block on the public Spot endpoint).
COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"
# We emit one row per Coinbase match (no throttle). Match flow is bursty
# (~5/sec on average, with 100ms bursts and occasional 30s+ quiet
# periods), so throttling drops too many trades in the burst phase.
# A separate, larger idle timeout for Coinbase tolerates the quiet
# periods without triggering spurious reconnects.
COINBASE_WS_IDLE_TIMEOUT = 45.0
# Bybit publicTrade.BTCUSDT — a second sub-second feed alongside Coinbase.
# Two independent venues means quiet periods on one are usually covered by
# the other, so the combined per-second tick rate stays above 3 most of
# the time. Bybit pushes ~2.3 trades/sec on average. Same emit policy as
# Coinbase: no throttle, one row per trade.
BYBIT_WS_URL = "wss://stream.bybit.com/v5/public/spot"
BYBIT_WS_IDLE_TIMEOUT = 45.0

# Polymarket's 5m BTC market slug is DETERMINISTIC, based on the Unix
# timestamp of the window start (aligned to 300s boundaries):
#   btc-updown-5m-<window_start_unix>
# e.g. btc-updown-5m-1768502700
# We compute it from the clock instead of guessing/polling blindly.
SLUG_PREFIX = "btc-updown-15m"
WINDOW_SECONDS = 900  # 15 minutes

# How often to re-check Gamma for the current active 5m market.
# Markets are 5min, rolled every 5min on the boundary. After a process
# restart (via the wrapper) we need to rediscover the current market
# quickly, so we poll aggressively. 3s also smooths over the occasional
# Gamma API hiccup where a fresh window isn't indexed for a few seconds.
MARKET_DISCOVERY_INTERVAL = 3.0

# How long after a known window end we keep listening before forcing
# re-discovery.
WINDOW_GRACE_SECONDS = 5.0

# Ping cadences from Polymarket docs.
RTDS_PING_INTERVAL = 5.0       # RTDS expects pings ~5s
CLOB_PING_INTERVAL = 10.0      # CLOB market: PING every 10s, server pings every 5s

# Reconnect backoff: starts at 1s, doubles, caps at 30s.
RECONNECT_BACKOFF_INITIAL = 1.0
RECONNECT_BACKOFF_MAX = 30.0

# If no message (of any kind, including PONG) arrives in this window, the
# connection is treated as dead and force-reconnected. RTDS streams many
# msgs/sec and CLOB server pings every 5s, so 15s of silence is anomalous.
WS_IDLE_TIMEOUT = 15.0

# Watchdog: if no new event is written to the output file for this long,
# something is wrong (a websocket loop is hung in a way the internal idle
# timeout missed, or the asyncio loop deadlocked). We exit(1) so the
# external supervisor (run_24h.sh) can restart us from scratch. RTDS writes
# a btc_price row every ~1s, so 30s of silence means everything is dead.
WATCHDOG_TIMEOUT = 30.0
WATCHDOG_CHECK_INTERVAL = 5.0


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("btc5m")


# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------


@dataclass
class OrderbookSide:
    """One side (bid or ask) of an orderbook: price -> size."""
    levels: dict[float, float] = field(default_factory=dict)

    def best(self, reverse: bool) -> Optional[float]:
        """Best price. reverse=True for bids (max), False for asks (min)."""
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
    """The currently-active BTC 5m market we are recording."""
    market_id: str
    market_slug: str
    condition_id: str
    yes_token_id: str
    no_token_id: str
    window_start_ms: Optional[int]     # epoch ms, start of the 5m window
    window_end_ms: Optional[int]       # epoch ms, end of the 5m window
    target_price: Optional[float]      # "Price To Beat" — first Chainlink tick >= window_start_ms


@dataclass
class CollectorState:
    """Shared mutable state across the three async tasks."""
    market: Optional[MarketContext] = None
    yes_book: Book = field(default_factory=Book)
    no_book: Book = field(default_factory=Book)
    latest_btc_price: Optional[float] = None
    latest_btc_ts_ms: Optional[int] = None
    # Coinbase (sub-second feed)
    latest_btc_coinbase_price: Optional[float] = None
    latest_btc_coinbase_ts_ms: Optional[int] = None
    # Bybit (sub-second feed)
    latest_btc_bybit_price: Optional[float] = None
    latest_btc_bybit_ts_ms: Optional[int] = None
    # Chainlink BTC/USD — Polymarket's RESOLUTION feed (the strike / "Price To
    # Beat" is the Chainlink tick at the window boundary). ~1 tick/sec, aligned
    # to the second. https://data.chain.link/streams/btc-usd
    latest_btc_chainlink_price: Optional[float] = None
    latest_btc_chainlink_ts_ms: Optional[int] = None
    # The output file handle (rotated daily).
    out_fp = None  # type: ignore
    out_path: Optional[Path] = None
    out_dir: Optional[Path] = None
    # Locks so we don't interleave writes.
    write_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    # Event the CLOB task waits on — fires when a new market is discovered
    # and yes/no token IDs change.
    market_changed: asyncio.Event = field(default_factory=asyncio.Event)
    # Monotonic timestamp of the last successful row write. Watchdog reads
    # this; if it falls behind WATCHDOG_TIMEOUT seconds we exit(1).
    last_write_ts: float = field(default_factory=time.monotonic)


# ---------------------------------------------------------------------------
# Output writer
# ---------------------------------------------------------------------------


def _utc_date_str(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")


async def rotate_output_if_needed(state: CollectorState) -> None:
    """Open or rotate the JSONL output file on UTC date change."""
    assert state.out_dir is not None
    today = _utc_date_str(time.time())
    target = state.out_dir / f"polymarket_btc15m_{today}.jsonl"
    if state.out_path != target:
        if state.out_fp is not None:
            state.out_fp.close()
        state.out_path = target
        state.out_fp = open(target, "a", buffering=1, encoding="utf-8")
        log.info("Output file: %s", target)


async def emit_row(state: CollectorState, event_source: str, event_ts_ms: Optional[int] = None) -> None:
    """Write one JSONL row reflecting current state."""
    if state.market is None:
        # No active market yet — drop the row (we still know BTC price but
        # no market context). Optionally you could log to a side file.
        return

    now_ms = event_ts_ms if event_ts_ms is not None else int(time.time() * 1000)
    ts_iso = datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

    row = {
        "timestamp_utc": ts_iso,
        "event_source": event_source,
        "market_id": state.market.market_id,
        "market_slug": state.market.market_slug,
        "btc_price": state.latest_btc_price,
        "btc_ts_ms": state.latest_btc_ts_ms,
        "btc_price_coinbase": state.latest_btc_coinbase_price,
        "btc_ts_ms_coinbase": state.latest_btc_coinbase_ts_ms,
        "btc_price_bybit": state.latest_btc_bybit_price,
        "btc_ts_ms_bybit": state.latest_btc_bybit_ts_ms,
        # Chainlink BTC/USD — the resolution-grade price (drives target_price).
        "btc_price_chainlink": state.latest_btc_chainlink_price,
        "btc_ts_ms_chainlink": state.latest_btc_chainlink_ts_ms,
        "target_price": state.market.target_price,
        "window_start_ms": state.market.window_start_ms,
        "window_end_ms": state.market.window_end_ms,
        # YES side
        "yes_best_bid": state.yes_book.best_bid(),
        "yes_best_ask": state.yes_book.best_ask(),
        "yes_mid": state.yes_book.mid(),
        "yes_last_trade": state.yes_book.last_trade_price,
        # NO side
        "no_best_bid": state.no_book.best_bid(),
        "no_best_ask": state.no_book.best_ask(),
        "no_mid": state.no_book.mid(),
        "no_last_trade": state.no_book.last_trade_price,
        # Convenience: the "yes_price" / "no_price" the user originally asked for.
        # We expose mid as the canonical price; backtester can override.
        "yes_price": state.yes_book.mid(),
        "no_price": state.no_book.mid(),
    }

    async with state.write_lock:
        await rotate_output_if_needed(state)
        state.out_fp.write(json.dumps(row, separators=(",", ":")) + "\n")
        state.last_write_ts = time.monotonic()


# ---------------------------------------------------------------------------
# Gamma API: discover the current active 5m BTC market
# ---------------------------------------------------------------------------


def current_window_start_unix(now_s: Optional[float] = None) -> int:
    """The Unix timestamp of the current 5m window start (aligned to 300s)."""
    if now_s is None:
        now_s = time.time()
    return int(now_s) - (int(now_s) % WINDOW_SECONDS)


def slug_for_window(window_start_unix: int) -> str:
    """Deterministic Polymarket slug for a 5m BTC window."""
    return f"{SLUG_PREFIX}-{window_start_unix}"


def _parse_market_payload(m: dict, window_start_unix: int) -> Optional[MarketContext]:
    """Turn a Gamma /markets payload entry into a MarketContext."""
    # clobTokenIds is a JSON-encoded string list of 2 elements: [Up, Down]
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

    # Outcomes order matches clobTokenIds order. Usually ["Up","Down"].
    outcomes_raw = m.get("outcomes")
    if isinstance(outcomes_raw, str):
        try:
            outcomes = json.loads(outcomes_raw)
        except Exception:
            outcomes = ["Up", "Down"]
    else:
        outcomes = outcomes_raw or ["Up", "Down"]

    # YES = "Up", NO = "Down". If first outcome is Down/No, swap.
    yes_idx, no_idx = 0, 1
    if len(outcomes) >= 2 and str(outcomes[0]).lower() in ("down", "no"):
        yes_idx, no_idx = 1, 0

    window_start_ms = window_start_unix * 1000
    window_end_ms = (window_start_unix + WINDOW_SECONDS) * 1000

    # Try to read the strike/target if Gamma exposes it; otherwise None
    # (the RTDS Chainlink lock-in will fill it).
    target = None
    for key in ("lineCryptoMarket", "line", "priceToBeat", "strike", "umaResolutionStatus"):
        v = m.get(key)
        if v is not None:
            try:
                target = float(v)
                break
            except (TypeError, ValueError):
                pass

    return MarketContext(
        market_id=str(m.get("id") or m.get("conditionId") or window_start_unix),
        market_slug=m.get("slug") or slug_for_window(window_start_unix),
        condition_id=m.get("conditionId") or "",
        yes_token_id=str(clob_token_ids[yes_idx]),
        no_token_id=str(clob_token_ids[no_idx]),
        window_start_ms=window_start_ms,
        window_end_ms=window_end_ms,
        target_price=target,
    )


async def fetch_current_market(session: aiohttp.ClientSession) -> Optional[MarketContext]:
    """Find the currently-open 5m BTC Up/Down market.

    The slug is DETERMINISTIC: btc-updown-5m-<window_start_unix>, where
    window_start_unix is the current time floored to a 300s boundary. So we
    compute the slug from the clock and ask Gamma for exactly that market —
    no blind polling, no latency waiting for indexing.

    We query the current window first; if it isn't indexed yet (can happen
    in the first ~1s after rollover), we also try the previous window so we
    never have a gap.
    """
    now_s = time.time()
    candidates = [current_window_start_unix(now_s)]
    # Also consider the previous window in case the new one isn't live yet
    # but the old one is still trading its final seconds.
    candidates.append(candidates[0] - WINDOW_SECONDS)

    for window_start_unix in candidates:
        slug = slug_for_window(window_start_unix)
        # Only consider a window that hasn't fully ended yet.
        if (window_start_unix + WINDOW_SECONDS) < now_s - WINDOW_GRACE_SECONDS:
            continue
        try:
            url = f"{GAMMA_API}/markets"
            params = {"slug": slug}
            async with session.get(url, params=params,
                                   timeout=aiohttp.ClientTimeout(total=10)) as r:
                if r.status != 200:
                    continue
                data = await r.json()
        except Exception as e:
            log.warning("gamma /markets fetch failed for %s: %s", slug, e)
            continue

        # /markets?slug= returns a list (usually 1 element) or sometimes a dict.
        entries = data if isinstance(data, list) else [data]
        for m in entries:
            if not isinstance(m, dict):
                continue
            if m.get("closed") or m.get("archived"):
                continue
            ctx = _parse_market_payload(m, window_start_unix)
            if ctx is not None:
                return ctx

    return None


async def market_discovery_loop(state: CollectorState, stop: asyncio.Event) -> None:
    """Periodically (re)discover the current 5m market and update state."""
    none_streak = 0
    async with aiohttp.ClientSession() as session:
        while not stop.is_set():
            try:
                m = await fetch_current_market(session)
                if m is None:
                    none_streak += 1
                    if none_streak == 1 or none_streak % 5 == 0:
                        expected_slug = slug_for_window(current_window_start_unix())
                        log.warning("No active 5m BTC market found (streak=%d, expected slug=%s).",
                                    none_streak, expected_slug)
                else:
                    none_streak = 0
                    if state.market is None or m.market_slug != state.market.market_slug:
                        log.info("New market: %s (window %s -> %s)",
                                 m.market_slug,
                                 datetime.fromtimestamp((m.window_start_ms or 0)/1000, tz=timezone.utc).isoformat() if m.window_start_ms else "?",
                                 datetime.fromtimestamp((m.window_end_ms or 0)/1000, tz=timezone.utc).isoformat() if m.window_end_ms else "?")
                        # New market — reset orderbooks and trigger CLOB re-subscribe
                        state.yes_book = Book()
                        state.no_book = Book()
                        state.market = m
                        state.market_changed.set()
                        await emit_row(state, event_source="market_rollover")
                    else:
                        # Same market — but maybe Gamma now exposes a target
                        # we didn't have before.
                        if state.market.target_price is None and m.target_price is not None:
                            state.market.target_price = m.target_price
            except Exception as e:
                log.exception("discovery error: %s", e)

            try:
                await asyncio.wait_for(stop.wait(), timeout=MARKET_DISCOVERY_INTERVAL)
            except asyncio.TimeoutError:
                pass


# ---------------------------------------------------------------------------
# Chainlink BTC price stream (RTDS)
# ---------------------------------------------------------------------------


async def rtds_loop(state: CollectorState, stop: asyncio.Event) -> None:
    backoff = RECONNECT_BACKOFF_INITIAL
    while not stop.is_set():
        try:
            log.info("RTDS: connecting %s", RTDS_WS_URL)
            async with websockets.connect(
                RTDS_WS_URL,
                ping_interval=None,  # we send our own PINGs
                close_timeout=5,
                max_size=2**22,
            ) as ws:
                # Subscribe to BTC live price feed.
                # The tick-by-tick live feed is on topic "crypto_prices",
                # symbol "btcusdt" (value field = price). The
                # "crypto_prices_chainlink" topic exists but pushes a
                # historical batch array, not single ticks — so we use
                # crypto_prices for the realtime stream.
                # IMPORTANT: subscribing with a `filters` field makes the
                # server send only the initial historical batch and then go
                # silent. To get live per-second ticks we subscribe to the
                # firehose and filter client-side below (symbol == "btcusdt").
                sub = {
                    "action": "subscribe",
                    "subscriptions": [
                        {
                            "topic": "crypto_prices",
                            "type": "update",
                        }
                    ],
                }
                await ws.send(json.dumps(sub))
                log.info("RTDS: subscribed to crypto_prices (firehose, filtering btcusdt client-side)")

                # ping coro
                async def pinger():
                    while True:
                        await asyncio.sleep(RTDS_PING_INTERVAL)
                        try:
                            await ws.send("PING")
                        except Exception:
                            return

                ping_task = asyncio.create_task(pinger())

                backoff = RECONNECT_BACKOFF_INITIAL  # success → reset backoff

                try:
                    while True:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=WS_IDLE_TIMEOUT)
                        except asyncio.TimeoutError:
                            log.warning("RTDS: idle %.0fs, forcing reconnect", WS_IDLE_TIMEOUT)
                            break
                        if raw == "PONG" or raw == b"PONG":
                            continue
                        try:
                            msg = json.loads(raw)
                        except Exception:
                            continue

                        # Live tick shape (topic crypto_prices):
                        # {"connection_id":"...","payload":{
                        #     "full_accuracy_value":"77041.75000000",
                        #     "symbol":"btcusdt","timestamp":1779375879000,
                        #     "value":77041.75},
                        #  "timestamp":1779375879125,"topic":"crypto_prices",
                        #  "type":"update"}
                        if msg.get("topic") != "crypto_prices":
                            continue
                        payload = msg.get("payload") or {}
                        # Filter client-side: we only want BTC.
                        if str(payload.get("symbol", "")).lower() != "btcusdt":
                            continue
                        # Prefer full-accuracy value when present.
                        value = payload.get("full_accuracy_value")
                        if value is None:
                            value = payload.get("value")
                        ts_ms = payload.get("timestamp") or msg.get("timestamp")
                        if value is None:
                            continue

                        state.latest_btc_price = float(value)
                        state.latest_btc_ts_ms = int(ts_ms) if ts_ms else int(time.time() * 1000)

                        # NOTE: target_price ("Price To Beat") is locked from the
                        # Chainlink feed (chainlink_loop), NOT from this btcusdt
                        # firehose — Polymarket resolves on Chainlink BTC/USD.
                        # We keep recording btcusdt for extra sub-second coverage.
                        await emit_row(state, event_source="btc_price",
                                       event_ts_ms=state.latest_btc_ts_ms)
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
            log.exception("RTDS: unexpected error: %s. Reconnect in %.1fs", e, backoff)

        try:
            await asyncio.wait_for(stop.wait(), timeout=backoff)
        except asyncio.TimeoutError:
            pass
        backoff = min(RECONNECT_BACKOFF_MAX, backoff * 2)


# ---------------------------------------------------------------------------
# Chainlink BTC/USD stream (RTDS) — Polymarket's RESOLUTION feed.
# This is the source of the strike / "Price To Beat": the Chainlink tick at the
# window boundary (window_start, aligned to :00). ~1 tick/sec, second-aligned.
# We lock target_price from THIS feed (not the btcusdt firehose).
# ---------------------------------------------------------------------------


async def chainlink_loop(state: CollectorState, stop: asyncio.Event) -> None:
    backoff = RECONNECT_BACKOFF_INITIAL
    while not stop.is_set():
        try:
            log.info("CHAINLINK: connecting %s", RTDS_WS_URL)
            async with websockets.connect(
                RTDS_WS_URL,
                ping_interval=None,  # we send our own PINGs
                close_timeout=5,
                max_size=2**23,
            ) as ws:
                sub = {
                    "action": "subscribe",
                    "subscriptions": [
                        {"topic": "crypto_prices_chainlink", "type": "update"}
                    ],
                }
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
                backoff = RECONNECT_BACKOFF_INITIAL  # success → reset backoff

                try:
                    while True:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=WS_IDLE_TIMEOUT)
                        except asyncio.TimeoutError:
                            log.warning("CHAINLINK: idle %.0fs, forcing reconnect", WS_IDLE_TIMEOUT)
                            break
                        if raw == "PONG" or raw == b"PONG":
                            continue
                        try:
                            msg = json.loads(raw)
                        except Exception:
                            continue
                        # Tick shape (topic crypto_prices_chainlink):
                        # {"payload":{"full_accuracy_value":"61291449837745655000000",
                        #   "symbol":"btc/usd","timestamp":1781020200000,
                        #   "value":61291.449838}, "topic":"crypto_prices_chainlink",
                        #   "type":"update"}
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

                        state.latest_btc_chainlink_price = float(value)
                        state.latest_btc_chainlink_ts_ms = int(ts_ms) if ts_ms else int(time.time() * 1000)

                        # Lock target_price ("Price To Beat") on the FIRST Chainlink
                        # tick whose timestamp >= window_start. NOTE: because this
                        # collector exits & restarts at every rollover, the inline
                        # lock can be a few seconds late; the authoritative exact
                        # :00 strike comes from the continuous chainlink recorder.
                        if (state.market is not None
                                and state.market.target_price is None
                                and state.market.window_start_ms is not None
                                and state.latest_btc_chainlink_ts_ms >= state.market.window_start_ms):
                            state.market.target_price = state.latest_btc_chainlink_price
                            log.info("target_price (CHAINLINK) locked for %s: %s @ %s",
                                     state.market.market_slug,
                                     state.market.target_price,
                                     state.latest_btc_chainlink_ts_ms)

                        await emit_row(state, event_source="btc_chainlink",
                                       event_ts_ms=state.latest_btc_chainlink_ts_ms)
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
            log.exception("CHAINLINK: unexpected error: %s. Reconnect in %.1fs", e, backoff)

        try:
            await asyncio.wait_for(stop.wait(), timeout=backoff)
        except asyncio.TimeoutError:
            pass
        backoff = min(RECONNECT_BACKOFF_MAX, backoff * 2)


# ---------------------------------------------------------------------------
# Coinbase matches — sub-second BTC price feed (throttled at emit time)
# ---------------------------------------------------------------------------


async def coinbase_loop(state: CollectorState, stop: asyncio.Event) -> None:
    """Stream Coinbase BTC-USD matches and emit one row per trade.

    Coinbase match flow is bursty (~5/sec on average). We emit a JSONL row
    for every match — throttling drops too many ticks in the burst phase
    and produces a worse effective rate than no throttle at all.
    """
    backoff = RECONNECT_BACKOFF_INITIAL
    while not stop.is_set():
        try:
            log.info("COINBASE: connecting %s", COINBASE_WS_URL)
            async with websockets.connect(
                COINBASE_WS_URL,
                ping_interval=20,
                ping_timeout=10,
                close_timeout=5,
                max_size=2**22,
                open_timeout=10,
            ) as ws:
                # Subscribe to matches (real trades) + heartbeat (1Hz keep-alive
                # message even during quiet periods, so the idle timeout doesn't
                # fire spuriously when there's no trading activity for 15+s).
                sub = {"type": "subscribe", "product_ids": ["BTC-USD"],
                       "channels": ["matches", "heartbeat"]}
                await ws.send(json.dumps(sub))
                log.info("COINBASE: subscribed to BTC-USD matches+heartbeat")
                backoff = RECONNECT_BACKOFF_INITIAL
                while True:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=COINBASE_WS_IDLE_TIMEOUT)
                    except asyncio.TimeoutError:
                        log.warning("COINBASE: idle %.0fs, forcing reconnect", COINBASE_WS_IDLE_TIMEOUT)
                        break
                    try:
                        msg = json.loads(raw)
                    except Exception:
                        continue
                    # We get subscriptions/match/last_match/heartbeat messages.
                    # Only "match" and "last_match" carry a trade price.
                    mtype = msg.get("type")
                    if mtype not in ("match", "last_match"):
                        continue
                    price = msg.get("price")
                    ts_iso = msg.get("time")
                    if price is None or ts_iso is None:
                        continue
                    try:
                        # ts_iso example: "2026-05-23T15:12:31.142674Z"
                        ts_dt = datetime.fromisoformat(ts_iso.replace("Z", "+00:00"))
                        ts_ms = int(ts_dt.timestamp() * 1000)
                        state.latest_btc_coinbase_price = float(price)
                        state.latest_btc_coinbase_ts_ms = ts_ms
                    except (ValueError, TypeError):
                        continue
                    await emit_row(state, event_source="btc_coinbase",
                                   event_ts_ms=state.latest_btc_coinbase_ts_ms)

        except (ConnectionClosed, OSError, asyncio.TimeoutError) as e:
            log.warning("COINBASE: disconnected (%s). Reconnect in %.1fs", e, backoff)
        except Exception as e:
            log.exception("COINBASE: unexpected error: %s. Reconnect in %.1fs", e, backoff)

        try:
            await asyncio.wait_for(stop.wait(), timeout=backoff)
        except asyncio.TimeoutError:
            pass
        backoff = min(RECONNECT_BACKOFF_MAX, backoff * 2)


# ---------------------------------------------------------------------------
# Bybit publicTrade — second sub-second BTC price feed (redundancy)
# ---------------------------------------------------------------------------


async def bybit_loop(state: CollectorState, stop: asyncio.Event) -> None:
    """Stream Bybit publicTrade.BTCUSDT and emit one row per trade."""
    backoff = RECONNECT_BACKOFF_INITIAL
    while not stop.is_set():
        try:
            log.info("BYBIT: connecting %s", BYBIT_WS_URL)
            async with websockets.connect(
                BYBIT_WS_URL,
                ping_interval=20,
                ping_timeout=10,
                close_timeout=5,
                max_size=2**22,
                open_timeout=10,
            ) as ws:
                sub = {"op": "subscribe", "args": ["publicTrade.BTCUSDT"]}
                await ws.send(json.dumps(sub))
                log.info("BYBIT: subscribed to publicTrade.BTCUSDT")
                backoff = RECONNECT_BACKOFF_INITIAL

                # Bybit recommends sending ping every 20s to keep the conn alive.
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
                            log.warning("BYBIT: idle %.0fs, forcing reconnect", BYBIT_WS_IDLE_TIMEOUT)
                            break
                        try:
                            msg = json.loads(raw)
                        except Exception:
                            continue
                        if msg.get("op") in ("pong", "subscribe"):
                            continue
                        if not msg.get("topic", "").startswith("publicTrade"):
                            continue
                        trades = msg.get("data") or []
                        for t in trades:
                            # Each trade: {"T":ts_ms,"p":"price","v":"qty","S":"Buy/Sell",...}
                            price = t.get("p")
                            ts_ms = t.get("T")
                            if price is None or ts_ms is None:
                                continue
                            try:
                                state.latest_btc_bybit_price = float(price)
                                state.latest_btc_bybit_ts_ms = int(ts_ms)
                            except (ValueError, TypeError):
                                continue
                            await emit_row(state, event_source="btc_bybit",
                                           event_ts_ms=state.latest_btc_bybit_ts_ms)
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
            log.exception("BYBIT: unexpected error: %s. Reconnect in %.1fs", e, backoff)

        try:
            await asyncio.wait_for(stop.wait(), timeout=backoff)
        except asyncio.TimeoutError:
            pass
        backoff = min(RECONNECT_BACKOFF_MAX, backoff * 2)


# ---------------------------------------------------------------------------
# CLOB Market WebSocket — YES/NO orderbooks
# ---------------------------------------------------------------------------


def _apply_book_snapshot(book: Book, bids: list[dict], asks: list[dict]) -> None:
    """Replace the book from a full 'book' snapshot event."""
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
    """Apply incremental level changes from a 'price_change' event.

    Each change has: price, size, side ('BUY'|'SELL').
    size == 0 means remove that level.
    """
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
        # Wait until we have a market to subscribe to.
        if state.market is None:
            try:
                await asyncio.wait_for(state.market_changed.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                continue

        current_market = state.market
        if current_market is None:
            continue

        yes_id = current_market.yes_token_id
        no_id = current_market.no_token_id
        state.market_changed.clear()
        market_change = False  # set when a new window arrives -> immediate reconnect

        try:
            log.info("CLOB: connecting %s (yes=%s no=%s)", CLOB_MARKET_WS_URL, yes_id[:12]+"...", no_id[:12]+"...")
            async with websockets.connect(
                CLOB_MARKET_WS_URL,
                ping_interval=None,
                close_timeout=5,
                max_size=2**22,
            ) as ws:
                sub = {
                    "type": "market",
                    "assets_ids": [yes_id, no_id],
                    "custom_feature_enabled": True,
                }
                await ws.send(json.dumps(sub))
                log.info("CLOB: subscribed to %d assets", 2)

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
                        # New window: reconnect IN-PROCESS to the new market's tokens.
                        # (Previously this did os._exit(0) for a full process restart,
                        # because the "break & reconnect" path appeared to hang. The
                        # real cause was the CancelledError leak in the finally below
                        # killing this task; with that fixed, in-process reconnect is
                        # clean and keeps the BTC feeds running with no rollover gap.)
                        if state.market is not None and state.market.market_slug != current_market.market_slug:
                            log.info("CLOB: market changed %s -> %s, reconnecting",
                                     current_market.market_slug, state.market.market_slug)
                            market_change = True
                            break

                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
                        except asyncio.TimeoutError:
                            if time.time() - last_msg_ts > WS_IDLE_TIMEOUT:
                                log.warning("CLOB: idle %.0fs, forcing reconnect", WS_IDLE_TIMEOUT)
                                break
                            continue

                        last_msg_ts = time.time()
                        if raw == "PONG" or raw == b"PONG":
                            continue

                        try:
                            payload = json.loads(raw)
                        except Exception:
                            continue

                        # CLOB market channel sends either a single object or a list.
                        events = payload if isinstance(payload, list) else [payload]
                        for evt in events:
                            await _handle_clob_event(state, evt, current_market)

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
            log.exception("CLOB: unexpected error: %s. Reconnect in %.1fs", e, backoff)

        # A market rollover is not an error: reconnect immediately (no backoff).
        if market_change:
            backoff = RECONNECT_BACKOFF_INITIAL
            continue

        try:
            await asyncio.wait_for(stop.wait(), timeout=backoff)
        except asyncio.TimeoutError:
            pass
        backoff = min(RECONNECT_BACKOFF_MAX, backoff * 2)


async def _handle_clob_event(state: CollectorState, evt: dict, mkt: MarketContext) -> None:
    etype = evt.get("event_type")
    asset_id = str(evt.get("asset_id") or "")
    if not etype or not asset_id:
        return

    if asset_id == mkt.yes_token_id:
        book = state.yes_book
        which = "yes"
    elif asset_id == mkt.no_token_id:
        book = state.no_book
        which = "no"
    else:
        return  # stale event from a previous market

    ts_ms = evt.get("timestamp")
    try:
        ts_ms = int(ts_ms) if ts_ms is not None else None
    except (ValueError, TypeError):
        ts_ms = None

    if etype == "book":
        _apply_book_snapshot(book, evt.get("bids", []), evt.get("asks", []))
        await emit_row(state, event_source=f"{which}_book", event_ts_ms=ts_ms)

    elif etype == "price_change":
        changes = evt.get("changes") or evt.get("price_changes") or []
        if not changes:
            # Some payloads put it inline
            changes = [{"price": evt.get("price"), "size": evt.get("size"), "side": evt.get("side")}] \
                      if evt.get("price") is not None else []
        _apply_price_change(book, changes)
        await emit_row(state, event_source=f"{which}_price_change", event_ts_ms=ts_ms)

    elif etype == "last_trade_price":
        try:
            book.last_trade_price = float(evt["price"])
            book.last_trade_ts_ms = ts_ms
        except (KeyError, ValueError, TypeError):
            pass
        await emit_row(state, event_source=f"{which}_trade", event_ts_ms=ts_ms)

    elif etype == "tick_size_change":
        # Doesn't change price state; log it.
        log.info("CLOB: tick_size_change on %s: %s -> %s",
                 which, evt.get("old_tick_size"), evt.get("new_tick_size"))


# ---------------------------------------------------------------------------
# Main orchestration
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

    deadline_task = asyncio.create_task(_deadline(stop, hours))
    discovery_task = asyncio.create_task(market_discovery_loop(state, stop))
    rtds_task = asyncio.create_task(rtds_loop(state, stop))
    chainlink_task = asyncio.create_task(chainlink_loop(state, stop))
    clob_task = asyncio.create_task(clob_loop(state, stop))
    coinbase_task = asyncio.create_task(coinbase_loop(state, stop))
    bybit_task = asyncio.create_task(bybit_loop(state, stop))
    synth_task = asyncio.create_task(synth_tick_loop(state, stop))
    watchdog_task = asyncio.create_task(_watchdog(state, stop))

    tasks = (deadline_task, discovery_task, rtds_task, chainlink_task, clob_task,
             coinbase_task, bybit_task, synth_task, watchdog_task)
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


async def synth_tick_loop(state: CollectorState, stop: asyncio.Event) -> None:
    """Emit a synthetic 'btc_synth' row every ~200ms.

    Real trades from Coinbase/Bybit are bursty: ~20% of seconds have only
    1-2 real ticks. This loop tops up coverage with a snapshot row every
    200ms, guaranteeing ≥5 ticks/sec of BTC price data for backtesting.
    Each row carries the latest known price from every feed (Chainlink,
    Coinbase, Bybit), so the synthetic rows are not fabricated values —
    they just resnapshot what's already in state.
    """
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=0.2)
        except asyncio.TimeoutError:
            pass
        if stop.is_set():
            break
        # Only emit if at least one real BTC tick has arrived (otherwise
        # all price columns would be null and the row carries no info).
        if (state.latest_btc_price is not None
                or state.latest_btc_coinbase_price is not None
                or state.latest_btc_bybit_price is not None):
            await emit_row(state, event_source="btc_synth")


async def _watchdog(state: CollectorState, stop: asyncio.Event) -> None:
    """Force-exit the process if no row is written for WATCHDOG_TIMEOUT seconds.

    Internal WebSocket reconnect logic has historically had edge cases where
    a loop ends up hung after a market rollover or transient TCP reset. The
    cleanest recovery is to terminate the whole process and let the external
    wrapper restart it from scratch — no half-dead state to reason about.
    """
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=WATCHDOG_CHECK_INTERVAL)
        except asyncio.TimeoutError:
            pass
        idle = time.monotonic() - state.last_write_ts
        if idle > WATCHDOG_TIMEOUT:
            log.error("watchdog: %.0fs since last row write; exiting for restart", idle)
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


def main() -> int:
    ap = argparse.ArgumentParser(description="Polymarket BTC 5m tick collector")
    ap.add_argument("--out", type=Path, default=Path("./data"), help="Output directory")
    ap.add_argument("--hours", type=float, default=24.0, help="How many hours to run (0 = forever)")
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
