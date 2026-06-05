"""WebSocket market-channel client (read-only real-time data).

Split into a pure parser (`parse_ws_payload`, easily unit-tested with recorded payloads)
and a robust connection manager (`MarketChannel`) with PING heartbeat, auto-reconnect with
exponential backoff, and resubscribe.
"""

from __future__ import annotations

import asyncio
import json
import random
from collections.abc import Awaitable, Callable
from typing import Any

import websockets

from ..logging_setup import get_logger

log = get_logger("ws")

WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

KNOWN_EVENTS = {
    "book", "price_change", "last_trade_price", "best_bid_ask",
    "tick_size_change", "new_market", "market_resolved",
}


def build_subscribe_message(
    asset_ids: list[str], *, custom_feature_enabled: bool = True, level: int = 2,
    initial_dump: bool = True,
) -> dict[str, Any]:
    return {
        "assets_ids": asset_ids,
        "type": "market",
        "initial_dump": initial_dump,
        "level": level,
        "custom_feature_enabled": custom_feature_enabled,
    }


def parse_ws_payload(raw: str | bytes) -> list[dict[str, Any]]:
    """Decode a raw WS frame into a list of message dicts.

    Handles: plain-text PONG/PING (ignored), a single JSON object, or a JSON array of
    objects. Non-event JSON is dropped. Never raises on malformed input.
    """
    if isinstance(raw, bytes):
        try:
            raw = raw.decode("utf-8")
        except UnicodeDecodeError:
            return []
    text = raw.strip()
    if not text or text in ("PONG", "PING"):
        return []
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        return []
    items = data if isinstance(data, list) else [data]
    out: list[dict[str, Any]] = []
    for item in items:
        if isinstance(item, dict) and item.get("event_type"):
            out.append(item)
    return out


MessageHandler = Callable[[dict[str, Any]], Awaitable[None]]


class MarketChannel:
    """Manages one WebSocket connection subscribed to a batch of asset ids."""

    def __init__(
        self, asset_ids: list[str], handler: MessageHandler, *,
        url: str = WS_URL, custom_feature_enabled: bool = True,
        ping_interval: float = 10.0, reconnect_base: float = 1.0,
        reconnect_max: float = 60.0, on_reconnect=None,
    ):
        self.asset_ids = asset_ids
        self.handler = handler
        self.url = url
        self.custom_feature_enabled = custom_feature_enabled
        self.ping_interval = ping_interval
        self.reconnect_base = reconnect_base
        self.reconnect_max = reconnect_max
        self.on_reconnect = on_reconnect  # callable() invoked after each successful (re)subscribe
        self._stop = asyncio.Event()
        self.reconnect_count = 0
        self.message_count = 0
        self.connected = False

    def stop(self) -> None:
        self._stop.set()

    async def _recv_loop(self, ws) -> None:
        """Receive messages, sending a text PING on idle, and exit promptly on stop.

        Races each recv against the stop event so shutdown is immediate even when the
        socket is quiet (rather than waiting for the next inbound message).
        """
        stop_wait = asyncio.ensure_future(self._stop.wait())
        try:
            while not self._stop.is_set():
                recv = asyncio.ensure_future(ws.recv())
                done, _ = await asyncio.wait(
                    {recv, stop_wait}, timeout=self.ping_interval,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if stop_wait in done:
                    recv.cancel()
                    break
                if recv not in done:  # idle -> heartbeat, then re-check stop
                    recv.cancel()
                    await ws.send("PING")
                    continue
                raw = recv.result()  # may raise ConnectionClosed -> caller reconnects
                for msg in parse_ws_payload(raw):
                    self.message_count += 1
                    await self.handler(msg)
        finally:
            stop_wait.cancel()

    async def run(self) -> None:
        attempt = 0
        while not self._stop.is_set():
            try:
                async with websockets.connect(
                    self.url, ping_interval=None, max_size=8 * 1024 * 1024,
                    open_timeout=30, close_timeout=10,
                ) as ws:
                    sub = build_subscribe_message(
                        self.asset_ids, custom_feature_enabled=self.custom_feature_enabled
                    )
                    await ws.send(json.dumps(sub))
                    self.connected = True
                    attempt = 0
                    if self.on_reconnect:
                        self.on_reconnect()
                    log.info("ws_connected", assets=len(self.asset_ids),
                             reconnects=self.reconnect_count)
                    await self._recv_loop(ws)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # connection drop, DNS, handshake, etc.
                self.connected = False
                if self._stop.is_set():
                    break
                attempt += 1
                self.reconnect_count += 1
                wait = min(self.reconnect_max, self.reconnect_base * (2 ** (attempt - 1)))
                wait += random.uniform(0, 0.5)
                log.warning("ws_reconnect", error=str(e)[:160], attempt=attempt,
                            wait=round(wait, 2))
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=wait)
                except asyncio.TimeoutError:
                    pass
            else:
                self.connected = False
                if not self._stop.is_set():
                    # Clean close without exception: brief pause then reconnect.
                    self.reconnect_count += 1
                    await asyncio.sleep(self.reconnect_base)
        log.info("ws_stopped", messages=self.message_count, reconnects=self.reconnect_count)
