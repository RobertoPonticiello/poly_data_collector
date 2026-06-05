"""Real-time ingestion via the WebSocket market channel.

Subscribes to all tracked token ids (batched across a small pool of connections), and
persists: trades (last_trade_price), periodic order-book snapshots (reconstructed from
`book` snapshots + `price_change` deltas), best_bid_ask quotes, and lifecycle events
(tick_size_change / new_market / market_resolved). Auto-reconnects with backoff and
resubscribes; trades are de-duplicated against backfilled data by trade_uid.

Order-book depth has no REST history, so capturing it live here is the only way to retain it.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Any

from .clients.ws import MarketChannel
from .config import Config
from .logging_setup import get_logger
from .storage.db import Database
from .storage.models import BookSnapshot, Trade
from .util import now_utc_seconds, to_float, to_utc_seconds

log = get_logger("realtime")

NewMarketCallback = Callable[[dict[str, Any]], Awaitable[None]]


class _BookState:
    __slots__ = ("bids", "asks", "last_persist")

    def __init__(self):
        self.bids: dict[str, float] = {}  # price -> size
        self.asks: dict[str, float] = {}
        self.last_persist: float = 0.0


class Realtime:
    def __init__(self, db: Database, config: Config, on_new_market: NewMarketCallback | None = None):
        self.db = db
        self.config = config
        self.on_new_market = on_new_market
        self._books: dict[str, _BookState] = {}
        self._channels: list[MarketChannel] = []
        self.stats = {"trades": 0, "books": 0, "bba": 0, "lifecycle": 0, "price_changes": 0}

    # ----------------------------------------------------------- dispatch
    async def handle(self, msg: dict[str, Any]) -> None:
        et = msg.get("event_type")
        try:
            if et == "last_trade_price":
                self._on_last_trade(msg)
            elif et == "book":
                self._on_book(msg)
            elif et == "price_change":
                self._on_price_change(msg)
            elif et == "best_bid_ask":
                self._on_best_bid_ask(msg)
            elif et in ("tick_size_change", "new_market", "market_resolved"):
                await self._on_lifecycle(et, msg)
        except Exception as e:  # never let one bad message kill the stream
            log.warning("ws_handle_error", etype=et, error=str(e)[:160])

    def _on_last_trade(self, msg: dict[str, Any]) -> None:
        trade = Trade.from_ws_last_trade(msg)
        if trade.token_id and trade.ts:
            self.db.upsert_trades([trade])
            self.stats["trades"] += 1

    def _book_for(self, token_id: str) -> _BookState:
        st = self._books.get(token_id)
        if st is None:
            st = _BookState()
            self._books[token_id] = st
        return st

    def _on_book(self, msg: dict[str, Any]) -> None:
        token = str(msg.get("asset_id"))
        st = self._book_for(token)
        st.bids = {str(b["price"]): to_float(b["size"], 0.0) for b in msg.get("bids", []) or []}
        st.asks = {str(a["price"]): to_float(a["size"], 0.0) for a in msg.get("asks", []) or []}
        ts = to_utc_seconds(msg.get("timestamp")) or now_utc_seconds()
        self._maybe_persist_book(token, ts, source="ws_book", hash_=msg.get("hash"))

    def _on_price_change(self, msg: dict[str, Any]) -> None:
        ts = to_utc_seconds(msg.get("timestamp")) or now_utc_seconds()
        changes = msg.get("price_changes") or []
        touched: set[str] = set()
        for ch in changes:
            token = str(ch.get("asset_id"))
            st = self._book_for(token)
            price = str(ch.get("price"))
            size = to_float(ch.get("size"), 0.0) or 0.0
            side = (ch.get("side") or "").upper()
            book = st.bids if side == "BUY" else st.asks
            if size <= 0:
                book.pop(price, None)  # level removed
            else:
                book[price] = size
            touched.add(token)
            self.stats["price_changes"] += 1
        for token in touched:
            self._maybe_persist_book(token, ts, source="ws_book", hash_=msg.get("hash"))

    def _maybe_persist_book(self, token_id: str, ts: int, *, source: str, hash_: str | None) -> None:
        st = self._book_for(token_id)
        now = time.monotonic()
        if now - st.last_persist < self.config.websocket.book_snapshot_min_interval_seconds:
            return
        st.last_persist = now
        bids = sorted(((float(p), s) for p, s in st.bids.items() if s > 0), reverse=True)
        asks = sorted((float(p), s) for p, s in st.asks.items() if s > 0)
        best_bid = bids[0][0] if bids else None
        best_ask = asks[0][0] if asks else None
        spread = (best_ask - best_bid) if (best_bid is not None and best_ask is not None) else None
        self.db.insert_book_snapshot(
            BookSnapshot(
                token_id=token_id, ts=ts,
                bids=[{"price": p, "size": s} for p, s in bids],
                asks=[{"price": p, "size": s} for p, s in asks],
                best_bid=best_bid, best_ask=best_ask, spread=spread, hash=hash_, source=source,
            )
        )
        self.stats["books"] += 1

    def _on_best_bid_ask(self, msg: dict[str, Any]) -> None:
        ts = to_utc_seconds(msg.get("timestamp")) or now_utc_seconds()
        self.db.insert_book_snapshot(
            BookSnapshot(
                token_id=str(msg.get("asset_id")), ts=ts, bids=[], asks=[],
                best_bid=to_float(msg.get("best_bid")), best_ask=to_float(msg.get("best_ask")),
                spread=to_float(msg.get("spread")), source="ws_bba",
            )
        )
        self.stats["bba"] += 1

    async def _on_lifecycle(self, event_type: str, msg: dict[str, Any]) -> None:
        ts = to_utc_seconds(msg.get("timestamp")) or now_utc_seconds()
        condition_id = msg.get("market") or msg.get("condition_id")
        token_id = msg.get("asset_id")
        self.db.insert_lifecycle_event(condition_id, token_id, event_type, msg, ts)
        self.stats["lifecycle"] += 1
        log.info("lifecycle_event", etype=event_type, condition=condition_id)
        if event_type == "new_market" and self.on_new_market:
            await self.on_new_market(msg)

    # ----------------------------------------------------------------- run
    async def run(self, token_ids: list[str] | None = None) -> None:
        tokens = token_ids if token_ids is not None else self.db.get_tracked_token_ids()
        tokens = sorted(set(tokens))
        if not tokens:
            log.warning("ws_no_tokens", msg="No tracked tokens to stream; run discovery first.")
            return
        ws = self.config.websocket
        batches = [
            tokens[i : i + ws.max_assets_per_connection]
            for i in range(0, len(tokens), ws.max_assets_per_connection)
        ]
        log.info("ws_start", tokens=len(tokens), connections=len(batches))
        self._channels = [
            MarketChannel(
                batch, self.handle, url=ws.url,
                custom_feature_enabled=ws.custom_feature_enabled,
                ping_interval=ws.ping_interval_seconds,
                reconnect_base=ws.reconnect_base_seconds,
                reconnect_max=ws.reconnect_max_seconds,
            )
            for batch in batches
        ]
        await asyncio.gather(*(c.run() for c in self._channels))

    def stop(self) -> None:
        for c in self._channels:
            c.stop()

    @property
    def reconnect_count(self) -> int:
        return sum(c.reconnect_count for c in self._channels)
