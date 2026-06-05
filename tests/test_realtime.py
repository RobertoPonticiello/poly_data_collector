"""Realtime dispatch: book reconstruction from snapshot + deltas, trade & lifecycle writes."""

from __future__ import annotations

from polymkt_collector.backfill import price_windows
from polymkt_collector.config import Config
from polymkt_collector.realtime import Realtime
from polymkt_collector.storage.db import Database


def _config() -> Config:
    cfg = Config()
    cfg.websocket.book_snapshot_min_interval_seconds = 0.0  # persist every update in test
    return cfg


async def test_book_then_price_change_reconstruction(db: Database, ws_samples):
    rt = Realtime(db, _config())
    await rt.handle(ws_samples["book"])
    await rt.handle(ws_samples["price_change"])

    snaps = db.execute("SELECT * FROM book_snapshots ORDER BY id")
    assert len(snaps) >= 2
    last = snaps[-1]
    # After price_change: BUY 0.41 added; SELL 0.42 removed (size 0).
    assert last["best_bid"] == 0.41
    assert last["best_ask"] == 0.43
    assert round(last["spread"], 4) == 0.02
    assert last["source"] == "ws_book"


async def test_last_trade_persisted(db: Database, ws_samples):
    rt = Realtime(db, _config())
    await rt.handle(ws_samples["last_trade_price"])
    trades = db.execute("SELECT * FROM trades")
    assert len(trades) == 1
    assert trades[0]["token_id"] == "111111"
    assert trades[0]["ts"] == 1748000006
    assert trades[0]["source"] == "ws"
    assert rt.stats["trades"] == 1


async def test_best_bid_ask_snapshot(db: Database, ws_samples):
    rt = Realtime(db, _config())
    await rt.handle(ws_samples["best_bid_ask"])
    snaps = db.execute("SELECT * FROM book_snapshots WHERE source='ws_bba'")
    assert len(snaps) == 1
    assert snaps[0]["best_bid"] == 0.41
    assert snaps[0]["best_ask"] == 0.42


async def test_lifecycle_events_stored(db: Database, ws_samples):
    rt = Realtime(db, _config())
    await rt.handle(ws_samples["new_market"])
    await rt.handle(ws_samples["market_resolved"])
    rows = db.execute("SELECT event_type FROM lifecycle_events ORDER BY id")
    assert {r["event_type"] for r in rows} == {"new_market", "market_resolved"}


async def test_bad_message_does_not_raise(db: Database):
    rt = Realtime(db, _config())
    await rt.handle({"event_type": "book"})  # missing fields
    await rt.handle({"event_type": "unknown_type"})
    # No exception => pass; nothing required to be stored.


def test_price_windows_cover_range_without_exceeding_cap():
    # fidelity 1 min, max 9000 points => 540000s windows.
    windows = list(price_windows(0, 1_000_000, fidelity_min=1, max_points=9000))
    assert windows[0][0] == 0
    assert windows[-1][1] == 1_000_000
    # contiguous, non-overlapping
    for (s1, e1), (s2, e2) in zip(windows, windows[1:]):
        assert e1 == s2
    # each window's point count stays under the cap
    for s, e in windows:
        assert (e - s) / 60 <= 9000


def test_price_windows_single_when_small():
    windows = list(price_windows(100, 200, fidelity_min=60, max_points=9000))
    assert windows == [(100, 200)]
