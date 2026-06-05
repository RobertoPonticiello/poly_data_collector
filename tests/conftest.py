"""Shared fixtures and recorded sample payloads for tests."""

from __future__ import annotations

import pytest

from polymkt_collector.storage.db import Database


@pytest.fixture
def db() -> Database:
    d = Database(":memory:")
    yield d
    d.close()


# --- Recorded WebSocket market-channel payloads (shapes confirmed from docs/DECISIONS) ---

WS_BOOK = {
    "event_type": "book",
    "asset_id": "111111",
    "market": "0xcond",
    "bids": [{"price": "0.40", "size": "100"}, {"price": "0.39", "size": "250"}],
    "asks": [{"price": "0.42", "size": "80"}, {"price": "0.43", "size": "300"}],
    "timestamp": "1748000000000",  # ms
    "hash": "abc123",
}

WS_PRICE_CHANGE = {
    "event_type": "price_change",
    "market": "0xcond",
    "price_changes": [
        {"asset_id": "111111", "price": "0.41", "size": "50", "side": "BUY", "hash": "h1"},
        {"asset_id": "111111", "price": "0.42", "size": "0", "side": "SELL", "hash": "h2"},
    ],
    "timestamp": "1748000005000",
}

WS_LAST_TRADE = {
    "event_type": "last_trade_price",
    "asset_id": "111111",
    "market": "0xcond",
    "price": "0.415",
    "size": "12.5",
    "side": "BUY",
    "timestamp": "1748000006000",  # ms -> 1748000006 s
    "transaction_hash": "0xdeadbeef",
}

WS_BBA = {
    "event_type": "best_bid_ask",
    "asset_id": "111111",
    "market": "0xcond",
    "best_bid": "0.41",
    "best_ask": "0.42",
    "spread": "0.01",
    "timestamp": "1748000007000",
}

WS_NEW_MARKET = {
    "event_type": "new_market",
    "id": "9",
    "market": "0xnewcond",
    "condition_id": "0xnewcond",
    "question": "Will X happen?",
    "slug": "will-x-happen",
    "clob_token_ids": ["222", "333"],
    "outcomes": ["Yes", "No"],
    "tags": [{"slug": "geopolitics"}],
    "active": True,
    "timestamp": "1748000008000",
}

WS_MARKET_RESOLVED = {
    "event_type": "market_resolved",
    "id": "9",
    "market": "0xcond",
    "winning_asset_id": "111111",
    "winning_outcome": "Yes",
    "timestamp": "1748000009000",
}


@pytest.fixture
def ws_samples() -> dict:
    return {
        "book": WS_BOOK,
        "price_change": WS_PRICE_CHANGE,
        "last_trade_price": WS_LAST_TRADE,
        "best_bid_ask": WS_BBA,
        "new_market": WS_NEW_MARKET,
        "market_resolved": WS_MARKET_RESOLVED,
    }
