"""Idempotent writes: re-running never duplicates or corrupts rows."""

from __future__ import annotations

from polymkt_collector.storage.db import Database, trade_uid
from polymkt_collector.storage.models import Market, NewsArticle, PricePoint, Trade


def _market():
    return Market.from_gamma(
        {
            "conditionId": "0xcond1",
            "id": "1",
            "slug": "test-market",
            "question": "Q?",
            "description": "rules",
            "clobTokenIds": '["111", "222"]',  # JSON-encoded string quirk
            "outcomes": '["Yes", "No"]',
            "endDate": "2026-04-22T00:00:00Z",
            "volume": "100.5",
            "closed": False,
            "active": True,
            "negRisk": False,
        },
        event_slug="ev",
        event_tags=["iran"],
    )


def test_market_parse_handles_json_string_fields():
    m = _market()
    assert m.token_id_yes == "111"
    assert m.token_id_no == "222"
    assert m.outcomes == ["Yes", "No"]
    assert m.token_ids == ["111", "222"]
    assert m.end_date is not None


def test_market_upsert_idempotent(db: Database):
    m = _market()
    db.upsert_markets([m], topics=["us-iran"])
    db.upsert_markets([m], topics=["us-iran"])  # second time must not duplicate
    rows = db.get_markets()
    assert len(rows) == 1
    assert rows[0]["token_id_yes"] == "111"
    assert rows[0]["question"] == "Q?"


def test_price_history_idempotent_and_updates(db: Database):
    pts = [PricePoint(token_id="111", ts=1000, price=0.5),
           PricePoint(token_id="111", ts=1060, price=0.6)]
    db.upsert_price_history(pts)
    db.upsert_price_history(pts)  # duplicate PK (token_id, ts) -> no growth
    rows = db.execute("SELECT * FROM price_history ORDER BY ts")
    assert len(rows) == 2
    # Upsert updates price on conflict.
    db.upsert_price_history([PricePoint(token_id="111", ts=1000, price=0.55)])
    rows = db.execute("SELECT price FROM price_history WHERE token_id='111' AND ts=1000")
    assert rows[0]["price"] == 0.55


def test_trade_uid_stable_and_dedup(db: Database):
    t = Trade(transaction_hash="0xabc", token_id="111", side="BUY", price=0.4,
              size=10, proxy_wallet="0xw", ts=1000, condition_id="0xcond1")
    assert trade_uid(t) == trade_uid(t)  # deterministic
    n1 = db.upsert_trades([t])
    n2 = db.upsert_trades([t])  # same natural key -> ignored
    assert n1 == 1
    assert n2 == 0
    assert db.execute("SELECT COUNT(*) AS c FROM trades")[0]["c"] == 1
    assert db.duplicate_trade_count() == 0


def test_news_unique_per_market_url(db: Database):
    a = NewsArticle(market_condition_id="0xcond1", title="t", url="http://x/1",
                    domain="x", published_ts=1000, source="gdelt")
    assert db.upsert_news([a]) == 1
    assert db.upsert_news([a]) == 0  # UNIQUE(market_condition_id, url)
    # Same url, different market -> allowed.
    b = a.model_copy(update={"market_condition_id": "0xcond2"})
    assert db.upsert_news([b]) == 1


def test_checkpoints_roundtrip(db: Database):
    assert db.get_checkpoint("price", "111") is None
    db.set_checkpoint("price", "111", "1700000000")
    assert db.get_checkpoint("price", "111") == "1700000000"
    db.set_checkpoint("price", "111", "1700000060")  # overwrite
    assert db.get_checkpoint("price", "111") == "1700000060"


def test_volume_buckets_and_features_upsert(db: Database):
    row = {"token_id": "111", "bucket_start_ts": 960, "bucket_seconds": 60, "volume": 10.0,
           "notional": 4.0, "trade_count": 2, "buy_size": 6.0, "sell_size": 4.0, "vwap": 0.4}
    db.upsert_volume_buckets([row])
    db.upsert_volume_buckets([row])  # idempotent on PK
    assert db.execute("SELECT COUNT(*) AS c FROM volume_buckets")[0]["c"] == 1

    feat = {"token_id": "111", "bucket_start_ts": 960, "bucket_seconds": 60, "volume": 10.0,
            "vol_mean": 5.0, "vol_std": 1.0, "vol_zscore": 5.0, "vol_ewma": 8.0,
            "price_open": 0.4, "price_close": 0.41, "price_change": 0.01,
            "abs_price_change": 0.01, "divergence_flag": True}
    db.upsert_features([feat])
    db.upsert_features([feat])
    rows = db.execute("SELECT * FROM features")
    assert len(rows) == 1
    assert rows[0]["divergence_flag"] == 1
