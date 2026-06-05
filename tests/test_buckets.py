"""Trade -> volume-bucket aggregation."""

from __future__ import annotations

from polymkt_collector.features import aggregate_trades_to_buckets


def _trade(ts, size, price, side, token="T1"):
    return {"token_id": token, "ts": ts, "size": size, "price": price, "side": side}


def test_single_bucket_aggregation():
    # All within the same 60s bucket [960, 1020).
    trades = [
        _trade(960, 10, 0.40, "BUY"),
        _trade(980, 5, 0.42, "SELL"),
        _trade(1010, 5, 0.44, "BUY"),
    ]
    buckets = aggregate_trades_to_buckets(trades, 60)
    assert len(buckets) == 1
    b = buckets[0]
    assert b["bucket_start_ts"] == 960
    assert b["bucket_seconds"] == 60
    assert b["volume"] == 20
    assert b["trade_count"] == 3
    assert b["buy_size"] == 15
    assert b["sell_size"] == 5
    # notional = 10*.4 + 5*.42 + 5*.44 = 4 + 2.1 + 2.2 = 8.3
    assert round(b["notional"], 6) == 8.3
    assert round(b["vwap"], 6) == round(8.3 / 20, 6)
    assert b["price_open"] == 0.40  # earliest trade
    assert b["price_close"] == 0.44  # latest trade


def test_multiple_buckets_and_ordering():
    trades = [
        _trade(1010, 5, 0.44, "BUY"),    # bucket 960
        _trade(960, 10, 0.40, "BUY"),    # bucket 960
        _trade(1300, 7, 0.50, "SELL"),   # bucket 1260
    ]
    buckets = aggregate_trades_to_buckets(trades, 60)
    assert [b["bucket_start_ts"] for b in buckets] == [960, 1260]
    assert buckets[0]["volume"] == 15
    assert buckets[1]["volume"] == 7
    # price_open of bucket 960 is the earliest by TS (the 960 trade), not input order.
    assert buckets[0]["price_open"] == 0.40
    assert buckets[0]["price_close"] == 0.44


def test_bucket_size_300():
    trades = [_trade(900, 1, 0.5, "BUY"), _trade(1100, 1, 0.5, "SELL")]
    # 300s buckets: 900 -> 900, 1100 -> 900 (both in [900,1200))
    buckets = aggregate_trades_to_buckets(trades, 300)
    assert len(buckets) == 1
    assert buckets[0]["bucket_start_ts"] == 900
    assert buckets[0]["trade_count"] == 2


def test_skips_incomplete_trades():
    trades = [_trade(960, None, 0.4, "BUY"), _trade(960, 5, None, "BUY"), _trade(960, 3, 0.4, "BUY")]
    buckets = aggregate_trades_to_buckets(trades, 60)
    assert len(buckets) == 1
    assert buckets[0]["volume"] == 3
    assert buckets[0]["trade_count"] == 1


def test_empty():
    assert aggregate_trades_to_buckets([], 60) == []
