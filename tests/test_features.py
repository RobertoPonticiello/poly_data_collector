"""Volume z-score, EWMA, and divergence-flag math."""

from __future__ import annotations

from polymkt_collector.config import FeaturesConfig
from polymkt_collector.features import compute_features


def _bucket(ts, vol, popen, pclose, token="T1", bs=60):
    return {
        "token_id": token, "bucket_start_ts": ts, "bucket_seconds": bs,
        "volume": vol, "price_open": popen, "price_close": pclose,
    }


def _cfg(**kw):
    base = dict(bucket_seconds=[60], baseline_window=5, ewma_halflife=3,
                zscore_threshold=3.0, price_change_threshold=0.02)
    base.update(kw)
    return FeaturesConfig(**base)


def test_zscore_and_divergence_flag():
    # Five quiet baseline buckets (slightly varying so std>0), then a big volume spike
    # with price essentially unchanged -> high z-score + small |Δprice| => DIVERGENCE.
    buckets = [
        _bucket(0, 10, 0.50, 0.50),
        _bucket(60, 11, 0.50, 0.50),
        _bucket(120, 9, 0.50, 0.50),
        _bucket(180, 10, 0.50, 0.50),
        _bucket(240, 12, 0.50, 0.50),
        _bucket(300, 1000, 0.50, 0.505),  # spike, tiny price move (0.005 <= 0.02)
    ]
    feats = compute_features(buckets, _cfg())
    spike = feats[-1]
    assert spike["vol_zscore"] > 3.0
    assert spike["abs_price_change"] <= 0.02
    assert spike["divergence_flag"] is True
    # Baseline buckets are not flagged.
    assert all(f["divergence_flag"] is False for f in feats[:5])


def test_no_divergence_when_price_moves():
    buckets = [
        _bucket(0, 10, 0.50, 0.50),
        _bucket(60, 11, 0.50, 0.50),
        _bucket(120, 9, 0.50, 0.50),
        _bucket(180, 10, 0.50, 0.50),
        _bucket(240, 12, 0.50, 0.50),
        _bucket(300, 1000, 0.50, 0.70),  # spike WITH a big price move
    ]
    feats = compute_features(buckets, _cfg())
    spike = feats[-1]
    assert spike["vol_zscore"] > 3.0
    assert spike["abs_price_change"] > 0.02
    assert spike["divergence_flag"] is False  # price moved => not the "quiet" anomaly


def test_zscore_zero_when_no_variance():
    # Constant volume => std 0 => zscore defined as 0 (no divide-by-zero).
    buckets = [_bucket(i * 60, 10, 0.5, 0.5) for i in range(6)]
    feats = compute_features(buckets, _cfg())
    assert all(f["vol_zscore"] == 0.0 for f in feats)
    assert all(f["divergence_flag"] is False for f in feats)


def test_ewma_tracks_series():
    buckets = [_bucket(i * 60, v, 0.5, 0.5) for i, v in enumerate([10, 10, 10, 100])]
    feats = compute_features(buckets, _cfg(ewma_halflife=1))
    # First EWMA equals first volume; it should rise toward the spike.
    assert feats[0]["vol_ewma"] == 10
    assert feats[-1]["vol_ewma"] > feats[-2]["vol_ewma"]


def test_close_to_close_price_change():
    buckets = [
        _bucket(0, 10, 0.50, 0.52),
        _bucket(60, 10, 0.52, 0.55),
    ]
    feats = compute_features(buckets, _cfg())
    # First bucket: no previous close -> within-bucket open->close (0.52-0.50).
    assert round(feats[0]["price_change"], 4) == 0.02
    # Second bucket: close-to-close (0.55 - 0.52).
    assert round(feats[1]["price_change"], 4) == 0.03
