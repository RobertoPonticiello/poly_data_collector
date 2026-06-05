"""Derived metrics: trade->volume-bucket aggregation and per-bucket features.

Pure functions (no I/O) for the math so they are unit-testable, plus a `FeatureEngine`
that reads trades from the DB, writes `volume_buckets`, and writes `features`.

Read-only analytics: we compute and STORE metrics. We never trigger any action.
"""

from __future__ import annotations

import math
from typing import Any

from .config import Config, FeaturesConfig
from .logging_setup import get_logger
from .storage.db import Database
from .util import floor_bucket

log = get_logger("features")


def aggregate_trades_to_buckets(
    trades: list[dict[str, Any]], bucket_seconds: int
) -> list[dict[str, Any]]:
    """Aggregate trades (each with ts, size, price, side) into fixed time buckets.

    Returns one dict per non-empty bucket, sorted by bucket_start_ts, with:
      token_id, bucket_start_ts, bucket_seconds, volume, notional, trade_count,
      buy_size, sell_size, vwap, price_open, price_close.
    Assumes all trades belong to a single token (caller groups by token).
    """
    buckets: dict[int, dict[str, Any]] = {}
    # Sort by ts so price_open/price_close are correct.
    for t in sorted(trades, key=lambda r: (r["ts"] if r["ts"] is not None else 0)):
        ts = t.get("ts")
        size = t.get("size")
        price = t.get("price")
        if ts is None or size is None or price is None:
            continue
        size = float(size)
        price = float(price)
        start = floor_bucket(int(ts), bucket_seconds)
        b = buckets.get(start)
        if b is None:
            b = {
                "token_id": t.get("token_id"),
                "bucket_start_ts": start,
                "bucket_seconds": bucket_seconds,
                "volume": 0.0,
                "notional": 0.0,
                "trade_count": 0,
                "buy_size": 0.0,
                "sell_size": 0.0,
                "price_open": price,
                "price_close": price,
            }
            buckets[start] = b
        b["volume"] += size
        b["notional"] += size * price
        b["trade_count"] += 1
        if (t.get("side") or "").upper() == "BUY":
            b["buy_size"] += size
        else:
            b["sell_size"] += size
        b["price_close"] = price  # trades are time-sorted
    out = []
    for b in sorted(buckets.values(), key=lambda r: r["bucket_start_ts"]):
        b["vwap"] = (b["notional"] / b["volume"]) if b["volume"] else None
        out.append(b)
    return out


def _population_std(values: list[float], mean: float) -> float:
    if len(values) < 2:
        return 0.0
    var = sum((v - mean) ** 2 for v in values) / len(values)
    return math.sqrt(var)


def compute_features(
    buckets: list[dict[str, Any]], cfg: FeaturesConfig
) -> list[dict[str, Any]]:
    """Compute per-bucket features from a time-sorted list of buckets for one token.

    - vol_mean/vol_std over the trailing `baseline_window` buckets EXCLUDING the current one.
    - vol_zscore = (volume - vol_mean) / vol_std  (0 when std == 0).
    - vol_ewma with the configured half-life (in buckets).
    - price_change = price_close - previous bucket's price_close (close-to-close);
      falls back to within-bucket (close - open) for the first bucket.
    - divergence_flag = (vol_zscore >= zscore_threshold) AND
                        (|price_change| <= price_change_threshold).
    """
    buckets = sorted(buckets, key=lambda r: r["bucket_start_ts"])
    volumes = [float(b["volume"]) for b in buckets]
    W = cfg.baseline_window
    alpha = 1.0 - 0.5 ** (1.0 / cfg.ewma_halflife) if cfg.ewma_halflife > 0 else 1.0

    out: list[dict[str, Any]] = []
    ewma: float | None = None
    prev_close: float | None = None
    for i, b in enumerate(buckets):
        vol = volumes[i]
        window = volumes[max(0, i - W):i]  # trailing, excludes current
        if window:
            mean = sum(window) / len(window)
            std = _population_std(window, mean)
        else:
            mean, std = 0.0, 0.0
        zscore = (vol - mean) / std if std > 0 else 0.0

        ewma = vol if ewma is None else (alpha * vol + (1 - alpha) * ewma)

        close = b.get("price_close")
        open_ = b.get("price_open")
        if prev_close is not None and close is not None:
            price_change = close - prev_close
        elif close is not None and open_ is not None:
            price_change = close - open_
        else:
            price_change = None
        abs_change = abs(price_change) if price_change is not None else None
        if close is not None:
            prev_close = close

        divergence = bool(
            zscore >= cfg.zscore_threshold
            and abs_change is not None
            and abs_change <= cfg.price_change_threshold
        )
        out.append(
            {
                "token_id": b["token_id"],
                "bucket_start_ts": b["bucket_start_ts"],
                "bucket_seconds": b["bucket_seconds"],
                "volume": vol,
                "vol_mean": mean,
                "vol_std": std,
                "vol_zscore": zscore,
                "vol_ewma": ewma,
                "price_open": open_,
                "price_close": close,
                "price_change": price_change,
                "abs_price_change": abs_change,
                "divergence_flag": divergence,
            }
        )
    return out


class FeatureEngine:
    def __init__(self, db: Database, config: Config):
        self.db = db
        self.config = config

    def run_for_token(self, token_id: str) -> dict[str, int]:
        trades = self.db.get_trades_for_token(token_id)
        n_buckets = 0
        n_features = 0
        n_div = 0
        for bs in self.config.features.bucket_seconds:
            buckets = aggregate_trades_to_buckets(trades, bs)
            if not buckets:
                continue
            self.db.upsert_volume_buckets(buckets)
            n_buckets += len(buckets)
            feats = compute_features(buckets, self.config.features)
            self.db.upsert_features(feats)
            n_features += len(feats)
            n_div += sum(1 for f in feats if f["divergence_flag"])
        return {"buckets": n_buckets, "features": n_features, "divergences": n_div}

    def run(self, token_ids: list[str] | None = None) -> dict[str, int]:
        tokens = token_ids if token_ids is not None else self.db.get_tracked_token_ids()
        totals = {"tokens": 0, "buckets": 0, "features": 0, "divergences": 0}
        for tok in tokens:
            r = self.run_for_token(tok)
            if r["buckets"]:
                totals["tokens"] += 1
                totals["buckets"] += r["buckets"]
                totals["features"] += r["features"]
                totals["divergences"] += r["divergences"]
        log.info("features_complete", **totals)
        return totals
