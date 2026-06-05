"""Configuration models and loader (pydantic v2 + YAML + .env)."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field


class TopicConfig(BaseModel):
    """A single topic to track."""

    name: str
    tags: list[str] = Field(default_factory=list)  # tag slugs/labels, resolved at runtime
    search: list[str] = Field(default_factory=list)  # free-text /public-search seeds
    event_slugs: list[str] = Field(default_factory=list)
    market_slugs: list[str] = Field(default_factory=list)
    news_keywords: list[str] = Field(default_factory=list)  # override derived keywords
    include_closed: bool = True  # also discover resolved/historical markets


class DiscoveryConfig(BaseModel):
    # Safety caps so a single tag (e.g. geopolitics) can't pull tens of thousands of events.
    max_events_per_query: int = 500
    search_limit_per_type: int = 50
    related_tags: bool = False


class RateLimitConfig(BaseModel):
    # Fraction of the official per-endpoint budget we allow ourselves to use.
    safety_fraction: float = 0.5
    max_retries: int = 6
    backoff_base: float = 0.5
    backoff_max: float = 30.0


class BackfillConfig(BaseModel):
    start_date: str | None = None  # ISO date; None => full history (interval=max)
    price_fidelity_minutes: int = 1  # default 1-min granularity
    price_window_max_points: int = 9000  # stay under the ~10k response cap
    trades_page_limit: int = 500  # per /trades call
    trades_max_offset: int = 3000  # Data API hard cap (400 past offset 3000)
    use_batch_prices: bool = True
    batch_size: int = 20  # /batch-prices-history max
    bucket_seconds: list[int] = Field(default_factory=lambda: [60, 300])
    max_markets: int | None = None  # cap markets per backfill run (None = all)


class FeaturesConfig(BaseModel):
    bucket_seconds: list[int] = Field(default_factory=lambda: [60, 300])
    baseline_window: int = 60  # trailing buckets for mean/std
    ewma_halflife: int = 20  # in buckets
    zscore_threshold: float = 3.0
    price_change_threshold: float = 0.02  # |Δprice| considered "small"


class ShocksConfig(BaseModel):
    """Capture the price dynamics around sudden, news-triggered moves ('shocks').

    Detects the steepest price move per market, then backfills a window of
    [trigger - window_hours, trigger + window_hours] at fine fidelity so the absorption of
    the triggering news (missile/strike/ceasefire break, etc.) can be studied minute-by-minute.
    """

    window_hours: int = 24  # capture this many hours before AND after the trigger
    detect_fidelity_minutes: int = 60  # coarse pass to locate the trigger hour
    fine_fidelity_minutes: int = 1  # fine pass within the window
    detect_window_hours: float = 6.0  # a 'sudden' move is measured over <= this span
    min_move: float = 0.30  # minimum |Δprice| to count as a shock
    max_events: int = 8  # cap captured shocks per run
    settle_tolerance: float = 0.05  # |p - settled| within this counts as 'absorbed'
    min_stable_minutes: int = 30  # settle must persist >= this long to count as absorbed
    slug_keywords: list[str] = Field(
        default_factory=lambda: [
            "strike", "missile", "attack", "ceasefire", "invade", "war", "nuclear",
            "hormuz", "enter-iran", "bomb", "regime", "troops", "blockade", "hezbollah",
        ]
    )
    max_candidates: int = 280  # cap markets scanned for shocks (by volume)
    capture_trades: bool = True  # also pull/aggregate trades within the window


class WebSocketConfig(BaseModel):
    url: str = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    max_assets_per_connection: int = 400
    ping_interval_seconds: float = 10.0
    reconnect_base_seconds: float = 1.0
    reconnect_max_seconds: float = 60.0
    book_snapshot_min_interval_seconds: float = 5.0  # throttle persisted book snapshots
    custom_feature_enabled: bool = True  # best_bid_ask, new_market, market_resolved


class NewsConfig(BaseModel):
    source: str = "gdelt"
    enabled: bool = True
    min_interval_seconds: float = 5.0  # GDELT: 1 req / 5s per IP
    max_records: int = 250  # GDELT per-call cap
    language: str | None = "english"
    lookback_days_if_unknown: int = 90
    max_lookback_days: int = 100  # GDELT DOC 2.0 only covers a rolling ~3-month window
    window_days: int = 30  # split a market lifespan into windows to beat the 250-article cap
    max_markets_per_topic: int = 25  # attach topic news to top-N markets by volume (bounds rows)
    max_windows_per_topic: int = 24  # safety cap on GDELT calls per topic


class OnchainConfig(BaseModel):
    enabled: bool = False
    provider: str = "goldsky_clickhouse"
    endpoint: str = "https://crypto.clickhouse.com"
    notes: str = "Optional deep backfill past the Data API ~10k-trade cap. Disabled by default."


class ScheduleConfig(BaseModel):
    discovery_interval_seconds: int = 3600
    backfill_interval_seconds: int = 1800
    news_interval_seconds: int = 3600
    features_interval_seconds: int = 300


class Config(BaseModel):
    db_path: str = "data/polymarket.db"
    log_level: str = "INFO"
    log_dir: str = "logs"
    user_agent: str = "polymkt-collector/0.1 (+read-only data collection)"
    request_timeout_seconds: float = 30.0

    topics: list[TopicConfig] = Field(default_factory=list)

    ratelimit: RateLimitConfig = Field(default_factory=RateLimitConfig)
    discovery: DiscoveryConfig = Field(default_factory=DiscoveryConfig)
    backfill: BackfillConfig = Field(default_factory=BackfillConfig)
    features: FeaturesConfig = Field(default_factory=FeaturesConfig)
    shocks: ShocksConfig = Field(default_factory=ShocksConfig)
    websocket: WebSocketConfig = Field(default_factory=WebSocketConfig)
    news: NewsConfig = Field(default_factory=NewsConfig)
    onchain: OnchainConfig = Field(default_factory=OnchainConfig)
    schedule: ScheduleConfig = Field(default_factory=ScheduleConfig)

    @property
    def backfill_start_ts(self) -> int | None:
        from .util import iso_to_utc_seconds

        if not self.backfill.start_date:
            return None
        return iso_to_utc_seconds(self.backfill.start_date)


def _load_dotenv(path: str = ".env") -> None:
    """Minimal .env loader (no extra dependency). Does not override existing env vars."""
    p = Path(path)
    if not p.exists():
        return
    for line in p.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        key, val = key.strip(), val.strip().strip('"').strip("'")
        os.environ.setdefault(key, val)


def load_config(path: str | Path = "config.yaml", load_env: bool = True) -> Config:
    if load_env:
        _load_dotenv()
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(
            f"Config file not found: {p}. Copy config.example.yaml to {p} and edit it."
        )
    raw: dict[str, Any] = yaml.safe_load(p.read_text()) or {}
    # Allow env override of DB path (handy for tests / containers).
    if os.environ.get("POLYMKT_DB_PATH"):
        raw["db_path"] = os.environ["POLYMKT_DB_PATH"]
    return Config.model_validate(raw)
