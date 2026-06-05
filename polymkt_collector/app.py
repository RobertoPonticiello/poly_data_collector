"""Application context: wires config -> db, rate limiter, clients, and modules."""

from __future__ import annotations

from .backfill import Backfill
from .clients.clob import ClobClient
from .clients.data import DataClient
from .clients.gamma import GammaClient
from .clients.news import make_news_source
from .clients.onchain import make_onchain_source
from .config import Config
from .discovery import Discovery
from .features import FeatureEngine
from .logging_setup import configure_logging, get_logger
from .news import NewsCollector
from .ratelimit import RateLimiter
from .realtime import Realtime
from .shocks import ShockCapture
from .storage.db import Database

log = get_logger("app")


class App:
    def __init__(self, config: Config):
        self.config = config
        configure_logging(config.log_level, config.log_dir)
        self.db = Database(config.db_path)
        self.limiter = RateLimiter(config.ratelimit.safety_fraction)

        client_kw = dict(
            user_agent=config.user_agent,
            timeout=config.request_timeout_seconds,
            max_retries=config.ratelimit.max_retries,
            backoff_base=config.ratelimit.backoff_base,
            backoff_max=config.ratelimit.backoff_max,
        )
        self.gamma = GammaClient(self.limiter, **client_kw)
        self.clob = ClobClient(self.limiter, **client_kw)
        self.data = DataClient(self.limiter, **client_kw)
        self.news_source = (
            make_news_source(config.news, config.user_agent)
            if config.news.enabled else None
        )
        self.onchain = make_onchain_source(config.onchain, config.user_agent)

        self.discovery = Discovery(self.db, self.gamma, config)
        self.backfill = Backfill(self.db, self.clob, self.data, config)
        self.shocks = ShockCapture(self.db, self.clob, self.data, config)
        self.features = FeatureEngine(self.db, config)
        self.realtime = Realtime(self.db, config, on_new_market=self._on_new_market)
        self.news = (
            NewsCollector(self.db, self.news_source, config) if self.news_source else None
        )

    async def _on_new_market(self, msg: dict) -> None:
        """When the WS announces a brand-new market, log it; periodic discovery upserts it."""
        log.info("new_market_detected", condition=msg.get("market") or msg.get("condition_id"),
                 question=msg.get("question"))

    async def aclose(self) -> None:
        await self.gamma.aclose()
        await self.clob.aclose()
        await self.data.aclose()
        if self.news_source:
            await self.news_source.aclose()
        self.db.close()
