"""Pluggable on-chain deep-backfill source (optional).

The Data API /trades endpoint is capped at ~10k most-recent trades per market with no time
filter. For the *complete* historical ledger, all Polymarket trades settle on Polygon and can
be pulled from on-chain analytics providers (Goldsky / CryptoHouse ClickHouse, Dune, Allium).

This module defines the interface and a Goldsky/CryptoHouse ClickHouse stub behind the same
storage shape (yields `Trade` objects). It is DISABLED by default; the core build works
without it. To enable, set `onchain.enabled: true` and provide an endpoint in config, then
implement the SQL query for your provider/account.
"""

from __future__ import annotations

import abc
from typing import AsyncIterator

from ..config import OnchainConfig
from ..logging_setup import get_logger
from ..storage.models import Trade

log = get_logger("onchain")


class OnchainTradeSource(abc.ABC):
    name: str = "abstract"

    @abc.abstractmethod
    async def iter_trades(self, condition_id: str, start_ts: int, end_ts: int
                          ) -> AsyncIterator[Trade]:
        ...
        yield  # pragma: no cover  (makes this an async generator)

    async def aclose(self) -> None:
        ...


class GoldskyClickHouseSource(OnchainTradeSource):
    """Stub for Goldsky's public CryptoHouse ClickHouse (crypto.clickhouse.com).

    Wire up an HTTP ClickHouse query against the Polymarket OrderFilled events here. Left
    unimplemented intentionally so the core build has no hard dependency on it.
    """

    name = "goldsky_clickhouse"

    def __init__(self, cfg: OnchainConfig, user_agent: str):
        self.cfg = cfg
        self.user_agent = user_agent

    async def iter_trades(self, condition_id: str, start_ts: int, end_ts: int
                          ) -> AsyncIterator[Trade]:
        log.warning(
            "onchain_not_implemented",
            msg="Enable + implement GoldskyClickHouseSource.iter_trades for deep backfill",
            endpoint=self.cfg.endpoint,
        )
        return
        yield  # pragma: no cover


def make_onchain_source(cfg: OnchainConfig, user_agent: str) -> OnchainTradeSource | None:
    if not cfg.enabled:
        return None
    if cfg.provider == "goldsky_clickhouse":
        return GoldskyClickHouseSource(cfg, user_agent)
    raise ValueError(f"Unknown onchain provider: {cfg.provider}")
