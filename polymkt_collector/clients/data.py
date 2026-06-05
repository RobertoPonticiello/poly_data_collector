"""Data API client — public executed trades, holders, activity (read-only)."""

from __future__ import annotations

from typing import Any

from .base import BaseClient

DATA_BASE = "https://data-api.polymarket.com"


class DataClient(BaseClient):
    def __init__(self, limiter, **kw):
        super().__init__(DATA_BASE, limiter, **kw)

    async def trades(
        self, *, condition_ids: list[str] | None = None, limit: int = 500, offset: int = 0,
        taker_only: bool | None = None, side: str | None = None,
        filter_type: str | None = None, filter_amount: float | None = None,
    ) -> list[dict[str, Any]]:
        """GET /trades. `market` param = comma-separated CONDITION ids (not token ids).

        Offset-only pagination, capped ~10000, no time filter (see DECISIONS.md).
        """
        params: dict[str, Any] = {"limit": limit, "offset": offset}
        if condition_ids:
            params["market"] = ",".join(condition_ids)
        if taker_only is not None:
            params["takerOnly"] = str(taker_only).lower()
        if side:
            params["side"] = side
        if filter_type:
            params["filterType"] = filter_type
        if filter_amount is not None:
            params["filterAmount"] = filter_amount
        # The API rejects offsets past its historical cap with HTTP 400
        # ("max historical activity offset of 3000 exceeded"); treat that as end-of-data.
        return await self.get_json(
            "/trades", rl_key="data:trades", params=params, allow_status=(400,)
        ) or []

    async def top_holders(self, condition_id: str, limit: int = 100) -> Any:
        return await self.get_json(
            "/holders", rl_key="data:general",
            params={"market": condition_id, "limit": limit},
        )

    async def live_volume_for_event(self, event_id: str) -> Any:
        return await self.get_json(
            "/live-volume", rl_key="data:general", params={"id": event_id}
        )
