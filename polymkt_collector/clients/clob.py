"""CLOB API client — historical price series & batch prices (read-only)."""

from __future__ import annotations

from typing import Any

from .base import BaseClient

CLOB_BASE = "https://clob.polymarket.com"


class ClobClient(BaseClient):
    def __init__(self, limiter, **kw):
        super().__init__(CLOB_BASE, limiter, **kw)

    async def prices_history(
        self, token_id: str, *, interval: str | None = None,
        start_ts: int | None = None, end_ts: int | None = None,
        fidelity: int | None = None,
    ) -> list[dict[str, Any]]:
        """GET /prices-history. `market` param = token/asset id (per outcome).

        Returns the list of {"t": seconds, "p": price}. Dead/resolved tokens may return
        an empty list (interval mode) or HTTP 400 (window mode) — both yield [] here.
        """
        params: dict[str, Any] = {"market": token_id}
        if interval:
            params["interval"] = interval
        if start_ts is not None:
            params["startTs"] = int(start_ts)
        if end_ts is not None:
            params["endTs"] = int(end_ts)
        if fidelity is not None:
            params["fidelity"] = int(fidelity)
        data = await self.get_json(
            "/prices-history", rl_key="clob:prices-history", params=params,
            allow_status=(400,),  # treat 400 (dead token window) as "no data"
        )
        if not data:
            return []
        return data.get("history", []) or []

    async def batch_prices_history(
        self, token_ids: list[str], *, interval: str | None = None,
        start_ts: int | None = None, end_ts: int | None = None, fidelity: int | None = None,
    ) -> dict[str, list[dict[str, Any]]]:
        """POST /batch-prices-history. Max 20 token ids per request."""
        body: dict[str, Any] = {"markets": token_ids[:20]}
        if interval:
            body["interval"] = interval
        if start_ts is not None:
            body["start_ts"] = int(start_ts)
        if end_ts is not None:
            body["end_ts"] = int(end_ts)
        if fidelity is not None:
            body["fidelity"] = int(fidelity)
        data = await self.post_json(
            "/batch-prices-history", rl_key="clob:batch-prices-history",
            json_body=body, allow_status=(400,),
        )
        if not data:
            return {}
        return data.get("history", {}) or {}
