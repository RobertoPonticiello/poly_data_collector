"""Gamma API client — market/event discovery (read-only)."""

from __future__ import annotations

from typing import Any

from .base import BaseClient

GAMMA_BASE = "https://gamma-api.polymarket.com"


class GammaClient(BaseClient):
    def __init__(self, limiter, **kw):
        super().__init__(GAMMA_BASE, limiter, **kw)

    async def list_tags(self) -> list[dict[str, Any]]:
        """Return all tags (paginates; /tags is capped at 100 per page)."""
        out: list[dict[str, Any]] = []
        offset = 0
        while True:
            page = await self.get_json(
                "/tags", rl_key="gamma:tags", params={"limit": 100, "offset": offset}
            )
            if not page:
                break
            out.extend(page)
            if len(page) < 100:
                break
            offset += 100
            if offset > 5000:  # safety
                break
        return out

    async def resolve_tag_ids(self, names: list[str]) -> dict[str, str]:
        """Map requested tag slugs/labels -> tag id (by slug or case-insensitive label)."""
        if not names:
            return {}
        wanted = {n.lower() for n in names}
        tags = await self.list_tags()
        resolved: dict[str, str] = {}
        for t in tags:
            slug = (t.get("slug") or "").lower()
            label = (t.get("label") or "").lower()
            tid = str(t.get("id"))
            if slug in wanted:
                resolved[slug] = tid
            if label in wanted and label not in resolved:
                resolved[label] = tid
        return resolved

    async def public_search(self, query: str, limit_per_type: int = 20) -> dict[str, Any]:
        return await self.get_json(
            "/public-search", rl_key="gamma:search",
            params={"q": query, "limit_per_type": limit_per_type},
        ) or {}

    async def list_events(
        self, *, tag_id: str | None = None, closed: bool | None = None,
        active: bool | None = None, limit: int = 100, offset: int = 0,
        order: str | None = "volume", ascending: bool = False,
        related_tags: bool | None = None, slug: str | None = None,
    ) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"limit": limit, "offset": offset}
        if tag_id is not None:
            params["tag_id"] = tag_id
        if closed is not None:
            params["closed"] = str(closed).lower()
        if active is not None:
            params["active"] = str(active).lower()
        if order:
            params["order"] = order
            params["ascending"] = str(ascending).lower()
        if related_tags is not None:
            params["related_tags"] = str(related_tags).lower()
        if slug:
            params["slug"] = slug
        return await self.get_json("/events", rl_key="gamma:events", params=params) or []

    async def iter_events(
        self, *, tag_id: str | None = None, closed: bool | None = None,
        active: bool | None = None, order: str | None = "volume", page_size: int = 100,
        max_events: int = 5000,
    ) -> list[dict[str, Any]]:
        """Page through /events, accumulating results."""
        out: list[dict[str, Any]] = []
        offset = 0
        while len(out) < max_events:
            page = await self.list_events(
                tag_id=tag_id, closed=closed, active=active, limit=page_size,
                offset=offset, order=order,
            )
            if not page:
                break
            out.extend(page)
            if len(page) < page_size:
                break
            offset += page_size
        return out

    async def get_event_by_slug(self, slug: str) -> dict[str, Any] | None:
        res = await self.list_events(slug=slug, limit=1, order=None)
        return res[0] if res else None

    async def list_markets(
        self, *, closed: bool | None = None, active: bool | None = None,
        enable_order_book: bool | None = None, limit: int = 100, offset: int = 0,
        order: str | None = "volume24hr", ascending: bool = False, slug: str | None = None,
    ) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"limit": limit, "offset": offset}
        if closed is not None:
            params["closed"] = str(closed).lower()
        if active is not None:
            params["active"] = str(active).lower()
        if enable_order_book is not None:
            params["enableOrderBook"] = str(enable_order_book).lower()
        if order:
            params["order"] = order
            params["ascending"] = str(ascending).lower()
        if slug:
            params["slug"] = slug
        return await self.get_json("/markets", rl_key="gamma:markets", params=params) or []

    async def get_market_by_slug(self, slug: str) -> dict[str, Any] | None:
        res = await self.list_markets(slug=slug, limit=1, order=None)
        return res[0] if res else None
