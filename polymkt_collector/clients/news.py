"""News clients behind a small pluggable NewsSource interface.

Default: GDELT DOC 2.0 (free, timestamped global news). Rate-limited to 1 req / 5s per IP
(verified: rapid calls return HTTP 429 with a PLAIN-TEXT body, not JSON), so the client
serializes calls and tolerates non-JSON error bodies.
"""

from __future__ import annotations

import abc
import asyncio
import time
from datetime import datetime, timezone
from typing import Any

import httpx

from ..logging_setup import get_logger
from ..storage.models import NewsArticle
from ..util import gdelt_datetime

log = get_logger("news")

GDELT_URL = "https://api.gdeltproject.org/api/v2/doc/doc"


class NewsSource(abc.ABC):
    name: str = "abstract"

    @abc.abstractmethod
    async def fetch(self, keywords: list[str], start_ts: int, end_ts: int,
                    market_condition_id: str | None) -> list[NewsArticle]:
        ...

    async def aclose(self) -> None:
        ...


def _parse_seendate(s: str | None) -> int | None:
    if not s:
        return None
    s = s.strip()
    for fmt in ("%Y%m%dT%H%M%SZ", "%Y-%m-%dT%H:%M:%SZ", "%Y%m%d%H%M%S"):
        try:
            return int(datetime.strptime(s, fmt).replace(tzinfo=timezone.utc).timestamp())
        except ValueError:
            continue
    return None


class GdeltNewsSource(NewsSource):
    name = "gdelt"

    def __init__(self, *, user_agent: str, min_interval_seconds: float = 5.0,
                 max_records: int = 250, language: str | None = "english",
                 timeout: float = 30.0):
        self.min_interval = min_interval_seconds
        self.max_records = max_records
        self.language = language
        self._client = httpx.AsyncClient(
            timeout=timeout, headers={"User-Agent": user_agent}, follow_redirects=True
        )
        self._lock = asyncio.Lock()
        self._last_call = 0.0

    async def aclose(self) -> None:
        await self._client.aclose()

    def _build_query(self, keywords: list[str]) -> str:
        terms = []
        for k in keywords:
            k = k.strip()
            if not k:
                continue
            terms.append(f'"{k}"' if " " in k else k)
        query = " OR ".join(terms) if len(terms) > 1 else (terms[0] if terms else "")
        if len(terms) > 1:
            query = f"({query})"
        if self.language:
            query = f"{query} sourcelang:{self.language}"
        return query

    async def _throttled_get(self, params: dict[str, Any]) -> httpx.Response | None:
        async with self._lock:
            wait = self.min_interval - (time.monotonic() - self._last_call)
            if wait > 0:
                await asyncio.sleep(wait)
            for attempt in range(4):
                resp = await self._client.get(GDELT_URL, params=params)
                self._last_call = time.monotonic()
                if resp.status_code == 200:
                    return resp
                if resp.status_code == 429:
                    await asyncio.sleep(self.min_interval * (attempt + 1))
                    continue
                log.warning("gdelt_http", status=resp.status_code, body=resp.text[:120])
                return None
        return None

    async def fetch(self, keywords: list[str], start_ts: int, end_ts: int,
                    market_condition_id: str | None) -> list[NewsArticle]:
        query = self._build_query(keywords)
        if not query:
            return []
        params = {
            "query": query,
            "mode": "ArtList",
            "format": "json",
            "maxrecords": self.max_records,
            "sort": "DateDesc",  # newest first -> most relevant for "news vs price" alignment
            "startdatetime": gdelt_datetime(start_ts),
            "enddatetime": gdelt_datetime(end_ts),
        }
        resp = await self._throttled_get(params)
        if resp is None:
            return []
        # GDELT sometimes returns an empty body or non-JSON warning text.
        text = resp.text.strip()
        if not text or not text.startswith("{"):
            if text:
                log.debug("gdelt_nonjson", body=text[:120])
            return []
        try:
            data = resp.json()
        except Exception:
            return []
        out: list[NewsArticle] = []
        for a in data.get("articles", []) or []:
            out.append(
                NewsArticle(
                    market_condition_id=market_condition_id,
                    title=a.get("title"),
                    url=a.get("url"),
                    domain=a.get("domain"),
                    published_ts=_parse_seendate(a.get("seendate")),
                    source="gdelt",
                    query_used=query,
                    language=a.get("language"),
                )
            )
        return out


def make_news_source(cfg, user_agent: str) -> NewsSource:
    if cfg.source == "gdelt":
        return GdeltNewsSource(
            user_agent=user_agent,
            min_interval_seconds=cfg.min_interval_seconds,
            max_records=cfg.max_records,
            language=cfg.language,
        )
    raise ValueError(f"Unknown news source: {cfg.source}")
