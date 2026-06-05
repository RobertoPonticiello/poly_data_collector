"""News collection: align timestamped news to tracked markets (GDELT default).

News is fetched per TOPIC keyword-set across the topic's market lifespan (GDELT is
throttled to 1 req / 5s, so per-market fetching is infeasible at scale), then attached to
the topic's top markets by volume whose lifespan overlaps each article. Stored normalized to
UTC and de-duplicated on (market_condition_id, url).
"""

from __future__ import annotations

import json

from .clients.news import NewsSource
from .config import Config, TopicConfig
from .logging_setup import get_logger
from .storage.db import Database
from .util import now_utc_seconds

log = get_logger("news")


def derive_keywords(topic: TopicConfig, market_questions: list[str]) -> list[str]:
    """Prefer explicit config keywords; otherwise fall back to topic name + search seeds."""
    if topic.news_keywords:
        return topic.news_keywords
    kws = list(topic.search)
    if not kws:
        kws = [topic.name.replace("-", " ")]
    return kws


def _news_windows(start_ts: int, end_ts: int, window_days: int, max_windows: int):
    """Yield (w_start, w_end) windows NEWEST-first, so if GDELT throttling cuts a run short
    we still keep the most recent (most relevant) news."""
    span = window_days * 86400
    windows = []
    w = start_ts
    while w < end_ts and len(windows) < max_windows:
        windows.append((w, min(w + span, end_ts)))
        w += span
    return list(reversed(windows))


class NewsCollector:
    def __init__(self, db: Database, source: NewsSource, config: Config):
        self.db = db
        self.source = source
        self.config = config

    def _markets_for_topic(self, topic_name: str) -> list[dict]:
        markets = self.db.get_markets(only_with_tokens=False)
        out = []
        for m in markets:
            topics = json.loads(m.get("topics") or "[]")
            if topic_name in topics:
                out.append(m)
        # Open markets first (their lifespan overlaps recent news; GDELT only serves recent
        # news anyway), then by volume.
        out.sort(key=lambda m: (1 if m.get("closed") else 0, -(m.get("volume") or 0)))
        return out

    async def run_topic(self, topic: TopicConfig) -> int:
        ncfg = self.config.news
        markets = self._markets_for_topic(topic.name)
        if not markets:
            return 0
        top_markets = markets[: ncfg.max_markets_per_topic]
        keywords = derive_keywords(topic, [m.get("question") or "" for m in markets])

        # Topic-wide time span from market start/end dates.
        now = now_utc_seconds()
        starts = [m["start_date"] for m in markets if m.get("start_date")]
        ends = [m["end_date"] for m in markets if m.get("end_date")]
        span_start = min(starts) if starts else now - ncfg.lookback_days_if_unknown * 86400
        span_end = min(now, max(ends) if ends else now)
        if span_end <= span_start:
            span_end = now
        # GDELT DOC 2.0 only serves a rolling ~3-month window, so don't waste throttled
        # calls on dates it can't return; clamp the start to that coverage window.
        span_start = max(span_start, now - ncfg.max_lookback_days * 86400)
        if span_end <= span_start:
            span_start = now - ncfg.max_lookback_days * 86400

        fetched = 0
        inserted = 0
        # Upsert per window so partial progress always persists (GDELT's 5s throttle makes a
        # full topic slow; we never want an interruption to lose everything).
        for w_start, w_end in _news_windows(span_start, span_end, ncfg.window_days,
                                            ncfg.max_windows_per_topic):
            articles = await self.source.fetch(keywords, w_start, w_end, None)
            fetched += len(articles)
            rows = []
            for art in articles:
                pub = art.published_ts
                for m in top_markets:
                    s = m.get("start_date") or 0
                    e = m.get("end_date") or now
                    if pub is None or (s - 86400) <= pub <= (e + 86400):
                        a = art.model_copy()
                        a.market_condition_id = m["condition_id"]
                        rows.append(a)
            inserted += self.db.upsert_news(rows)
        log.info("news_fetched", topic=topic.name, keywords=keywords[:4],
                 articles=fetched, inserted=inserted, markets=len(top_markets))
        return inserted

    async def run(self, topics: list[TopicConfig] | None = None) -> dict:
        if not self.config.news.enabled:
            log.info("news_disabled")
            return {"inserted": 0}
        topics = topics if topics is not None else self.config.topics
        total = 0
        for topic in topics:
            try:
                total += await self.run_topic(topic)
            except Exception as e:
                log.warning("news_topic_error", topic=topic.name, error=str(e)[:160])
        log.info("news_complete", inserted=total)
        return {"inserted": total}
