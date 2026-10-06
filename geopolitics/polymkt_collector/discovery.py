"""Discovery: resolve topics -> tags/search/slugs -> matching markets -> upsert.

Enumerates events (which embed their markets) for active AND closed markets, dedupes by
condition_id, and upserts market metadata including resolution rules and both token ids.
"""

from __future__ import annotations

from .clients.gamma import GammaClient
from .config import Config, TopicConfig
from .logging_setup import get_logger
from .storage.db import Database
from .storage.models import Market

log = get_logger("discovery")


class Discovery:
    def __init__(self, db: Database, gamma: GammaClient, config: Config):
        self.db = db
        self.gamma = gamma
        self.config = config

    @staticmethod
    def _event_tag_slugs(event: dict) -> list[str]:
        return [t.get("slug") for t in (event.get("tags") or []) if isinstance(t, dict) and t.get("slug")]

    def _markets_from_event(self, event: dict) -> list[Market]:
        out: list[Market] = []
        tags = self._event_tag_slugs(event)
        slug = event.get("slug")
        for m in event.get("markets") or []:
            if not m.get("conditionId"):
                continue
            mk = Market.from_gamma(m, event_slug=slug, event_tags=tags)
            if mk.token_ids:  # only track markets with CLOB token ids
                out.append(mk)
        return out

    async def discover_topic(self, topic: TopicConfig) -> dict[str, Market]:
        """Return condition_id -> Market for everything matching one topic."""
        found: dict[str, Market] = {}
        dcfg = self.config.discovery

        def add_event(ev: dict):
            for mk in self._markets_from_event(ev):
                found[mk.condition_id] = mk

        # 1) Tags -> events (active and, if requested, closed)
        if topic.tags:
            tag_map = await self.gamma.resolve_tag_ids(topic.tags)
            missing = [t for t in topic.tags if t.lower() not in tag_map]
            if missing:
                log.warning("tags_unresolved", topic=topic.name, missing=missing)
            for name, tid in tag_map.items():
                for closed in ([False, True] if topic.include_closed else [False]):
                    events = await self.gamma.iter_events(
                        tag_id=tid, closed=closed, max_events=dcfg.max_events_per_query
                    )
                    for ev in events:
                        add_event(ev)
                    log.info("discovered_by_tag", topic=topic.name, tag=name,
                             closed=closed, events=len(events), markets=len(found))

        # 2) Free-text search seeds -> events
        for q in topic.search:
            res = await self.gamma.public_search(q, limit_per_type=dcfg.search_limit_per_type)
            for ev in res.get("events", []) or []:
                add_event(ev)
            log.info("discovered_by_search", topic=topic.name, query=q, markets=len(found))

        # 3) Explicit event slugs
        for slug in topic.event_slugs:
            ev = await self.gamma.get_event_by_slug(slug)
            if ev:
                add_event(ev)

        # 4) Explicit market slugs
        for slug in topic.market_slugs:
            m = await self.gamma.get_market_by_slug(slug)
            if m and m.get("conditionId"):
                mk = Market.from_gamma(m)
                if mk.token_ids:
                    found[mk.condition_id] = mk

        return found

    async def run(self, topics: list[TopicConfig] | None = None) -> dict:
        topics = topics if topics is not None else self.config.topics
        # condition_id -> (Market, set of topic names it matched)
        merged: dict[str, Market] = {}
        topic_map: dict[str, set[str]] = {}
        for topic in topics:
            found = await self.discover_topic(topic)
            for cid, mk in found.items():
                merged[cid] = mk
                topic_map.setdefault(cid, set()).add(topic.name)

        # Upsert grouped by topic-set so the `topics` column is populated correctly.
        total = 0
        by_topicset: dict[frozenset, list[Market]] = {}
        for cid, mk in merged.items():
            key = frozenset(topic_map.get(cid, set()))
            by_topicset.setdefault(key, []).append(mk)
        for topicset, markets in by_topicset.items():
            total += self.db.upsert_markets(markets, topics=sorted(topicset))

        active = sum(1 for m in merged.values() if not m.closed)
        closed = sum(1 for m in merged.values() if m.closed)
        summary = {
            "markets_total": len(merged),
            "active": active,
            "closed": closed,
            "upserted": total,
            "tokens": sum(len(m.token_ids) for m in merged.values()),
        }
        log.info("discovery_complete", **summary)
        return summary
