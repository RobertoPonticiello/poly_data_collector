"""Pydantic models for parsed API objects and stored rows.

These bridge the raw Polymarket JSON (with its quirks — JSON-encoded array fields, mixed
timestamp units) to clean, typed Python objects used throughout the collector.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from ..util import iso_to_utc_seconds, parse_json_array_field, to_float, to_utc_seconds


class Market(BaseModel):
    condition_id: str
    market_id: str | None = None
    slug: str | None = None
    question: str | None = None
    description: str | None = None
    outcomes: list[str] = []
    token_id_yes: str | None = None
    token_id_no: str | None = None
    end_date: int | None = None
    start_date: int | None = None
    neg_risk: bool | None = None
    closed: bool | None = None
    active: bool | None = None
    enable_order_book: bool | None = None
    volume: float | None = None
    liquidity: float | None = None
    event_slug: str | None = None
    tags: list[str] = []

    @property
    def token_ids(self) -> list[str]:
        return [t for t in (self.token_id_yes, self.token_id_no) if t]

    @classmethod
    def from_gamma(cls, m: dict[str, Any], event_slug: str | None = None,
                   event_tags: list[str] | None = None) -> "Market":
        """Parse a Gamma market object, handling the JSON-encoded array quirk."""
        token_ids = parse_json_array_field(m.get("clobTokenIds"))
        outcomes = parse_json_array_field(m.get("outcomes"))
        tags = list(event_tags or [])
        for t in m.get("tags", []) or []:
            slug = t.get("slug") if isinstance(t, dict) else t
            if slug and slug not in tags:
                tags.append(slug)
        return cls(
            condition_id=m.get("conditionId") or m.get("condition_id"),
            market_id=str(m.get("id")) if m.get("id") is not None else None,
            slug=m.get("slug"),
            question=m.get("question"),
            description=m.get("description"),
            outcomes=[str(o) for o in outcomes],
            token_id_yes=str(token_ids[0]) if len(token_ids) > 0 else None,
            token_id_no=str(token_ids[1]) if len(token_ids) > 1 else None,
            end_date=iso_to_utc_seconds(m.get("endDate")),
            start_date=iso_to_utc_seconds(m.get("startDate")),
            neg_risk=bool(m.get("negRisk")) if m.get("negRisk") is not None else None,
            closed=bool(m.get("closed")) if m.get("closed") is not None else None,
            active=bool(m.get("active")) if m.get("active") is not None else None,
            enable_order_book=(
                bool(m.get("enableOrderBook")) if m.get("enableOrderBook") is not None else None
            ),
            volume=to_float(m.get("volumeNum", m.get("volume"))),
            liquidity=to_float(m.get("liquidity")),
            event_slug=event_slug,
            tags=tags,
        )


class Trade(BaseModel):
    transaction_hash: str | None = None
    condition_id: str | None = None
    token_id: str | None = None
    outcome: str | None = None
    outcome_index: int | None = None
    side: str | None = None
    size: float | None = None
    price: float | None = None
    proxy_wallet: str | None = None
    ts: int | None = None
    source: str = "data_api"

    @classmethod
    def from_data_api(cls, t: dict[str, Any]) -> "Trade":
        return cls(
            transaction_hash=t.get("transactionHash"),
            condition_id=t.get("conditionId"),
            token_id=str(t.get("asset")) if t.get("asset") is not None else None,
            outcome=t.get("outcome"),
            outcome_index=t.get("outcomeIndex"),
            side=t.get("side"),
            size=to_float(t.get("size")),
            price=to_float(t.get("price")),
            proxy_wallet=t.get("proxyWallet"),
            ts=to_utc_seconds(t.get("timestamp")),
            source="data_api",
        )

    @classmethod
    def from_ws_last_trade(cls, m: dict[str, Any]) -> "Trade":
        return cls(
            transaction_hash=m.get("transaction_hash"),
            condition_id=m.get("market"),
            token_id=str(m.get("asset_id")) if m.get("asset_id") is not None else None,
            outcome=None,
            outcome_index=None,
            side=m.get("side"),
            size=to_float(m.get("size")),
            price=to_float(m.get("price")),
            proxy_wallet=None,
            ts=to_utc_seconds(m.get("timestamp")),  # WS ms -> s
            source="ws",
        )


class PricePoint(BaseModel):
    token_id: str
    ts: int
    price: float


class BookSnapshot(BaseModel):
    token_id: str
    ts: int
    bids: list[dict[str, Any]] = []
    asks: list[dict[str, Any]] = []
    best_bid: float | None = None
    best_ask: float | None = None
    spread: float | None = None
    hash: str | None = None
    source: str = "ws_book"


class NewsArticle(BaseModel):
    market_condition_id: str | None = None
    title: str | None = None
    url: str | None = None
    domain: str | None = None
    published_ts: int | None = None
    source: str = "gdelt"
    query_used: str | None = None
    language: str | None = None
