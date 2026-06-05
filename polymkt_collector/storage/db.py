"""SQLite storage layer with idempotent upserts and WAL mode.

Synchronous + thread-safe (a single connection guarded by a lock, opened with
check_same_thread=False) so async modules can offload writes via asyncio.to_thread.
The public API hides SQL so DuckDB/Postgres can be swapped behind it later.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from ..util import now_utc_seconds
from .models import BookSnapshot, Market, NewsArticle, PricePoint, Trade

_SCHEMA_PATH = Path(__file__).with_name("schema.sql")


def trade_uid(t: Trade) -> str:
    """Deterministic id from the natural tuple, so re-ingesting a trade is idempotent."""
    key = "|".join(
        str(x)
        for x in (
            t.transaction_hash,
            t.token_id,
            t.side,
            t.price,
            t.size,
            t.proxy_wallet,
            t.ts,
        )
    )
    return hashlib.sha1(key.encode()).hexdigest()


def _to_int(b: Any) -> int | None:
    if b is None:
        return None
    return int(bool(b))


class Database:
    def __init__(self, path: str | Path):
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(self.path, check_same_thread=False, timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self._configure()
        self.init_schema()

    def _configure(self) -> None:
        cur = self.conn.cursor()
        if self.path != ":memory:":
            cur.execute("PRAGMA journal_mode=WAL;")
        cur.execute("PRAGMA synchronous=NORMAL;")
        cur.execute("PRAGMA busy_timeout=30000;")
        cur.execute("PRAGMA foreign_keys=ON;")
        self.conn.commit()

    def init_schema(self) -> None:
        with self._lock:
            self.conn.executescript(_SCHEMA_PATH.read_text())
            self.conn.commit()
            self._migrate()

    def _migrate(self) -> None:
        """Add columns introduced after a DB was first created (idempotent)."""
        cur = self.conn.cursor()
        wanted = {
            "shock_events": [
                ("p_move_start", "REAL"),
                ("p_move_end", "REAL"),
                ("t_majority_seconds", "INTEGER"),
            ],
        }
        for table, cols in wanted.items():
            existing = {r[1] for r in cur.execute(f"PRAGMA table_info({table})").fetchall()}
            for name, decl in cols:
                if name not in existing:
                    cur.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")
        self.conn.commit()

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    # ------------------------------------------------------------------ markets
    def upsert_market(self, m: Market, topics: Sequence[str] | None = None) -> None:
        self.upsert_markets([m], topics)

    def upsert_markets(self, markets: Iterable[Market], topics: Sequence[str] | None = None) -> int:
        now = now_utc_seconds()
        rows = list(markets)
        if not rows:
            return 0
        with self._lock:
            cur = self.conn.cursor()
            n = 0
            for m in rows:
                if not m.condition_id:
                    continue
                topic_json = json.dumps(sorted(set(topics))) if topics else None
                cur.execute(
                    """
                    INSERT INTO markets (
                        condition_id, market_id, slug, question, description, outcomes,
                        token_id_yes, token_id_no, end_date, start_date, neg_risk, closed,
                        active, enable_order_book, volume, liquidity, event_slug, tags,
                        topics, first_seen_ts, last_updated_ts)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(condition_id) DO UPDATE SET
                        market_id=excluded.market_id,
                        slug=excluded.slug,
                        question=excluded.question,
                        description=excluded.description,
                        outcomes=excluded.outcomes,
                        token_id_yes=excluded.token_id_yes,
                        token_id_no=excluded.token_id_no,
                        end_date=excluded.end_date,
                        start_date=excluded.start_date,
                        neg_risk=excluded.neg_risk,
                        closed=excluded.closed,
                        active=excluded.active,
                        enable_order_book=excluded.enable_order_book,
                        volume=excluded.volume,
                        liquidity=excluded.liquidity,
                        event_slug=excluded.event_slug,
                        tags=excluded.tags,
                        topics=COALESCE(excluded.topics, markets.topics),
                        last_updated_ts=excluded.last_updated_ts
                    """,
                    (
                        m.condition_id, m.market_id, m.slug, m.question, m.description,
                        json.dumps(m.outcomes), m.token_id_yes, m.token_id_no, m.end_date,
                        m.start_date, _to_int(m.neg_risk), _to_int(m.closed), _to_int(m.active),
                        _to_int(m.enable_order_book), m.volume, m.liquidity, m.event_slug,
                        json.dumps(m.tags), topic_json, now, now,
                    ),
                )
                n += 1
            self.conn.commit()
            return n

    def get_markets(self, only_with_tokens: bool = True) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute("SELECT * FROM markets").fetchall()
        out = [dict(r) for r in rows]
        if only_with_tokens:
            out = [r for r in out if r.get("token_id_yes") or r.get("token_id_no")]
        return out

    def get_tracked_token_ids(self) -> list[str]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT token_id_yes, token_id_no FROM markets"
            ).fetchall()
        tokens: list[str] = []
        for r in rows:
            for t in (r["token_id_yes"], r["token_id_no"]):
                if t:
                    tokens.append(t)
        return tokens

    def get_condition_ids(self) -> list[str]:
        with self._lock:
            rows = self.conn.execute("SELECT condition_id FROM markets").fetchall()
        return [r["condition_id"] for r in rows if r["condition_id"]]

    def token_to_condition(self) -> dict[str, str]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT condition_id, token_id_yes, token_id_no FROM markets"
            ).fetchall()
        m: dict[str, str] = {}
        for r in rows:
            for t in (r["token_id_yes"], r["token_id_no"]):
                if t:
                    m[t] = r["condition_id"]
        return m

    # ----------------------------------------------------------- price_history
    def upsert_price_history(self, points: Iterable[PricePoint]) -> int:
        data = [(p.token_id, int(p.ts), float(p.price)) for p in points]
        if not data:
            return 0
        with self._lock:
            self.conn.executemany(
                "INSERT INTO price_history (token_id, ts, price) VALUES (?,?,?) "
                "ON CONFLICT(token_id, ts) DO UPDATE SET price=excluded.price",
                data,
            )
            self.conn.commit()
        return len(data)

    # ------------------------------------------------------------------ trades
    def upsert_trades(self, trades: Iterable[Trade]) -> int:
        rows = []
        for t in trades:
            rows.append(
                (
                    trade_uid(t), t.transaction_hash, t.condition_id, t.token_id, t.outcome,
                    t.outcome_index, t.side, t.size, t.price, t.proxy_wallet, t.ts, t.source,
                )
            )
        if not rows:
            return 0
        with self._lock:
            before = self.conn.total_changes
            self.conn.executemany(
                "INSERT OR IGNORE INTO trades (trade_uid, transaction_hash, condition_id, "
                "token_id, outcome, outcome_index, side, size, price, proxy_wallet, ts, source) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                rows,
            )
            self.conn.commit()
            return self.conn.total_changes - before

    def get_trades_for_token(self, token_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM trades WHERE token_id=? ORDER BY ts", (token_id,)
            ).fetchall()
        return [dict(r) for r in rows]

    # ---------------------------------------------------------- book_snapshots
    def insert_book_snapshot(self, b: BookSnapshot) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT INTO book_snapshots (token_id, ts, bids, asks, best_bid, best_ask, "
                "spread, hash, source) VALUES (?,?,?,?,?,?,?,?,?)",
                (
                    b.token_id, int(b.ts), json.dumps(b.bids), json.dumps(b.asks),
                    b.best_bid, b.best_ask, b.spread, b.hash, b.source,
                ),
            )
            self.conn.commit()

    # --------------------------------------------------------- lifecycle_events
    def insert_lifecycle_event(
        self, condition_id: str | None, token_id: str | None, event_type: str,
        payload: dict[str, Any], ts: int
    ) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT INTO lifecycle_events (condition_id, token_id, event_type, payload, ts) "
                "VALUES (?,?,?,?,?)",
                (condition_id, token_id, event_type, json.dumps(payload), int(ts)),
            )
            self.conn.commit()

    # -------------------------------------------------------------------- news
    def upsert_news(self, articles: Iterable[NewsArticle]) -> int:
        rows = [
            (
                a.market_condition_id, a.title, a.url, a.domain, a.published_ts,
                a.source, a.query_used, a.language,
            )
            for a in articles
            if a.url
        ]
        if not rows:
            return 0
        with self._lock:
            before = self.conn.total_changes
            self.conn.executemany(
                "INSERT OR IGNORE INTO news (market_condition_id, title, url, domain, "
                "published_ts, source, query_used, language) VALUES (?,?,?,?,?,?,?,?)",
                rows,
            )
            self.conn.commit()
            return self.conn.total_changes - before

    # --------------------------------------------------------- volume_buckets
    def upsert_volume_buckets(self, rows: Iterable[dict[str, Any]]) -> int:
        data = [
            (
                r["token_id"], int(r["bucket_start_ts"]), int(r["bucket_seconds"]),
                r.get("volume"), r.get("notional"), r.get("trade_count"),
                r.get("buy_size"), r.get("sell_size"), r.get("vwap"),
            )
            for r in rows
        ]
        if not data:
            return 0
        with self._lock:
            self.conn.executemany(
                """INSERT INTO volume_buckets (token_id, bucket_start_ts, bucket_seconds,
                       volume, notional, trade_count, buy_size, sell_size, vwap)
                   VALUES (?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(token_id, bucket_seconds, bucket_start_ts) DO UPDATE SET
                       volume=excluded.volume, notional=excluded.notional,
                       trade_count=excluded.trade_count, buy_size=excluded.buy_size,
                       sell_size=excluded.sell_size, vwap=excluded.vwap""",
                data,
            )
            self.conn.commit()
        return len(data)

    # -------------------------------------------------------------- features
    def upsert_features(self, rows: Iterable[dict[str, Any]]) -> int:
        data = [
            (
                r["token_id"], int(r["bucket_start_ts"]), int(r["bucket_seconds"]),
                r.get("volume"), r.get("vol_mean"), r.get("vol_std"), r.get("vol_zscore"),
                r.get("vol_ewma"), r.get("price_open"), r.get("price_close"),
                r.get("price_change"), r.get("abs_price_change"),
                _to_int(r.get("divergence_flag")),
            )
            for r in rows
        ]
        if not data:
            return 0
        with self._lock:
            self.conn.executemany(
                """INSERT INTO features (token_id, bucket_start_ts, bucket_seconds, volume,
                       vol_mean, vol_std, vol_zscore, vol_ewma, price_open, price_close,
                       price_change, abs_price_change, divergence_flag)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(token_id, bucket_seconds, bucket_start_ts) DO UPDATE SET
                       volume=excluded.volume, vol_mean=excluded.vol_mean,
                       vol_std=excluded.vol_std, vol_zscore=excluded.vol_zscore,
                       vol_ewma=excluded.vol_ewma, price_open=excluded.price_open,
                       price_close=excluded.price_close, price_change=excluded.price_change,
                       abs_price_change=excluded.abs_price_change,
                       divergence_flag=excluded.divergence_flag""",
                data,
            )
            self.conn.commit()
        return len(data)

    # ---------------------------------------------------------- shock_events
    def upsert_shock_event(self, r: dict[str, Any]) -> None:
        with self._lock:
            self.conn.execute(
                """INSERT INTO shock_events (token_id, condition_id, slug, question,
                       trigger_ts, direction, p_move_start, p_move_end, p_before, p_after,
                       d_price, t_majority_seconds, move_seconds, absorb_seconds,
                       window_start_ts, window_end_ts, fidelity_minutes,
                       n_price_points, n_trades, closed, captured_ts)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(token_id, trigger_ts) DO UPDATE SET
                       condition_id=excluded.condition_id, slug=excluded.slug,
                       question=excluded.question, direction=excluded.direction,
                       p_move_start=excluded.p_move_start, p_move_end=excluded.p_move_end,
                       p_before=excluded.p_before, p_after=excluded.p_after,
                       d_price=excluded.d_price,
                       t_majority_seconds=excluded.t_majority_seconds,
                       move_seconds=excluded.move_seconds,
                       absorb_seconds=excluded.absorb_seconds,
                       window_start_ts=excluded.window_start_ts,
                       window_end_ts=excluded.window_end_ts,
                       fidelity_minutes=excluded.fidelity_minutes,
                       n_price_points=excluded.n_price_points, n_trades=excluded.n_trades,
                       closed=excluded.closed, captured_ts=excluded.captured_ts""",
                (
                    r["token_id"], r.get("condition_id"), r.get("slug"), r.get("question"),
                    r.get("trigger_ts"), r.get("direction"), r.get("p_move_start"),
                    r.get("p_move_end"), r.get("p_before"), r.get("p_after"), r.get("d_price"),
                    r.get("t_majority_seconds"), r.get("move_seconds"), r.get("absorb_seconds"),
                    r.get("window_start_ts"), r.get("window_end_ts"),
                    r.get("fidelity_minutes"), r.get("n_price_points"), r.get("n_trades"),
                    _to_int(r.get("closed")), now_utc_seconds(),
                ),
            )
            self.conn.commit()

    def get_shock_events(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM shock_events ORDER BY trigger_ts DESC"
            ).fetchall()
        return [dict(r) for r in rows]

    def price_series(self, token_id: str, start_ts: int, end_ts: int) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT ts, price FROM price_history WHERE token_id=? AND ts BETWEEN ? AND ? "
                "ORDER BY ts", (token_id, start_ts, end_ts)
            ).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------ checkpoints
    def set_checkpoint(self, module: str, key: str, cursor: str) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT INTO checkpoints (module, key, cursor, updated_ts) VALUES (?,?,?,?) "
                "ON CONFLICT(module, key) DO UPDATE SET cursor=excluded.cursor, "
                "updated_ts=excluded.updated_ts",
                (module, key, cursor, now_utc_seconds()),
            )
            self.conn.commit()

    def get_checkpoint(self, module: str, key: str) -> str | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT cursor FROM checkpoints WHERE module=? AND key=?", (module, key)
            ).fetchone()
        return row["cursor"] if row else None

    # --------------------------------------------------------------- queries
    def table_counts(self) -> dict[str, int]:
        tables = [
            "markets", "price_history", "trades", "book_snapshots", "lifecycle_events",
            "news", "volume_buckets", "features", "shock_events", "checkpoints",
        ]
        out: dict[str, int] = {}
        with self._lock:
            for t in tables:
                out[t] = self.conn.execute(f"SELECT COUNT(*) AS c FROM {t}").fetchone()["c"]
        return out

    def last_update_times(self) -> dict[str, int | None]:
        q = {
            "price_history": "SELECT MAX(ts) AS m FROM price_history",
            "trades": "SELECT MAX(ts) AS m FROM trades",
            "book_snapshots": "SELECT MAX(ts) AS m FROM book_snapshots",
            "news": "SELECT MAX(published_ts) AS m FROM news",
            "features": "SELECT MAX(bucket_start_ts) AS m FROM features",
        }
        out: dict[str, int | None] = {}
        with self._lock:
            for name, sql in q.items():
                out[name] = self.conn.execute(sql).fetchone()["m"]
        return out

    def price_gaps(self, token_id: str, expected_step: int, min_gap_factor: float = 3.0
                   ) -> list[tuple[int, int, int]]:
        """Detect gaps in a token's price history larger than min_gap_factor*expected_step.

        Returns list of (gap_start_ts, gap_end_ts, gap_seconds).
        """
        with self._lock:
            rows = self.conn.execute(
                "SELECT ts FROM price_history WHERE token_id=? ORDER BY ts", (token_id,)
            ).fetchall()
        ts = [r["ts"] for r in rows]
        gaps: list[tuple[int, int, int]] = []
        threshold = expected_step * min_gap_factor
        for a, b in zip(ts, ts[1:]):
            if (b - a) > threshold:
                gaps.append((a, b, b - a))
        return gaps

    def duplicate_trade_count(self) -> int:
        """trade_uid is PK so true duplicates are impossible; report natural-key collisions."""
        with self._lock:
            row = self.conn.execute(
                "SELECT COALESCE(SUM(c-1),0) AS dups FROM ("
                "  SELECT COUNT(*) AS c FROM trades "
                "  GROUP BY transaction_hash, token_id, side, price, size, proxy_wallet, ts"
                ") WHERE c > 1"
            ).fetchone()
        return row["dups"] or 0

    def execute(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        """Escape hatch for ad-hoc read queries (used by status/demo)."""
        with self._lock:
            rows = self.conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]
