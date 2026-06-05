"""Capture price dynamics around sudden, news-triggered moves ('shocks').

Motivation: war / ceasefire / missile-strike markets often get *decided* by a single news
event — price gaps from one regime to another within minutes/hours. This module finds those
moves and records a fine (1-minute) window of [trigger - N h, trigger + N h] so the
absorption of the triggering news can be studied minute-by-minute.

Reality note (verified): resolved markets usually serve NO price history, but markets whose
outcome was just decided by a shock are typically still OPEN (or very recently closed) and DO
serve full history — exactly the cases we want. The detection/measurement math is pure and
unit-tested; the I/O lives in `ShockCapture`.
"""

from __future__ import annotations

from typing import Any

from .clients.clob import ClobClient
from .clients.data import DataClient
from .config import Config
from .features import FeatureEngine
from .logging_setup import get_logger
from .storage.db import Database
from .storage.models import PricePoint, Trade
from .util import now_utc_seconds

log = get_logger("shocks")

Point = dict[str, Any]  # {"t": int seconds, "p": float}


def _median(xs: list[float]) -> float | None:
    if not xs:
        return None
    s = sorted(xs)
    n = len(s)
    mid = n // 2
    return s[mid] if n % 2 else (s[mid - 1] + s[mid]) / 2.0


def steepest_move(history: list[Point], window_s: float) -> dict[str, Any] | None:
    """Find the steepest price move spanning <= window_s seconds, as a TIGHT interval.

    For each endpoint k, looks back within the window for the trough (largest subsequent
    rise) and the peak (largest subsequent drop); the global best gives a tight
    trough->peak (up) or peak->trough (down) interval. Returns
    {start_ts, end_ts, p_start, p_end, d_price}, or None if history is too short. Pure.
    """
    n = len(history)
    if n < 2:
        return None
    eps = 1e-9
    best = None
    best_span = None
    for k in range(n):
        tk = history[k]["t"]
        pk = history[k]["p"]
        lo_p, lo_i = pk, k
        hi_p, hi_i = pk, k
        j = k
        while j >= 0 and tk - history[j]["t"] <= window_s:
            if history[j]["p"] < lo_p:
                lo_p, lo_i = history[j]["p"], j
            if history[j]["p"] > hi_p:
                hi_p, hi_i = history[j]["p"], j
            j -= 1
        # Candidate up-move (trough -> k) and down-move (peak -> k).
        for start_i, d in ((lo_i, pk - lo_p), (hi_i, pk - hi_p)):
            if start_i == k:
                continue
            span = tk - history[start_i]["t"]
            ad = abs(d)
            if (
                best is None
                or ad > abs(best["d_price"]) + eps
                or (ad >= abs(best["d_price"]) - eps and span < best_span)
            ):
                best = {
                    "start_ts": int(history[start_i]["t"]),
                    "end_ts": int(tk),
                    "p_start": float(history[start_i]["p"]),
                    "p_end": float(pk),
                    "d_price": float(d),
                }
                best_span = span
    return best


def measure_shock(
    fine: list[Point], move: dict[str, Any], *, settle_tolerance: float,
    min_stable_seconds: int = 1800, local_window_s: int = 6 * 3600,
    majority_frac: float = 0.8,
) -> dict[str, Any]:
    """Measure the move endpoints, pre/post levels, and absorption around the detected move.

      - p_move_start / p_move_end : the price at the START and END of the steep move leg.
      - d_price : p_move_end - p_move_start (the move's signed magnitude).
      - trigger_ts : the move's start (departure point from the steepest-move detection).
      - t_majority_seconds : time from move_start to cover `majority_frac` (default 80%) of the
                   move — i.e. how long "most of the move" took.
      - p_before   : median over [move_start - local_window, move_start] (pre-news baseline).
      - p_after    : median over [move_end, move_end + local_window]      (settled level).
      - move_seconds   : move_start -> first arrival within tolerance of p_after.
      - absorb_seconds : move_start -> the earliest point from which price STAYS within
                   tolerance of p_after for at least min_stable_seconds (else None).
    Pure function.
    """
    w_start = fine[0]["t"]
    w_end = fine[-1]["t"]
    move_start = move["start_ts"]
    move_end = move["end_ts"]

    pre = [p["p"] for p in fine if move_start - local_window_s <= p["t"] <= move_start]
    post = [p["p"] for p in fine if move_end <= p["t"] <= move_end + local_window_s]
    p_before = _median(pre) if pre else move["p_start"]
    p_after = _median(post) if post else move["p_end"]
    d = p_after - p_before

    after = [p for p in fine if p["t"] >= move_start]
    move_arrival = move_end
    for p in after:
        if abs(p["p"] - p_after) <= settle_tolerance:
            move_arrival = p["t"]
            break
    # Time to complete the MAJORITY (default 80%) of the move from its start price.
    p_move_start = move["p_start"]
    p_move_end = move["p_end"]
    target = abs(p_move_end - p_move_start) * majority_frac
    t_majority_seconds = None
    for p in after:
        if abs(p["p"] - p_move_start) >= target:
            t_majority_seconds = p["t"] - move_start
            break
    absorb_ts = None
    for idx, p in enumerate(after):
        if all(abs(q["p"] - p_after) <= settle_tolerance for q in after[idx:]):
            if (w_end - p["t"]) >= min_stable_seconds:
                absorb_ts = p["t"]
            break
    absorb_seconds = (absorb_ts - move_start) if absorb_ts is not None else None

    # Headline magnitude/direction come from the detected steep move (robust to round-trips
    # whose net pre/post change is small); p_before/p_after give the surrounding levels.
    move_d = move["d_price"]
    return {
        "trigger_ts": move_start,
        "direction": "up" if move_d >= 0 else "down",
        "p_move_start": p_move_start,
        "p_move_end": p_move_end,
        "p_before": p_before,
        "p_after": p_after,
        "d_price": move_d,
        "net_change": d,
        "t_majority_seconds": t_majority_seconds,
        "move_seconds": max(0, move_arrival - move_start),
        "absorb_seconds": absorb_seconds,
        "window_start_ts": w_start,
        "window_end_ts": w_end,
    }


class ShockCapture:
    def __init__(self, db: Database, clob: ClobClient, data: DataClient, config: Config):
        self.db = db
        self.clob = clob
        self.data = data
        self.config = config
        self.features = FeatureEngine(db, config)

    def _candidate_markets(self) -> list[dict[str, Any]]:
        kws = self.config.shocks.slug_keywords
        if not kws:
            like = "1=1"
            params: list[Any] = []
        else:
            like = " OR ".join("slug LIKE ?" for _ in kws)
            params = [f"%{k}%" for k in kws]
        sql = (
            f"SELECT condition_id, slug, question, token_id_yes, token_id_no, closed, volume "
            f"FROM markets WHERE token_id_yes IS NOT NULL AND ({like}) "
            f"ORDER BY volume DESC LIMIT ?"
        )
        params.append(self.config.shocks.max_candidates)
        return self.db.execute(sql, params)

    async def _capture_window(self, token_id: str, trigger_hint_ts: int) -> list[Point]:
        cfg = self.config.shocks
        w = cfg.window_hours * 3600
        start = trigger_hint_ts - w
        end = trigger_hint_ts + w
        # 48h at 1-min fidelity = 2880 points, well under the ~10k response cap -> one call.
        fine = await self.clob.prices_history(
            token_id, start_ts=start, end_ts=end, fidelity=cfg.fine_fidelity_minutes
        )
        if fine:
            self.db.upsert_price_history(
                PricePoint(token_id=token_id, ts=p["t"], price=p["p"]) for p in fine
            )
        return fine

    async def _capture_trades_window(self, condition_id: str, w_start: int, w_end: int) -> int:
        """Best-effort: pull recent trades (Data API ~3000 cap) and keep those in-window."""
        cfg = self.config.backfill
        offset = 0
        kept = 0
        while offset < cfg.trades_max_offset:
            rows = await self.data.trades(condition_ids=[condition_id], limit=cfg.trades_page_limit,
                                          offset=offset)
            if not rows:
                break
            trades = [Trade.from_data_api(r) for r in rows]
            in_window = [t for t in trades if t.ts and w_start <= t.ts <= w_end]
            kept += self.db.upsert_trades(in_window)
            offset += len(rows)
            # The API returns most-recent-first; once the page is entirely older than the
            # window start we can stop.
            if rows and all((Trade.from_data_api(r).ts or 0) < w_start for r in rows):
                break
            if len(rows) < cfg.trades_page_limit:
                break
        return kept

    async def capture(self) -> list[dict[str, Any]]:
        cfg = self.config.shocks
        candidates = self._candidate_markets()
        log.info("shock_scan", candidates=len(candidates), min_move=cfg.min_move)
        detected: list[dict[str, Any]] = []

        for m in candidates:
            token = m["token_id_yes"]
            coarse = await self.clob.prices_history(
                token, interval="max", fidelity=cfg.detect_fidelity_minutes
            )
            if len(coarse) < 24:
                continue
            move = steepest_move(coarse, cfg.detect_window_hours * 3600)
            if not move or abs(move["d_price"]) < cfg.min_move:
                continue
            detected.append({"market": m, "coarse_move": move})

        # Most recent triggers first; capture fine windows until we have max_events genuine
        # shocks (a candidate is dropped if its in-window steep move is below min_move, e.g.
        # a coarse blip that doesn't survive at 1-min resolution).
        detected.sort(key=lambda d: -d["coarse_move"]["start_ts"])

        results: list[dict[str, Any]] = []
        for d in detected:
            if len(results) >= cfg.max_events:
                break
            m = d["market"]
            token = m["token_id_yes"]
            hint = d["coarse_move"]["start_ts"]
            fine = await self._capture_window(token, hint)
            if len(fine) < 5:
                log.warning("shock_window_empty", slug=m["slug"])
                continue
            fine_move = steepest_move(fine, cfg.detect_window_hours * 3600) or d["coarse_move"]
            if abs(fine_move["d_price"]) < cfg.min_move:
                log.debug("shock_weak_in_window", slug=m["slug"][:48],
                          d_price=round(fine_move["d_price"], 3))
                continue
            metrics = measure_shock(
                fine, fine_move,
                settle_tolerance=cfg.settle_tolerance,
                min_stable_seconds=cfg.min_stable_minutes * 60,
            )
            n_trades = 0
            if cfg.capture_trades:
                await self._capture_trades_window(
                    m["condition_id"], metrics["window_start_ts"], metrics["window_end_ts"]
                )
                self.features.run_for_token(token)
                # Report total trades present in the window (not just newly inserted).
                n_trades = self.db.execute(
                    "SELECT COUNT(*) c FROM trades WHERE condition_id=? AND ts BETWEEN ? AND ?",
                    (m["condition_id"], metrics["window_start_ts"], metrics["window_end_ts"]),
                )[0]["c"]

            row = {
                "token_id": token,
                "condition_id": m["condition_id"],
                "slug": m["slug"],
                "question": m["question"],
                "fidelity_minutes": cfg.fine_fidelity_minutes,
                "n_price_points": len(fine),
                "n_trades": n_trades,
                "closed": m.get("closed"),
                **metrics,
            }
            self.db.upsert_shock_event(row)
            results.append(row)
            log.info(
                "shock_captured", slug=m["slug"][:48], direction=row["direction"],
                d_price=round(row["d_price"], 3), points=row["n_price_points"],
                trades=n_trades,
            )
        log.info("shocks_complete", captured=len(results))
        return results

    async def run(self) -> dict[str, Any]:
        events = await self.capture()
        return {"captured": len(events), "events": events}
