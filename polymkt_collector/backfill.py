"""Historical backfill: price history (windowed + stitched) and recent trades.

Resumable via the `checkpoints` table; all writes are idempotent so re-running never
duplicates rows. After trades land, volume buckets + features are recomputed for the token.
"""

from __future__ import annotations

import asyncio

from .clients.clob import ClobClient
from .clients.data import DataClient
from .config import Config
from .features import FeatureEngine
from .logging_setup import get_logger
from .storage.db import Database
from .storage.models import PricePoint, Trade
from .util import now_utc_seconds

log = get_logger("backfill")


def price_windows(start_ts: int, end_ts: int, fidelity_min: int, max_points: int):
    """Yield (w_start, w_end) windows sized to stay under the ~10k-point response cap."""
    window = max(fidelity_min, 1) * 60 * max_points
    w = start_ts
    while w < end_ts:
        yield w, min(w + window, end_ts)
        w += window


class Backfill:
    def __init__(self, db: Database, clob: ClobClient, data: DataClient, config: Config):
        self.db = db
        self.clob = clob
        self.data = data
        self.config = config
        self.features = FeatureEngine(db, config)

    # ----------------------------------------------------------------- prices
    async def backfill_prices_for_token(self, token_id: str) -> int:
        cfg = self.config.backfill
        fidelity = cfg.price_fidelity_minutes
        end_ts = now_utc_seconds()
        start_ts = self.config.backfill_start_ts

        # Establish the start of available history when no explicit start is configured:
        # a single coarse interval=max call reveals the token's first timestamp.
        if start_ts is None:
            coarse = await self.clob.prices_history(token_id, interval="max", fidelity=max(60, fidelity))
            if not coarse:
                return 0  # dead/resolved token with no served history
            # Upsert the coarse series immediately (cheap, gives a baseline).
            self.db.upsert_price_history(
                PricePoint(token_id=token_id, ts=p["t"], price=p["p"]) for p in coarse
            )
            start_ts = int(coarse[0]["t"])
            # If the coarse pull at coarse fidelity did NOT hit the cap, and the requested
            # fidelity equals the coarse one, we are already complete.
            if fidelity >= 60 and len(coarse) < cfg.price_window_max_points:
                self.db.set_checkpoint("price", token_id, str(end_ts))
                return len(coarse)

        # Resume from checkpoint if we have advanced past `start_ts` before.
        ckpt = self.db.get_checkpoint("price", token_id)
        if ckpt:
            try:
                start_ts = max(start_ts, int(ckpt))
            except ValueError:
                pass

        total = 0
        for w_start, w_end in price_windows(
            start_ts, end_ts, fidelity, cfg.price_window_max_points
        ):
            history = await self.clob.prices_history(
                token_id, start_ts=w_start, end_ts=w_end, fidelity=fidelity
            )
            if history:
                n = self.db.upsert_price_history(
                    PricePoint(token_id=token_id, ts=p["t"], price=p["p"]) for p in history
                )
                total += n
            self.db.set_checkpoint("price", token_id, str(w_end))
        return total

    async def backfill_prices(self, token_ids: list[str]) -> int:
        total = 0
        for tok in token_ids:
            try:
                total += await self.backfill_prices_for_token(tok)
            except Exception as e:
                log.warning("price_backfill_error", token=tok[:14], error=str(e)[:160])
        log.info("price_backfill_done", tokens=len(token_ids), points=total)
        return total

    # ----------------------------------------------------------------- trades
    async def backfill_trades_for_condition(self, condition_id: str) -> int:
        cfg = self.config.backfill
        limit = cfg.trades_page_limit
        offset = 0
        total_new = 0
        while offset < cfg.trades_max_offset:
            rows = await self.data.trades(
                condition_ids=[condition_id], limit=limit, offset=offset
            )
            if not rows:
                break
            trades = [Trade.from_data_api(r) for r in rows]
            total_new += self.db.upsert_trades(trades)
            self.db.set_checkpoint("trades", condition_id, str(offset + len(rows)))
            if len(rows) < limit:
                break
            offset += limit
        return total_new

    async def backfill_trades(self, condition_ids: list[str]) -> int:
        total = 0
        for cid in condition_ids:
            try:
                total += await self.backfill_trades_for_condition(cid)
            except Exception as e:
                log.warning("trade_backfill_error", cond=cid[:14], error=str(e)[:160])
        log.info("trade_backfill_done", conditions=len(condition_ids), new_trades=total)
        return total

    # ------------------------------------------------------------------- run
    async def run(self, limit_markets: int | None = None) -> dict:
        markets = self.db.get_markets(only_with_tokens=True)
        # Prioritize OPEN markets first (only open markets serve CLOB price history), then by
        # volume, so a capped run gets markets with both price series AND trades.
        markets.sort(key=lambda m: (1 if m.get("closed") else 0, -(m.get("volume") or 0)))
        if limit_markets:
            markets = markets[:limit_markets]

        token_ids: list[str] = []
        condition_ids: list[str] = []
        for m in markets:
            condition_ids.append(m["condition_id"])
            for t in (m["token_id_yes"], m["token_id_no"]):
                if t:
                    token_ids.append(t)

        log.info("backfill_start", markets=len(markets), tokens=len(token_ids))
        price_pts = await self.backfill_prices(token_ids)
        new_trades = await self.backfill_trades(condition_ids)

        # Recompute volume buckets + features for affected tokens (offloaded from loop).
        feat = await asyncio.to_thread(self.features.run, token_ids)

        summary = {
            "markets": len(markets),
            "tokens": len(token_ids),
            "price_points": price_pts,
            "new_trades": new_trades,
            "buckets": feat["buckets"],
            "features": feat["features"],
            "divergences": feat["divergences"],
        }
        log.info("backfill_complete", **summary)
        return summary
