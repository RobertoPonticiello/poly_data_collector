"""Per-endpoint async token-bucket rate limiting.

Encodes the official Polymarket budgets (per 10s sliding window, see DECISIONS.md §1) and
allows ourselves only a safe fraction of each so we never approach the throttling threshold.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass

# Official budgets as (requests, window_seconds), keyed by a logical endpoint name.
# We use the documented per-10s numbers. See DECISIONS.md.
OFFICIAL_BUDGETS: dict[str, tuple[int, float]] = {
    # Gamma
    "gamma:general": (4000, 10),
    "gamma:events": (500, 10),
    "gamma:markets": (300, 10),
    "gamma:listing": (900, 10),  # combined markets+events listing
    "gamma:tags": (200, 10),
    "gamma:search": (350, 10),
    # Data API
    "data:general": (1000, 10),
    "data:trades": (200, 10),
    "data:positions": (150, 10),
    # CLOB market data
    "clob:prices-history": (1000, 10),
    "clob:batch-prices-history": (500, 10),
    "clob:book": (1500, 10),
    "clob:books": (500, 10),
    "clob:price": (1500, 10),
    "clob:midpoint": (1500, 10),
    # External
    "gdelt": (2, 10),  # GDELT: ~1 req / 5s -> 2 per 10s (further serialized in client)
}


@dataclass
class _Bucket:
    capacity: float
    tokens: float
    refill_per_sec: float
    updated: float
    lock: asyncio.Lock


class RateLimiter:
    """A registry of token buckets, one per endpoint key.

    `acquire(key)` blocks until a token is available, refilling continuously.
    """

    def __init__(self, safety_fraction: float = 0.5):
        self.safety_fraction = max(0.01, min(1.0, safety_fraction))
        self._buckets: dict[str, _Bucket] = {}
        self._registry_lock = asyncio.Lock()

    def _budget_for(self, key: str) -> tuple[int, float]:
        if key in OFFICIAL_BUDGETS:
            return OFFICIAL_BUDGETS[key]
        # Fall back to the host's general budget.
        host = key.split(":", 1)[0]
        return OFFICIAL_BUDGETS.get(f"{host}:general", (100, 10))

    async def _get_bucket(self, key: str) -> _Bucket:
        bucket = self._buckets.get(key)
        if bucket is not None:
            return bucket
        async with self._registry_lock:
            bucket = self._buckets.get(key)
            if bucket is not None:
                return bucket
            reqs, window = self._budget_for(key)
            effective = max(1.0, reqs * self.safety_fraction)
            refill = effective / window
            bucket = _Bucket(
                capacity=effective,
                tokens=effective,
                refill_per_sec=refill,
                updated=time.monotonic(),
                lock=asyncio.Lock(),
            )
            self._buckets[key] = bucket
            return bucket

    async def acquire(self, key: str, cost: float = 1.0) -> None:
        bucket = await self._get_bucket(key)
        async with bucket.lock:
            while True:
                now = time.monotonic()
                elapsed = now - bucket.updated
                bucket.updated = now
                bucket.tokens = min(bucket.capacity, bucket.tokens + elapsed * bucket.refill_per_sec)
                if bucket.tokens >= cost:
                    bucket.tokens -= cost
                    return
                needed = cost - bucket.tokens
                wait = needed / bucket.refill_per_sec
                await asyncio.sleep(wait)
