"""Small shared utilities: timestamp normalization, parsing helpers.

Timestamp discipline (see DECISIONS.md): everything stored is **UTC epoch seconds**.
- CLOB /prices-history `t` and Data API `timestamp` are already seconds.
- WebSocket timestamps are milliseconds.
`to_utc_seconds()` auto-detects ms vs s by magnitude so a stray unit never corrupts data.
"""

from __future__ import annotations

import json
import math
from datetime import datetime, timezone
from typing import Any

# Threshold above which an epoch value is interpreted as milliseconds.
# 1e12 seconds is the year 33658; any real epoch-seconds value is well below it,
# while epoch-ms for any plausible date (>= year 2001) is well above it.
_MS_THRESHOLD = 1_000_000_000_000


def to_utc_seconds(value: Any) -> int | None:
    """Normalize an epoch timestamp (seconds or milliseconds) to integer UTC seconds.

    Accepts int/float/str. Returns None for missing/unparseable input.
    """
    if value is None or value == "":
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(v) or math.isinf(v):
        return None
    if v >= _MS_THRESHOLD:
        v = v / 1000.0
    return int(v)


def iso_to_utc_seconds(value: str | None) -> int | None:
    """Parse an ISO-8601 string (e.g. '2026-04-22T00:00:00Z') to UTC epoch seconds."""
    if not value:
        return None
    s = value.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.astimezone(timezone.utc).timestamp())


def now_utc_seconds() -> int:
    return int(datetime.now(timezone.utc).timestamp())


def utc_iso(ts: int | float | None) -> str | None:
    """Render UTC epoch seconds as an ISO-8601 string (for logs/status)."""
    if ts is None:
        return None
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def gdelt_datetime(ts: int) -> str:
    """Render UTC epoch seconds as GDELT's YYYYMMDDHHMMSS format."""
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y%m%d%H%M%S")


def parse_json_array_field(value: Any) -> list[Any]:
    """Gamma returns clobTokenIds/outcomes/outcomePrices as JSON-ENCODED STRINGS.

    This tolerantly returns a Python list whether the field is already a list, a JSON
    string, or missing.
    """
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        s = value.strip()
        if not s:
            return []
        try:
            parsed = json.loads(s)
            return parsed if isinstance(parsed, list) else [parsed]
        except json.JSONDecodeError:
            return [s]
    return [value]


def to_float(value: Any, default: float | None = None) -> float | None:
    try:
        if value is None or value == "":
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def floor_bucket(ts: int, bucket_seconds: int) -> int:
    """Floor a UTC-seconds timestamp to the start of its fixed bucket."""
    return (int(ts) // bucket_seconds) * bucket_seconds
