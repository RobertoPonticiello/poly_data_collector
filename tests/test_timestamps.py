"""Timestamp normalization and field-parsing helpers."""

from __future__ import annotations

from datetime import datetime, timezone

from polymkt_collector.util import (
    floor_bucket,
    gdelt_datetime,
    iso_to_utc_seconds,
    parse_json_array_field,
    to_float,
    to_utc_seconds,
)


def test_seconds_passthrough():
    assert to_utc_seconds(1776929444) == 1776929444
    assert to_utc_seconds("1776929444") == 1776929444


def test_milliseconds_detected_and_converted():
    # WS timestamps are ms; magnitude > 1e12 => divide by 1000.
    assert to_utc_seconds(1748000006000) == 1748000006
    assert to_utc_seconds("1748000006000") == 1748000006


def test_none_and_garbage():
    assert to_utc_seconds(None) is None
    assert to_utc_seconds("") is None
    assert to_utc_seconds("not-a-number") is None


def test_iso_parsing_utc():
    # 'Z' suffix and naive treated as UTC.
    expected = int(datetime(2026, 4, 22, tzinfo=timezone.utc).timestamp())
    assert iso_to_utc_seconds("2026-04-22T00:00:00Z") == expected
    assert iso_to_utc_seconds("2026-04-22T00:00:00") == expected  # naive => UTC
    assert iso_to_utc_seconds("1970-01-01T00:00:00Z") == 0
    assert iso_to_utc_seconds(None) is None
    assert iso_to_utc_seconds("garbage") is None


def test_gdelt_datetime_roundtrip():
    ts = int(datetime(2026, 4, 18, 12, 30, 5, tzinfo=timezone.utc).timestamp())
    assert gdelt_datetime(ts) == "20260418123005"


def test_parse_json_array_field_quirk():
    # Gamma returns these as JSON-ENCODED STRINGS.
    assert parse_json_array_field('["10355", "11299"]') == ["10355", "11299"]
    assert parse_json_array_field('["Yes", "No"]') == ["Yes", "No"]
    assert parse_json_array_field(["a", "b"]) == ["a", "b"]  # already a list
    assert parse_json_array_field(None) == []
    assert parse_json_array_field("") == []
    assert parse_json_array_field("notjson") == ["notjson"]


def test_to_float():
    assert to_float("0.5") == 0.5
    assert to_float(None, default=0.0) == 0.0
    assert to_float("", default=1.0) == 1.0
    assert to_float("bad", default=None) is None


def test_floor_bucket():
    assert floor_bucket(1000, 60) == 960
    assert floor_bucket(1000, 300) == 900
    assert floor_bucket(1200, 60) == 1200
