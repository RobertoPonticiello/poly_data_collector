"""WebSocket payload parsing + WS->model conversion, using recorded samples."""

from __future__ import annotations

import json

from polymkt_collector.clients.ws import build_subscribe_message, parse_ws_payload
from polymkt_collector.storage.models import Trade


def test_parse_single_object(ws_samples):
    msgs = parse_ws_payload(json.dumps(ws_samples["book"]))
    assert len(msgs) == 1
    assert msgs[0]["event_type"] == "book"


def test_parse_array_of_messages(ws_samples):
    payload = json.dumps([ws_samples["book"], ws_samples["last_trade_price"]])
    msgs = parse_ws_payload(payload)
    assert [m["event_type"] for m in msgs] == ["book", "last_trade_price"]


def test_parse_ignores_pong_and_garbage():
    assert parse_ws_payload("PONG") == []
    assert parse_ws_payload("PING") == []
    assert parse_ws_payload("") == []
    assert parse_ws_payload("not json") == []
    assert parse_ws_payload(b"\xff\xfe") == []
    # Valid JSON but no event_type is dropped.
    assert parse_ws_payload('{"foo": "bar"}') == []


def test_parse_bytes(ws_samples):
    raw = json.dumps(ws_samples["best_bid_ask"]).encode()
    msgs = parse_ws_payload(raw)
    assert msgs[0]["event_type"] == "best_bid_ask"


def test_all_known_event_types_parse(ws_samples):
    for name, sample in ws_samples.items():
        msgs = parse_ws_payload(json.dumps(sample))
        assert len(msgs) == 1, name
        assert msgs[0]["event_type"] == name


def test_ws_last_trade_to_trade_ms_to_seconds(ws_samples):
    t = Trade.from_ws_last_trade(ws_samples["last_trade_price"])
    assert t.token_id == "111111"
    assert t.condition_id == "0xcond"
    assert t.side == "BUY"
    assert t.price == 0.415
    assert t.size == 12.5
    assert t.ts == 1748000006  # 1748000006000 ms -> seconds
    assert t.source == "ws"


def test_build_subscribe_message():
    sub = build_subscribe_message(["111", "222"], custom_feature_enabled=True)
    assert sub["assets_ids"] == ["111", "222"]
    assert sub["type"] == "market"
    assert sub["custom_feature_enabled"] is True
    assert sub["initial_dump"] is True
    assert sub["level"] == 2
