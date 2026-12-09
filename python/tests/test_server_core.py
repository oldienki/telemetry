"""Triad tests for TelemetryEvent, decode, metrics, SessionRegistry, and EventBus."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import msgpack
import pytest

from light_telemetry.server import bus, decode, event, metrics, session

SPEC_VECTORS = Path(__file__).resolve().parents[2] / "spec" / "test-vectors"


def _max_sized_json(extra: int) -> bytes:
    prefix = b'{"topic":"t","id":"i","class":"c","ts":1,"payload":{"big":"'
    suffix = b'"}}'
    fill_len = decode.MAX_DATAGRAM - len(prefix) - len(suffix) + extra
    return prefix + (b"x" * fill_len) + suffix


def test_golden_json_and_msgpack_decode_identical() -> None:
    raw_json = (SPEC_VECTORS / "packet_sample.json").read_bytes()
    raw_msgpack = (SPEC_VECTORS / "packet_sample.msgpack").read_bytes()
    ev_json = decode.decode(raw_json, 42)
    ev_mp = decode.decode(raw_msgpack, 42)
    assert ev_json == ev_mp
    assert ev_json.topic == "db.query"
    assert ev_json.ingress_ts == 42
    as_dict = ev_json.to_dict()
    assert as_dict["class"] == ev_json.class_
    assert "class_" not in as_dict
    assert json.loads(ev_json.to_json()) == as_dict


def test_missing_payload_defaults_to_none_and_ingress_ts_overwritten() -> None:
    raw = json.dumps(
        {"topic": "t", "id": "i", "class": "c", "ts": 7, "ingress_ts": 999}
    ).encode()
    ev = decode.decode(raw, 5)
    assert ev.payload is None
    assert ev.ingress_ts == 5


def test_datagram_at_exact_max_size_decodes() -> None:
    d = _max_sized_json(0)
    assert len(d) == decode.MAX_DATAGRAM
    ev = decode.decode(d, 1)
    assert ev.topic == "t"


def test_oversized_and_empty_datagram_rejected() -> None:
    with pytest.raises(decode.DecodeError, match="empty"):
        decode.decode(b"", 0)

    oversized = _max_sized_json(1)
    assert len(oversized) == decode.MAX_DATAGRAM + 1
    with pytest.raises(decode.DecodeError, match="oversized"):
        decode.decode(oversized, 0)


@pytest.mark.parametrize("raw", [b"\x00\x01", b"[1,2]", b"{bad", b"null"])
def test_bad_wire_format_or_malformed_json_rejected(raw: bytes) -> None:
    with pytest.raises(decode.DecodeError):
        decode.decode(raw, 0)


def test_decode_rejects_missing_or_invalid_required_fields() -> None:
    missing_topic = json.dumps({"id": "i", "class": "c", "ts": 1}).encode()
    with pytest.raises(decode.DecodeError, match="topic"):
        decode.decode(missing_topic, 0)

    bool_ts = json.dumps({"topic": "t", "id": "i", "class": "c", "ts": True}).encode()
    with pytest.raises(decode.DecodeError, match="ts"):
        decode.decode(bool_ts, 0)

    neg_ts = msgpack.packb({"topic": "t", "id": "i", "class": "c", "ts": -1})
    assert isinstance(neg_ts, bytes)
    with pytest.raises(decode.DecodeError, match="ts"):
        decode.decode(neg_ts, 0)


def test_metrics_counters_increment() -> None:
    before_drop = metrics.dropped_packets_total()
    before_err = metrics.decode_errors_total()
    metrics.inc_dropped()
    metrics.inc_decode_error()
    assert metrics.dropped_packets_total() == before_drop + 1
    assert metrics.decode_errors_total() == before_err + 1


def test_session_registry_lifecycle() -> None:
    reg = session.SessionRegistry()
    addr = ("127.0.0.1", 5001)
    reg.touch_at(addr, 10.0)
    reg.touch_at(addr, 11.0)
    assert len(reg) == 1
    assert reg.active_addrs() == [addr]
    assert reg.evict_stale(5.0, now=15.0) == 0
    assert reg.evict_stale(5.0, now=17.0) == 1
    assert len(reg) == 0

    reg.touch_at(addr, 10.0)
    assert reg.evict_stale(0.0, now=10.001) == 1


def test_event_bus_fanout_lag_and_unsubscribe_cleanup() -> None:
    async def scenario() -> None:
        b = bus.EventBus(capacity=2)
        ev1 = event.TelemetryEvent(
            topic="t", id="1", class_="c", ts=1, payload=None, ingress_ts=1
        )
        ev2 = event.TelemetryEvent(
            topic="t", id="2", class_="c", ts=2, payload=None, ingress_ts=2
        )
        ev3 = event.TelemetryEvent(
            topic="t", id="3", class_="c", ts=3, payload=None, ingress_ts=3
        )

        async with b.subscribe() as rx1, b.subscribe() as rx2:
            assert b.subscriber_count() == 2
            assert b.publish(ev1) == 2
            got1 = await rx1.recv()
            got2 = await rx2.recv()
            assert got1 == ev1
            assert got2 == ev1

            b.publish(ev1)
            b.publish(ev2)
            b.publish(ev3)
            first = await rx1.recv()
            assert first == bus.Lagged(skipped=1)
            second = await rx1.recv()
            assert second == ev2

        assert b.subscriber_count() == 0

    asyncio.run(scenario())
