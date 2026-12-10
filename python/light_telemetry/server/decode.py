"""Wire-format detection and decoding for LightTelemetry JSON/MessagePack datagrams."""

from __future__ import annotations

import json
from typing import Any

from .event import TelemetryEvent

MAX_DATAGRAM = 65_507


class DecodeError(ValueError):
    """Raised when a telemetry datagram or WS frame fails validation."""


def _parse_json(datagram: bytes) -> Any:
    try:
        return json.loads(datagram)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise DecodeError(f"json decode failed: {exc}") from exc


def _parse_msgpack(datagram: bytes) -> Any:
    try:
        import msgpack
    except ImportError as exc:
        raise DecodeError("msgpack package not installed") from exc
    try:
        return msgpack.unpackb(datagram, raw=False, strict_map_key=False)
    except Exception as exc:
        raise DecodeError(f"msgpack decode failed: {exc}") from exc


def _require_str(raw: dict[str, Any], key: str) -> str:
    if key not in raw:
        raise DecodeError(f"missing required field {key!r}")
    val = raw[key]
    if not isinstance(val, str):
        raise DecodeError(f"field {key!r} must be a string")
    return val


def _require_u64(raw: dict[str, Any], key: str) -> int:
    if key not in raw:
        raise DecodeError(f"missing required field {key!r}")
    val = raw[key]
    if isinstance(val, bool) or not isinstance(val, int) or val < 0:
        raise DecodeError(f"field {key!r} must be a non-negative integer")
    return val


def decode(datagram: bytes, ingress_ts: int) -> TelemetryEvent:
    """Decode one JSON or MessagePack datagram and stamp ``ingress_ts``."""
    if not datagram:
        raise DecodeError("empty datagram")
    if len(datagram) > MAX_DATAGRAM:
        raise DecodeError(f"oversized datagram: {len(datagram)} bytes")

    first = datagram[0]
    if first == 0x7B:
        raw = _parse_json(datagram)
    elif 0x80 <= first <= 0x8F or first in (0xDE, 0xDF):
        raw = _parse_msgpack(datagram)
    else:
        raise DecodeError(f"unknown wire format byte: 0x{first:02X}")

    if not isinstance(raw, dict):
        raise DecodeError("wire packet must decode to a map/object")

    topic = _require_str(raw, "topic")
    event_id = _require_str(raw, "id")
    class_ = _require_str(raw, "class")
    ts = _require_u64(raw, "ts")
    payload = raw.get("payload", None)

    return TelemetryEvent(
        topic=topic,
        id=event_id,
        class_=class_,
        ts=ts,
        payload=payload,
        ingress_ts=ingress_ts,
    )
