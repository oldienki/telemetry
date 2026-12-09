"""Canonical TelemetryEvent domain record and timestamp helper."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from light_telemetry.serialize import now_micros

__all__ = ["TelemetryEvent", "now_micros"]


@dataclass(slots=True)
class TelemetryEvent:
    """Normalized telemetry event shared across decode, bus, storage, and HTTP/WS."""

    topic: str
    id: str
    class_: str
    ts: int
    payload: Any = None
    ingress_ts: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Serialize to JSON-compatible dict matching the Rust schema."""
        return {
            "topic": self.topic,
            "id": self.id,
            "class": self.class_,
            "ts": self.ts,
            "payload": self.payload,
            "ingress_ts": self.ingress_ts,
        }

    def to_json(self) -> str:
        """Encode to compact JSON string."""
        return json.dumps(self.to_dict(), separators=(",", ":"))
