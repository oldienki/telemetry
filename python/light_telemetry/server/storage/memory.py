"""In-memory ring-buffer storage engine."""

from __future__ import annotations

from collections import deque

from ..event import TelemetryEvent
from . import QueryFilter

DEFAULT_CAPACITY = 100_000


class MemoryEngine:
    """Fixed-capacity FIFO ring retaining the most recent telemetry events."""

    def __init__(self, capacity: int = DEFAULT_CAPACITY) -> None:
        if capacity < 0:
            raise ValueError(f"memory capacity must be non-negative, got {capacity}")
        self._capacity = capacity
        self._ring: deque[TelemetryEvent] = deque()

    async def append(self, event: TelemetryEvent) -> None:
        """Append ``event``, evicting the oldest entry if full."""
        if self._capacity == 0:
            return
        if len(self._ring) >= self._capacity:
            self._ring.popleft()
        self._ring.append(event)

    async def query(self, filter_spec: QueryFilter) -> list[TelemetryEvent]:
        """Return matching events oldest first, honoring ``limit``."""
        out: list[TelemetryEvent] = []
        if filter_spec.limit == 0:
            return out
        for ev in self._ring:
            if filter_spec.matches(ev):
                out.append(ev)
                if filter_spec.limit is not None and len(out) >= filter_spec.limit:
                    break
        return out

    async def cleanup(self, older_than_ts: int) -> int:
        """Evict events strictly older than ``older_than_ts``."""
        before = len(self._ring)
        self._ring = deque(ev for ev in self._ring if ev.ingress_ts >= older_than_ts)
        return before - len(self._ring)

    async def close(self) -> None:
        """No-op cleanup for protocol parity."""
        return
