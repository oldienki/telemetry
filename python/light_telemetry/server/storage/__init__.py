"""Storage layer protocol, query filter, and bus-to-storage pipeline."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Protocol

from ..bus import BusClosedError, EventBus, Lagged, Subscriber
from ..event import TelemetryEvent

log = logging.getLogger(__name__)


class StorageError(RuntimeError):
    """Raised when storage initialization or I/O fails."""


@dataclass(frozen=True, slots=True)
class QueryFilter:
    """Compound filter for stored event queries matching Rust ``QueryFilter``."""

    topic: str | None = None
    class_: str | None = None
    id: str | None = None
    since: int | None = None
    until: int | None = None
    limit: int | None = None

    def matches(self, ev: TelemetryEvent) -> bool:
        """Return whether ``ev`` satisfies every set filter field."""
        if self.topic is not None and ev.topic != self.topic:
            return False
        if self.class_ is not None and ev.class_ != self.class_:
            return False
        if self.id is not None and ev.id != self.id:
            return False
        if self.since is not None and ev.ingress_ts < self.since:
            return False
        return not (self.until is not None and ev.ingress_ts > self.until)


class StorageEngine(Protocol):
    """Async persistence boundary for telemetry events."""

    async def append(self, event: TelemetryEvent) -> None:
        """Persist one event."""

    async def query(self, filter_spec: QueryFilter) -> list[TelemetryEvent]:
        """Return events satisfying ``filter_spec``, oldest first, honoring limit."""

    async def cleanup(self, older_than_ts: int) -> int:
        """Delete events with ``ingress_ts < older_than_ts`` and return count."""

    async def close(self) -> None:
        """Release underlying storage resources."""


async def _pipeline_loop(rx: Subscriber, engine: StorageEngine) -> None:
    try:
        while True:
            try:
                item = await rx.recv()
            except BusClosedError:
                break
            if isinstance(item, Lagged):
                log.warning("storage pipeline lagged; skipped %d events", item.skipped)
                continue
            try:
                await engine.append(item)
            except (StorageError, OSError) as exc:
                log.warning("storage append failed: %s", exc)
    finally:
        rx.close()


def spawn_pipeline(bus: EventBus, engine: StorageEngine) -> asyncio.Task[None]:
    """Consume ``bus`` and append events to ``engine`` in the background."""
    rx = bus.subscribe()
    return asyncio.create_task(_pipeline_loop(rx, engine), name="storage-pipeline")
