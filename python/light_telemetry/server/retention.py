"""Periodic retention task deleting events older than a configured TTL."""

from __future__ import annotations

import asyncio
import logging

from .event import now_micros
from .storage import StorageEngine, StorageError

log = logging.getLogger(__name__)


async def _retention_loop(engine: StorageEngine, ttl_ms: int, period_s: float) -> None:
    ttl_micros = max(ttl_ms, 0) * 1_000
    while True:
        cutoff = max(now_micros() - ttl_micros, 0)
        try:
            removed = await engine.cleanup(cutoff)
            if removed > 0:
                log.debug("retention cleanup removed %d events", removed)
        except (StorageError, OSError) as exc:
            log.warning("retention cleanup failed: %s", exc)
        await asyncio.sleep(period_s)


def spawn(engine: StorageEngine, ttl_ms: int) -> asyncio.Task[None]:
    """Spawn retention reaper running every ``max(ttl/2, 1.0)`` seconds."""
    period_s = max((ttl_ms / 1000.0) / 2.0, 1.0)
    return spawn_at(engine, ttl_ms, period_s)


def spawn_at(
    engine: StorageEngine,
    ttl_ms: int,
    period_s: float,
) -> asyncio.Task[None]:
    """Spawn retention reaper with an explicit tick period (useful in tests)."""
    return asyncio.create_task(
        _retention_loop(engine, ttl_ms, period_s),
        name="retention-reaper",
    )
