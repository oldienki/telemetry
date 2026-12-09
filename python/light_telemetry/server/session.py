"""Client session registry for reverse heartbeat broadcasting."""

from __future__ import annotations

import time
from dataclasses import dataclass

Addr = tuple[str, int]


@dataclass(slots=True)
class ClientSession:
    """Last monotonic timestamp a datagram arrived from a client."""

    last_seen: float


class SessionRegistry:
    """Registry of active client addresses with TTL eviction."""

    def __init__(self) -> None:
        self._sessions: dict[Addr, ClientSession] = {}

    def touch(self, addr: Addr) -> None:
        """Register ``addr`` or refresh its ``last_seen`` timestamp."""
        self.touch_at(addr, time.monotonic())

    def touch_at(self, addr: Addr, at: float) -> None:
        """Register or refresh ``addr`` at an explicit monotonic timestamp."""
        self._sessions[addr] = ClientSession(last_seen=at)

    def active_addrs(self) -> list[Addr]:
        """Return snapshot of active client ``(host, port)`` tuples."""
        return list(self._sessions.keys())

    def evict_stale(self, ttl_seconds: float, now: float | None = None) -> int:
        """Evict sessions idle longer than ``ttl_seconds``. Returns evicted count."""
        current = time.monotonic() if now is None else now
        stale = [
            addr
            for addr, sess in self._sessions.items()
            if (current - sess.last_seen) > ttl_seconds
        ]
        for addr in stale:
            del self._sessions[addr]
        return len(stale)

    def __len__(self) -> int:
        return len(self._sessions)
