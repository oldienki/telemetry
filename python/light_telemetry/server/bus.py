"""Bounded fan-out EventBus with per-subscriber lag tracking and cleanup."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from types import TracebackType
from typing import Self

from .event import TelemetryEvent

BUS_CAPACITY = 4_096


class BusClosedError(RuntimeError):
    """Raised when ``recv()`` is awaited on a closed EventBus."""


@dataclass(frozen=True, slots=True)
class Lagged:
    """Marker yielded when a slow subscriber drops older unread events."""

    skipped: int


class Subscriber:
    """Bounded subscriber view onto an :class:`EventBus`."""

    def __init__(
        self, capacity: int, unsubscribe: Callable[[Subscriber], None]
    ) -> None:
        self._capacity = capacity
        self._queue: deque[TelemetryEvent] = deque()
        self._event = asyncio.Event()
        self._lagged = 0
        self._closed = False
        self._unsubscribe = unsubscribe

    def _push(self, event: TelemetryEvent) -> None:
        if self._closed:
            return
        if len(self._queue) >= self._capacity:
            self._queue.popleft()
            self._lagged += 1
        self._queue.append(event)
        self._event.set()

    async def recv(self) -> TelemetryEvent | Lagged:
        """Return next event or :class:`Lagged`, waiting until data arrives."""
        while True:
            if self._lagged > 0:
                skipped = self._lagged
                self._lagged = 0
                return Lagged(skipped=skipped)
            if self._queue:
                return self._queue.popleft()
            if self._closed:
                raise BusClosedError("event bus closed")
            self._event.clear()
            await self._event.wait()

    def close(self) -> None:
        """Unsubscribe this receiver and wake any awaiting ``recv()``."""
        if not self._closed:
            self._closed = True
            self._unsubscribe(self)
            self._event.set()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()


class EventBus:
    """Broadcast channel fanning out decoded events to active subscribers."""

    def __init__(self, capacity: int = BUS_CAPACITY) -> None:
        if capacity < 1:
            raise ValueError("EventBus capacity must be at least 1")
        self._capacity = capacity
        self._subscribers: set[Subscriber] = set()

    def _remove(self, sub: Subscriber) -> None:
        self._subscribers.discard(sub)

    def subscribe(self) -> Subscriber:
        """Register and return a new :class:`Subscriber` context manager."""
        sub = Subscriber(self._capacity, self._remove)
        self._subscribers.add(sub)
        return sub

    def publish(self, event: TelemetryEvent) -> int:
        """Broadcast ``event`` to every active subscriber without blocking."""
        subs = list(self._subscribers)
        for sub in subs:
            sub._push(event)
        return len(subs)

    def subscriber_count(self) -> int:
        """Return current active subscriber count."""
        return len(self._subscribers)

    def close(self) -> None:
        """Close every active subscriber."""
        for sub in list(self._subscribers):
            sub.close()
