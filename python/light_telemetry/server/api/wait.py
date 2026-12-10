"""Reactive wait endpoint: POST /api/v1/wait."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from dataclasses import dataclass
from typing import Any

from aiohttp import web

from ..bus import BusClosedError, EventBus, Lagged, Subscriber
from ..event import TelemetryEvent
from ..storage import QueryFilter, StorageError
from . import AppState

log = logging.getLogger(__name__)


def _json_equal(a: Any, b: Any) -> bool:
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(
            _json_equal(x, y) for x, y in zip(a, b, strict=True)
        )
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_json_equal(a[k], b[k]) for k in a)
    return bool(a == b)


@dataclass(frozen=True, slots=True)
class WaitFilter:
    """Predicate attached to a wait request; every set field must match."""

    topic: str | None = None
    class_: str | None = None
    id: str | None = None
    payload_match: dict[str, Any] | None = None

    def matches(self, ev: TelemetryEvent) -> bool:
        """Return whether ``ev`` satisfies every set field and shallow containment."""
        if self.topic is not None and ev.topic != self.topic:
            return False
        if self.class_ is not None and ev.class_ != self.class_:
            return False
        if self.id is not None and ev.id != self.id:
            return False
        if self.payload_match is not None:
            if not isinstance(ev.payload, dict):
                return False
            for key, expected in self.payload_match.items():
                if key not in ev.payload or not _json_equal(ev.payload[key], expected):
                    return False
        return True


@dataclass(slots=True)
class _Waiter:
    since_ts: int
    filter_spec: WaitFilter
    future: asyncio.Future[TelemetryEvent]


class WaitDispatcher:
    """Single bus consumer resolving pending POST /api/v1/wait futures."""

    def __init__(self, waiters: list[_Waiter], task: asyncio.Task[None]) -> None:
        self._waiters = waiters
        self._task = task

    @classmethod
    def spawn(cls, bus: EventBus) -> WaitDispatcher:
        """Subscribe synchronously to ``bus`` and launch the waiter dispatcher."""
        waiters: list[_Waiter] = []
        rx = bus.subscribe()
        task = asyncio.create_task(
            cls._dispatch_loop(rx, waiters),
            name="wait-dispatcher",
        )
        return cls(waiters=waiters, task=task)

    @staticmethod
    async def _dispatch_loop(rx: Subscriber, waiters: list[_Waiter]) -> None:
        try:
            while True:
                try:
                    item = await rx.recv()
                except BusClosedError:
                    break
                if isinstance(item, Lagged):
                    log.warning(
                        "wait dispatcher lagged; skipped %d events", item.skipped
                    )
                    continue
                WaitDispatcher._dispatch_event(waiters, item)
        finally:
            rx.close()

    @staticmethod
    def _dispatch_event(waiters: list[_Waiter], ev: TelemetryEvent) -> None:
        idx = 0
        while idx < len(waiters):
            waiter = waiters[idx]
            if waiter.future.done():
                waiters.pop(idx)
                continue
            if ev.ingress_ts >= waiter.since_ts and waiter.filter_spec.matches(ev):
                waiters.pop(idx)
                waiter.future.set_result(ev)
                continue
            idx += 1

    def register(self, since_ts: int, filter_spec: WaitFilter) -> _Waiter:
        """Register a waiter future before querying storage."""
        loop = asyncio.get_running_loop()
        waiter = _Waiter(
            since_ts=since_ts,
            filter_spec=filter_spec,
            future=loop.create_future(),
        )
        self._waiters.append(waiter)
        return waiter

    def unregister(self, waiter: _Waiter) -> None:
        """Remove ``waiter`` cleanly if still registered."""
        if not waiter.future.done():
            waiter.future.cancel()
        with contextlib.suppress(ValueError):
            self._waiters.remove(waiter)

    async def close(self) -> None:
        """Stop the dispatcher task and cancel pending waiters."""
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)
        for waiter in self._waiters:
            if not waiter.future.done():
                waiter.future.cancel()
        self._waiters.clear()


def _parse_u64_field(body: dict[str, Any], name: str) -> int:
    val = body.get(name)
    if isinstance(val, bool) or not isinstance(val, int) or val < 0:
        raise web.HTTPBadRequest(text=f"{name!r} must be a non-negative integer")
    return val


def _parse_opt_str(obj: dict[str, Any], key: str) -> str | None:
    if key not in obj or obj[key] is None:
        return None
    val = obj[key]
    if not isinstance(val, str):
        raise web.HTTPBadRequest(text=f"filter.{key} must be a string")
    return val


def _parse_wait_request(raw: Any) -> tuple[int, int, WaitFilter]:
    if not isinstance(raw, dict):
        raise web.HTTPBadRequest(text="request body must be a JSON object")
    since_ts = _parse_u64_field(raw, "since_ts")
    timeout_ms = _parse_u64_field(raw, "timeout_ms")

    raw_filter = raw.get("filter")
    if raw_filter is None:
        if "filter" in raw:
            raise web.HTTPBadRequest(text="'filter' must be an object")
        return since_ts, timeout_ms, WaitFilter()
    if not isinstance(raw_filter, dict):
        raise web.HTTPBadRequest(text="'filter' must be an object")

    raw_pm = raw_filter.get("payload_match")
    if (
        "payload_match" in raw_filter
        and raw_pm is not None
        and not isinstance(raw_pm, dict)
    ):
        raise web.HTTPBadRequest(text="filter.payload_match must be an object")

    wait_filter = WaitFilter(
        topic=_parse_opt_str(raw_filter, "topic"),
        class_=_parse_opt_str(raw_filter, "class"),
        id=_parse_opt_str(raw_filter, "id"),
        payload_match=raw_pm if isinstance(raw_pm, dict) else None,
    )
    return since_ts, timeout_ms, wait_filter


async def post_wait(request: web.Request, state: AppState) -> web.Response:
    """Resolve with the first matching stored/incoming event or HTTP 408."""
    try:
        raw = await request.json()
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise web.HTTPBadRequest(text=f"invalid JSON body: {exc}") from exc

    since_ts, timeout_ms, wait_filter = _parse_wait_request(raw)
    waiter = state.dispatch.register(since_ts, wait_filter)
    try:
        storage_filter = QueryFilter(
            topic=wait_filter.topic,
            class_=wait_filter.class_,
            id=wait_filter.id,
            since=since_ts,
        )
        try:
            hits = await state.storage.query(storage_filter)
        except StorageError as exc:
            log.warning("storage query failed during /wait: %s", exc)
            hits = []

        for ev in hits:
            if wait_filter.matches(ev):
                return web.json_response(ev.to_dict())

        try:
            matched = await asyncio.wait_for(waiter.future, timeout=timeout_ms / 1000.0)
        except TimeoutError:
            return web.Response(status=408)
        return web.json_response(matched.to_dict())
    finally:
        state.dispatch.unregister(waiter)
