"""Grafana SimpleJSON adapter endpoints over StorageEngine."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

from aiohttp import web

from ..event import TelemetryEvent, now_micros
from ..storage import QueryFilter, StorageError
from . import AppState

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


async def get_root(_request: web.Request) -> web.Response:
    """Datasource health check."""
    return web.Response(status=200, text="")


async def post_search(_request: web.Request) -> web.Response:
    """Return static SimpleJSON target names."""
    return web.json_response(["events", "events.count"])


def parse_bound(value: Any) -> int | None:
    """Parse SimpleJSON range bound into microseconds since UNIX epoch."""
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        if value >= 1_000_000_000_000_000:
            return value
        if value >= 1_000_000_000_000:
            return value * 1_000
        return value * 1_000_000
    if isinstance(value, str):
        if value == "now":
            return now_micros()
        try:
            dt = datetime.fromisoformat(value)
        except ValueError:
            return None
        if dt.tzinfo is None:
            return None
        micros = int((dt - _EPOCH) // timedelta(microseconds=1))
        return max(micros, 0)
    return None


def table_frame(events: list[TelemetryEvent]) -> dict[str, Any]:
    """Format events as a Grafana SimpleJSON table frame (ms timestamps)."""
    rows = [
        [
            ev.ingress_ts / 1_000.0,
            ev.ts / 1_000.0,
            ev.topic,
            ev.id,
            ev.class_,
            ev.payload,
        ]
        for ev in events
    ]
    return {
        "type": "table",
        "columns": [
            {"text": "ingress_ts"},
            {"text": "ts"},
            {"text": "topic"},
            {"text": "id"},
            {"text": "class"},
            {"text": "payload"},
        ],
        "rows": rows,
    }


def count_frames(events: list[TelemetryEvent], to_us: int) -> list[dict[str, Any]]:
    """Format per-topic counts as Grafana SimpleJSON timeseries frames."""
    counts: dict[str, int] = {}
    for ev in events:
        counts[ev.topic] = counts.get(ev.topic, 0) + 1
    to_ms = to_us // 1_000
    return [
        {"target": topic, "datapoints": [[count, to_ms]]}
        for topic, count in sorted(counts.items())
    ]


async def post_query(request: web.Request, state: AppState) -> web.Response:
    """Query storage and format Grafana SimpleJSON frames."""
    try:
        raw = await request.json()
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise web.HTTPBadRequest(text=f"invalid JSON body: {exc}") from exc

    if not isinstance(raw, dict):
        raise web.HTTPBadRequest(text="request body must be a JSON object")

    range_obj = raw.get("range")
    if isinstance(range_obj, dict):
        since = parse_bound(range_obj.get("from"))
        to_parsed = parse_bound(range_obj.get("to"))
        until = to_parsed if to_parsed is not None else now_micros()
    else:
        since = None
        until = now_micros()

    try:
        events = await state.storage.query(
            QueryFilter(since=since, until=until, limit=10_000)
        )
    except StorageError as exc:
        raise web.HTTPInternalServerError(text=str(exc)) from exc

    raw_targets = raw.get("targets")
    targets = raw_targets if isinstance(raw_targets, list) else []

    results: list[Any] = []
    for item in targets:
        if not isinstance(item, dict):
            results.append({"target": "", "datapoints": []})
            continue
        name = item.get("target")
        kind = item.get("type")
        target_name = name if isinstance(name, str) else ""
        target_type = kind if isinstance(kind, str) else ""
        if target_name == "events" or target_type == "table":
            results.append(table_frame(events))
        elif target_name == "events.count" or target_type == "timeseries":
            results.append(count_frames(events, until))
        else:
            results.append({"target": target_name, "datapoints": []})

    return web.json_response(results)
