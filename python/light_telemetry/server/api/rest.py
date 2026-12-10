"""REST query endpoints: GET /api/v1/time and GET /api/v1/events."""

from __future__ import annotations

from aiohttp import web

from ..event import now_micros
from ..storage import QueryFilter, StorageError
from . import AppState


def _parse_nonneg_query_int(raw: str | None, name: str) -> int | None:
    if raw is None:
        return None
    if not raw.isdigit():
        raise web.HTTPBadRequest(text=f"invalid integer query param {name!r}: {raw!r}")
    return int(raw)


async def get_time(_request: web.Request) -> web.Response:
    """Return current server microsecond timestamp."""
    return web.json_response({"server_ts": now_micros()})


async def get_events(request: web.Request, state: AppState) -> web.Response:
    """Fetch stored events matching compound query parameters."""
    query = request.query
    filter_spec = QueryFilter(
        topic=query.get("topic"),
        class_=query.get("class"),
        id=query.get("id"),
        since=_parse_nonneg_query_int(query.get("since"), "since"),
        until=_parse_nonneg_query_int(query.get("until"), "until"),
        limit=_parse_nonneg_query_int(query.get("limit"), "limit"),
    )
    try:
        events = await state.storage.query(filter_spec)
    except StorageError as exc:
        raise web.HTTPInternalServerError(text=str(exc)) from exc
    return web.json_response([ev.to_dict() for ev in events])
