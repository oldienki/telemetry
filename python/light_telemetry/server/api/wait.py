"""aiohttp reactive wait endpoint: POST /api/v1/wait."""

from __future__ import annotations

import json

from aiohttp import web

from . import AppState
from .wait_core import WaitDispatcher, WaitFilter, execute_wait, parse_wait_request

__all__ = ["WaitDispatcher", "WaitFilter", "post_wait"]


async def post_wait(request: web.Request, state: AppState) -> web.Response:
    """Resolve with the first matching stored/incoming event or HTTP 408."""
    try:
        raw = await request.json()
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise web.HTTPBadRequest(text=f"invalid JSON body: {exc}") from exc

    try:
        since_ts, timeout_ms, wait_filter = parse_wait_request(raw)
    except (ValueError, TypeError) as exc:
        raise web.HTTPBadRequest(text=str(exc)) from exc

    matched = await execute_wait(state, since_ts, timeout_ms, wait_filter)
    if matched is None:
        return web.Response(status=408)
    return web.json_response(matched.to_dict())
