"""aiohttp application router wiring all LightTelemetry server endpoints."""

from __future__ import annotations

from aiohttp import web

from . import AppState, grafana, health, rest, wait, ws


def create_app(state: AppState) -> web.Application:
    """Create the configured ``aiohttp.web.Application`` with all HTTP/WS routes."""

    async def handle_health(_request: web.Request) -> web.Response:
        return web.json_response(health.build_health_payload(state, backend="aiohttp"))

    async def handle_events(request: web.Request) -> web.Response:
        return await rest.get_events(request, state)

    async def handle_wait(request: web.Request) -> web.Response:
        return await wait.post_wait(request, state)

    async def handle_stream(request: web.Request) -> web.StreamResponse:
        return await ws.get_stream(request, state)

    async def handle_grafana_query(request: web.Request) -> web.Response:
        return await grafana.post_query(request, state)

    app = web.Application()
    app.add_routes(
        [
            web.get("/api/v1/health", handle_health),
            web.get("/api/v1/time", rest.get_time),
            web.get("/api/v1/events", handle_events),
            web.post("/api/v1/wait", handle_wait),
            web.get("/api/v1/stream", handle_stream),
            web.get("/grafana", grafana.get_root),
            web.get("/grafana/", grafana.get_root),
            web.post("/grafana/search", grafana.post_search),
            web.post("/grafana/query", handle_grafana_query),
        ]
    )
    return app
