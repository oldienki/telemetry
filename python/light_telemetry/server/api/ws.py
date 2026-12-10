"""WebSocket live event stream endpoint: GET /api/v1/stream."""

from __future__ import annotations

import asyncio
import json
import logging

from aiohttp import WSMsgType, web

from ..bus import BusClosedError, Lagged, Subscriber
from ..decode import DecodeError, decode
from ..event import now_micros
from . import AppState

log = logging.getLogger(__name__)


async def _outbound_loop(
    ws: web.WebSocketResponse,
    rx: Subscriber,
    topic: str | None,
) -> None:
    while True:
        try:
            item = await rx.recv()
        except BusClosedError:
            break
        if isinstance(item, Lagged):
            frame = json.dumps(
                {"type": "lagged", "skipped": item.skipped},
                separators=(",", ":"),
            )
            await ws.send_str(frame)
            continue
        if topic is None or item.topic == topic:
            await ws.send_str(item.to_json())


async def _inbound_loop(ws: web.WebSocketResponse, state: AppState) -> None:
    async for msg in ws:
        if msg.type == WSMsgType.TEXT:
            raw = msg.data.encode("utf-8")
        elif msg.type == WSMsgType.BINARY:
            raw = bytes(msg.data)
        elif msg.type in (
            WSMsgType.CLOSE,
            WSMsgType.CLOSING,
            WSMsgType.CLOSED,
            WSMsgType.ERROR,
        ):
            break
        else:
            continue

        try:
            ev = decode(raw, now_micros())
        except DecodeError as exc:
            err_frame = json.dumps(
                {"type": "error", "error": str(exc)},
                separators=(",", ":"),
            )
            await ws.send_str(err_frame)
        else:
            log.debug("ws ingest topic=%s", ev.topic)
            state.bus.publish(ev)


async def get_stream(request: web.Request, state: AppState) -> web.StreamResponse:
    """Upgrade GET /api/v1/stream and stream outbound/inbound telemetry frames."""
    topic = request.query.get("topic")
    ws = web.WebSocketResponse()
    async with state.bus.subscribe() as rx:
        await ws.prepare(request)
        outbound = asyncio.create_task(
            _outbound_loop(ws, rx, topic), name="ws-outbound"
        )
        inbound = asyncio.create_task(_inbound_loop(ws, state), name="ws-inbound")
        try:
            _done, pending = await asyncio.wait(
                {outbound, inbound},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(outbound, inbound, return_exceptions=True)
        finally:
            if not ws.closed:
                await ws.close()
    return ws
