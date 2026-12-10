"""Pure-stdlib asyncio HTTP/1.1 server supporting LightTelemetry REST and /wait."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from email.parser import BytesParser
from http import HTTPStatus
from typing import Any
from urllib.parse import parse_qs, urlsplit

from ..event import now_micros
from ..storage import QueryFilter, StorageError
from . import AppState
from .health import build_health_payload
from .wait_core import execute_wait, parse_wait_request

log = logging.getLogger(__name__)

HEADER_LIMIT = 64 * 1024
BODY_LIMIT = 1024 * 1024
READ_TIMEOUT_SECS = 10.0


class _HttpRequestError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.message = message


def _parse_nonneg_query_int(raw: str | None, name: str) -> int | None:
    if raw is None:
        return None
    if not raw.isdigit():
        raise _HttpRequestError(400, f"invalid integer query param {name!r}: {raw!r}")
    return int(raw)


def _qfirst(query: dict[str, list[str]], name: str) -> str | None:
    vals = query.get(name)
    if not vals:
        return None
    return vals[0]


async def _read_http_request(
    reader: asyncio.StreamReader,
) -> tuple[str, str, bytes] | None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + READ_TIMEOUT_SECS
    buf = bytearray()
    header_end = -1
    sep_len = 4

    while header_end == -1:
        remaining = deadline - loop.time()
        if remaining <= 0:
            raise _HttpRequestError(408, "request header read timeout")
        try:
            chunk = await asyncio.wait_for(reader.read(4096), timeout=remaining)
        except TimeoutError as exc:
            raise _HttpRequestError(408, "request header read timeout") from exc
        if not chunk:
            if not buf:
                return None
            raise _HttpRequestError(400, "incomplete HTTP headers")
        buf.extend(chunk)
        idx = buf.find(b"\r\n\r\n")
        if idx != -1:
            header_end = idx
            sep_len = 4
        else:
            idx_lf = buf.find(b"\n\n")
            if idx_lf != -1:
                header_end = idx_lf
                sep_len = 2
        if header_end == -1 and len(buf) > HEADER_LIMIT:
            raise _HttpRequestError(431, "request headers exceed 64 KiB limit")

    if header_end > HEADER_LIMIT:
        raise _HttpRequestError(431, "request headers exceed 64 KiB limit")

    raw_head = bytes(buf[:header_end])
    lines = raw_head.splitlines()
    if not lines:
        raise _HttpRequestError(400, "empty HTTP request")

    try:
        req_line = lines[0].decode("ascii")
    except UnicodeDecodeError as exc:
        raise _HttpRequestError(400, "invalid ASCII request line") from exc

    parts = req_line.split(" ")
    if len(parts) != 3 or not parts[2].startswith("HTTP/1."):
        raise _HttpRequestError(400, "malformed HTTP request line")
    method, target, _version = parts

    raw_headers = b"\r\n".join(lines[1:]) + b"\r\n"
    headers = BytesParser().parsebytes(raw_headers)

    transfer_enc = headers.get("Transfer-Encoding", "").strip().lower()
    if transfer_enc:
        raise _HttpRequestError(501, "chunked Transfer-Encoding not supported")

    content_length = 0
    cl_raw = headers.get("Content-Length")
    if cl_raw is not None:
        cl_stripped = cl_raw.strip()
        if not cl_stripped.isdigit():
            raise _HttpRequestError(400, "invalid Content-Length header")
        content_length = int(cl_stripped)
        if content_length > BODY_LIMIT:
            raise _HttpRequestError(413, "request body exceeds 1 MiB limit")

    body = bytearray(buf[header_end + sep_len :])
    while len(body) < content_length:
        remaining = deadline - loop.time()
        if remaining <= 0:
            raise _HttpRequestError(408, "request body read timeout")
        to_read = min(65_536, content_length - len(body))
        try:
            chunk = await asyncio.wait_for(reader.read(to_read), timeout=remaining)
        except TimeoutError as exc:
            raise _HttpRequestError(408, "request body read timeout") from exc
        if not chunk:
            raise _HttpRequestError(400, "truncated request body")
        body.extend(chunk)

    return method.upper(), target, bytes(body[:content_length])


async def _dispatch_request(
    method: str, target: str, body: bytes, state: AppState
) -> tuple[int, Any | None]:
    parsed = urlsplit(target)
    path = parsed.path

    if path == "/api/v1/stream" or path == "/grafana" or path.startswith("/grafana/"):
        raise _HttpRequestError(
            501, "endpoint is not implemented on stdlib HTTP backend"
        )

    if path == "/api/v1/health":
        if method != "GET":
            raise _HttpRequestError(405, "method not allowed")
        return 200, build_health_payload(state, backend="stdlib")

    if path == "/api/v1/time":
        if method != "GET":
            raise _HttpRequestError(405, "method not allowed")
        return 200, {"server_ts": now_micros()}

    if path == "/api/v1/events":
        if method != "GET":
            raise _HttpRequestError(405, "method not allowed")
        query = parse_qs(parsed.query, keep_blank_values=False)
        filter_spec = QueryFilter(
            topic=_qfirst(query, "topic"),
            class_=_qfirst(query, "class"),
            id=_qfirst(query, "id"),
            since=_parse_nonneg_query_int(_qfirst(query, "since"), "since"),
            until=_parse_nonneg_query_int(_qfirst(query, "until"), "until"),
            limit=_parse_nonneg_query_int(_qfirst(query, "limit"), "limit"),
        )
        try:
            events = await state.storage.query(filter_spec)
        except StorageError as exc:
            raise _HttpRequestError(500, str(exc)) from exc
        return 200, [ev.to_dict() for ev in events]

    if path == "/api/v1/wait":
        if method != "POST":
            raise _HttpRequestError(405, "method not allowed")
        try:
            raw = json.loads(body)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise _HttpRequestError(400, f"invalid JSON body: {exc}") from exc
        try:
            since_ts, timeout_ms, wait_filter = parse_wait_request(raw)
        except (ValueError, TypeError) as exc:
            raise _HttpRequestError(400, str(exc)) from exc
        matched = await execute_wait(state, since_ts, timeout_ms, wait_filter)
        if matched is None:
            return 408, None
        return 200, matched.to_dict()

    raise _HttpRequestError(404, "not found")


async def _write_response(
    writer: asyncio.StreamWriter, status: int, payload: Any | None
) -> None:
    try:
        phrase = HTTPStatus(status).phrase
    except ValueError:
        phrase = "Error"

    if payload is None:
        body_bytes = b""
        content_type = "text/plain; charset=utf-8"
    else:
        body_bytes = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        content_type = "application/json; charset=utf-8"

    head = (
        f"HTTP/1.1 {status} {phrase}\r\n"
        f"Content-Type: {content_type}\r\n"
        f"Content-Length: {len(body_bytes)}\r\n"
        "Connection: close\r\n"
        "\r\n"
    ).encode("ascii")
    writer.write(head + body_bytes)
    await writer.drain()


class StdlibHttpServer:
    """Zero-dependency HTTP/1.1 server wrapper around ``asyncio.start_server``."""

    def __init__(self, server: asyncio.Server, state: AppState) -> None:
        self._server = server
        self._state = state
        self._active_tasks: set[asyncio.Task[None]] = set()

    @property
    def port(self) -> int:
        """Return the bound TCP port."""
        sockets = self._server.sockets
        if not sockets:
            return 0
        return int(sockets[0].getsockname()[1])

    @classmethod
    async def start(cls, host: str, port: int, state: AppState) -> StdlibHttpServer:
        """Bind TCP listener and begin serving HTTP/1.1 requests."""
        holder: dict[str, StdlibHttpServer] = {}

        def _client_connected(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            inst = holder["instance"]
            task = asyncio.create_task(
                inst._handle_connection(reader, writer),
                name="stdlib-http-conn",
            )
            inst._active_tasks.add(task)
            task.add_done_callback(inst._active_tasks.discard)

        server = await asyncio.start_server(_client_connected, host=host, port=port)
        instance = cls(server=server, state=state)
        holder["instance"] = instance
        return instance

    async def _handle_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            parsed = await _read_http_request(reader)
            if parsed is None:
                return
            method, target, body = parsed
            status, payload = await _dispatch_request(method, target, body, self._state)
            await _write_response(writer, status, payload)
        except _HttpRequestError as exc:
            with contextlib.suppress(OSError, ConnectionError):
                await _write_response(writer, exc.status, {"error": exc.message})
        except Exception:  # pragma: no cover - defensive fallback
            log.exception("unexpected error in stdlib HTTP handler")
            with contextlib.suppress(OSError, ConnectionError):
                await _write_response(writer, 500, {"error": "internal server error"})
        finally:
            writer.close()
            with contextlib.suppress(OSError, ConnectionError):
                await writer.wait_closed()

    async def close(self) -> None:
        """Stop accepting new connections and wait for active handlers to exit."""
        self._server.close()
        await self._server.wait_closed()
        if self._active_tasks:
            for task in list(self._active_tasks):
                task.cancel()
            await asyncio.gather(*self._active_tasks, return_exceptions=True)
            self._active_tasks.clear()
