"""Triad tests for stdlib HTTP mode, /api/v1/health, and lazy dependency imports."""

from __future__ import annotations

import asyncio
import builtins
import contextlib
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import pytest

from light_telemetry import TelemetryClient, serialize
from light_telemetry.server import bus, cli, config, decode, session
from light_telemetry.server.api import AppState
from light_telemetry.server.api.app import create_app
from light_telemetry.server.api.stdlib_http import StdlibHttpServer
from light_telemetry.server.api.wait_core import WaitDispatcher, WaitFilter
from light_telemetry.server.event import TelemetryEvent
from light_telemetry.server.storage import spawn_pipeline
from light_telemetry.server.storage.memory import MemoryEngine

PYTHON_DIR = Path(__file__).resolve().parents[1]
SPEC_VECTORS = Path(__file__).resolve().parents[2] / "spec" / "test-vectors"
LAUNCHER = PYTHON_DIR / "light-telemetry.sh"


def _ev(topic: str, ingress_ts: int, payload: Any = None) -> TelemetryEvent:
    return TelemetryEvent(
        topic=topic,
        id="host-1",
        class_="dpi",
        ts=ingress_ts,
        payload={"k": "v"} if payload is None else payload,
        ingress_ts=ingress_ts,
    )


def _free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _http_json(
    url: str,
    *,
    method: str = "GET",
    body: Any = None,
    raw_body: bytes | None = None,
    timeout: float = 3.0,
) -> tuple[int, Any]:
    data: bytes | None
    headers: dict[str, str] = {}
    if raw_body is not None:
        data = raw_body
        headers["Content-Type"] = "application/json"
    elif body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    else:
        data = None
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        parsed: Any = raw.decode(errors="replace")
        with contextlib.suppress(UnicodeDecodeError, json.JSONDecodeError):
            parsed = json.loads(raw)
        return exc.code, parsed


# ─── Happy Path ──────────────────────────────────────────────────────────────


def test_stdlib_http_endpoints_and_wait_match_contract() -> None:
    async def scenario() -> None:
        ebus = bus.EventBus()
        engine = MemoryEngine(1000)
        sessions = session.SessionRegistry()
        await engine.append(_ev("a", 10))
        await engine.append(_ev("b", 20))
        await engine.append(_ev("a", 30))
        pipe_task = spawn_pipeline(ebus, engine)
        dispatch = WaitDispatcher.spawn(ebus)
        state = AppState(
            storage=engine,
            dispatch=dispatch,
            bus=ebus,
            sessions=sessions,
            storage_kind="memory",
        )
        srv = await StdlibHttpServer.start("127.0.0.1", 0, state)
        base = f"http://127.0.0.1:{srv.port}"
        try:
            status, health = await asyncio.to_thread(
                _http_json, f"{base}/api/v1/health"
            )
            assert status == 200
            assert health["status"] == "ok"
            assert health["backend"] == "stdlib"
            assert health["storage"] == "memory"
            assert health["sessions"] == 0

            status, time_body = await asyncio.to_thread(
                _http_json, f"{base}/api/v1/time"
            )
            assert status == 200
            assert time_body["server_ts"] > 0

            status, events = await asyncio.to_thread(
                _http_json,
                f"{base}/api/v1/events?topic=a&since=5&until=25&limit=10",
            )
            assert status == 200
            assert len(events) == 1
            assert events[0]["topic"] == "a"
            assert events[0]["ingress_ts"] == 10

            # Wait hits existing event immediately
            assert WaitFilter(topic="b").matches(_ev("b", 20))
            status, hit = await asyncio.to_thread(
                _http_json,
                f"{base}/api/v1/wait",
                method="POST",
                body={
                    "since_ts": 15,
                    "timeout_ms": 500,
                    "filter": {"topic": "b", "payload_match": {"k": "v"}},
                },
            )
            assert status == 200
            assert hit["ingress_ts"] == 20

            # Wait receives live arriving event
            async def publish_soon() -> None:
                await asyncio.sleep(0.05)
                ebus.publish(_ev("live", 500, {"verdict": "block"}))

            pub_task = asyncio.create_task(publish_soon())
            status, live_hit = await asyncio.to_thread(
                _http_json,
                f"{base}/api/v1/wait",
                method="POST",
                body={
                    "since_ts": 400,
                    "timeout_ms": 2000,
                    "filter": {
                        "topic": "live",
                        "payload_match": {"verdict": "block"},
                    },
                },
            )
            await pub_task
            assert status == 200
            assert live_hit["payload"]["verdict"] == "block"

            # Wait timeout -> 408
            status, _ = await asyncio.to_thread(
                _http_json,
                f"{base}/api/v1/wait",
                method="POST",
                body={
                    "since_ts": 9999,
                    "timeout_ms": 40,
                    "filter": {"topic": "missing"},
                },
            )
            assert status == 408
        finally:
            await srv.close()
            await dispatch.close()
            pipe_task.cancel()
            await asyncio.gather(pipe_task, return_exceptions=True)

    asyncio.run(scenario())


def test_aiohttp_health_endpoint_returns_expected_fields() -> None:
    from aiohttp.test_utils import TestClient, TestServer

    async def scenario() -> None:
        ebus = bus.EventBus()
        engine = MemoryEngine(100)
        sessions = session.SessionRegistry()
        pipe_task = spawn_pipeline(ebus, engine)
        dispatch = WaitDispatcher.spawn(ebus)
        state = AppState(
            storage=engine,
            dispatch=dispatch,
            bus=ebus,
            sessions=sessions,
            storage_kind="memory",
        )
        client: TestClient[Any, Any] = TestClient(TestServer(create_app(state)))
        await client.start_server()
        try:
            resp = await client.get("/api/v1/health")
            assert resp.status == 200
            body = await resp.json()
            assert body["status"] == "ok"
            assert body["backend"] == "aiohttp"
            assert body["storage"] == "memory"
            assert body["sessions"] == 0
            assert isinstance(body["dropped"], int)
            assert isinstance(body["decode_errors"], int)
        finally:
            await client.close()
            await dispatch.close()
            pipe_task.cancel()
            await asyncio.gather(pipe_task, return_exceptions=True)

    asyncio.run(scenario())


def test_stdlib_launcher_roundtrip_and_spec_vector_ingest(tmp_path: Path) -> None:
    udp_port = _free_udp_port()
    http_port = _free_tcp_port()
    cfg_file = tmp_path / "telemetry.toml"
    cfg_file.write_text(
        f'udp_bind = "127.0.0.1:{udp_port}"\n'
        f'http_bind = "127.0.0.1:{http_port}"\n'
        "heartbeat_ms = 50\n"
        'storage = "memory"\n'
        'http_backend = "stdlib"\n'
        "udp_workers = 1\n"
    )
    proc = subprocess.Popen(
        ["/bin/sh", str(LAUNCHER), "--config", str(cfg_file)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=os.environ.copy(),
    )
    try:
        base = f"http://127.0.0.1:{http_port}"
        deadline = time.monotonic() + 8.0
        ready = False
        while time.monotonic() < deadline:
            try:
                status, health = _http_json(f"{base}/api/v1/health", timeout=0.5)
                if status == 200 and health["backend"] == "stdlib":
                    ready = True
                    break
            except (urllib.error.URLError, OSError):
                time.sleep(0.05)
        assert ready, f"server stderr: {proc.stderr.read() if proc.stderr else ''}"

        # Send golden JSON vector over UDP + live client heartbeat
        client = TelemetryClient(
            ("127.0.0.1", udp_port), "qa-id", "qa-cls", use_msgpack=False
        ).start()
        try:
            alive_deadline = time.monotonic() + 2.0
            while not client.is_alive() and time.monotonic() < alive_deadline:
                time.sleep(0.02)
            assert client.is_alive()
            status, health = _http_json(f"{base}/api/v1/health")
            assert status == 200
            assert health["sessions"] >= 1
            client.emit("dpi_event", {"verdict": "allow", "fqdn": "example.com"})
        finally:
            client.stop()

        vec_bytes = (SPEC_VECTORS / "packet_sample.json").read_bytes()
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp:
            udp.sendto(vec_bytes, ("127.0.0.1", udp_port))

        status, waited = _http_json(
            f"{base}/api/v1/wait",
            method="POST",
            body={
                "since_ts": 0,
                "timeout_ms": 3000,
                "filter": {
                    "topic": "dpi_event",
                    "payload_match": {"verdict": "allow"},
                },
            },
        )
        assert status == 200
        assert waited["payload"]["fqdn"] == "example.com"

        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=5) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


# ─── Edge Cases ──────────────────────────────────────────────────────────────


def test_http_backend_config_precedence_and_case_insensitivity(tmp_path: Path) -> None:
    cfg_path = tmp_path / "telemetry.toml"
    cfg_path.write_text('http_backend = "STDLIB"\n')
    args = cli.build_parser().parse_args(["--config", str(cfg_path)])
    settings = config.resolve(args)
    assert settings.http_backend == "stdlib"

    args2 = cli.build_parser().parse_args(
        ["--config", str(cfg_path), "--http-backend", "aiohttp"]
    )
    settings2 = config.resolve(args2)
    assert settings2.http_backend == "aiohttp"


def test_auto_backend_falls_back_to_stdlib_without_third_party_imports() -> None:
    script = """
import builtins
import contextlib
real_import = builtins.__import__
def blocked_import(name, globals=None, locals=None, fromlist=(), level=0):
    top = name.split(".")[0]
    if top in {"aiohttp", "msgpack", "sqlite3"}:
        raise ImportError(f"blocked in test: {name}")
    return real_import(name, globals, locals, fromlist, level)
builtins.__import__ = blocked_import

import asyncio
from light_telemetry import serialize
from light_telemetry.server import cli, config, decode
from light_telemetry.server.api.wait_core import WaitFilter

wire, trunc = serialize.encode({"topic": "t", "id": "1", "class": "c", "ts": 1}, use_msgpack=False)
assert not trunc
ev = decode.decode(wire, ingress_ts=42)
assert WaitFilter(topic="t").matches(ev)

async def run():
    args = cli.build_parser().parse_args([
        "--udp-bind", "127.0.0.1:0",
        "--http-bind", "127.0.0.1:0",
        "--udp-workers", "1",
        "--storage", "memory",
        "--http-backend", "auto",
    ])
    settings = config.resolve(args)
    task = asyncio.create_task(cli._serve(settings))
    await asyncio.sleep(0.2)
    assert not task.done()
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass

asyncio.run(run())
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(PYTHON_DIR),
        check=False,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"


def test_lazy_msgpack_allows_json_and_errors_cleanly_on_msgpack(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_import = builtins.__import__

    def no_msgpack(
        name: str,
        globals: Any = None,
        locals: Any = None,
        fromlist: Any = (),
        level: int = 0,
    ) -> Any:
        if name.split(".")[0] == "msgpack":
            raise ImportError("no msgpack")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", no_msgpack)
    monkeypatch.delitem(sys.modules, "msgpack", raising=False)

    wire, _ = serialize.encode(
        {"topic": "t", "id": "i", "class": "c", "ts": 5}, use_msgpack=False
    )
    ev = decode.decode(wire, ingress_ts=10)
    assert ev.topic == "t"

    with pytest.raises(decode.DecodeError, match="msgpack"):
        decode.decode(b"\x81\xa1a\x01", ingress_ts=10)


# ─── Negative Cases ──────────────────────────────────────────────────────────


def test_invalid_http_backend_rejected_in_config_and_cli(tmp_path: Path) -> None:
    cfg_path = tmp_path / "bad.toml"
    cfg_path.write_text('http_backend = "uvicorn"\n')
    args = cli.build_parser().parse_args(["--config", str(cfg_path)])
    with pytest.raises(config.ConfigError, match="http_backend"):
        config.resolve(args)

    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(["--http-backend", "uvicorn"])


def test_stdlib_http_negative_responses_and_limits() -> None:
    async def scenario() -> None:
        ebus = bus.EventBus()
        engine = MemoryEngine(100)
        pipe_task = spawn_pipeline(ebus, engine)
        dispatch = WaitDispatcher.spawn(ebus)
        state = AppState(
            storage=engine,
            dispatch=dispatch,
            bus=ebus,
            sessions=session.SessionRegistry(),
            storage_kind="memory",
        )
        srv = await StdlibHttpServer.start("127.0.0.1", 0, state)
        base = f"http://127.0.0.1:{srv.port}"
        try:
            for path in ("/api/v1/stream", "/grafana", "/grafana/search"):
                status, _ = await asyncio.to_thread(_http_json, f"{base}{path}")
                assert status == 501

            status, _ = await asyncio.to_thread(_http_json, f"{base}/nope")
            assert status == 404
            status, _ = await asyncio.to_thread(
                _http_json, f"{base}/api/v1/time", method="POST", body={}
            )
            assert status == 405

            status, _ = await asyncio.to_thread(
                _http_json,
                f"{base}/api/v1/wait",
                method="POST",
                raw_body=b"{not-json",
            )
            assert status == 400
            status, _ = await asyncio.to_thread(
                _http_json, f"{base}/api/v1/events?since=abc"
            )
            assert status == 400

            reader, writer = await asyncio.open_connection("127.0.0.1", srv.port)
            writer.write(
                b"POST /api/v1/wait HTTP/1.1\r\n"
                b"Host: localhost\r\n"
                b"Content-Length: 2000000\r\n\r\n"
            )
            await writer.drain()
            resp_line = await reader.readline()
            writer.close()
            await writer.wait_closed()
            assert b"413" in resp_line

            reader, writer = await asyncio.open_connection("127.0.0.1", srv.port)
            big_hdr = b"X-Pad: " + (b"a" * (70 * 1024)) + b"\r\n\r\n"
            writer.write(b"GET /api/v1/time HTTP/1.1\r\nHost: localhost\r\n" + big_hdr)
            await writer.drain()
            resp_line = await reader.readline()
            writer.close()
            await writer.wait_closed()
            assert b"431" in resp_line
        finally:
            await srv.close()
            await dispatch.close()
            pipe_task.cancel()
            await asyncio.gather(pipe_task, return_exceptions=True)

    asyncio.run(scenario())
