"""Triad tests for HTTP REST, Wait, WebSocket, Grafana endpoints, and full CLI lifecycle."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import msgpack
from aiohttp.test_utils import TestClient, TestServer

from light_telemetry import TelemetryClient
from light_telemetry.server.api import AppState
from light_telemetry.server.api.app import create_app
from light_telemetry.server.api.wait import WaitDispatcher, WaitFilter
from light_telemetry.server.bus import EventBus
from light_telemetry.server.event import TelemetryEvent
from light_telemetry.server.storage import spawn_pipeline
from light_telemetry.server.storage.memory import MemoryEngine

PYTHON_DIR = Path(__file__).resolve().parents[1]
LAUNCHER = PYTHON_DIR / "light-telemetry.sh"


def _ev(topic: str, ingress_ts: int, payload: Any = None) -> TelemetryEvent:
    return TelemetryEvent(
        topic=topic,
        id="i",
        class_="c",
        ts=ingress_ts,
        payload={"k": "v"} if payload is None else payload,
        ingress_ts=ingress_ts,
    )


async def _make_client(
    seed: list[TelemetryEvent] | None = None,
    *,
    bus_capacity: int = 4096,
) -> tuple[EventBus, WaitDispatcher, asyncio.Task[None], TestClient[Any, Any]]:
    bus = EventBus(capacity=bus_capacity)
    engine = MemoryEngine(1000)
    for item in seed or []:
        await engine.append(item)
    pipe_task = spawn_pipeline(bus, engine)
    dispatch = WaitDispatcher.spawn(bus)
    app = create_app(AppState(storage=engine, dispatch=dispatch, bus=bus))
    client: TestClient[Any, Any] = TestClient(TestServer(app))
    await client.start_server()
    return bus, dispatch, pipe_task, client


async def _teardown_client(
    dispatch: WaitDispatcher,
    pipe_task: asyncio.Task[None],
    client: TestClient[Any, Any],
) -> None:
    await client.close()
    await dispatch.close()
    pipe_task.cancel()
    await asyncio.gather(pipe_task, return_exceptions=True)


def test_rest_time_and_events_endpoints() -> None:
    async def scenario() -> None:
        seed = [_ev("a", 10), _ev("b", 20), _ev("a", 30)]
        _bus, dispatch, pipe_task, client = await _make_client(seed)
        try:
            resp = await client.get("/api/v1/time")
            assert resp.status == 200
            time_body = await resp.json()
            assert time_body["server_ts"] > 0

            resp = await client.get("/api/v1/events?topic=a&since=5&until=25&limit=10")
            assert resp.status == 200
            arr = await resp.json()
            assert len(arr) == 1
            assert arr[0]["topic"] == "a"
            assert arr[0]["ingress_ts"] == 10

            empty = await client.get("/api/v1/events?topic=missing")
            assert empty.status == 200
            assert await empty.json() == []

            bad_since = await client.get("/api/v1/events?since=notanumber")
            assert bad_since.status == 400
            bad_limit = await client.get("/api/v1/events?limit=-1")
            assert bad_limit.status == 400
        finally:
            await _teardown_client(dispatch, pipe_task, client)

    asyncio.run(scenario())


def test_wait_filter_payload_match_and_bool_int_distinction() -> None:
    f_int = WaitFilter(payload_match={"n": 1})
    assert f_int.matches(_ev("t", 1, payload={"n": 1, "extra": "ok"}))
    assert not f_int.matches(_ev("t", 1, payload={"n": True}))
    assert not f_int.matches(_ev("t", 1, payload="not-an-object"))

    f_bool = WaitFilter(payload_match={"ok": True})
    assert f_bool.matches(_ev("t", 1, payload={"ok": True}))
    assert not f_bool.matches(_ev("t", 1, payload={"ok": 1}))


def test_wait_endpoint_hits_timeouts_and_validation() -> None:
    async def scenario() -> None:
        bus, dispatch, pipe_task, client = await _make_client([_ev("pre", 10)])
        try:
            immediate = await client.post(
                "/api/v1/wait",
                json={"since_ts": 0, "timeout_ms": 1000, "filter": {"topic": "pre"}},
            )
            assert immediate.status == 200
            assert (await immediate.json())["ingress_ts"] == 10

            older = await client.post(
                "/api/v1/wait",
                json={"since_ts": 50, "timeout_ms": 60, "filter": {}},
            )
            assert older.status == 408

            async def delayed_publish() -> None:
                await asyncio.sleep(0.03)
                bus.publish(_ev("arrived", 100, payload={"k": "v"}))

            pub_task = asyncio.create_task(delayed_publish())
            hit = await client.post(
                "/api/v1/wait",
                json={
                    "since_ts": 50,
                    "timeout_ms": 2000,
                    "filter": {"topic": "arrived", "payload_match": {"k": "v"}},
                },
            )
            await pub_task
            assert hit.status == 200
            assert (await hit.json())["topic"] == "arrived"

            bad_json = await client.post("/api/v1/wait", data=b"{not-json")
            assert bad_json.status == 400
            bad_pm = await client.post(
                "/api/v1/wait",
                json={
                    "since_ts": 0,
                    "timeout_ms": 10,
                    "filter": {"payload_match": "bad"},
                },
            )
            assert bad_pm.status == 400
            bad_timeout = await client.post(
                "/api/v1/wait",
                json={"since_ts": 0, "timeout_ms": True, "filter": {}},
            )
            assert bad_timeout.status == 400
        finally:
            await _teardown_client(dispatch, pipe_task, client)

    asyncio.run(scenario())


def test_ws_stream_outbound_inbound_filter_error_and_lag() -> None:
    async def scenario() -> None:
        bus, dispatch, pipe_task, client = await _make_client(bus_capacity=2)
        try:
            async with client.ws_connect("/api/v1/stream?topic=a") as ws_a:
                bus.publish(_ev("b", 1))
                bus.publish(_ev("a", 2))
                msg = await ws_a.receive_json(timeout=2.0)
                assert msg["topic"] == "a"
                assert msg["ingress_ts"] == 2

                mp_bytes = msgpack.packb(
                    {
                        "topic": "a",
                        "id": "ws-id",
                        "class": "c",
                        "ts": 7,
                        "payload": {"n": 1},
                    }
                )
                assert isinstance(mp_bytes, bytes)
                await ws_a.send_bytes(mp_bytes)
                echo_mp = await ws_a.receive_json(timeout=2.0)
                assert echo_mp["topic"] == "a"
                assert echo_mp["payload"] == {"n": 1}

            async with client.ws_connect("/api/v1/stream") as ws_all:
                await ws_all.send_str(
                    json.dumps({"topic": "via-ws", "id": "x", "class": "c", "ts": 5})
                )
                echo = await ws_all.receive_json(timeout=2.0)
                assert echo["topic"] == "via-ws"

                await ws_all.send_str("not valid packet")
                err = await ws_all.receive_json(timeout=2.0)
                assert err["type"] == "error"

                for idx in range(5):
                    bus.publish(_ev("burst", idx + 10))
                lag_frame = await ws_all.receive_json(timeout=2.0)
                assert lag_frame["type"] == "lagged"
                assert lag_frame["skipped"] >= 1
        finally:
            await _teardown_client(dispatch, pipe_task, client)

    asyncio.run(scenario())


def test_grafana_endpoints_match_rust_frames() -> None:
    async def scenario() -> None:
        seed = [_ev("a", 10), _ev("b", 20), _ev("a", 30)]
        _bus, dispatch, pipe_task, client = await _make_client(seed)
        try:
            root = await client.get("/grafana")
            assert root.status == 200
            root_slash = await client.get("/grafana/")
            assert root_slash.status == 200

            search = await client.post("/grafana/search", json={})
            assert search.status == 200
            assert await search.json() == ["events", "events.count"]

            table_resp = await client.post(
                "/grafana/query",
                json={
                    "range": {
                        "from": "1970-01-01T00:00:00.000015Z",
                        "to": "1970-01-01T00:00:00.000035Z",
                    },
                    "targets": [{"target": "events"}],
                },
            )
            assert table_resp.status == 200
            table_body = await table_resp.json()
            rows = table_body[0]["rows"]
            assert len(rows) == 2
            assert rows[0][2] == "b"
            assert rows[1][2] == "a"

            count_resp = await client.post(
                "/grafana/query",
                json={
                    "range": {"from": "now-1h", "to": "now"},
                    "targets": [{"target": "events.count"}, {"target": "unknown"}],
                },
            )
            assert count_resp.status == 200
            count_body = await count_resp.json()
            frames = count_body[0]
            assert frames[0]["target"] == "a"
            assert frames[0]["datapoints"][0][0] == 2
            assert frames[1]["target"] == "b"
            assert frames[1]["datapoints"][0][0] == 1
            assert count_body[1] == {"target": "unknown", "datapoints": []}
        finally:
            await _teardown_client(dispatch, pipe_task, client)

    asyncio.run(scenario())


def _free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_launcher_process_roundtrip_and_sigterm_exit_zero(tmp_path: Path) -> None:
    udp_port = _free_udp_port()
    http_port = _free_tcp_port()
    db_file = tmp_path / "srv.db"
    cfg_file = tmp_path / "telemetry.toml"
    cfg_file.write_text(
        f'udp_bind = "127.0.0.1:{udp_port}"\n'
        f'http_bind = "127.0.0.1:{http_port}"\n'
        "heartbeat_ms = 50\n"
        'storage = "sqlite"\n'
        f'db_url = "sqlite:{db_file}"\n'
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
        http_base = f"http://127.0.0.1:{http_port}"
        deadline = time.monotonic() + 8.0
        ready = False
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(
                    f"{http_base}/api/v1/time", timeout=0.5
                ) as resp:
                    if resp.status == 200:
                        ready = True
                        break
            except (urllib.error.URLError, OSError):
                time.sleep(0.05)
        assert ready, f"server stderr: {proc.stderr.read() if proc.stderr else ''}"

        client = TelemetryClient(("127.0.0.1", udp_port), "test-id", "test-cls").start()
        try:
            alive_deadline = time.monotonic() + 2.0
            while not client.is_alive() and time.monotonic() < alive_deadline:
                time.sleep(0.02)
            assert client.is_alive()
            client.emit("e2e.process", {"ok": True})
        finally:
            client.stop()

        req = urllib.request.Request(
            f"{http_base}/api/v1/wait",
            data=json.dumps(
                {
                    "since_ts": 0,
                    "timeout_ms": 3000,
                    "filter": {"topic": "e2e.process", "payload_match": {"ok": True}},
                }
            ).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=4.0) as wait_resp:
            assert wait_resp.status == 200
            body = json.loads(wait_resp.read())
            assert body["topic"] == "e2e.process"
            assert body["payload"] == {"ok": True}

        proc.send_signal(signal.SIGTERM)
        exit_code = proc.wait(timeout=5)
        assert exit_code == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
