"""Triad tests for UDP ingest pool, Drop-Latest queue, heartbeat, and sweeper."""

from __future__ import annotations

import asyncio
import json
import socket

import msgpack

from light_telemetry.server import ingest, metrics
from light_telemetry.server.bus import EventBus
from light_telemetry.server.event import TelemetryEvent
from light_telemetry.server.session import SessionRegistry


def test_try_enqueue_counts_drops_when_full() -> None:
    queue: asyncio.Queue[ingest.RawDatagram] = asyncio.Queue(maxsize=1)
    d = ingest.RawDatagram(data=b"{}", sender=("127.0.0.1", 9))
    ingest.try_enqueue(queue, d)
    before = metrics.dropped_packets_total()
    ingest.try_enqueue(queue, d)
    assert metrics.dropped_packets_total() == before + 1


def test_ingest_decodes_json_and_multiworker_ephemeral_port() -> None:
    async def scenario() -> None:
        bus = EventBus()
        sessions = SessionRegistry()
        async with bus.subscribe() as rx:
            ing = await ingest.spawn(("127.0.0.1", 0), 2, sessions, bus)
            try:
                assert ing.local_addr[1] > 0
                assert len(ing.sockets) >= 1
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client:
                    client.sendto(
                        b'{"topic":"t","id":"i","class":"c","ts":1}',
                        ing.local_addr,
                    )
                ev = await asyncio.wait_for(rx.recv(), timeout=2.0)
                assert isinstance(ev, TelemetryEvent)
                assert ev.topic == "t"
                assert ev.ingress_ts > 0
                await asyncio.sleep(0.05)
                assert len(sessions) == 1
            finally:
                await ing.close()

    asyncio.run(scenario())


def test_session_probes_json_and_msgpack_filtered_from_bus() -> None:
    async def scenario() -> None:
        bus = EventBus()
        sessions = SessionRegistry()
        async with bus.subscribe() as rx:
            ing = await ingest.spawn(("127.0.0.1", 0), 1, sessions, bus)
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client:
                    client.bind(("127.0.0.1", 0))
                    c_addr = client.getsockname()
                    client.sendto(
                        b'{"topic":"_session","id":"i","class":"c","ts":1}',
                        ing.local_addr,
                    )
                    probe_mp = msgpack.packb(
                        {"topic": "_session", "id": "i", "class": "c", "ts": 2}
                    )
                    assert isinstance(probe_mp, bytes)
                    client.sendto(probe_mp, ing.local_addr)
                    await asyncio.sleep(0.05)
                    assert len(sessions) == 1
                    assert sessions.active_addrs() == [(str(c_addr[0]), int(c_addr[1]))]

                    client.sendto(
                        b'{"topic":"real","id":"i","class":"c","ts":3}',
                        ing.local_addr,
                    )
                    ev = await asyncio.wait_for(rx.recv(), timeout=2.0)
                    assert getattr(ev, "topic", None) == "real"
            finally:
                await ing.close()

    asyncio.run(scenario())


def test_heartbeat_reaches_registered_client_and_bad_packet_counts_error() -> None:
    async def scenario() -> None:
        bus = EventBus()
        sessions = SessionRegistry()
        ing = await ingest.spawn(("127.0.0.1", 0), 1, sessions, bus)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client:
            client.bind(("127.0.0.1", 0))
            client.setblocking(False)
            c_addr = (str(client.getsockname()[0]), int(client.getsockname()[1]))

            before_err = metrics.decode_errors_total()
            client.sendto(b"\x00bad", ing.local_addr)
            await asyncio.sleep(0.05)
            assert metrics.decode_errors_total() == before_err + 1
            assert c_addr in sessions.active_addrs()

            hb_task = asyncio.create_task(
                ingest.heartbeat_loop(ing.transports[0], sessions, 0.02)
            )
            try:
                loop = asyncio.get_running_loop()
                data = await asyncio.wait_for(loop.sock_recv(client, 512), timeout=2.0)
                parsed = json.loads(data.decode())
                assert parsed["type"] == "hb"
                assert parsed["srv_ts"] > 0
            finally:
                hb_task.cancel()
                await asyncio.gather(hb_task, return_exceptions=True)
                await ing.close()

    asyncio.run(scenario())


def test_sweeper_loop_evicts_expired_sessions() -> None:
    async def scenario() -> None:
        sessions = SessionRegistry()
        sessions.touch_at(("127.0.0.1", 4000), 0.0)
        task = asyncio.create_task(
            ingest.sweeper_loop(sessions, ttl_s=0.01, every_s=0.01)
        )
        try:
            await asyncio.sleep(0.05)
            assert len(sessions) == 0
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(scenario())
