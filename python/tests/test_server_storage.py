"""Triad tests for MemoryEngine, SqliteEngine, storage pipeline, and retention reaper."""

from __future__ import annotations

import asyncio
import sqlite3
from pathlib import Path

import pytest

from light_telemetry.server import retention
from light_telemetry.server.bus import EventBus
from light_telemetry.server.event import TelemetryEvent, now_micros
from light_telemetry.server.storage import QueryFilter, StorageEngine, spawn_pipeline
from light_telemetry.server.storage.memory import MemoryEngine
from light_telemetry.server.storage.sqlite import SqliteEngine, StorageError


def _ev(topic: str, ingress_ts: int) -> TelemetryEvent:
    return TelemetryEvent(
        topic=topic,
        id="i",
        class_="c",
        ts=1,
        payload={"k": "v"},
        ingress_ts=ingress_ts,
    )


async def _run_conformance(engine: StorageEngine) -> None:
    await engine.append(_ev("a", 10))
    await engine.append(_ev("b", 20))
    await engine.append(_ev("a", 30))

    all_events = await engine.query(QueryFilter())
    assert len(all_events) == 3
    assert [e.ingress_ts for e in all_events] == [10, 20, 30]

    filtered = await engine.query(QueryFilter(topic="a", since=15, until=35))
    assert len(filtered) == 1
    assert filtered[0].ingress_ts == 30

    limited = await engine.query(QueryFilter(limit=2))
    assert len(limited) == 2

    removed = await engine.cleanup(20)
    assert removed == 1
    remaining = await engine.query(QueryFilter())
    assert len(remaining) == 2
    assert all(e.ingress_ts >= 20 for e in remaining)


def test_memory_engine_conformance_and_eviction() -> None:
    async def scenario() -> None:
        eng = MemoryEngine(100)
        await _run_conformance(eng)

        ring = MemoryEngine(3)
        for ts in (1, 2, 3, 4):
            await ring.append(_ev("t", ts))
        got = await ring.query(QueryFilter())
        assert [e.ingress_ts for e in got] == [2, 3, 4]

        one = MemoryEngine(1)
        await one.append(_ev("t", 1))
        await one.append(_ev("t", 2))
        got_one = await one.query(QueryFilter())
        assert [e.ingress_ts for e in got_one] == [2]

        zero = MemoryEngine(0)
        await zero.append(_ev("t", 1))
        assert await zero.query(QueryFilter()) == []

    asyncio.run(scenario())


def test_sqlite_engine_conformance_nested_payload_and_schema(tmp_path: Path) -> None:
    async def scenario() -> None:
        mem = await SqliteEngine.connect("sqlite::memory:")
        try:
            await _run_conformance(mem)
            assert await mem.query(QueryFilter()) != []
            assert await mem.query(QueryFilter(topic="missing")) == []
        finally:
            await mem.close()

        db_file = tmp_path / "events.db"
        disk = await SqliteEngine.connect(f"sqlite:{db_file}")
        try:
            nested = TelemetryEvent(
                topic="nested",
                id="id-1",
                class_="cls",
                ts=7,
                payload={"deep": {"list": [1, "two", {"three": True}]}, "n": 1.5},
                ingress_ts=100,
            )
            await disk.append(nested)
            await disk.append(_ev("nested", 200))
            assert await disk.cleanup(100) == 0
            hits = await disk.query(QueryFilter())
            assert len(hits) == 2
            assert hits[0].payload == nested.payload
            assert await disk.cleanup(200) == 1
        finally:
            await disk.close()

        with sqlite3.connect(db_file) as raw_conn:
            cols = [
                row[1]
                for row in raw_conn.execute("PRAGMA table_info(events)").fetchall()
            ]
            assert cols == ["ingress_ts", "ts", "topic", "id", "class", "payload"]
            indexes = {
                row[1]
                for row in raw_conn.execute("PRAGMA index_list(events)").fetchall()
            }
            assert {"idx_events_ingress_ts", "idx_events_topic"} <= indexes

    asyncio.run(scenario())


def test_sqlite_engine_invalid_url_and_corrupt_payload_edge(tmp_path: Path) -> None:
    async def scenario() -> None:
        with pytest.raises(StorageError):
            await SqliteEngine.connect("sqlite:/nonexistent-dir-xyz-98765/db.sqlite")
        with pytest.raises(StorageError):
            await SqliteEngine.connect("postgres://localhost/db")

        db_file = tmp_path / "corrupt.db"
        eng = await SqliteEngine.connect(f"sqlite://{db_file}")
        try:
            with sqlite3.connect(db_file) as raw_conn:
                raw_conn.execute(
                    "INSERT INTO events (ingress_ts, ts, topic, id, class, payload) "
                    "VALUES (1, 1, 't', 'i', 'c', '{not-json')"
                )
                raw_conn.commit()
            rows = await eng.query(QueryFilter())
            assert len(rows) == 1
            assert rows[0].payload is None
        finally:
            await eng.close()

    asyncio.run(scenario())


def test_storage_pipeline_and_retention_reaper() -> None:
    async def scenario() -> None:
        bus = EventBus()
        eng = MemoryEngine(100)
        pipe_task = spawn_pipeline(bus, eng)
        bus.publish(_ev("stale", 1))
        bus.publish(_ev("fresh", now_micros()))
        await asyncio.sleep(0.05)

        reap_task = retention.spawn_at(eng, ttl_ms=5_000, period_s=0.01)
        await asyncio.sleep(0.08)

        reap_task.cancel()
        pipe_task.cancel()
        await asyncio.gather(reap_task, pipe_task, return_exceptions=True)

        hits = await eng.query(QueryFilter())
        assert len(hits) == 1
        assert hits[0].topic == "fresh"

    asyncio.run(scenario())


def test_bundled_migration_matches_rust_migration_sql() -> None:
    rust_sql = (
        Path(__file__).resolve().parents[2]
        / "crates"
        / "server"
        / "migrations"
        / "0001_events.sql"
    )
    py_sql = (
        Path(__file__).resolve().parents[1]
        / "light_telemetry"
        / "server"
        / "storage"
        / "migrations"
        / "0001_events.sql"
    )
    if not rust_sql.is_file():
        pytest.skip("Rust workspace migrations directory not present")
    assert py_sql.read_text(encoding="utf-8") == rust_sql.read_text(encoding="utf-8")
