"""SQLite storage engine using stdlib sqlite3 with WAL mode and asyncio.to_thread."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from importlib import resources
from typing import Any

from ..event import TelemetryEvent
from . import QueryFilter, StorageError


def _load_migration() -> str:
    return (
        resources.files("light_telemetry.server.storage")
        .joinpath("migrations", "0001_events.sql")
        .read_text(encoding="utf-8")
    )


def _normalize_db_url(db_url: str) -> tuple[str, bool]:
    """Convert a ``sqlite:...`` URL into ``(target, use_uri)``."""
    raw = db_url.strip()
    if not raw:
        raise StorageError("empty SQLite database URL")

    if raw.startswith("sqlite://"):
        target = raw[len("sqlite://") :]
    elif raw.startswith("sqlite:"):
        target = raw[len("sqlite:") :]
    elif "://" in raw:
        raise StorageError(f"unsupported SQLite URL scheme: {db_url!r}")
    else:
        target = raw

    if not target:
        raise StorageError(f"invalid SQLite database URL: {db_url!r}")

    if target.startswith("file:"):
        return target, True
    if "?" in target and target != ":memory:":
        return f"file:{target}", True
    return target, False


def _row_to_event(row: tuple[Any, ...]) -> TelemetryEvent:
    ingress_ts, ts, topic, event_id, class_, payload_text = row
    try:
        payload = json.loads(payload_text)
    except (TypeError, json.JSONDecodeError):
        payload = None
    return TelemetryEvent(
        ingress_ts=int(ingress_ts),
        ts=int(ts),
        topic=str(topic),
        id=str(event_id),
        class_=str(class_),
        payload=payload,
    )


class SqliteEngine:
    """Async-safe SQLite backend running DB operations via ``asyncio.to_thread``."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn
        self._lock = asyncio.Lock()

    @classmethod
    async def connect(cls, db_url: str) -> SqliteEngine:
        """Open ``db_url``, enable WAL mode, and apply ``0001_events.sql``."""
        target, use_uri = _normalize_db_url(db_url)
        migration_sql = _load_migration()

        def _open_and_migrate() -> sqlite3.Connection:
            try:
                conn = sqlite3.connect(
                    target,
                    uri=use_uri,
                    check_same_thread=False,
                    timeout=30.0,
                )
                conn.execute("PRAGMA journal_mode=WAL")
                conn.executescript(migration_sql)
                conn.commit()
                return conn
            except sqlite3.Error as exc:
                raise StorageError(
                    f"failed to open SQLite database {db_url!r}: {exc}"
                ) from exc

        conn = await asyncio.to_thread(_open_and_migrate)
        return cls(conn)

    async def append(self, event: TelemetryEvent) -> None:
        """Persist one telemetry event."""
        payload_json = json.dumps(event.payload, separators=(",", ":"))

        def _insert() -> None:
            try:
                self._conn.execute(
                    "INSERT INTO events (ingress_ts, ts, topic, id, class, payload) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        event.ingress_ts,
                        event.ts,
                        event.topic,
                        event.id,
                        event.class_,
                        payload_json,
                    ),
                )
                self._conn.commit()
            except sqlite3.Error as exc:
                raise StorageError(f"SQLite append failed: {exc}") from exc

        async with self._lock:
            await asyncio.to_thread(_insert)

    async def query(self, filter_spec: QueryFilter) -> list[TelemetryEvent]:
        """Query events ordered by ``ingress_ts, rowid`` matching ``filter_spec``."""
        clauses = ["1=1"]
        params: list[Any] = []
        if filter_spec.topic is not None:
            clauses.append("topic = ?")
            params.append(filter_spec.topic)
        if filter_spec.class_ is not None:
            clauses.append("class = ?")
            params.append(filter_spec.class_)
        if filter_spec.id is not None:
            clauses.append("id = ?")
            params.append(filter_spec.id)
        if filter_spec.since is not None:
            clauses.append("ingress_ts >= ?")
            params.append(filter_spec.since)
        if filter_spec.until is not None:
            clauses.append("ingress_ts <= ?")
            params.append(filter_spec.until)

        sql = (
            "SELECT ingress_ts, ts, topic, id, class, payload "
            f"FROM events WHERE {' AND '.join(clauses)} ORDER BY ingress_ts, rowid"
        )
        if filter_spec.limit is not None:
            sql += " LIMIT ?"
            params.append(filter_spec.limit)

        def _fetch() -> list[TelemetryEvent]:
            try:
                rows = self._conn.execute(sql, params).fetchall()
            except sqlite3.Error as exc:
                raise StorageError(f"SQLite query failed: {exc}") from exc
            return [_row_to_event(row) for row in rows]

        async with self._lock:
            return await asyncio.to_thread(_fetch)

    async def cleanup(self, older_than_ts: int) -> int:
        """Delete rows with ``ingress_ts < older_than_ts`` and return deleted count."""

        def _delete() -> int:
            try:
                cur = self._conn.execute(
                    "DELETE FROM events WHERE ingress_ts < ?",
                    (older_than_ts,),
                )
                self._conn.commit()
                return max(cur.rowcount, 0)
            except sqlite3.Error as exc:
                raise StorageError(f"SQLite cleanup failed: {exc}") from exc

        async with self._lock:
            return await asyncio.to_thread(_delete)

    async def close(self) -> None:
        """Close the underlying SQLite connection."""
        async with self._lock:
            await asyncio.to_thread(self._conn.close)
