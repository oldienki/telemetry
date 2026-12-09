# Architecture Proposal: Python Telemetry Server and Launcher
<!-- Link base: write relative links with the repository root as the base. -->

> **Note:** This proposal follows the workflow defined in [ARCHITECT.md](agentic/ARCHITECT.md).

- **Author:** Antigravity agent session
- **Created:** 2026-12-09
- **Status:** created
- **Implemented:** pending

## 1. Summary

This proposal adds a full LightTelemetry ingest server inside the Python package `light-telemetry` ([python/pyproject.toml](python/pyproject.toml)). The Python server matches the Rust daemon ([crates/server/src/main.rs](crates/server/src/main.rs)) across CLI flags, `telemetry.toml` configuration, UDP ingest, storage backends, and HTTP/WebSocket APIs. It also adds a POSIX `/bin/sh` launcher script (`python/light-telemetry.sh`) and targets stock OpenWrt 24.10 environments without on-device compilation.

## 2. Motivation

The Python package `light-telemetry` ([python/light_telemetry/__init__.py](python/light_telemetry/__init__.py)) currently ships only the UDP client and `logging` handler. Embedded targets running OpenWrt 24.10 need a collector daemon where deploying or cross-compiling the Rust binary is impractical. Adding the server to `light-telemetry` lets operators install one Python distribution and launch the collector with `light-telemetry.sh` using identical flags and configuration files. Keeping server dependencies optional preserves the minimal `msgpack`-only footprint for pure client deployments.

## 3. Current Architecture

The repository splits the collector and the Python client into separate layers. The Rust crate [crates/server](crates/server/src/main.rs) provides the only server implementation. It binds `SO_REUSEPORT` UDP sockets, decodes JSON and MessagePack datagrams, tracks client sessions, broadcasts heartbeats, persists events, and serves HTTP/WebSocket endpoints. The Python package [python/light_telemetry](python/light_telemetry/__init__.py) contains only client modules (`client.py`, `config.py`, `handler.py`, `serialize.py`) and depends solely on `msgpack>=1.0`.

```mermaid
flowchart TD
    PYC[Python Client] -->|UDP Datagrams| RSRV[Rust Server]
    RSRV -->|UDP Heartbeats| PYC
    TR[Test Runner] -->|HTTP /wait and /events| RSRV
    RSRV -->|SQL| DB[(Memory / SQLite / Postgres)]
```

## 4. Proposed Changes

### Structural changes

Add a `server` subpackage under `python/light_telemetry/server/` and a POSIX shell launcher at `python/light-telemetry.sh`. Keep client modules untouched except for re-using `now_micros` from [serialize.py](python/light_telemetry/serialize.py). Package layout:

- `python/light_telemetry/server/__init__.py`: Export public server entrypoint `main`.
- `python/light_telemetry/server/__main__.py`: Execute `cli.main()` for `python -m light_telemetry.server`.
- `python/light_telemetry/server/cli.py`: Parse CLI flags matching [crates/server/src/main.rs](crates/server/src/main.rs) and launch the `asyncio` runtime.
- `python/light_telemetry/server/config.py`: Load `telemetry.toml` via stdlib `tomllib`, reject unknown keys, and merge CLI overrides.
- `python/light_telemetry/server/event.py`: Define `TelemetryEvent` dataclass and JSON serialization helper.
- `python/light_telemetry/server/decode.py`: Validate datagram bounds, sniff format byte, parse JSON or MessagePack, and stamp `ingress_ts`.
- `python/light_telemetry/server/metrics.py`: Hold process-wide integer counters for `dropped_packets_total` and `decode_errors_total`.
- `python/light_telemetry/server/session.py`: Track client `SocketAddr` sessions and evict stale entries past `session_ttl_ms`.
- `python/light_telemetry/server/bus.py`: Fan out `TelemetryEvent` instances across bounded per-subscriber queues with lag tracking.
- `python/light_telemetry/server/ingest.py`: Manage `SO_REUSEPORT` UDP sockets, Drop-Latest decode queue, decode task, `heartbeat_loop`, and `sweeper_loop`.
- `python/light_telemetry/server/retention.py`: Periodically delete events older than `retention_ttl_ms`.
- `python/light_telemetry/server/storage/`: Implement `StorageEngine` protocol plus `memory.py`, `sqlite.py`, `postgres.py`, and bundled SQL DDL files.
- `python/light_telemetry/server/api/`: Implement `aiohttp` routes (`rest.py`, `wait.py`, `ws.py`, `grafana.py`, `app.py`).
- `python/light-telemetry.sh`: Launch `python -m light_telemetry.server "$@"` using POSIX `/bin/sh` for OpenWrt 24.10 BusyBox `ash`.

Update [python/pyproject.toml](python/pyproject.toml) to require `hatchling>=1.24.1`, keep `dependencies = ["msgpack>=1.0"]`, and add two optional dependency extras:

- `server = ["aiohttp>=3.9"]` (matches OpenWrt 24.10 `python3-aiohttp` `3.9.3-r1`).
- `postgres = ["asyncpg>=0.29"]` (optional because OpenWrt 24.10 feeds omit `asyncpg`).

Register `light-telemetry = "light_telemetry.server.cli:main"` under `[project.scripts]` and map `"light-telemetry.sh" = "light-telemetry.sh"` under `[tool.hatch.build.targets.wheel.shared-scripts]`.

### Data and type changes

Mirror the Rust `TelemetryEvent` contract in `event.py`:

- Fields: `topic: str`, `id: str`, `class_: str` (serialized as `"class"`), `ts: int`, `payload: Any` (default `None`), `ingress_ts: int`.
- `decode(datagram: bytes, ingress_ts: int) -> TelemetryEvent`: Reject empty datagrams and datagrams larger than `65_507` bytes. Select JSON on first byte `0x7B` (`{`). Select MessagePack on first bytes `0x80..=0x8F`, `0xDE`, or `0xDF`. Reject any other first byte. Validate required fields (`topic`, `id`, `class`, `ts`) and discard any wire-supplied `ingress_ts`.

Mirror [crates/server/src/config.rs](crates/server/src/config.rs) in `server/config.py`:

- Support 9 keys: `udp_bind`, `udp_workers`, `heartbeat_ms`, `session_ttl_ms`, `http_bind`, `storage`, `memory_capacity`, `retention_ttl_ms`, and `db_url`.
- Default values match Rust: `"0.0.0.0:9876"`, `os.cpu_count() or 4`, `1000`, `5000`, `"0.0.0.0:8080"`, `"memory"`, `100000`, `0`, and `None`.
- Reject unknown TOML keys with `ValueError`.
- Keep existing client [python/light_telemetry/config.py](python/light_telemetry/config.py) unchanged so client `load()` continues ignoring server-only keys.

Define an async `StorageEngine` protocol (`append`, `query`, `cleanup`) and `QueryFilter` dataclass (`topic`, `class_`, `id`, `since`, `until`, `limit`):

- `MemoryEngine`: Store events in `collections.deque` and pop the leftmost item when length reaches `capacity`.
- `SqliteEngine`: Use stdlib `sqlite3` with `PRAGMA journal_mode=WAL`, execute DDL matching [0001_events.sql](crates/server/migrations/0001_events.sql), and order queries by `ingress_ts, rowid`. Pin `:memory:` and `mode=memory` URLs to one connection.
- `PgEngine`: Use `asyncpg` when installed, or fall back to `psycopg2` (OpenWrt 24.10 `python3-psycopg2`) via `asyncio.to_thread`. Execute DDL matching [0001_events_pg.sql](crates/server/migrations/0001_events_pg.sql) and order queries by `ingress_ts, seq`.

### Concurrency and state changes

Run all server tasks on a single `asyncio` event loop:

- **UDP Ingest:** Bind `workers` UDP sockets with `SO_REUSEADDR` and `SO_REUSEPORT` (catch `AttributeError`/`OSError` and fall back to one plain socket when unsupported). Register each socket via `loop.create_datagram_endpoint`. Push `(bytes, addr)` tuples into `asyncio.Queue(maxsize=10_000)` using `put_nowait`. On `asyncio.QueueFull`, drop the new datagram and increment `dropped_packets_total`.
- **Decode Task:** Drain the ingest queue sequentially, call `sessions.touch(addr)`, decode the datagram, discard events with `topic == "_session"`, and publish remaining events to `EventBus`.
- **EventBus:** Maintain a set of active `Subscriber` objects. Each `Subscriber` holds a bounded `collections.deque(maxlen=4096)`, an `asyncio.Event` signal, and a `lagged_count` integer. Publishing drops the oldest unread item for a saturated subscriber and increments `lagged_count`. `recv()` yields a `Lagged(skipped)` marker before resuming newer events.
- **Heartbeat and Sweeper Loops:** Send `{"type":"hb","srv_ts":<now_micros>}` from ingest socket 0 every `heartbeat_ms` to `sessions.active_addrs()`. Sweep stale sessions every `max(session_ttl_ms / 2, 250)` milliseconds.
- **Storage and Retention:** Consume `EventBus` in a dedicated task calling `await engine.append(ev)`. When `retention_ttl_ms > 0`, run cleanup every `max(ttl / 2, 1.0)` seconds.
- **WaitDispatcher:** Consume `EventBus` and resolve matching `asyncio.Future` waiters registered by `POST /api/v1/wait`. Prune cancelled or done futures on each dispatch.
- **Graceful Shutdown:** Handle `SIGINT` and `SIGTERM`, cancel background loops, close UDP sockets, stop `aiohttp.web.AppRunner`, and close database pools.

### Integration changes

Expose identical HTTP and WebSocket routes via `aiohttp.web`:

- `GET /api/v1/time`: Return `200` with `{"server_ts": <u64>}`.
- `GET /api/v1/events`: Parse `topic`, `class`, `id`, `since`, `until`, `limit` query params and return a JSON array of `TelemetryEvent` dicts.
- `POST /api/v1/wait`: Validate `since_ts`, `timeout_ms`, and `filter` (`topic`, `class`, `id`, `payload_match`). Return `400` if `payload_match` is not a JSON object. Register the waiter future before querying storage, check storage first, then await the future up to `timeout_ms` (`200` on match, `408` on timeout).
- `GET /api/v1/stream`: Upgrade to WebSocket with optional `?topic=` query parameter. Send matching bus events as JSON text frames and send `{"type":"lagged","skipped":n}` on `Lagged(n)`. Decode inbound text/binary frames with `decode()` (publishing directly to `EventBus` without `_session` filtering, matching [ws.rs](crates/server/src/api/ws.rs)) and reply with `{"type":"error","error":"..."}` on decode failure.
- `GET /grafana` and `GET /grafana/`: Return `200 OK`.
- `POST /grafana/search`: Return `["events", "events.count"]`.
- `POST /grafana/query`: Parse `range.from` and `range.to` (RFC 3339, `"now"`, or epoch s/ms/µs). Query up to `limit=10_000` and format `table` or `timeseries` frames matching [grafana.rs](crates/server/src/api/grafana.rs).

Launcher `python/light-telemetry.sh`:

- Use `#!/bin/sh` with `set -eu` and no bashisms so OpenWrt 24.10 BusyBox `ash` executes it cleanly.
- Select Python in order: `"$VIRTUAL_ENV/bin/python"`, `<script_dir>/.venv/bin/python`, `python3` on `PATH`, or `uv run` when inside the `python/` project tree.
- Execute `exec "$PYTHON" -m light_telemetry.server "$@"` so OS signals reach the Python server directly.

```mermaid
flowchart TD
    SH[light-telemetry.sh / CLI] --> CFG[config.py + tomllib]
    CFG --> ING[UDP Socket Pool]
    ING -->|Drop-Latest Queue| DEC[Decode Task]
    DEC -->|touch| REG[SessionRegistry]
    DEC -->|non-_session| BUS[EventBus]
    REG -->|heartbeat_ms| HB[Heartbeat Loop]
    REG -->|ttl/2| SWP[Sweeper Loop]
    BUS --> ST[Storage Pipeline]
    BUS --> WD[WaitDispatcher]
    BUS --> WS[WebSocket /stream]
    ST --> ENG[(Memory / SQLite / Pg)]
```

## 5. Trade-offs

### Benefits

- **OpenWrt 24.10 readiness:** Aligns with `opkg` packages (`python3-aiohttp` `3.9.3-r1`, `python3-msgpack` `1.1.0-r1`, `python3-sqlite3`, `python3-psycopg2`) and BusyBox `/bin/sh` without requiring on-device compilation.
- **Minimal client footprint:** Keeps `msgpack>=1.0` as the sole required package dependency when installing `light-telemetry` without `[server]`.
- **Drop-in compatibility:** Matches the Rust binary CLI flags, TOML schema, wire formats, storage DDL, and HTTP/WS/Grafana JSON payloads.

### Costs and Risks

- **Lower peak throughput:** Single-process Python `asyncio` handles fewer datagrams per second than multi-threaded Rust Tokio. Bounded `10,000`-item Drop-Latest queues isolate UDP receivers from blocking.
- **Dual Postgres drivers:** Supporting `asyncpg` and a `psycopg2` fallback adds an adapter boundary inside `PgEngine`. Shared SQL conformance tests run against both drivers when available.
- **Parity drift:** Maintaining two servers risks API divergence over time. Running [tests/e2e/run_e2e.py](tests/e2e/run_e2e.py) against both servers catches behavioral regressions.

### Alternatives Considered

- **Starlette + Uvicorn + websockets + psycopg3:** OpenWrt 24.10 omits all four packages from `packages-24.10`. Integrating a custom UDP `asyncio` loop with Uvicorn also adds complexity.
- **Stdlib `http.server` without `aiohttp`:** Stdlib lacks async WebSockets and `asyncio` request concurrency. That choice forces custom RFC 6455 framing.
- **Hard dependency on `asyncpg`:** OpenWrt 24.10 provides no `asyncpg` `.ipk` package and lacks an on-device C compiler.

## 6. Implementation Plan

Execute this proposal using the Standard change plan tier in `project/PLAN_python_telemetry_server.md` under [WORKFLOW.md](agentic/WORKFLOW.md). This change triggers 4 High-Risk Categories: `public API or public interface`, `concurrency, shared state, or locking`, `database schema`, and `deployment configuration`.

### Phase 1: Packaging, POSIX Launcher, and Configuration

- **Goal:** Configure optional server dependencies, build `python/light-telemetry.sh`, and implement CLI and TOML configuration parsing.
- **Files to touch:**
  - `python/pyproject.toml` (modify)
  - `python/light-telemetry.sh` (create)
  - `python/light_telemetry/server/__init__.py` (create)
  - `python/light_telemetry/server/__main__.py` (create)
  - `python/light_telemetry/server/cli.py` (create)
  - `python/light_telemetry/server/config.py` (create)
  - `python/tests/test_server_config.py` (create)
- **Approach:**
  - Bump Hatchling build requirement to `hatchling>=1.24.1` in `python/pyproject.toml`, add `[project.optional-dependencies]` (`server`, `postgres`), add `[project.scripts]`, add `[tool.hatch.build.targets.wheel.shared-scripts]`, and include `server` dependencies in `[dependency-groups] dev`.
  - Write `python/light-telemetry.sh` with `chmod +x` using strict POSIX `/bin/sh` syntax and `exec`.
  - Implement `cli.py` with `argparse` matching all 10 Rust flags (`--config`, `--udp-bind`, `--udp-workers`, `--heartbeat-ms`, `--session-ttl-ms`, `--http-bind`, `--storage`, `--memory-capacity`, `--retention-ttl-ms`, `--db-url`).
  - Implement `config.py` with `tomllib` and reject unknown keys.
- **Tips and hints:**
  - Do not modify `python/light_telemetry/config.py`; client tests assert that unknown keys are ignored there.
  - Validate `light-telemetry.sh` with `sh -n`, `shellcheck -s sh`, and `checkbashisms`.
  - Use a lazy import inside `cli.py` so importing `light_telemetry` as a client never imports `aiohttp`.
- **References:**
  - [crates/server/src/main.rs](crates/server/src/main.rs) (`Cli`, `StorageKind`)
  - [crates/server/src/config.rs](crates/server/src/config.rs) (`FileConfig`, `load`, `merge`)
  - [BASH_ARCHITECT.md](agentic/bash/BASH_ARCHITECT.md) (POSIX portability and quoting rules)

### Phase 2: Domain Event, Decoder, Metrics, Sessions, and EventBus

- **Goal:** Implement the core domain event, binary/JSON decoder, metrics, session registry, and lag-aware broadcast bus.
- **Files to touch:**
  - `python/light_telemetry/server/event.py` (create)
  - `python/light_telemetry/server/decode.py` (create)
  - `python/light_telemetry/server/metrics.py` (create)
  - `python/light_telemetry/server/session.py` (create)
  - `python/light_telemetry/server/bus.py` (create)
  - `python/tests/test_server_core.py` (create)
- **Approach:**
  - Implement `TelemetryEvent` with `to_dict()` mapping `class_` to `"class"`.
  - Implement `decode()` validating size `1..=65_507` and sniffing the first byte (`0x7B` or `0x80..=0x8F | 0xDE | 0xDF`). Verify required fields, default missing `payload` to `None`, and overwrite `ingress_ts`.
  - Implement `EventBus` with `BUS_CAPACITY = 4096` per subscriber. On overflow, drop the oldest item and increment `skipped`. Yield `Lagged(skipped)` on the next `recv()`.
- **Tips and hints:**
  - Test `decode()` directly against `spec/test-vectors/packet_sample.json` and `spec/test-vectors/packet_sample.msgpack`.
  - In `decode()`, verify `isinstance(ts, int) and not isinstance(ts, bool) and ts >= 0` because Python treats `bool` as a subclass of `int`.
- **References:**
  - [crates/server/src/event.rs](crates/server/src/event.rs)
  - [crates/server/src/decode.rs](crates/server/src/decode.rs)
  - [crates/server/src/bus.rs](crates/server/src/bus.rs)
  - [crates/server/src/session.rs](crates/server/src/session.rs)

### Phase 3: Storage Engines and Retention Reaper

- **Goal:** Implement `MemoryEngine`, `SqliteEngine`, `PgEngine`, SQL migrations, and the periodic retention reaper.
- **Files to touch:**
  - `python/light_telemetry/server/storage/__init__.py` (create)
  - `python/light_telemetry/server/storage/memory.py` (create)
  - `python/light_telemetry/server/storage/sqlite.py` (create)
  - `python/light_telemetry/server/storage/postgres.py` (create)
  - `python/light_telemetry/server/storage/migrations/0001_events.sql` (create)
  - `python/light_telemetry/server/storage/migrations/0001_events_pg.sql` (create)
  - `python/light_telemetry/server/retention.py` (create)
  - `python/tests/test_server_storage.py` (create)
- **Approach:**
  - Mirror [0001_events.sql](crates/server/migrations/0001_events.sql) and [0001_events_pg.sql](crates/server/migrations/0001_events_pg.sql) inside package data so wheel installs work standalone without the Rust repo.
  - Normalize `sqlite:` URLs (`sqlite:path.db`, `sqlite::memory:`, `sqlite:///abs.db`) into `sqlite3.connect` targets and serialize writes under `asyncio.Lock` + `asyncio.to_thread`.
  - Implement `PgEngine` using `asyncpg.create_pool` (registering JSONB codec with `json.dumps`/`json.loads`) and add a `psycopg2.pool.ThreadedConnectionPool` fallback if `asyncpg` is absent.
  - Implement `spawn_pipeline` and `retention.spawn` loops.
- **Tips and hints:**
  - Ensure `MemoryEngine(0)` or `MemoryEngine(1)` handles boundary capacity without deque slicing errors.
  - Remember `sqlite3` requires `check_same_thread=False` across `asyncio.to_thread` worker threads; guard shared connections with `asyncio.Lock`.
- **References:**
  - [crates/server/src/storage/mod.rs](crates/server/src/storage/mod.rs)
  - [crates/server/src/storage/memory.rs](crates/server/src/storage/memory.rs)
  - [crates/server/src/storage/sqlite.rs](crates/server/src/storage/sqlite.rs)
  - [crates/server/src/storage/postgres.rs](crates/server/src/storage/postgres.rs)
  - [crates/server/src/storage/retention.rs](crates/server/src/storage/retention.rs)

### Phase 4: UDP Ingest Engine and Background Loops

- **Goal:** Implement the `SO_REUSEPORT` UDP receiver pool, Drop-Latest queue, decode worker, reverse heartbeat loop, and session sweeper.
- **Files to touch:**
  - `python/light_telemetry/server/ingest.py` (create)
  - `python/tests/test_server_ingest.py` (create)
- **Approach:**
  - Create non-blocking IPv4/IPv6 UDP sockets with `SO_REUSEADDR` and `SO_REUSEPORT`, falling back to one plain socket if `SO_REUSEPORT` raises `AttributeError` or `OSError`.
  - Bind `asyncio.DatagramProtocol` instances pushing `(data, addr)` to `asyncio.Queue(maxsize=10_000)` via `put_nowait`.
  - Spawn the single decode task, `heartbeat_loop`, and `sweeper_loop`.
- **Tips and hints:**
  - On `datagram_received(data, addr)`, pass `bytes(data)` or immutable `data` directly without sharing mutable buffers across coroutines.
  - Filter `ev.topic == "_session"` after `sessions.touch(addr)` and before `bus.publish(ev)` so probes refresh sessions silently.
- **References:**
  - [crates/server/src/ingest.rs](crates/server/src/ingest.rs)
  - [spec/schemas/packet.schema.json](spec/schemas/packet.schema.json)

### Phase 5: HTTP, WebSocket, and Grafana API

- **Goal:** Implement all HTTP/WebSocket handlers in `aiohttp.web` and wire the full server lifecycle in `cli.py`.
- **Files to touch:**
  - `python/light_telemetry/server/api/__init__.py` (create)
  - `python/light_telemetry/server/api/app.py` (create)
  - `python/light_telemetry/server/api/rest.py` (create)
  - `python/light_telemetry/server/api/wait.py` (create)
  - `python/light_telemetry/server/api/ws.py` (create)
  - `python/light_telemetry/server/api/grafana.py` (create)
  - `python/light_telemetry/server/cli.py` (update)
  - `python/tests/test_server_api.py` (create)
- **Approach:**
  - Implement `WaitDispatcher` subscribing to `EventBus` and resolving matching `asyncio.Future` waiters; register each waiter before querying `storage.query(filter)` in `POST /api/v1/wait`.
  - Implement `GET /api/v1/stream` using `aiohttp.web.WebSocketResponse`, running concurrent send (bus subscription) and receive (`ws` frames) tasks with clean cancellation on disconnect.
  - Implement `grafana.py` range parsing (`"now"`, ISO 8601 via `datetime.fromisoformat`, and epoch s/ms/µs thresholds) and frame formatters. Return `None` for unrecognized strings like `"now-1h"`.
- **Tips and hints:**
  - In Python 3.11+, `datetime.fromisoformat()` accepts trailing `"Z"` and fractional seconds directly (`1970-01-01T00:00:00.000015Z`), matching `time::OffsetDateTime` in [grafana.rs](crates/server/src/api/grafana.rs).
  - Avoid `aiohttp 3.10+`-only symbols so the code stays compatible with OpenWrt 24.10's `aiohttp 3.9.3`.
- **References:**
  - [crates/server/src/api/mod.rs](crates/server/src/api/mod.rs)
  - [crates/server/src/api/rest.rs](crates/server/src/api/rest.rs)
  - [crates/server/src/api/wait.rs](crates/server/src/api/wait.rs)
  - [crates/server/src/api/ws.rs](crates/server/src/api/ws.rs)
  - [crates/server/src/api/grafana.rs](crates/server/src/api/grafana.rs)

### Phase 6: E2E Integration, Documentation, and Packaging Verification

- **Goal:** Add Python server selection to the E2E harness, document OpenWrt 24.10 deployment, and verify wheel/sdist builds.
- **Files to touch:**
  - `tests/e2e/run_e2e.py` (modify)
  - `Justfile` (modify)
  - `python/README.md` (modify)
  - `docs/ARCHITECTURE.md` (modify)
- **Approach:**
  - Add `--server rust|python` flag to `tests/e2e/run_e2e.py` so CI and local runs test both servers identically.
  - Document OpenWrt 24.10 `opkg install python3 python3-aiohttp python3-msgpack python3-sqlite3` instructions and `light-telemetry.sh` usage in [python/README.md](python/README.md).
  - Verify `uv build --clear` includes `light-telemetry.sh` in the wheel's `.data/scripts/` with executable permissions.
- **Tips and hints:**
  - Run `uv run ruff format --check .`, `uv run ruff check .`, `uv run mypy light_telemetry`, and `uv run pytest` inside `python/`.
- **References:**
  - [tests/e2e/run_e2e.py](tests/e2e/run_e2e.py)
  - [Justfile](Justfile)
  - [PYTHON_WORKFLOW.md](agentic/python/PYTHON_WORKFLOW.md)

## 7. Implementation Guidance

- **Approach rationale:** OpenWrt 24.10 ships Python 3.11, BusyBox `ash`, `python3-aiohttp` (`3.9.3-r1`), `python3-msgpack`, `python3-sqlite3`, and `python3-psycopg2`. OpenWrt 24.10 feeds omit `bash` and `asyncpg`. Combining `asyncio`, `aiohttp>=3.9`, `sqlite3`, an `asyncpg`/`psycopg2` adapter, and `/bin/sh` delivers Rust parity without on-device compilation.
- **Prerequisites:** Read [crates/server/README.md](crates/server/README.md), [crates/server/src/main.rs](crates/server/src/main.rs), [crates/server/src/config.rs](crates/server/src/config.rs), [python/pyproject.toml](python/pyproject.toml), [PYTHON_WORKFLOW.md](agentic/python/PYTHON_WORKFLOW.md), and [BASH_ARCHITECT.md](agentic/bash/BASH_ARCHITECT.md).
- **Tips and hints:**
  - Keep `[tool.mypy] strict = true` satisfied across all new files without `# type: ignore` unless strictly justified.
  - Keep `ruff` lint and formatting rules green across `python/`.
  - Never block the `asyncio` event loop with synchronous SQLite or `psycopg2` I/O; always offload via `asyncio.to_thread`.
  - Use `time.time_ns() // 1000` for `now_micros()` and `time.monotonic()` for `SessionRegistry` staleness elapsed checks.
- **Reference material:**
  - [crates/server/src/main.rs](crates/server/src/main.rs): Authoritative CLI flag names, defaults, and startup wiring.
  - [crates/server/src/config.rs](crates/server/src/config.rs): TOML discovery order, strict fields, and merge precedence.
  - [crates/server/src/api/wait.rs](crates/server/src/api/wait.rs): Race-free waiter registration before storage check and shallow `payload_match` semantics.
  - [crates/server/src/api/grafana.rs](crates/server/src/api/grafana.rs): Range parsing rules and table/timeseries JSON structures.
  - [spec/schemas/packet.schema.json](spec/schemas/packet.schema.json) and [spec/schemas/heartbeat.schema.json](spec/schemas/heartbeat.schema.json): Canonical wire schemas.
  - [tests/e2e/run_e2e.py](tests/e2e/run_e2e.py): End-to-end verification flow across Rust, Python, and Go clients.

## 8. Testing Strategy

Add all checks below as Acceptance Criteria in `project/PLAN_python_telemetry_server.md`.

### Unit tests

- `python/tests/test_server_config.py`: Test TOML parsing, unknown-key rejection, missing explicit `--config` error, case-insensitive `storage`, and `--flag > file > default` precedence.
- `python/tests/test_server_core.py`: Test `decode()` against golden JSON/MessagePack vectors, size bounds, invalid first bytes, `ingress_ts` override, `SessionRegistry` eviction, and `EventBus` `Lagged` behavior.
- `python/tests/test_server_storage.py`: Run a shared `conformance(engine)` suite over `MemoryEngine`, `SqliteEngine` (`sqlite::memory:`), and `PgEngine` (env-gated on `TELEMETRY_TEST_PG_URL`), plus `retention` reaper tests.
- `python/tests/test_server_ingest.py`: Test Drop-Latest queue counting, UDP ingest + session registration, `_session` probe filtering (JSON and MessagePack), and reverse heartbeat transmission.
- `python/tests/test_server_api.py`: Test `/api/v1/time`, `/api/v1/events`, `/api/v1/wait`, `/api/v1/stream`, and `/grafana/*` endpoints. Cover wait hits, `408` timeouts, `payload_match` `400` errors, WS JSON/MsgPack ingest, and lag/error frames.

### Integration tests

- Launch `python/light-telemetry.sh` with CLI flags and a temporary `telemetry.toml`. Verify `/api/v1/time`, emit via `TelemetryClient`, assert via `/api/v1/wait`, and verify `SIGTERM` exit status 0.
- Validate `light-telemetry.sh` with `sh -n`, `shellcheck -s sh`, and `checkbashisms`.

### End-to-end tests

- Extend [tests/e2e/run_e2e.py](tests/e2e/run_e2e.py) with `--server python` (invoking `python/light-telemetry.sh`) and verify all Rust, Python, and Go emitters pass `/api/v1/wait`, timeout `408`, and Grafana checks.

### Invariant checks

- Invariant: UDP `datagram_received` never blocks on storage or decoding; saturated queues increment `dropped_packets_total`.
- Invariant: Server `ingress_ts` always overwrites any client-supplied `ingress_ts`.
- Invariant: `_session` probe datagrams refresh `SessionRegistry` without reaching `EventBus`, storage, or waiters.
- Invariant: `light-telemetry.sh` uses zero bashisms and runs under POSIX `/bin/sh`.
- Invariant: Default `light-telemetry` wheel metadata requires only `msgpack>=1.0`.

### Migration or rollback tests

- Verify SQLite databases and PostgreSQL tables created by the Rust server open and query identically in the Python server, and vice versa.
- Verify removing `[server]` optional dependencies leaves the Python client 100% functional.

## 9. Open Questions

- **OpenWrt `procd` init script (non-blocking):** Should a follow-up task provide an example OpenWrt `/etc/init.d/light-telemetry` `procd` service script, or is `light-telemetry.sh` sufficient?
- **Wheel build CI verification against Python 3.11 + `aiohttp 3.9` (non-blocking):** Should CI add a matrix leg testing Python 3.11 with `aiohttp==3.9.3`?
