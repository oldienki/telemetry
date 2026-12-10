"""CLI parser and runtime server entrypoint for LightTelemetry Python server."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import signal
import sys
from pathlib import Path
from typing import Any

from .config import (
    ConfigError,
    Settings,
    SocketAddress,
    parse_http_backend,
    parse_socket_addr,
    parse_storage_kind,
    resolve,
)

log = logging.getLogger("light_telemetry.server")


def _nonneg_int_arg(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid integer: {value!r}") from exc
    if parsed < 0:
        raise argparse.ArgumentTypeError(f"expected non-negative integer, got {parsed}")
    return parsed


def _socket_addr_arg(value: str) -> SocketAddress:
    try:
        return parse_socket_addr(value)
    except ConfigError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def _storage_arg(value: str) -> str:
    try:
        return parse_storage_kind(value)
    except ConfigError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def _http_backend_arg(value: str) -> str:
    try:
        return parse_http_backend(value)
    except ConfigError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def build_parser() -> argparse.ArgumentParser:
    """Create the CLI argument parser matching the Rust daemon flags."""
    parser = argparse.ArgumentParser(
        prog="light-telemetry",
        description="LightTelemetry ingest daemon",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=None,
        help="Config file path; else /etc/telemetry.toml then $HOME/.config/telemetry.toml.",
    )
    parser.add_argument(
        "--udp-bind",
        type=_socket_addr_arg,
        default=None,
        help="Address the UDP ingest pool binds (default: 0.0.0.0:9876).",
    )
    parser.add_argument(
        "--udp-workers",
        type=_nonneg_int_arg,
        default=None,
        help="Number of SO_REUSEPORT ingest sockets.",
    )
    parser.add_argument(
        "--heartbeat-ms",
        type=_nonneg_int_arg,
        default=None,
        help="Heartbeat broadcast interval in milliseconds (default: 1000).",
    )
    parser.add_argument(
        "--session-ttl-ms",
        type=_nonneg_int_arg,
        default=None,
        help="Session time-to-live in milliseconds (default: 5000).",
    )
    parser.add_argument(
        "--http-bind",
        type=_socket_addr_arg,
        default=None,
        help="Address the HTTP API binds (default: 0.0.0.0:8080).",
    )
    parser.add_argument(
        "--http-backend",
        type=_http_backend_arg,
        metavar="{auto,aiohttp,stdlib}",
        default=None,
        help="HTTP server backend: auto, aiohttp, or stdlib (default: auto).",
    )
    parser.add_argument(
        "--storage",
        type=_storage_arg,
        metavar="{memory,sqlite}",
        default=None,
        help="Storage engine backend: memory or sqlite (default: memory).",
    )
    parser.add_argument(
        "--memory-capacity",
        type=_nonneg_int_arg,
        default=None,
        help="Capacity of the in-memory ring buffer (default: 100000).",
    )
    parser.add_argument(
        "--retention-ttl-ms",
        type=_nonneg_int_arg,
        default=None,
        help="Retention TTL in milliseconds; 0 disables periodic cleanup (default: 0).",
    )
    parser.add_argument(
        "--db-url",
        type=str,
        default=None,
        help="Database URL for durable backends (sqlite:path.db).",
    )
    return parser


async def _serve(settings: Settings) -> None:
    from . import ingest, metrics, retention
    from .api import AppState
    from .api.stdlib_http import StdlibHttpServer
    from .api.wait_core import WaitDispatcher
    from .bus import EventBus
    from .session import SessionRegistry
    from .storage import StorageEngine, spawn_pipeline
    from .storage.memory import MemoryEngine

    use_stdlib = settings.http_backend == "stdlib"
    web_mod: Any = None
    create_app_fn: Any = None
    if not use_stdlib:
        try:
            from aiohttp import web as _web

            from .api.app import create_app as _create_app

            web_mod = _web
            create_app_fn = _create_app
        except ImportError:
            if settings.http_backend == "aiohttp":
                raise
            log.warning("aiohttp not available; falling back to stdlib HTTP backend")
            use_stdlib = True

    if settings.config_file is not None:
        log.info("loaded config file path=%s", settings.config_file)

    workers = (
        settings.udp_workers
        if settings.udp_workers is not None
        else (os.cpu_count() or 4)
    )
    sessions = SessionRegistry()
    bus = EventBus()

    engine: StorageEngine
    if settings.storage == "memory":
        engine = MemoryEngine(settings.memory_capacity)
    else:
        from .storage.sqlite import SqliteEngine

        db_url = (
            settings.db_url if settings.db_url is not None else "sqlite:telemetry.db"
        )
        engine = await SqliteEngine.connect(db_url)

    background_tasks: list[asyncio.Task[None]] = []
    pipeline_task = spawn_pipeline(bus, engine)
    background_tasks.append(pipeline_task)

    if settings.retention_ttl_ms > 0:
        background_tasks.append(retention.spawn(engine, settings.retention_ttl_ms))

    dispatch = WaitDispatcher.spawn(bus)
    state = AppState(
        storage=engine,
        dispatch=dispatch,
        bus=bus,
        sessions=sessions,
        storage_kind=settings.storage,
    )

    ing = await ingest.spawn(
        (settings.udp_bind.host, settings.udp_bind.port),
        workers,
        sessions,
        bus,
    )
    log.info(
        "udp ingest listening addr=%s workers=%d", ing.local_addr, len(ing.sockets)
    )

    hb_task = asyncio.create_task(
        ingest.heartbeat_loop(
            ing.transports[0], sessions, settings.heartbeat_ms / 1000.0
        ),
        name="heartbeat-loop",
    )
    sweeper_period_s = max(settings.session_ttl_ms / 2.0, 250.0) / 1000.0
    sweeper_task = asyncio.create_task(
        ingest.sweeper_loop(
            sessions,
            settings.session_ttl_ms / 1000.0,
            sweeper_period_s,
        ),
        name="sweeper-loop",
    )

    async def stats_loop() -> None:
        while True:
            await asyncio.sleep(30.0)
            log.info(
                "stats sessions=%d dropped=%d decode_errors=%d",
                len(sessions),
                metrics.dropped_packets_total(),
                metrics.decode_errors_total(),
            )

    stats_task = asyncio.create_task(stats_loop(), name="stats-loop")
    background_tasks.extend([hb_task, sweeper_task, stats_task])

    runner: Any = None
    stdlib_srv: StdlibHttpServer | None = None
    if use_stdlib:
        stdlib_srv = await StdlibHttpServer.start(
            settings.http_bind.host, settings.http_bind.port, state
        )
        log.info("http api listening addr=%s backend=stdlib", settings.http_bind)
    else:
        app = create_app_fn(state)
        runner = web_mod.AppRunner(app, access_log=None)
        await runner.setup()
        site = web_mod.TCPSite(runner, settings.http_bind.host, settings.http_bind.port)
        await site.start()
        log.info("http api listening addr=%s backend=aiohttp", settings.http_bind)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)

    try:
        await stop_event.wait()
    finally:
        log.info("shutting down")
        for task in background_tasks:
            task.cancel()
        await asyncio.gather(*background_tasks, return_exceptions=True)
        await dispatch.close()
        await ing.close()
        if stdlib_srv is not None:
            await stdlib_srv.close()
        if runner is not None:
            await runner.cleanup()
        bus.close()
        await engine.close()


def _configure_logging() -> None:
    level_name = os.environ.get("LIGHT_TELEMETRY_LOG", "INFO").upper()
    level = getattr(logging, level_name, logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


def main(argv: list[str] | None = None) -> int:
    """Parse CLI args, resolve configuration, and run the server."""
    args = build_parser().parse_args(argv)
    try:
        settings = resolve(args)
    except ConfigError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    _configure_logging()
    try:
        asyncio.run(_serve(settings))
    except ImportError as exc:
        print(
            f"error: missing server dependency ({exc}); install with `pip install light-telemetry[server]`",
            file=sys.stderr,
        )
        return 1
    except OSError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 0
    return 0
