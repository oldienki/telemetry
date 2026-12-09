"""CLI parser and entrypoint for the LightTelemetry Python server."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from .config import (
    ConfigError,
    SocketAddress,
    parse_socket_addr,
    parse_storage_kind,
    resolve,
)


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


def main(argv: list[str] | None = None) -> int:
    """Parse CLI args, resolve configuration, and run the server."""
    args = build_parser().parse_args(argv)
    try:
        _settings = resolve(args)
    except ConfigError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    # Full asyncio runtime wiring is completed in Task 5.
    print("error: server runtime not yet initialized", file=sys.stderr)
    return 1
