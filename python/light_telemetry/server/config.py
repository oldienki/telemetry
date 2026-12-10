"""Server TOML configuration loading, validation, and CLI precedence merge."""

from __future__ import annotations

import argparse
import ipaddress
import os
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

ETC_PATH = "/etc/telemetry.toml"
USER_PATH = ".config/telemetry.toml"

DEFAULT_UDP_BIND = "0.0.0.0:9876"
DEFAULT_HTTP_BIND = "0.0.0.0:8080"
DEFAULT_HEARTBEAT_MS = 1000
DEFAULT_SESSION_TTL_MS = 5000
DEFAULT_STORAGE: Literal["memory", "sqlite"] = "memory"
DEFAULT_MEMORY_CAPACITY = 100_000
DEFAULT_RETENTION_TTL_MS = 0
DEFAULT_HTTP_BACKEND: Literal["auto", "aiohttp", "stdlib"] = "auto"

ALLOWED_KEYS: frozenset[str] = frozenset(
    {
        "udp_bind",
        "udp_workers",
        "heartbeat_ms",
        "session_ttl_ms",
        "http_bind",
        "storage",
        "memory_capacity",
        "retention_ttl_ms",
        "db_url",
        "http_backend",
    }
)

StorageKind = Literal["memory", "sqlite"]
HttpBackend = Literal["auto", "aiohttp", "stdlib"]


class ConfigError(ValueError):
    """Raised when CLI or TOML server configuration is invalid."""


@dataclass(frozen=True, slots=True)
class SocketAddress:
    """Validated IP literal plus TCP/UDP port pair."""

    host: str
    port: int

    def __str__(self) -> str:
        if ":" in self.host:
            return f"[{self.host}]:{self.port}"
        return f"{self.host}:{self.port}"


@dataclass(slots=True)
class FileConfig:
    """Optional fields loaded from a ``telemetry.toml`` configuration file."""

    udp_bind: SocketAddress | None = None
    udp_workers: int | None = None
    heartbeat_ms: int | None = None
    session_ttl_ms: int | None = None
    http_bind: SocketAddress | None = None
    storage: str | None = None
    memory_capacity: int | None = None
    retention_ttl_ms: int | None = None
    db_url: str | None = None
    http_backend: str | None = None


@dataclass(frozen=True, slots=True)
class Settings:
    """Fully resolved server runtime configuration."""

    udp_bind: SocketAddress
    udp_workers: int | None
    heartbeat_ms: int
    session_ttl_ms: int
    http_bind: SocketAddress
    storage: StorageKind
    memory_capacity: int
    retention_ttl_ms: int
    db_url: str | None
    http_backend: HttpBackend = DEFAULT_HTTP_BACKEND
    config_file: Path | None = None


def parse_socket_addr(value: str) -> SocketAddress:
    """Parse ``ip:port`` or ``[ipv6]:port`` strictly like Rust ``SocketAddr``."""
    raw = value.strip()
    host_str: str
    port_str: str
    if raw.startswith("["):
        end_bracket = raw.find("]")
        if (
            end_bracket == -1
            or len(raw) <= end_bracket + 2
            or raw[end_bracket + 1] != ":"
        ):
            raise ConfigError(f"invalid socket address: {value!r}")
        host_str = raw[1:end_bracket]
        port_str = raw[end_bracket + 2 :]
    else:
        if raw.count(":") != 1:
            raise ConfigError(f"invalid socket address: {value!r}")
        host_str, port_str = raw.split(":", 1)

    try:
        ip_obj = ipaddress.ip_address(host_str)
    except ValueError as exc:
        raise ConfigError(
            f"invalid IP address in socket address {value!r}: {exc}"
        ) from exc

    if not port_str.isdigit():
        raise ConfigError(f"invalid port in socket address: {value!r}")
    port = int(port_str)
    if port < 0 or port > 65_535:
        raise ConfigError(f"port out of range (0..=65535) in socket address: {value!r}")

    return SocketAddress(host=str(ip_obj), port=port)


def parse_storage_kind(value: str) -> StorageKind:
    """Validate storage backend name; reject postgres explicitly."""
    normalized = value.strip().lower()
    if normalized == "memory":
        return "memory"
    if normalized == "sqlite":
        return "sqlite"
    if normalized == "postgres":
        raise ConfigError(
            "storage backend 'postgres' is not supported in Python server; use 'memory' or 'sqlite'"
        )
    raise ConfigError(
        f"invalid `storage` value {value!r}: expected 'memory' or 'sqlite'"
    )


def parse_http_backend(value: str) -> HttpBackend:
    """Validate HTTP server backend name."""
    normalized = value.strip().lower()
    if normalized == "auto":
        return "auto"
    if normalized == "aiohttp":
        return "aiohttp"
    if normalized == "stdlib":
        return "stdlib"
    raise ConfigError(
        f"invalid `http_backend` value {value!r}: expected 'auto', 'aiohttp', or 'stdlib'"
    )


def default_paths() -> list[Path]:
    """Return default config search paths in priority order."""
    paths = [Path(ETC_PATH)]
    home = os.environ.get("HOME")
    if home:
        paths.append(Path(home) / USER_PATH)
    return paths


def _expect_str(raw: dict[str, Any], key: str) -> str | None:
    if key not in raw:
        return None
    val = raw[key]
    if not isinstance(val, str):
        raise ConfigError(f"config key `{key}` must be a string")
    return val


def _expect_nonneg_int(raw: dict[str, Any], key: str) -> int | None:
    if key not in raw:
        return None
    val = raw[key]
    if isinstance(val, bool) or not isinstance(val, int) or val < 0:
        raise ConfigError(f"config key `{key}` must be a non-negative integer")
    return val


def parse_toml(text: str, source: Path) -> FileConfig:
    """Parse TOML configuration text and reject unknown or mistyped keys."""
    try:
        raw = tomllib.loads(text)
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(f"invalid TOML in config file {source}: {exc}") from exc

    unknown = sorted(set(raw.keys()) - ALLOWED_KEYS)
    if unknown:
        joined = ", ".join(unknown)
        raise ConfigError(f"unknown key(s) in config file {source}: {joined}")

    udp_raw = _expect_str(raw, "udp_bind")
    http_raw = _expect_str(raw, "http_bind")
    return FileConfig(
        udp_bind=parse_socket_addr(udp_raw) if udp_raw is not None else None,
        udp_workers=_expect_nonneg_int(raw, "udp_workers"),
        heartbeat_ms=_expect_nonneg_int(raw, "heartbeat_ms"),
        session_ttl_ms=_expect_nonneg_int(raw, "session_ttl_ms"),
        http_bind=parse_socket_addr(http_raw) if http_raw is not None else None,
        storage=_expect_str(raw, "storage"),
        memory_capacity=_expect_nonneg_int(raw, "memory_capacity"),
        retention_ttl_ms=_expect_nonneg_int(raw, "retention_ttl_ms"),
        db_url=_expect_str(raw, "db_url"),
        http_backend=_expect_str(raw, "http_backend"),
    )


def _read_config_file(path: Path) -> FileConfig:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigError(f"cannot read config file {path}: {exc}") from exc
    return parse_toml(text, path)


def load(explicit: Path | None = None) -> tuple[FileConfig, Path | None]:
    """Load explicit config file or discover first existing default candidate."""
    if explicit is not None:
        return _read_config_file(explicit), explicit
    for candidate in default_paths():
        if candidate.is_file():
            return _read_config_file(candidate), candidate
    return FileConfig(), None


def merge(
    args: argparse.Namespace,
    file_cfg: FileConfig,
    source: Path | None,
) -> Settings:
    """Merge CLI flags over file values over built-in defaults."""
    cli_storage = getattr(args, "storage", None)
    storage: StorageKind
    if isinstance(cli_storage, str):
        storage = parse_storage_kind(cli_storage)
    elif file_cfg.storage is not None:
        storage = parse_storage_kind(file_cfg.storage)
    else:
        storage = DEFAULT_STORAGE

    cli_backend = getattr(args, "http_backend", None)
    http_backend: HttpBackend
    if isinstance(cli_backend, str):
        http_backend = parse_http_backend(cli_backend)
    elif file_cfg.http_backend is not None:
        http_backend = parse_http_backend(file_cfg.http_backend)
    else:
        http_backend = DEFAULT_HTTP_BACKEND

    cli_udp = getattr(args, "udp_bind", None)
    udp_bind = (
        cli_udp
        if isinstance(cli_udp, SocketAddress)
        else file_cfg.udp_bind or parse_socket_addr(DEFAULT_UDP_BIND)
    )

    cli_http = getattr(args, "http_bind", None)
    http_bind = (
        cli_http
        if isinstance(cli_http, SocketAddress)
        else file_cfg.http_bind or parse_socket_addr(DEFAULT_HTTP_BIND)
    )

    cli_workers = getattr(args, "udp_workers", None)
    udp_workers = cli_workers if isinstance(cli_workers, int) else file_cfg.udp_workers

    cli_hb = getattr(args, "heartbeat_ms", None)
    heartbeat_ms = (
        cli_hb
        if isinstance(cli_hb, int)
        else (
            file_cfg.heartbeat_ms
            if file_cfg.heartbeat_ms is not None
            else DEFAULT_HEARTBEAT_MS
        )
    )

    cli_ttl = getattr(args, "session_ttl_ms", None)
    session_ttl_ms = (
        cli_ttl
        if isinstance(cli_ttl, int)
        else (
            file_cfg.session_ttl_ms
            if file_cfg.session_ttl_ms is not None
            else DEFAULT_SESSION_TTL_MS
        )
    )

    cli_cap = getattr(args, "memory_capacity", None)
    memory_capacity = (
        cli_cap
        if isinstance(cli_cap, int)
        else (
            file_cfg.memory_capacity
            if file_cfg.memory_capacity is not None
            else DEFAULT_MEMORY_CAPACITY
        )
    )

    cli_ret = getattr(args, "retention_ttl_ms", None)
    retention_ttl_ms = (
        cli_ret
        if isinstance(cli_ret, int)
        else (
            file_cfg.retention_ttl_ms
            if file_cfg.retention_ttl_ms is not None
            else DEFAULT_RETENTION_TTL_MS
        )
    )

    cli_db = getattr(args, "db_url", None)
    db_url = cli_db if isinstance(cli_db, str) else file_cfg.db_url

    return Settings(
        udp_bind=udp_bind,
        udp_workers=udp_workers,
        heartbeat_ms=heartbeat_ms,
        session_ttl_ms=session_ttl_ms,
        http_bind=http_bind,
        storage=storage,
        memory_capacity=memory_capacity,
        retention_ttl_ms=retention_ttl_ms,
        db_url=db_url,
        http_backend=http_backend,
        config_file=source,
    )


def resolve(args: argparse.Namespace) -> Settings:
    """Load TOML config and merge CLI arguments on top."""
    explicit = getattr(args, "config", None)
    explicit_path = explicit if isinstance(explicit, Path) else None
    file_cfg, source = load(explicit_path)
    return merge(args, file_cfg, source)
