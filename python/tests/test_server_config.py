"""Triad tests for server CLI, TOML configuration, and POSIX launcher."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from light_telemetry.server import cli, config

PYTHON_DIR = Path(__file__).resolve().parents[1]
LAUNCHER = PYTHON_DIR / "light-telemetry.sh"


def _run_launcher(
    *args: str, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    return subprocess.run(
        ["/bin/sh", str(LAUNCHER), *args],
        check=False,
        capture_output=True,
        text=True,
        env=merged_env,
        timeout=15,
    )


def test_parse_full_file(tmp_path: Path) -> None:
    cfg_path = tmp_path / "telemetry.toml"
    cfg_path.write_text(
        'udp_bind = "127.0.0.1:9000"\n'
        "udp_workers = 2\n"
        "heartbeat_ms = 250\n"
        "session_ttl_ms = 2000\n"
        'http_bind = "[::1]:8081"\n'
        'storage = "sqlite"\n'
        "memory_capacity = 500\n"
        "retention_ttl_ms = 60000\n"
        'db_url = "sqlite:test.db"\n'
    )
    loaded, src = config.load(cfg_path)
    assert src == cfg_path
    assert loaded.udp_bind == config.SocketAddress("127.0.0.1", 9000)
    assert loaded.udp_workers == 2
    assert loaded.heartbeat_ms == 250
    assert loaded.session_ttl_ms == 2000
    assert loaded.http_bind == config.SocketAddress("::1", 8081)
    assert str(loaded.http_bind) == "[::1]:8081"
    assert loaded.storage == "sqlite"
    assert loaded.memory_capacity == 500
    assert loaded.retention_ttl_ms == 60000
    assert loaded.db_url == "sqlite:test.db"


def test_precedence_cli_over_file_over_default(tmp_path: Path) -> None:
    cfg_path = tmp_path / "telemetry.toml"
    cfg_path.write_text('heartbeat_ms = 250\nhttp_bind = "127.0.0.1:7000"\n')
    args = cli.build_parser().parse_args(
        ["--config", str(cfg_path), "--heartbeat-ms", "100"]
    )
    settings = config.resolve(args)
    assert settings.heartbeat_ms == 100
    assert settings.http_bind == config.SocketAddress("127.0.0.1", 7000)
    assert settings.udp_bind == config.SocketAddress("0.0.0.0", 9876)
    assert settings.session_ttl_ms == 5000
    assert settings.storage == "memory"
    assert settings.memory_capacity == 100_000
    assert settings.retention_ttl_ms == 0
    assert settings.udp_workers is None
    assert settings.db_url is None


def test_storage_from_file_case_insensitive(tmp_path: Path) -> None:
    cfg_path = tmp_path / "telemetry.toml"
    cfg_path.write_text('storage = "SQLITE"\n')
    args = cli.build_parser().parse_args(["--config", str(cfg_path)])
    settings = config.resolve(args)
    assert settings.storage == "sqlite"


def test_defaults_without_any_config_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(config, "ETC_PATH", str(tmp_path / "missing-etc.toml"))
    args = cli.build_parser().parse_args([])
    settings = config.resolve(args)
    assert settings.config_file is None
    assert settings.udp_bind == config.SocketAddress("0.0.0.0", 9876)
    assert settings.http_bind == config.SocketAddress("0.0.0.0", 8080)
    assert settings.storage == "memory"


def test_home_config_discovered_automatically(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    user_cfg_dir = tmp_path / ".config"
    user_cfg_dir.mkdir()
    user_cfg = user_cfg_dir / "telemetry.toml"
    user_cfg.write_text("heartbeat_ms = 333\n")
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(config, "ETC_PATH", str(tmp_path / "missing-etc.toml"))
    args = cli.build_parser().parse_args([])
    settings = config.resolve(args)
    assert settings.config_file == user_cfg
    assert settings.heartbeat_ms == 333


def test_ephemeral_port_zero_socket_address_accepted() -> None:
    addr = config.parse_socket_addr("127.0.0.1:0")
    assert addr.host == "127.0.0.1"
    assert addr.port == 0
    assert str(addr) == "127.0.0.1:0"


def test_explicit_missing_path_errors(tmp_path: Path) -> None:
    with pytest.raises(config.ConfigError, match="cannot read config file"):
        config.load(tmp_path / "missing.toml")


def test_malformed_toml_errors(tmp_path: Path) -> None:
    cfg_path = tmp_path / "bad.toml"
    cfg_path.write_text("not = [valid\n")
    with pytest.raises(config.ConfigError, match="invalid TOML"):
        config.load(cfg_path)


def test_unknown_key_rejected(tmp_path: Path) -> None:
    cfg_path = tmp_path / "unknown.toml"
    cfg_path.write_text("bogus_key = 1\n")
    with pytest.raises(config.ConfigError, match="bogus_key"):
        config.load(cfg_path)


def test_bool_in_int_config_field_rejected(tmp_path: Path) -> None:
    cfg_path = tmp_path / "bool.toml"
    cfg_path.write_text("heartbeat_ms = true\n")
    with pytest.raises(config.ConfigError, match="heartbeat_ms"):
        config.load(cfg_path)


@pytest.mark.parametrize(
    "bad_addr",
    [
        "127.0.0.1",
        "localhost:8080",
        "127.0.0.1:70000",
        "127.0.0.1:-1",
        "::1:8080",
        "[bad]:80",
    ],
)
def test_invalid_socket_addr_rejected(bad_addr: str) -> None:
    with pytest.raises(config.ConfigError):
        config.parse_socket_addr(bad_addr)


def test_postgres_storage_rejected_from_file_and_cli(tmp_path: Path) -> None:
    cfg_path = tmp_path / "pg.toml"
    cfg_path.write_text('storage = "POSTGRES"\n')
    args = cli.build_parser().parse_args(["--config", str(cfg_path)])
    with pytest.raises(ValueError, match="postgres"):
        config.resolve(args)

    res = _run_launcher("--storage", "postgres")
    assert res.returncode != 0
    assert "postgres" in (res.stdout + res.stderr).lower()


def test_bad_storage_value_errors(tmp_path: Path) -> None:
    cfg_path = tmp_path / "s3.toml"
    cfg_path.write_text('storage = "s3"\n')
    args = cli.build_parser().parse_args(["--config", str(cfg_path)])
    with pytest.raises(config.ConfigError, match="invalid `storage`"):
        config.resolve(args)


def test_launcher_help_and_missing_config_under_posix_sh(tmp_path: Path) -> None:
    help_res = _run_launcher("--help")
    assert help_res.returncode == 0
    assert "--udp-bind" in help_res.stdout
    assert "--storage" in help_res.stdout

    missing_res = _run_launcher("--config", str(tmp_path / "nope.toml"))
    assert missing_res.returncode != 0
    assert "cannot read config file" in missing_res.stderr


def test_importing_client_never_imports_aiohttp() -> None:
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, light_telemetry; assert 'aiohttp' not in sys.modules",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert proc.returncode == 0, proc.stderr
