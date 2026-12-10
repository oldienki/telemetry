"""Shared health payload builder for aiohttp and stdlib HTTP backends."""

from __future__ import annotations

from typing import Any

from .. import metrics
from . import AppState


def build_health_payload(state: AppState, *, backend: str) -> dict[str, Any]:
    """Return server health and counter snapshot."""
    return {
        "status": "ok",
        "backend": backend,
        "storage": state.storage_kind,
        "sessions": len(state.sessions) if state.sessions is not None else 0,
        "dropped": metrics.dropped_packets_total(),
        "decode_errors": metrics.decode_errors_total(),
    }
