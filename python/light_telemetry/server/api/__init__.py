"""Shared HTTP/WebSocket application state container."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from ..bus import EventBus
from ..storage import StorageEngine

if TYPE_CHECKING:
    from ..config import StorageKind
    from ..session import SessionRegistry
    from .wait_core import WaitDispatcher


@dataclass(slots=True)
class AppState:
    """Shared dependencies passed into HTTP and WebSocket route handlers."""

    storage: StorageEngine
    dispatch: WaitDispatcher
    bus: EventBus
    sessions: SessionRegistry | None = None
    storage_kind: StorageKind = "memory"
