"""Process-wide server diagnostic counters."""

from __future__ import annotations

_dropped_packets_total: int = 0
_decode_errors_total: int = 0


def inc_dropped() -> None:
    """Increment the dropped-packet counter by 1."""
    global _dropped_packets_total
    _dropped_packets_total += 1


def dropped_packets_total() -> int:
    """Return total datagrams dropped by the bounded ingest queue."""
    return _dropped_packets_total


def inc_decode_error() -> None:
    """Increment the decode-error counter by 1."""
    global _decode_errors_total
    _decode_errors_total += 1


def decode_errors_total() -> int:
    """Return total datagrams rejected by the wire decoder."""
    return _decode_errors_total
