"""UDP ingest engine: SO_REUSEPORT socket pool, Drop-Latest queue, heartbeat, and sweeper."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import socket
from dataclasses import dataclass
from typing import Any, Protocol

from . import metrics
from .bus import EventBus
from .decode import DecodeError, decode
from .event import now_micros
from .session import Addr, SessionRegistry

log = logging.getLogger(__name__)

INGEST_CHANNEL_CAPACITY = 10_000
SESSION_TOPIC = "_session"


class UdpSender(Protocol):
    """Minimal non-blocking UDP sender interface shared by transports and sockets."""

    def sendto(self, data: bytes, addr: Addr) -> Any:
        """Send ``data`` to ``addr``."""


@dataclass(frozen=True, slots=True)
class RawDatagram:
    """Raw UDP payload plus sender address queued before decoding."""

    data: bytes
    sender: Addr


def try_enqueue(queue: asyncio.Queue[RawDatagram], item: RawDatagram) -> None:
    """Enqueue ``item`` non-blockingly; drop newest and count on overflow."""
    try:
        queue.put_nowait(item)
    except asyncio.QueueFull:
        metrics.inc_dropped()
        log.debug("ingest queue full; dropping datagram")


class _IngestProtocol(asyncio.DatagramProtocol):
    def __init__(self, queue: asyncio.Queue[RawDatagram]) -> None:
        self._queue = queue

    def datagram_received(self, data: bytes, addr: Any) -> None:
        sender: Addr = (str(addr[0]), int(addr[1]))
        try_enqueue(self._queue, RawDatagram(data=bytes(data), sender=sender))

    def error_received(self, exc: Exception) -> None:
        log.warning("udp socket error: %s", exc)


def _bind_udp_socket(addr: Addr, *, reuse_port: bool) -> tuple[socket.socket, bool]:
    """Bind one non-blocking UDP socket, returning ``(socket, used_reuseport)``."""
    host, port = addr
    family = socket.AF_INET6 if ":" in host else socket.AF_INET
    sock = socket.socket(family, socket.SOCK_DGRAM)
    used_reuseport = False
    try:
        sock.setblocking(False)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if reuse_port:
            reuseport_opt = getattr(socket, "SO_REUSEPORT", None)
            if isinstance(reuseport_opt, int):
                try:
                    sock.setsockopt(socket.SOL_SOCKET, reuseport_opt, 1)
                    used_reuseport = True
                except OSError:
                    used_reuseport = False
        sock.bind((host, port))
        return sock, used_reuseport
    except OSError:
        sock.close()
        raise


@dataclass(slots=True)
class IngestEngine:
    """Running UDP ingest socket pool and decode worker."""

    transports: list[asyncio.DatagramTransport]
    sockets: list[socket.socket]
    tasks: list[asyncio.Task[None]]
    local_addr: Addr

    async def close(self) -> None:
        """Stop decode task and close all bound UDP transports."""
        for task in self.tasks:
            task.cancel()
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)
        for transport in self.transports:
            transport.close()


async def _decode_loop(
    queue: asyncio.Queue[RawDatagram],
    sessions: SessionRegistry,
    bus: EventBus,
) -> None:
    while True:
        item = await queue.get()
        sessions.touch(item.sender)
        try:
            ev = decode(item.data, now_micros())
        except DecodeError as exc:
            metrics.inc_decode_error()
            log.debug("datagram decode failed: %s", exc)
            continue
        if ev.topic != SESSION_TOPIC:
            bus.publish(ev)


async def spawn(
    bind_addr: Addr,
    workers: int,
    sessions: SessionRegistry,
    bus: EventBus,
) -> IngestEngine:
    """Bind ``workers`` SO_REUSEPORT sockets and start the ingest decode loop."""
    worker_count = max(workers, 1)
    queue: asyncio.Queue[RawDatagram] = asyncio.Queue(maxsize=INGEST_CHANNEL_CAPACITY)
    loop = asyncio.get_running_loop()

    sockets: list[socket.socket] = []
    transports: list[asyncio.DatagramTransport] = []

    try:
        sock0, has_reuseport = _bind_udp_socket(bind_addr, reuse_port=worker_count > 1)
        sockets.append(sock0)
        sockname = sock0.getsockname()
        local_addr: Addr = (str(sockname[0]), int(sockname[1]))

        if has_reuseport:
            for _ in range(1, worker_count):
                worker_sock, _ = _bind_udp_socket(local_addr, reuse_port=True)
                sockets.append(worker_sock)

        for idx, sock in enumerate(sockets):
            transport, _ = await loop.create_datagram_endpoint(
                lambda: _IngestProtocol(queue),
                sock=sock,
            )
            transports.append(transport)
            log.debug("ingest socket bound worker=%d addr=%s", idx, local_addr)
    except Exception:
        for transport in transports:
            transport.close()
        for sock in sockets:
            with contextlib.suppress(OSError):
                sock.close()
        raise

    decode_task = asyncio.create_task(
        _decode_loop(queue, sessions, bus),
        name="udp-decode-worker",
    )
    return IngestEngine(
        transports=transports,
        sockets=sockets,
        tasks=[decode_task],
        local_addr=local_addr,
    )


async def heartbeat_loop(
    sender: UdpSender,
    sessions: SessionRegistry,
    interval_s: float,
) -> None:
    """Broadcast reverse heartbeats from ingest socket 0 to active sessions."""
    while True:
        await asyncio.sleep(interval_s)
        payload = f'{{"type":"hb","srv_ts":{now_micros()}}}'.encode()
        for addr in sessions.active_addrs():
            try:
                sender.sendto(payload, addr)
            except OSError as exc:
                log.warning("heartbeat send failed client=%s error=%s", addr, exc)


async def sweeper_loop(
    sessions: SessionRegistry,
    ttl_s: float,
    every_s: float,
) -> None:
    """Periodically evict sessions silent past ``ttl_s``."""
    while True:
        await asyncio.sleep(every_s)
        evicted = sessions.evict_stale(ttl_s)
        if evicted > 0:
            log.debug("evicted %d stale sessions", evicted)
