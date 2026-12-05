"""`/healthz`: one GET a kubelet's probe can ask, answered from memory.

A minimal HTTP/1.1 responder on asyncio, rather than a web framework: it
answers `GET /healthz` with 200 while `healthy()` holds and 503 otherwise,
and 404 to anything else, then closes. It reads at most `REQUEST_MAX` bytes
for at most `READ_TIMEOUT` seconds, so a client that never finishes its
request cannot hold memory or a task.

What `healthy` means is the caller's: the alerter's evaluation loop ticked
within 45 s, or the publisher finished an iteration within 150 s. Neither
asks the broker, so a broker outage never restarts the pod that reports it.
"""

from __future__ import annotations

import asyncio
import contextlib
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Callable

REQUEST_MAX: Final = 8192
READ_TIMEOUT: Final = 5.0

_REASONS: Final = {200: "OK", 404: "Not Found", 503: "Service Unavailable"}


async def serve(healthy: Callable[[], bool], host: str, port: int) -> asyncio.Server:
    """Listen on `host:port` until the returned server is closed."""

    async def answer(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            async with asyncio.timeout(READ_TIMEOUT):
                head = await reader.readuntil(b"\r\n\r\n")
        except (TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            writer.close()
            return

        request = head.split(b"\r\n", 1)[0].split(b" ")
        if request[:2] == [b"GET", b"/healthz"]:
            status = 200 if healthy() else 503
        else:
            status = 404

        body = _REASONS[status].encode()
        writer.write(
            f"HTTP/1.1 {status} {_REASONS[status]}\r\n"
            f"Content-Type: text/plain\r\nContent-Length: {len(body)}\r\n"
            "Connection: close\r\n\r\n".encode()
            + body
        )
        with contextlib.suppress(OSError):
            await writer.drain()

        writer.close()

    return await asyncio.start_server(answer, host, port, limit=REQUEST_MAX)
