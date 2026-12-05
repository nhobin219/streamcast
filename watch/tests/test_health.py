"""`/healthz`, over a real socket on loopback."""

from __future__ import annotations

import asyncio

from streamcast_watch import health


async def get(port: int, request: bytes) -> bytes:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(request)
    await writer.drain()
    answer = await reader.read()
    writer.close()
    return answer


async def test_healthz_answers_from_the_callable():
    """200 while healthy, 503 when not, 404 for anything else. Falsified by
    answering 200 regardless."""
    healthy = True
    server = await health.serve(lambda: healthy, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        ok = await get(port, b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
        healthy = False
        down = await get(port, b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
        other = await get(port, b"POST /healthz HTTP/1.1\r\n\r\n")
    finally:
        server.close()
        await server.wait_closed()

    assert ok.startswith(b"HTTP/1.1 200 ")
    assert down.startswith(b"HTTP/1.1 503 ")
    assert other.startswith(b"HTTP/1.1 404 ")
