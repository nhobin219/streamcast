"""Shared by the watch's tests. A broker in this process, on loopback, that a test can stop and start again.

The canonical application (`streamcast.create_app`) under one uvicorn
worker, as `examples/_hosting.py` runs it, on a socket this fixture binds
itself: a restart binds the same port again, so a `Follower` holding one URI
sees exactly what a broker restart looks like from outside. Each start opens
the stream from its directory, because the application's lifespan closes the
streams it served.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

import uvicorn
from streamcast_watch import names
from streamcast_watch.otel import METRICS_SCHEMA

import streamcast

if TYPE_CHECKING:
    from collections.abc import Callable

STREAM = "metrics"


def open_stream(root: Path) -> streamcast.StreamHandle:
    return streamcast.StreamHandle.open(
        streamcast.Stream(
            spec=streamcast.StreamSpec(name=STREAM, schema=METRICS_SCHEMA),
            storage=streamcast.Storage(root=root.absolute()),
        ),
        initialization="create_if_absent",
    )


def heartbeat(n: int, *, at_ns: int | None = None) -> dict[str, object]:
    """A publisher heartbeat whose value is `n`, so a test can name each row."""
    return {
        "time_unix_nano": time.time_ns() if at_ns is None else at_ns,
        "service": names.PUBLISHER,
        "name": names.HEARTBEAT,
        "type": "gauge",
        "value_int": n,
    }


class Broker:
    def __init__(self, port: int) -> None:
        self.port = port
        self.stream: streamcast.StreamHandle | None = None
        self._server: uvicorn.Server | None = None
        self._task: asyncio.Task[None] | None = None
        # Starlette types it as yielding a state mapping or None.
        self._lifespan: contextlib.AbstractAsyncContextManager[Any] | None = None

    @property
    def uri(self) -> str:
        return f"ws://127.0.0.1:{self.port}/{STREAM}"

    async def start(self, root: Path) -> streamcast.StreamHandle:
        self.stream = open_stream(root)
        app = streamcast.create_app(
            streams=self.stream, config=streamcast.BrokerConfig(maintain=False)
        )
        sock = socket.socket()
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", self.port))
        lifespan = app.router.lifespan_context(app)
        await lifespan.__aenter__()
        self._lifespan = lifespan
        self._server = uvicorn.Server(
            uvicorn.Config(
                app, lifespan="off", log_level="critical", ws_per_message_deflate=False
            )
        )
        self._task = asyncio.create_task(self._server.serve(sockets=[sock]))
        async with asyncio.timeout(5):
            while not self._server.started:
                if self._task.done():
                    await self._task

                await asyncio.sleep(0.001)

        return self.stream

    async def stop(self) -> None:
        if self._server is None:
            return

        assert self._lifespan is not None and self._task is not None
        await self._lifespan.__aexit__(None, None, None)
        self._server.should_exit = True
        await self._task
        self._server = None


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def until(check: Callable[[], bool], timeout: float = 10.0) -> None:
    """Wait for `check`, bounded: a follower that never gets there fails the
    test here, naming the wait, rather than hanging it."""
    async with asyncio.timeout(timeout):
        while not check():
            await asyncio.sleep(0.01)
