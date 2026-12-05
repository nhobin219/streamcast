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
import json
import socket
import ssl
import subprocess
import time
import urllib.parse
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import uvicorn
from streamcast_client._protocol import (
    CONTROL,
    control_frame,
    encode,
    greeting,
    parse_subscribe,
)
from streamcast_watch import names
from streamcast_watch.config import Settings
from streamcast_watch.otel import METRICS_SCHEMA
from streamcast_watch.window import Watched, Window
from websockets.asyncio.server import ServerConnection, serve
from websockets.typing import Subprotocol

import streamcast

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Mapping, Sequence

    from streamcast_watch.rules import Rule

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


class Recorded(Window):
    """A window that also records each heartbeat it is offered, in order, and
    each epoch it is told of: what a follower delivered, for a test to read.
    The window itself keeps reductions, never rows."""

    def __init__(
        self, rules: Sequence[Rule] = (), *, started: float = 0.0, **settings: float
    ) -> None:
        bounds = Settings(**settings)  # ty: ignore[invalid-argument-type]
        super().__init__(
            [Watched(r.name, r.match, r.evidence(bounds)) for r in rules],
            max_skew=bounds.max_skew,
            max_lag=bounds.max_lag,
            started=started,
        )
        self.values: list[object] = []
        self.epochs: list[bool] = []

    def new_epoch(self, *, seeded: bool) -> None:
        self.epochs.append(seeded)
        super().new_epoch(seeded=seeded)

    def offer(self, ts: int | None, row: Mapping[str, Any], now: float) -> bool:
        kept = super().offer(ts, row, now)
        if row.get("name") == names.HEARTBEAT:
            self.values.append(row.get("value_int"))

        return kept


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


Drop = Literal["before_greeting", "before_first_row", "mid_replay", "end_of_replay"]
"""Where a scripted broker ends a subscription: before it greets, after the
greeting and before any row, after the replay's first row, or after its
last row (and its mark, when it sends one)."""


@dataclass(frozen=True)
class Script:
    """One subscribe's whole conversation, for a peer that misbehaves."""

    frames: tuple[bytes | str, ...] = ()
    code: int = 1011
    reason: str = ""
    greet: bool = True


class ScriptedBroker:
    """A broker faked at the transport, for the real client to talk to.

    A WebSocket peer on loopback that speaks the wire with the client's own
    encoders (`greeting`, `encode`, `control_frame`): it keeps its rows in a
    list, numbers them from 1, applies `where=` by metric name, greets with
    its frontier, replays, and sends `replay_end` when `mark` is set and the
    client selected the control subprotocol. A `live-only` subscribe (no
    offset) is a frontier probe.

    Each subscribe at an offset takes the next of `drops` and ends there,
    closing with 1011. When it closes the first time, `while_down` rows are
    appended, as rows a publisher sends while the follower is away. A
    subscribe with no drop left replays, sends `live` as live rows, sets
    `idle`, and holds the connection until the client leaves.

    `scripts` come before all of that, one per subscribe at an offset: a
    `Script` greets or not, sends its raw frames, and closes with its code
    and reason.
    """

    def __init__(self, *, mark: bool) -> None:
        self.mark = mark
        self.rows: list[tuple[int, int, dict[str, object]]] = []
        self.drops: list[Drop] = []
        self.while_down: list[dict[str, object]] = []
        self.live: list[dict[str, object]] = []
        self.scripts: list[Script] = []
        self.asked: list[int] = []
        self.probes = 0
        self.marks = 0
        self.idle = asyncio.Event()
        self.uri = ""

    def publish(self, row: dict[str, object]) -> int:
        offset = len(self.rows) + 1
        self.rows.append((offset, time.time_ns() // 1000, row))
        return offset

    @property
    def frontier(self) -> int:
        return len(self.rows) + 1

    @contextlib.asynccontextmanager
    async def serving(self) -> AsyncIterator[ScriptedBroker]:
        def select(
            _connection: ServerConnection, offered: Sequence[Subprotocol]
        ) -> Subprotocol | None:
            # As the broker does: the token when offered, else nothing, so a
            # probe without `control=` still opens.
            return Subprotocol(CONTROL) if self.mark and CONTROL in offered else None

        async with serve(
            self._peer, "127.0.0.1", 0, select_subprotocol=select
        ) as server:
            port = server.sockets[0].getsockname()[1]
            self.uri = f"ws://127.0.0.1:{port}/{STREAM}"
            yield self

    def _greeting(self, connection: ServerConnection, offset: int | None) -> str:
        frontier = self.frontier
        return greeting(
            stream=STREAM,
            end_offset=frontier,
            replay=None
            if offset is None or offset >= frontier
            else (offset, frontier - 1),
            durable=True,
            control=("replay_end",) if connection.subprotocol == CONTROL else None,
        )

    async def _drop(self, connection: ServerConnection) -> None:
        for row in self.while_down:
            self.publish(row)

        self.while_down = []
        await connection.close(1011)

    async def _peer(self, connection: ServerConnection) -> None:
        assert connection.request is not None
        _, offset, where = parse_subscribe(connection.request.path)
        assert offset is None or isinstance(offset, int)
        if offset is None:
            self.probes += 1
            await connection.send(self._greeting(connection, None))
            await connection.wait_closed()
            return

        self.asked.append(offset)
        if self.scripts:
            script = self.scripts.pop(0)
            if script.greet:
                await connection.send(self._greeting(connection, offset))

            for frame in script.frames:
                await connection.send(frame, text=True)

            await connection.close(script.code, script.reason)
            return

        drop = self.drops.pop(0) if self.drops else None
        if drop == "before_greeting":
            await self._drop(connection)
            return

        await connection.send(self._greeting(connection, offset))

        wanted = None if where is None else where.get("name")
        assert wanted is None or isinstance(wanted, list)
        frontier = self.frontier
        replay = [
            (o, ts, row)
            for o, ts, row in self.rows
            if offset <= o < frontier and (wanted is None or row["name"] in wanted)
        ]
        for sent, (o, ts, row) in enumerate(replay):
            if (drop == "before_first_row" and sent == 0) or (
                drop == "mid_replay" and sent == 1
            ):
                await self._drop(connection)
                return

            await connection.send(encode(o, ts, row, None), text=True)

        if drop in ("before_first_row", "mid_replay"):
            msg = f"the replay is too short to drop {drop}"
            raise AssertionError(msg)

        if connection.subprotocol == CONTROL:
            self.marks += 1
            await connection.send(
                control_frame("replay_end", end_offset=frontier), text=True
            )

        if drop == "end_of_replay":
            await self._drop(connection)
            return

        for row in self.live:
            o = self.publish(row)
            await connection.send(encode(o, self.rows[-1][1], row, None), text=True)

        self.live = []
        self.idle.set()
        await connection.wait_closed()


# -- a Kubernetes API, faked at the transport ----------------------------------------


@dataclass(frozen=True)
class Asked:
    method: str
    path: str
    query: dict[str, str]
    authorization: str | None


def certificate(directory: Path) -> tuple[Path, Path]:
    """A self-signed certificate for 127.0.0.1 and its key, made by the
    `openssl` command offline: the CA a pod would have mounted."""
    cert, key = directory / "cert.pem", directory / "key.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-keyout",
            str(key),
            "-out",
            str(cert),
            "-days",
            "1",
            "-subj",
            "/CN=127.0.0.1",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
        ],
        check=True,
        capture_output=True,
    )
    return cert, key


class FakeApi:
    """An API server on loopback, over TLS: each GET is answered from
    `routes` by path (without its query), 404 otherwise, and recorded in
    `asked`. The `KubeApi` under test talks to it over a real socket."""

    def __init__(self, cert: Path, key: Path) -> None:
        self.routes: dict[str, tuple[int, object]] = {}
        self.asked: list[Asked] = []
        self._context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        self._context.load_cert_chain(cert, key)
        self.port = 0

    def answer(
        self, path: str, body: object, status: int = 200, *, selector: str = ""
    ) -> None:
        """Answer GETs of `path`, or only those with this `labelSelector`."""
        self.routes[f"{path}?{selector}" if selector else path] = (status, body)

    @contextlib.asynccontextmanager
    async def serving(self) -> AsyncIterator[FakeApi]:
        # A client that has its answer closes without TLS's close_notify;
        # waiting the default 30 s for one would only slow the test.
        server = await asyncio.start_server(
            self._peer, "127.0.0.1", 0, ssl=self._context, ssl_shutdown_timeout=0.1
        )
        self.port = server.sockets[0].getsockname()[1]
        try:
            yield self
        finally:
            server.close()
            await server.wait_closed()

    async def _peer(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode()
        except (asyncio.IncompleteReadError, ConnectionError, ssl.SSLError):
            writer.close()
            return

        line, *fields = head.split("\r\n")
        method, target, _ = line.split(" ")
        headers = dict(field.split(": ", 1) for field in fields if ": " in field)
        path, _, query = target.partition("?")
        self.asked.append(
            Asked(
                method,
                path,
                dict(urllib.parse.parse_qsl(query)),
                headers.get("Authorization"),
            )
        )
        selector = self.asked[-1].query.get("labelSelector", "")
        status, body = self.routes.get(
            f"{path}?{selector}", self.routes.get(path, (404, {"kind": "Status"}))
        )
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        writer.write(
            f"HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n"
            f"Content-Length: {len(data)}\r\nConnection: close\r\n\r\n".encode()
            + data
        )
        with contextlib.suppress(ConnectionError, ssl.SSLError):
            await writer.drain()

        writer.close()


def mounted(directory: Path, cert: Path, token: str = "TOKEN-1") -> Path:
    """A service account as Kubernetes mounts it: `ca.crt` and `token`."""
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "ca.crt").write_bytes(cert.read_bytes())
    (directory / "token").write_text(token + "\n")
    return directory
