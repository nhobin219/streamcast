"""A JavaScript client — the browser's `WebSocket` API — reads and writes a stream.

Node's built-in `WebSocket` is the WHATWG API every browser exposes, so this is
what front-end code does: open a socket, `JSON.parse(event.data)`, and read
each row with the reader docs/SPEC.md §2 prints — taken from the SPEC
verbatim, so the documented code cannot drift from what works.

It checks the three things a JS consumer depends on and Python tests cannot
see: every frame is a TEXT frame (a browser hands a binary one over as a
`Blob`, which `JSON.parse` cannot read), binary columns decode from their
text encodings at every depth, and a JSON publisher's text round-trips into
stored bytes.

Needs Node 22 or later, where `WebSocket` is global. Skips without it, which
`STREAMCAST_REQUIRE_NODE` turns into a failure — CI sets it, as it sets
`STREAMCAST_REQUIRE_S3`, so a missing runtime cannot pass by skipping.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import websockets
from streamcast_client import _protocol

import streamcast
from tests.test_types import SCHEMA, TRACE, row

ROOT = Path(__file__).resolve().parent.parent
CLIENT = ROOT / "tests" / "js" / "client.mjs"
SPEC = ROOT / "docs" / "SPEC.md"


@pytest.fixture(scope="module")
def node() -> str:
    """The `node` binary, 22 or later, or a skip — a failure in CI."""
    found = os.environ.get("STREAMCAST_NODE") or shutil.which("node")
    reason = None
    if found is None:
        reason = "node is not installed"
    else:
        version = subprocess.run(
            [found, "--version"], capture_output=True, text=True, check=True
        ).stdout.strip()
        if int(version.lstrip("v").split(".")[0]) < 22:
            reason = f"node {version} has no global WebSocket; 22 or later is needed"

    if reason is not None:
        if os.environ.get("STREAMCAST_REQUIRE_NODE"):
            pytest.fail(f"{reason}, and STREAMCAST_REQUIRE_NODE is set")

        pytest.skip(reason)

    assert found is not None
    return found


def plain(value: object) -> object:
    """A row as the JS client prints it: bytes as lists of integers."""
    if isinstance(value, bytes):
        return list(value)

    if isinstance(value, dict):
        return {key: plain(item) for key, item in value.items()}

    if isinstance(value, list):
        return [plain(item) for item in value]

    return value


async def test_a_browser_websocket_reads_and_writes_a_stream(tmp_path, serve, node):
    stream = streamcast.StreamHandle.open(
        streamcast.Stream(
            spec=streamcast.StreamSpec(name="otel", schema=SCHEMA),
            storage=streamcast.Storage(root=Path(tmp_path).absolute()),
        ),
        initialization="create_if_absent",
    )
    await stream.send_many([row(1), row(2)])

    published = row(3)
    # What a JSON publisher sends: binary as text in each column's encoding.
    wire = {
        **published,
        "trace_id": TRACE.hex(),
        "blob": "AP8D",  # base64 of 00 ff 03
        "nested": {"m": {"b": "0102"}},
    }

    async with serve(stream, maintain=False) as uri:
        process = await asyncio.create_subprocess_exec(
            node,
            str(CLIENT),
            uri,
            str(SPEC),
            json.dumps(wire),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out, err = await asyncio.wait_for(process.communicate(), timeout=60)

    assert process.returncode == 0, f"node failed: {out.decode()} {err.decode()}"
    seen = json.loads(out)

    assert seen["textFrames"] is True, "a browser gets a Blob for a binary frame"
    assert seen["ack"] == {"ok": [3]}
    # `[offset, ts, msg]`: the stamp is the server's, beside the row.
    stamps = [ts for _offset, ts, _msg in seen["rows"]]
    assert all(isinstance(ts, int) for ts in stamps), stamps
    assert stamps == sorted(stamps)
    assert [[offset, msg] for offset, _ts, msg in seen["rows"]] == [
        [1, plain(row(1))],
        [2, plain(row(2))],
        [3, plain(published)],
    ]


CONTROL_CLIENT = ROOT / "tests" / "js" / "control.mjs"


async def run_control(node: str, url: str, rows: int) -> dict:
    process = await asyncio.create_subprocess_exec(
        node,
        str(CONTROL_CLIENT),
        url,
        str(SPEC),
        str(rows),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    out, err = await asyncio.wait_for(process.communicate(), timeout=60)
    assert process.returncode == 0, f"node failed: {out.decode()} {err.decode()}"
    return json.loads(out)


async def test_a_browser_reader_selects_control_and_reads_the_mark(
    tmp_path, serve, node
):
    """SPEC §2's `subscribe`, against this broker: the token is selected on
    the first try, the greeting lists `replay_end`, and the mark arrives after
    the replayed rows with the greeting's `end_offset`.

    Falsified by never selecting the token at the broker: the reader fell
    back, selected nothing and got no mark.
    """
    stream = streamcast.StreamHandle.open(
        streamcast.Stream(
            spec=streamcast.StreamSpec(name="otel", schema=SCHEMA),
            storage=streamcast.Storage(root=Path(tmp_path).absolute()),
        ),
        initialization="create_if_absent",
    )
    await stream.send_many([row(1), row(2)])
    async with serve(stream, maintain=False) as uri:
        seen = await run_control(node, f"{uri}?offset=1", rows=2)

    assert seen["offered"] == [["streamcast.control.1"]]
    assert seen["protocol"] == "streamcast.control.1"
    assert seen["kinds"] == ["replay_end"]
    assert seen["order"] == [1, 2, {"control": "replay_end", "end_offset": 3}]


async def test_a_browser_reader_falls_back_on_a_broker_without_control(node):
    """SPEC §2's `subscribe`, against a broker that predates the token.

    That broker selects nothing, as Starlette's `accept()` without a
    subprotocol does; the scripted one here does the same through
    `websockets`, which is all the handshake is about. The browser fails the
    first connection before it opens, and the reader connects once more
    without the token and reads the rows.

    CI runs Node 22, whose `WebSocket` reports that failure as an `error`
    and never a `close`; Node 24, like a browser, follows it with a close.

    Falsified on Node 22 and 24 by dropping the reconnect from the SPEC's
    sketch (the reader timed out on the failed connection), on Node 22 by
    dropping its `onerror` (the same), and on Node 24 by dropping the
    once-only guard (it reconnected twice, on the error and on the close).
    """

    async def old_broker(connection):
        await connection.send(
            _protocol.greeting(stream="t", end_offset=3, replay=(1, 3), durable=True)
        )
        for offset in (1, 2):
            await connection.send(
                _protocol.encode(offset, 0, {"n": offset}, None), text=True
            )

        await connection.wait_closed()

    async with websockets.serve(old_broker, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        seen = await run_control(node, f"ws://127.0.0.1:{port}/t?offset=1", rows=2)

    assert seen["offered"] == [["streamcast.control.1"], []]
    assert seen["protocol"] == ""
    assert seen["kinds"] == []
    assert seen["order"] == [1, 2]
