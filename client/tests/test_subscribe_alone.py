"""Subscription queries, replay refusals and control frames work in a
client-only install."""

import asyncio
import collections
import contextlib
from types import SimpleNamespace
from typing import Any

import pytest
import streamcast_client
from streamcast_client import _client
from streamcast_client._protocol import (
    CONTROL,
    control_frame,
    encode,
    greeting,
    parse_greeting,
    parse_subscribe,
    refusal,
)
from websockets.asyncio.server import serve
from websockets.frames import Frame, Opcode


async def test_subscribe_sends_offset_filter_and_header():
    requests = []

    async def peer(connection):
        requests.append(connection.request)
        await connection.send(
            greeting(
                stream="trades",
                end_offset=42,
                replay=(9, 41),
                durable=True,
            )
        )
        await connection.wait_closed()

    async with serve(peer, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        async with streamcast_client.connect(
            f"ws://127.0.0.1:{port}/trades",
            offset=9,
            where={"side": 1},
            additional_headers={"Authorization": "test-token"},
        ) as sub:
            assert sub.info.end_offset == 42

    request = requests[0]
    assert parse_subscribe(request.path) == ("trades", 9, {"side": 1})
    assert request.headers["Authorization"] == "test-token"


@pytest.mark.parametrize(
    "why, fields",
    [
        ("evicted", {"offset": 9, "earliest": 20}),
        ("too_old", {"offset": 9, "max_replay": 10}),
    ],
)
async def test_a_refused_replay_keeps_why_and_fields(why, fields):
    async def peer(connection):
        await connection.close(4416, refusal("not_replayable", why=why, **fields))

    async with serve(peer, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        with pytest.raises(streamcast_client.NotReplayable) as refused:
            await streamcast_client.connect(f"ws://127.0.0.1:{port}/trades", offset=9)

    assert refused.value.why == why
    assert refused.value.fields == fields


# -- control frames ------------------------------------------------------------
#
# A scripted broker: it selects `streamcast.control.1` when `select` is set,
# greets with `end_offset=END` and the kinds given, and sends the frames given,
# then waits for the client to leave. No streamcast server is involved, so
# each test says exactly which frames a client is handed and in what order.

END = 3


def frame_row(offset):
    return encode(offset, 0, {"n": offset}, None)


def replay_end(end_offset=END):
    return control_frame("replay_end", end_offset=end_offset)


@contextlib.asynccontextmanager
async def scripted(frames, *, select=True, kinds=("replay_end",), listed=None):
    async def peer(connection):
        await connection.send(
            greeting(
                stream="trades",
                end_offset=END,
                replay=(1, END),
                durable=True,
                control=kinds if (select if listed is None else listed) else None,
            )
        )
        for sent in frames:
            await connection.send(sent, text=True)

        await connection.wait_closed()

    options = {"subprotocols": [CONTROL]} if select else {}
    async with serve(peer, "127.0.0.1", 0, **options) as server:
        port = server.sockets[0].getsockname()[1]
        yield f"ws://127.0.0.1:{port}/trades"


def shape(items):
    return [
        item if isinstance(item, streamcast_client.ReplayEnd) else item[0]
        for item in items
    ]


async def take(sub, n):
    return [await asyncio.wait_for(sub.recv(), 10) for _ in range(n)]


async def test_unknown_control_kinds_are_skipped():
    """A kind this build does not know is skipped, listed or not, so a later
    broker can add one. Falsified by not skipping it: it was read as a
    `replay_end`, and failed on the `end_offset` it does not carry."""
    frames = [
        frame_row(1),
        control_frame("from_the_future", at=2),
        frame_row(2),
        replay_end(),
        control_frame("from_the_future", at=3),
        frame_row(3),
    ]
    async with scripted(frames, kinds=("replay_end", "from_the_future")) as uri:
        async with streamcast_client.connect(
            uri, offset=1, control={"replay_end"}
        ) as sub:
            assert sub.control_kinds == {"replay_end", "from_the_future"}
            got = await take(sub, 4)

    assert shape(got) == [1, 2, streamcast_client.ReplayEnd(END), 3]


async def test_unrequested_kinds_are_skipped(monkeypatch):
    """A kind the client knows and the caller did not ask for is skipped:
    a consumer of one kind never unpacks another as a row. With one kind in
    this release, a second is added to the table here, as the next release
    adds `published`. Falsified by yielding every known kind: the
    `ReplayEnd` was handed to a caller that asked only for the other."""
    monkeypatch.setattr(_client, "KINDS", frozenset({"replay_end", "published"}))
    frames = [frame_row(1), replay_end(), frame_row(3)]
    async with scripted(frames, kinds=("replay_end", "published")) as uri:
        # Not a kind of this release, so not one the overloads admit.
        published: Any = {"published"}
        async with streamcast_client.connect(uri, offset=1, control=published) as sub:
            got = await take(sub, 2)

    assert shape(got) == [1, 3]


@pytest.mark.parametrize("control", [{"replay_end"}, None], ids=["offered", "not"])
async def test_a_control_frame_without_selection_is_a_protocol_error(control):
    """The broker selected the token and lists its kinds, and a proxy dropped
    the selection from the response — so the client saw none — and the
    control frames come anyway. Loud, whether or not the client offered,
    and for a kind it does not know too, which it would otherwise skip.
    Falsified by dropping the subprotocol check: the offering client skipped
    the unknown kind and yielded row 2."""
    frames = [frame_row(1), control_frame("from_the_future"), frame_row(2)]
    async with scripted(frames, select=False, listed=True) as uri:
        async with streamcast_client.connect(uri, offset=1, control=control) as sub:
            assert sub.control_kinds == frozenset()
            await sub.recv()
            with pytest.raises(streamcast_client.ProtocolError):
                await sub.recv()


async def test_a_second_replay_end_is_a_protocol_error():
    """Exactly once per subscription. Falsified by dropping the check: the
    second was yielded too."""
    async with scripted([replay_end(), frame_row(3), replay_end()]) as uri:
        async with streamcast_client.connect(
            uri, offset=1, control={"replay_end"}
        ) as sub:
            await take(sub, 2)
            with pytest.raises(streamcast_client.ProtocolError, match="second"):
                await sub.recv()


@pytest.mark.parametrize("end", [END - 1, END + 1, None])
async def test_a_mark_that_disagrees_with_the_greeting_is_a_protocol_error(end):
    """The mark is the greeting's frontier, or it is not a mark. Falsified
    by dropping the comparison: each wrong value was yielded."""
    async with scripted([frame_row(1), replay_end(end)]) as uri:
        async with streamcast_client.connect(
            uri, offset=1, control={"replay_end"}
        ) as sub:
            await sub.recv()
            with pytest.raises(streamcast_client.ProtocolError, match="greeting"):
                await sub.recv()


async def test_a_row_below_the_mark_is_a_protocol_error():
    """After the mark nothing below `end_offset` may come. Falsified by
    dropping the floor check: offset 2 was yielded after a mark at 3."""
    async with scripted([frame_row(1), replay_end(), frame_row(2)]) as uri:
        async with streamcast_client.connect(
            uri, offset=1, control={"replay_end"}
        ) as sub:
            await take(sub, 2)
            with pytest.raises(streamcast_client.ProtocolError, match="replay_end"):
                await sub.recv()


@pytest.mark.parametrize(
    "bad",
    [
        b'{"end_offset":3}',
        b'{"control":7,"end_offset":3}',
        b'{"control":"replay_end"}',
        b'{"control":"replay_end","end_offset":"3"}',
        b'{"control":"replay_end","end_offset":true}',
    ],
)
async def test_a_malformed_control_frame_is_a_protocol_error(bad):
    """A row follows the bad frame, so a frame wrongly skipped shows as that
    row rather than as a wait. Falsified by skipping a frame without a
    string kind as an unknown one: the first two yielded the row."""
    async with scripted([bad, frame_row(1)]) as uri:
        async with streamcast_client.connect(
            uri, offset=1, control={"replay_end"}
        ) as sub:
            with pytest.raises(streamcast_client.ProtocolError):
                await sub.recv()


async def test_a_requested_kind_the_greeting_did_not_list_is_a_protocol_error():
    """A broker sends what it lists. Falsified by dropping the check: the
    mark was yielded from a broker whose greeting listed nothing."""
    async with scripted([replay_end()], kinds=()) as uri:
        async with streamcast_client.connect(
            uri, offset=1, control={"replay_end"}
        ) as sub:
            assert sub.control_kinds == frozenset()
            with pytest.raises(streamcast_client.ProtocolError, match="did not list"):
                await sub.recv()


class _Arrived:
    """A connection whose frames have all arrived: `recv` and the look at
    `websockets`' queue `recv_many` takes, at its private path."""

    subprotocol = CONTROL

    def __init__(self, *frames):
        self._frames = collections.deque(Frame(Opcode.TEXT, f) for f in frames)
        self.recv_messages = SimpleNamespace(frames=SimpleNamespace(queue=self._frames))

    async def recv(self, decode=None):
        return bytes(self._frames.popleft().data)


def arrived(*frames, cursor=None):
    info = parse_greeting(
        greeting(
            stream="t",
            end_offset=END,
            replay=(1, END),
            durable=True,
            control=["replay_end"],
        )
    )
    return _client.Subscription(
        _Arrived(*frames),  # ty: ignore[invalid-argument-type]
        info,
        "t",
        cursor,
        control=frozenset({"replay_end"}),
    )


async def test_recv_many_ends_a_batch_at_a_control_item():
    """Everything has arrived, and still no batch spans the mark: the replay's
    rows and the mark, then the live rows. Falsified by not ending the batch
    at a control item: one batch held all five."""
    sub = arrived(frame_row(1), frame_row(2), replay_end(), frame_row(3), frame_row(4))

    first = await sub.recv_many(100)
    assert shape(first) == [1, 2, streamcast_client.ReplayEnd(END)]
    assert sub.offset == 2
    assert shape(await sub.recv_many(100)) == [3, 4]


async def test_recv_many_looks_again_after_a_skipped_frame():
    """A skipped kind ends nothing and waits for nothing: the rows after it
    that have arrived join the batch. Falsified by ending the batch at a
    skipped frame: the batch stopped at 1."""
    sub = arrived(frame_row(1), control_frame("from_the_future"), frame_row(2))

    assert shape(await sub.recv_many(100)) == [1, 2]


async def test_a_control_item_moves_neither_offset_nor_cursor(tmp_path):
    """The mark is not a row: `offset` and the cursor stay at the last row
    handed over, including when the mark is a batch of its own. Falsified by
    taking the mark's `end_offset` as the offset: the cursor was saved at 3,
    above a row the consumer never handled."""
    cursor = streamcast_client.Cursor(tmp_path / "offset")
    sub = arrived(frame_row(1), replay_end(), frame_row(5), cursor=cursor)

    assert shape([await sub.recv()]) == [1]
    assert await sub.recv() == streamcast_client.ReplayEnd(END)
    assert sub.offset == 1
    sub.commit()
    assert cursor.load() == 1
    assert shape(await sub.recv_many(1)) == [5]
    assert sub.offset == 5


def test_connect_refuses_control_with_own_subprotocols():
    """One subprotocol is selected per connection, so a caller's own list is
    refused, not merged. Falsified by merging them: no error."""
    with pytest.raises(TypeError, match="subprotocols"):
        streamcast_client.connect(
            "ws://127.0.0.1:1/t", control={"replay_end"}, subprotocols=["mine"]
        )

    # Without `control=` the keyword still goes to `websockets`, as before.
    streamcast_client.connect("ws://127.0.0.1:1/t", subprotocols=["mine"])


@pytest.mark.parametrize("control", [{"nope"}, set(), "replay_end"])
def test_an_unknown_control_kind_is_refused_at_connect(control):
    """Falsified by accepting any name: `{"nope"}` connected and would
    never have yielded anything."""
    with pytest.raises((ValueError, TypeError)):
        streamcast_client.connect("ws://127.0.0.1:1/t", control=control)


async def test_an_old_broker_leaves_control_kinds_empty():
    """A broker from before the convention selects nothing and lists nothing:
    the subscription opens, `control_kinds` is empty and the rows come as
    they always did. Falsified by reporting the requested kinds as
    `control_kinds`: it said `replay_end` would come from a broker that never
    sends it."""
    async with scripted([frame_row(1), frame_row(2)], select=False) as uri:
        async with streamcast_client.connect(
            uri, offset=1, control={"replay_end"}
        ) as sub:
            assert sub.connection.subprotocol is None
            assert sub.control_kinds == frozenset()
            got = await take(sub, 2)

    assert shape(got) == [1, 2]
