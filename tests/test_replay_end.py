"""The `replay_end` control frame: where a subscription's replay stops.

A subscriber that offers the `streamcast.control.1` subprotocol is sent
`{"control":"replay_end","end_offset":N}` once, after its last replayed row
and before its first live one, with `N` the frontier its greeting names
(`docs/SPEC.md` §2, §3). These tests hold the order against a live publish
forced into the middle of a replay, against an overflow, and against a
replay refused partway, and check that a subscriber that does not offer the
token is sent exactly what it was before.

Interleavings are forced from hooks — the subscriber's own `offer` inside
the replay iterator, and a scan held open on its worker thread while rows are
committed — never from sleeps.
"""

from __future__ import annotations

import asyncio
import json
from contextlib import AsyncExitStack
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import quote

import litelink
import pytest
import websockets
from streamcast_client._errors import Close
from streamcast_client._protocol import CONTROL, control_frame, decode, encode

import streamcast
from streamcast import _log
from streamcast._schema import to_arrow
from streamcast._subscriber import Subscriber

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

SCHEMA = {
    "type": "object",
    "properties": {"n": {"type": "integer"}, "k": {"type": "integer"}},
    "required": ["n", "k"],
}

MATCHING = (5, 90)
"""The offsets whose row has `k == 1`; every other row of the hundred has 0."""


def row(n: int, k: int | None = None) -> dict[str, int]:
    return {"n": n, "k": int(n in MATCHING) if k is None else k}


def open_stream(tmp_path: Path, name: str = "marks") -> streamcast.StreamHandle:
    return streamcast.StreamHandle.open(
        streamcast.Stream(
            spec=streamcast.StreamSpec(name=name, schema=SCHEMA),
            storage=streamcast.Storage(root=Path(tmp_path).absolute()),
        ),
        initialization="create_if_absent",
    )


@pytest.fixture
async def hundred(tmp_path) -> AsyncIterator[streamcast.StreamHandle]:
    """Offsets 1-100, sealed, so a replay reads Parquet in pages."""
    stream = open_stream(tmp_path)
    await stream.send_many([row(n) for n in range(1, 101)])
    assert stream.log is not None
    while stream.log.seal(flush=True) is not None:
        pass

    try:
        yield stream
    finally:
        await stream.aclose()


def mark(end_offset: int | None) -> bytes:
    return control_frame("replay_end", end_offset=end_offset)


class _Recorder:
    """A `Peer` that records what is sent, and ends once `until` is sent."""

    def __init__(self, until: bytes | None = None) -> None:
        self.sent: list[bytes | str] = []
        self.closed: tuple[int, str] | None = None
        self.ended = asyncio.Event()
        self.until = until

    async def send(self, message, /, *, text=None) -> None:
        self.sent.append(message)
        if message == self.until:
            self.ended.set()

    async def close(self, code: int = 1000, reason: str = "") -> None:
        self.closed = (code, reason)
        self.ended.set()

    async def wait_closed(self) -> None:
        await self.ended.wait()

    def __aiter__(self):
        raise NotImplementedError


def frame(offset: int) -> bytes:
    return encode(offset, 0, {"n": offset}, None)


class TestThePump:
    async def test_replay_end_follows_the_last_replayed_row_and_precedes_live(self):
        """Live rows offered between replayed ones are held behind the mark.

        Each replayed row's yield offers a live row to the same subscriber,
        as `_deliver` would mid-replay. The connection is sent the replay,
        then the mark, then the live rows.

        Falsified by sending the mark from the live loop after its first
        frame: a live row went out ahead of it. And by dropping the send:
        no mark at all.
        """
        peer = _Recorder(until=frame(13))
        subscriber = Subscriber(peer, max_backlog=10)

        async def replay():
            for offset in (1, 2, 3):
                yield offset, frame(offset)
                subscriber.offer({"n": 10 + offset}, frame(10 + offset))

        await subscriber.run(replay(), mark(4))

        assert peer.sent == [
            frame(1),
            frame(2),
            frame(3),
            mark(4),
            frame(11),
            frame(12),
            frame(13),
        ]

    async def test_a_queue_that_overflowed_during_replay_is_marked_then_too_slow(
        self,
    ):
        """An overflow during the replay is told after the mark, not instead.

        Live rows past `max_backlog` arrive while the replay is being sent,
        so the queue holds two frames and the overflow. The replay did run to
        the frontier, so the mark is true and is sent; the frames accepted
        before the overflow follow it, then the 4429.

        Falsified by queueing the mark behind the live rows
        (`self._queue.put_nowait(mark)` after the replay): the full queue
        refused it with `QueueFull`.
        """
        peer = _Recorder()
        subscriber = Subscriber(peer, max_backlog=2)

        async def replay():
            yield 1, frame(1)
            for offset in (11, 12, 13, 14):
                subscriber.offer({"n": offset}, frame(offset))

            yield 2, frame(2)

        await subscriber.run(replay(), mark(3))

        assert peer.sent == [frame(1), frame(2), mark(3), frame(11), frame(12)]
        assert peer.closed is not None
        assert peer.closed[0] == Close.TOO_SLOW


async def scans_publish_at(
    monkeypatch, stream: streamcast.StreamHandle, offset: int, rows: list[dict]
) -> list[tuple[int, int]]:
    """Commit `rows` from inside the scan whose range holds `offset`.

    The scan runs on a worker thread, so the commit is handed to the loop
    and waited for there: the page is held open while the rows are
    committed and fanned out, which is a live publish landing in the middle
    of a replay, at the one point where the replay has read up to `offset`
    and not sent it.
    """
    loop = asyncio.get_running_loop()
    scan = _log.Measured.scan
    held: list[tuple[int, int]] = []

    def holding(self, **kwargs):
        low, top = kwargs["start_offset"], kwargs["end_offset"]
        if low <= offset < top and not held:
            held.append((low, top))
            asyncio.run_coroutine_threadsafe(stream.send_many(rows), loop).result()

        return scan(self, **kwargs)

    monkeypatch.setattr(_log.Measured, "scan", holding)
    return held


class TestAServedReplay:
    async def test_a_replay_delayed_mid_page_is_not_overtaken_by_live_rows(
        self, hundred, serve, monkeypatch
    ):
        """The delayed-delivery proof, through a real broker and client.

        A filtered replay of `[1, 101)` matches 5 and 90. Two matching live
        rows are committed while the page holding 90 is open, so they are in
        the subscriber's queue before 90 is read. The client sees 5, 90, the
        mark at 101, then 101 and 102.

        Falsified by sending the mark from the live loop after its first
        frame: 101 arrived before it.
        """
        monkeypatch.setattr(_log, "REPLAY_PAGE_BYTES", 150)
        held = await scans_publish_at(
            monkeypatch, hundred, 90, [row(101, k=1), row(102, k=1)]
        )
        async with serve(hundred) as uri:
            async with streamcast.connect(
                uri, offset=1, where={"k": 1}, control={"replay_end"}
            ) as sub:
                assert sub.control_kinds == {"replay_end"}
                got = [await asyncio.wait_for(sub.recv(), 10) for _ in range(5)]

        assert held, "the live rows were committed while 90's page was open"
        assert [
            item if isinstance(item, streamcast.ReplayEnd) else item[0] for item in got
        ] == [5, 90, streamcast.ReplayEnd(101), 101, 102]

    async def test_an_empty_filtered_replay_is_marked_before_any_live_row(
        self, hundred, serve
    ):
        """A filter that matches nothing still ends its replay, on the wire.

        Nothing is published while the subscriber reads: the mark is the
        frame after the greeting, with the frontier.

        Falsified by dropping the mark's send: the read timed out.
        """
        async with serve(hundred) as uri:
            async with websockets.connect(
                uri + "?offset=1&where=" + quote(json.dumps({"k": 7})),
                subprotocols=[CONTROL],  # ty: ignore[invalid-argument-type]
            ) as ws:
                assert ws.subprotocol == CONTROL
                greeted = json.loads(await ws.recv())
                assert greeted["control"] == ["replay_end"]
                after = await asyncio.wait_for(ws.recv(), 10)

        assert after == '{"control":"replay_end","end_offset":101}'

    @pytest.mark.parametrize(
        ("query", "end"), [("", 101), ("?offset=101", 101)], ids=["live", "frontier"]
    )
    async def test_a_live_only_subscribe_is_marked_with_end_offset(
        self, hundred, serve, query, end
    ):
        """No replay, or an empty one at the frontier: the mark follows the
        greeting directly, with the greeting's `end_offset`.

        Falsified by sending the mark only when there is a replay
        (`if mark is not None and replay is not None`): the live-only
        subscribe timed out waiting for it.
        """
        async with serve(hundred) as uri:
            async with websockets.connect(
                uri + query,
                subprotocols=[CONTROL],  # ty: ignore[invalid-argument-type]
            ) as ws:
                greeted = json.loads(await ws.recv())
                after = json.loads(await asyncio.wait_for(ws.recv(), 10))

        assert greeted["end_offset"] == end
        assert after == {"control": "replay_end", "end_offset": end}

    async def test_resuming_at_the_frontier_is_marked_with_the_frontier(
        self, hundred, serve
    ):
        """The client's view of `?offset=frontier`: a `ReplayEnd` at the
        frontier first, leaving `offset` alone, then the next live row.

        Falsified by building the mark from `frontier - 1`: the client
        refused it as disagreeing with the greeting (`ProtocolError`).
        """
        async with serve(hundred) as uri:
            async with streamcast.connect(
                uri, offset=101, control={"replay_end"}
            ) as sub:
                first = await asyncio.wait_for(sub.recv(), 10)
                assert sub.offset is None
                await hundred.send(row(101))
                second = await asyncio.wait_for(sub.recv(), 10)

        assert first == streamcast.ReplayEnd(101)
        assert not isinstance(second, streamcast.ReplayEnd)
        assert second[0] == 101
        assert sub.offset == 101

    async def test_a_stream_with_no_log_is_marked_null(self, serve):
        """No log, no offsets: the mark carries `null`, as the greeting does.

        Falsified by skipping the mark when the frontier is None: the read
        timed out.
        """
        stream = streamcast.StreamHandle("ephemeral")
        try:
            async with serve(stream) as uri:
                async with streamcast.connect(uri, control={"replay_end"}) as sub:
                    item = await asyncio.wait_for(sub.recv(), 10)
        finally:
            await stream.aclose()

        assert item == streamcast.ReplayEnd(None)

    async def test_a_floor_raised_mid_replay_refuses_without_a_mark(
        self, tmp_path, monkeypatch
    ):
        """A replay refused partway sends its prefix and no mark.

        Offsets 1-60 sealed into small files and published, 61-80 buffered.
        The sealed files are truncated from the hook that ends the third
        page, as `test_replay_pages` does: the replay stops with 4416
        `evicted`, and nothing on the connection says it ended.

        Falsified by sending the mark from a `finally` around the replay
        loop: it went out before the refusal.
        """
        handle = litelink.new(
            tmp_path,
            "floor",
            schema=_log.with_system(to_arrow(SCHEMA)),
            config=litelink.LogConfig(
                target_seal_size=2 * 1024, compact_min_files=1_000
            ),
        )
        with handle:
            handle.extend([{**row(n), _log.STAMP: n} for n in range(1, 61)])
            while handle.seal(flush=True) is not None:
                pass

            handle.extend([{**row(n), _log.STAMP: n} for n in range(61, 81)])
            handle.publish(flush=True)
            monkeypatch.setattr(_log, "REPLAY_PAGE_BYTES", 150)
            close = _log.Measured.close
            closed = 0

            def truncating(self):
                nonlocal closed
                close(self)
                closed += 1
                if closed == 3:
                    handle.truncate(below=61)

            monkeypatch.setattr(_log.Measured, "close", truncating)
            stream = streamcast.StreamHandle("floor", log=handle)
            peer = _Recorder()
            try:
                with pytest.raises(streamcast.NotReplayable) as raised:
                    await stream.serve_subscriber(peer, 1, control=True)
            finally:
                await stream.aclose()

        assert closed > 3, "the truncation landed between pages"
        assert raised.value.why == "evicted"
        greeted, *frames = peer.sent
        assert json.loads(greeted)["control"] == ["replay_end"]
        assert frames, "rows were sent before the floor moved"
        offsets = [decode(sent)[0] for sent in frames]
        assert offsets == list(range(1, len(offsets) + 1)), "only rows, no mark"


class TestWhoIsSentIt:
    async def test_a_subscriber_that_did_not_offer_gets_todays_bytes(
        self, hundred, serve
    ):
        """No offer, or an offer of some other token: nothing is selected,
        and the greeting and every frame are byte for byte one another's and
        free of any control.

        Falsified by selecting the token for every subscribe
        (`control = action == "data.read"`): the greeting gained `control`
        and an object frame arrived.
        """
        async with serve(hundred) as uri, AsyncExitStack() as stack:
            sockets = [
                await stack.enter_async_context(
                    websockets.connect(
                        uri + "?offset=99",
                        subprotocols=offered,  # ty: ignore[invalid-argument-type]
                    )
                )
                for offered in (None, ["other.protocol.1"])
            ]
            assert [ws.subprotocol for ws in sockets] == [None, None]
            seen = [[await ws.recv() for _ in range(3)] for ws in sockets]
            await hundred.send(row(101))
            for ws, frames in zip(sockets, seen, strict=True):
                frames.append(await asyncio.wait_for(ws.recv(), 10))

        plain, other = seen
        assert plain == other
        greeted = json.loads(plain[0])
        assert "control" not in greeted
        assert set(greeted) == {
            "streamcast",
            "stream",
            "end_offset",
            "replay",
            "durable",
            "group_commit",
            "schema",
            "metadata",
            "metadata_hint",
            "stream_id",
            "where",
        }
        assert [decode(f)[0] for f in plain[1:]] == [99, 100, 101]

    async def test_publish_never_selects_the_control_token(self, hundred, serve):
        """A publisher is sent nothing after its greeting, so it has nothing
        to opt into: the token is not selected and its greeting lists nothing.

        Falsified by selecting the token whatever the action
        (`control = CONTROL_SUBPROTOCOL in ...`): the publisher's handshake
        selected it.
        """
        async with serve(hundred) as uri:
            async with websockets.connect(
                uri + "?publish",
                subprotocols=[CONTROL],  # ty: ignore[invalid-argument-type]
            ) as ws:
                greeted = json.loads(await ws.recv())
                assert ws.subprotocol is None

        assert "control" not in greeted
