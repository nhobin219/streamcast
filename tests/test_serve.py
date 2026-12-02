"""End to end: a server on a port, subscribers on the other end of it.

Live fan-out, routing, the greeting, and the `websockets` compatibility the
API claims. Replay and resume are `test_resume.py`; refusals are
`test_refusals.py`.
"""

from __future__ import annotations

import asyncio
import json

import pytest
import streamcast_client._protocol
import websockets

import streamcast
from tests.conftest import trade
from tests.hosting import serve_streams


async def drain(subscription, count):
    """The next `count` messages, as `(offset, ts, message)` triples."""
    return [await subscription.recv() for _ in range(count)]


class TestLiveFanOut:
    async def test_every_subscriber_gets_the_same_bytes_in_the_same_order(
        self, serve, log
    ):
        # The sentence the library exists for. Six consumers on one box, one
        # upstream connection, and no way for two of them to disagree.
        stream = streamcast.StreamHandle("trades", log=log)
        async with serve(stream) as uri:
            subs = [await streamcast.connect(uri) for _ in range(6)]
            try:
                for i in range(20):
                    await stream.send(trade(i))

                received = [await drain(sub, 20) for sub in subs]

            finally:
                await asyncio.gather(*(sub.close() for sub in subs))

        # Identical bytes to everyone (I6): same offsets, same rows, same
        # order, with no per-consumer view anywhere in the path.
        first = received[0]
        assert [offset for offset, _ts, _row in first] == list(range(1, 21))
        # `log` predates the stamp column, so nothing it carries has one.
        assert all(ts is None for _o, ts, _row in first)
        assert [row["price"] for _o, _ts, row in first] == [
            85_565.0 + i for i in range(20)
        ]
        for one in received[1:]:
            assert one == first

    async def test_a_subscriber_joins_at_the_frontier_and_misses_what_came_before(
        self, serve, log
    ):
        stream = streamcast.StreamHandle("trades", log=log)
        async with serve(stream) as uri:
            await stream.send(trade(0))
            async with streamcast.connect(uri) as sub:
                assert sub.info.end_offset == 2
                assert sub.info.replay is None
                await stream.send(trade(1))
                offset, ts, row = await sub.recv()
                assert offset == 2
                assert ts is None  # `log` is unstamped
                assert row["price"] == 85_566.0

    async def test_a_row_arrives_as_the_row_that_was_sent(self, serve, log):
        stream = streamcast.StreamHandle("trades", log=log)
        async with serve(stream) as uri, streamcast.connect(uri) as sub:
            await stream.send(trade(4))
            offset, ts, row = await sub.recv()
            assert offset == 1
            assert ts is None  # `log` is unstamped
            # EXACTLY the row that was published — no offset key, nothing
            # injected — so a subscriber can forward or store it whole.
            assert row == trade(4)

    async def test_send_many_arrives_as_separate_messages(self, serve, log):
        # Batching is the server's durability decision. Making it visible on
        # the wire would make every subscriber's parser depend on how the
        # publisher happened to poll.
        stream = streamcast.StreamHandle("trades", log=log)
        async with serve(stream) as uri, streamcast.connect(uri) as sub:
            await stream.send_many([trade(i) for i in range(3)])
            got = await drain(sub, 3)
            assert [o for o, _ts, _ in got] == [1, 2, 3]
            assert [r["side"] for _, _ts, r in got] == [0, 1, 0]

    async def test_the_subscriber_count_tracks_attach_and_detach(self, serve, log):
        stream = streamcast.StreamHandle("trades", log=log)
        async with serve(stream) as uri:
            assert stream.subscribers == 0
            async with streamcast.connect(uri) as sub:
                await stream.send(trade(0))
                await sub.recv()
                assert stream.subscribers == 1

            # The detach happens in the server's handler, which unwinds when
            # the peer closes — a beat after `close()` returns here.
            for _ in range(100):
                if stream.subscribers == 0:
                    break

                await asyncio.sleep(0.01)

            assert stream.subscribers == 0


class TestRouting:
    async def test_one_port_serves_many_streams(self, serve):
        # The multiplexing this library is named for: one process holding N
        # upstream subscriptions, every consumer reading whichever it wants.
        trades = streamcast.StreamHandle("trades")
        quotes = streamcast.StreamHandle("quotes")
        async with serve(trades, quotes) as uri:
            base = uri.rsplit("/", 1)[0]
            async with (
                streamcast.connect(f"{base}/trades") as t,
                streamcast.connect(f"{base}/quotes") as q,
            ):
                await trades.send(trade(1))
                await quotes.send(trade(2))
                assert (await t.recv())[2]["price"] == 85_566.0
                assert (await q.recv())[2]["price"] == 85_567.0

    async def test_an_unnamed_stream_is_served_at_the_root(self, serve):
        stream = streamcast.StreamHandle()
        async with serve(stream) as uri:
            assert uri.endswith("/")
            async with streamcast.connect(uri) as sub:
                assert sub.info.stream == ""
                await stream.send(trade(0))
                # Live-only: nothing assigned an offset, so None arrives.
                assert (await sub.recv())[0] is None

    def test_two_streams_with_one_name_are_refused(self):
        # No correct resolution exists: whichever loses is unreachable, and
        # the subscriber that wanted it gets somebody else's messages — which
        # looks like working software.
        with pytest.raises(ValueError, match="both named"):
            serve_streams(
                [streamcast.StreamHandle("trades"), streamcast.StreamHandle("trades")]
            )

    def test_serving_nothing_is_refused(self):
        with pytest.raises(ValueError, match="needs streams"):
            serve_streams([])


class TestWebsocketsCompatibility:
    async def test_connect_works_as_an_await_and_as_a_context_manager(self, serve, log):
        stream = streamcast.StreamHandle("trades", log=log)
        async with serve(stream) as uri:
            sub = await streamcast.connect(uri)
            try:
                await stream.send(trade(0))
                assert (await sub.recv())[0] == 1
            finally:
                await sub.close()

            async with streamcast.connect(uri) as sub:
                await stream.send(trade(1))
                assert (await sub.recv())[0] == 2

    async def test_keywords_reach_websockets(self, serve, log):
        # The claim the README makes: the broker and `connect` pass everything
        # through. `compression` is the one with a different default, so it is
        # the one worth proving still reaches the other side.
        stream = streamcast.StreamHandle("trades", log=log)
        async with serve(stream, compression="deflate") as uri:
            async with streamcast.connect(uri, compression="deflate") as sub:
                await stream.send(trade(0))
                assert (await sub.recv())[0] == 1

    async def test_a_plain_websocket_client_can_subscribe(self, serve, log):
        # The affordance the URL-shaped subscribe exists for. Nothing from
        # streamcast on this side: a greeting it can read, then frames whose
        # layout is documented.
        stream = streamcast.StreamHandle("trades", log=log)
        async with serve(stream) as uri, websockets.connect(uri) as raw:
            info = json.loads(await raw.recv())
            assert info["streamcast"] == streamcast_client._protocol.VERSION
            assert info["stream"] == "trades"
            # Enough to read the stream's history without this server: the
            # hint naming its metadata, a plain copy for clients from before
            # the hint (#135), and the id that says it is this stream's.
            assert info["metadata_hint"].endswith("/trades.metadata/version-hint.text")
            assert info["metadata"].endswith("/trades.metadata.json")
            assert isinstance(info["stream_id"], str)

            # And every frame after it is a readable JSON row. No header to
            # slice, no payload kind, no library needed on this side.
            await stream.send(trade(0))
            offset, ts, row = json.loads(await raw.recv())
            assert offset == 1
            assert ts is None  # `log` is unstamped
            assert row == trade(0)

    async def test_the_subscription_exposes_the_connection_it_does_not_wrap(
        self, serve, log
    ):
        stream = streamcast.StreamHandle("trades", log=log)
        async with serve(stream) as uri, streamcast.connect(uri) as sub:
            pong = await sub.connection.ping()
            await asyncio.wait_for(pong, timeout=5)

    async def test_iteration_stops_cleanly_when_the_server_goes_away(self, serve, log):
        stream = streamcast.StreamHandle("trades", log=log)
        async with serve(stream) as uri:
            async with streamcast.connect(uri) as sub:
                await stream.send(trade(0))
                await stream.send(trade(1))
                await asyncio.sleep(0.05)
                await stream.aclose()

                # Everything already delivered still arrives; the loop then
                # ends rather than raising, because 1001 is a server finishing
                # with this connection on purpose.
                assert [offset async for offset, _ts, _row in sub] == [1, 2]


class TestLeaks:
    async def test_a_disconnect_from_a_quiet_stream_leaks_nothing(self, serve, log):
        """The regression this suite was written to catch.

        A subscriber that walks away is noticed by `send` raising — but only
        if there is something to send. On a quiet stream the server's pump
        parks in `queue.get()` and nothing wakes it, so before `Subscriber.run`
        raced it against the connection's closed future, every disconnect left
        a task alive for ever and a `Subscriber` in the fan-out set. Nothing
        about it is visible until the box runs out of something.

        Deliberately NO message is sent, because sending one hides the bug.
        """
        stream = streamcast.StreamHandle("trades", log=log)
        async with serve(stream) as uri:
            before = len(asyncio.all_tasks())
            for _ in range(25):
                async with streamcast.connect(uri):
                    pass

            for _ in range(200):
                if stream.subscribers == 0:
                    break

                await asyncio.sleep(0.01)

            assert stream.subscribers == 0
            # Handler tasks too, not just the bookkeeping. A count that
            # returns to zero while 25 coroutines stay parked is the half-fix.
            await asyncio.sleep(0.05)
            assert len(asyncio.all_tasks()) <= before + 2


async def test_closing_mid_replay_completes_the_handshake(serve, log):
    """Walking away with frames still in flight must not hang.

    **`websockets` applies flow control at `max_queue` (16).** Once that many
    unread messages are buffered the client stops reading the socket — and
    the server's Close echo is just another frame on that socket, so it is
    never consumed. `close()` then waits out `close_timeout` (10s) and gives
    up. Measured before the fix: 10.01s on every close that left more than 16
    frames unread, which is any consumer killed mid-replay, any `break` out
    of the loop, and any `async with` exited early. It looked like a hang.

    **Asserted on the close CODE, not on a stopwatch.** 1000 means the
    handshake completed; 1006 is `websockets` giving up and dropping the TCP
    connection, which is exactly what the timeout produces. That makes this a
    statement about what happened rather than about how fast this machine is
    — the same test on a loaded box gives the same answer.
    """
    stream = streamcast.StreamHandle("trades", log=log)
    async with serve(stream) as uri:
        # Comfortably past `max_queue`, so the reader is certainly paused.
        await stream.send_many([trade(i) for i in range(50)])

        sub = await streamcast.connect(uri, offset=0, close_timeout=2)
        await sub.recv()  # one of fifty, then walk away
        await sub.close()

        assert sub.connection.close_code == 1000, (
            "the close handshake did not complete; 1006 means `websockets` "
            "timed out and dropped the connection"
        )


async def test_a_subscription_has_no_send(serve, log):
    # Not a `send` that raises. The type simply does not carry one, which is
    # the same reason litelink's read handles have no `append`.
    stream = streamcast.StreamHandle("trades", log=log)
    async with serve(stream) as uri, streamcast.connect(uri) as sub:
        assert not hasattr(sub, "send")
