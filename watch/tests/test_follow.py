"""The follower against a real broker in this process, on loopback.

Each test stops and starts the broker on the same port, which is what a
broker restart or a recreated stream looks like from the follower's side.
The waits are bounded (`until`) and only wait: the order of events is forced
by the test, which publishes and restarts only once the follower has reached
the state it needs.
"""

from __future__ import annotations

import asyncio
import contextlib
from typing import TYPE_CHECKING

from streamcast_watch import names
from streamcast_watch.alerter import Alerter
from streamcast_watch.config import Settings
from streamcast_watch.follow import Follower
from streamcast_watch.notify import Notice
from streamcast_watch.rules import Match, Stale
from streamcast_watch.window import Window
from watch_support import free_port, heartbeat, open_stream, until

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

FAST = Settings(backoff_min=0.01, backoff_max=0.05)


def window(started: float = 0.0) -> Window:
    return Window(
        keep=lambda series: series.name == names.HEARTBEAT,
        horizon=3600.0,
        max_points=10_000,
        started=started,
    )


def values(w: Window) -> list[float | None]:
    return [p.value for p in w.points(lambda _s: True)]


@contextlib.asynccontextmanager
async def following(follower: Follower) -> AsyncIterator[Follower]:
    task = asyncio.create_task(follower.run())
    try:
        yield follower
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


def follower(
    uri: str, w: Window, settings: Settings = FAST, **kwargs: object
) -> Follower:
    return Follower(uri, w, [names.HEARTBEAT], settings, **kwargs)  # ty: ignore[invalid-argument-type]


async def test_replay_bounded_by_replay_rows(broker, tmp_path):
    stream = await broker.start(tmp_path)
    await stream.send_many([heartbeat(n) for n in range(1, 101)])
    # A row the filter excludes, on the broker: it never reaches the window.
    await stream.send({**heartbeat(0), "name": names.SERVING})

    w = window()
    f = follower(
        broker.uri, w, Settings(replay_rows=11, backoff_min=0.01, backoff_max=0.05)
    )
    async with following(f):
        await until(lambda: f.live)
        # Offsets 91..101 were asked for; 101 is the serving row.
        assert values(w) == list(range(91, 101))
        assert f.last_offset == 100
        assert f.resume_at == 102  # the broker's replay-end mark, past the filtered row

        await stream.send(heartbeat(102))
        await until(lambda: len(w) == 11)

    assert values(w)[-1] == 102


async def test_resume_after_drop_no_gap_no_duplicate(broker, tmp_path):
    stream = await broker.start(tmp_path)
    await stream.send_many([heartbeat(n) for n in range(1, 6)])

    w = window()
    f = follower(broker.uri, w)
    async with following(f):
        await until(lambda: len(w) == 5 and f.live)
        # A live row last, so the resume point comes from a row rather than
        # from the replay's end mark.
        await stream.send(heartbeat(6))
        await until(lambda: len(w) >= 6)
        assert f.resume_at == 7

        await broker.stop()
        await until(lambda: not f.connected)
        # Published while the follower cannot see the broker.
        offline = open_stream(tmp_path)
        await offline.send_many([heartbeat(n) for n in range(7, 11)])
        await offline.aclose()

        stream = await broker.start(tmp_path)
        await until(lambda: len(w) >= 10 and f.live)
        await stream.send_many([heartbeat(11), heartbeat(12)])
        await until(lambda: f.last_offset == 12)

    assert values(w) == list(range(1, 13))


async def test_unreachable_broker_reads_stale():
    """Nothing listens: the follower never connects, delivers nothing, and
    the stale rule fires `after` its period from the alerter's start."""
    started = 1_800_000_000.0
    w = window(started)
    tries: list[float] = []

    async def sleep(_delay: float) -> None:
        tries.append(_delay)
        if len(tries) >= 3:
            raise asyncio.CancelledError

        await asyncio.sleep(0)

    f = follower(f"ws://127.0.0.1:{free_port()}/metrics", w, sleep=sleep)
    task = asyncio.create_task(f.run())
    with contextlib.suppress(asyncio.CancelledError):
        await task

    assert len(tries) == 3
    assert not f.connected
    assert len(w) == 0

    sent: list[Notice] = []

    class Recording:
        async def send(self, notice: Notice) -> None:
            sent.append(notice)

    class Silent:
        async def beat(self, now: float) -> None:
            pass

    rule = Stale(
        name="Silent",
        stream="metrics",
        match=Match(name=names.HEARTBEAT, service=names.PUBLISHER),
        after=180.0,
    )
    alerter = Alerter(
        [rule], {"metrics": w}, {"metrics": f}, Recording(), Silent(), FAST
    )
    await alerter.tick(started + 179)
    assert sent == []
    await alerter.tick(started + 180)
    assert [n.subject for n in sent] == ["[ALARM] Silent"]
    assert "NOT connected" in sent[0].body
    assert "no row received" in sent[0].body


async def test_ahead_reseeds(broker, tmp_path):
    """The stream is recreated, its offsets restart: the resume is refused
    as `ahead`, and the follower replays the new stream's bounded window."""
    first, second = tmp_path / "first", tmp_path / "second"
    stream = await broker.start(first)
    await stream.send_many([heartbeat(n) for n in range(1, 21)])

    w = window()
    f = follower(broker.uri, w)
    async with following(f):
        await until(lambda: len(w) == 20 and f.live)
        assert f.resume_at == 21

        await broker.stop()
        recreated = open_stream(second)
        await recreated.send_many([heartbeat(n) for n in range(101, 104)])
        await recreated.aclose()
        await broker.start(second)

        await until(lambda: len(w) == 23)
        await until(lambda: f.live)

    assert values(w)[-3:] == [101, 102, 103]
    assert f.last_offset == 3
    assert f.resume_at == 4
