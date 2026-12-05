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
import logging
import time
from typing import TYPE_CHECKING

import pytest
from streamcast_client._protocol import control_frame, encode, refusal
from streamcast_watch import names
from streamcast_watch.alerter import Alerter
from streamcast_watch.config import Settings
from streamcast_watch.follow import Follower
from streamcast_watch.notify import Notice
from streamcast_watch.rules import Match, Stale
from watch_support import (
    Recorded,
    Script,
    ScriptedBroker,
    free_port,
    heartbeat,
    open_stream,
    until,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

FAST = Settings(backoff_min=0.01, backoff_max=0.05)


def window(started: float = 0.0, rules: tuple[Stale, ...] = ()) -> Recorded:
    return Recorded(rules, started=started)


def values(w: Recorded) -> list[object]:
    """Every heartbeat the follower delivered, in the order it did."""
    return w.values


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
    uri: str, w: Recorded, settings: Settings = FAST, **kwargs: object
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
        await until(lambda: len(w.values) == 11)

    assert values(w)[-1] == 102
    assert w.epochs == [True], "seeded above EARLIEST: rows below it exist"


async def test_resume_after_drop_no_gap_no_duplicate(broker, tmp_path):
    """Also: `Window.replayed` is set at the replay's end and stays set
    through the drop. Falsified by clearing it with `live` on a drop."""
    stream = await broker.start(tmp_path)
    await stream.send_many([heartbeat(n) for n in range(1, 6)])

    w = window()
    f = follower(broker.uri, w)
    async with following(f):
        await until(lambda: len(w.values) == 5 and f.live)
        # A live row last, so the resume point comes from a row rather than
        # from the replay's end mark.
        await stream.send(heartbeat(6))
        await until(lambda: len(w.values) >= 6)
        assert f.resume_at == 7

        assert w.replayed
        await broker.stop()
        await until(lambda: not f.connected)
        # The replay ended once; a drop does not undo that (`Alerter` reads it).
        assert not f.live
        assert w.replayed
        # Published while the follower cannot see the broker.
        offline = open_stream(tmp_path)
        await offline.send_many([heartbeat(n) for n in range(7, 11)])
        await offline.aclose()

        stream = await broker.start(tmp_path)
        await until(lambda: len(w.values) >= 10 and f.live)
        await stream.send_many([heartbeat(11), heartbeat(12)])
        await until(lambda: f.last_offset == 12)

    assert values(w) == list(range(1, 13))
    assert w.epochs == [False], "a resume after a drop keeps the epoch"


async def test_unreachable_broker_reads_stale():
    """Nothing listens: the follower never connects, delivers nothing, and
    the stale rule fires `after` its period from the alerter's start."""
    started = 1_800_000_000.0
    rule = Stale(
        name="Silent",
        stream="metrics",
        match=Match(name=names.HEARTBEAT, service=names.PUBLISHER),
        after=180.0,
    )
    w = window(started, (rule,))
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
    assert len(w.values) == 0

    sent: list[Notice] = []

    class Recording:
        async def send(self, notice: Notice) -> None:
            sent.append(notice)

    class Silent:
        async def beat(self, now: float) -> None:
            pass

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
        await until(lambda: len(w.values) == 20 and f.live)
        assert f.resume_at == 21

        await broker.stop()
        recreated = open_stream(second)
        await recreated.send_many([heartbeat(n) for n in range(101, 104)])
        await recreated.aclose()
        await broker.start(second)

        await until(lambda: len(w.values) == 23)
        await until(lambda: f.live)

    assert values(w)[-3:] == [101, 102, 103]
    assert f.last_offset == 3
    assert f.resume_at == 4
    # The refused resume re-seeded, and the window was told: a new epoch.
    assert w.epochs == [False, False]


# -- the resume point, against the real client and a broker faked at the wire ----


async def no_wait(_delay: float) -> None:
    await asyncio.sleep(0)


def excluded(n: int) -> dict[str, object]:
    """A row the follower's filter leaves on the broker."""
    return {**heartbeat(n), "name": names.SERVING}


MOMENTS = ("before_greeting", "before_first_row", "mid_replay", "end_of_replay")


@pytest.mark.parametrize("mark", [True, False], ids=["mark", "no-mark"])
@pytest.mark.parametrize("moment", MOMENTS)
async def test_a_drop_at_any_moment_skips_and_repeats_nothing(moment, mark):
    """One drop, at each moment a subscription can end, from a broker that
    sends the replay-end mark and from one older than it. While the follower
    is away a heartbeat (42) and five rows its filter excludes are
    published, so the frontier moves past the seed by more than
    `replay_rows`: a follower that probes again and seeds at the new
    frontier skips 1, 3, 4 and 42. It must deliver every heartbeat once.

    Falsified three ways. Not saving the seed as the resume point (the
    review's defect): before_greeting and before_first_row, with and
    without the mark, delivered [99]. Not moving the resume point on a
    delivered row: all eight failed, mid_replay repeating row 1. Never
    marking a broker without the mark live: the four no-mark cases
    failed."""
    broker = ScriptedBroker(mark=mark)
    for row in (heartbeat(1), excluded(2), heartbeat(3), heartbeat(4), excluded(5)):
        broker.publish(row)

    broker.drops = [moment]
    broker.while_down = [heartbeat(42), *(excluded(n) for n in range(5))]
    broker.live = [heartbeat(99)]

    w = window()
    settings = Settings(replay_rows=5, backoff_min=0.01, backoff_max=0.05)
    async with broker.serving():
        f = follower(broker.uri, w, settings, sleep=no_wait)
        async with following(f):
            # The live row (99, offset 12) delivered, whatever came before it.
            await until(lambda: broker.idle.is_set() and f.last_offset == 12)
            assert f.live

    assert values(w) == [1, 3, 4, 42, 99]
    assert (broker.marks > 0) == mark
    assert broker.probes == 1, "a drop must resume, never seed again"
    assert w.epochs == [True], "a resume says nothing to the window"
    resumed = {
        "before_greeting": 1,
        "before_first_row": 1,
        "mid_replay": 2,
        "end_of_replay": 6 if mark else 5,
    }[moment]
    assert broker.asked == [1, resumed]
    assert f.resume_at == 13


SENTINEL = "ROW_CONTENT_SENTINEL"


def leaks(found: object, seen: set[int] | None = None) -> bool:
    """Whether `found` holds the sentinel anywhere: its text, an exception's
    args, cause, context and notes, and every container and attribute
    reached from them."""
    seen = set() if seen is None else seen
    if id(found) in seen:
        return False

    seen.add(id(found))
    if isinstance(found, bytes | bytearray):
        return SENTINEL.encode() in found

    if isinstance(found, str):
        return SENTINEL in found

    if isinstance(found, BaseException):
        return (
            SENTINEL in str(found)
            or SENTINEL in repr(found)
            or leaks(found.args, seen)
            or leaks(found.__cause__, seen)
            or leaks(found.__context__, seen)
            or leaks(getattr(found, "__notes__", None), seen)
            or leaks(getattr(found, "__dict__", None), seen)
        )

    if isinstance(found, dict):
        return any(leaks(k, seen) or leaks(v, seen) for k, v in found.items())

    if isinstance(found, list | tuple | set | frozenset):
        return any(leaks(item, seen) for item in found)

    return False


async def test_no_log_line_error_or_notice_holds_a_frame(caplog):
    """A peer that sends a frame the client cannot read, a control frame it
    must refuse, a row that is no metric row, a close reason and a refusal,
    each carrying a sentinel. The follower survives each, says which kind of
    failure it was, and no log record (message, args, exception and its
    chain), none of its own state and no notice holds the sentinel.
    Falsified by appending the exception's text to its kind: the truncated
    frame's sentinel reached the log line."""
    broker = ScriptedBroker(mark=True)
    broker.publish(heartbeat(1))
    broker.live = [heartbeat(2)]
    stamp = time.time_ns() // 1000
    broker.scripts = [
        Script(
            greet=False,
            code=4416,
            reason=refusal("not_replayable", why=SENTINEL, offset=1),
        ),
        Script(frames=(f'[1, {stamp}, {{"description":"{SENTINEL}"}}',)),
        Script(frames=(control_frame("replay_end", end_offset=SENTINEL),)),
        Script(
            frames=(
                encode(
                    1,
                    stamp,
                    {**heartbeat(1), "time_unix_nano": SENTINEL},
                    None,
                ),
            )
        ),
        Script(code=1011, reason=SENTINEL),
    ]

    always = Stale(
        name="Silent", stream="metrics", match=Match(name="nothing.here"), after=1.0
    )
    w = window(rules=(always,))
    views: list[str] = []
    bodies: list[str] = []

    class Recording:
        async def send(self, notice: Notice) -> None:
            bodies.append(notice.body)

    class Silent:
        async def beat(self, now: float) -> None:
            pass

    async def after_each_failure(_delay: float) -> None:
        # The interleaving point: a failure handled, before the reconnect.
        now = time.time() + 3600
        views.append(f.describe(now))
        alerter = Alerter(
            [always], {"metrics": w}, {"metrics": f}, Recording(), Silent(), FAST
        )
        await alerter.tick(now)
        await asyncio.sleep(0)

    # INFO for every logger, as `streamcast-watch alert` configures logging.
    with caplog.at_level(logging.INFO):
        async with broker.serving():
            f = follower(broker.uri, w, sleep=after_each_failure)
            async with following(f):
                await until(lambda: broker.idle.is_set() and len(w.values) == 1)

    # Not vacuous: each misbehaviour happened and was named by its kind.
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "replay refused (unrecognised)" in text
    assert "ProtocolError" in text
    assert "not a metric data point" in text
    assert "close code 1011" in text
    assert len(bodies) == len(views) >= 4
    # The unreadable row counts as delivered and is not asked for again.
    assert broker.asked[-1] == 2
    assert values(w) == [2]

    for record in caplog.records:
        assert not leaks(record.getMessage()), record.getMessage()
        assert not leaks(record.args), record.getMessage()
        assert not leaks(record.exc_info), record.getMessage()

    assert not any(leaks(view) for view in views), views
    assert not any(leaks(body) for body in bodies), bodies
    assert not leaks(vars(f)), vars(f)
