"""`watch.alert.announced` across a restart, against the in-process broker.

Two alerters in turn, each with its own window and follower, as two
processes would be: the first delivers a notice and records it on the
stream; the second replays the stream and restores what was announced.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import TYPE_CHECKING, Any

import streamcast_client
from streamcast_watch import names
from streamcast_watch.alerter import Alerter
from streamcast_watch.announce import StreamAnnouncer
from streamcast_watch.config import Settings, build_windows
from streamcast_watch.follow import Follower
from streamcast_watch.notify import Notice
from streamcast_watch.rules import Finding, Match, Rule, Verdict
from streamcast_watch.sink import StreamSink
from streamcast_watch.window import Newest
from watch_support import STREAM, until

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

SETTINGS = Settings(backoff_min=0.01, backoff_max=0.05)


class Switch(Rule):
    """A rule whose verdict the test sets: what is under test here is what
    the alerter remembers, not what makes a rule hold."""

    OPTIONS = frozenset()

    def __init__(self, verdict: Verdict, **shared: Any) -> None:  # noqa: ANN401
        super().__init__(**shared)
        self.verdict = verdict

    def evidence(self, settings):
        return Newest()

    @classmethod
    def options(cls, raw):
        return {}

    def holds(self, window, now):
        return Finding(self.verdict)


class Recording:
    def __init__(self) -> None:
        self.sent: list[Notice] = []

    async def send(self, notice: Notice) -> None:
        self.sent.append(notice)


class Process:
    """One alerter process's parts, over the broker's stream."""

    def __init__(self, uri: str, verdict: Verdict) -> None:
        self.rule = Switch(
            verdict,
            name="Broken",
            stream=STREAM,
            match=Match(names.SERVING),
            keep_firing_for=300.0,
        )
        self.started = time.time()
        self.notices = Recording()
        self.beats = _Beats()
        self.announcer = StreamAnnouncer([self.rule], {STREAM: StreamSink(uri)})
        self.windows = build_windows(
            [self.rule],
            SETTINGS,
            self.started,
            extra={STREAM: [self.announcer.watched(STREAM)]},
        )
        self.follower = Follower(
            uri,
            self.windows[STREAM],
            [names.SERVING, names.ANNOUNCED],
            SETTINGS,
        )
        self.alerter = Alerter(
            [self.rule],
            self.windows,
            {STREAM: self.follower},
            self.notices,
            self.beats,
            SETTINGS,
            announcements=self.announcer,
        )

    @contextlib.asynccontextmanager
    async def following(self) -> AsyncIterator[Process]:
        task = asyncio.create_task(self.follower.run())
        try:
            await until(lambda: self.follower.live)
            yield self
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


class _Beats:
    def __init__(self) -> None:
        self.at: list[float] = []

    async def beat(self, now: float) -> None:
        self.at.append(now)


async def announced(uri: str) -> list[object]:
    """Every announced value on the stream, in offset order."""
    async with streamcast_client.connect(uri) as probe:
        end = probe.info.end_offset

    assert end is not None
    values = []
    async with streamcast_client.connect(
        uri, offset=streamcast_client.EARLIEST, where={"name": [names.ANNOUNCED]}
    ) as sub:
        while True:
            offset, _, row = await sub.recv()
            values.append(row["value_int"])
            if offset is not None and offset >= end - 1:
                return values


async def fire_and_record(uri: str) -> None:
    """The first process: the rule holds, its ALARM is delivered, and the
    announcement reaches the stream."""
    first = Process(uri, Verdict.BREACH)
    async with first.following():
        await first.alerter.tick(time.time())
        assert [n.subject for n in first.notices.sent] == ["[ALARM] Broken"]
        await first.announcer.publish()


async def test_restart_does_not_resend_an_announced_alarm(broker, tmp_path):
    """The rule still holds after the restart: the second process restores
    FIRING from the replay and sends nothing, through many evaluations.
    Falsified by not restoring (`Alerter._restore` marks nothing FIRING):
    the second process sends a second ALARM."""
    await broker.start(tmp_path)
    await fire_and_record(broker.uri)
    assert await announced(broker.uri) == [1]

    second = Process(broker.uri, Verdict.BREACH)
    async with second.following():
        now = time.time()
        for tick in range(20):
            await second.alerter.tick(now + 15 * tick)

        assert second.notices.sent == []
        assert second.alerter.firing("Broken")
        await second.announcer.publish()

    assert await announced(broker.uri) == [1, 1]


async def test_restart_sends_ok_for_an_alarm_that_cleared(broker, tmp_path):
    """The rule cleared while no alerter ran: the second process restores
    FIRING, reads OK for `keep_firing_for`, and sends one OK, which it then
    records. Falsified the same way: without the restore it sends nothing,
    and the person is never told the alarm cleared."""
    await broker.start(tmp_path)
    await fire_and_record(broker.uri)

    second = Process(broker.uri, Verdict.OK)
    async with second.following():
        now = time.time()
        await second.alerter.tick(now)
        await second.alerter.tick(now + 299)
        assert second.notices.sent == []
        await second.alerter.tick(now + 300)
        assert [n.subject for n in second.notices.sent] == ["[OK] Broken"]
        await second.announcer.publish()

    assert await announced(broker.uri) == [1, 0]


async def test_nothing_is_evaluated_or_announced_before_the_replay(broker, tmp_path):
    """Before the follower has replayed, the rule is not evaluated, so a rule
    that holds sends no ALARM it may already have sent, the announcer
    publishes nothing that could overwrite the replayed state, and the
    liveness beat, which says rules are being evaluated, is not sent. After
    `restore_within` with no replay, it is evaluated anyway: at least once.
    Falsified by evaluating before the replay is over, and separately by
    beating after every tick."""
    await broker.start(tmp_path)
    await fire_and_record(broker.uri)

    second = Process(broker.uri, Verdict.BREACH)
    await second.alerter.tick(second.started + 1)  # nothing followed yet
    await second.announcer.publish()
    assert second.notices.sent == []
    assert not second.alerter.restored(STREAM)
    assert second.beats.at == []
    assert second.alerter.last_tick == second.started + 1, "the loop itself runs"
    assert await announced(broker.uri) == [1]

    await second.alerter.tick(second.started + SETTINGS.restore_within)
    assert [n.subject for n in second.notices.sent] == ["[ALARM] Broken"]
    assert second.beats.at == [second.started + SETTINGS.restore_within]
