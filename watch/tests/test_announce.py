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
from streamcast_watch.config import RulesFile, Settings, build_rules, build_windows
from streamcast_watch.follow import Follower
from streamcast_watch.notify import Notice, NotifyFailed
from streamcast_watch.rules import Finding, Match, Rule, Stale, Threshold, Verdict
from streamcast_watch.sink import StreamSink
from streamcast_watch.window import Newest, Point, Series
from watch_support import STREAM, until

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping, Sequence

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


# -- a restart whose replay is slow, or never ends ---------------------------------
#
# Driven without a broker: the window is fed the previous process's announced
# row by hand, and `Window.replayed` is set where the follower would set it,
# so each test names the order in which the replay and the evaluations meet.

T0 = 1_800_000_000.0
BEAT = Series(names.HEARTBEAT, names.PUBLISHER, ())


class Batches:
    """A sink that keeps what the announcer published, batch by batch."""

    def __init__(self) -> None:
        self.sent: list[dict[str, int]] = []

    async def send(self, rows: Sequence[Mapping[str, object]]) -> None:
        batch: dict[str, int] = {}
        for row in rows:
            attributes, value = row["attributes"], row["value_int"]
            assert isinstance(attributes, dict) and isinstance(value, int)
            batch[attributes[names.RULE]["string_value"]] = value

        self.sent.append(batch)


class Refusing(Recording):
    """Refuses the first `failures` sends, then delivers."""

    def __init__(self, failures: int) -> None:
        super().__init__()
        self.failures = failures

    async def send(self, notice: Notice) -> None:
        if self.failures:
            self.failures -= 1
            raise NotifyFailed("HTTP 503")

        await super().send(notice)


class Restarted:
    """One alerter process started at T0, its announcer publishing to a
    recording sink, its window fed by the test."""

    def __init__(
        self,
        rule: Rule,
        notices: Recording | None = None,
        settings: Settings = SETTINGS,
    ) -> None:
        self.rule = rule
        self.notices = notices or Recording()
        self.beats = _Beats()
        self.sink = Batches()
        self.announcer = StreamAnnouncer([rule], {STREAM: self.sink})
        self.windows = build_windows(
            [rule],
            settings,
            T0,
            extra={STREAM: [self.announcer.watched(STREAM)]},
        )
        self.window = self.windows[STREAM]
        self.alerter = Alerter(
            [rule],
            self.windows,
            {},
            self.notices,
            self.beats,
            settings,
            announcements=self.announcer,
        )

    def replay(self, *, firing: bool, at: float = T0 - 30) -> None:
        """The previous process's announced row arrives, then the replay ends."""
        series = Series(names.ANNOUNCED, names.ALERTER, ((names.RULE, self.rule.name),))
        self.window.add(Point(at, at, series, int(firing)), at)
        # As the follower's `_caught_up` does, at the broker's mark.
        self.window.replayed = True
        self.window.live = True

    def subjects(self) -> list[str]:
        return [n.subject for n in self.notices.sent]


def silent(**shared: Any) -> Stale:  # noqa: ANN401
    return Stale(
        name="Silent",
        stream=STREAM,
        match=Match(name=names.HEARTBEAT, service=names.PUBLISHER),
        after=180.0,
        **shared,
    )


def switch(verdict: Verdict) -> Switch:
    return Switch(verdict, name="Broken", stream=STREAM, match=Match(names.SERVING))


async def test_a_late_replay_still_sends_the_ok_it_owes():
    """The review's reproduction (finding 2): a real `Stale`, the replay
    unfinished at `restore_within`, so the rule is evaluated in fallback.
    The announcer publishes nothing then, so it cannot write a 0 over the
    previous process's 1. The 1 arrives and the replay ends; heartbeats
    arrive on every tick. The rule is reconciled to FIRING, publishes 1,
    and sends its OK `keep_firing_for` after the first heartbeat, then
    publishes 0.
    Falsified by publishing before the replay ends (a 0 is published at
    60 s), and by never reconciling a late replay (no OK through 661 s)."""
    p = Restarted(silent())
    await p.alerter.tick(T0 + SETTINGS.restore_within)
    await p.announcer.publish()
    assert p.sink.sent == []
    assert not p.alerter.restored(STREAM)

    p.replay(firing=True)
    now = T0 + 75
    await p.alerter.tick(now)
    assert p.alerter.restored(STREAM)
    assert p.alerter.firing("Silent")
    await p.announcer.publish()
    assert p.sink.sent == [{"Silent": 1}]

    now += 15
    while now <= T0 + 661:
        p.window.add(Point(now, now, BEAT, 1), now)
        await p.alerter.tick(now)
        now += 15

    assert p.subjects() == ["[OK] Silent"]
    assert p.notices.sent[0].at == T0 + 90 + p.rule.keep_firing_for
    await p.announcer.publish()
    assert p.sink.sent[-1] == {"Silent": 0}


async def test_a_late_replay_withdraws_an_alarm_not_yet_sent():
    """The review's other order: a breach evaluated in fallback queues an
    ALARM, which the notifier refuses; then the previous process's ALARM
    arrives with the replay's end. The queued ALARM would be a second one,
    so it is withdrawn: nothing is ever sent, the rule stays FIRING, and
    the announced state stays 1. Falsified by not withdrawing it (the
    ALARM goes out on its retry)."""
    p = Restarted(switch(Verdict.BREACH), Refusing(1))
    await p.alerter.tick(T0 + SETTINGS.restore_within)
    assert [n.subject for n in p.alerter.pending] == ["[ALARM] Broken"]
    assert p.subjects() == []

    p.replay(firing=True)
    for tick in range(1, 41):
        await p.alerter.tick(T0 + SETTINGS.restore_within + 15 * tick)

    assert p.subjects() == []
    assert p.alerter.pending == []
    assert p.alerter.firing("Broken")
    await p.announcer.publish()
    assert p.sink.sent == [{"Broken": 1}]


async def test_an_alarm_sent_in_fallback_is_the_one_duplicate():
    """The accepted at-least-once case: the fallback's ALARM was delivered
    before the replay ended, so the person has two. Nothing more is sent
    for it, nothing is published until the replay ends, and then what is
    published is this process's own 1. Falsified by publishing in fallback
    (a batch before the replay ends)."""
    p = Restarted(switch(Verdict.BREACH))
    await p.alerter.tick(T0 + SETTINGS.restore_within)
    assert p.subjects() == ["[ALARM] Broken"]
    await p.announcer.publish()
    assert p.sink.sent == []

    p.replay(firing=True)
    for tick in range(1, 41):
        await p.alerter.tick(T0 + SETTINGS.restore_within + 15 * tick)

    assert p.subjects() == ["[ALARM] Broken"]
    await p.announcer.publish()
    assert p.sink.sent == [{"Broken": 1}]


async def test_a_replay_that_never_ends_never_publishes():
    """The broker is never reached: the rule is evaluated from
    `restore_within` on and its ALARM is sent (at least once), the beat
    runs, and for an hour nothing is published and the stream is never
    marked restored. Falsified by treating the timeout as the restore
    (`restored` is true and a batch of 1 is published)."""
    p = Restarted(switch(Verdict.BREACH))
    now = T0
    while now <= T0 + 3600:
        await p.alerter.tick(now)
        await p.announcer.publish()
        now += 15

    assert p.subjects() == ["[ALARM] Broken"]
    assert not p.alerter.restored(STREAM)
    assert p.sink.sent == []
    assert p.beats.at[0] == T0 + SETTINGS.restore_within
    assert len(p.beats.at) == 60


async def test_a_restored_stale_alarm_holds_through_an_unchanged_outage():
    """The review's reproduction (finding 3, part a), built directly so the
    load-time check does not refuse it: `after` 3m, `keep_firing_for` 30s,
    restored FIRING, and no heartbeat. Ticks at 0, 30 and 180 s, and on
    for an hour, send nothing: the outage never cleared. Then heartbeats
    return, and the OK goes out `keep_firing_for` after the first of
    them. Falsified by letting an OK that rests on no row since the start
    run the clear timer (OK at 30 s, ALARM at 180 s)."""
    p = Restarted(silent(keep_firing_for=30.0))
    p.replay(firing=True)
    for now in (T0, T0 + 30, T0 + 180):
        await p.alerter.tick(now)

    now = T0 + 195
    while now <= T0 + 3600:
        await p.alerter.tick(now)
        now += 15

    assert p.subjects() == []
    assert p.alerter.firing("Silent")

    back = now
    while now <= back + 60:
        p.window.add(Point(now, now, BEAT, 1), now)
        await p.alerter.tick(now)
        now += 15

    assert p.subjects() == ["[OK] Silent"]
    assert p.notices.sent[0].at == back + 30


async def test_an_accepted_stale_rule_sends_nothing_through_an_outage(tmp_path):
    """The review's reproduction through the rules file: `after: 10m` needs
    `keep_firing_for` raised to 10m to load. Restored FIRING, no heartbeat,
    ticks every 15 s for an hour: nothing is sent and the rule stays
    FIRING. Falsified by not marking a rule restored FIRING at the
    replay's end (`Alerter._reconcile`): a second ALARM at 10 minutes."""
    rules = build_rules(
        RulesFile.parse(
            {
                "rules": [
                    {
                        "name": "Silent",
                        "kind": "stale",
                        "stream": STREAM,
                        "after": "10m",
                        "keep_firing_for": "10m",
                        "match": {
                            "name": names.HEARTBEAT,
                            "service": names.PUBLISHER,
                        },
                    }
                ]
            }
        ),
        SETTINGS,
    )
    p = Restarted(rules[0])
    p.replay(firing=True)
    now = T0
    while now <= T0 + 3600:
        await p.alerter.tick(now)
        assert p.alerter.firing("Silent")
        now += 15

    assert p.subjects() == []


def warming(
    settings: Settings = SETTINGS, *, points: int = 2, replay_at: float = T0 - 30
) -> Restarted:
    rule = Threshold(
        name="SortieBrokerRestarting",
        stream=STREAM,
        match=Match(name="k8s.container.restart.count"),
        reduce="increase",
        op="above",
        value=0,
        period=300,
        points=points,
        of=6,
    )
    process = Restarted(rule, settings=settings)
    process.window.new_epoch(seeded=True)
    process.replay(firing=False, at=replay_at)
    return process


def advance(process: Restarted, t: float) -> None:
    series = Series(process.rule.match.name, None, ())
    process.window.add(Point(T0 + t, T0 + t, series, 0), T0 + t)


async def test_long_seeded_warmup_keeps_beating_and_notices():
    process = warming(Settings())
    for t in range(0, 2401, 15):
        if t % 60 == 0:
            advance(process, t)

        await process.alerter.tick(T0 + t)

    assert process.beats.at == [T0 + t for t in range(0, 2401, 60)]
    assert process.subjects() == [
        "[UNKNOWN] SortieBrokerRestarting",
        "[EVALUABLE] SortieBrokerRestarting",
    ]
    assert [n.at - T0 for n in process.notices.sent] == [285, 2160]


async def test_stalled_warmup_counts_blindness_from_max_lag():
    settings = Settings(max_skew=0)
    process = warming(settings)
    for t in range(0, 1201, 15):
        if t <= 120 and t % 60 == 0:
            advance(process, t)

        # Other matched traffic keeps stream coverage current after this input stalls.
        series = Series(
            names.ANNOUNCED, names.ALERTER, ((names.RULE, process.rule.name),)
        )
        process.window.add(Point(T0 + t, T0 + t, series, 0), T0 + t)
        await process.alerter.tick(T0 + t)
        blind_at = 120 + settings.max_lag + 15 * settings.unknown_after
        assert process.alerter.blind() == (t >= blind_at)

    assert process.beats.at[-1] == T0 + 660
    assert process.subjects() == ["[UNKNOWN] SortieBrokerRestarting"]


async def test_seed_unknown_past_history_bound_counts_as_blind():
    settings = Settings(max_skew=0, max_lag=60, unknown_after=4)
    process = warming(settings, points=1, replay_at=T0)
    # This alignment leaves the increase baseline crossing low until t=2400.
    # The derived bound is low + 7*300 + 60 = T0+2160.
    for t in range(0, 2401, 15):
        advance(process, t)
        await process.alerter.tick(T0 + t)
        if t == 2160:
            assert process.rule.holds(process.window, T0 + t).warmup

        if t == 2175:
            finding = process.rule.holds(process.window, T0 + t)
            assert finding.verdict is Verdict.UNKNOWN
            assert not finding.warmup

        if t == 2220:
            assert process.alerter.blind()

    assert process.beats.at[-1] == T0 + 2400
    assert T0 + 2220 not in process.beats.at


async def test_warmup_does_not_exempt_faults_caps_or_other_rules_input():
    for cause in ("clock", "cap", "other"):
        process = warming(Settings(max_series=1))
        advance(process, 0)
        series = Series(process.rule.match.name, None, (("pod", "second"),))
        if cause == "clock":
            process.window.add(Point(T0, T0 + 100, series, 0), T0)
        elif cause == "cap":
            process.window.add(Point(T0, T0, series, 0), T0)

        for t in range(360, 661, 15):
            if cause == "other":
                # Announcements advance stream coverage but not this rule's input.
                series = Series(
                    names.ANNOUNCED, names.ALERTER, ((names.RULE, process.rule.name),)
                )
                process.window.add(Point(T0 + t, T0 + t, series, 0), T0 + t)
            elif t % 60 == 0:
                advance(process, t)

            finding = process.rule.holds(process.window, T0 + t)
            assert finding.verdict is Verdict.UNKNOWN
            assert not finding.warmup, cause
            await process.alerter.tick(T0 + t)

        assert process.alerter.blind(), cause
