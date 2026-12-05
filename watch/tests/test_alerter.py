"""The alerter's states, notices and delivery, ticked at chosen moments.

`tick(now)` is the loop's whole body, so these drive it directly: no clock,
no sleeps, and each test names the moments it means.
"""

from __future__ import annotations

import logging
from typing import Any

import pytest
from streamcast_watch import names
from streamcast_watch.alerter import Alerter
from streamcast_watch.announce import StreamAnnouncer
from streamcast_watch.config import Settings
from streamcast_watch.notify import LogNotifier, Notice, NotifyFailed
from streamcast_watch.rules import Finding, Match, Rule, Stale, Threshold, Verdict
from streamcast_watch.window import Newest, Point, Series, Watched, Window, project

T0 = 1_800_000_000.0
MINUTE = 60.0
BEAT = Series(names.HEARTBEAT, names.PUBLISHER, ())


class Recording:
    def __init__(self, failures: int = 0) -> None:
        self.sent: list[Notice] = []
        self.failures = failures
        self.tries = 0

    async def send(self, notice: Notice) -> None:
        self.tries += 1
        if self.failures:
            self.failures -= 1
            raise NotifyFailed("HTTP 403")

        self.sent.append(notice)


class Beats:
    def __init__(self) -> None:
        self.at: list[float] = []

    async def beat(self, now: float) -> None:
        self.at.append(now)


class View:
    def describe(self, now: float) -> str:
        return "m: live"


def window(*rules: Rule, settings: Settings = Settings()) -> Window:  # noqa: B008
    """A window holding `rules`' evidence, from a seed at EARLIEST."""
    w = Window(
        [Watched(r.name, r.match, r.evidence(settings)) for r in rules],
        max_skew=settings.max_skew,
        max_lag=settings.max_lag,
        started=T0,
    )
    w.new_epoch(seeded=False)
    return w


def alerter(
    rule: Rule, w: Window, notifier: Recording, beats: Beats | None = None
) -> Alerter:
    return Alerter(
        [rule],
        {"m": w},
        {"m": View()},
        notifier,
        beats or Beats(),
        Settings(),
    )


def stale(**kwargs: Any) -> Stale:  # noqa: ANN401
    return Stale(
        name="Silent",
        stream="m",
        match=Match(name=names.HEARTBEAT, service=names.PUBLISHER),
        after=3 * MINUTE,
        says="The publisher is silent.",
        **kwargs,
    )


async def test_alarm_once_ok_once():
    rule = stale()
    w = window(rule)
    notifier = Recording()
    a = alerter(rule, w, notifier)
    now = T0
    # Beating every 15 s for 2 minutes, then silent for 10, then back.
    for _ in range(8):
        w.add(Point(now, now, BEAT, 1), now)
        await a.tick(now)
        now += 15

    for _ in range(40):
        await a.tick(now)
        now += 15

    assert [n.subject for n in notifier.sent] == ["[ALARM] Silent"]
    alarm = notifier.sent[0]
    assert "The publisher is silent." in alarm.body
    assert "newest watch.heartbeat row taken at" in alarm.body
    assert "m: live" in alarm.body

    for _ in range(40):
        w.add(Point(now, now, BEAT, 1), now)
        await a.tick(now)
        now += 15

    assert [n.subject for n in notifier.sent] == ["[ALARM] Silent", "[OK] Silent"]
    assert notifier.tries == 2


class Scripted(Rule):
    """Reads the verdict `verdict(now)` says, whatever the window holds."""

    OPTIONS = frozenset()

    def __init__(self, verdict: Any, **shared: Any) -> None:  # noqa: ANN401
        super().__init__(**shared)
        self.verdict = verdict

    def evidence(self, settings: Settings) -> Newest:
        return Newest()

    @classmethod
    def options(cls, raw: Any) -> dict[str, Any]:  # noqa: ANN401
        return {}

    def holds(self, window: Window, now: float) -> Finding:
        verdict = self.verdict(now)
        if isinstance(verdict, bool):
            verdict = Verdict.OK if verdict else Verdict.BREACH

        return Finding(verdict, reasons=("a scripted cause",))


async def test_keep_firing_for_damps_backoff():
    """2026-12-04's pattern: a pod Ready for 10 s every 5 minutes between
    back-offs. One ALARM, and no OK while it keeps coming back."""
    rule = Scripted(
        verdict=lambda now: (now - T0) % 300 < 10,
        name="NotServing",
        stream="m",
        match=Match(name=names.SERVING),
    )
    notifier = Recording()
    a = alerter(rule, window(rule), notifier)
    now = T0 + 10
    while now < T0 + 1800:
        await a.tick(now)
        now += 5

    assert [n.subject for n in notifier.sent] == ["[ALARM] NotServing"]
    assert a.firing("NotServing")


async def test_failed_send_is_retried_not_lost():
    rule = stale()
    w = window(rule)
    notifier = Recording(failures=4)
    beats = Beats()
    a = alerter(rule, w, notifier, beats)
    now = T0
    await a.tick(now)
    assert beats.at == [T0]

    # Stale from T0 + 180; four refusals, retried with a doubling delay.
    now = T0 + 180
    while not notifier.sent and now < T0 + 1200:
        await a.tick(now)
        assert len(a.pending) == (0 if notifier.sent else 1)
        now += 15

    assert [n.subject for n in notifier.sent] == ["[ALARM] Silent"]
    assert notifier.tries == 5
    assert a.pending == []

    # While the notice waited more than two minutes, the beat stopped, so
    # the outside check says the alerter cannot deliver.
    waited = [t for t in beats.at if T0 + 180 + 120 < t < now - 15]
    assert waited == []
    assert beats.at[-1] == now - 15


async def test_flapping_while_undeliverable_collapses():
    """ALARM, OK, ALARM while delivery is down is one ALARM: what holds."""
    rule = Scripted(
        verdict=lambda now: T0 + 100 <= now < T0 + 200,
        name="Flap",
        stream="m",
        match=Match(name=names.SERVING),
        keep_firing_for=0.0,
    )
    notifier = Recording(failures=10**6)
    a = alerter(rule, window(rule), notifier)
    for now in (T0, T0 + 100, T0 + 200):
        await a.tick(now)

    assert [n.subject for n in a.pending] == ["[ALARM] Flap"]


async def test_a_notice_prints_only_identifying_attributes(caplog):
    """A series keeps every attribute it was published with, but a notice and
    the log line repeat only `names.IDENTITY`: the other attributes are the
    publishing service's, and no rule asked for them."""
    sentinel = "ATTRIBUTE_SENTINEL"
    row = {
        "time_unix_nano": int((T0 + 80) * 1e9),
        "service": "other-service",
        "name": "target",
        "type": "gauge",
        "value_int": 0,
        "attributes": {
            names.TARGET: {"string_value": "sortie-broker"},
            "private.note": {"string_value": sentinel},
        },
    }
    rule = Threshold(
        name="Down",
        stream="m",
        match=Match(name="target"),
        reduce="min",
        op="below",
        value=1.0,
        period=MINUTE,
        points=1,
        of=1,
        says="It is down.",
    )
    w = window(rule)
    w.add(project(int((T0 + 80) * 1e6), row), T0 + 80)
    a = Alerter([rule], {"m": w}, {"m": View()}, LogNotifier(), Beats(), Settings())
    with caplog.at_level(logging.INFO):
        await a.tick(T0 + 100)

    notices = [r.getMessage() for r in caplog.records if r.name.endswith("notify")]
    assert len(notices) == 1
    for record in caplog.records:
        assert sentinel not in f"{record.getMessage()} {record.args} {record.exc_text}"

    assert "target{watch.target=sortie-broker}" in notices[0]


# -- the third verdict ---------------------------------------------------------------


def scripted(verdict: Any, **kwargs: Any) -> Scripted:  # noqa: ANN401
    return Scripted(
        verdict=verdict,
        name="NotServing",
        stream="m",
        match=Match(name=names.SERVING),
        **kwargs,
    )


def subjects(notifier: Recording, state: str | None = None) -> list[str]:
    return [n.subject for n in notifier.sent if state is None or n.state == state]


async def test_firing_rule_holds_through_unknown():
    """FIRING, then twenty minutes in which the rule cannot be evaluated:
    no OK is sent and the rule stays firing. Then `keep_firing_for` of OK
    clears it with one OK. Falsified by treating UNKNOWN as OK: the OK went
    out five minutes into the twenty."""

    def verdict(now: float) -> Verdict:
        if now < T0 + 60:
            return Verdict.BREACH

        return Verdict.UNKNOWN if now < T0 + 60 + 1200 else Verdict.OK

    rule = scripted(verdict)
    notifier = Recording()
    a = alerter(rule, window(rule), notifier)
    now = T0
    while now < T0 + 60 + 1200:
        await a.tick(now)
        now += 15

    assert subjects(notifier, "OK") == []
    assert a.firing("NotServing")

    cleared = now + rule.keep_firing_for
    while now < cleared + 60:
        await a.tick(now)
        assert a.firing("NotServing") == (now < cleared)
        now += 15

    assert subjects(notifier, "ALARM") == ["[ALARM] NotServing"]
    assert subjects(notifier, "OK") == ["[OK] NotServing"]


async def test_unknown_breaks_the_clear_timer():
    """FIRING, then four minutes of OK, one UNKNOWN, four more of OK: the
    clear timer starts again after the UNKNOWN, so no OK. Five unbroken
    minutes after it, one OK. Falsified by leaving the timer running
    through UNKNOWN: the OK went out at 5 minutes."""
    unknown_at = T0 + 15 + 240

    def verdict(now: float) -> Verdict:
        if now < T0 + 15:
            return Verdict.BREACH

        return Verdict.UNKNOWN if now == unknown_at else Verdict.OK

    rule = scripted(verdict)
    notifier = Recording()
    a = alerter(rule, window(rule), notifier)
    now = T0
    while now <= unknown_at + 240:
        await a.tick(now)
        now += 15

    assert subjects(notifier) == ["[ALARM] NotServing"]
    while now < unknown_at + 15 + rule.keep_firing_for:
        await a.tick(now)
        now += 15

    assert subjects(notifier) == ["[ALARM] NotServing"]
    await a.tick(now)
    assert subjects(notifier) == ["[ALARM] NotServing", "[OK] NotServing"]


async def test_sustained_unknown_notifies_once_and_recovers():
    """A real `Threshold` on a stream that goes quiet. `unknown_after − 1`
    UNKNOWN evaluations send nothing; the `unknown_after`-th sends one
    [UNKNOWN] through the notifier, naming the cause (no row for so long)
    and the rule, and no attribute but the identifying ones. Forty more
    send nothing. Rows return: the first definite verdict sends one
    [EVALUABLE], and forty more send nothing. Falsified by never notifying
    (no [UNKNOWN]) and by notifying on every UNKNOWN evaluation (each of
    them: 41 [UNKNOWN] notices)."""
    settings = Settings()
    rule = Threshold(
        name="Down",
        stream="m",
        match=Match(name="target"),
        reduce="max",
        op="below",
        value=1.0,
        period=MINUTE,
        points=1,
        of=1,
    )
    w = window(rule)
    notifier = Recording()
    a = Alerter([rule], {"m": w}, {"m": View()}, notifier, Beats(), settings)
    sentinel = "ATTRIBUTE_SENTINEL"
    pod = Series(
        "target",
        None,
        ((names.POD_NAME, "broker-0"), ("private.note", sentinel)),
    )

    def beat(now: float) -> None:
        w.add(Point(now, now, pod, 2), now)

    unknown = 0
    now = T0
    # Rows every 15 s for ten minutes, then none: UNKNOWN once `high` trails
    # `now` by more than `max_lag`.
    while unknown < settings.unknown_after + 40:
        if now < T0 + 600:
            beat(now)

        if rule.holds(w, now).verdict is Verdict.UNKNOWN and now > T0 + 600:
            unknown += 1

        await a.tick(now)
        if unknown == settings.unknown_after - 1:
            assert subjects(notifier) == []

        if unknown == settings.unknown_after:
            assert subjects(notifier) == ["[UNKNOWN] Down"]

        now += 15

    assert subjects(notifier) == ["[UNKNOWN] Down"]
    body = notifier.sent[0].body
    assert "Down could not be evaluated" in body
    assert "no row for" in body

    for _ in range(41):
        beat(now)
        await a.tick(now)
        now += 15

    assert subjects(notifier) == ["[UNKNOWN] Down", "[EVALUABLE] Down"]
    assert all(sentinel not in n.body for n in notifier.sent)
    assert not a.firing("Down")


class Unused:
    """A sink these tests never reach: the announcer only publishes in its
    own task, which they do not run."""

    async def send(self, rows: object) -> None:
        raise AssertionError("nothing is published here")


def announced(rule: Rule, w: Window, notifier: Recording, beats: Beats) -> Alerter:
    """An alerter with announcements, as `cli.alert` builds it."""
    return Alerter(
        [rule],
        {"m": w},
        {"m": View()},
        notifier,
        beats,
        Settings(),
        announcements=StreamAnnouncer([rule], {"m": Unused()}),
    )


async def unknown_for_ever(*, refusing: bool = False):
    rule = Threshold(
        name="Hot",
        stream="m",
        match=Match(name="target"),
        reduce="max",
        op="above",
        value=1.0,
        period=MINUTE,
        points=1,
        of=5,
    )
    w = window(rule)
    w.replayed = True
    notifier = Recording(failures=10**6 if refusing else 0)
    beats = Beats()
    a = announced(rule, w, notifier, beats)
    now = T0 + 60
    while now <= T0 + 3660:
        await a.tick(now)
        now += 15

    assert beats.at == [T0 + t for t in range(60, 421 if refusing else 3661, 60)]
    if refusing:
        assert subjects(notifier) == []
        assert [n.subject for n in a.pending] == ["[UNKNOWN] Hot"]
    else:
        assert subjects(notifier) == ["[UNKNOWN] Hot"]
        assert notifier.sent[0].at == T0 + 345


async def test_a_rule_unknown_for_ever_is_said_once_and_keeps_the_beat():
    """The blind gate or suppressing UNKNOWN notices must fail this."""
    await unknown_for_ever()


async def test_an_undelivered_unknown_stops_the_beat():
    """Ignoring UNKNOWN pending age or overdue must leave extra beats."""
    await unknown_for_ever(refusing=True)


async def test_a_stale_only_alerter_beats_with_the_broker_gone():
    """Stale reads a broker outage definitely, so it keeps the beat: a real
    `Stale` with announcements, a replay that never ends and no row for an
    hour. From `restore_within` on it beats every minute, through its
    ALARM at `after`, to the end. Falsified by gating the beat on a
    finished replay (no beat at all)."""
    rule = stale()
    w = window(rule)
    notifier = Recording()
    beats = Beats()
    a = announced(rule, w, notifier, beats)
    now = T0
    while now <= T0 + 3600:
        await a.tick(now)
        now += 15

    assert subjects(notifier) == ["[ALARM] Silent"]
    assert beats.at == [T0 + 60 * k for k in range(1, 61)]


@pytest.mark.parametrize(
    "sequence",
    [
        (Verdict.BREACH,),
        (Verdict.OK,),
        (Verdict.UNKNOWN,),
        (Verdict.UNKNOWN,) * 19 + (Verdict.OK,),
        (Verdict.UNKNOWN, Verdict.OK),
    ],
)
async def test_the_beat_reads_no_verdict(sequence):
    """Restoring not self.blind() must fail the perpetual UNKNOWN case."""
    rule = scripted(lambda now: sequence[int((now - T0) / 15) % len(sequence)])
    beats = Beats()
    a = alerter(rule, window(rule), Recording(), beats)
    for t in range(0, 3601, 15):
        await a.tick(T0 + t)

    assert beats.at == [T0 + t for t in range(0, 3601, 60)]
