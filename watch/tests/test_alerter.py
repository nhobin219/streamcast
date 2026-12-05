"""The alerter's states, notices and delivery, ticked at chosen moments.

`tick(now)` is the loop's whole body, so these drive it directly: no clock,
no sleeps, and each test names the moments it means.
"""

from __future__ import annotations

import logging
from typing import Any

from streamcast_watch import names
from streamcast_watch.alerter import Alerter
from streamcast_watch.config import Settings
from streamcast_watch.notify import LogNotifier, Notice, NotifyFailed
from streamcast_watch.rules import Finding, Match, Rule, Stale, Threshold
from streamcast_watch.window import Point, Series, Window, project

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


def window() -> Window:
    return Window(keep=lambda _s: True, horizon=3600.0, max_points=1000, started=T0)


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
    w = window()
    notifier = Recording()
    a = alerter(stale(), w, notifier)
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
    """Holds except for the moments `clear` says."""

    OPTIONS = frozenset()

    def __init__(self, clear: Any, **shared: Any) -> None:  # noqa: ANN401
        super().__init__(**shared)
        self.clear = clear

    @property
    def horizon(self) -> float:
        return MINUTE

    @classmethod
    def options(cls, raw: Any) -> dict[str, Any]:  # noqa: ANN401
        return {}

    def holds(self, window: Window, now: float) -> Finding:
        return Finding(not self.clear(now))


async def test_keep_firing_for_damps_backoff():
    """2026-12-04's pattern: a pod Ready for 10 s every 5 minutes between
    back-offs. One ALARM, and no OK while it keeps coming back."""
    rule = Scripted(
        clear=lambda now: (now - T0) % 300 < 10,
        name="NotServing",
        stream="m",
        match=Match(name=names.SERVING),
    )
    notifier = Recording()
    a = alerter(rule, window(), notifier)
    now = T0 + 10
    while now < T0 + 1800:
        await a.tick(now)
        now += 5

    assert [n.subject for n in notifier.sent] == ["[ALARM] NotServing"]
    assert a.firing("NotServing")


async def test_failed_send_is_retried_not_lost():
    w = window()
    notifier = Recording(failures=4)
    beats = Beats()
    a = alerter(stale(), w, notifier, beats)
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
        clear=lambda now: T0 + 100 <= now < T0 + 200,
        name="Flap",
        stream="m",
        match=Match(name=names.SERVING),
        keep_firing_for=0.0,
    )
    notifier = Recording(failures=10**6)
    a = alerter(rule, window(), notifier)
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
    w = window()
    w.add(project(int((T0 + 80) * 1e6), row), T0 + 80)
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
    a = Alerter([rule], {"m": w}, {"m": View()}, LogNotifier(), Beats(), Settings())
    with caplog.at_level(logging.INFO):
        await a.tick(T0 + 100)

    notices = [r.getMessage() for r in caplog.records if r.name.endswith("notify")]
    assert len(notices) == 1
    assert "target{watch.target=sortie-broker}" in notices[0]
    assert caplog.records
    for record in caplog.records:
        assert sentinel not in f"{record.getMessage()} {record.args} {record.exc_text}"
