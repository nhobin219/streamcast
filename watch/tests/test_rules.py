"""`Stale` and `Threshold` against a window, at chosen moments.

No clock is read: each test builds the window's points at the times it means
and asks the rule about one `now`.
"""

from __future__ import annotations

from streamcast_watch import names
from streamcast_watch.rules import Match, Stale, Threshold
from streamcast_watch.window import Point, Series, Window

T0 = 1_800_000_000.0
MINUTE = 60.0

HEARTBEAT = Match(name=names.HEARTBEAT, service=names.PUBLISHER)
SERVING = Match(name=names.SERVING, attributes=((names.TARGET, "sortie-broker"),))
RESTARTS = Match(
    name=names.RESTART_COUNT, attributes=((names.TARGET, "sortie-broker"),)
)


def window(started: float = T0) -> Window:
    return Window(
        keep=lambda _series: True, horizon=3600.0, max_points=10_000, started=started
    )


def series(name: str, service: str | None = None, **attributes: str) -> Series:
    return Series(name, service, tuple(sorted(attributes.items())))


def add(
    into: Window, at: float, s: Series, value: float, observed: float | None = None
) -> None:
    into.add(
        Point(
            at=at, observed=at if observed is None else observed, series=s, value=value
        ),
        at,
    )


def stale() -> Stale:
    return Stale(name="Silent", stream="m", match=HEARTBEAT, after=3 * MINUTE)


def serving_rule() -> Threshold:
    return Threshold(
        name="NotServing",
        stream="m",
        match=SERVING,
        reduce="min",
        op="below",
        value=1.0,
        period=MINUTE,
        points=3,
        of=5,
    )


def restart_rule() -> Threshold:
    return Threshold(
        name="Restarting",
        stream="m",
        match=RESTARTS,
        reduce="increase",
        op="above",
        value=0.0,
        period=5 * MINUTE,
        points=2,
        of=6,
    )


BEAT = series(names.HEARTBEAT, names.PUBLISHER)
BROKER_SERVING = series(names.SERVING, **{names.TARGET: "sortie-broker"})


def test_stale_fires_after_its_age():
    w = window()
    add(w, T0 + 600, BEAT, 1)
    rule = stale()
    assert not rule.holds(w, T0 + 600 + 179).holds
    found = rule.holds(w, T0 + 600 + 180)
    assert found.holds
    assert "newest watch.heartbeat row taken at" in found.detail[0]

    # A heartbeat from another service is not this rule's.
    add(w, T0 + 790, series(names.HEARTBEAT, "someone-else"), 1)
    assert rule.holds(w, T0 + 800).holds


def test_stale_from_start_when_nothing_replays():
    """An alerter that starts and can read nothing — the broker is down, so
    there is no replay — reads as stale once `after` has passed since it
    started. Never as empty and fine."""
    w = window(started=T0)
    rule = stale()
    assert not rule.holds(w, T0 + 179).holds
    found = rule.holds(w, T0 + 180)
    assert found.holds
    assert "no watch.heartbeat row since watching began" in found.detail[0]

    # A heartbeat from before this process started counts from the start,
    # not from its own time: the process cannot have missed less than that.
    late = window(started=T0)
    add(late, T0 - 3600, BEAT, 1)
    assert not rule.holds(late, T0 + 179).holds
    assert rule.holds(late, T0 + 180).holds


def minutes(w: Window, now: float, values: list[float]) -> None:
    """One serving point in the middle of each of the last len(values)
    minutes, oldest first."""
    for k, value in enumerate(reversed(values)):
        observed = now - 30 - k * MINUTE
        add(w, observed, BROKER_SERVING, value)


def test_threshold_three_of_five():
    now = T0 + 3600
    two = window()
    minutes(two, now, [1, 0, 1, 0, 1])
    assert not serving_rule().holds(two, now).holds

    three = window()
    minutes(three, now, [0, 1, 0, 1, 0])
    found = serving_rule().holds(three, now)
    assert found.holds
    assert found.detail[0].startswith("3 of the last 5 1m00s intervals breached")
    assert len(found.detail) == 4

    # A breach older than the last five intervals is not counted.
    six = window()
    minutes(six, now, [0, 0, 1, 1, 0, 1])
    assert not serving_rule().holds(six, now).holds


def test_missing_intervals_do_not_breach():
    """Absence is `Stale`'s job: an interval with no row is not a breach."""
    now = T0 + 3600
    sparse = window()
    add(sparse, now - 30, BROKER_SERVING, 0)
    add(sparse, now - 90, BROKER_SERVING, 0)
    assert not serving_rule().holds(sparse, now).holds
    assert not serving_rule().holds(window(), now).holds

    # Another target's zeros are not this rule's rows.
    other = window()
    for k in range(5):
        add(
            other,
            now - 30 - k * MINUTE,
            series(names.SERVING, **{names.TARGET: "x"}),
            0,
        )

    assert not serving_rule().holds(other, now).holds


def container(uid: str, name: str = "publish-sortie") -> Series:
    return series(
        names.RESTART_COUNT,
        **{
            names.TARGET: "sortie-broker",
            names.POD_UID: uid,
            names.CONTAINER_NAME: name,
        },
    )


def test_increase_two_of_six():
    period = 5 * MINUTE
    now = T0 + 7200
    pod = container("a")

    def counts(values: list[float]) -> Window:
        """One count a minute, over the last seven intervals, oldest first."""
        w = window()
        for i, value in enumerate(values):
            add(w, now - 7 * period + 30 + i * MINUTE, pod, value)

        return w

    steady = [1.0] * 35
    once = steady[:20] + [2.0] * 15
    # Each rise lands on an interval's first point, so only the value before
    # the interval shows it: a rise read inside the interval alone misses it.
    twice = steady[:10] + [2.0] * 10 + [3.0] * 15
    assert not restart_rule().holds(counts(steady), now).holds
    assert not restart_rule().holds(counts(once), now).holds
    found = restart_rule().holds(counts(twice), now)
    assert found.holds
    assert any("+1" in line and "publish-sortie" in line for line in found.detail)


def test_increase_ignores_reset_and_new_uid():
    """A recreated pod reuses its name and starts its own counts: a new
    series by `k8s.pod.uid`, never a rise or a fall of the old one. A fall
    in one series counts as 0, so it cannot hide another series' rise."""
    period = 5 * MINUTE
    now = T0 + 7200
    old, new = container("a"), container("b")
    w = window()
    for i in range(10):
        add(w, now - 6 * period + i * MINUTE, old, 1)

    for i in range(10, 30):
        add(w, now - 6 * period + i * MINUTE, new, 4)

    found = restart_rule().holds(w, now)
    assert not found.holds
    assert found.detail[0].startswith("0 of the last 6"), found.detail

    # In each of the last two intervals one container's count falls (a reset)
    # while another's rises by one.
    mixed = window()
    falling, rising = container("c", "seal"), container("c", "compact")
    start = now - 3 * period
    for i in range(15):
        at = start + 30 + i * MINUTE
        add(mixed, at, falling, 10 - 5 * (i // 5))
        add(mixed, at, rising, i // 5)

    assert restart_rule().holds(mixed, now).holds
