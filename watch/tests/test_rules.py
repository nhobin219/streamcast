"""`Stale` and `Threshold` against a window, at chosen moments.

No clock is read: each test builds the window's points at the times it means
and asks the rule about one `now`.
"""

from __future__ import annotations

import itertools
from collections.abc import Sequence

import pytest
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


def window(started: float = T0, *, live: bool = True) -> Window:
    """A window as a follower past its replay leaves it, unless `live=False`."""
    w = Window(
        keep=lambda _series: True, horizon=3600.0, max_points=10_000, started=started
    )
    if live:
        w.caught_up(started)

    return w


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


# -- eviction delays a verdict, never makes one ------------------------------------

ONE = series("g")


def rule(reduce: str, op: str, value: float, *, points: int = 1, of: int = 1):
    return Threshold(
        name="T",
        stream="m",
        match=Match(name="g"),
        reduce=reduce,
        op=op,
        value=value,
        period=MINUTE,
        points=points,
        of=of,
    )


def capped(cap: int, rows: Sequence[tuple[float, float]], now: float) -> Window:
    """`rows` as (seconds after T0, value), offered in order at `now` into a
    live window holding at most `cap` points."""
    w = Window(keep=lambda _s: True, horizon=120.0, max_points=cap, started=T0)
    w.caught_up(T0)
    for at, value in rows:
        w.add(Point(at=T0 + at, observed=T0 + at, series=ONE, value=value), now)

    return w


@pytest.mark.parametrize(
    ("reduce", "op", "rows", "cap"),
    [
        ("max", "below", [(80, 2), (90, 0)], 1),
        ("min", "above", [(80, 0), (90, 2)], 1),
        ("increase", "above", [(30, 10), (80, 0), (90, 1)], 2),
    ],
    ids=["max-below", "min-above", "increase-baseline-lost"],
)
def test_eviction_cannot_make_a_threshold_hold(reduce, op, rows, cap):
    """The review's three: each is false on every row, and was true once the
    cap evicted the one that decides it — a larger value under `max below`,
    a smaller one under `min above`, and the value a fall is measured from
    under `increase above`. Falsified by ignoring what the window lost: in
    the interval (max-below, min-above) and before it (increase), each
    held."""
    now = T0 + 100
    full = rule(reduce, op, 1.0 if reduce != "increase" else 0.0)
    assert not full.holds(capped(100, rows, now), now).holds
    found = full.holds(capped(cap, rows, now), now)
    assert not found.holds, found.detail
    assert "1 withheld" in found.detail[0]


def test_eviction_keeps_a_subset_safe_breach():
    """`min below` and `max above` read whatever is left: fewer rows only
    raise a minimum or lower a maximum, so a breach that remains is real.
    Falsified by withholding these too: neither held."""
    now = T0 + 100
    assert (
        rule("min", "below", 1.0).holds(capped(1, [(80, 2), (90, 0)], now), now).holds
    )
    assert (
        rule("max", "above", 1.0).holds(capped(1, [(80, 0), (90, 2)], now), now).holds
    )


def test_no_cap_turns_a_false_threshold_true():
    """Every sequence of six values in {0, 1, 2}, at every cap, for every
    reduction and direction, with one and with two breaches needed: a rule
    that holds on the capped window holds on the whole one. Eviction may
    delay an ALARM; it never makes one. Falsified by ignoring what the
    window lost: 1,086 held capped and not whole (300 `min above`, 300
    `max below`, 486 `increase above`)."""
    now = T0 + 100
    # Intervals (10, 40], (40, 70], (70, 100]; 5 is only the value before
    # the oldest, and two intervals hold two points, so an eviction can
    # leave an interval partial rather than only empty.
    times = (5, 25, 35, 55, 65, 85)
    rules = [
        Threshold(
            name="T",
            stream="m",
            match=Match(name="g"),
            reduce=reduce,
            op=op,
            value=1.0 if reduce != "increase" else 0.0,
            period=30.0,
            points=points,
            of=3,
        )
        for reduce in ("min", "max", "increase")
        for op in ("below", "above")
        for points in (1, 2)
    ]
    manufactured = []
    for values in itertools.product((0, 1, 2), repeat=len(times)):
        rows = list(zip(times, values, strict=True))
        whole = capped(100, rows, now)
        for cap in range(1, len(rows)):
            part = capped(cap, rows, now)
            manufactured += [
                (r.reduce, r.op, r.points, values, cap)
                for r in rules
                if r.holds(part, now).holds and not r.holds(whole, now).holds
            ]

    assert manufactured == []


def test_a_window_mid_replay_withholds_what_it_could_make_true():
    """Mid-replay the window holds the older rows and not yet the newer: a
    later, higher count would hide an `increase`, a later higher value a
    `max below`. Those wait for the replay's end; `min below` does not, and
    neither does `Stale`. Falsified by evaluating every reduction while
    replaying: `max below` held on a partial interval."""
    now = T0 + 100
    w = window(live=False)
    w.replaying(seeded=False)
    add(w, T0 + 80, ONE, 0)
    assert not rule("max", "below", 1.0).holds(w, now).holds
    assert rule("min", "below", 1.0).holds(w, now).holds

    w.caught_up(now)
    assert rule("max", "below", 1.0).holds(w, now).holds


def test_rows_below_a_seed_count_as_lost():
    """A seeded replay starts above rows it never asked for. Here the count
    10 at 30 s is below the seed: the replay delivers 0 then 1, which read
    alone as a rise, and with the 10 as a fall. Withheld until the boundary
    leaves the rule's horizon. Falsified by not recording the boundary: the
    rise was counted and the rule held."""
    now = T0 + 100
    w = Window(keep=lambda _s: True, horizon=120.0, max_points=100, started=T0)
    w.replaying(seeded=True)
    add(w, T0 + 80, ONE, 0)
    add(w, T0 + 90, ONE, 1)
    w.caught_up(now)
    increase = rule("increase", "above", 0.0)
    assert w.lost_through == T0 + 80
    found = increase.holds(w, now)
    assert not found.holds, found.detail

    # Once the boundary is past the horizon, rows after it decide alone.
    later = now + 120
    add(w, later - 50, ONE, 1)
    add(w, later - 10, ONE, 2)
    w.trim(later)
    assert w.lost_through is None
    assert increase.holds(w, later).holds
