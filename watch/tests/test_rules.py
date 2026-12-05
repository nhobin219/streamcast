"""`Stale` and `Threshold` against a window, at chosen moments.

No clock is read: each test offers the window rows at the times it means and
asks the rule about one `now`.
"""

from __future__ import annotations

import itertools
from collections.abc import Sequence

import pytest
from streamcast_watch import names
from streamcast_watch.config import Settings
from streamcast_watch.rules import Match, Rule, Stale, Threshold, Verdict
from streamcast_watch.window import Point, Series, Watched, Window

T0 = 1_800_000_000.0
MINUTE = 60.0

HEARTBEAT = Match(name=names.HEARTBEAT, service=names.PUBLISHER)
SERVING = Match(name=names.SERVING, attributes=((names.TARGET, "sortie-broker"),))
RESTARTS = Match(
    name=names.RESTART_COUNT, attributes=((names.TARGET, "sortie-broker"),)
)


def window(
    *rules: Rule, started: float = T0, seeded: bool | None = False, **settings
) -> Window:
    """A window holding `rules`' evidence, as a follower that subscribed at
    EARLIEST leaves it; `seeded=True` at a seed above it, None at no seed."""
    bounds = Settings(**settings)
    w = Window(
        [Watched(r.name, r.match, r.evidence(bounds)) for r in rules],
        max_skew=bounds.max_skew,
        max_lag=bounds.max_lag,
        started=started,
    )
    if seeded is not None:
        w.new_epoch(seeded=seeded)

    return w


def series(name: str, service: str | None = None, **attributes: str) -> Series:
    return Series(name, service, tuple(sorted(attributes.items())))


def add(
    into: Window,
    at: float,
    s: Series,
    value: float,
    observed: float | None = None,
    now: float | None = None,
) -> None:
    """A row taken at `at`, observed at `observed` (default `at`), received
    at `now` (default `at`)."""
    into.add(
        Point(
            at=at, observed=at if observed is None else observed, series=s, value=value
        ),
        at if now is None else now,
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
CLOCK = series("clock")
"""A metric no rule here reads: its rows move only the stream's coverage."""


def test_stale_fires_after_its_age():
    rule = stale()
    w = window(rule)
    add(w, T0 + 600, BEAT, 1)
    assert rule.holds(w, T0 + 600 + 179).verdict is Verdict.OK
    found = rule.holds(w, T0 + 600 + 180)
    assert found.verdict is Verdict.BREACH
    assert "newest watch.heartbeat row taken at" in found.detail[0]

    # A heartbeat from another service is not this rule's.
    add(w, T0 + 790, series(names.HEARTBEAT, "someone-else"), 1)
    assert rule.holds(w, T0 + 800).verdict is Verdict.BREACH


def test_stale_from_start_when_nothing_replays():
    """An alerter that starts and can read nothing — the broker is down, so
    there is no replay — reads as stale once `after` has passed since it
    started. Never as empty and fine, and never UNKNOWN."""
    rule = stale()
    w = window(rule, started=T0, seeded=None)
    assert rule.holds(w, T0 + 179).verdict is Verdict.OK
    found = rule.holds(w, T0 + 180)
    assert found.verdict is Verdict.BREACH
    assert "no watch.heartbeat row since watching began" in found.detail[0]

    # A heartbeat from before this process started counts from the start,
    # not from its own time: the process cannot have missed less than that.
    late = window(rule, started=T0)
    add(late, T0 - 3600, BEAT, 1)
    assert rule.holds(late, T0 + 179).verdict is Verdict.OK
    assert rule.holds(late, T0 + 180).verdict is Verdict.BREACH


def test_stale_never_fresher_than_arrival():
    """A broker stamp an hour ahead of the row's arrival counts as the
    arrival: the heartbeat reads stale `after` from when it came. Falsified
    by using the raw stamp: it read OK at 280, an hour from going stale."""
    rule = stale()
    w = window(rule)
    add(w, T0 + 100 + 3600, BEAT, 1, observed=T0 + 100 + 3600, now=T0 + 100)
    assert rule.holds(w, T0 + 279).verdict is Verdict.OK
    assert rule.holds(w, T0 + 280).verdict is Verdict.BREACH


def minutes(w: Window, now: float, values: list[float]) -> None:
    """One serving point in each of the last len(values) one-minute buckets
    up to the one holding `now`, oldest first."""
    for k, value in reversed(list(enumerate(reversed(values)))):
        add(w, now - 30 - k * MINUTE, BROKER_SERVING, value)


def test_threshold_three_of_five():
    # In the bucket [T0 + 3600, T0 + 3660), so the newest point is in it.
    now = T0 + 3659
    rule = serving_rule()
    two = window(rule)
    minutes(two, now, [1, 0, 1, 0, 1])
    assert rule.holds(two, now).verdict is Verdict.OK

    three = window(rule)
    minutes(three, now, [0, 1, 0, 1, 0])
    found = rule.holds(three, now)
    assert found.verdict is Verdict.BREACH
    assert found.detail[0].startswith("3 of the last 5 1m00s intervals breached")
    assert len(found.detail) == 4

    # A breach older than the last five buckets is not counted.
    six = window(rule)
    minutes(six, now, [0, 0, 1, 1, 0, 1])
    assert rule.holds(six, now).verdict is not Verdict.BREACH


def test_missing_intervals_do_not_breach():
    """Absence is `Stale`'s job: an interval with no row is not a breach."""
    now = T0 + 3659
    rule = serving_rule()
    sparse = window(rule)
    add(sparse, now - 90, BROKER_SERVING, 0)
    add(sparse, now - 30, BROKER_SERVING, 0)
    assert rule.holds(sparse, now).verdict is not Verdict.BREACH
    assert rule.holds(window(rule), now).verdict is not Verdict.BREACH

    # Another target's zeros are not this rule's rows.
    other = window(rule)
    for k in range(4, -1, -1):
        add(
            other,
            now - 30 - k * MINUTE,
            series(names.SERVING, **{names.TARGET: "x"}),
            0,
        )

    assert rule.holds(other, now).verdict is Verdict.OK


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
    rule = restart_rule()

    def counts(values: list[float]) -> Window:
        """One count a minute, over the last seven buckets, oldest first."""
        w = window(rule)
        for i, value in enumerate(values):
            add(w, now - 7 * period + 30 + i * MINUTE, pod, value)

        return w

    steady = [1.0] * 35
    once = steady[:20] + [2.0] * 15
    # Each rise lands on a bucket's first point, so only the value before
    # the bucket shows it: a rise read inside the bucket alone misses it.
    twice = steady[:10] + [2.0] * 10 + [3.0] * 15
    assert rule.holds(counts(steady), now).verdict is Verdict.OK
    assert rule.holds(counts(once), now).verdict is Verdict.OK
    found = rule.holds(counts(twice), now)
    assert found.verdict is Verdict.BREACH
    assert any("+1" in line and "publish-sortie" in line for line in found.detail)


def test_increase_ignores_reset_and_new_uid():
    """A recreated pod reuses its name and starts its own counts: a new
    series by `k8s.pod.uid`, never a rise or a fall of the old one. A fall
    in one series counts as 0, so it cannot hide another series' rise."""
    period = 5 * MINUTE
    now = T0 + 7200
    old, new = container("a"), container("b")
    rule = restart_rule()
    w = window(rule)
    for i in range(10):
        add(w, now - 6 * period + i * MINUTE, old, 1)

    for i in range(10, 30):
        add(w, now - 6 * period + i * MINUTE, new, 4)

    found = rule.holds(w, now)
    assert found.verdict is Verdict.OK
    assert found.detail[0].startswith("0 of the last 6"), found.detail

    # In each of the last two buckets one container's count falls (a reset)
    # while another's rises by one; settled once a later row moves `high`.
    mixed = window(rule)
    falling, rising = container("c", "seal"), container("c", "compact")
    start = now - 3 * period
    for i in range(15):
        at = start + 30 + i * MINUTE
        add(mixed, at, falling, 10 - 5 * (i // 5))
        add(mixed, at, rising, i // 5)

    add(mixed, now + period - 10, CLOCK, 0)
    assert rule.holds(mixed, now + period).verdict is Verdict.BREACH


# -- three verdicts ------------------------------------------------------------------

ONE = series("g")


def rule(reduce: str, op: str, value: float, *, points: int = 1, of: int = 1):
    return Threshold(
        name=f"T-{reduce}-{op}-{points}",
        stream="m",
        match=Match(name="g"),
        reduce=reduce,
        op=op,
        value=value,
        period=MINUTE,
        points=points,
        of=of,
    )


@pytest.mark.parametrize(
    ("states", "expected"),
    [
        ("BBUOO", Verdict.UNKNOWN),
        ("BBOOO", Verdict.OK),
        ("BBBUU", Verdict.BREACH),
    ],
    ids=["2-breach-1-unknown", "2-breach-0-unknown", "3-breach-2-unknown"],
)
def test_three_valued_count(states, expected):
    """3 of 5 under `max below 1`, which a missing series could flip: two
    breach buckets and one unknown are UNKNOWN (the unknown one may breach);
    two and none are OK; three are BREACH whatever the rest. A bucket is
    made unknown by a series the cap refused into it. Falsified by counting
    unknown as ok: 2 + 1 read OK."""
    r = rule("max", "below", 1.0, points=3, of=5)
    w = window(r, max_series=1)
    for k, state in enumerate(states):
        at = T0 + k * MINUTE + 30
        add(w, at, ONE, 0 if state == "B" else 2)
        if state == "U":
            add(w, at, series("g", **{names.POD_NAME: "refused"}), 2)

    for t in range(300, 345, 5):
        add(w, T0 + t, CLOCK, 0)

    found = r.holds(w, T0 + 345)
    assert found.verdict is expected, found.detail
    if expected is Verdict.UNKNOWN:
        assert any("series cap" in reason for reason in found.reasons)


def test_subset_safe_breach_fires_on_partial_evidence():
    """`min below` in the bucket still open, while the seed's `low` is still
    ahead of it: BREACH, since more rows can only lower a minimum. `max
    below` on the same row cannot be decided. Falsified by requiring a
    complete bucket for every reduction: `min below` read UNKNOWN."""
    safe, unsafe = rule("min", "below", 1.0), rule("max", "below", 1.0)
    w = window(safe, unsafe, seeded=True)
    add(w, T0 + 99, ONE, 0)
    assert w.coverage.low > T0 + 100
    assert safe.holds(w, T0 + 100).verdict is Verdict.BREACH
    assert unsafe.holds(w, T0 + 100).verdict is Verdict.UNKNOWN


def test_quiet_stream_reads_unknown_not_ok():
    """Rows stop. Until `high` trails `now` by more than `max_lag` the
    settled window says OK; past it, the rule cannot say OK and reads
    UNKNOWN, naming how long there has been no row. Falsified by dropping
    the lag check: it read OK an hour later."""
    r = rule("max", "below", 1.0)
    w = window(r)
    for t in range(0, 610, 10):
        add(w, T0 + t, ONE, 2)

    # high = 600 − 2 × 15 = 570; max_lag 300.
    assert r.holds(w, T0 + 870).verdict is Verdict.OK
    found = r.holds(w, T0 + 871)
    assert found.verdict is Verdict.UNKNOWN
    assert any(reason.startswith("no row for") for reason in found.reasons)
    assert r.holds(w, T0 + 4200).verdict is Verdict.UNKNOWN


# -- what the round-1 cap cases are on buckets --------------------------------------


def settle(
    r: Threshold, rows: Sequence[tuple[float, float]], *, volume: int = 0
) -> Window:
    """`rows` as (seconds after T0, value) of one series, after `volume` rows
    of other series in the same buckets, then rows of a metric no rule reads
    up to 160 s, so `high` is 130 and bucket [60, 120) is settled."""
    w = window(r)
    for at, value in rows:
        add(w, T0 + at, ONE, value)

    for n in range(volume):
        pod = series("g", **{names.POD_NAME: f"v{n % 8}"})
        add(w, T0 + 95, pod, 1.5, observed=T0 + 80 + n % 30)

    for t in range(100, 170, 10):
        add(w, T0 + t, CLOCK, 0)

    return w


@pytest.mark.parametrize(
    ("reduce", "op", "rows"),
    [
        ("max", "below", [(80, 2), (90, 0)]),
        ("min", "above", [(80, 0), (90, 2)]),
        ("increase", "above", [(30, 10), (80, 0), (90, 1)]),
    ],
    ids=["max-below", "min-above", "increase-baseline-lost"],
)
def test_eviction_cannot_make_a_threshold_hold(reduce, op, rows):
    """The round-1 three, on buckets: each is false on every row, and was
    true once a row cap evicted the one that decides it — a larger value
    under `max below`, a smaller one under `min above`, and the value a fall
    is measured from under `increase above`. Every row reduces into its
    bucket, so 10,000 rows of other series beside them change nothing: OK.
    Falsified by a summary that keeps only the last row to arrive (max-below
    and min-above read BREACH), and by `increase` ignoring the earlier
    bucket's `last` (increase read BREACH)."""
    r = rule(reduce, op, 1.0 if reduce != "increase" else 0.0)
    now = T0 + 165
    assert r.holds(settle(r, rows), now).verdict is Verdict.OK
    found = r.holds(settle(r, rows, volume=10_000), now)
    assert found.verdict is Verdict.OK, found.detail


@pytest.mark.parametrize(
    ("reduce", "op", "rows"),
    [
        ("min", "below", [(80, 2), (90, 0)]),
        ("max", "above", [(80, 0), (90, 2)]),
    ],
    ids=["min-below", "max-above"],
)
def test_eviction_keeps_a_subset_safe_breach(reduce, op, rows):
    """`min below` and `max above` read whatever is held: fewer rows only
    raise a minimum or lower a maximum, so a breach on held rows is real.
    Still BREACH when the bucket is incomplete — below a seed's `low`, or
    marked by a series the cap refused. Falsified by requiring a complete
    bucket for these too: both read UNKNOWN."""
    r = rule(reduce, op, 1.0)
    now = T0 + 100
    below_seed = window(r, seeded=True)
    for at, value in rows:
        add(below_seed, T0 + at, ONE, value)

    assert below_seed.coverage.low > T0 + 60  # the bucket's start
    assert r.holds(below_seed, now).verdict is Verdict.BREACH

    capped = window(r, max_series=1)
    for at, value in rows:
        add(capped, T0 + at, ONE, value)

    add(capped, T0 + 85, series("g", **{names.POD_NAME: "refused"}), 1)
    for t in range(100, 170, 10):
        add(capped, T0 + t, CLOCK, 0)

    assert r.holds(capped, T0 + 165).verdict is Verdict.BREACH


def test_no_cap_turns_a_false_threshold_true():
    """Every sequence of six values in {0, 1, 2} over three series, at every
    series cap, for every reduction and direction, with one and with two
    breaches needed: a capped verdict is UNKNOWN or the whole stream's, so
    a rule that is BREACH capped is BREACH whole. The cap may make a rule
    undecidable; it never makes one fire. Falsified by not marking the
    bucket a refused series had a row in: 3,575 capped verdicts differed,
    608 `min above` and 608 `max below` reading BREACH where the whole
    stream does not, and the rest OK where it breaches."""
    now = T0 + 135
    # Buckets [0, 30), [30, 60), [60, 90); 5 is a series' value before the
    # oldest for `increase` only once its baseline reaches back to it.
    times = (5, 25, 35, 55, 65, 85)
    pods = [series("g", **{names.POD_NAME: pod}) for pod in "abcabc"]
    rules = [
        Threshold(
            name=f"T-{reduce}-{op}-{points}",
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

    def offered(values: Sequence[int], cap: int) -> Window:
        w = window(*rules, max_series=cap)
        for at, s, value in zip(times, pods, values, strict=True):
            add(w, T0 + at, s, value)

        add(w, T0 + 130, CLOCK, 0)
        return w

    manufactured = []
    decided = 0
    for values in itertools.product((0, 1, 2), repeat=len(times)):
        whole = offered(values, 64)
        truth = [r.holds(whole, now).verdict for r in rules]
        for cap in (1, 2):
            part = offered(values, cap)
            for r, t in zip(rules, truth, strict=True):
                mine = r.holds(part, now).verdict
                decided += mine is not Verdict.UNKNOWN
                if mine is not Verdict.UNKNOWN and mine is not t:
                    manufactured.append((r.name, values, cap, mine, t))

    assert manufactured == []
    assert decided > 0


def test_a_window_mid_replay_withholds_what_it_could_make_true():
    """Mid-replay the window holds the older rows and not yet the newer:
    a later, higher value would make a `max below` false. That waits until
    `high` passes the bucket's end; `min below` does not wait. Falsified by
    `high` = `max_at`: `max below` read BREACH on the bucket the replay had
    not finished. (Not UNKNOWN: the settled window, [0, 60), is complete
    and empty, so the rule reads OK there, which is what it is.)"""
    unsafe = rule("max", "below", 1.0, of=2)
    safe = rule("min", "below", 1.0, of=2)
    unsafe.period = safe.period = 30.0
    w = window(unsafe, safe)
    # Taken at 95, observed at 80 (within S): bucket [60, 90), high = 65.
    add(w, T0 + 95, ONE, 0, observed=T0 + 80)
    assert unsafe.holds(w, T0 + 100).verdict is Verdict.OK
    assert safe.holds(w, T0 + 100).verdict is Verdict.BREACH

    add(w, T0 + 125, CLOCK, 0)
    assert unsafe.holds(w, T0 + 125).verdict is Verdict.BREACH


def test_rows_below_a_seed_count_as_lost():
    """A seeded replay starts above rows it never asked for. Here the count
    10 at 30 s is below the seed: the replay delivers 0 then 1, which read
    alone as a rise, and with the 10 as a fall. UNKNOWN while the seed's
    `low` is in the buckets read, and rows after it decide alone. Falsified
    by taking no boundary for a seed (`low` = −∞): the rise was counted and
    the rule read BREACH."""
    increase = rule("increase", "above", 0.0)
    w = window(increase, seeded=True)
    add(w, T0 + 80, ONE, 0)
    add(w, T0 + 90, ONE, 1)
    for t in range(100, 170, 10):
        add(w, T0 + t, CLOCK, 0)

    assert w.coverage.low == T0 + 80 + 30
    found = increase.holds(w, T0 + 165)
    assert found.verdict is Verdict.UNKNOWN, found.detail
    assert any("seed" in reason for reason in found.reasons)

    # Once the seed's boundary is behind the buckets read, rows after it
    # decide alone: 1 in [120, 180), 2 in [180, 240).
    add(w, T0 + 170, ONE, 1)
    add(w, T0 + 230, ONE, 2)
    for t in range(240, 290, 10):
        add(w, T0 + t, CLOCK, 0)

    assert increase.holds(w, T0 + 285).verdict is Verdict.BREACH


def test_a_held_subset_safe_breach_fires_through_a_clock_fault():
    """The documented reading of a clock fault: the faulty row is not
    counted, no bucket of the rule is complete for one ring span, and a
    bucket whose held rows already breach a subset-safe reduction still
    breaches, since the faulty row did not cause it. `min below 1` holds a
    0; a row observed 19 s from its stamp (S = 15) faults: `min below` is
    BREACH, `max above 1`, whose breach would need the faulty 2, is not, and
    `min above` cannot read OK. Falsified by requiring a complete bucket for
    a subset-safe breach (the first assertion read UNKNOWN), and by counting
    the faulty row (`max above` read BREACH)."""
    safe = rule("min", "below", 1.0)
    unsafe_up, unsafe_ok = rule("max", "above", 1.0), rule("min", "above", -1.0)
    w = window(safe, unsafe_up, unsafe_ok)
    add(w, T0 + 80, ONE, 0)
    add(w, T0 + 81, ONE, 2, observed=T0 + 100)  # 19 s from its stamp: a fault
    for r in (safe, unsafe_up, unsafe_ok):
        evidence = w.evidence(r.name)
        assert evidence.faulted(T0 + 100), r.name  # ty: ignore[unresolved-attribute]

    assert safe.holds(w, T0 + 100).verdict is Verdict.BREACH
    assert unsafe_up.holds(w, T0 + 100).verdict is not Verdict.BREACH
    found = unsafe_ok.holds(w, T0 + 100)
    assert found.verdict is Verdict.UNKNOWN
    assert any(reason.startswith("a clock fault") for reason in found.reasons)
