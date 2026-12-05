"""The window: per-rule evidence, bounded, and coverage on the observation clock.

No clock is read: each test offers rows at the receipt times it means and asks
a rule about one `now`.
"""

from __future__ import annotations

import itertools
import logging
import random
from collections.abc import Sequence

import pytest
from streamcast_watch import names
from streamcast_watch.config import Settings
from streamcast_watch.rules import Match, Rule, Stale, Threshold, Verdict
from streamcast_watch.window import Buckets, Newest, Point, Series, Watched, Window

T0 = 1_800_000_000.0
"""A multiple of every period here, so bucket edges fall on round offsets."""


def build(rules: Sequence[Rule], *, seeded: bool | None = False, **settings) -> Window:
    """A window holding `rules`' evidence. `seeded` False starts an epoch at
    EARLIEST, True at a seed above it; None starts none (the process start)."""
    bounds = Settings(**settings)
    w = Window(
        [Watched(r.name, r.match, r.evidence(bounds)) for r in rules],
        max_skew=bounds.max_skew,
        max_lag=bounds.max_lag,
        started=T0,
    )
    if seeded is not None:
        w.new_epoch(seeded=seeded)

    return w


def threshold(
    reduce: str,
    op: str,
    value: float = 1.0,
    *,
    metric: str = "target",
    period: float = 60.0,
    points: int = 1,
    of: int = 1,
    name: str | None = None,
) -> Threshold:
    return Threshold(
        name=name or f"{metric}-{reduce}-{op}-{points}",
        stream="m",
        match=Match(name=metric),
        reduce=reduce,
        op=op,
        value=value,
        period=period,
        points=points,
        of=of,
    )


def series(metric: str = "target", **identity: str) -> Series:
    return Series(metric, None, tuple(sorted(identity.items())))


def offer(
    w: Window,
    at: float,
    value: float,
    *,
    observed: float | None = None,
    s: Series | None = None,
    now: float | None = None,
) -> bool:
    """A row taken at T0 + `at`, observed at T0 + `observed` (default `at`),
    received at T0 + `now` (default `at`)."""
    return w.add(
        Point(
            at=T0 + at,
            observed=T0 + (at if observed is None else observed),
            series=s or series(),
            value=value,
        ),
        T0 + (at if now is None else now),
    )


def verdict(rule: Rule, w: Window, now: float) -> Verdict:
    return rule.holds(w, T0 + now).verdict


def buckets(w: Window, rule: Rule) -> Buckets:
    evidence = w.evidence(rule.name)
    assert isinstance(evidence, Buckets)
    return evidence


# -- bounds ----------------------------------------------------------------------------


def test_time_and_point_bounds(caplog):
    """`Stale` keeps one number; a `Threshold` at most `max_series` × its ring
    of summaries, all inside the ring; a row no rule matches and a row
    without `streamcast_ts` keep nothing. Falsified by never deleting a
    bucket below the ring: the summaries held passed `max_series` × ring."""
    silent = Stale(
        name="Silent", stream="m", match=Match(name=names.HEARTBEAT), after=180.0
    )
    rule = threshold("max", "above", metric="g")
    w = build([silent, rule], max_series=4)
    ev = buckets(w, rule)
    ring = rule.ring(Settings())
    assert ring == 10

    # A row no rule matches is not kept at all; nor is one without a stamp.
    assert not offer(w, 0, 1, s=series(names.SERVING))
    beat = {"time_unix_nano": int(T0 * 1e9), "name": names.HEARTBEAT, "type": "gauge"}
    assert not w.offer(None, beat, T0)
    assert len(ev) == 0
    newest = w.evidence("Silent")
    assert isinstance(newest, Newest) and newest.at is None

    # Six series, a row each every 10 s for two hours: never more than
    # max_series × ring, and nothing below the ring.
    for t in range(0, 7200, 10):
        for i in range(6):
            offer(w, t, i, s=series("g", **{names.POD_NAME: f"p{i}"}))

        assert len(ev) <= 4 * ring
        assert ev.floor is not None
        assert all(k >= ev.floor for _, k in ev.summaries())

    assert len(ev.series()) == 4

    # The newest by time, not by arrival: a replay's older row changes nothing.
    offer(w, 7190, 1, s=series(names.HEARTBEAT), now=7190)
    offer(w, 100, 1, s=series(names.HEARTBEAT), now=7195)
    assert newest.at == T0 + 7190


def test_one_summary_per_series_per_bucket():
    """Ten thousand rows of one series in one bucket are one summary. Rows of
    100 series, observed anywhere in an hour and arriving in random order
    from fixed seeds, never take more than `max_series` × ring. Falsified by
    keeping raw rows (a summary per row): 10,000 summaries, and past the
    bound."""
    rule = threshold("max", "above", period=60.0)
    w = build([rule])
    ev = buckets(w, rule)
    for i in range(10_000):
        offer(w, i * 0.006, i % 7, now=60)

    assert len(ev) == 1

    wide = Settings(max_skew=3600.0, max_series=8)
    ring = rule.ring(wide)
    for seed in range(5):
        rows = random.Random(seed)
        w = build([rule], max_skew=3600.0, max_series=8)
        ev = buckets(w, rule)
        now = 3600.0
        for n in range(2000):
            now += rows.random()
            observed = now - rows.uniform(0, 3600)
            s = series(**{names.POD_NAME: f"p{rows.randrange(100)}"})
            offer(w, observed, n, s=s, now=now)
            assert len(ev) <= 8 * ring, (seed, n)


def test_reduction_ignores_order_and_duplicates():
    """`min`, `max` and `last` by observation time: any permutation of the
    same rows, each row once or twice, gives the same summaries, two values
    observed at one instant included. Falsified by taking `last` by arrival:
    permutations disagreed."""
    rule = threshold("increase", "above", period=30.0)
    rows = [
        (series(**{names.POD_NAME: pod}), observed, value)
        for pod, observed, value in [
            ("a", 1, 5),
            ("a", 7, 2),
            ("a", 7, 9),
            ("a", 20, 1),
            ("a", 31, 4),
            ("b", 3, 8),
            ("b", 29, 3),
            ("b", 45, 6),
            ("b", 44, 7),
        ]
    ]

    def summaries(order):
        w = build([rule], max_skew=3600.0)
        for s, observed, value in order:
            offer(w, 0, value, observed=observed, s=s, now=60)

        return buckets(w, rule).summaries()

    expected = summaries(rows)
    assert len(expected) == 4
    shuffle = random.Random(7)
    for _ in range(50):
        order = rows * shuffle.choice((1, 2))
        shuffle.shuffle(order)
        assert summaries(order) == expected


def test_ring_drops_what_no_interval_reads_in_any_arrival_order():
    """The round-1 case: a re-seeded replay delivers 90, then 0. At 150 the
    ring no longer holds bucket 0, though 90 arrived first; and a row whose
    bucket is already below the ring is dropped as it arrives. Falsified by
    pruning in arrival order (stopping at the first bucket still held): 0
    stayed."""
    # period 10, of 1, max_lag 70, S 1: a ring of 12 buckets, 120 s.
    rule = threshold("min", "below", period=10.0)
    w = build([rule], max_skew=1.0, max_lag=70.0)
    ev = buckets(w, rule)
    assert ev.ring == 12
    offer(w, 90, 90, now=100)
    w.new_epoch(seeded=True)  # refused, re-seeded: older rows come next
    offer(w, 0, 0, now=100)
    held = {k - int(T0 / 10) for _, k in ev.summaries()}
    assert held == {0, 9}

    w.trim(T0 + 150)
    assert {k - int(T0 / 10) for _, k in ev.summaries()} == {9}

    offer(w, 20, 20, now=150)  # bucket 2, below the ring's floor of 4
    assert {k - int(T0 / 10) for _, k in ev.summaries()} == {9}


def test_series_cap_refuses_new_series_and_says_so(caplog):
    """Series 65 is refused: the 64 held are untouched, the bucket it had a
    row in is marked, a rule a missing series could flip (`max below`) is
    UNKNOWN, and a subset-safe breach on the held rows (`min below`) is
    still BREACH. Logged once per rule. Falsified by evicting the oldest
    series instead (series 0 gone, series 65 held), and by not marking the
    bucket (`max below` read BREACH, which the whole stream is not)."""
    unsafe = threshold("max", "below", name="unsafe")
    safe = threshold("min", "below", name="safe")
    w = build([unsafe, safe])
    pods = [series(**{names.POD_NAME: f"p{i}"}) for i in range(67)]
    for s in pods[:64]:
        offer(w, 70, 0.5, s=s)

    before = buckets(w, unsafe).summaries()
    with caplog.at_level(logging.WARNING, logger="streamcast_watch.window"):
        for s in pods[64:]:
            offer(w, 80, 5, s=s)

    assert buckets(w, unsafe).summaries() == before
    assert len(before) == 64
    assert {label for label, _ in before} == {s.label() for s in pods[:64]}
    refused = [r for r in caplog.records if "refusing a new series" in r.getMessage()]
    assert len(refused) == 2  # once per rule, not per row

    for t in range(90, 200, 10):
        offer(w, t, 0, s=series("clock"))  # coverage, from a metric no rule reads

    found = unsafe.holds(w, T0 + 200)
    assert found.verdict is Verdict.UNKNOWN, found.detail
    assert any("series cap" in reason for reason in found.reasons)
    assert verdict(safe, w, 200) is Verdict.BREACH
    assert buckets(w, unsafe).marks == {int(T0 / 60) + 1}


# -- volume on one metric never withholds another's ---------------------------------


def test_volume_on_another_metric_never_withholds():
    """Round 2, finding 1: `busy` every second and `target` = 0 every ten,
    for an hour, both watched, each rule capped at one series. `max below
    1` on `target` is BREACH at every evaluation from 90 s to 3600 s, and
    never UNKNOWN. Falsified by one stream-wide store (every rule's evidence
    fed every row): from 90 s on it read UNKNOWN, the busy series refused
    into its buckets."""
    target = threshold("max", "below", name="target")
    busy = threshold("max", "above", 100.0, metric="busy", name="busy")
    w = build([target, busy], max_series=1)
    seen = []
    for t in range(3601):
        if t % 10 == 0:
            offer(w, t, 0)

        offer(w, t, 1, s=series("busy"))
        if t >= 90 and t % 15 == 0:
            seen.append(verdict(target, w, t))

    assert len(seen) == 235
    assert set(seen) == {Verdict.BREACH}


# -- coverage: the seed's lower edge, and delivery's upper edge -------------------------


@pytest.mark.parametrize("skew", [15.0, 1.0], ids=["S=15", "S=1"])
def test_seed_with_publisher_skew_never_alarms(skew, caplog):
    """Round 2, finding 2, with its 1.5 s of publisher skew, moved 20 s so a
    bucket edge (120) falls between the first retained row's stamp (119.5)
    and the omitted row's observation (120.1). The omitted row (taken 119,
    observed 120.1, value 2) is below the seed; the first retained one is
    (119.5, 121, 0). The whole stream is OK. At S = 15 the seeded window is
    UNKNOWN, by the seed; at S = 1 the retained row is a clock fault: not
    counted, UNKNOWN, logged. Falsified by `low` = the first row's stamp,
    without 2S: at S = 15 the seeded window read BREACH."""
    rule = threshold("max", "below")
    rows = [(119.0, 120.1, 2.0), (119.5, 121.0, 0.0)]

    def follow(w: Window, delivered: list[tuple[float, float, float]]) -> None:
        for at, observed, value in delivered:
            offer(w, at, value, observed=observed, now=120)

        for t in range(130, 240, 10):
            offer(w, t, 0, s=series("busy"))

    whole = build([rule], max_skew=skew)
    follow(whole, rows if skew == 15.0 else [])
    seeded = build([rule], seeded=True, max_skew=skew)
    with caplog.at_level(logging.WARNING, logger="streamcast_watch.window"):
        follow(seeded, rows[1:])

    found = rule.holds(seeded, T0 + 240)
    assert found.verdict is Verdict.UNKNOWN, found.detail
    if skew == 15.0:
        assert verdict(rule, whole, 240) is Verdict.OK
        assert any("seed" in reason for reason in found.reasons)
    else:
        assert len(buckets(seeded, rule)) == 0, "a clock fault is never reduced"
        assert any("clock fault" in reason for reason in found.reasons)
        faults = [r for r in caplog.records if "clock fault" in r.getMessage()]
        assert len(faults) == 1


S = 10.0
GRID = [
    # (taken, observed), in offset order, every clock within S: publisher
    # skews of ±S, and the broker's clock stepping back by S twice.
    (40, 30),
    (55, 65),
    (85, 95),  # below a seed at the next row, and observed past its edge
    (75, 70),  # a step back of S
    (100, 100),
    (90, 80),  # a step back of S, observed S before: undelivered after 100
    (110, 120),
    (125, 115),
    (150, 150),
]
NOW = 160.0
RULES = [
    threshold(reduce, op, 1.0, period=30.0, points=points, of=3)
    for reduce in ("min", "max", "increase")
    for op in ("below", "above")
    for points in (1, 2)
]


def grid_window(rows, *, seeded: bool) -> Window:
    w = build(RULES, seeded=seeded, max_skew=S)
    for (at, observed), value in rows:
        offer(w, at, value, observed=observed, now=NOW)

    return w


def verdicts(w: Window) -> list[Verdict]:
    return [verdict(rule, w, NOW) for rule in RULES]


def test_seed_grid_never_manufactures_a_breach():
    """For every seed position over the grid, and every assignment of 0 or 2
    to its rows, for all twelve reduce/op/points variants: the seeded
    verdict is UNKNOWN or the whole stream's, so BREACH only if the whole
    stream breaches. Falsified by `low` = the first row's stamp + S (one S):
    the step at the fourth row put an omitted row in a bucket the seeded
    window took as complete, and 56 seeded verdicts differed from the whole
    stream's."""
    wrong = []
    decided = 0
    for values in itertools.product((0.0, 2.0), repeat=len(GRID)):
        rows = list(zip(GRID, values, strict=True))
        truth = verdicts(grid_window(rows, seeded=False))
        for seed in range(1, len(rows) + 1):
            mine = verdicts(grid_window(rows[seed:], seeded=True))
            decided += sum(v is not Verdict.UNKNOWN for v in mine)
            wrong += [
                (rule.name, m.value, t.value, values, seed)
                for rule, m, t in zip(RULES, mine, truth, strict=True)
                if m is not Verdict.UNKNOWN and m is not t
            ]

    assert wrong == []
    assert decided > 0, "vacuous: every seeded verdict was UNKNOWN"


def test_undelivered_rows_cannot_complete_a_bucket():
    """For every delivered prefix of the same grid, from EARLIEST: every
    bucket the prefix takes as complete (after `low`, ending by `high`)
    holds exactly the whole stream's summaries, and the prefix reads BREACH
    only if the whole stream does. (Not "UNKNOWN or the whole stream's
    verdict": a prefix's OK is about its own settled window, which ends
    before the whole stream's, so a one-row prefix reads OK at 160 while
    the whole breaches in buckets the prefix has not reached. That is a
    later verdict, not a false one.) Falsified by `high` = `max_at` and by
    `high` = `max_at − S`: the row taken at 90 after the one at 100,
    observed at 80, belonged to a bucket the prefix took as complete (7,746
    and 6,288 mismatches)."""
    wrong = []
    compared = 0
    for values in itertools.product((0.0, 2.0), repeat=len(GRID)):
        rows = list(zip(GRID, values, strict=True))
        whole = grid_window(rows, seeded=False)
        truth = verdicts(whole)
        held = {rule.name: buckets(whole, rule).summaries() for rule in RULES}
        for end in range(len(rows)):
            part = grid_window(rows[:end], seeded=False)
            cov = part.coverage
            for rule, mine, t in zip(RULES, verdicts(part), truth, strict=True):
                if mine is Verdict.BREACH and t is not Verdict.BREACH:
                    wrong.append((rule.name, "BREACH", t.value, values, end))

                for (label, k), summary in held[rule.name].items():
                    if k * 30.0 > cov.low and (k + 1) * 30.0 <= cov.high:
                        compared += 1
                        if buckets(part, rule).summaries().get((label, k)) != summary:
                            wrong.append((rule.name, k, values, end))

    assert wrong == []
    assert compared > 0, "vacuous: no prefix took a held bucket as complete"


# -- the clock bound, checked on every row ---------------------------------------------


@pytest.mark.parametrize("check", ["publisher", "ahead", "step"])
def test_clock_beyond_bound_is_a_fault_not_evidence(check, caplog):
    """Each of the three checks: the row is not reduced, the rule it matches
    is UNKNOWN for its ring span and then OK again, and the fault is logged
    once however many faulty rows the episode has. A step back reaches every
    rule on the stream; a publisher's or an ahead stamp only the rules that
    match it. Falsified by reducing the faulty row: its 0 reached the
    summaries and `min below 1` read BREACH."""
    skew = 5.0
    rule = threshold("min", "below")
    other = threshold("min", "below", metric="other")
    w = build([rule, other], max_skew=skew)
    span = buckets(w, rule).span
    assert span == 600.0

    def regular(start: int, end: int) -> None:
        for t in range(start, end, 10):
            offer(w, t, 2)
            offer(w, t, 2, s=series("other"))

    regular(0, 300)
    assert verdict(rule, w, 300) is Verdict.OK
    held = buckets(w, rule).summaries()

    fault = {
        "publisher": {"at": 300.0, "observed": 300.0 + skew + 1, "now": 300.0},
        "ahead": {"at": 300.0 + skew + 1, "observed": 300.0 + skew + 1, "now": 300.0},
        "step": {"at": 290.0 - skew - 1, "observed": 290.0 - skew - 1, "now": 300.0},
    }[check]
    with caplog.at_level(logging.WARNING, logger="streamcast_watch.window"):
        for _ in range(3):
            offer(w, fault["at"], 0, observed=fault["observed"], now=fault["now"])

    assert buckets(w, rule).summaries() == held
    faults = [r for r in caplog.records if "clock fault" in r.getMessage()]
    assert len(faults) == 1

    regular(300, 1000)
    found = rule.holds(w, T0 + 300 + span - 1)
    assert found.verdict is Verdict.UNKNOWN
    assert any("clock fault" in reason for reason in found.reasons)
    assert verdict(other, w, 300 + span - 1) is (
        Verdict.UNKNOWN if check == "step" else Verdict.OK
    )
    assert verdict(rule, w, 300 + span) is Verdict.OK


def test_refused_resume_starts_a_new_epoch():
    """After a refused resume (`evicted`) the follower re-seeds at the
    earliest offset still served, so the new epoch replays rows older than
    the ones the old epoch ended on; the window starts a new epoch
    (`test_follow` checks the follower tells it). Nothing is complete until
    the new epoch's first row has come and its `low` has left the settled
    window, however complete the old epoch was; then the replay decides
    alone. Falsified by keeping `max_at` across the re-seed (the replayed
    rows read as a broker clock stepping back, and the rule stayed UNKNOWN
    for a ring span), and by keeping `low` (OK once the first row came)."""
    rule = threshold("max", "below")
    w = build([rule])
    for t in range(0, 600, 10):
        offer(w, t, 2)

    assert verdict(rule, w, 600) is Verdict.OK

    w.new_epoch(seeded=True)
    assert verdict(rule, w, 600) is Verdict.UNKNOWN

    # The re-seed replays from 300, received from 600 on: `low` is 300 + 30.
    seen = {}
    for t in range(300, 900, 10):
        now = max(t, 600)
        offer(w, t, 2, now=now)
        seen[t] = verdict(rule, w, now)

    # The settled bucket must start after 330: [360, 420), settled once
    # `high` = t − 30 reaches 420.
    assert {v for t, v in seen.items() if t < 450} == {Verdict.UNKNOWN}
    assert {v for t, v in seen.items() if t >= 450} == {Verdict.OK}
