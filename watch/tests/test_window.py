"""The window's two bounds: time by `streamcast_ts`, and points."""

from __future__ import annotations

import logging

from streamcast_watch import names
from streamcast_watch.window import Window

T0 = 1_800_000_000.0


def row(n: int, name: str = names.HEARTBEAT) -> dict[str, object]:
    return {
        "time_unix_nano": int((T0 + n) * 1e9),
        "name": name,
        "type": "gauge",
        "value_int": n,
    }


def us(seconds: float) -> int:
    return int(seconds * 1e6)


def test_time_and_point_bounds(caplog):
    w = Window(
        keep=lambda series: series.name == names.HEARTBEAT,
        horizon=60.0,
        max_points=3,
        started=T0,
    )

    # A row no rule matches is not kept at all; nor is one without a stamp.
    assert not w.offer(us(T0), row(0, names.SERVING), T0)
    assert not w.offer(None, row(0), T0)
    assert len(w) == 0

    # Time: a point older than the horizon goes at the next trim.
    for n in (0, 10, 20):
        assert w.offer(us(T0 + n), row(n), T0 + n)

    w.trim(T0 + 65)
    assert [p.value for p in w.points(lambda _s: True)] == [10, 20]

    # Points: past max_points the oldest goes whatever its age, and doing so
    # inside the horizon is logged, once.
    with caplog.at_level(logging.WARNING, logger="streamcast_watch.window"):
        for n in (30, 40, 50):
            w.offer(us(T0 + n), row(n), T0 + n)

    assert [p.value for p in w.points(lambda _s: True)] == [30, 40, 50]
    full = [r for r in caplog.records if "window full" in r.getMessage()]
    assert len(full) == 1

    # Never more than max_points, and nothing older than the horizon.
    for n in range(51, 200):
        w.offer(us(T0 + n), row(n), T0 + n)
        assert len(w) <= 3
        assert all(p.at >= T0 + n - 60 for p in w.points(lambda _s: True))

    # The newest by time, not by arrival.
    w.offer(us(T0 + 150), row(150), T0 + 199)
    newest = w.newest(lambda _s: True)
    assert newest is not None
    assert newest.value == 199


def test_time_bound_holds_whatever_order_rows_arrive_in(caplog):
    """A re-seeded replay delivers rows older than ones already held. The
    review's case: 90 then 0 at 100, horizon 120 — at 150 the floor is 30,
    and 0 must be gone though 90 arrived first. A row already past the
    horizon when it arrives is never held, and that is logged once.
    Falsified by holding points in arrival order rather than the heap: 0
    stayed behind 90 at 150. Falsified by keeping a row that arrives
    already expired: 20 and 25 stayed."""
    w = Window(keep=lambda _s: True, horizon=120.0, max_points=10, started=T0)
    w.offer(us(T0 + 90), row(90), T0 + 100)
    w.offer(us(T0 + 0), row(0), T0 + 100)
    w.offer(us(T0 + 60), row(60), T0 + 100)
    assert [p.value for p in w.points(lambda _s: True)] == [0, 60, 90]

    w.trim(T0 + 150)
    assert [p.value for p in w.points(lambda _s: True)] == [60, 90]

    with caplog.at_level(logging.INFO, logger="streamcast_watch.window"):
        assert w.offer(us(T0 + 20), row(20), T0 + 150)  # matched, then dropped
        w.offer(us(T0 + 25), row(25), T0 + 150)

    assert [p.value for p in w.points(lambda _s: True)] == [60, 90]
    expired = [r for r in caplog.records if "as they arrive" in r.getMessage()]
    assert len(expired) == 1

    # Interleaved old and new, at every step: nothing past the horizon stays.
    for n in range(200):
        now = T0 + 200 + n
        at = now - (n * 37) % 300  # some fresh, some past the horizon
        w.offer(us(at), row(n), now)
        assert len(w) <= 10
        assert all(p.at >= now - 120 for p in w.points(lambda _s: True)), n
