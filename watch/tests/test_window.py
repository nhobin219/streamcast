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
