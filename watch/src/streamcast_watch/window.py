"""`Window`: what the alerter remembers of a stream, in memory and bounded.

**A cache, never a copy.** The stream is the only store; this holds a
projection of the rows a rule matches, for as long as the longest rule looks
back, and is rebuilt from the stream's bounded replay on every start. Nothing
is written to disk, so a restarted alerter has nothing to reconcile and
nothing to clean up.

**A projection, not the row.** A decoded metric row is about 3.5 KB in Python
(20,000 rows measured at about 70 MiB), and a rule needs four things from it:
when the broker took it, when it was observed, which series it belongs to and
its number. A `Point` is those four, about 200 bytes. A row no rule matches is
dropped as it arrives.

**Two bounds, and the first to bite wins.** Points older than `horizon`
(by the broker's `streamcast_ts`) go at every `add` and `trim`; past
`max_points`, the oldest goes regardless of age. An eviction inside the
horizon means a rule looks at fewer intervals than it asked for, so a
`Threshold` fires later, never falsely; it is logged once, because it means
`max_points` is set below what the rules need.
"""

from __future__ import annotations

import logging
from collections import deque
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from streamcast_watch import otel

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping

log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class Series:
    """A metric's identity: its name, its service and every attribute.

    Every attribute, so a container's restart count in a recreated pod (a new
    `k8s.pod.uid` under the reused pod name) is a new series rather than a
    reset of the old one.
    """

    name: str
    service: str | None
    attributes: tuple[tuple[str, otel.Scalar | None], ...]
    """Sorted by key, so two rows with the same attributes key one series."""

    def attribute(self, key: str) -> otel.Scalar | None:
        for name, value in self.attributes:
            if name == key:
                return value

        return None

    def label(self) -> str:
        """For a notice: the name and attributes, never a value beyond them."""
        inner = ", ".join(f"{key}={value}" for key, value in self.attributes)
        return f"{self.name}{{{inner}}}"


@dataclass(frozen=True, slots=True)
class Point:
    at: float
    """`streamcast_ts`, in seconds: when the broker took the row."""

    observed: float
    """`time_unix_nano`, in seconds: when the publisher observed the value."""

    series: Series
    value: float | None


def project(ts: int, row: Mapping[str, Any]) -> Point:
    """A metric row and its `streamcast_ts` (microseconds) as a `Point`."""
    attributes = row.get("attributes") or {}
    return Point(
        at=ts / 1e6,
        observed=row["time_unix_nano"] / 1e9,
        series=Series(
            name=row["name"],
            service=row.get("service"),
            attributes=tuple(
                sorted(
                    (str(key), otel.scalar(value)) for key, value in attributes.items()
                )
            ),
        ),
        value=otel.number(row),
    )


class Window:
    """The points the rules on one stream can see, newest last."""

    def __init__(
        self,
        keep: Callable[[Series], bool],
        horizon: float,
        max_points: int,
        started: float,
    ) -> None:
        if horizon <= 0 or max_points < 1:
            msg = f"a window needs a horizon > 0 and max_points >= 1, not {horizon}, {max_points}"
            raise ValueError(msg)

        self.horizon = horizon
        self.max_points = max_points
        self.started = started
        """When this window began watching: the process start, in practice.
        Nothing can have arrived before it, so `Stale` ages from it until a
        row does, and a window that never receives one reads as stale."""
        self._keep = keep
        self._points: deque[Point] = deque()
        self._warned_size = False
        self._warned_unstamped = False

    def __len__(self) -> int:
        return len(self._points)

    def offer(self, ts: int | None, row: Mapping[str, Any], now: float) -> bool:
        """Keep `row` if a rule matches it; True when it was kept.

        A row without `streamcast_ts` (a stream on a log that predates the
        column) is dropped: its age is unknown, and taking the clock at
        receipt instead would make a replayed hour-old heartbeat look fresh,
        which is the one thing a staleness rule must never be told.
        """
        if ts is None:
            if not self._warned_unstamped:
                log.warning(
                    "dropping %s rows without streamcast_ts: their age is unknown",
                    row.get("name"),
                )
                self._warned_unstamped = True

            return False

        point = project(ts, row)
        if not self._keep(point.series):
            return False

        self.add(point, now)
        return True

    def add(self, point: Point, now: float) -> None:
        self._points.append(point)
        while len(self._points) > self.max_points:
            dropped = self._points.popleft()
            if not self._warned_size and dropped.at >= now - self.horizon:
                log.warning(
                    "window full at %d points: evicting inside the %ss horizon, "
                    "so rules see fewer intervals than they ask for",
                    self.max_points,
                    f"{self.horizon:g}",
                )
                self._warned_size = True

        self.trim(now)

    def trim(self, now: float) -> None:
        """Drop the points the horizon no longer covers.

        From the front only, so a re-seeded replay's older rows behind a
        newer one wait for it; `max_points` bounds them meanwhile.
        """
        floor = now - self.horizon
        while self._points and self._points[0].at < floor:
            self._points.popleft()

    def points(self, match: Callable[[Series], bool]) -> Iterator[Point]:
        """The points whose series `match` takes, oldest first."""
        return (point for point in self._points if match(point.series))

    def newest(self, match: Callable[[Series], bool]) -> Point | None:
        """The point `match` takes with the latest `streamcast_ts`.

        By time, not by arrival: a re-seeded replay (a refused resume, a
        recreated stream) appends rows older than ones already here, and
        the last to arrive is then not the newest. A staleness rule told the
        older one would fire on a stream that is fresh.
        """
        newest: Point | None = None
        for point in self.points(match):
            if newest is None or point.at > newest.at:
                newest = point

        return newest
