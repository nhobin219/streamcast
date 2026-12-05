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

**Two bounds, and the first to bite wins, whatever order rows arrive in.**
Points are held in a heap keyed by the broker's `streamcast_ts`, so the oldest
is always the next to go: at every `add` and `trim`, every point older than
`horizon` goes, and past `max_points` the oldest goes regardless of age. A
re-seeded replay (a refused resume, a recreated stream) delivers rows older
than ones already here, and a deque trimmed from its front would keep those
behind a newer point for as long as it stayed; the heap does not. A row that
is already older than the horizon when it arrives is never stored, and the
first such row is logged once: every start replays `replay_rows` offsets,
most of them past the horizon, so this is ordinary and one line says so.

**What the window no longer holds is recorded, so a rule can tell a gap from
a quiet stream.** Two things leave the window short of what the stream says:

* a point removed — by the size cap, or by the time bound when its
  `time_unix_nano` is still inside the horizon (a publisher's clock ahead of
  the broker's) — and
* the rows before a seeded replay, which were never asked for.

`lost_through` is the latest `time_unix_nano` either can have hidden. It is
one number rather than a list of gaps, so it is bounded by construction, and
it is conservative: it says "something at or before this time may be
missing", never which series. It clears once it falls past the horizon,
where no rule looks. `live` says the follower is past its replay's end and
connected, so rows arrive as the broker takes them. `Threshold` reads both
and withholds a verdict a partial window could have made true; see
`rules.Threshold`.
"""

from __future__ import annotations

import heapq
import itertools
import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from streamcast_watch import names, otel

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping

log = logging.getLogger(__name__)


class NotAMetricRow(ValueError):
    """A row the window cannot read as a metric data point.

    Its message is fixed: the row's content is not in it, and it is raised
    with no exception chained, so nothing that logs or walks it can reach a
    value from the row.
    """

    def __init__(self) -> None:
        super().__init__("not a metric data point")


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
        """For a notice: the name and its identifying attributes
        (`names.IDENTITY`), never another attribute's value."""
        inner = ", ".join(
            f"{key}={value}" for key, value in self.attributes if key in names.IDENTITY
        )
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
    """A metric row and its `streamcast_ts` (microseconds) as a `Point`.

    Raises `NotAMetricRow` for a row without the columns a point needs, or
    with one of the wrong type. The broker checks rows against the stream's
    schema, so this is a broker or a proxy that cannot be trusted, and the
    row is dropped rather than read.
    """
    try:
        attributes = row.get("attributes") or {}
        name = row["name"]
        if not isinstance(name, str):
            raise TypeError

        point = Point(
            at=ts / 1e6,
            observed=row["time_unix_nano"] / 1e9,
            series=Series(
                name=name,
                service=row.get("service"),
                attributes=tuple(
                    sorted(
                        (str(key), otel.scalar(value))
                        for key, value in attributes.items()
                    )
                ),
            ),
            value=otel.number(row),
        )
        hash(point.series)
    except (KeyError, TypeError, ValueError, AttributeError):
        point = None

    # Raised outside the `except`, so the original error — whose message can
    # quote the row's value — is not chained as its context.
    if point is None:
        raise NotAMetricRow

    return point


class Window:
    """The points the rules on one stream can see."""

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
        # (streamcast_ts, arrival, point): the arrival number breaks ties, so
        # two points taken in one microsecond never compare as Points.
        self._heap: list[tuple[float, int, Point]] = []
        self._arrivals = itertools.count()
        self._lost_through: float | None = None
        self._live = False
        self._boundary = False
        """A seeded replay began and its first row has not come yet."""
        self._warned_size = False
        self._warned_unstamped = False
        self._warned_expired = False

    def __len__(self) -> int:
        return len(self._heap)

    # -- what the follower says about delivery ------------------------------------

    @property
    def live(self) -> bool:
        """Whether every row the broker has taken is here or on its way: the
        follower is connected and past its replay's end."""
        return self._live

    @property
    def lost_through(self) -> float | None:
        """The latest `time_unix_nano` a missing row can have, or None when
        nothing inside the horizon is missing."""
        return self._lost_through

    def replaying(self, *, seeded: bool) -> None:
        """A subscription was accepted and its replay begins.

        `seeded` when it starts at a seed above the stream's earliest offset,
        so rows below it exist and were never asked for. Their
        `streamcast_ts` is at most that of the first row the replay delivers
        (offsets and stamps rise together), and they were observed before the
        broker took them, so that first row's time bounds them (`add`).
        """
        self._live = False
        self._boundary = self._boundary or seeded

    def caught_up(self, now: float) -> None:
        """The replay is over; rows now arrive as the broker takes them.

        A seeded replay that delivered nothing still hid the rows below its
        seed, taken at any time up to now.
        """
        if self._boundary:
            self._lose(now, now)
            self._boundary = False

        self._live = True

    def interrupted(self) -> None:
        """The connection ended: rows the broker takes from here wait for
        the resume."""
        self._live = False

    # -- points ----------------------------------------------------------------

    def offer(self, ts: int | None, row: Mapping[str, Any], now: float) -> bool:
        """Keep `row` if a rule matches it; True when it was kept.

        A row without `streamcast_ts` (a stream on a log that predates the
        column) is dropped: its age is unknown, and taking the clock at
        receipt instead would make a replayed hour-old heartbeat look fresh,
        which is the one thing a staleness rule must never be told.

        Raises `NotAMetricRow` for a row that is not one.
        """
        if ts is None:
            if not self._warned_unstamped:
                log.warning("dropping rows without streamcast_ts: their age is unknown")
                self._warned_unstamped = True

            return False

        point = project(ts, row)
        if not self._keep(point.series):
            return False

        self.add(point, now)
        return True

    def add(self, point: Point, now: float) -> None:
        self.trim(now)
        if self._boundary:
            self._lose(point.at, now)
            self._boundary = False

        if point.at < now - self.horizon:
            if not self._warned_expired:
                log.info(
                    "dropping rows taken more than %ss ago as they arrive; "
                    "a replay reaching past the window's horizon does this",
                    f"{self.horizon:g}",
                )
                self._warned_expired = True

            self._lose(point.observed, now)
            return

        heapq.heappush(self._heap, (point.at, next(self._arrivals), point))
        while len(self._heap) > self.max_points:
            _, _, dropped = heapq.heappop(self._heap)
            self._lose(dropped.observed, now)
            if not self._warned_size and dropped.at >= now - self.horizon:
                log.warning(
                    "window full at %d points: evicting inside the %ss horizon, "
                    "so rules see fewer intervals than they ask for",
                    self.max_points,
                    f"{self.horizon:g}",
                )
                self._warned_size = True

    def trim(self, now: float) -> None:
        """Drop every point the horizon no longer covers, oldest first."""
        floor = now - self.horizon
        while self._heap and self._heap[0][0] < floor:
            _, _, dropped = heapq.heappop(self._heap)
            self._lose(dropped.observed, now)

        if self._lost_through is not None and self._lost_through <= floor:
            self._lost_through = None

    def _lose(self, observed: float, now: float) -> None:
        """Record that rows observed up to `observed` may be missing; nothing
        is recorded for a time past the horizon, where no rule looks."""
        if observed > now - self.horizon and (
            self._lost_through is None or observed > self._lost_through
        ):
            self._lost_through = observed

    def points(self, match: Callable[[Series], bool]) -> Iterator[Point]:
        """The points whose series `match` takes, oldest `streamcast_ts` first."""
        return (
            point
            for _, _, point in sorted(self._heap, key=lambda entry: entry[:2])
            if match(point.series)
        )

    def newest(self, match: Callable[[Series], bool]) -> Point | None:
        """The point `match` takes with the latest `streamcast_ts`.

        By time, not by arrival: a re-seeded replay (a refused resume, a
        recreated stream) appends rows older than ones already here, and
        the last to arrive is then not the newest. A staleness rule told the
        older one would fire on a stream that is fresh.
        """
        newest: Point | None = None
        for _, _, point in self._heap:
            if match(point.series) and (newest is None or point.at > newest.at):
                newest = point

        return newest
