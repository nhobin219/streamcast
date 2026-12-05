"""`Window`: what the alerter knows of a stream, in memory and bounded.

**A cache, never a copy.** The stream is the only store. A window holds, for
each rule on its stream, the reduction that rule reads — never a row — and is
rebuilt from the stream's bounded replay on every start. Nothing is written to
disk, so a restarted alerter has nothing to reconcile and nothing to clean up.

**Evidence per rule, not per stream.** Each rule declares what it keeps
(`Rule.evidence()`), and a row reaches only the evidence of the rules that
match it; a row no rule matches is dropped as it arrives. So no rule's traffic
can touch another rule's evidence, and nothing is ever evicted to make room:

* `Newest` (`Stale`) is one number, the newest matching
  `min(streamcast_ts, receipt)`. Clamped to receipt, so a broker clock that
  runs ahead can never make a heartbeat look fresher than its arrival.
* `Buckets` (`Threshold`) is, per series, a ring of `period`-aligned buckets
  keyed by `time_unix_nano`, each holding `min`, `max` and `last` (the value
  at the greatest observation time). Those three are idempotent and
  independent of arrival order, so a re-seed's duplicates and an
  out-of-order replay cannot change them; `count` and `first` are not kept,
  because nothing reads them and `count` is not idempotent. Memory is
  `max_series` × the ring, whatever arrives.

**Completeness is tracked on the observation clock** (`Coverage`), between a
`low` and a `high` edge derived from the broker's `streamcast_ts`, with
`max_skew` (S) counted twice: once for the publisher against the broker, once
for a broker clock step. Every delivered row carries both stamps, so the
bound is checked on every row rather than assumed (`Window.add`); a row that
fails it is a clock fault, which is not counted and leaves no bucket of the
rules it reaches complete for one ring span. A bucket those rules' held rows
already breach with a subset-safe reduction (`min below`, `max above`)
still breaches through a fault: fewer rows can only raise a minimum or lower
a maximum, and the faulty row, which is not counted, did not cause it.

* `high = max_at − 2S`, `max_at` being the greatest `streamcast_ts`
  delivered in this epoch. Delivery is gapless in offset order (`Follower`),
  so an undelivered row has a higher offset, hence a stamp at least
  `max_at − S` (the step check), hence an observation time at least
  `max_at − 2S`. Every row observed before `high` has been delivered.
* `low` covers the rows below a seed, which are never seen: `+∞` before the
  epoch's first row, then that row's `streamcast_ts + 2S`, and `−∞` when the
  seed is `EARLIEST`. A row below the seed has a stamp at most the first
  row's plus S — the one relation S bounds that cannot be checked, because
  those rows are never delivered — and an observation time at most S later.
"""

from __future__ import annotations

import hashlib
import logging
import math
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from streamcast_watch import names, otel

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

log = logging.getLogger(__name__)

LABEL_MAX: Final = 256
"""Characters a series' label may take in a notice or a log line. Identity
attributes are the publisher's values, of any length; a notice names a series,
it does not reproduce whatever was sent."""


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

    def key(self) -> bytes:
        """A 16-byte digest of the full identity: what `Buckets` keys a series
        by, so a series' own attributes are not held beside its numbers."""
        text = repr((self.name, self.service, self.attributes))
        return hashlib.blake2b(
            text.encode("utf-8", "surrogatepass"), digest_size=16
        ).digest()

    def label(self) -> str:
        """For a notice: the name and its identifying attributes
        (`names.IDENTITY`), never another attribute's value, and at most
        `LABEL_MAX` characters."""
        inner = ", ".join(
            f"{key}={value}" for key, value in self.attributes if key in names.IDENTITY
        )
        label = f"{self.name}{{{inner}}}"
        return label if len(label) <= LABEL_MAX else label[: LABEL_MAX - 1] + "…"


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


# -- evidence: what one rule keeps ---------------------------------------------------


class Evidence(ABC):
    """What one rule keeps of its stream, fed by the `Window`."""

    @abstractmethod
    def add(self, point: Point, now: float) -> None:
        """A matching row within the clock bound, received at `now`."""

    @abstractmethod
    def fault(self, point: Point | None, now: float) -> bool:
        """A row beyond the clock bound: `point` when this rule matches it,
        None for a broker clock step, which reaches every rule on the stream.
        True when it starts a fault episode for this rule."""

    def trim(self, now: float) -> None:  # noqa: B027
        """Drop what no evaluation at or after `now` reads."""


class Newest(Evidence):
    """`Stale`'s evidence: one number, the newest matching
    `min(streamcast_ts, receipt)`.

    A faulty row still counts, clamped like any other: its receipt is a fact
    of this process, and a stale verdict only needs a lower bound on the
    newest row.
    """

    def __init__(self) -> None:
        self.at: float | None = None

    def add(self, point: Point, now: float) -> None:
        self._note(min(point.at, now))

    def fault(self, point: Point | None, now: float) -> bool:
        if point is not None:
            self._note(min(point.at, now))

        return False

    def _note(self, at: float) -> None:
        if self.at is None or at > self.at:
            self.at = at


@dataclass(slots=True)
class Summary:
    """One series' rows in one bucket: `min`, `max`, and `last`, the value at
    the greatest observation time. Two values observed at the same instant
    keep the larger as `last`, so the summary depends on which rows arrived,
    never on their order or how often."""

    low: float
    high: float
    last: float
    last_observed: float

    def merge(self, value: float, observed: float) -> None:
        self.low = min(self.low, value)
        self.high = max(self.high, value)
        if observed > self.last_observed or (
            observed == self.last_observed and value > self.last
        ):
            self.last = value
            self.last_observed = observed


@dataclass(slots=True)
class Held:
    """A series a `Buckets` holds: its label for notices, and its buckets by
    index (`floor(time_unix_nano / period)`)."""

    label: str
    buckets: dict[int, Summary]


class Buckets(Evidence):
    """`Threshold`'s evidence: per series, a ring of `period`-aligned buckets.

    **The ring** is `ring` bucket indexes ending with the highest a row within
    the clock bound can reach, `floor((now + 2S) / period)`. It moves forward
    with `now` and never back (`floor` only rises), and a bucket below it is
    pruned by its index, whatever order rows arrived in. A row whose bucket is
    already below the ring is dropped as it arrives: no interval a verdict
    reads can hold it. A bucket below the ring is unknown to every verdict.

    **The series cap**, `max_series`: a new series past it is refused, held
    series are untouched, and the bucket the refused row belonged to is
    marked, so a verdict that a missing series could flip cannot be decided
    on it. A refusal is logged once per episode (while any mark is in the
    ring). A series retires when its last bucket leaves the ring.

    **A clock fault** leaves no bucket of the rule complete for one ring span
    from the moment it was received (`faulted`): it reads OK on nothing and
    breaches on nothing but held rows a subset-safe reduction already
    breaches (`Threshold`).
    """

    def __init__(
        self,
        *,
        rule: str,
        period: float,
        ring: int,
        max_series: int,
        max_skew: float,
    ) -> None:
        self.rule = rule
        self.period = period
        self.ring = ring
        self.max_series = max_series
        self.max_skew = max_skew
        self.floor: int | None = None
        """The lowest bucket index the ring holds; None before any `trim`."""

        self.marks: set[int] = set()
        """Bucket indexes a refused series had a row in."""

        self.fault_until: float | None = None
        self.newest: float | None = None
        """Newest accepted matching stamp in this epoch, for warm-up progress."""
        self._series: dict[bytes, Held] = {}
        self._warned_cap = False

    @property
    def span(self) -> float:
        """The ring's length in seconds: how long a clock fault lasts."""
        return self.ring * self.period

    def __len__(self) -> int:
        """Summaries held, across every series."""
        return sum(len(held.buckets) for held in self._series.values())

    def series(self) -> list[Held]:
        return list(self._series.values())

    def summaries(self) -> dict[tuple[str, int], Summary]:
        """Every summary held, by series label and bucket index: for a notice
        and a test, never for a verdict, which reads `series()`."""
        return {
            (held.label, k): summary
            for held in self._series.values()
            for k, summary in held.buckets.items()
        }

    def faulted(self, now: float) -> bool:
        return self.fault_until is not None and now < self.fault_until

    def held(self, k: int) -> bool:
        """Whether bucket `k` is inside the ring."""
        return self.floor is None or k >= self.floor

    def index(self, observed: float) -> int:
        return math.floor(observed / self.period)

    # -- feeding ------------------------------------------------------------------

    def add(self, point: Point, now: float) -> None:
        if point.value is None:
            return  # a histogram or an empty point: no number to reduce

        self.trim(now)
        k = self.index(point.observed)
        if not self.held(k):
            return

        key = point.series.key()
        held = self._series.get(key)
        if held is None:
            if len(self._series) >= self.max_series:
                self._refuse(point, k)
                return

            held = Held(point.series.label(), {})
            self._series[key] = held

        self.newest = max(
            -math.inf if self.newest is None else self.newest, min(point.at, now)
        )
        summary = held.buckets.get(k)
        if summary is None:
            held.buckets[k] = Summary(
                point.value, point.value, point.value, point.observed
            )
        else:
            summary.merge(point.value, point.observed)

    def fault(self, point: Point | None, now: float) -> bool:
        new = not self.faulted(now)
        until = now + self.span
        if self.fault_until is None or until > self.fault_until:
            self.fault_until = until

        return new

    def _refuse(self, point: Point, k: int) -> None:
        if not self.marks and not self._warned_cap:
            log.warning(
                "%s: refusing a new series, %s: %d series held, max_series; "
                "the intervals it had rows in cannot be decided while they "
                "are in the ring; logged once while any is",
                self.rule,
                point.series.label(),
                self.max_series,
            )
            self._warned_cap = True

        self.marks.add(k)

    def trim(self, now: float) -> None:
        floor = math.floor((now + 2 * self.max_skew) / self.period) - self.ring + 1
        if self.floor is not None and floor <= self.floor:
            return

        self.floor = floor
        for key, held in list(self._series.items()):
            for k in [k for k in held.buckets if k < floor]:
                del held.buckets[k]

            if not held.buckets:
                del self._series[key]  # retired: no bucket left in the ring

        self.marks = {k for k in self.marks if k >= floor}
        if not self.marks:
            self._warned_cap = False


# -- coverage: what delivery says, per stream ----------------------------------------


class Coverage:
    """A stream's delivery in observation time, in four numbers: `epoch`,
    `low`, `max_at`, and `high` derived from it. A row observed after `low`
    and before `high` has been delivered, if every clock is within S."""

    def __init__(self, max_skew: float, max_lag: float) -> None:
        self.max_skew = max_skew
        self.max_lag = max_lag
        self.epoch = 0
        self.low = math.inf
        """Before any seed is accepted nothing is known, so nothing is
        complete: the same state as a seed whose first row has not come."""

        self.max_at: float | None = None

    @property
    def high(self) -> float:
        if self.max_at is None:
            return -math.inf

        return self.max_at - 2 * self.max_skew

    def settled(self, now: float) -> bool:
        """Whether `high` is within `max_lag` of `now`: a rule may read OK."""
        return now - self.high <= self.max_lag

    def new_epoch(self, *, seeded: bool) -> None:
        """A subscription began at a seed rather than a resume. `seeded` when
        rows below it may exist and will never be delivered."""
        self.epoch += 1
        self.low = math.inf if seeded else -math.inf
        self.max_at = None

    def delivered(self, at: float, *, trusted: bool) -> None:
        """A row taken at `at` was delivered. Its stamp bounds the rows below
        the seed if it is the epoch's first, and moves `high` only if the
        broker's clock passed both broker checks on it."""
        if self.low == math.inf:
            self.low = at + 2 * self.max_skew

        if trusted and (self.max_at is None or at > self.max_at):
            self.max_at = at


@dataclass(frozen=True, slots=True)
class Watched:
    """One rule as its window sees it: its name, what it matches, and what it
    keeps."""

    rule: str
    match: Callable[[Series], bool]
    evidence: Evidence


class Window:
    """One stream's coverage, and the evidence of every rule on it."""

    def __init__(
        self,
        watched: Sequence[Watched],
        *,
        max_skew: float,
        max_lag: float,
        started: float,
    ) -> None:
        if max_skew < 0 or max_lag <= 0:
            msg = "a window needs max_skew >= 0 and max_lag > 0"
            raise ValueError(msg)

        self.max_skew = max_skew
        self.started = started
        """When this window began watching: the process start, in practice.
        Nothing can have arrived before it, so `Stale` ages from it until a
        row does, and a window that never receives one reads as stale."""
        self.coverage = Coverage(max_skew, max_lag)
        self.live = False
        """Whether the follower is connected and past its replay's end. For
        `Follower.describe` only: no verdict reads it; `coverage` is what a
        verdict trusts."""
        self.replayed = False
        """Whether a replay has ended since this window started: every row the
        stream held when the follower first subscribed has been delivered.
        Set with `live` and never cleared, so a drop after the replay's end
        does not hide that it ended. The `Alerter` reads it to know that
        what an earlier process announced has all arrived."""
        self._watched = tuple(watched)
        self._evidence = {w.rule: w.evidence for w in self._watched}
        if len(self._evidence) != len(self._watched):
            msg = "two entries in one window have the same name"
            raise ValueError(msg)

        self._warned_unstamped = False

    def evidence(self, rule: str) -> Evidence:
        return self._evidence[rule]

    def new_epoch(self, *, seeded: bool) -> None:
        """The follower's subscription at a new seed was accepted
        (`Coverage.new_epoch`). A resume after a drop is gapless, says
        nothing, and keeps the epoch."""
        self.coverage.new_epoch(seeded=seeded)
        for w in self._watched:
            if isinstance(w.evidence, Buckets):
                w.evidence.newest = None

    def trim(self, now: float) -> None:
        for w in self._watched:
            w.evidence.trim(now)

    # -- rows ---------------------------------------------------------------------

    def offer(self, ts: int | None, row: Mapping[str, Any], now: float) -> bool:
        """Take a delivered row received at `now`; True when a rule matched it.

        A row without `streamcast_ts` (a stream on a log that predates the
        column) is dropped and moves no coverage: its age is unknown, and
        taking the clock at receipt instead would make a replayed hour-old
        heartbeat look fresh, which is the one thing a staleness rule must
        never be told.

        Raises `NotAMetricRow` for a row that is not one.
        """
        if ts is None:
            if not self._warned_unstamped:
                log.warning("dropping rows without streamcast_ts: their age is unknown")
                self._warned_unstamped = True

            return False

        return self.add(project(ts, row), now)

    def add(self, point: Point, now: float) -> bool:
        """Check `point` against the clock bound, move the coverage, and hand
        it to every rule that matches it. True when one did.

        Three checks, each against S:

        * `|time_unix_nano − streamcast_ts| ≤ S`, the publisher against the
          broker;
        * `streamcast_ts ≤ receipt + S`, the broker not ahead of this process;
        * `streamcast_ts ≥ max_at − S`, no broker clock step back beyond S
          within the epoch.

        A row that fails one is not reduced, and no bucket of a `Buckets` it
        matches is complete for one ring span (a subset-safe breach on rows
        already held still fires: `Threshold`); a step back reaches every rule on
        the stream, because it says the broker's clock, not one publisher's,
        broke the bound `high` rests on. A row failing a broker check moves
        no `max_at`. A row failing only the publisher check still does: its
        broker stamp is within bound, and `high` reads only that.
        """
        skew = self.max_skew
        cov = self.coverage
        checks = []
        if abs(point.observed - point.at) > skew:
            checks.append(f"observed - taken = {point.observed - point.at:+.3f}s")

        if point.at > now + skew:
            checks.append(f"taken - received = {point.at - now:+.3f}s")

        stepped = cov.max_at is not None and point.at < cov.max_at - skew
        if stepped:
            assert cov.max_at is not None
            checks.append(f"taken - newest taken = {point.at - cov.max_at:+.3f}s")

        cov.delivered(point.at, trusted=point.at <= now + skew and not stepped)

        kept = False
        started: list[Buckets] = []
        for w in self._watched:
            matched = w.match(point.series)
            kept = kept or matched
            if checks and (matched or stepped):
                if w.evidence.fault(point if matched else None, now) and isinstance(
                    w.evidence, Buckets
                ):
                    started.append(w.evidence)
            elif matched:
                w.evidence.add(point, now)

        if started:
            log.warning(
                "clock fault on %s: %s, beyond max_skew %gs; the row is not "
                "counted, and %s cannot settle a bucket for %s (a breach on "
                "rows already held still fires); logged once per episode",
                point.series.label(),
                ", ".join(checks),
                skew,
                ", ".join(b.rule for b in started),
                ", ".join(f"{b.span:g}s" for b in started),
            )

        return kept
