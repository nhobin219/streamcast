"""`Rule`: what makes an alert hold, as a base class and one subclass per kind.

A rule declares the evidence it keeps of its stream (`Rule.evidence()`, held by
the stream's `Window`), reads it at a moment and returns a `Finding`: a
`Verdict` — BREACH, OK or UNKNOWN — and the values that decided it, for the
notice. It keeps no state of its own; firing, clearing and notifying are the
`Alerter`'s.

**Three verdicts, because a window can be unable to decide.** BREACH and OK
are definite; UNKNOWN says the evidence a definite verdict needs is not all
here (`Threshold`), and names why. It is never OK under another name: the
alerter keeps a FIRING rule firing through it.

**Absence is a rule's to see, not an empty window's to hide.** `Stale` ages a
series from the later of its newest row and the moment its window started
watching, so a stream that never delivers — an unreachable broker, a follower
that cannot connect, an alerter restarted with nothing to replay — reads as
stale `after` its period, never as empty and fine. The expectation that the
series exists is the rule itself, from the rules file, not anything learned
from the stream. `Stale` has no UNKNOWN: being unable to read is already its
alarm. `Threshold` is the other half: an interval with no row does not breach,
because absence is `Stale`'s job and one alert is enough.

A new kind is a new subclass, registered under its `kind:` name with
`@register`. `config` validates its options at load and builds every rule
through one factory, so a rules file names kinds and never classes.
"""

from __future__ import annotations

import enum
import math
import re
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, Final, TypeVar

from streamcast_watch.window import Buckets, Newest

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from streamcast_watch import otel
    from streamcast_watch.config import Settings
    from streamcast_watch.window import Coverage, Evidence, Series, Window

KEEP_FIRING_FOR: Final = 300.0
"""Seconds of unbroken OK before a FIRING rule clears; see `Alerter`."""


class Invalid(ValueError):
    """A rule's field is wrong; `config` adds the rule's name."""

    def __init__(self, field: str, why: str) -> None:
        self.field = field
        self.why = why
        super().__init__(f"{field}: {why}")


_DURATION = re.compile(r"^(\d+(?:\.\d+)?)(s|m|h)$")
_UNIT = {"s": 1.0, "m": 60.0, "h": 3600.0}

DURATION_MAX: Final = 366 * 86_400.0
"""The longest duration a rules file may give, a year: past it no time a rule
derives from one can be written as a date (`stamp`), and no stream this reads
holds that long a stretch in its replay anyway."""


def duration(value: object, field: str) -> float:
    """`"30s"`, `"3m"` or `"1h"` as seconds, refused unless above zero and
    at most `DURATION_MAX`. A run of digits too long for a float reads as
    infinity, which is refused here rather than crashing a notice later."""
    found = _DURATION.match(value) if isinstance(value, str) else None
    if found is None:
        raise Invalid(field, "is not a duration such as 30s, 3m or 1h")

    seconds = float(found[1]) * _UNIT[found[2]]
    if seconds <= 0:
        raise Invalid(field, "must be above zero")

    if not seconds <= DURATION_MAX:
        raise Invalid(field, "must be at most a year (366 days)")

    return seconds


def finite(value: object, field: str) -> float:
    """A rules file's number as a float, refused unless finite: NaN makes
    every comparison false, so a threshold on it would never breach, and an
    integer too large for a float cannot be compared at all."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise Invalid(field, "is not a number")

    try:
        number = float(value)
    except OverflowError:
        number = math.inf

    if not math.isfinite(number):
        raise Invalid(field, "is not a finite number")

    return number


def stamp(seconds: float) -> str:
    """A time for a notice: UTC, to the second."""
    return datetime.fromtimestamp(seconds, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _span(seconds: float) -> str:
    whole = int(seconds)
    return f"{whole // 60}m{whole % 60:02d}s"


@dataclass(frozen=True, slots=True)
class Match:
    """Which series a rule reads: a metric name, a service, attribute equalities."""

    name: str
    service: str | None = None
    attributes: tuple[tuple[str, otel.Scalar], ...] = ()

    def __call__(self, series: Series) -> bool:
        if series.name != self.name:
            return False

        if self.service is not None and series.service != self.service:
            return False

        return all(series.attribute(key) == value for key, value in self.attributes)


class Verdict(enum.Enum):
    BREACH = "BREACH"
    """The rule holds: its evidence shows the condition."""

    OK = "OK"
    """The rule does not hold, on evidence that is complete."""

    UNKNOWN = "UNKNOWN"
    """Neither can be said on the evidence held; `Finding.reasons` says why."""


@dataclass(frozen=True, slots=True)
class Finding:
    """A rule's verdict, and the values that decided it, for a notice.

    `detail` and `reasons` are metric names, identifying attributes
    (`Series.label`), times and numbers: never a row's body beyond them.
    """

    verdict: Verdict
    detail: tuple[str, ...] = ()
    reasons: tuple[str, ...] = field(default=())
    """For UNKNOWN, each cause that applies: the replay's seed, the series
    cap, a clock fault, or no row for longer than `max_lag`."""

    warmup: bool = False
    """UNKNOWN solely from the seed boundary, with fresh matching input and
    within the rule-derived history bound. Only liveness exempts it."""

    clears: bool = True
    """For OK, whether it may run a FIRING rule's clear timer. False when the
    OK rests on nothing seen since this process started, only on the time
    since then (`Stale`): it is definite, and still no evidence that what
    an earlier process announced has ended."""


class Rule(ABC):
    """One alert's condition over one stream, and what its notice says."""

    kind: ClassVar[str]
    OPTIONS: ClassVar[frozenset[str]]
    """The kind's own keys in a rules file, beside the shared ones."""

    def __init__(
        self,
        *,
        name: str,
        stream: str,
        match: Match,
        says: str = "",
        keep_firing_for: float = KEEP_FIRING_FOR,
    ) -> None:
        self.name = name
        self.stream = stream
        self.match = match
        self.says = says
        self.keep_firing_for = keep_firing_for

    @abstractmethod
    def evidence(self, settings: Settings) -> Evidence:
        """A fresh store of what this rule reads, for its stream's `Window`."""

    @abstractmethod
    def holds(self, window: Window, now: float) -> Finding: ...

    @classmethod
    @abstractmethod
    def options(cls, raw: Mapping[str, Any]) -> dict[str, Any]:
        """The kind's keys from a rules file, checked, as constructor keywords.

        Raises `Invalid` naming the field.
        """

    @classmethod  # noqa: B027 — a hook with nothing to check by default
    def check(cls, options: Mapping[str, Any], keep_firing_for: float) -> None:
        """The kind's checked options against the shared `keep_firing_for`.

        Raises `Invalid` naming the fields, never their values. None by
        default.
        """

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.name!r})"


KINDS: dict[str, type[Rule]] = {}
"""Every rule kind by its `kind:` name in a rules file."""


_R = TypeVar("_R", bound="Rule")


def register(kind: str) -> Callable[[type[_R]], type[_R]]:
    """Register a `Rule` subclass under its `kind:` name in a rules file."""

    def add(cls: type[_R]) -> type[_R]:
        if kind in KINDS:
            msg = f"rule kind {kind!r} is registered twice"
            raise ValueError(msg)

        cls.kind = kind
        KINDS[kind] = cls
        return cls

    return add


@register("stale")
class Stale(Rule):
    """BREACH when no matching row was taken in the last `after`, else OK.

    Age is `now - max(newest, window.started)`, `newest` being the newest
    matching `min(streamcast_ts, receipt)` (`window.Newest`): before any row
    arrives the window's own start stands in for one, so an alerter that can
    read nothing reads as stale `after` its start, and a broker stamp ahead
    of its arrival never makes a row look fresher than when it came.

    **An OK with no row since the start does not clear.** Until a row taken
    after `window.started` arrives, an OK says only that `after` has not
    yet passed since this process started; for a rule an earlier process
    announced FIRING, the outage it announced may be the same one. That OK
    is `Finding.clears` false, so the alerter keeps the rule FIRING until a
    row arrives (then `keep_firing_for` of OK clears it) or `after` passes
    and it reads BREACH again, with no second ALARM.

    **`keep_firing_for` is at least `after`** (`check`, at load). An OK
    holds for `after` past the newest row whether or not another arrives,
    so a shorter clear delay lets one row, after an outage that resumes at
    once, send an OK the next `after` contradicts.
    """

    OPTIONS = frozenset({"after"})

    def __init__(self, *, after: float, **shared: Any) -> None:  # noqa: ANN401
        super().__init__(**shared)
        self.after = after

    def evidence(self, settings: Settings) -> Newest:
        return Newest()

    @classmethod
    def options(cls, raw: Mapping[str, Any]) -> dict[str, Any]:
        if "after" not in raw:
            raise Invalid("after", "is required")

        return {"after": duration(raw["after"], "after")}

    @classmethod
    def check(cls, options: Mapping[str, Any], keep_firing_for: float) -> None:
        if keep_firing_for < options["after"]:
            raise Invalid(
                "keep_firing_for",
                "is shorter than 'after'; a stale rule's keep_firing_for, "
                "given or by default, must be at least its after",
            )

    def holds(self, window: Window, now: float) -> Finding:
        evidence = window.evidence(self.name)
        assert isinstance(evidence, Newest)
        newest = evidence.at
        since = window.started if newest is None else max(newest, window.started)
        age = now - since
        if newest is None:
            seen = f"no {self.match.name} row since watching began at {stamp(window.started)}"
        else:
            seen = f"newest {self.match.name} row taken at {stamp(newest)}"

        return Finding(
            Verdict.BREACH if age >= self.after else Verdict.OK,
            (f"{seen}; {_span(age)} without one, against {_span(self.after)}",),
            clears=newest is not None and newest > window.started,
        )


_REDUCE: Final = frozenset({"min", "max", "increase"})


@dataclass(frozen=True, slots=True)
class _Count:
    """One window of `of` buckets, ending with bucket `last`."""

    last: int
    breached: tuple[tuple[int, str], ...]
    unknown: tuple[int, ...]


@register("threshold")
class Threshold(Rule):
    """BREACH when `points` of `of` `period`-long buckets breach; OK only when
    complete evidence says they do not; otherwise UNKNOWN.

    Buckets are aligned to `period` by `time_unix_nano`, when the publisher
    observed the value: a row the broker took late still counts in the
    interval it describes. Each bucket reduces to one number:

    * `min` and `max` over every matching series' rows in the bucket;
    * `increase` per series — its `last` in the bucket minus its `last` in its
      newest earlier bucket, going back no further than one bucket before the
      window, or `max − min` with none — summed over the series. A fall (a
      counter reset) counts as 0, and a recreated pod is a new series by its
      `k8s.pod.uid`, so neither reads as a rise.

    A bucket breaches when that number is `below` or `above` (strictly)
    `value`.

    **Each bucket is breach, ok or unknown.** A bucket is complete when the
    window's coverage says every row observed in it was delivered (its start
    after `Coverage.low`, its end at or before `Coverage.high`), no series
    was refused into it (`Buckets.marks`), it is inside the ring, and the
    rule has no live clock fault.

    * breach: it holds rows whose number breaches, and either the reduction
      is subset-safe (`min below`, `max above`: removing rows can only raise
      a minimum or lower a maximum, so a breach on part is a breach on all)
      or the bucket is complete. `increase` is never subset-safe, and needs
      every bucket from the baseline it read to this one complete.
    * ok: it is complete and does not breach. An empty complete bucket is ok:
      absence is `Stale`'s job.
    * unknown: otherwise.

    **Two windows of `of` buckets.** `W_now` ends with the bucket that holds
    `now`, so a subset-safe rule fires as soon as its rows arrive. `W_E` ends
    with the last full bucket at or before `min(now, high)`, so it is fully
    settled. BREACH when either has `points` breach buckets. OK when `W_E`
    has fewer than `points` breach and unknown buckets together and
    `now − high` is within `max_lag`. Otherwise UNKNOWN.
    """

    OPTIONS = frozenset({"reduce", "below", "above", "period", "points", "of"})

    def __init__(
        self,
        *,
        reduce: str,
        op: str,
        value: float,
        period: float,
        points: int,
        of: int,
        **shared: Any,  # noqa: ANN401
    ) -> None:
        super().__init__(**shared)
        self.reduce = reduce
        self.op = op
        self.value = value
        self.period = period
        self.points = points
        self.of = of

    def ring(self, settings: Settings) -> int:
        """Buckets a series' ring holds: `of`, the baseline before them, the
        open bucket and one of slack, `max_lag`'s worth for `W_E` to trail
        `now` by, and `2 max_skew`'s for rows observed ahead of it."""
        return (
            self.of
            + 3
            + math.ceil(settings.max_lag / self.period)
            + math.ceil(2 * settings.max_skew / self.period)
        )

    def evidence(self, settings: Settings) -> Buckets:
        return Buckets(
            rule=self.name,
            period=self.period,
            ring=self.ring(settings),
            max_series=settings.max_series,
            max_skew=settings.max_skew,
        )

    @classmethod
    def options(cls, raw: Mapping[str, Any]) -> dict[str, Any]:
        reduce = raw.get("reduce")
        if not isinstance(reduce, str) or reduce not in _REDUCE:
            raise Invalid("reduce", f"is not one of {sorted(_REDUCE)}")

        ops = [op for op in ("below", "above") if op in raw]
        if len(ops) != 1:
            raise Invalid("below", "give exactly one of below: or above:")

        op = ops[0]
        value = finite(raw[op], op)

        counts = {}
        for field_name in ("points", "of"):
            count = raw.get(field_name)
            if isinstance(count, bool) or not isinstance(count, int):
                raise Invalid(field_name, "is not a whole number")

            counts[field_name] = count

        if counts["points"] < 1:
            raise Invalid("points", "is below 1")

        if counts["points"] > counts["of"]:
            raise Invalid("points", "is above of")

        return {
            "reduce": reduce,
            "op": op,
            "value": value,
            "period": duration(raw.get("period"), "period"),
            **counts,
        }

    def _breaches(self, reduced: float) -> bool:
        return reduced < self.value if self.op == "below" else reduced > self.value

    def _subset_safe(self) -> bool:
        """Whether a breach on part of a bucket is a breach on all of it."""
        return (self.reduce, self.op) in {("min", "below"), ("max", "above")}

    # -- the verdict ----------------------------------------------------------------

    def holds(self, window: Window, now: float) -> Finding:
        evidence = window.evidence(self.name)
        assert isinstance(evidence, Buckets)
        evidence.trim(now)
        cov = window.coverage
        faulted = evidence.faulted(now)
        period = self.period

        def complete(k: int) -> bool:
            return (
                evidence.held(k)
                and k * period > cov.low
                and (k + 1) * period <= cov.high
                and k not in evidence.marks
                and not faulted
            )

        live = self._count(evidence, complete, math.floor(now / period))
        edge = min(now, cov.high)
        settled = (
            None
            if edge == -math.inf
            else self._count(evidence, complete, math.floor(edge / period) - 1)
        )

        if len(live.breached) >= self.points:
            return Finding(Verdict.BREACH, self._detail(live, now, settled=False))

        if settled is not None and len(settled.breached) >= self.points:
            return Finding(Verdict.BREACH, self._detail(settled, now, settled=True))

        if (
            settled is not None
            and len(settled.breached) + len(settled.unknown) < self.points
            and cov.settled(now)
        ):
            return Finding(Verdict.OK, self._detail(settled, now, settled=True))

        view = live if settled is None else settled
        return Finding(
            Verdict.UNKNOWN,
            self._detail(view, now, settled=settled is not None),
            self._reasons(view, evidence, cov, now),
            warmup=self._warmup(evidence, cov, now),
        )

    def _warmup(self, evidence: Buckets, cov: Coverage, now: float) -> bool:
        """Exempt only a bounded seed boundary, never another missing fact.

        Recount the settled window with just the lower coverage edge removed:
        if it is still undecidable, the seed is not its only missing evidence.
        """
        history = self.period * (self.of + (self.reduce == "increase"))
        if (
            not math.isfinite(cov.low)
            or now > cov.low + history + cov.max_lag
            or evidence.newest is None
            or now - evidence.newest > cov.max_lag
            or not cov.settled(now)
            or evidence.faulted(now)
        ):
            return False

        last = math.floor(min(now, cov.high) / self.period) - 1
        first = last - self.of + 1 - (self.reduce == "increase")
        read = range(first, last + 1)
        if any(not evidence.held(k) or k in evidence.marks for k in read):
            return False

        if first * self.period > cov.low:
            return False

        without_seed = self._count(
            evidence, lambda k: (k + 1) * self.period <= cov.high, last
        )
        return not without_seed.unknown

    def _count(
        self, evidence: Buckets, complete: Callable[[int], bool], last: int
    ) -> _Count:
        first = last - self.of + 1
        breached: list[tuple[int, str]] = []
        unknown: list[int] = []
        for k in range(first, last + 1):
            state, why = self._bucket(evidence, complete, k, base=first - 1)
            if state is Verdict.BREACH:
                breached.append((k, why))
            elif state is Verdict.UNKNOWN:
                unknown.append(k)

        return _Count(last, tuple(breached), tuple(unknown))

    def _bucket(
        self,
        evidence: Buckets,
        complete: Callable[[int], bool],
        k: int,
        *,
        base: int,
    ) -> tuple[Verdict, str]:
        """Bucket `k`'s verdict and, for a breach, what decided it. `base` is
        the earliest bucket `increase` may take a series' baseline from."""
        if self.reduce == "increase":
            return self._increase(evidence, complete, k, base)

        found = [
            (held.label, held.buckets[k])
            for held in evidence.series()
            if k in held.buckets
        ]
        if found:
            if self.reduce == "min":
                label, summary = min(found, key=lambda f: f[1].low)
                reduced = summary.low
            else:
                label, summary = max(found, key=lambda f: f[1].high)
                reduced = summary.high

            if self._breaches(reduced) and (self._subset_safe() or complete(k)):
                return Verdict.BREACH, f"{self.reduce} {reduced:g} ({label})"

        return (Verdict.OK if complete(k) else Verdict.UNKNOWN), ""

    def _increase(
        self,
        evidence: Buckets,
        complete: Callable[[int], bool],
        k: int,
        base: int,
    ) -> tuple[Verdict, str]:
        total = 0.0
        rose: list[str] = []
        needed = k
        rows = False
        for held in evidence.series():
            current = held.buckets.get(k)
            if current is None:
                continue

            rows = True
            before = next(
                (j for j in range(k - 1, base - 1, -1) if j in held.buckets), None
            )
            if before is None:
                # No earlier value in reach: every bucket back to `base`
                # must be complete for "none" to be true.
                rise = current.high - current.low
                needed = base
            else:
                rise = current.last - held.buckets[before].last
                needed = min(needed, before)

            rise = max(rise, 0.0)
            if rise:
                rose.append(f"{held.label} +{rise:g}")

            total += rise

        if not all(complete(j) for j in range(needed, k + 1)):
            return Verdict.UNKNOWN, ""

        if rows and self._breaches(total):
            return Verdict.BREACH, f"increase {total:g} ({'; '.join(rose)})"

        return Verdict.OK, ""

    # -- what a notice says -----------------------------------------------------------

    def _detail(self, count: _Count, now: float, *, settled: bool) -> tuple[str, ...]:
        period = self.period
        end = (count.last + 1) * period
        line = (
            f"{len(count.breached)} of the last {self.of} {_span(period)} intervals "
            f"breached ({self.reduce} {self.op} {self.value:g}; "
            f"{self.points} needed)"
        )
        if count.unknown:
            line += f"; {len(count.unknown)} could not be decided"

        line += (
            f"; intervals settled to {stamp(end)}"
            if settled
            else f"; intervals to {stamp(min(end, now))}, the newest still open"
        )
        return (
            line,
            *(
                f"{stamp(k * period)} to {stamp((k + 1) * period)}: {why}"
                for k, why in count.breached
            ),
        )

    def _reasons(
        self, count: _Count, evidence: Buckets, cov: Coverage, now: float
    ) -> tuple[str, ...]:
        """Each cause of UNKNOWN that applies to the buckets `count` read."""
        period = self.period
        first = count.last - self.of + 1
        read = range(first - 1 if self.reduce == "increase" else first, count.last + 1)
        reasons = []
        if not math.isinf(cov.low) and any(k * period <= cov.low for k in read):
            reasons.append(
                f"the replay's seed: rows observed up to {stamp(cov.low)} may be "
                f"below it and are never delivered, so intervals up to then "
                f"cannot be decided"
            )

        marked = [k for k in read if k in evidence.marks]
        if marked:
            reasons.append(
                f"the series cap: a series past max_series "
                f"({evidence.max_series}) was refused in {len(marked)} of these "
                f"intervals"
            )

        if evidence.faulted(now):
            assert evidence.fault_until is not None
            reasons.append(
                f"a clock fault: a row beyond max_skew ({evidence.max_skew:g}s) "
                f"was not counted; undecidable until {stamp(evidence.fault_until)}"
            )

        if not cov.settled(now):
            if cov.max_at is None:
                reasons.append(
                    "no row delivered since this subscription's seed, so no "
                    "interval is known to be complete"
                )
            else:
                reasons.append(
                    f"no row for {_span(now - cov.max_at)}: none taken after "
                    f"{stamp(cov.max_at)}, so rows observed after "
                    f"{stamp(cov.high)} may not have arrived, past max_lag "
                    f"({_span(cov.max_lag)})"
                )

        if not reasons:
            reasons.append("the intervals read are outside what the window holds")

        return tuple(reasons)
