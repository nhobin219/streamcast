"""`Rule`: what makes an alert hold, as a base class and one subclass per kind.

A rule reads a stream's `Window` at a moment and returns a `Finding`: whether
it holds, and the values that decided it, for the notice. It keeps no state
of its own; firing, clearing and notifying are the `Alerter`'s.

**Absence is a rule's to see, not an empty window's to hide.** `Stale` ages a
series from the later of its newest row and the moment its window started
watching, so a stream that never delivers — an unreachable broker, a follower
that cannot connect, an alerter restarted with nothing to replay — reads as
stale `after` its period, never as empty and fine. The expectation that the
series exists is the rule itself, from the rules file, not anything learned
from the stream. `Threshold` is the other half: an interval with no row does
not breach, because absence is `Stale`'s job and one alert is enough.

A new kind is a new subclass, registered under its `kind:` name with
`@register`. `config` validates its options at load and builds every rule
through one factory, so a rules file names kinds and never classes.
"""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, ClassVar, Final, TypeVar

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from streamcast_watch import otel
    from streamcast_watch.window import Point, Series, Window

KEEP_FIRING_FOR: Final = 300.0
"""Seconds a rule must stay false before a FIRING rule clears; see `Alerter`."""


class Invalid(ValueError):
    """A rule's field is wrong; `config` adds the rule's name."""

    def __init__(self, field: str, why: str) -> None:
        self.field = field
        self.why = why
        super().__init__(f"{field}: {why}")


_DURATION = re.compile(r"^(\d+(?:\.\d+)?)(s|m|h)$")
_UNIT = {"s": 1.0, "m": 60.0, "h": 3600.0}


def duration(value: object, field: str) -> float:
    """`"30s"`, `"3m"` or `"1h"` as seconds, refused unless above zero."""
    found = _DURATION.match(value) if isinstance(value, str) else None
    if found is None:
        raise Invalid(field, f"{value!r} is not a duration such as 30s, 3m or 1h")

    seconds = float(found[1]) * _UNIT[found[2]]
    if seconds <= 0:
        raise Invalid(field, f"{value!r} must be above zero")

    return seconds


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


@dataclass(frozen=True, slots=True)
class Finding:
    """Whether a rule holds, and the values that decided it, for a notice.

    `detail` is metric names, attribute values, times and numbers: never a
    row's body beyond them.
    """

    holds: bool
    detail: tuple[str, ...] = ()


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

    @property
    @abstractmethod
    def horizon(self) -> float:
        """Seconds of the stream this rule looks back over: what its window keeps."""

    @abstractmethod
    def holds(self, window: Window, now: float) -> Finding: ...

    @classmethod
    @abstractmethod
    def options(cls, raw: Mapping[str, Any]) -> dict[str, Any]:
        """The kind's keys from a rules file, checked, as constructor keywords.

        Raises `Invalid` naming the field.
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
    """Holds when no matching row was taken by the broker in the last `after`.

    Age is `now - max(newest matching streamcast_ts, window.started)`: before
    any row arrives the window's own start stands in for one, so an alerter
    that can read nothing reads as stale `after` its start.
    """

    OPTIONS = frozenset({"after"})

    def __init__(self, *, after: float, **shared: Any) -> None:  # noqa: ANN401
        super().__init__(**shared)
        self.after = after

    @property
    def horizon(self) -> float:
        return self.after

    @classmethod
    def options(cls, raw: Mapping[str, Any]) -> dict[str, Any]:
        if "after" not in raw:
            raise Invalid("after", "is required")

        return {"after": duration(raw["after"], "after")}

    def holds(self, window: Window, now: float) -> Finding:
        newest = window.newest(self.match)
        since = window.started if newest is None else max(newest.at, window.started)
        age = now - since
        if newest is None:
            seen = f"no {self.match.name} row since watching began at {stamp(window.started)}"
        else:
            seen = f"newest {self.match.name} row taken at {stamp(newest.at)}"

        return Finding(
            age >= self.after,
            (f"{seen}; {_span(age)} without one, against {_span(self.after)}",),
        )


_REDUCE: Final = frozenset({"min", "max", "increase"})


@register("threshold")
class Threshold(Rule):
    """Holds when at least `points` of the last `of` `period`-long intervals breach.

    Intervals end at `now` and are bucketed by `time_unix_nano`, when the
    publisher observed the value: a row the broker took late still counts in
    the minute it describes. Each interval reduces its points to one number:

    * `min` and `max` over every matching point;
    * `increase` per series — its last value in the interval minus its last
      value before it, or max minus min with no earlier value — summed over
      the series. A fall (a counter reset) counts as 0, and a recreated pod
      is a new series by its `k8s.pod.uid`, so neither reads as a rise.

    It breaches when that number is `below` or `above` (strictly) `value`.
    An interval with no matching row does not breach.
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

    @property
    def horizon(self) -> float:
        # One period more than the intervals: `increase` reads the last value
        # before the oldest interval.
        return self.period * (self.of + 1)

    @classmethod
    def options(cls, raw: Mapping[str, Any]) -> dict[str, Any]:
        reduce = raw.get("reduce")
        if reduce not in _REDUCE:
            raise Invalid("reduce", f"{reduce!r} is not one of {sorted(_REDUCE)}")

        ops = [op for op in ("below", "above") if op in raw]
        if len(ops) != 1:
            raise Invalid("below", "give exactly one of below: or above:")

        op = ops[0]
        value = raw[op]
        if isinstance(value, bool) or not isinstance(value, int | float):
            raise Invalid(op, f"{value!r} is not a number")

        counts = {}
        for field in ("points", "of"):
            count = raw.get(field)
            if isinstance(count, bool) or not isinstance(count, int):
                raise Invalid(field, f"{count!r} is not a whole number")

            counts[field] = count

        if counts["points"] < 1:
            raise Invalid("points", f"{counts['points']} is below 1")

        if counts["points"] > counts["of"]:
            raise Invalid("points", f"{counts['points']} is above of ({counts['of']})")

        return {
            "reduce": reduce,
            "op": op,
            "value": float(value),
            "period": duration(raw.get("period"), "period"),
            **counts,
        }

    def _breaches(self, reduced: float) -> bool:
        return reduced < self.value if self.op == "below" else reduced > self.value

    def holds(self, window: Window, now: float) -> Finding:
        points = [p for p in window.points(self.match) if p.value is not None]
        breached: list[str] = []
        for k in range(self.of):
            end = now - k * self.period
            start = end - self.period
            # The newest interval also takes points observed after `now`: a
            # publisher's clock a second ahead must not hide its newest value.
            inside = [
                p
                for p in points
                if start < p.observed and (p.observed <= end or k == 0)
            ]
            if not inside:
                continue

            reduced, why = self._reduce(
                inside, [p for p in points if p.observed <= start]
            )
            if self._breaches(reduced):
                breached.append(
                    f"{stamp(start)} to {stamp(end)}: {self.reduce} {reduced:g} {why}"
                )

        verdict = (
            f"{len(breached)} of the last {self.of} {_span(self.period)} intervals "
            f"breached ({self.reduce} {self.op} {self.value:g}; "
            f"{self.points} needed)"
        )
        return Finding(len(breached) >= self.points, (verdict, *reversed(breached)))

    def _reduce(
        self, inside: Sequence[Point], before: Sequence[Point]
    ) -> tuple[float, str]:
        if self.reduce == "min":
            low = min(inside, key=lambda p: p.value or 0.0)
            return low.value or 0.0, f"({low.series.label()})"

        if self.reduce == "max":
            high = max(inside, key=lambda p: p.value or 0.0)
            return high.value or 0.0, f"({high.series.label()})"

        previous: dict[Series, float] = {}
        for p in sorted(before, key=lambda p: p.observed):
            previous[p.series] = p.value or 0.0

        by_series: dict[Series, list[Point]] = defaultdict(list)
        for p in sorted(inside, key=lambda p: p.observed):
            by_series[p.series].append(p)

        total = 0.0
        rose: list[str] = []
        for series, seen in by_series.items():
            values = [p.value or 0.0 for p in seen]
            if series in previous:
                rise = values[-1] - previous[series]
            else:
                rise = max(values) - min(values)

            rise = max(rise, 0.0)
            if rise:
                rose.append(f"{series.label()} +{rise:g}")

            total += rise

        return total, f"({'; '.join(rose)})" if rose else ""
