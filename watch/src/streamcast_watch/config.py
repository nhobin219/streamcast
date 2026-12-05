"""The rules file, checked once into frozen definitions, and the one factory.

    rules:
      - {name: SortieWatchSilent, kind: stale, stream: sortie-metrics, after: 3m,
         match: {name: watch.heartbeat, service: streamcast-watch-publisher}}
      - {name: SortieBrokerNotServing, kind: threshold, stream: sortie-metrics,
         match: {name: watch.target.serving, attributes: {watch.target: sortie-broker}},
         reduce: min, below: 1, period: 1m, points: 3, of: 5}

**Everything a rules file can get wrong is refused at load**, naming the rule
and the field, and never repeating a value it refused: an unknown `kind`, a duplicate name, `points` above `of` or
below 1, a duration that is not above zero, a `stale` rule whose
`keep_firing_for` is shorter than its `after` (`Rule.check`), a key no kind reads, a metric
name that is not one by OpenTelemetry's instrument name syntax
(`otel.METRIC_NAME`), and (in `build_rules`) a threshold whose ring needs
more than `max_buckets` buckets. A refused value is the file's own and can be of any
length or hold anything, so an error says what the field is and the fixed
grammar it was checked against, and nothing from the file but a rule name
that fits `_NAMEABLE`. An alerter that starts is one whose every rule is well
formed; one that cannot be built exits before it follows anything.

**A metric name is checked by its grammar, never against a list.** Any
service that publishes OTel metric rows to a stream is alertable with rule
entries here and no code: `names` holds the names this package itself
publishes, for its publisher and for callers that want the constants, and is
not an allow-list. A rule naming a metric nobody publishes is a rule whose
`Stale` fires, or whose `Threshold` never does; which names a deployment
publishes is the deployment's to check, against its own publishers.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, fields
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

import yaml

from streamcast_watch import otel
from streamcast_watch.announce import KEY as ANNOUNCED_KEY
from streamcast_watch.rules import (
    KEEP_FIRING_FOR,
    KINDS,
    Invalid,
    Match,
    Rule,
    Threshold,
    duration,
)
from streamcast_watch.window import Watched, Window

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

_SHARED: Final = frozenset(
    {"name", "kind", "stream", "match", "says", "keep_firing_for"}
)
_MATCH: Final = frozenset({"name", "service", "attributes"})
_NAMEABLE: Final = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{0,63}")
"""A rule name an error may repeat: bounded, and made of characters that carry
nothing else. Any other name is not repeated; the rule is named by its place."""


@dataclass(frozen=True, slots=True)
class Settings:
    """The alerter's bounds and cadences. Literal defaults, checked here once."""

    replay_rows: int = 5_000
    """Offsets replayed on start: about 4.5 hours of a stream at 18 rows a
    minute, well past the longest rule. Below the broker's `max_replay`
    (100,000 by default), or the replay is refused and re-seeded smaller."""

    max_skew: float = 15.0
    """S, seconds: how far a publisher's clock may be from the broker's, the
    broker's from this process's, and the broker's from itself within a
    replay. Checked on every row; a row beyond it is a clock fault, not
    evidence (`window.Window.add`). Settled verdicts lag by 2S."""

    max_lag: float = 300.0
    """Seconds the complete evidence may trail `now` and a `Threshold` still
    read OK; past it the verdict is UNKNOWN."""

    unknown_after: int = 20
    """UNKNOWN evaluations in a row before one [UNKNOWN] notice: 5 minutes at
    `evaluate_every`."""

    max_series: int = 64
    """Series one `Threshold` holds at most; a new one past it is refused,
    and the intervals it had rows in cannot be decided."""

    max_buckets: int = 256
    """Buckets one series' ring may need (`Threshold.ring`); a rule needing
    more is refused at load. With `max_series`, a rule's hard size bound:
    64 × 256 summaries of about 250 bytes, 4 MiB."""

    evaluate_every: float = 15.0
    """Seconds between evaluations of every rule."""

    backoff_min: float = 1.0
    backoff_max: float = 30.0
    """A follower's reconnect delay, doubling from the first to the second."""

    retry_max: float = 120.0
    """The longest wait between tries of an undelivered notice."""

    beat_every: float = 60.0
    """Seconds between liveness beats."""

    overdue: float = 120.0
    """A notice pending longer than this stops the liveness beat."""

    restore_within: float = 60.0
    """Seconds a stream's rules wait for its replay to end before they are
    evaluated anyway, in fallback (`Alerter`): a broker that cannot be
    reached delays the first evaluation by this much, and no `Stale` rule
    can read stale sooner than its `after` from the start. The timeout is
    not a restore: nothing is published, and the replayed state is
    reconciled whenever the replay ends."""

    announce_every: float = 60.0
    """Seconds between publications of every rule's announced state
    (`announce.StreamAnnouncer`)."""

    healthy_within: float = 45.0
    """`/healthz` answers 200 while the evaluation loop ticked within this
    many seconds: three evaluations, independent of the broker."""

    def __post_init__(self) -> None:
        # Every number is checked finite first: NaN compares false to every
        # bound below, so it would pass them, and an infinite cadence or
        # bound turns a loop or a comparison off rather than failing.
        for field in fields(self):
            try:
                good = math.isfinite(getattr(self, field.name))
            except OverflowError:  # an int too large for a float
                good = False

            if not good:
                msg = f"{field.name} must be a finite number"
                raise ValueError(msg)

        if self.replay_rows < 0:
            msg = "replay_rows must be >= 0"
            raise ValueError(msg)

        if self.max_skew < 0:
            msg = "max_skew must be >= 0"
            raise ValueError(msg)

        for field in ("unknown_after", "max_series", "max_buckets"):
            if getattr(self, field) < 1:
                msg = f"{field} must be >= 1"
                raise ValueError(msg)

        for field in (
            "evaluate_every",
            "backoff_min",
            "retry_max",
            "beat_every",
            "overdue",
            "max_lag",
            "restore_within",
            "announce_every",
            "healthy_within",
        ):
            if getattr(self, field) <= 0:
                msg = f"{field} must be above zero"
                raise ValueError(msg)

        if self.backoff_max < self.backoff_min:
            msg = "backoff_max must be at least backoff_min"
            raise ValueError(msg)


class RulesError(ValueError):
    """A rules file that cannot be built, naming the rule and field."""


@dataclass(frozen=True, slots=True)
class MatchDefinition:
    name: str
    service: str | None
    attributes: tuple[tuple[str, Any], ...]


@dataclass(frozen=True, slots=True)
class RuleDefinition:
    name: str
    kind: str
    stream: str
    match: MatchDefinition
    says: str
    keep_firing_for: float
    options: tuple[tuple[str, Any], ...]
    """The kind's own options, already checked by its `Rule.options`."""


@dataclass(frozen=True, slots=True)
class RulesFile:
    rules: tuple[RuleDefinition, ...]

    @classmethod
    def load(cls, path: Path | str) -> RulesFile:
        try:
            data = yaml.safe_load(Path(path).read_text())
        except yaml.YAMLError as exc:
            mark = getattr(exc, "problem_mark", None)
            where = f" at line {mark.line + 1}" if mark is not None else ""
            msg = f"{path}: not valid YAML{where}"
            raise RulesError(msg) from None

        try:
            return cls.parse(data)
        except RulesError as exc:
            msg = f"{path}: {exc}"
            raise RulesError(msg) from None

    @classmethod
    def parse(cls, data: object) -> RulesFile:
        if not isinstance(data, dict) or set(data) != {"rules"}:
            msg = "a rules file is a mapping with one key, rules:"
            raise RulesError(msg)

        entries = data["rules"]
        if not isinstance(entries, list) or not entries:
            msg = "rules: is a list of at least one rule"
            raise RulesError(msg)

        rules = []
        seen: set[str] = set()
        for index, entry in enumerate(entries, 1):
            label = (
                f"rule {entry['name']!r}"
                if isinstance(entry, dict)
                and isinstance(entry.get("name"), str)
                and _NAMEABLE.fullmatch(entry["name"])
                else f"rule #{index}"
            )
            try:
                rule = _rule(entry)
            except Invalid as exc:
                msg = f"{label}: field {exc.field!r}: {exc.why}"
                raise RulesError(msg) from None

            if rule.name in seen:
                msg = f"{label}: field 'name': another rule has this name"
                raise RulesError(msg)

            if rule.name == ANNOUNCED_KEY:
                msg = f"{label}: field 'name': is reserved for the announced rows"
                raise RulesError(msg)

            seen.add(rule.name)
            rules.append(rule)

        return cls(tuple(rules))


def _text(raw: Mapping[str, Any], field: str, *, required: bool = True) -> str | None:
    value = raw.get(field)
    if value is None and not required:
        return None

    if not isinstance(value, str) or not value:
        raise Invalid(field, "is required, as text" if value is None else "is not text")

    return value


def _rule(raw: object) -> RuleDefinition:
    if not isinstance(raw, dict):
        raise Invalid("rule", "is not a mapping")

    name = _text(raw, "name")
    kind = _text(raw, "kind")
    if kind not in KINDS:
        raise Invalid("kind", f"is not one of {sorted(KINDS)}")

    cls = KINDS[kind]
    allowed = _SHARED | cls.OPTIONS
    unknown = set(raw) - allowed
    if unknown:
        raise Invalid(
            "keys", f"has a key a {kind} rule does not read; it reads {sorted(allowed)}"
        )

    keep = raw.get("keep_firing_for")
    stream = _text(raw, "stream") or ""
    match = _match(raw.get("match"))
    says = _text(raw, "says", required=False) or ""
    keep_firing_for = (
        KEEP_FIRING_FOR if keep is None else duration(keep, "keep_firing_for")
    )
    options = cls.options(raw)
    cls.check(options, keep_firing_for)
    return RuleDefinition(
        name=name or "",
        kind=kind,
        stream=stream,
        match=match,
        says=says,
        keep_firing_for=keep_firing_for,
        options=tuple(sorted(options.items())),
    )


def _match(raw: object) -> MatchDefinition:
    if not isinstance(raw, dict):
        raise Invalid("match", "is required, as a mapping with a metric name")

    unknown = set(raw) - _MATCH
    if unknown:
        raise Invalid(
            "match", f"has a key match: does not read; it reads {sorted(_MATCH)}"
        )

    metric = raw.get("name")
    if not isinstance(metric, str) or otel.METRIC_NAME.fullmatch(metric) is None:
        raise Invalid(
            "match",
            "name: is not an OpenTelemetry instrument name: "
            "an ASCII letter, then at most 254 letters, digits, '_', '.', '-' "
            "or '/'",
        )

    service = raw.get("service")
    if service is not None and not isinstance(service, str):
        raise Invalid("match", "service: is not text")

    attributes = raw.get("attributes") or {}
    if not isinstance(attributes, dict):
        raise Invalid("match", "attributes: is a mapping of attribute to value")

    for value in attributes.values():
        if not isinstance(value, str | int | float | bool):
            raise Invalid(
                "match", "attributes: a value is not text, a number or a boolean"
            )

    return MatchDefinition(
        name=metric,
        service=service,
        attributes=tuple(sorted((str(k), v) for k, v in attributes.items())),
    )


def build_rules(rules_file: RulesFile, settings: Settings) -> list[Rule]:
    """Every rule in the file, as the live object its kind names.

    Raises `RulesError` for a `Threshold` whose ring needs more than
    `settings.max_buckets` buckets, naming the rule and `of` and `period`
    but neither value: the ring is what bounds a rule's memory, so a rule
    past it is refused before anything is followed.
    """
    rules = []
    for index, definition in enumerate(rules_file.rules, 1):
        rule = KINDS[definition.kind](
            name=definition.name,
            stream=definition.stream,
            match=Match(
                name=definition.match.name,
                service=definition.match.service,
                attributes=definition.match.attributes,
            ),
            says=definition.says,
            keep_firing_for=definition.keep_firing_for,
            **dict(definition.options),
        )
        if isinstance(rule, Threshold) and rule.ring(settings) > settings.max_buckets:
            label = (
                f"rule {definition.name!r}"
                if _NAMEABLE.fullmatch(definition.name)
                else f"rule #{index}"
            )
            msg = (
                f"{label}: fields 'of' and 'period': the rule needs more than "
                f"max_buckets ({settings.max_buckets}) buckets per series; "
                f"of + 3 + ceil(max_lag / period) + ceil(2 max_skew / period) "
                f"must be at most max_buckets"
            )
            raise RulesError(msg)

        rules.append(rule)

    return rules


def build_windows(
    rules: Sequence[Rule],
    settings: Settings,
    started: float,
    *,
    extra: Mapping[str, Sequence[Watched]] | None = None,
) -> dict[str, Window]:
    """One window per stream the rules read, holding each of its rules'
    evidence (`Rule.evidence`) and the stream's coverage, and `extra`'s
    entries for that stream (`announce.StreamAnnouncer.watched`)."""
    by_stream: dict[str, list[Rule]] = {}
    for rule in rules:
        by_stream.setdefault(rule.stream, []).append(rule)

    return {
        stream: Window(
            [
                *(Watched(r.name, r.match, r.evidence(settings)) for r in on_stream),
                *((extra or {}).get(stream, ())),
            ],
            max_skew=settings.max_skew,
            max_lag=settings.max_lag,
            started=started,
        )
        for stream, on_stream in by_stream.items()
    }


def metric_names(rules: Sequence[Rule], stream: str) -> list[str]:
    """The metric names the rules on `stream` read: the follower's server-side
    filter, so the broker sends nothing the window would drop."""
    return sorted({rule.match.name for rule in rules if rule.stream == stream})
