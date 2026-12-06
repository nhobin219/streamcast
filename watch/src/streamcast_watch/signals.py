"""Reusable numeric signals and existing threshold rules, without sampling/history.

Owners supply a current observation. Ages arrive in their source's clock domain,
so a restart never makes this consumer compare timestamps from different boots.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from streamcast_watch import names, otel
from streamcast_watch.rules import Match, Stale, Threshold


class SignalRules:
    """Existing rule kinds with service-owned scope and operator-authored text.

    Custom attributes stay private in series labels. Name their configured
    values in `says` to identify another service's volume or job in notices.
    """

    metric: str
    above: float

    def threshold(
        self,
        name: str,
        stream: str,
        service: str,
        *,
        period: float = 300,
        points: int = 2,
        of: int = 3,
        attributes: Mapping[str, otel.Scalar] | None = None,
        says: str = "",
    ) -> Threshold:
        return Threshold(
            name=name,
            stream=stream,
            match=Match(
                name=self.metric,
                service=service,
                attributes=tuple((attributes or {}).items()),
            ),
            says=says,
            reduce="max",
            op="above",
            value=self.above,
            period=period,
            points=points,
            of=of,
        )

    def stale(
        self, threshold: Threshold, name: str, *, after: float = 900, says: str = ""
    ) -> Stale:
        """Companion with the same match; subclasses may override this policy."""
        return Stale(
            name=name,
            stream=threshold.stream,
            match=threshold.match,
            after=after,
            keep_firing_for=max(after, threshold.keep_firing_for),
            says=says,
        )


@dataclass(frozen=True)
class ValueSignal(SignalRules):
    """A numeric gauge and its configurable threshold, for any service."""

    metric: str
    above: float

    def rows(
        self, value: float, *, at: float, service: str, attributes: Mapping[str, str]
    ) -> list[dict[str, Any]]:
        return [
            otel.point(
                self.metric, float(value), at=at, service=service, attributes=attributes
            )
        ]


class AgeOfLastSuccess(ValueSignal):
    """Source-computed age since success, or since open if never successful."""


@dataclass(frozen=True)
class FilesystemUse(SignalRules):
    """Bytes and df utilization with a configurable threshold for any volume.

    Zero writable capacity has no defined utilization and is refused.
    """

    above: float
    metric: str = field(default=names.FILESYSTEM_UTILIZATION, init=False)

    def rows(
        self,
        used: int,
        available: int,
        capacity: int,
        *,
        at: float,
        service: str,
        attributes: Mapping[str, str],
    ) -> list[dict[str, Any]]:
        if used + available <= 0:
            raise ValueError("no writable capacity")

        return [
            otel.point(
                names.FILESYSTEM_USAGE,
                used,
                at=at,
                service=service,
                kind="sum",
                temporality=2,
                is_monotonic=False,
                attributes={**attributes, names.FILESYSTEM_STATE: "used"},
            ),
            otel.point(
                names.FILESYSTEM_LIMIT,
                capacity,
                at=at,
                service=service,
                kind="sum",
                temporality=2,
                is_monotonic=False,
                attributes=attributes,
            ),
            otel.point(
                names.FILESYSTEM_UTILIZATION,
                used / (used + available),
                at=at,
                service=service,
                attributes=attributes,
            ),
        ]
