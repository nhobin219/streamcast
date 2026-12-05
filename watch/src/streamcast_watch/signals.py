"""Reusable numeric signals and existing threshold rules, without sampling/history.

Owners supply a current observation. Ages arrive in their source's clock domain,
so a restart never makes this consumer compare timestamps from different boots.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from streamcast_watch import names, otel
from streamcast_watch.rules import Match, Threshold


@dataclass(frozen=True)
class ValueSignal:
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

    def threshold(self, name: str, stream: str, service: str) -> Threshold:
        return Threshold(
            name=name,
            stream=stream,
            match=Match(name=self.metric, service=service),
            reduce="max",
            op="above",
            value=self.above,
            period=300,
            points=2,
            of=3,
        )


class AgeOfLastSuccess(ValueSignal):
    """Source-computed age since success, or since open if never successful."""


@dataclass(frozen=True)
class FilesystemUse:
    """Bytes and df utilization with a configurable threshold for any volume.

    Zero writable capacity has no defined utilization and is refused.
    """

    above: float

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

    def threshold(self, name: str, stream: str, service: str) -> Threshold:
        return ValueSignal(names.FILESYSTEM_UTILIZATION, self.above).threshold(
            name, stream, service
        )
