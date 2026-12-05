"""The alerter beats after evaluating every rule, while no notice is overdue.

The outside alarm reports failure to evaluate or deliver; a rule reports its
own inability to decide through its [UNKNOWN] notice, on the same topic.
The beat reads no verdict or broker state.
"""

from __future__ import annotations

from typing import Protocol


class Liveness(Protocol):
    async def beat(self, now: float) -> None:
        """Record that the alerter was alive and delivering at `now`."""
        ...


class NoLiveness:
    """No outside check: tests, drills, and a deployment that watches otherwise."""

    async def beat(self, now: float) -> None:
        pass


def due(
    now: float,
    *,
    evaluated: bool,
    oldest_pending: float | None,
    last_beat: float | None,
    beat_every: float,
    overdue: float,
) -> bool:
    """Whether this evaluate-and-deliver pass owes the outside check a beat."""
    return (
        evaluated
        and (oldest_pending is None or now - oldest_pending <= overdue)
        and (last_beat is None or now - last_beat >= beat_every)
    )
