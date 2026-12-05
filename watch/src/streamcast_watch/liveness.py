"""The `Liveness` seam: how the alerter says it is alive, outside itself.

The alerter cannot report its own death through its own notices, so it beats
to something that alarms when the beats stop. It beats only while it is doing
its job — its loop evaluated every rule, no rule has sustained inability
to decide (bounded, advancing seed warm-up excepted), and no notice has waited longer than
`Settings.overdue` — so a refused notifier silences the beat too, and the
outside alarm says so.

The outside check must not depend on the broker: a broker outage is what the
alerter exists to report. Stale-only rules remain definite through it and
keep the beat; sustained UNKNOWN from missing threshold input stops it.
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
