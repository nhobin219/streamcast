"""One periodic invocation's outcome and persisted completion, independent of role.

The owner bounds collections by its configured jobs and persists these records in
its status file. Clocks are supplied by the caller; construction performs no I/O.
"""

from dataclasses import dataclass

import msgspec


@dataclass(frozen=True)
class Completed:
    """An invocation returned, including a no-op."""


@dataclass(frozen=True)
class Failed:
    """A failure kind, never exception text; sentinel kinds are also allowed."""

    kind: str

    @classmethod
    def from_exception(cls, error: Exception) -> "Failed":
        return cls(type(error).__name__)


class Pass(msgspec.Struct):
    """The last completed pass and latest failure kind, with a stable wire shape."""

    ok_at: float | None = None
    error: str | None = None

    def record(self, outcome: Completed | Failed, *, now: float) -> "Pass":
        return Pass(
            now if isinstance(outcome, Completed) else self.ok_at,
            outcome.kind if isinstance(outcome, Failed) else None,
        )

    def entry(self, *, now: float, started_at: float) -> dict:
        return {
            "ok_at": self.ok_at,
            "age_s": now
            - max(started_at, self.ok_at if self.ok_at is not None else started_at),
            "error": self.error,
        }
