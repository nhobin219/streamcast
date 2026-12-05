"""One periodic invocation's outcome and persisted completion, independent of role.

The owner bounds collections by its configured jobs and persists these records in
its status file. Construction performs no I/O. Completion samples the kernel boot
clock and identity; the supplied wall timestamp is informational only.
"""

import time
from dataclasses import dataclass
from pathlib import Path

import msgspec


@dataclass(frozen=True)
class Completed:
    """An invocation returned, including a no-op."""


@dataclass(frozen=True, init=False)
class Failed:
    """Derive a failure kind from an exception, never caller-provided text."""

    kind: str

    def __init__(self, error: Exception):
        if not isinstance(error, Exception):
            raise TypeError("Failed requires an exception")

        object.__setattr__(self, "kind", type(error).__name__)

    @classmethod
    def from_exception(cls, error: Exception) -> "Failed":
        return cls(error)


class Pass(msgspec.Struct):
    """The last completed pass and latest failure kind, with a stable wire shape."""

    ok_at: float | None = None
    error: str | None = None

    boot_s: float | None = None
    kernel_boot_id: str | None = None

    def record(self, outcome: Completed | Failed, *, now: float) -> "Pass":
        if isinstance(outcome, Failed):
            return Pass(self.ok_at, outcome.kind, self.boot_s, self.kernel_boot_id)

        return Pass(now, None, boot_seconds(), boot_id())

    def entry(self, *, now: float, started_at: float) -> dict:
        """Render using boot-relative `now` and process/job `started_at`."""
        same_boot = self.kernel_boot_id is not None and self.kernel_boot_id == boot_id()
        success = self.boot_s if same_boot else None
        return {
            "ok_at": self.ok_at,
            "age_s": max(
                0.0,
                now - max(started_at, success if success is not None else started_at),
            ),
            "error": self.error,
        }


def boot_seconds() -> float:
    """Linux counts suspend; elsewhere monotonic excludes suspend on some systems."""
    if hasattr(time, "CLOCK_BOOTTIME"):
        return time.clock_gettime(time.CLOCK_BOOTTIME)

    return time.monotonic()


def boot_id() -> str | None:
    """An unavailable kernel identity makes persisted completion age unknown."""
    try:
        return Path("/proc/sys/kernel/random/boot_id").read_text().strip() or None
    except OSError:
        return None
