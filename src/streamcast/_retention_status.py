"""Retention facts, bounded by the plan and the visible open streams."""

from collections.abc import Iterable, Mapping
from pathlib import Path

from streamcast._plan import Pass, Status
from streamcast._stats import Stats


def entries(
    streams: Iterable[tuple[str, str]],
    status: Status | None,
    stats: Mapping[str, Stats],
    now: float,
) -> dict[str, dict]:
    result = {}
    for home, name in streams:
        if name not in stats:
            continue

        record = (
            Pass()
            if status is None
            else status.last_retain.get(str(Path(home) / name), Pass())
        )
        opened = stats[name].started_ts
        result[name] = {
            "ok_at": record.ok_at,
            "age_s": now
            - max(opened, record.ok_at if record.ok_at is not None else opened),
            "error": record.error,
        }

    return result
