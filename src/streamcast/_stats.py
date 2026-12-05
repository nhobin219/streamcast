"""What a stream can say about itself, and the endpoint that serves it.

**Facts, not a verdict.** Freshness is domain knowledge — a 30-second poller
and a 5-second socket disagree about what "stale" means, and a stream that
publishes once a day at 00:20 UTC is healthy while silent for 23 hours. A
threshold chosen here would be wrong for someone and, worse, would look
authoritative. So this reports numbers and the application decides; an
application-specific health check is a route or a script that reads these and
applies its own rules.

That is also why there is no `health=` callback. An application that can
classify can classify at its own endpoint — asking the library to call back
into it and then serve the answer on its behalf is indirection with no payoff.

**Ages are computed here; timestamps are for you.** `last_send_age_s` comes
off `time.monotonic`, so it survives an NTP step and means the same thing on a
machine whose clock disagrees with the caller's. The wall-clock fields are
what a human reads and what correlates with your own logs. A caller that
subtracted `last_send_ts` from its own `time.time()` would be measuring clock
skew as much as staleness, which is why both are published rather than one.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

from msgspec import json

if TYPE_CHECKING:
    from collections.abc import Iterable

    from streamcast._stream import StreamHandle

STATS_PATH: Final = "/stats"
"""Where `BrokerConfig(stats=True)` answers.

Not `/health`, because the payload carries no verdict and a name implying one
would be read as though it did.

Not `/info` either, which this was called first. Two reasons. **One name for
one thing:** the module, the type, the property and the keyword are all
`stats`, so a reader who knows `stream.stats` can guess the URL instead of
learning a second word for it. And **`/info` means something else in the
wild** — build and version metadata, fixed for the life of a process — where
every field here is a counter that moves.
"""


@dataclass(frozen=True, slots=True)
class Stats:
    """One stream, as of now.

    Reachable as `StreamHandle.stats` without a socket, which is the point: the
    facts are the API and HTTP is one way to publish them. The broker exposes
    `/stats` (`BrokerConfig(stats=)`); an application with routes of its own
    can write another over this.
    """

    name: str
    durable: bool

    end_offset: int | None
    """The offset the next message will be assigned, or None with no log.

    **Rate lives here, not in a field of its own.** Read it twice and you know
    the throughput over whatever window you actually care about. A `rows_1m`
    computed here would impose a window, which is the same mistake as imposing
    a freshness threshold.
    """

    subscribers: int

    started_ts: float
    """Wall clock when this `StreamHandle` was constructed."""

    uptime_s: float
    """Seconds since construction, from the monotonic clock.

    **Published because `last_send_*` is null until the first send.** A server
    that has just restarted reports a large `end_offset` and no send, which on
    its own is indistinguishable from a stream that died — and on a quiet
    stream that ambiguity can last hours, which is the false alarm this whole
    endpoint exists to remove. Nothing sent four seconds into a restart is
    ordinary; nothing sent six hours in is not. Neither fact says that alone.
    """

    last_send_ts: float | None
    """Wall clock of the most recent `send`, or None if there has been none.

    **None means "not in this process"**, not "never" — the log may hold
    millions of rows written before the last restart. Nothing reads a
    timestamp back out of the log today, because no column carries one; see
    the `streamcast_send_ts` proposal for the change that would let a restart
    report the true last ingest time instead of null.
    """

    last_send_age_s: float | None
    """Seconds since the most recent `send`, or None if there has been none.

    From the monotonic clock, so a clock step does not turn a live stream into
    an apparently stale one.
    """

    published_through: int | None = None
    """Highest published offset, inclusive, from the last local sample.

    Zero means nothing has been published. None means no completed sample,
    a failed read, a closed handle or a live-only stream. Reading stats on an
    event loop starts a local metadata refresh in a thread; concurrent polls
    share that refresh and return the previous completed sample. Without an
    event loop, only the cached value is available. No network read is made.
    Retired streams sample their read-only log in the same way.

    `end_offset` is exclusive: publication has caught up when this reaches
    `end_offset - 1`. Their difference is an offset span, not a row count:
    restore reserves gaps, and this watermark does not advance across a gap
    until a later offset is actually published.
    """


def payload(
    streams: Iterable[StreamHandle],
    *,
    children: dict | None = None,
    retention: dict | None = None,
    filesystems: dict | None = None,
) -> bytes:
    """Every stream's stats as a JSON object, for the `/stats` response.

    `retention` is per-stream completed-pass age, or null without external roles.
    `filesystems` contains per-profile used, available and total capacity bytes.
    Its utilization denominator is used + available, excluding reserved blocks.

    `served_at` is here so a caller can measure its own skew against this
    server rather than assume the two clocks agree — send ages use the
    monotonic clock, while retention ages compare this pod's wall clocks.
    """
    return json.encode(
        {
            "served_at": time.time(),
            "retention": retention,
            "filesystems": filesystems if filesystems is not None else {},
            "streams": [stream.stats for stream in streams],
            "children": children
            if children is not None
            else {"converged": True, "wanted": 0, "running": 0, "failing": 0},
        }
    )


__all__ = ["STATS_PATH", "Stats", "payload"]
