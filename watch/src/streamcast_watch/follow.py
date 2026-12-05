"""`Follower`: one stream, replayed a bounded way back, then followed live.

The pattern of `examples/trades/consumer.py` and `examples/keyed_table`'s
`View.follow`, with the cursor in memory rather than on disk: the window it
feeds is a cache rebuilt on every start, so there is nothing to resume across
a restart and nothing to write.

**Bounded replay.** It asks the broker for the stream's frontier with a
live-only subscribe (the greeting's `end_offset`), closes it, and subscribes at
`max(EARLIEST, end_offset - replay_rows)`, filtered on the broker to the metric
names its rules read (`where={"name": [...]}`, which the broker applies to the
replay and to live rows alike). Never `catch_up`: that reads the published
tables, which needs object-storage credentials, and a cache needs only what
the broker still serves.

**The end of the replay is the broker's mark, not a guess.** It subscribes
with `control={"replay_end"}`, and the broker sends `ReplayEnd(N)` once,
between the last replayed row and the first live one, `N` being the frontier
it attached at. From then on no row below `N` is unseen, so a resume after a
drop starts at `max(last offset + 1, N)` even when the filter matched nothing
in the replay. Without the mark, a filtered replay that matched nothing would
leave no offset to resume from but the seed's, and every reconnect would scan
the same offsets again. A broker that does not send the mark (older than the
control frames) is followed the same way, and reads as replaying until a row
arrives.

The mark does not gate the rules. Evaluating a window halfway through its
replay is safe — a partial window can only delay a `Threshold`, never fire
one, and `Stale` ages from the window's start — and waiting for the mark
would let a connection stalled mid-replay hold every rule silent.

**After a drop, resume; after a refusal, re-seed.** A dropped connection
(`TooSlow`, a broker restart, the network) reconnects with backoff, 1 s
doubling to 30 s, and resumes at the next offset, so the window sees each row
once. A refused resume — `ahead` (the stream was recreated, its offsets
restarted), `too_old` or `evicted` — starts the bounded replay again. Nothing
here ever gives up: a follower that cannot connect delivers nothing, and every
`Stale` rule on its stream ages until it fires, which is the alert for it.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import TYPE_CHECKING, Any

import streamcast_client
from websockets.exceptions import WebSocketException

from streamcast_watch.rules import stamp

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from streamcast_watch.config import Settings
    from streamcast_watch.window import Window

log = logging.getLogger(__name__)


class Follower:
    """Feeds one stream's `Window`, and says how it is doing for a notice."""

    def __init__(
        self,
        uri: str,
        window: Window,
        names: Sequence[str],
        settings: Settings,
        *,
        clock: Callable[[], float] = time.time,
        connect: Callable[..., Any] = streamcast_client.connect,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.uri = uri
        self.window = window
        self._where = {"name": list(names)}
        self._replay_rows = settings.replay_rows
        self._backoff = (settings.backoff_min, settings.backoff_max)
        self._clock = clock
        self._connect = connect
        self._sleep = sleep

        self.resume_at: int | None = None
        """The next offset to ask for; None to seed a bounded replay."""

        self.last_offset: int | None = None
        self.last_row_at: float | None = None
        """When the last row arrived, by this process's clock."""

        self.connected = False
        self.live = False
        """True once this connection's replay is over (the broker's mark)."""

        self.since = window.started
        """When `connected` last changed."""

        self._why: str | None = None
        """The last failure, logged once per outage."""

        self._seeding = True
        """Whether the current attempt started from a seed, not a resume."""

    # -- the loop --------------------------------------------------------------

    async def run(self) -> None:
        """Follow until cancelled. Never returns otherwise, and never raises a
        broker's refusal or a network error: those are retried."""
        delay = self._backoff[0]
        while True:
            try:
                await self._follow()
                # The broker closed the stream cleanly: a shutdown. Resume.
                self._failed("the broker closed the stream")

            except streamcast_client.NotReplayable as exc:
                self._refused(exc)

            except streamcast_client.TooSlow as exc:
                # Dropped for falling behind: what arrived is a prefix, and
                # the resume point is the row after it.
                self._failed(f"dropped as too slow ({exc})")

            except (
                streamcast_client.StreamcastError,
                WebSocketException,
                OSError,
                TimeoutError,
            ) as exc:
                self._failed(f"{type(exc).__name__}: {exc}")

            if self.connected:
                delay = self._backoff[0]  # it worked for a while: start over

            self._disconnected()
            await self._sleep(delay)
            delay = min(delay * 2, self._backoff[1])

    async def _seed(self) -> int | None:
        """Where a bounded replay starts: `replay_rows` below the frontier."""
        async with self._connect(self.uri) as probe:
            end = probe.info.end_offset

        if end is None:
            return None  # a stream without a log: live is all it has

        return max(streamcast_client.EARLIEST, end - self._replay_rows)

    async def _follow(self) -> None:
        self._seeding = self.resume_at is None
        start = await self._seed() if self._seeding else self.resume_at
        async with self._connect(
            self.uri,
            offset=start,
            where=self._where,
            control={"replay_end"},
        ) as sub:
            self._connected(start, sub.info)
            async for item in sub:
                if isinstance(item, streamcast_client.ReplayEnd):
                    self.live = True
                    if item.end_offset is not None:
                        self.resume_at = max(self.resume_at or 0, item.end_offset)

                    log.info(
                        "%s: replay over at %s; following live",
                        self.uri,
                        item.end_offset,
                    )
                    continue

                offset, ts, row = item
                now = self._clock()
                self.window.offer(ts, row, now)
                self.last_row_at = now
                if offset is not None:
                    self.last_offset = offset
                    self.resume_at = offset + 1

    # -- state and its log lines -------------------------------------------------

    def _connected(self, start: int | None, info: streamcast_client.Greeting) -> None:
        self.connected = True
        self.live = False
        self.since = self._clock()
        if self._why is not None:
            log.warning("%s: following again", self.uri)

        self._why = None
        log.info(
            "%s: subscribed at %s, frontier %s",
            self.uri,
            "live" if start is None else start,
            info.end_offset,
        )

    def _disconnected(self) -> None:
        if self.connected:
            self.since = self._clock()

        self.connected = False
        self.live = False

    def _failed(self, why: str) -> None:
        if self._why is None:
            log.warning("%s: %s; retrying with backoff", self.uri, why)

        self._why = why

    def _refused(self, exc: streamcast_client.NotReplayable) -> None:
        """A refused subscribe: where to ask next.

        A refused resume (`ahead`: the stream was recreated and its offsets
        restarted; `too_old`, `evicted`: the gap is past what the broker
        serves) seeds a bounded replay again. A refused seed is answered
        from the refusal's own fields, so it is not refused the same way
        twice: `evicted` names the earliest offset served, and `too_old`
        names the broker's `max_replay`, which bounds every seed after.
        """
        self.resume_at = None
        if exc.why == "not_durable":
            self._failed("the stream keeps no log; following it live")
            return

        earliest = exc.fields.get("earliest")
        bound = exc.fields.get("max_replay")
        if self._seeding and exc.why == "evicted" and isinstance(earliest, int):
            self.resume_at = earliest
        elif self._seeding and exc.why == "too_old" and isinstance(bound, int):
            self._replay_rows = min(self._replay_rows, bound)

        self._failed(f"replay refused ({exc.why}); replaying a bounded window again")

    def describe(self, now: float) -> str:
        """The follower's own view, for a notice: connected or not since when,
        the last row's time and offset."""
        state = (
            ("live" if self.live else "replaying")
            if self.connected
            else "NOT connected"
        )
        last = (
            "no row received"
            if self.last_row_at is None
            else f"last row at {stamp(self.last_row_at)}, offset {self.last_offset}"
        )
        return (
            f"{self.uri}: {state} since {stamp(self.since)} "
            f"({int(now - self.since)}s); {last}"
            + ("" if self._why is None else f"; last failure: {self._why}")
        )
