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

**The resume point comes only from what was delivered.** `resume_at` is set
to the seed the moment the seed is chosen, before any subscribe at it, and
from then on moves only when a row has been handed to the window (to the row
after it) or when the broker's replay-end mark arrives (to the mark's
`end_offset`, never lower than it already was). A drop at any moment —
before the greeting, between the greeting and the first row, in the middle
of the replay, or live — reconnects at `resume_at`, so the window sees each
row once and skips none. Probing the frontier again after a drop would seed
above rows the first seed would have delivered, which is the one thing a
resume must not do; a new seed is taken only after an explicit refusal.

**The end of the replay is the broker's mark, not a guess.** It subscribes
with `control={"replay_end"}`, and a broker that lists the kind sends
`ReplayEnd(N)` once, between the last replayed row and the first live one,
`N` being the frontier it attached at. Rows arrive in order on one
connection, so by the time the mark is read every replayed row before it has
been delivered, and no row below `N` is unseen: the resume point moves to
`N` even when the filter matched nothing in the replay. A broker that does
not send the mark (older than the control frames) is followed the same way;
its replay is known to be over only when a row at or above the greeting's
`end_offset` arrives, and the resume point moves with rows alone.

**The window is told where an epoch starts** (`Window.new_epoch`), at every
subscription accepted at a new seed: the first, and every one after a
refusal. Delivery from there is gapless in offset order, which is what the
window's completeness rests on (`window.Coverage`); `seeded` when rows below
the seed exist and will never arrive, so the window takes nothing at or
before the first row's time plus 2S as complete. A resume after a drop says
nothing: it continues the same gapless delivery. A live-only subscription
(a stream with no log, so no offset to resume at) starts an epoch every
time, seeded, because whatever the broker took while it was away is lost.
`Window.live` says whether the replay is over, for `describe` only;
`Window.replayed` says that one has ended since the start, and stays set.

**After a drop, resume; after a refusal, re-seed.** A dropped connection
(`TooSlow`, a broker restart, the network) reconnects with backoff, 1 s
doubling to 30 s, and resumes at `resume_at`. A refused resume — `ahead`
(the stream was recreated, its offsets restarted), `too_old` or `evicted` —
starts the bounded replay again. Nothing here ever gives up: a follower that
cannot connect delivers nothing, and every `Stale` rule on its stream ages
until it fires, which is the alert for it.

**No log line or notice holds a row or a frame.** A failure is described by
its kind — the exception's type, a close code, an `errno`, a refusal's
`why` and offsets — and never by the exception's text, a close reason or a
frame: a client's `ProtocolError` quotes the frame it could not read, and a
close reason is whatever the peer sent.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import TYPE_CHECKING, Any

import streamcast_client
from websockets.exceptions import ConnectionClosed, InvalidStatus, WebSocketException

from streamcast_watch.rules import stamp
from streamcast_watch.window import NotAMetricRow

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

        self.since = window.started
        """When `connected` last changed."""

        self._why: str | None = None
        """The last failure, logged once per outage. Built from a failure's
        kind only; see the module's docstring."""

        self._unaccepted = False
        """Whether `resume_at` is a seed no subscribe has accepted yet, so a
        refusal of it is answered from its fields rather than by a new seed."""

        self._warned_unreadable = False

    @property
    def live(self) -> bool:
        """True once this connection's replay is over (`Window.live`)."""
        return self.window.live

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

            except streamcast_client.TooSlow:
                # Dropped for falling behind: what arrived is a prefix, and
                # the resume point is the row after it.
                self._failed("dropped as too slow")

            except (
                streamcast_client.StreamcastError,
                WebSocketException,
                OSError,
                TimeoutError,
            ) as exc:
                self._failed(failure_kind(exc))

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
        if self.resume_at is None:
            # Saved before the subscribe, so a drop from here on resumes at
            # this seed rather than probing for a higher one.
            self.resume_at = await self._seed()
            self._unaccepted = self.resume_at is not None

        start = self.resume_at
        fresh = self._unaccepted or start is None
        async with self._connect(
            self.uri,
            offset=start,
            where=self._where,
            control={"replay_end"},
        ) as sub:
            self._unaccepted = False
            self._connected(start, sub.info)
            self.window.live = False
            if fresh:
                self.window.new_epoch(
                    seeded=start is None or start > streamcast_client.EARLIEST
                )

            marks = "replay_end" in sub.control_kinds
            end = sub.info.end_offset
            if not marks and (start is None or end is None or start >= end):
                self._caught_up(end)  # nothing below the frontier to replay

            async for item in sub:
                if isinstance(item, streamcast_client.ReplayEnd):
                    # Every replayed row before it has been delivered.
                    if item.end_offset is not None and self.resume_at is not None:
                        self.resume_at = max(self.resume_at, item.end_offset)

                    self._caught_up(item.end_offset)
                    continue

                offset, ts, row = item
                now = self._clock()
                if (
                    not marks
                    and not self.window.live
                    and offset is not None
                    and end is not None
                    and offset >= end
                ):
                    self._caught_up(end)  # a live row: the replay is behind it

                try:
                    self.window.offer(ts, row, now)
                except NotAMetricRow:
                    self._unreadable(offset)

                self.last_row_at = now
                if offset is not None:
                    self.last_offset = offset
                    self.resume_at = offset + 1

    # -- state and its log lines -------------------------------------------------

    def _connected(self, start: int | None, info: streamcast_client.Greeting) -> None:
        self.connected = True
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

    def _caught_up(self, end: int | None) -> None:
        self.window.live = True
        self.window.replayed = True
        log.info("%s: replay over at %s; following live", self.uri, end)

    def _unreadable(self, offset: int | None) -> None:
        """A row that is not a metric data point: dropped, and counted as
        delivered, so the resume does not ask for it again."""
        if not self._warned_unreadable:
            log.warning(
                "%s: dropping the row at offset %s, which is not a metric data "
                "point; logged once",
                self.uri,
                offset,
            )
            self._warned_unreadable = True

    def _disconnected(self) -> None:
        if self.connected:
            self.since = self._clock()

        self.connected = False
        self.window.live = False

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
        seed = self._unaccepted
        self.resume_at = None
        self._unaccepted = False
        if exc.why == "not_durable":
            self._failed("the stream keeps no log; following it live")
            return

        earliest = exc.fields.get("earliest")
        bound = exc.fields.get("max_replay")
        if seed and exc.why == "evicted" and isinstance(earliest, int):
            self.resume_at = earliest
            self._unaccepted = True
        elif seed and exc.why == "too_old" and isinstance(bound, int):
            self._replay_rows = min(self._replay_rows, bound)

        # `why` is one of the refusal vocabulary's words, not peer text.
        why = exc.why if exc.why in _REPLAY_REFUSALS else "unrecognised"
        self._failed(f"replay refused ({why}); replaying a bounded window again")

    def describe(self, now: float) -> str:
        """The follower's own view, for a notice: connected or not since when,
        the last row's time and offset."""
        state = (
            ("live" if self.window.live else "replaying")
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


_REPLAY_REFUSALS = frozenset({"ahead", "too_old", "evicted", "not_durable"})


def failure_kind(exc: BaseException) -> str:
    """A failure as its kind, for a log line and a notice.

    Never `str(exc)`: a `ProtocolError` quotes the frame it could not read,
    which is a row, and a close reason or an HTTP body is whatever the peer
    sent. A close code, an HTTP status and an `errno` are numbers this end
    reads off the failure, so they are what is said.
    """
    name = type(exc).__name__
    if isinstance(exc, ConnectionClosed):
        code = exc.rcvd.code if exc.rcvd is not None else None
        return f"{name}: " + (
            "no close frame" if code is None else f"close code {code}"
        )

    if isinstance(exc, InvalidStatus):
        return f"{name}: HTTP {exc.response.status_code}"

    if isinstance(exc, OSError) and exc.errno is not None:
        return f"{name}: errno {exc.errno}"

    return name
