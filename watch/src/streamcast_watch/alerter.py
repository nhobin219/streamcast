"""`Alerter`: every rule evaluated on a clock, one notice per state change.

**One loop, so evaluations never overlap.** Every `evaluate_every` (15 s) it
evaluates each rule against its stream's window, in memory, then delivers
what is pending, then beats. A slow notifier delays the next evaluation and
starts no second one.

**Two states per rule, and one notice per change.** OK to FIRING sends one
ALARM. FIRING to OK sends one OK, once the rule has been false for its
`keep_firing_for` (5 minutes by default) without a break. Nothing is sent
again while the state holds. `keep_firing_for` is what turns a pod that is
Ready for seconds between five-minute back-offs into one ALARM, rather than
an ALARM and an OK every five minutes.

**A notice is never dropped.** One that fails (`NotifyFailed`) stays pending,
in order, and is tried again at later evaluations with a delay doubling up to
`retry_max`. A rule that changes state twice while its notices wait collapses
rather than queueing: an ALARM, OK, ALARM sequence is one ALARM, which is the
state a person must act on, so the queue holds at most two notices per rule.
While one waits longer than `overdue`, the liveness beat stops, so the
outside alarm says the alerter cannot deliver.

**At start every rule is OK and nothing has been announced.** A rule that
holds then sends its ALARM, even if an earlier process sent the same one
before it restarted: delivery is at least once.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from streamcast_watch.notify import Notice, NotifyFailed, State
from streamcast_watch.rules import Finding, stamp

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence

    from streamcast_watch.config import Settings
    from streamcast_watch.liveness import Liveness
    from streamcast_watch.notify import Notifier
    from streamcast_watch.rules import Rule
    from streamcast_watch.window import Window

log = logging.getLogger(__name__)


class View(Protocol):
    """What a notice says of the stream's follower (`Follower.describe`)."""

    def describe(self, now: float) -> str: ...


@dataclass(slots=True)
class _Status:
    firing: bool = False
    false_since: float | None = None


@dataclass(slots=True)
class _Pending:
    notice: Notice
    since: float
    next_try: float
    delay: float


class Alerter:
    def __init__(
        self,
        rules: Sequence[Rule],
        windows: Mapping[str, Window],
        views: Mapping[str, View],
        notifier: Notifier,
        liveness: Liveness,
        settings: Settings,
        *,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        missing = {rule.stream for rule in rules} - set(windows)
        if missing:
            msg = f"no window for stream(s) {sorted(missing)}"
            raise ValueError(msg)

        self.rules = list(rules)
        self._windows = windows
        self._views = views
        self._notifier = notifier
        self._liveness = liveness
        self._settings = settings
        self._clock = clock
        self._sleep = sleep
        self._status = {rule.name: _Status() for rule in self.rules}
        self._pending: list[_Pending] = []
        self.last_tick: float | None = None
        self._last_beat: float | None = None

    @property
    def pending(self) -> list[Notice]:
        return [entry.notice for entry in self._pending]

    def firing(self, rule: str) -> bool:
        return self._status[rule].firing

    def overdue(self, now: float) -> bool:
        """Whether a notice has waited longer than `Settings.overdue`."""
        return any(
            now - entry.since > self._settings.overdue for entry in self._pending
        )

    async def run(self) -> None:
        """Evaluate, deliver and beat every `evaluate_every`, until cancelled."""
        while True:
            await self.tick(self._clock())
            await self._sleep(self._settings.evaluate_every)

    async def tick(self, now: float) -> None:
        for window in self._windows.values():
            window.trim(now)

        for rule in self.rules:
            self._evaluate(rule, rule.holds(self._windows[rule.stream], now), now)

        await self._deliver(now)
        self.last_tick = now
        await self._beat(now)

    # -- state ---------------------------------------------------------------------

    def _evaluate(self, rule: Rule, finding: Finding, now: float) -> None:
        status = self._status[rule.name]
        if finding.holds:
            status.false_since = None
            if not status.firing:
                status.firing = True
                self._queue(rule, "ALARM", finding, now)

            return

        if not status.firing:
            return

        if status.false_since is None:
            status.false_since = now

        if now - status.false_since >= rule.keep_firing_for:
            status.firing = False
            status.false_since = None
            self._queue(rule, "OK", finding, now)

    def _queue(self, rule: Rule, state: State, finding: Finding, now: float) -> None:
        notice = Notice(
            rule=rule.name,
            state=state,
            at=now,
            body=self._body(rule, state, finding, now),
        )
        log.warning("%s at %s", notice.subject, stamp(now))
        mine = [entry for entry in self._pending if entry.notice.rule == rule.name]
        if len(mine) >= 2 and mine[-2].notice.state == state:
            # [X, Y] then X again: Y is superseded before anyone read it,
            # and X is already waiting to say what holds now.
            self._pending.remove(mine[-1])
            return

        self._pending.append(
            _Pending(
                notice, since=now, next_try=now, delay=self._settings.evaluate_every
            )
        )

    def _body(self, rule: Rule, state: State, finding: Finding, now: float) -> str:
        lines = [rule.says.strip()] if rule.says.strip() else []
        if state == "OK":
            lines.append(
                f"{rule.name} has not held for {int(rule.keep_firing_for)}s; "
                f"it is clear as of {stamp(now)}."
            )

        lines.extend(finding.detail)
        view = self._views.get(rule.stream)
        lines.append(
            f"The alerter at {stamp(now)}: "
            + (
                view.describe(now)
                if view is not None
                else f"{rule.stream}: no follower"
            )
        )
        return "\n\n".join(lines)

    # -- delivery ------------------------------------------------------------------

    async def _deliver(self, now: float) -> None:
        """In order: a failed notice holds the ones behind it, so a person
        never reads an OK before the ALARM it clears."""
        while self._pending and self._pending[0].next_try <= now:
            entry = self._pending[0]
            try:
                await self._notifier.send(entry.notice)
            except NotifyFailed as exc:
                log.warning(
                    "%s not delivered (%s); trying again in %gs",
                    entry.notice.subject,
                    exc,
                    entry.delay,
                )
                entry.next_try = now + entry.delay
                entry.delay = min(entry.delay * 2, self._settings.retry_max)
                return

            self._pending.pop(0)

    async def _beat(self, now: float) -> None:
        if self.overdue(now):
            return

        if (
            self._last_beat is not None
            and now - self._last_beat < self._settings.beat_every
        ):
            return

        await self._liveness.beat(now)
        self._last_beat = now
