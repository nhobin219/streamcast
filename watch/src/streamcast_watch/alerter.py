"""`Alerter`: every rule evaluated on a clock, one notice per state change.

**One loop, so evaluations never overlap.** Every `evaluate_every` (15 s) it
evaluates each rule against its stream's window, in memory, then delivers
what is pending, then beats. A slow notifier delays the next evaluation and
starts no second one.

**Two states per rule, three verdicts, and one notice per change.** A rule
is OK or FIRING; each evaluation's verdict is BREACH, OK or UNKNOWN
(`rules.Verdict`):

* BREACH: OK to FIRING sends one ALARM, and the clear timer stops.
* OK starts the clear timer, or lets it run. FIRING clears, with one OK,
  only once the verdict has been OK for the rule's `keep_firing_for` (5
  minutes by default) without a break.
* UNKNOWN sends nothing and restarts the clear timer: a rule that cannot be
  evaluated is never taken to have cleared, so a FIRING rule stays firing.

`keep_firing_for` is also what turns a pod that is Ready for seconds between
five-minute back-offs into one ALARM, rather than an ALARM and an OK every
five minutes. Nothing is sent again while the state holds.

**Sustained UNKNOWN is said, once.** After `unknown_after` (20) UNKNOWN
evaluations in a row, one `[UNKNOWN] <rule>` notice names the causes; the
next definite verdict, BREACH or OK, sends one `[EVALUABLE] <rule>`. These
are a second pair beside ALARM and OK, through the same notifier, and say
only the rule's name, the causes, the counts and identifying attributes
(`Series.label`), and the alerter's own view of the stream.

**A notice is never dropped.** One that fails (`NotifyFailed`) stays pending,
in order, and is tried again at later evaluations with a delay doubling up to
`retry_max`. A rule that changes state twice while its notices wait collapses
rather than queueing, each pair on its own: an ALARM, OK, ALARM sequence is
one ALARM, which is the state a person must act on, and UNKNOWN, EVALUABLE,
UNKNOWN is one UNKNOWN, so the queue holds at most four notices per rule.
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
from streamcast_watch.rules import Finding, Verdict, stamp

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
    ok_since: float | None = None
    """When the current unbroken run of OK verdicts began: the clear timer."""

    unknown_run: int = 0
    """UNKNOWN verdicts in a row."""

    unknown_said: bool = False
    """Whether an [UNKNOWN] went out for the current run."""


_PAIRS: dict[State, frozenset[State]] = {
    "ALARM": frozenset({"ALARM", "OK"}),
    "OK": frozenset({"ALARM", "OK"}),
    "UNKNOWN": frozenset({"UNKNOWN", "EVALUABLE"}),
    "EVALUABLE": frozenset({"UNKNOWN", "EVALUABLE"}),
}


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
        if finding.verdict is Verdict.UNKNOWN:
            status.ok_since = None
            status.unknown_run += 1
            if (
                status.unknown_run >= self._settings.unknown_after
                and not status.unknown_said
            ):
                status.unknown_said = True
                self._queue(rule, "UNKNOWN", finding, now)

            return

        status.unknown_run = 0
        if status.unknown_said:
            status.unknown_said = False
            self._queue(rule, "EVALUABLE", finding, now)

        if finding.verdict is Verdict.BREACH:
            status.ok_since = None
            if not status.firing:
                status.firing = True
                self._queue(rule, "ALARM", finding, now)

            return

        if not status.firing:
            return

        if status.ok_since is None:
            status.ok_since = now

        if now - status.ok_since >= rule.keep_firing_for:
            status.firing = False
            status.ok_since = None
            self._queue(rule, "OK", finding, now)

    def _queue(self, rule: Rule, state: State, finding: Finding, now: float) -> None:
        notice = Notice(
            rule=rule.name,
            state=state,
            at=now,
            body=self._body(rule, state, finding, now),
        )
        log.warning("%s at %s", notice.subject, stamp(now))
        mine = [
            entry
            for entry in self._pending
            if entry.notice.rule == rule.name and entry.notice.state in _PAIRS[state]
        ]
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
        if state == "UNKNOWN":
            lines = [
                f"{rule.name} could not be evaluated for "
                f"{self._settings.unknown_after} evaluations in a row, as of "
                f"{stamp(now)}. It sends no ALARM or OK until it can; a FIRING "
                f"rule stays firing.",
                *(f"Because of {reason}." for reason in finding.reasons),
            ]
        elif state == "EVALUABLE":
            lines = [f"{rule.name} can be evaluated again as of {stamp(now)}."]
        else:
            lines = [rule.says.strip()] if rule.says.strip() else []

        if state == "OK":
            lines.append(
                f"{rule.name} has read OK for {int(rule.keep_firing_for)}s; "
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
