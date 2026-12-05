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
  minutes by default) without a break. An OK that rests on nothing seen
  since this process started (`Finding.clears` false: a `Stale` rule before
  its first row and before its `after`) restarts the timer instead, so a
  rule restored FIRING stays firing through an outage that has not changed.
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

**At start every rule is OK**, unless the stream says otherwise. Without
`announcements`, nothing has been announced, and a rule that holds sends its
ALARM even if an earlier process sent the same one before it restarted. With
them (`announce.StreamAnnouncer`), a stream is **restored** once its
follower's replay has ended (`Window.replayed`): everything an earlier
process announced has then arrived. Its rules are evaluated from then, or
from `restore_within` (60 s) after the window started if the replay has not
ended by then: a **fallback** that lets a broker that cannot be reached be
alerted on, and is not a restoration. In fallback the announcements are not
this process's to publish, so nothing it writes can cover what an earlier
process announced and this one has not read; what it delivers is held until
the replay ends.

**At the restore, the replayed state is reconciled**, however late it
comes. Each rule an earlier process last announced FIRING, and for which
this process has delivered no ALARM or OK of its own:

* with no ALARM or OK of its own pending, starts or becomes FIRING, so it
  sends no second ALARM while it holds and sends its OK once it has read OK
  for `keep_firing_for`;
* with its own ALARM pending, undelivered, has that ALARM withdrawn: the
  person already has one. An OK queued behind it stays, and clears the
  earlier process's ALARM.

An ALARM this process delivered in fallback, before the replay ended, may
repeat the earlier process's: that is the at-least-once case, and nothing
more is sent for it. Each delivered ALARM and OK is handed to the
announcements after it is delivered, never before: notify, then record. If
nothing can be replayed, a rule that holds sends its ALARM again: delivery
is at least once. All of this assumes one alerter per stream at a time
(one replica, replaced with `Recreate`): two would each restore the other's
silence and both notify.

**The liveness beat says rules are being evaluated, and can be.** It is sent
from the evaluation loop, after an evaluation in which every rule was
evaluated and no rule has been blind for `unknown_after` evaluations in a
row or more. Bounded seed warm-up with advancing matching input is exempt
from blindness, while [UNKNOWN] and [EVALUABLE] notices keep their timing.
A process that is alive
but not evaluating (waiting for the replay or `restore_within`, or stuck)
does not beat, and neither does one with a rule that has been blind that
long, so the outside alarm says what [UNKNOWN] says even if no one reads
it. The beat resumes at the first evaluation in which every rule is
definite, warming up, or blind for fewer evaluations than that. It does not
read the
broker's connection: a rule that is definite without the broker (`Stale`
reading an outage as BREACH) keeps the beat, since the outage is what the
alerter exists to report.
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

    from streamcast_watch.announce import Announcements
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

    blind_run: int = 0
    """Consecutive UNKNOWN evaluations excluding bounded warm-up."""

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
        announcements: Announcements | None = None,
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
        self._stream = {rule.name: rule.stream for rule in self.rules}
        self._announcements = announcements
        self._restored: set[str] = set()
        self._fallback: set[str] = set()
        """Streams evaluated since `restore_within` passed, not yet restored."""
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

    def restored(self, stream: str) -> bool:
        """Whether `stream`'s announced state is restored (see the module):
        never by `restore_within` alone."""
        return self._announcements is None or stream in self._restored

    def blind(self) -> bool:
        """Whether a rule has been blind for `unknown_after` evaluations in
        a row or more, excluding bounded warm-up, which withholds the beat."""
        return any(
            status.blind_run >= self._settings.unknown_after
            for status in self._status.values()
        )

    async def tick(self, now: float) -> None:
        for window in self._windows.values():
            window.trim(now)

        evaluated = True
        for rule in self.rules:
            if not self._restore(rule.stream, now):
                evaluated = False
                continue

            self._evaluate(rule, rule.holds(self._windows[rule.stream], now), now)

        await self._deliver(now)
        self.last_tick = now
        if evaluated and not self.blind():
            await self._beat(now)

    def _restore(self, stream: str, now: float) -> bool:
        """Whether `stream`'s rules may be evaluated: restoring their
        announced state once the replay has ended, and evaluating them in
        fallback once `restore_within` has passed without that."""
        if self.restored(stream):
            return True

        assert self._announcements is not None
        window = self._windows[stream]
        if window.replayed:
            self._reconcile(stream, self._announcements.restore(stream))
            self._restored.add(stream)
            self._fallback.discard(stream)
            return True

        if stream in self._fallback:
            return True

        if now - window.started < self._settings.restore_within:
            return False

        self._fallback.add(stream)
        log.warning(
            "%s: no replay within restore_within (%gs); evaluating its rules "
            "without what was announced before, and publishing nothing until "
            "the replay ends",
            stream,
            self._settings.restore_within,
        )
        return True

    def _reconcile(self, stream: str, firing: frozenset[str]) -> None:
        """The replay has ended: take each rule an earlier process announced
        FIRING, and this one has not announced since, as FIRING (see the
        module)."""
        withdrawn = 0
        for rule in self.rules:
            if rule.stream != stream or rule.name not in firing:
                continue

            mine = next(
                (
                    entry
                    for entry in self._pending
                    if entry.notice.rule == rule.name
                    and entry.notice.state in _PAIRS["ALARM"]
                ),
                None,
            )
            if mine is None:
                self._status[rule.name].firing = True
            elif mine.notice.state == "ALARM":
                # Undelivered, and the earlier process's ALARM is already
                # with the person: this one would be its duplicate.
                self._pending.remove(mine)
                withdrawn += 1

        log.info(
            "%s: replay over; %d rule(s) restored as FIRING, %d queued ALARM(s) "
            "withdrawn as already announced",
            stream,
            len(firing),
            withdrawn,
        )

    # -- state ---------------------------------------------------------------------

    def _evaluate(self, rule: Rule, finding: Finding, now: float) -> None:
        status = self._status[rule.name]
        if finding.verdict is Verdict.UNKNOWN:
            status.ok_since = None
            status.unknown_run += 1
            status.blind_run = 0 if finding.warmup else status.blind_run + 1
            if (
                status.unknown_run >= self._settings.unknown_after
                and not status.unknown_said
            ):
                status.unknown_said = True
                self._queue(rule, "UNKNOWN", finding, now)

            return

        status.unknown_run = 0
        status.blind_run = 0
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

        if not finding.clears:
            status.ok_since = None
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
            if self._announcements is not None and entry.notice.state in (
                "ALARM",
                "OK",
            ):
                self._announcements.delivered(
                    self._stream[entry.notice.rule],
                    entry.notice.rule,
                    firing=entry.notice.state == "ALARM",
                )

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
