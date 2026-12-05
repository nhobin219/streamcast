"""`StreamAnnouncer`: what the alerter has told a person, kept on the stream.

A restarted alerter has no disk, so it cannot remember that it already sent
an ALARM. It records the fact where it reads everything else: after a rule's
ALARM or OK is **delivered**, the alerter publishes `watch.alert.announced`
(gauge, 1 for ALARM and 0 for OK, attribute `watch.rule`, `service`
`streamcast-watch-alerter`) to the rule's stream, and publishes every rule's
announced state again every `announce_every` (60 s), so the bounded replay
of the next process always reaches one.

**Notify first, then record.** The row follows the delivery, never the
decision: a crash between the two sends the notice again on restart (a
duplicate email), and never loses one. A notice still pending leaves the
rule's announced state where it was.

**On start the replay restores it** (`Alerter`). A `Watched` entry in each
stream's window takes the announced rows the follower replays — the follower
asks the broker for `watch.alert.announced` beside the rules' own metrics —
and keeps, per rule, the newest by observation time: one number per rule,
never the rows. Once the stream's replay has ended (`Window.replayed`), and
never before, the alerter restores it and reconciles each rule announced
FIRING, so:

* a rule announced FIRING that still holds sends nothing again;
* one that has cleared sends its OK, after `keep_firing_for` of OK;
* one that cannot be evaluated (UNKNOWN) stays FIRING and sends no OK.

This holds however late the replay ends. Past `restore_within` the alerter
evaluates its rules without it (a fallback, for a broker that cannot be
reached), and an ALARM or OK it delivers then is held here, not published:
at the restore it is merged in, as newer than anything an earlier process
announced, and the rest of the stream's state comes from the replay.

UNKNOWN and EVALUABLE notices are not recorded: they say whether a rule can be
evaluated, not whether it holds, so a restart never sends an OK for a rule it
cannot evaluate. If nothing could be replayed, nothing is known: a rule that
holds sends its ALARM again. Delivery is at least once.

**Nothing is published before the restore.** Until then this process does not
know what was announced, and a 0 published from ignorance would erase a 1 the
next restart needs; so would a fallback that never sees the replay end, which
therefore never publishes. One alerter per stream at a time is assumed: a
second would publish its own state over the first's. Publishing runs in its own task and never in the
alerter's evaluation, so a broker that hangs cannot stop rules from being
evaluated or the liveness beat that depends on it.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import TYPE_CHECKING, Final, Protocol

from streamcast_watch import names, otel
from streamcast_watch.sink import SendFailed
from streamcast_watch.window import Evidence, Watched

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from streamcast_watch.rules import Rule
    from streamcast_watch.sink import Sink
    from streamcast_watch.window import Point, Series

log = logging.getLogger(__name__)

KEY: Final = "(watch.alert.announced)"
"""The announced rows' entry in a window, beside the rules' own. A rules file
may not name a rule this (`config.build_rules` refuses it)."""


class Announcements(Protocol):
    """What the `Alerter` needs: the replayed state, and a delivered notice."""

    def restore(self, stream: str) -> frozenset[str]:
        """Called once `stream`'s replay has ended: the rules on it an
        earlier process last announced FIRING and this process has delivered
        no ALARM or OK for. From this call on, the stream's announced state
        is this process's to publish."""
        ...

    def delivered(self, stream: str, rule: str, *, firing: bool) -> None:
        """An ALARM (`firing`) or an OK for `rule` was delivered; held, and
        not published, until `restore`."""
        ...


class Announced(Evidence):
    """The newest `watch.alert.announced` value per rule, by observation time.

    One number per rule in the rules file; a row for any other rule is
    dropped as it arrives, so the size is bounded by the rules file whatever
    the stream holds.
    """

    def __init__(self, rules: Sequence[str]) -> None:
        self._rules = frozenset(rules)
        self.newest: dict[str, tuple[float, bool]] = {}

    def add(self, point: Point, now: float) -> None:
        rule = point.series.attribute(names.RULE)
        if rule not in self._rules or point.value is None:
            return

        assert isinstance(rule, str)
        held = self.newest.get(rule)
        if held is None or point.observed >= held[0]:
            self.newest[rule] = (point.observed, point.value == 1)

    def fault(self, point: Point | None, now: float) -> bool:
        # Which notice went out last does not depend on the clocks agreeing:
        # a faulty row still says what was announced.
        if point is not None:
            self.add(point, now)

        return False


def _announced(series: Series) -> bool:
    return series.name == names.ANNOUNCED and series.service == names.ALERTER


class StreamAnnouncer:
    """Publishes and replays `watch.alert.announced` on each rule's stream."""

    def __init__(
        self,
        rules: Sequence[Rule],
        sinks: Mapping[str, Sink],
        *,
        every: float = 60.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        missing = {rule.stream for rule in rules} - set(sinks)
        if missing:
            msg = f"no sink for stream(s) {sorted(missing)}"
            raise ValueError(msg)

        self._on: dict[str, list[str]] = {}
        for rule in rules:
            self._on.setdefault(rule.stream, []).append(rule.name)

        self._sinks = sinks
        self._every = every
        self._clock = clock
        self._heard = {s: Announced(on) for s, on in self._on.items()}
        self._state: dict[str, dict[str, bool]] = {}
        """Per restored stream, each rule's announced state: this process's
        to publish."""

        self._held: dict[str, dict[str, bool]] = {}
        """Per stream not yet restored, what this process delivered: at most
        one entry per rule."""

        self._wake = asyncio.Event()
        self._failing: dict[str, str] = {}

    def watched(self, stream: str) -> Watched:
        """The entry for `stream`'s window that takes the replayed rows."""
        return Watched(KEY, _announced, self._heard[stream])

    def restore(self, stream: str) -> frozenset[str]:
        heard = self._heard[stream].newest
        held = self._held.pop(stream, {})
        earlier = {
            rule
            for rule in self._on[stream]
            if rule not in held and heard.get(rule, (0.0, False))[1]
        }
        self._state[stream] = {
            rule: held[rule] if rule in held else rule in earlier
            for rule in self._on[stream]
        }
        self._wake.set()
        return frozenset(earlier)

    def delivered(self, stream: str, rule: str, *, firing: bool) -> None:
        if stream not in self._state:
            self._held.setdefault(stream, {})[rule] = firing
            return

        self._state[stream][rule] = firing
        self._wake.set()

    async def run(self) -> None:
        """Publish each restored stream's state now and then every `every`,
        and at once after a delivery, until cancelled."""
        while True:
            try:
                await asyncio.wait_for(self._wake.wait(), self._every)
            except TimeoutError:
                pass

            self._wake.clear()
            await self.publish()

    async def publish(self) -> None:
        """One batch per restored stream: every rule's announced state."""
        now = self._clock()
        for stream, state in list(self._state.items()):
            rows = [
                otel.point(
                    names.ANNOUNCED,
                    int(firing),
                    at=now,
                    service=names.ALERTER,
                    attributes={names.RULE: rule},
                )
                for rule, firing in state.items()
            ]
            try:
                await self._sinks[stream].send(rows)
            except SendFailed as exc:
                if self._failing.get(stream) != str(exc):
                    log.warning(
                        "%s: the announced state was not published (%s); it is "
                        "published again every %gs; logged once while it fails "
                        "this way",
                        stream,
                        exc,
                        self._every,
                    )

                self._failing[stream] = str(exc)
                continue

            if self._failing.pop(stream, None) is not None:
                log.warning("%s: the announced state is published again", stream)
