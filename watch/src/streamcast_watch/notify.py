"""The `Notifier` seam: how a notice reaches a person.

The alerter decides what to say and when; a notifier only delivers. That
split is what keeps the code portable: the one cloud-specific delivery (SNS,
in the `aws` module) is one more `Notifier`, and moving clouds is one more
again, with nothing else changing.

`send` either delivers or raises `NotifyFailed`, whose message names a status
and never a response body: a refusal's body can echo a request back, and a
notice's failure is logged.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Literal, Protocol

log = logging.getLogger(__name__)

State = Literal["ALARM", "OK", "UNKNOWN", "EVALUABLE", "TEST"]
"""ALARM and OK are a rule starting and ceasing to hold; UNKNOWN and EVALUABLE
are a rule becoming unable to be evaluated for long enough to say so, and
able again (`Alerter`). TEST is `streamcast-watch notify-test`'s, which proves
the delivery path and names no rule."""


@dataclass(frozen=True, slots=True)
class Notice:
    """One change of one rule, as a person reads it."""

    rule: str
    state: State
    at: float
    """When the alerter decided it, in seconds since the epoch."""

    body: str
    """The rule's `says`, the values that decided it and the alerter's own view."""

    @property
    def subject(self) -> str:
        return f"[{self.state}] {self.rule}"


class NotifyFailed(Exception):
    """A notice was not delivered. The alerter keeps it and tries again."""


class Notifier(Protocol):
    async def send(self, notice: Notice) -> None:
        """Deliver `notice`, or raise `NotifyFailed`."""
        ...


class LogNotifier:
    """Writes each notice to the log: for tests, and for a drill off the real path."""

    async def send(self, notice: Notice) -> None:
        log.warning("%s\n%s", notice.subject, notice.body)
