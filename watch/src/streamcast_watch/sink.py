"""`Sink`: where the watch's own rows go, and `StreamSink`, a stream on a broker.

The publisher's rows and the alerter's `watch.alert.announced` rows both go
through one `send(rows)`, which either puts the whole batch on the stream (one
`send_many`, one transaction) or raises `SendFailed`.

**One connection per batch, and nothing buffered.** A batch goes out about
once a minute, so a connection held between batches would only add a
reconnect path to get wrong. A batch that cannot be sent is the caller's to
drop: every row here describes a moment, and a buffer replayed on reconnect
would make old minutes look fresh. The stale rule is the alert for the time
nothing arrived.

**A failure is named by its kind** (`follow.failure_kind`): a refusal's type
(`StreamNotFound` for a stream nobody declared, 4404), a close code, an
`errno`, never an exception's text, which can quote what the broker sent.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, Final, Protocol

import streamcast_client
from websockets.exceptions import WebSocketException

from streamcast_watch.follow import failure_kind

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

TIMEOUT: Final = 10.0
"""Seconds one batch may take, connecting, publishing and acknowledging."""


class SendFailed(Exception):
    """A batch did not reach the stream. Its message is the failure's kind."""


class Sink(Protocol):
    async def send(self, rows: Sequence[Mapping[str, object]]) -> None:
        """Put every row on the stream in one transaction, or raise
        `SendFailed`."""
        ...


class StreamSink:
    """A stream on a broker, at `uri` (`ws://host:port/<stream>`)."""

    def __init__(
        self,
        uri: str,
        *,
        publish: Callable[..., Any] = streamcast_client.publish,
        timeout: float = TIMEOUT,
    ) -> None:
        self.uri = uri
        self._publish = publish
        self._timeout = timeout

    async def send(self, rows: Sequence[Mapping[str, object]]) -> None:
        failure: str | None = None
        try:
            async with asyncio.timeout(self._timeout), self._publish(self.uri) as pub:
                await pub.send_many(rows)
        except (
            streamcast_client.StreamcastError,
            WebSocketException,
            OSError,
            TimeoutError,
        ) as exc:
            failure = failure_kind(exc)

        # Raised outside the `except`, so nothing chains the original.
        if failure is not None:
            raise SendFailed(failure)
