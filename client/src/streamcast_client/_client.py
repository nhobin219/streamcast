"""`connect` — the subscriber end, and where a close code becomes an exception.

    async with streamcast.connect("ws://localhost:8765/trades", offset=123) as stream:
        async for offset, ts, message in stream:
            ...

**The one deviation from `websockets` is the triple.** Iterating a
`websockets` connection yields a message; iterating this yields
`(offset, ts, row)`, because the offset is the only thing that makes a
reconnect a resume rather than a restart, and a subscriber that has to ask for
it separately will forget to. `ts` is `streamcast_ts`, when the server took the
row, carried the same way and for the same reason: it is the server's, so it
is beside the row, not in it.

`row` is a `dict` over the stream's declared columns — the same row the
publisher sent and the same row the log holds, and **nothing else**: the
offset and stamp travel beside it, not as keys in it, so the row can be
logged, forwarded or appended to another stream whole. It is not a blob to
parse either: the server's table is typed, so the parsing happened once at the
publisher rather than once per subscriber.

**The local cursor and socket need no archive reader.** `cursor=` keeps the
last handled offset on disk and resumes one above it. Recovery from published
tables and a remote cursor are injected through protocols by the full
`streamcast.connect` in `_connect`.

**`control=` adds the server's control frames to the iteration**, in order
with the rows, for the kinds the caller names:

    async with streamcast.connect(uri, offset=1, control={"replay_end"}) as sub:
        async for item in sub:
            match item:
                case ReplayEnd(end_offset=end): ...   # the replay is over
                case (offset, ts, message): ...

Opted into by the `streamcast.control.1` subprotocol (`_protocol.CONTROL`).
A broker that does not select it leaves `control_kinds` empty and sends
rows as today, so a caller asks the subscription what it will get rather than
catching an exception from an older broker. Without `control=` the element
type, the bytes and the per-row path are exactly what they were.

**The second deviation is that there is no `send`.** A subscription is
read-only, and rather than carrying a `send` that raises, it does not have
one — the same reason litelink's read handles are not writable handles with
thirteen methods that refuse. Publishing is `StreamHandle.send` in the server's own
process; a remote publisher is an open question, not an omission (`docs/SPEC.md`
§9).
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Final, Generic, Protocol, TypeVar, overload
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from websockets.asyncio.client import ClientConnection
from websockets.asyncio.client import connect as _ws_connect
from websockets.exceptions import ConnectionClosed

from streamcast_client import _filter
from streamcast_client._codec import from_greeting
from streamcast_client._cursor import Cursor
from streamcast_client._errors import (
    Close,
    ExactlyOnceUnavailable,
    NotReplayable,
    ProtocolError,
    StreamcastError,
    StreamNotFound,
    StreamRetired,
    Superseded,
    TooSlow,
)
from streamcast_client._protocol import (
    CONTROL,
    KINDS,
    ControlKind,
    Greeting,
    decode,
    parse_control,
    parse_greeting,
    parse_refusal,
    stream_name,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Mapping
    from os import PathLike
    from types import TracebackType
    from typing import Self

    from streamcast_client._filter import Where

Row = tuple[int | None, int | None, dict[str, object]]
"""`(offset, ts, row)`, as `recv` returns it."""


@dataclass(frozen=True, slots=True)
class ReplayEnd:
    """The replay is over: `{"control":"replay_end","end_offset":N}` on the wire.

    Yielded once, in order, between the last replayed row and the first live
    one, to a subscription that asked for it with `control={"replay_end"}`
    from a broker that lists it in `control_kinds`. It comes whether or not
    any replayed row matched `where=`, and right after the greeting on a
    live-only subscribe.

    **What it means: this subscription will receive no row below
    `end_offset` that it has not already received.** `end_offset` is the
    greeting's `end_offset`, the frontier the server read as it attached this
    subscriber, and None on a stream with no log. It is not a count, and not
    the last offset delivered: a restore fence or a filter can leave the
    replay's last row far below it.

    A connection that ends before it never sent it, so its absence means the
    replay is not known to be complete, whatever closed the connection. It
    moves neither `Subscription.offset` nor the cursor: those are the last
    row the caller was handed, and a cursor advanced past rows a filter
    skipped would be ahead of the work (AGENTS.md, rule 9).
    """

    end_offset: int | None


Control = ReplayEnd
"""Every control item a subscription can yield. A union once there is a
second kind; a caller matches on the class, never on this alias."""

Item = TypeVar("Item")
"""What a subscription yields: `Row`, or `Row | Control` with `control=`."""

BATCH: Final = 500
"""`recv_many`'s and `batches`' default `limit`: rows in one batch at most.

A bound on what one batch holds and on the transaction it hands a consumer,
not a target — a batch is what has arrived, up to this.
"""

_UNSET: Final = object()
"""Tells `offset=None` apart from "offset not given".

Both are meaningful once `cursor=` exists: not given means "use the file",
and `None` means "ignore the file and take the live stream". A default of
`None` could not express the difference, and the two are one keystroke apart
at the call site.
"""


# The close codes that end a subscription rather than break it. Normal closure
# and going-away both mean the server finished with this connection on
# purpose, which is what `async for` should stop on and not raise for.
_ENDED = frozenset({1000, 1001})


def _inbound(
    info: Greeting,
) -> Callable[[Mapping[str, object]], dict[str, object]] | None:
    """How to turn a frame's binary text back into bytes, from the greeting.

    None for a stream with nothing to decode — no schema, or no binary column
    — which is what keeps a scalar stream's `recv` exactly as it was. A schema
    this build cannot read (a newer server's spelling) also gets None: its
    rows arrive with binary left as text rather than the subscription failing
    over a column the consumer may never look at.
    """
    return from_greeting(info.schema).inbound


def _refusal(
    exc: ConnectionClosed, *, stream: str, offset: int | None
) -> StreamcastError | None:
    """The exception this close means, or None if it is not a refusal.

    A function rather than a method because a refusal can arrive in place of
    the greeting — before any `Subscription` exists to ask.

    **The close CODE is what this dispatches on; the reason only fills in the
    numbers.** That ordering matters because the reason can be trimmed to fit
    the frame or rewritten by an intermediary, and a refusal that lost its
    detail is still a refusal — reporting it as a clean end would turn a
    rejected subscribe into an empty stream.
    """
    close = exc.rcvd
    if close is None or close.code in _ENDED:
        return None

    error, fields = parse_refusal(close.reason)
    if close.code == Close.NO_SUCH_STREAM:
        serves = fields.get("serves")
        listed = tuple(str(name) for name in serves) if isinstance(serves, list) else ()

        return StreamNotFound(stream, listed)

    if close.code == Close.NOT_REPLAYABLE:
        why = fields.pop("why", "")

        return NotReplayable(str(why), **fields)

    if close.code == Close.RETIRED:
        at, end = fields.get("at"), fields.get("end_offset")
        return StreamRetired(
            stream,
            at if isinstance(at, int) else None,
            end if isinstance(end, int) else None,
        )

    if close.code == Close.SUPERSEDED:
        return Superseded(stream)

    if close.code == Close.EXACTLY_ONCE_UNAVAILABLE:
        why = fields.get("why")

        return ExactlyOnceUnavailable(stream, why if isinstance(why, str) else "")

    if close.code == Close.TOO_SLOW:
        backlog = fields.get("backlog")

        return TooSlow(backlog if isinstance(backlog, int) else None, offset=offset)

    if close.code == Close.BAD_REQUEST:
        if error == "publish_disabled":
            # The sentence is built here for the same reason every other one
            # is: 123 bytes is not room for it, and the wire carries the name
            # so the English can be reworded without a protocol change.
            # Sent only by a server from before every stream took
            # publishers, started without `publish=True`.
            msg = (
                f"{stream!r} does not accept publishers: the server is an older "
                f"streamcast started without serve(..., publish=True). Upgrade "
                f"it, or start it with that."
            )

            return ProtocolError(msg)

        detail = fields.get("detail", "the server could not parse this subscribe")

        return ProtocolError(str(detail))

    # A code this build does not know, or one `websockets` itself sent. Left
    # to surface as the `ConnectionClosed` it already is, rather than being
    # relabelled as a streamcast refusal it is not.
    return None


def _with_where(uri: str, where: Where | None) -> str:
    """The URI with `where=` on it, or unchanged.

    Given in the URI as well as the argument, this raises rather than picking,
    for the reason `_with_offset` does: the two disagreeing means the
    subscription filters on something the caller did not ask for, and neither
    value is more likely to be the intended one. A filter written into the URI
    is what keeps `wscat` usable, so it cannot be forbidden.
    """
    if where is None:
        return uri

    split = urlsplit(uri)
    if any(key == "where" for key, _ in parse_qsl(split.query, keep_blank_values=True)):
        msg = (
            f"where is given twice: as where={dict(where)!r} and in the URI "
            f"({split.query!r}). Pass it once."
        )
        raise ValueError(msg)

    encoded = urlencode({"where": _filter.encode(where)})
    query = f"{split.query}&{encoded}" if split.query else encoded

    return urlunsplit(split._replace(query=query))


def _with_offset(uri: str, offset: int | None) -> str:
    """The URI a subscribe actually opens.

    An offset may be given as the argument or written into the URI — the
    second is what makes `wscat ws://localhost:8765/trades?offset=0` a working
    subscriber, so it cannot be forbidden — but never both. Given both, this
    raises rather than picking, because the two disagreeing is a resume from
    the wrong place and neither value is more likely to be the intended one.
    """
    if offset is None:
        return uri

    split = urlsplit(uri)
    if any(
        key == "offset" for key, _ in parse_qsl(split.query, keep_blank_values=True)
    ):
        msg = (
            f"offset is given twice: as offset={offset} and in the URI "
            f"({split.query!r}). Pass it once."
        )
        raise ValueError(msg)

    query = (
        f"{split.query}&offset={int(offset)}"
        if split.query
        else f"offset={int(offset)}"
    )

    return urlunsplit(split._replace(query=query))


Handshake = Callable[[int | None], Awaitable[tuple[ClientConnection, Greeting]]]


class Prelude(Protocol):
    """Rows before the live socket, and the socket and greeting at the join."""

    @property
    def connection(self) -> ClientConnection | None: ...

    @property
    def info(self) -> Greeting: ...

    def stream(self) -> AsyncGenerator[Row, None]: ...

    async def close(self) -> None: ...


class Recovery(Protocol):
    """Recover a refused replay, or re-raise a refusal it cannot answer."""

    async def recover(
        self, refused: NotReplayable, handshake: Handshake, start: int | None
    ) -> Prelude: ...


class Mirror(Protocol):
    """Best-effort remote copy of the local cursor, owned by the connector."""

    def load(self) -> int | None: ...

    def start(self) -> None: ...

    def stop(self) -> None: ...


class Subscription(Generic[Item]):
    """A live subscription. Async-iterable, read-only, and offset-aware.

    Yields `Row`s, and with `connect(control=...)` the requested `Control`
    items among them, in the order the server sent them.
    """

    __slots__ = (
        "_ahead",
        "_below",
        "_catcher",
        "_connection",
        "_control",
        "_cursor",
        "_inbound",
        "_info",
        "_marked",
        "_offset",
        "_prelude",
        "_received",
        "_stream",
        "_unsaved",
    )

    def __init__(
        self,
        connection: ClientConnection | None,
        info: Greeting,
        stream: str,
        cursor: Cursor | None = None,
        catcher: Prelude | None = None,
        *,
        control: frozenset[str] = frozenset(),
    ) -> None:
        self._connection = connection
        # The kinds the caller asked for. Empty means it did not offer the
        # subprotocol, and `_read` then takes today's path, frame for frame.
        self._control = control
        # Whether `replay_end` has been read, and the floor it set: no row
        # after it may be below its `end_offset`.
        self._marked = False
        self._below: int | None = None
        self._info = info
        self._inbound = _inbound(info)
        self._stream = stream
        self._offset: int | None = None
        self._cursor = cursor
        # Rows from the published tables, drained BEFORE anything is connected — see
        # `_catchup`, where holding a socket through a long catch-up is what
        # gets the subscriber dropped for falling behind. `_catcher` opens the
        # connection itself once the gap is closed.
        self._catcher = catcher
        self._prelude = None if catcher is None else catcher.stream()
        # The offset received but not yet known to be handled. It becomes the
        # saved value when the caller comes back for another message, which is
        # the only evidence this library has that the last one was finished.
        self._unsaved: int | None = None
        # The last offset READ, which runs ahead of `_offset`, the last one
        # handed to the caller, by the rows of a batch being built and by
        # `_ahead`. The order check is against this; everything a caller can
        # see — `offset`, the cursor, a refusal's resume point — is `_offset`.
        self._received: int | None = None
        # A read `recv_many` started and did not wait for: the next call's
        # first row. Kept rather than cancelled, because a cancelled read of
        # the catch-up rows would end their generator (see `recv_many`). Or a
        # read that failed mid-batch, for the next call to raise.
        self._ahead: asyncio.Future[Row | ReplayEnd | None] | None = None

    def __repr__(self) -> str:
        return (
            f"<streamcast.Subscription {self._info.stream!r} "
            f"offset={self._offset} durable={self._info.durable}>"
        )

    @property
    def info(self) -> Greeting:
        """What the server said at subscribe: its frontier, the replay range,
        and whether its offsets survive a restart."""
        return self._info

    @property
    def control_kinds(self) -> frozenset[str]:
        """The control kinds this connection is sent, from its greeting.

        Empty when the subprotocol was not selected — no `control=`, or a
        broker from before it, or a proxy that dropped the request header —
        so a caller that needs `replay_end` checks for it here and decides
        what to do without it. Only the kinds that are both listed here and
        asked for are yielded; anything else is skipped. Under a catch-up,
        the probe's answer until the live connection opens, then its own.
        """
        return self._info.control

    @property
    def pending(self) -> bool:
        """Whether a received offset is still unaccounted for.

        False once `commit` has been called, which is what keeps the clean
        exit from overwriting an explicit commit.
        """
        return self._unsaved is not None

    @property
    def offset(self) -> int | None:
        """The last offset received, or None before the first message.

        **This is the resume cursor.** Reconnect with `offset=stream.offset + 1`
        and the server replays exactly what was missed:

            offset = None
            while True:
                try:
                    async with streamcast.connect(uri, offset=offset) as stream:
                        async for offset, ts, message in stream:
                            handle(message)

                except (ConnectionClosed, OSError, streamcast.TooSlow):
                    offset = None if offset is None else offset + 1

        The `+ 1` is the whole of it, and it belongs at the call site rather
        than inside a helper, because only the caller knows whether the last
        message was actually *processed* — a subscriber that persists its
        work resumes from what it committed, not from what it received.
        """
        return self._offset

    def _live(self) -> ClientConnection:
        """The socket, once there is one.

        None only while a catch-up is reading the published tables — `Catcher` opens
        it when the gap closes, and `recv` swaps it in before reaching here.
        """
        if self._connection is None:  # pragma: no cover — recv swaps it in
            msg = "still reading the published tables; there is no connection yet"
            raise RuntimeError(msg)

        return self._connection

    @property
    def connection(self) -> ClientConnection:
        """The underlying `websockets` connection, for `ping`, addresses, TLS
        details, and anything else this class deliberately does not wrap."""
        return self._live()

    async def recv(self) -> Item:
        """The next `(offset, ts, row)`, or a requested `Control` item.

        `ts` is `streamcast_ts`, when the server took the row, in UTC
        microseconds — on a live frame, a replayed one and a caught-up one
        alike. None only for a row from a log created before the column
        existed.

        Raises the refusal the server closed with, or `ConnectionClosed` as
        `websockets` raised it when the close carries no refusal.
        """
        # Asking for another message is what says the last one is done. Saved
        # here rather than on delivery, so a consumer that crashes inside its
        # handler re-reads that message instead of skipping it.
        if self._cursor is not None:
            self._cursor.save(self._unsaved)

        # `Any`: inside, an item is `Row | ReplayEnd`; which of the two a
        # caller sees is `connect`'s overloads' to say, by `control=`.
        item: Any = await self._take()
        if self._control and type(item) is ReplayEnd:
            return item

        self._offset = self._unsaved = item[0]
        return item

    async def recv_many(self, limit: int = BATCH) -> list[Item]:
        """At least one row, then every row already arrived, up to `limit`.

            async for batch in stream.batches():
                await database.insert_many(batch)

        **It never waits for a batch to fill.** It waits for the first row as
        `recv` does, then takes only what has already arrived — so a consumer
        that keeps up gets small batches at `recv`'s latency, and one that
        falls behind gets everything that queued, which costs it less per row
        and lets it catch up. Group commit's rule, on the other end of the
        stream. Rows from the published tables during a catch-up arrive a page
        at a time, so those batches are full except where one page ends and
        the next is being read: the first page is a single row (`page_bytes`).

        The same rows in the same order as `recv`, with the same check that
        offsets increase. The cursor counts a batch as handled when the next
        is asked for, never sooner: a consumer whose handler raises re-reads
        the whole batch. If the connection ends partway, the rows read before
        it are returned, and the next call raises the refusal.

        **A control item ends its batch**, as its last element, so no batch
        spans it: the rows before `ReplayEnd` are the replay's and the next
        batch is live.
        """
        if limit < 1:
            msg = f"limit={limit}: a batch holds at least one row"
            raise ValueError(msg)

        if self._cursor is not None:
            self._cursor.save(self._unsaved)

        batch: list[Any] = [await self._take()]
        while len(batch) < limit and type(batch[-1]) is not ReplayEnd:
            if self._prelude is None:
                # From the socket, whether a row has arrived is a look at
                # `websockets`' queue — no task and no turn of the loop, which
                # cost the asking more per row than `recv` (measured at
                # 16-36 µs a row against 12 on a 20k-row replay). The read
                # cannot suspend, so a row that is not there is never started:
                # nothing is held outside the queue between batches.
                if not _arrived(self._live()):
                    break

                try:
                    item = await self._read()
                except Exception as exc:  # noqa: BLE001 — raised by the next call
                    failed: asyncio.Future[Row | ReplayEnd | None] = (
                        asyncio.get_running_loop().create_future()
                    )
                    failed.set_exception(exc)
                    self._ahead = failed
                    break

                # None is a control frame skipped: look at the queue again
                # rather than wait for a frame that may not be there.
                if item is not None:
                    batch.append(item)

                continue

            # From the catch-up generator, asked the only way its interface
            # allows: start a read and give it one turn of the loop. A ready
            # row is taken; an unready read is KEPT as the next call's first
            # row rather than cancelled, since a cancel would end the
            # generator. One row at most is held outside it.
            ahead = asyncio.ensure_future(self._read())
            await asyncio.sleep(0)
            if not ahead.done() or ahead.exception() is not None:
                # A failed read is raised by the NEXT call, after the rows
                # before it are handed over.
                self._ahead = ahead
                break

            if (item := ahead.result()) is not None:
                batch.append(item)

        rows = batch if type(batch[-1]) is not ReplayEnd else batch[:-1]
        if rows:
            self._offset = self._unsaved = rows[-1][0]

        return batch

    async def batches(self, limit: int = BATCH) -> AsyncIterator[list[Item]]:
        """`recv_many` as a loop: batches until an ordinary close, as iterating
        the subscription yields rows until one."""
        while True:
            try:
                batch = await self.recv_many(limit)
            except ConnectionClosed as exc:
                if exc.rcvd is not None and exc.rcvd.code in _ENDED:
                    return

                raise

            yield batch

    async def _take(self) -> Row | ReplayEnd:
        """The next item for the caller: a read already started, or a new one.

        A refusal is built HERE, at delivery, rather than where the read
        failed: its resume point is the last row the caller was given, and
        rows read before the failure may still have been on their way to it.
        """
        ahead, self._ahead = self._ahead, None
        try:
            item = await (ahead if ahead is not None else self._read())
            while item is None:
                item = await self._read()

            return item
        except ConnectionClosed as exc:
            refusal = _refusal(exc, stream=self._stream, offset=self._offset)
            if refusal is None:
                raise

            raise refusal from None

    async def _read(self) -> Row | ReplayEnd | None:
        """Read one frame, from the catch-up or the socket. Delivers nothing.

        A row, a requested control item, or None for a control frame that is
        skipped — None rather than a loop here, so `recv_many` can look at
        the queue again instead of waiting for a frame that may not come.

        Checks the order and advances `_received`; `_offset`, the cursor and
        a refusal belong to the caller's side, `recv` and `recv_many`.
        """
        if self._prelude is not None:
            caught = await anext(self._prelude, None)
            if caught is not None:
                self._received = caught[0]
                return caught

            # Exhausted, which means `Catcher.stream` returned — and it does
            # not return until it has a live connection. Everything below the
            # socket came from object storage; everything from here comes from
            # the server, starting where the tables stopped.
            self._prelude = None
            catcher, self._catcher = self._catcher, None
            if catcher is not None and catcher.connection is not None:
                self._connection = catcher.connection
                self._info = catcher.info
                self._inbound = _inbound(catcher.info)

        # `decode=False`: a data frame is a TEXT frame of JSON, and msgspec
        # parses the bytes directly — no `str` built only to be parsed.
        frame = await self._live().recv(decode=False)
        try:
            offset, ts, row = decode(frame)
        except ProtocolError:
            # **A control frame is an object, which `decode` refuses as not a
            # row**, and it is read again here rather than branched on per
            # row: it comes once per subscription, and a branch in the row
            # path cost every row of every subscriber (measured at ~100 ns
            # of a ~1.9 us `recv`). Without `control=` the refusal stands,
            # as it always has for an object frame.
            if not self._control:
                raise

            return self._controlled(frame)

        # Binary columns arrive as text in their encoding, and a row that
        # came out of the published tables by catch-up carries bytes: decoded here so
        # the consumer cannot tell which source a row came from.
        if self._inbound is not None:
            row = self._inbound(row)

        # **This is not a guard against the network.** TCP delivers a byte
        # stream in order, so frames on ONE connection cannot overtake each
        # other, and this comparison will never fire because of reordering
        # between two hosts. An earlier version of this comment led with that
        # hazard, which oversold a check that cannot see it.
        #
        # What it actually guards is the two places the offsets come from
        # somewhere TCP says nothing about:
        #
        # * **The catch-up join.** `self._received` is set by rows read
        #   out of OBJECT STORAGE, and the first frame off the socket is
        #   compared against it. Those are two different sources spliced into
        #   one stream, and the splice is computed by `Catcher.start` and the
        #   server's replay window agreeing about an inclusive/exclusive
        #   boundary. This is the line where an off-by-one there stops being
        #   silent. It is the only case reachable today.
        # * **Our own replay/live partition (I2).** The server writes the
        #   replay and then the live queue onto one connection; TCP preserves
        #   the order they were WRITTEN, not whether `_attach` picked the
        #   frontier correctly. An overlap would repeat an offset, and a
        #   repeat is what this sees.
        #
        # One integer compare per message, and what it buys is that both of
        # those fail loudly. Silent out-of-order processing means, with a
        # cursor, silently skipping data — the one thing a resume must never
        # do — so the cost is worth paying even though the hazard the check
        # is usually assumed to cover cannot happen.
        #
        # It does NOT span a reconnect: a new `Subscription` starts with
        # `_received = None`, so nothing is compared across the gap. The log is
        # what makes that safe, not this.
        #
        # `<=` rather than `!= previous + 1`: litelink's offset space has
        # legitimate GAPS (a `restore` fences 2**20 of them, or 2**40 with no
        # WAL replica), so a jump
        # forward is ordinary and only a step backwards is wrong.
        #
        # And the mark: `replay_end` raises `_received` to one below its
        # `end_offset`, so a row below it after the mark fails here, with no
        # compare of its own on the row path.
        if (
            offset is not None
            and self._received is not None
            and offset <= self._received
        ):
            if self._below is not None and offset < self._below:
                msg = (
                    f"received offset {offset} after replay_end said nothing "
                    f"below {self._below} was still to come"
                )
                raise ProtocolError(msg)

            msg = (
                f"offsets must increase within a subscription; received "
                f"{offset} after {self._received}"
            )
            raise ProtocolError(msg)

        self._received = offset
        return offset, ts, row

    def _controlled(self, frame: bytes) -> ReplayEnd | None:
        """A control frame: the item to yield, None to skip it, or `ProtocolError`.

        A kind this build does not know is skipped — the rule that lets a
        later broker add one — and so is a known kind the caller did not ask
        for, so `offset, ts, msg = item` is never handed a kind it never
        asked for. A known kind is still checked when it is skipped: a
        malformed or impossible frame is a broker or a proxy to distrust
        either way.
        """
        # Parsed first, so a frame that is no control frame at all is
        # reported as that rather than as one sent without the selection.
        kind, fields = parse_control(frame)
        if self._live().subprotocol != CONTROL:
            # The broker selected nothing, or a proxy dropped the response
            # header and the broker selected it anyway. Either way the frames
            # are not what this connection agreed to read.
            msg = (
                f"a control frame on a connection that did not select "
                f"{CONTROL}: {frame!r:.120}"
            )
            raise ProtocolError(msg)

        if kind not in KINDS:
            return None

        raw = fields["end_offset"]
        end = raw if isinstance(raw, int) else None
        if self._marked:
            msg = f"a second replay_end (end_offset={end}) on one subscription"
            raise ProtocolError(msg)

        if end != self._info.end_offset:
            msg = (
                f"replay_end's end_offset is {end}, but the greeting's is "
                f"{self._info.end_offset}"
            )
            raise ProtocolError(msg)

        self._marked = True
        self._below = end
        if end is not None:
            # Every row from here on is at or above `end`: see `_read`.
            self._received = max(end - 1, self._received or 0)

        if kind not in self._control:
            return None

        if kind not in self._info.control:
            msg = f"{kind} arrived, but the greeting did not list it"
            raise ProtocolError(msg)

        return ReplayEnd(end)

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> Item:
        """Stops on an ordinary close; raises on anything else.

        Same contract as iterating a `websockets` connection — a normal
        closure ends the loop and an abnormal one raises — with the refusals
        in `_errors` filling in for what a bare code cannot say.
        """
        try:
            return await self.recv()
        except ConnectionClosed as exc:
            if exc.rcvd is not None and exc.rcvd.code in _ENDED:
                raise StopAsyncIteration from None

            raise

    def commit(self, offset: int | None = None) -> None:
        """Save the cursor now, rather than at the next message.

        For a consumer whose work is not idempotent, or that batches: call it
        once the batch is durable, and pass the offset you actually committed
        if it is not simply the last one received. A no-op without `cursor=`.

        **Passing an offset is allowed to move the cursor backwards**, because
        it is you stating what is durable, and correcting an optimistic value
        downward is the point. The automatic saves never do — see `_cursor`.

        A consumer that batches with `recv_many` or `batches` can rely on the
        automatic save: it counts a batch as handled when the next is asked
        for. One that builds its own batches out of `recv` should not — that
        save advances per row read, ahead of what it has flushed — and calls
        this once each batch is durable.
        """
        if self._cursor is None:
            return

        if offset is None:
            # The automatic value, so the forward-only guard applies.
            self._cursor.save(self._offset, force=True)
        else:
            # The caller's word about what they actually committed, which they
            # are entitled to state lower than what was received.
            self._cursor.save(offset, force=True, rewind=True)

        # Nothing outstanding now, which is what stops the clean-exit commit
        # from overwriting an explicit one. Without this, `commit(8)` followed
        # by leaving the block wrote back the last offset RECEIVED — undoing
        # the caller's statement about what was durable.
        self._unsaved = None

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """End the subscription. Idempotent, and awaits the close handshake."""
        # First: a read still running is reading the catch-up generator or the
        # socket, and both are closed below. Its row was never handed over,
        # so dropping it loses nothing the caller saw.
        ahead, self._ahead = self._ahead, None
        if ahead is not None:
            ahead.cancel()
            await asyncio.gather(ahead, return_exceptions=True)

        prelude, self._prelude = self._prelude, None
        catcher, self._catcher = self._catcher, None
        if prelude is not None:
            # A consumer that walks away mid-catch-up leaves this generator
            # suspended inside `Catcher.stream`, holding a DuckDB connection
            # and the snapshot's scratch DIRECTORY — so abandoning it leaks
            # disk as well as memory. `aclose` runs the `finally` that
            # releases both. The server has the same guard for the same
            # reason; this one was missing until it was looked for.
            await prelude.aclose()

        if catcher is not None:
            # `aclose` above is not enough on its own. A subscription closed
            # before its first `recv` never STARTED that generator, so its
            # `finally` never ran — and `prepare` has an open reader waiting
            # for a round that will not happen.
            await catcher.close()

        if self._connection is not None:
            await _close(self._connection, code, reason)


def _arrived(connection: ClientConnection) -> bool:
    """Whether a whole message is in `websockets`' queue, so `recv` returns it
    without suspending.

    **Private `websockets` API**: `Assembler.frames`, a `SimpleQueue` whose
    `get` pops without awaiting when its deque is not empty — the same from 14
    to 17, and the reason `pyproject.toml` caps the version.
    `tests/test_batches.py` checks the shape against the installed release, so
    an upgrade that moves it fails there rather than here. Only the head frame
    is looked at: a fragmented message reads as not arrived, which ends the
    batch early and loses nothing. The server never fragments a row.
    """
    frames = connection.recv_messages.frames.queue
    return bool(frames) and frames[0].fin


async def _close(connection: ClientConnection, code: int, reason: str) -> None:
    """Close, draining what is still in flight so the handshake can finish.

    **Measured: 10.01s without the drain, 0.00s with it.** `websockets`
    applies flow control at `max_queue` (16 by default): once that many
    unread messages are buffered, the client STOPS READING THE SOCKET. A
    consumer that closes mid-replay has far more than 16 frames in flight, so
    its reader is already paused — and the server's Close echo, which is just
    another frame on that socket, is never consumed. `close()` then waits out
    `close_timeout` (10s) and gives up.

    That is the ordinary case, not an exotic one: a consumer killed while
    catching up, a `break` out of the loop, or any `async with` exited early.
    Every one of them paid ten seconds, and the shutdown looked like a hang.

    So a task reads and discards until the socket is done, which un-pauses
    the reader and lets the echo through. Discarding is correct rather than
    merely expedient — the caller has said it wants no more messages, and the
    cursor was committed before this ran. Nothing here touches `_offset`, so
    a drained frame can never be mistaken for one the consumer handled.
    """
    drain = asyncio.create_task(_discard(connection))
    try:
        await connection.close(code, reason)

    finally:
        drain.cancel()
        # Awaited, or a cancelled task that had already failed logs
        # "Task exception was never retrieved" on the next collection.
        await asyncio.gather(drain, return_exceptions=True)


async def _discard(connection: ClientConnection) -> None:
    """Read and throw away until the connection ends."""
    try:
        while True:
            await connection.recv()

    except (ConnectionClosed, RuntimeError):
        # RuntimeError covers `websockets` refusing a read on a connection
        # that is already finished, which is a race this does not need to win.
        return


class Connector(Generic[Item]):
    """Subscription lifetime with optional, already built recovery and mirror.

    The socket and local cursor need no archive reader. Keeping those capabilities
    injected lets publish and subscribe use the same wire without storage imports.
    """

    __slots__ = (
        "_control",
        "_cursor",
        "_kwargs",
        "_offset",
        "_remote",
        "_resolved",
        "_recovery",
        "_stream",
        "_subscription",
        "_uri",
        "_where",
    )

    def __init__(
        self,
        uri: str,
        *,
        offset: int | None | object = _UNSET,
        cursor: Cursor | None = None,
        where: Where | None = None,
        recovery: Recovery | None = None,
        mirror: Mirror | None = None,
        control: Collection[ControlKind] | None = None,
        compression: str | None = None,
        **kwargs: Any,
    ) -> None:
        self._control = _requested(control, kwargs)
        if self._control:
            # Offered on every handshake of this subscription, catch-up's
            # probe and join included, since each goes through `_handshake`.
            kwargs["subprotocols"] = [CONTROL]

        self._uri = uri
        # `Any`, so the checker resolves `**self._kwargs` against
        # `websockets.connect`'s very precise signature rather than against a
        # value type inferred from `compression`.
        self._kwargs: dict[str, Any] = {"compression": compression, **kwargs}
        self._where = where
        self._stream = stream_name(uri)
        self._cursor = cursor
        self._remote = mirror
        self._recovery = recovery

        if not (offset is _UNSET or offset is None or isinstance(offset, int)):
            msg = f"offset is an int, None, or omitted — not {type(offset).__name__}"
            raise TypeError(msg)

        if isinstance(offset, int):
            # Called for its validation — it raises when an offset is given
            # BOTH as an argument and in the URI — and discarded, because
            # `_handshake` builds each connection as it needs one. Only the
            # explicit case is checkable without reading the cursor; a
            # file-resolved offset that collides with the URI is caught by
            # the same function in `_handshake`.
            _with_offset(uri, offset)

        # Same eager validation for the filter, and unconditional: unlike an
        # offset there is no cursor that might supply it later, so a collision
        # with the URI is knowable now and worth raising at the call rather
        # than inside the first connect.
        _with_where(uri, where)

        self._offset = offset
        self._resolved: int | None = None
        self._subscription: Subscription | None = None

    async def _handshake(self, offset: int | None) -> tuple[ClientConnection, Greeting]:
        """One connection, opened and greeted. Raises the refusal it was given."""
        target = _with_where(_with_offset(self._uri, offset), self._where)
        connection = await _ws_connect(target, **self._kwargs)
        try:
            info = parse_greeting(await connection.recv())
            if info.control and connection.subprotocol != CONTROL:
                # A list on a connection that selected nothing is not this
                # connection's to act on; see `Greeting.control`.
                info = replace(info, control=frozenset())

            return connection, info

        except ConnectionClosed as closed:
            refusal = _refusal(closed, stream=self._stream, offset=None)
            if refusal is None:
                raise

            raise refusal from None

        except BaseException:
            await connection.close()
            raise

    def _resolve(self) -> int | None:
        """The offset to subscribe at, reading the cursor if there is one.

        **Called from `_open`, not from `__init__`.** It reads a file and can
        reach S3 — a remote cursor is fetched when there is no local one —
        and neither belongs in a constructor: `streamcast.connect(...)` that
        nobody has awaited yet would do network I/O, on the event loop,
        before the object it returns is used for anything. litelink's rule
        (`__init__` takes built collaborators and does no I/O) is the same
        rule, and this is where it was being broken.

        The public factories build the cursor and mirror without I/O: one
        holds a path, the other validates a URI.
        """
        # ALWAYS read, even when an explicit offset makes the value unused:
        # `load` is what seeds the cursor's high-water mark, and without it
        # the forward-only guard is inert. A one-off `offset=1` beside a
        # production cursor then wrote 1, 2, 3 over a file that said 400.
        saved = self._cursor.load() if self._cursor is not None else None

        if saved is None and self._remote is not None and self._cursor is not None:
            # **Local first, remote only when there is no local.** This is
            # disaster recovery: the box is gone, so there is no local file.
            # Preferring the remote when a local one exists would mean a
            # consumer's own position losing to a copy that lags it by up to
            # `upload_every` — or to another box's, which is a configuration
            # this deliberately does not support.
            saved = self._remote.load()
            if saved is not None:
                # Written down locally too, so a second restart on this box
                # does not need the bucket at all.
                self._cursor.save(saved, force=True, rewind=True)

        if self._offset is _UNSET:
            # Not given: the file decides. `+ 1` because the file holds the
            # last offset FINISHED with, and a resume asks for the next one.
            return None if saved is None else saved + 1

        # Given: it wins, including when it is None. Overriding a stale file
        # has to be expressible, and so does "ignore the file, take the live
        # stream" — which is why `None` is not the default.
        return self._offset if isinstance(self._offset, int) else None

    async def _open(self) -> Subscription[Item]:
        """Connect, then read the greeting before handing anything back.

        The greeting is awaited here rather than lazily on the first message,
        so that entering the block MEANS the server accepted this subscribe.
        The alternative surfaces a refused offset as a failure of whatever
        `recv` the application happened to reach first, which on a stream that
        is quiet out of hours is minutes later and somewhere else.
        """
        self._resolved = self._resolve()
        try:
            connection, info = await self._handshake(self._resolved)

        except NotReplayable as refusal:
            if self._recovery is None:
                raise

            # Too far behind for the server to replay, which is exactly what
            # the published tables are for.
            catcher = await self._recovery.recover(
                refusal, self._handshake, self._resolved
            )
            subscription = Subscription(
                None,
                catcher.info,
                self._stream,
                self._cursor,
                catcher,
                control=self._control,
            )
            self._subscription = subscription

        else:
            subscription = Subscription(
                connection, info, self._stream, self._cursor, control=self._control
            )
            self._subscription = subscription

        if self._remote is not None:
            self._remote.start()

        return subscription

    def __await__(self):  # noqa: ANN204 — an awaitable's own protocol
        return self._open().__await__()

    async def __aenter__(self) -> Subscription[Item]:
        return await self._open()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._subscription is None:
            return

        # Only on a clean exit, and only if something is outstanding. Leaving
        # the block because a handler raised means the last message was NOT
        # finished with, and saving it there would skip it on the next run —
        # the one thing a cursor must never do. It is re-delivered instead.
        if exc_type is None and self._subscription.pending:
            self._subscription.commit()

        # Before the socket closes, so its final upload sees the committed
        # value rather than racing the commit above.
        if self._remote is not None:
            self._remote.stop()

        await self._subscription.close()


def _requested(
    control: Collection[ControlKind] | None, kwargs: Mapping[str, Any]
) -> frozenset[str]:
    """`control=`, checked: the kinds asked for, or empty for none.

    Refused at `connect` rather than at the first frame: a kind this build
    does not know would never be yielded, and the caller waiting for it
    would wait for ever. `subprotocols=` beside it is refused rather than
    merged, because the server selects ONE subprotocol, and a list holding
    both a caller's own token and `CONTROL` leaves which one was selected
    to a broker that knows nothing of the caller's.
    """
    if control is None:
        return frozenset()

    if isinstance(control, str):
        msg = f"control= is a collection of kinds, e.g. {{{control!r}}}, not a str"
        raise TypeError(msg)

    if "subprotocols" in kwargs:
        msg = (
            f"control= offers the {CONTROL} subprotocol itself; "
            f"it cannot be combined with subprotocols="
        )
        raise TypeError(msg)

    kinds = frozenset(control)
    if not kinds:
        msg = "control= names no kind; leave it out to ask for none"
        raise ValueError(msg)

    unknown = kinds - KINDS
    if unknown:
        msg = (
            f"unknown control kind(s): {', '.join(sorted(unknown))}; "
            f"this build reads {', '.join(sorted(KINDS))}"
        )
        raise ValueError(msg)

    return kinds


@overload
def connect(
    uri: str,
    *,
    offset: int | None | object = ...,
    cursor: str | PathLike[str] | None = ...,
    where: Where | None = ...,
    control: None = None,
    compression: str | None = ...,
    **kwargs: Any,
) -> Connector[Row]: ...


@overload
def connect(
    uri: str,
    *,
    offset: int | None | object = ...,
    cursor: str | PathLike[str] | None = ...,
    where: Where | None = ...,
    control: Collection[ControlKind],
    compression: str | None = ...,
    **kwargs: Any,
) -> Connector[Row | Control]: ...


def connect(
    uri: str,
    *,
    offset: int | None | object = _UNSET,
    cursor: str | PathLike[str] | None = None,
    where: Where | None = None,
    control: Collection[ControlKind] | None = None,
    compression: str | None = None,
    **kwargs: Any,
) -> Connector[Any]:
    """Open a socket subscription with an optional local cursor.

    `control=` names the control kinds to receive in order with the rows,
    `{"replay_end"}` in this release; the subscription then yields
    `Row | Control`, and `Subscription.control_kinds` says which kinds this
    broker sends. Without it the subscription yields `Row`, as before.

    Archive recovery and cursor shipping belong to the full `streamcast.connect`.
    Reject their keywords here before websocket passthrough can defer the error.
    """
    for keyword in (
        "catch_up",
        "catch_up_retries",
        "cursor_uri",
        "s3_options",
        "upload_every",
        "memory_limit",
        "metadata",
        "page_bytes",
        "page_rows",
    ):
        if keyword in kwargs:
            raise TypeError(f"connect() got an unexpected keyword argument {keyword!r}")

    return Connector(
        uri,
        offset=offset,
        cursor=Cursor(cursor) if cursor is not None else None,
        where=where,
        control=control,
        compression=compression,
        **kwargs,
    )


__all__ = ["Control", "ReplayEnd", "Subscription", "connect"]
