"""Everything that crosses the wire, and nothing that does not.

**Every frame is a text frame of JSON.** The greeting is one, and every
message after it is a three-element array — the offset, the time the server
took the row, then the row itself. How another language reads a row, binary
columns included, is `docs/SPEC.md` §2, "Reading a row in another language":

    {"streamcast":4,"stream":"trades","end_offset":1861,"metadata":"s3://…",...}
    [1861,1790038800124001,{"event_ts":1790038800123456,"price":85565.0}]

**The server's fields are POSITIONAL, and the row is untouched.** The offset
and the stamp are elements 0 and 1 rather than keys in the object, so `msg` is
exactly what the publisher sent: no offset column, no injected metadata,
nothing to strip before forwarding it or appending it to another stream.
litelink's `litelink_offset` and streamcast's `streamcast_ts` are stored as
columns and never reach a subscriber by name — they are projected off in
`_log` and re-attached here by position. A subscriber reads
`offset, ts, msg = frame`; it does not read names it would then have to know
belong to libraries it is not importing.

There is no binary framing, no length header and no payload kind, and an
earlier version of this file had all three. They existed to carry an opaque
blob — a whole upstream frame stored verbatim — which is the design litelink's
own example warns against in as many words: *"the reason to declare a schema
rather than store the frame whole"*. Once the log is a typed table per stream,
a message IS a row, and a row is a JSON object. The header held the offset the
frame now carries positionally, and nothing read it (see `_subscriber`).

What that buys is not just simplicity. `wscat ws://localhost:8765/trades?offset=0`
now prints the stream, readably, with no client library at all — and a
subscriber in any language needs a JSON parser rather than this file.

**msgspec, not `json`.** Serialisation is on the hot path in both directions
now — every publish encodes a row, every replayed row re-encodes one — and
msgspec is measured at 20.4x stdlib for encode and 12.9x for decode on a
six-column trade row (0.285 us against 5.815). At stdlib speed the encode
would cost more than the Parquet read it rides on.

**A control frame is an object.** A subscriber that offers the `CONTROL`
subprotocol is also sent JSON objects naming their kind between the rows —
`{"control":"replay_end","end_offset":1861}` — and the greeting lists the
kinds; one that does not offer it is sent none. A row is an array, so the two
never need telling apart by anything but their shape.

**A subscribe is a URL, not a handshake.** The stream is the path and the
resume point is `?offset=`, so subscribing is the WebSocket open and there is
no round trip in front of the data. The price is that a refusal has to be a
close code (see `_errors.Close`) rather than a reply; the return is the
`wscat` line above.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Literal
from urllib.parse import parse_qsl, quote, urlsplit, urlunsplit

import msgspec

from streamcast_client import _filter
from streamcast_client._errors import CommitFailed, ProtocolError, Rejected, SequenceGap

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping

_ENCODER: Final = msgspec.json.Encoder()
_DECODER: Final = msgspec.json.Decoder()

# A data frame is `[offset, ts, msg]`, and the parts are different
# kinds of thing: the offset and the stamp are the server's framing, and `msg` is the
# publisher's row, untouched.
#
# Two earlier versions put the offset INSIDE the object — first as
# `litelink_offset`, then as `offset` — and both were wrong for the same
# reason. A subscriber consumes the offset positionally (`offset, ts, msg = ...`
# in Python, `const [offset, ts, msg] = JSON.parse(f)` in JS), so the key name was
# a contract nobody wanted, argued about twice; and injecting it meant `msg`
# was never quite the row that was published. It is now, exactly.
#
# There is no key name here on purpose. That is the point.

VERSION: Final = 4
"""The protocol this build's server speaks.

One number for the whole protocol rather than a feature list, because there is
nothing yet to negotiate: a server and a subscriber that disagree about the
frame layout disagree about all of it.
"""

ACCEPTED: Final = (4, 5)
"""The protocols this build's clients read; a greeting naming any other is refused.

5 is 4 with `metadata` naming the hint and no `metadata_hint` (#124). Read
here so a client upgrades before the servers it talks to, and a server after
its clients, one process at a time in any order (#135): a server speaking 5
comes in a later release, once clients read it.
"""

EARLIEST: Final = 0
"""`offset=EARLIEST` asks for everything the stream can still serve.

0 rather than -1 or a string, because litelink's own offsets start at 1 by
default and nothing is ever assigned 0 — so it is a value the offset space
already reserves, and it orders correctly against every real offset. A
negative offset is refused rather than being given a second meaning.
"""


CONTROL: Final = "streamcast.control.1"
"""The WebSocket subprotocol a subscriber offers to receive control frames.

A control frame is a JSON object, `{"control": kind, ...fields}`, that the
server sends in order with the rows on one subscription and that is not a
row: `replay_end` says where the replay ended (`docs/SPEC.md` §2). One token
for the whole convention rather than one per kind, because RFC 6455 lets a
server select at most ONE subprotocol per connection, so a token per feature
could never be combined with a second. A new kind is a new value of
`"control"` under this same token; the `.1` changes only if an existing
kind's meaning changes or a kind needs the client to act on the wire.

A subprotocol rather than a query parameter, so a broker from before it
ignores the offer and opens as today: a Python client then reads an empty
`control_kinds` rather than a refusal. A browser's `WebSocket` instead fails
the open (1006) when it offered a protocol and none was selected, which is
why SPEC §2 gives a raw reader its fallback.
"""

ControlKind = Literal["replay_end"]
"""A control frame's kind that this build reads, as `connect(control=)` names it."""

KINDS: Final[frozenset[str]] = frozenset({"replay_end"})
"""Every kind in `ControlKind`: what `connect(control=)` accepts, and what a
broker of this build lists in a selected greeting's `"control"`.

A reader skips a kind it does not find here — the rule that lets a later
broker add one without a new token — and the Python client also skips a kind
here that its caller did not ask for.
"""


MAX_PUBLISHER_ID_BYTES: Final = 128
"""The longest publisher id, in bytes of UTF-8. It goes in a URL and in
every commit's upsert, so it is a name, not a payload.

Here, with the URL that carries it, rather than beside the broker's marks:
a publisher checks its own id before it connects, and the rule is the wire's,
so it has one home both ends import."""


def check_publisher_id(publisher: str) -> str:
    """`publisher`, or `ValueError` saying why it cannot name a sequence."""
    size = len(publisher.encode())
    if not 1 <= size <= MAX_PUBLISHER_ID_BYTES:
        msg = (
            f"a publisher id is 1 to {MAX_PUBLISHER_ID_BYTES} bytes of UTF-8; "
            f"got {size}"
        )
        raise ValueError(msg)

    return publisher


class Publish:
    """What `parse_subscribe` returns for `?publish`, where an offset would be.

    Its own TYPE rather than a string or a flag in the tuple, so a caller
    that forgets to handle it gets a type error rather than treating a
    publisher as a subscriber asking for offset `"publish"`. Named rather than
    private because narrowing needs `isinstance`, and an identity check
    against a `Final` instance narrows nothing.

    `publisher` is the exactly-once publisher id from `?publisher=`, or None
    for a plain publisher.
    """

    __slots__ = ("publisher",)

    def __init__(self, publisher: str | None = None) -> None:
        self.publisher = publisher

    def __repr__(self) -> str:  # pragma: no cover — diagnostics only
        return "PUBLISH" if self.publisher is None else f"PUBLISH({self.publisher!r})"


PUBLISH: Final = Publish()
"""What a plain `?publish` request resolves to."""


def encode(
    offset: int | None,
    ts: int | None,
    row: Mapping[str, object],
    columns: tuple[str, ...] | None,
) -> bytes:
    """One message, as the `[offset, ts, msg]` bytes every subscriber gets.

    Encoded ONCE per message by the server and handed to every subscriber's
    queue, which is why this takes a row rather than a connection: fan-out is
    a queue insert, not a serialisation. At 200 subscribers that is one encode
    instead of 200 (I6).

    **`columns` fixes the key order, and that is what makes a replayed message
    byte-identical to the live one it repeats.** A live row arrives as a dict
    in whatever order the caller built it; a replayed row arrives from Arrow
    in schema order. Projecting both through the log's declared columns makes
    them the same bytes, so a subscriber that resumes across the join cannot
    tell where it happened. `None` — a stream with no log, which has no
    declared schema — takes the row's own order instead.

    `.get` rather than `[...]`, so a nullable column the caller omitted
    becomes JSON `null`. That is exactly what the table stores for it, and
    therefore exactly what a replay of the same row will send.

    **`msg` is the publisher's row and nothing else.** No offset key, no
    injected metadata — what a subscriber receives is what was sent, so it can
    be logged, forwarded or appended to another stream whole.

    **`offset` is `null` on a stream with no log.** A live-only stream assigns
    nothing: there is no log, so there is no offset, and a per-process counter
    would hand a subscriber an integer that looks exactly like a resume cursor
    and is not one. `null` cannot be mistaken for that — arithmetic on it
    fails where `7 + 1` quietly succeeds against a server that has restarted.

    **`ts` is `streamcast_ts`**: when the server took the row, in UTC
    microseconds — the value the log stores, from the same clock reading, so
    a replay sends what the live frame did (I10). A stream with no log sends
    it too: the server took the row at that time whether or not it kept it.
    It is `null` only for a row replayed from a log created before the column
    existed, which never recorded one.
    """
    if columns is None:
        message: dict[str, object] = dict(row)
    else:
        message = {name: row.get(name) for name in columns}

    return _ENCODER.encode((offset, ts, message))


def encode_projected(
    offset: int | None, ts: int | None, message: Mapping[str, object]
) -> bytes:
    """The same frame, for a message whose keys are ALREADY in wire order.

    The replay path only. A scan projected into
    `(litelink_offset, streamcast_ts, *columns)` hands back batches in that
    order, so Arrow's `to_pylist()` builds each dict in C and popping the two
    system columns off the front leaves exactly the message the live path
    would have built — 1.00 us a row against 2.58 for rebuilding each dict in
    Python.

    A second entry point into one encoder rather than a second encoder, so
    there is still one answer to "what does a frame look like". `_log.replay`
    checks the batch's column order against what it projected before using
    this, because the saving is sound only while that holds.
    """
    return _ENCODER.encode((offset, ts, message))


def decode(frame: str | bytes) -> tuple[int | None, int | None, dict[str, object]]:
    """The inverse: `(offset, ts, msg)`.

    `None` is a legitimate offset — a stream with no log — and a legitimate
    `ts`, for a row from a log that predates the stamp. Everything else here
    is a peer that is not a streamcast server, which is why each shape gets
    its own message rather than one "malformed frame".
    """
    try:
        triple = _DECODER.decode(frame)
    except msgspec.DecodeError as exc:
        msg = f"a data frame is not JSON: {frame[:120]!r}"
        raise ProtocolError(msg) from exc

    if not isinstance(triple, list) or len(triple) != 3:
        msg = f"a data frame is not an [offset, ts, msg] triple: {frame[:120]!r}"
        raise ProtocolError(msg)

    offset, ts, message = triple
    if offset is not None and not isinstance(offset, int):
        msg = f"a frame's offset is {type(offset).__name__}, not an integer or null"
        raise ProtocolError(msg)

    if ts is not None and not isinstance(ts, int):
        msg = f"a frame's ts is {type(ts).__name__}, not an integer or null"
        raise ProtocolError(msg)

    if not isinstance(message, dict):
        msg = f"a frame's message is {type(message).__name__}, not an object"
        raise ProtocolError(msg)

    return offset, ts, message


def control_frame(kind: str, **fields: object) -> bytes:
    """A control frame, as the bytes the server sends: `{"control": kind, ...}`.

    The one encoder, so the kind is always the first key and a raw reader
    sees `{"control":"replay_end","end_offset":1861}` exactly as SPEC §2
    prints it.
    """
    return _ENCODER.encode({"control": kind, **fields})


def parse_control(frame: str | bytes) -> tuple[str, dict[str, object]]:
    """A control frame, as `(kind, fields)`, or `ProtocolError`.

    Read only for a frame `decode` refused as not a row, which on a
    connection that selected `CONTROL` is where a control frame lands: it
    comes once per subscription, so it is parsed a second time here rather
    than every row paying for a branch in `decode`. A kind this build knows
    has its fields checked; a kind it does not know is returned unchecked,
    for the caller to skip.
    """
    try:
        fields = _DECODER.decode(frame)
    except msgspec.DecodeError as exc:
        msg = f"a data frame is not JSON: {frame[:120]!r}"
        raise ProtocolError(msg) from exc

    if not isinstance(fields, dict):
        msg = f"a frame is neither a row nor a control frame: {frame[:120]!r}"
        raise ProtocolError(msg)

    kind = fields.pop("control", None)
    if not isinstance(kind, str):
        msg = f"an object frame names no control kind: {frame[:120]!r}"
        raise ProtocolError(msg)

    if kind == "replay_end":
        if "end_offset" not in fields:
            msg = "replay_end carries no end_offset"
            raise ProtocolError(msg)

        end = fields["end_offset"]
        if end is not None and (isinstance(end, bool) or not isinstance(end, int)):
            msg = f"replay_end's end_offset is {end!r:.40}, not an integer or null"
            raise ProtocolError(msg)

    return kind, fields


@dataclass(frozen=True, slots=True)
class Greeting:
    """What the server says before the first message, and the only reply there is.

    It exists so that "the connection opened" means something on a stream that
    is silent — which, for market data outside a session, is most of them. A
    subscriber that gets this knows the server understood its offset, knows
    whether the offsets it is about to see survive a server restart, and knows
    what is about to be replayed before any of it arrives.
    """

    version: int
    stream: str
    end_offset: int | None
    """The offset the next message will be assigned, as of this subscribe.

    Also the exclusive upper bound of `replay`: everything below it comes from
    the log, everything from it up arrives live. That partition is what makes
    the replay/live join gap-free, and publishing the number lets a subscriber
    check it. Processing across reconnects can still redeliver.
    """

    replay: tuple[int, int] | None
    """The `[start, end)` about to be replayed, or None for a live-only subscribe.

    This is an offset window, not a row count: restore fences leave gaps in
    offset space, and `where` can exclude rows within the window.
    """

    metadata: str | None
    """Where the hint naming the stream's current metadata version is, or None
    for a stream with no log.

    What `StreamHandle.snapshot` opens to read the stream's history without this
    server — every log, where each is published, and what each holds. Every
    version the hint names is immutable, so a reader that opens the stream
    again — a live view every few seconds — reads only the hint (#123). An
    `s3://` URI beside the published tables, or for a stream without one a
    `file://` path on the server's machine, readable there and nowhere else.
    Credentials are the reader's own; a server that sent them would be
    handing every subscriber its keys.

    From a protocol-4 server, its `metadata_hint`; from one from before the
    versions, which names no hint, its plain `metadata`, which a reader takes
    as well (`StreamHandle.snapshot` reads either).
    """

    stream_id: str | None
    """The stream's id, as its metadata file records it, or None with no log.

    A reader checks the file it opens against this: a `file://` path that
    exists on two machines can be two streams, and reading the other one
    would return its history without a word.
    """

    schema: dict[str, object] | None
    """The stream's columns as JSON Schema, or None without a log.

    Published so a subscriber in another language can read the shape without
    this repo — which is most of the reason the schema is declared in JSON
    terms rather than as a `pa.schema`. It is the greeting's only unbounded
    field, and a schema large enough to matter is a stream with hundreds of
    columns, which litelink would be the wrong store for anyway.
    """

    where: dict[str, object] | None
    """The filter the server is applying, or None.

    Echoed so a subscriber can check that the predicate arrived as it meant
    it — a filter is the one request whose failure mode is silence, and a
    server that understood it differently looks identical to a quiet stream.
    """

    durable: bool
    """Whether a log is attached.

    False means the stream assigns no offsets: every frame carries `null`
    where an offset would be, and `?offset=` is refused outright rather than
    appearing to work until the day it matters. A subscriber that intends to
    resume can check this once, at subscribe, instead of discovering it from a
    cursor that was never real.
    """

    group_commit: bool = False
    """Whether this stream may commit several sends in one transaction.

    True — a stream's default — means the server may group sends that arrived
    while a commit was in flight into one transaction, for throughput: every
    row is still durable before its send returns and before any subscriber
    sees it, each send's rows are still adjacent, and offsets and order are
    unchanged, but rows from different publishers can share a commit. False
    is the stricter guarantee: each `send` and each `send_many` is its own
    commit. False too on a stream with no log, which commits nothing, and for
    a greeting without the field, from a server that never grouped.
    """

    publisher: PublisherMark | None = None
    """On an exactly-once publisher's greeting, where the broker has it.

    `last_seq` is the last seq the broker appended for this publisher (0 for
    none) and `last_offset` the offset that row got (None for none). The next
    row to send is `last_seq + 1`; a sender deletes what it holds at or below
    `last_seq`, which landed. None on every other greeting.
    """

    control: frozenset[str] = frozenset()
    """The control kinds this connection will be sent, or empty.

    A broker lists them only on a connection that selected `CONTROL`, and
    the client reads them only there: a greeting from any other connection
    has none, whatever it says. A kind may be listed that this build does
    not know (a newer broker's), and is skipped when it arrives.
    """


@dataclass(frozen=True, slots=True)
class PublisherMark:
    """An exactly-once publisher's place, as its greeting reports it."""

    id: str
    last_seq: int
    last_offset: int | None


def greeting(
    *,
    stream: str,
    end_offset: int | None,
    replay: tuple[int, int] | None,
    durable: bool,
    group_commit: bool = False,
    schema: dict[str, object] | None = None,
    metadata: str | None = None,
    stream_id: str | None = None,
    where: dict[str, object] | None = None,
    metadata_hint: str | None = None,
    publisher: dict[str, object] | None = None,
    control: Collection[str] | None = None,
) -> str:
    """The greeting, as the JSON that goes on the wire.

    `metadata` and `stream_id` say where the stream's history can be read
    from, and which stream it is; both None for a stream with no log. At
    protocol 4 `metadata` is the plain `<stream>.metadata.json`, for clients
    from before the versions, and `metadata_hint` the hint every later client
    opens instead.

    `where` is the filter the server is applying, echoed back. It is what lets
    a subscriber confirm the server understood the predicate rather than
    assume it, and it is the field that says `replay` is an UPPER BOUND on
    this subscription rather than a count — see `Greeting.where`.

    `publisher` is `{id, last_seq, last_offset}` on an exactly-once
    publisher's greeting, and the key is absent from every other: a greeting
    nobody asked a new field of is byte for byte what it was.

    `control` is the list of control kinds this broker sends, given only on
    a subscribe that selected `CONTROL`; absent otherwise, for the same
    reason.
    """
    fields: dict[str, object] = {
        "streamcast": VERSION,
        "stream": stream,
        "end_offset": end_offset,
        "replay": list(replay) if replay is not None else None,
        "durable": durable,
        "group_commit": group_commit,
        "schema": schema,
        "metadata": metadata,
        "metadata_hint": metadata_hint,
        "stream_id": stream_id,
        "where": where,
    }
    if publisher is not None:
        fields["publisher"] = publisher

    if control is not None:
        fields["control"] = list(control)

    return _ENCODER.encode(fields).decode()


def parse_greeting(frame: str | bytes) -> Greeting:
    """Read a greeting, or say precisely how the peer is not one.

    Every failure here is `ProtocolError` rather than a refusal, because all
    of them mean the thing on the other end is not a streamcast server — an
    HTTP proxy's error page, a different service on a reused port, a build
    from before the frame layout changed. A subscriber cannot recover from any
    of that by asking differently.
    """
    if isinstance(frame, bytes):
        msg = "the server's first frame was binary; a greeting is text"
        raise ProtocolError(msg)

    try:
        fields = _DECODER.decode(frame)
    except msgspec.DecodeError as exc:
        msg = f"the server's first frame is not JSON: {frame[:120]!r}"
        raise ProtocolError(msg) from exc

    if not isinstance(fields, dict) or "streamcast" not in fields:
        msg = f"the server's first frame is not a streamcast greeting: {frame[:120]!r}"
        raise ProtocolError(msg)

    version = fields["streamcast"]
    if version not in ACCEPTED:
        msg = (
            f"server speaks streamcast {version}; this build speaks "
            f"{' or '.join(map(str, ACCEPTED))}"
        )
        raise ProtocolError(msg)

    replay = fields.get("replay")
    schema = fields.get("schema")

    # The hint wherever the server names one: `metadata_hint` at 4, beside a
    # plain `metadata`; `metadata` itself at 5.
    hint = fields.get("metadata_hint")
    metadata = hint if isinstance(hint, str) else fields.get("metadata")
    stream_id = fields.get("stream_id")

    return Greeting(
        version=version,
        stream=fields.get("stream", ""),
        end_offset=None if fields["end_offset"] is None else int(fields["end_offset"]),
        replay=(int(replay[0]), int(replay[1])) if replay is not None else None,
        schema=schema if isinstance(schema, dict) else None,
        metadata=metadata if isinstance(metadata, str) else None,
        stream_id=stream_id if isinstance(stream_id, str) else None,
        where=raw_where if isinstance(raw_where := fields.get("where"), dict) else None,
        durable=bool(fields.get("durable", False)),
        group_commit=bool(fields.get("group_commit", False)),
        publisher=_mark(fields.get("publisher")),
        control=_kinds(fields.get("control")),
    )


def _kinds(raw: object) -> frozenset[str]:
    if not isinstance(raw, list):
        return frozenset()

    return frozenset(kind for kind in raw if isinstance(kind, str))


def _mark(raw: object) -> PublisherMark | None:
    if not isinstance(raw, dict):
        return None

    last_offset = raw.get("last_offset")
    return PublisherMark(
        id=str(raw.get("id", "")),
        last_seq=int(raw.get("last_seq", 0)),
        last_offset=None if last_offset is None else int(last_offset),
    )


def decode_publish(frame: str | bytes) -> dict[str, object] | list[dict[str, object]]:
    """A publish frame: one row, or a list of rows.

    The shape IS the request — an object means `send`, a list means
    `send_many` — so a publisher chooses its durability granularity the way a
    local one chooses between the two calls, with no verb to get wrong.
    """
    try:
        payload = _DECODER.decode(frame)
    except msgspec.DecodeError as exc:
        msg = f"publish frame is not JSON: {exc}"
        raise ProtocolError(msg) from None

    if isinstance(payload, dict):
        return payload

    if isinstance(payload, list):
        if not payload:
            msg = "publish frame is an empty list; send a row or a list of rows"
            raise ProtocolError(msg)

        for row in payload:
            if not isinstance(row, dict):
                msg = f"publish frame holds a {type(row).__name__}, not a row"
                raise ProtocolError(msg)

        return payload

    msg = f"publish frame is a {type(payload).__name__}, not a row or a list"
    raise ProtocolError(msg)


def encode_publish(
    payload: dict[str, object] | list[dict[str, object]],
) -> bytes:
    """A publish frame: the row, or the list, as the publisher meant it."""
    return _ENCODER.encode(payload)


def decode_publish_seq(
    frame: str | bytes,
) -> tuple[int, dict[str, object] | list[dict[str, object]]]:
    """An exactly-once publish frame: `[seq, row]` or `[seq, [rows]]`.

    A group's rows take `seq`, `seq + 1`, … in order. Seqs start at 1, so a
    seq below it is refused here as a malformed frame rather than judged.
    """
    try:
        payload = _DECODER.decode(frame)
    except msgspec.DecodeError as exc:
        msg = f"publish frame is not JSON: {exc}"
        raise ProtocolError(msg) from None

    if (
        not isinstance(payload, list)
        or len(payload) != 2  # noqa: PLR2004 — a pair
        or isinstance(payload[0], bool)
        or not isinstance(payload[0], int)
    ):
        msg = "an exactly-once publish frame is [seq, row] or [seq, [rows]]"
        raise ProtocolError(msg)

    seq, rows = payload
    if seq < 1:
        msg = f"seq={seq}; an exactly-once publisher's seqs start at 1"
        raise ProtocolError(msg)

    return seq, decode_publish(_ENCODER.encode(rows))


def encode_publish_seq(
    seq: int, payload: dict[str, object] | list[dict[str, object]]
) -> bytes:
    """An exactly-once publish frame: `[seq, row]` or `[seq, [rows]]`."""
    return _ENCODER.encode([seq, payload])


def publish_ack(offsets: list[int | None], dup: int = 0) -> str:
    """What the server says once the rows are durable.

    The offsets assigned, in the order the rows were sent — a list even for a
    single row, so a publisher parses one shape. `null` on a stream with no
    log, for the same reason a message frame carries `null` there.

    `dup` is how many leading rows of an exactly-once frame were already in
    the log: their offsets are the original ones, or `null` where the broker
    no longer remembers them (`_dedupe`). Absent when there were none, so a
    plain publisher's reply is unchanged.
    """
    if dup:
        return _ENCODER.encode({"ok": offsets, "dup": dup}).decode()

    return _ENCODER.encode({"ok": offsets}).decode()


def publish_error(error: str, **fields: object) -> str:
    """A publish the server would not take, without ending the connection.

    Not a close frame: `send` raising on one bad row leaves a local publisher
    able to send the next, and a remote one should be no worse off. The 123
    byte limit does not apply here either, so the detail arrives whole —
    litelink names the offending column and what it found, which is the part
    worth having.
    """
    return _ENCODER.encode({"error": error, **fields}).decode()


def parse_publish_reply(frame: str | bytes) -> list[int | None]:
    """The offsets, or the server's refusal as an exception."""
    try:
        payload = _DECODER.decode(frame)
    except msgspec.DecodeError as exc:
        msg = f"publish reply is not JSON: {exc}"
        raise ProtocolError(msg) from None

    if not isinstance(payload, dict):
        msg = f"publish reply is a {type(payload).__name__}, not an object"
        raise ProtocolError(msg)

    if "error" in payload:
        if payload["error"] == "gap":
            raise SequenceGap(int(payload["expected"]), int(payload["got"]))

        detail = payload.get("detail")
        if payload["error"] == "commit_failed":
            # The broker's storage, not the row: never a refusal to drop.
            raise CommitFailed(str(detail) if detail else "commit_failed")

        raise Rejected(str(detail) if detail else str(payload["error"]))

    offsets = payload.get("ok")
    if not isinstance(offsets, list):
        msg = f"publish reply carries no offsets: {payload!r}"
        raise ProtocolError(msg)

    return [None if o is None else int(o) for o in offsets]


CLOSE_REASON_LIMIT: Final = 123
"""What RFC 6455 allows a close reason to be, in bytes of UTF-8.

The limit is the reason refusals are JSON and not prose. A sentence that says
"offset 100 is below the earliest this server can still serve, which is 5000"
is 74 bytes of text a subscriber would have to parse with a regex to act on;
`{"error":"not_replayable","earliest":5000}` is 42 bytes it can act on with
`msgspec.json.decode`. Both fit; only one is readable after the next reword.
"""


def refusal(error: str, **fields: object) -> str:
    """A close reason as compact JSON, trimmed to fit `CLOSE_REASON_LIMIT`.

    Trimming drops the LAST field first and keeps going, so the caller passes
    fields in decreasing order of usefulness and `{"error": ...}` is the
    irreducible core — the code is already on the close frame, so even a fully
    trimmed reason tells the subscriber nothing it did not have. The case that
    forces this is a server serving many streams: the name list in a 4404 is
    unbounded and everything else here is not.
    """
    carried = dict(fields)
    while True:
        reason = _ENCODER.encode({"error": error, **carried}).decode()
        if len(reason.encode()) <= CLOSE_REASON_LIMIT or not carried:
            return reason

        carried.popitem()


def parse_refusal(reason: str) -> tuple[str, dict[str, object]]:
    """A close reason, as `(error, fields)`. Never raises.

    A reason this cannot read comes back as `("", {})` rather than an
    exception, because the caller is already handling a closed connection and
    the close CODE is what it dispatches on. An unparseable reason costs the
    detail, not the diagnosis — and it is exactly what arrives from a proxy or
    a load balancer that closed the connection itself.
    """
    try:
        fields = _DECODER.decode(reason)
    except msgspec.DecodeError:
        return "", {}

    if not isinstance(fields, dict):
        return "", {}

    error = fields.pop("error", "")

    return (error if isinstance(error, str) else ""), fields


def parse_subscribe(
    path: str,
) -> tuple[str, int | None | Publish, dict[str, object] | None]:
    """A request path, as the stream name and what it is asking for.

    `PUBLISH` where an offset would be, for `?publish` — one parser, because
    a publish and a subscribe are the same URL shape and routing them apart
    twice is two places for the stream name to be read differently.

    `/trades?offset=1200` is the whole of a subscribe. The name is the path
    with its leading slash removed, so a server serving one unnamed stream
    serves it at `/` and the name is `""` — which is the same empty name
    `StreamHandle()` carries, rather than a second spelling of "no name".

    Raises `ValueError` for anything malformed; the caller turns that into a
    4400, because a path this cannot read is a client bug and no amount of
    retrying changes it.
    """
    split = urlsplit(path)
    name = split.path.lstrip("/")
    query = dict(parse_qsl(split.query, keep_blank_values=True))

    unknown = set(query) - {"offset", "publish", "publisher", "where"}
    if unknown:
        msg = f"unknown query parameter(s): {', '.join(sorted(unknown))}"
        raise ValueError(msg)

    where = None
    if "where" in query:
        # Decoded here so a malformed filter is a 4400 at subscribe rather
        # than a predicate built later from something that is not a mapping.
        where = _filter.decode(query["where"])

    if "publish" in query:
        # A publisher asks for nothing and is sent nothing but the greeting,
        # so an offset alongside it is a request the server cannot honour —
        # and the likeliest cause is a subscribe URL with `?publish` pasted on.
        if "offset" in query:
            msg = "publish and offset are different requests; pass one"
            raise ValueError(msg)

        if where is not None:
            # A publisher receives nothing, so a filter over what it receives
            # is a request with no meaning rather than one worth honouring.
            msg = "publish takes no where=; a publisher receives nothing"
            raise ValueError(msg)

        if "publisher" in query:
            return name, Publish(check_publisher_id(query["publisher"])), None

        return name, PUBLISH, None

    if "publisher" in query:
        msg = "publisher= names an exactly-once publisher; it needs publish"
        raise ValueError(msg)

    raw = query.get("offset")
    if raw is None:
        return name, None, where

    try:
        offset = int(raw)
    except ValueError:
        msg = f"offset={raw!r} is not an integer"
        raise ValueError(msg) from None

    if offset < EARLIEST:
        # Refused rather than folded into EARLIEST. A negative offset is
        # almost always `last_seen - 1` arithmetic gone wrong on an empty
        # stream, and silently serving the whole log for it is the loudest
        # possible wrong answer.
        msg = f"offset={offset} is negative; {EARLIEST} means everything"
        raise ValueError(msg)

    return name, offset, where


def publish_path(uri: str, publisher: str | None = None) -> str:
    """The stream's URI, as the URL a publisher actually opens.

    `?publish` is added here rather than asked of the caller, so one address
    serves both ends: `publish(uri)` and `connect(uri)` take the same string.
    `publisher` adds `&publisher=<id>`, percent-encoded: the opt-in to
    exactly-once. A query parameter rather than a first frame, because a
    server from before the feature refuses an unknown parameter at the open
    (4400) with nothing appended, where it would read a first frame as a row.
    """
    split = urlsplit(uri)
    keys = {key for key, _ in parse_qsl(split.query, keep_blank_values=True)}
    parts = [split.query] if split.query else []
    if "publish" not in keys:
        parts.append("publish")

    if publisher is not None and "publisher" not in keys:
        parts.append(f"publisher={quote(check_publisher_id(publisher), safe='')}")

    return urlunsplit(split._replace(query="&".join(parts)))


def stream_name(stream: str) -> str:
    """The name a stream is served under, from its URI or from the name itself.

    `ws://host:8765/trades?offset=7` and `wss://broker.example/trades` are
    both `trades`: the name is the URI's path with its leading slash removed,
    as `parse_subscribe` reads it on the server, and is independent of the
    host, the port, the scheme and the query. A string that is not a `ws://`
    or `wss://` URI is taken to be the name already. Not "anything with a
    scheme": `urlsplit` reads `a:b` as scheme `a`, and a name may hold a colon.
    The scheme is compared case-insensitively, as `websockets` reads it, so
    `WS://host/trades` is `trades` too.

    A server mounted under a path prefix (the broker's app mounted at `/streams`)
    serves `trades` at `/streams/trades`, which this reads as
    `streams/trades`: the greeting's `stream` is the server's own name for it.
    """
    if not stream.lower().startswith(("ws://", "wss://")):
        return stream

    return urlsplit(stream).path.lstrip("/")


def subscribe_path(name: str, offset: int | None) -> str:
    """The inverse, for the client. Kept beside the parser so they cannot drift."""
    path = "/" + quote(name)
    if offset is None:
        return path

    return f"{path}?offset={int(offset)}"


__all__ = [
    "CLOSE_REASON_LIMIT",
    "CONTROL",
    "ControlKind",
    "KINDS",
    "EARLIEST",
    "MAX_PUBLISHER_ID_BYTES",
    "VERSION",
    "PUBLISH",
    "PublisherMark",
    "decode_publish",
    "decode_publish_seq",
    "encode_publish",
    "encode_publish_seq",
    "publish_ack",
    "publish_error",
    "publish_path",
    "parse_publish_reply",
    "Greeting",
    "Publish",
    "check_publisher_id",
    "control_frame",
    "decode",
    "encode",
    "encode_projected",
    "greeting",
    "parse_control",
    "parse_greeting",
    "parse_refusal",
    "parse_subscribe",
    "refusal",
    "stream_name",
    "subscribe_path",
]
