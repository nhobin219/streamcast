"""One broadcast: the offsets, the subscribers, and the subscribe handshake.

A `StreamHandle` is the whole of streamcast that is not transport. The broker puts it
behind a WebSocket port and `connect` reads it from the other end, but the
ordering guarantee, the offset assignment and the replay partition are all
decided here — which means they can be tested without a socket, and are.

**The invariant the rest of the library rests on: `_deliver` contains no
`await`, and neither does the pair of statements that attaches a subscriber.**
Both are therefore atomic against the event loop, and that atomicity is not a
performance note — it is the correctness argument:

* A durable row is committed by the stream's writer thread (`_writer`), in
  the order `send` queued it, and handed back in commit order. `_deliver`
  then advances the frontier and offers the frame to every subscriber with
  nothing able to interleave, so two concurrent senders cannot produce a
  subscriber that sees offset 8 before offset 7. A live-only stream, which
  has nothing to commit, does the same step inside `send`.
* In `_attach`, the subscriber joins the fan-out set and the frontier is read
  with nothing able to interleave. Every offset below the frontier has been
  delivered, so it is durable in the log; every offset from it up is either
  already in the new subscriber's queue or not yet delivered, and will be.
  The two sets partition the stream exactly — no gap, no duplicate — and that
  prevents a gap or duplicate at the replay/live join.

If an `await` is ever added inside either, both properties are gone and
nothing will fail loudly. `tests/test_invariants.py` is the guard: it
reads this module's AST and fails on an `await` in either place.

**Why the commit is off the loop.** Every stream a broker serves shares its
event loop, so a durable append on the loop — a SQLite commit and fsync, ~2 ms
— stalled every other stream for its length: measured up to 71 ms of loop lag
with one publisher sending flat out. See `_writer`.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
import time
from datetime import timedelta
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast, get_args

import litelink
import pyarrow as pa
from pydantic import TypeAdapter
from streamcast_client import _filter
from streamcast_client._codec import compile_codec
from streamcast_client._columns import Columns, parse
from streamcast_client._errors import (
    Close,
    IngestFailed,
    NotReplayable,
    ProtocolError,
    SequenceGap,
    StreamRetired,
    Unavailable,
)
from streamcast_client._passes import boot_seconds
from streamcast_client._protocol import (
    EARLIEST,
    KINDS,
    control_frame,
    decode,
    decode_publish,
    decode_publish_seq,
    encode,
    greeting,
    publish_ack,
    publish_error,
    refusal,
)
from streamcast_client._publish import MAX_IN_FLIGHT
from streamcast_client._tasks import join, thread
from websockets.exceptions import ConnectionClosed
from websockets.frames import CloseCode

from streamcast import (
    _dedupe,
    _ingest,
    _live,
    _log,
    _manifest,
    _metadata,
    _replicate,
    _schema,
    _snapshot,
    _spill,
    _versions,
)
from streamcast._limits import (
    DEDUPE_WINDOW,
    MAX_BACKLOG,
    MAX_INBOUND,
    MAX_PUBLISHERS,
    MAX_REPLAY,
    MAX_TAIL,
    PAGE_BYTES,
    PAGE_ROWS,
    SUBSCRIBER_YIELD_EVERY,
)
from streamcast._published import BATCH, ReadCache
from streamcast._spec import NAME, UPLOAD_SETTINGS, Initialization, Stream, StreamSpec
from streamcast._stats import Stats
from streamcast._subscriber import Subscriber
from streamcast._writer import Job, Writer

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterable, Mapping, Sequence
    from os import PathLike

    import pyarrow as pa
    from litelink import (
        LocalReadHandle,
        LogHandle,
        Row,
        S3Options,
        TierStatistics,
        WriteHandle,
    )
    from streamcast_client._filter import Predicate, Where

    from streamcast._transport import Peer


_LIMITS = {
    key: TypeAdapter(StreamSpec.model_fields[key].rebuild_annotation())
    for key in (
        "max_replay",
        "max_publishers",
        "max_backlog",
        "max_inbound",
        "max_in_flight",
        "max_message_bytes",
    )
}


class StreamHandle:
    """An opened stream: durable offsets, replay and live fan-out.

    Construction takes an already-open log, or makes a live-only handle; it
    opens no storage. ``open(Stream(spec=..., storage=...))`` acquires storage
    and owns the log. ``aclose`` closes owned logs and leaves lent logs open.
    The broker's lifespan owns maintenance and replication children.

    A schema-less live stream relays arbitrary JSON rows. A declared schema
    validates rows before fan-out, and a durable log supplies its own schema.
    Queue limits and replication policy belong to the handle; factory-created
    handles expose their definition through ``definition``.
    """

    __slots__ = (
        "_admission",
        "_definition",
        "_replicate",
        "_codec",
        "_columns",
        "_declared",
        "_end_offset",
        "_published_through",
        "_stats_refresh",
        "_stats_closed",
        "_floor",
        "_last_send",
        "_last_send_ts",
        "_log",
        "_max_backlog",
        "_max_in_flight",
        "_max_message_bytes",
        "_max_inbound",
        "_max_replay",
        "_name",
        "_owned",
        "_parsed",
        "_replay_published",
        "_retired",
        "_retirement",
        "_stream_id",
        "_s3",
        "_shape",
        "_stamped",
        "_started",
        "_started_ts",
        "_started_boot_s",
        "_subscribers",
        "_subscriber_yield_every",
        "_validate",
        "_writer",
        "_group_commit",
        "_queued",
        "_waiting",
        "_check_stored",
        "_claims",
        "_closing",
        "_exactly_once",
    )

    def __init__(
        self,
        name: str = "",
        *,
        log: WriteHandle | LocalReadHandle | None = None,
        owns_log: bool = False,
        max_replay: int | None = MAX_REPLAY,
        floor: int | None = None,
        retired: Sequence[tuple[Path, str]] = (),
        s3_options: S3Options | None = None,
        schema: Mapping[str, object] | None = None,
        replay_published: bool = False,
        group_commit: bool = True,
        retirement: _metadata.Retirement | None = None,
        exactly_once: bool = False,
        max_publishers: int = MAX_PUBLISHERS,
        max_backlog: int = MAX_BACKLOG,
        max_inbound: int = MAX_INBOUND,
        max_in_flight: int = MAX_IN_FLIGHT,
        max_message_bytes: int | None = None,
        replicate: bool = False,
    ) -> None:
        """Takes an already-open log and builds nothing. See `StreamHandle.open`.

        `owns_log` controls lifetime: `aclose` closes an owned log and leaves
        a lent log open. `open` sets it; a caller passing `log=` may set it too.

        `floor` and `retired` describe a MIGRATED stream, and `open`, `migrate`
        and `restore` read both off its metadata. `floor` is the offset the
        current log starts at: below it the rows are in a retired log, which
        this server does not replay from. `retired` is the `(root, name)` of
        each retired log still on this disk. Retired logs need no routine
        maintenance; the publish role finishes retirement of legacy logs.

        `s3_options` is what the broker uploads the stream's metadata file with, when the
        log publishes to S3. None resolves from the environment, as litelink
        does. It is kept, not used here: this initialiser does no I/O.

        `replay_published` says whether a replay may read the log's published
        table, below what the server holds locally; see `StreamHandle.open`.

        `schema` is for a stream WITHOUT a log: declared in JSON Schema, as
        `StreamHandle.open` takes it, and held to exactly the rule a log would hold
        it to — see `send`. A stream with a log carries its own shape, so
        passing both is refused: two declarations, one of which would be
        silently ignored.

        `exactly_once` lets publishers that name themselves
        (`publish(uri, publisher=...)`) have their rows deduped by seq; see
        `StreamHandle.open`. `max_publishers` bounds the marks cached for them
        (`MAX_PUBLISHERS`); the table in the log's buffer holds all of them.
        """
        # Use the policy model's field rules even for schema-less and lent logs.
        for key, value in (
            ("max_replay", max_replay),
            ("max_publishers", max_publishers),
            ("max_backlog", max_backlog),
            ("max_inbound", max_inbound),
            ("max_in_flight", max_in_flight),
            ("max_message_bytes", max_message_bytes),
        ):
            _LIMITS[key].validate_python(value)

        self._definition: Stream | None = None
        self._replicate = replicate
        if exactly_once and log is None:
            msg = (
                "exactly_once needs a log: the publishers' marks are committed "
                "with the rows, in the log's buffer"
            )
            raise ValueError(msg)

        if log is not None and schema is not None:
            msg = (
                "a stream with a log takes its schema from the log; pass log= "
                "or schema=, not both"
            )
            raise ValueError(msg)

        # A live-only stream's declared columns, if it has any. Converted
        # here, not deferred: it is a pure transformation, and a declaration
        # that cannot be a stream should fail at construction.
        declared_live = None if schema is None else _declaration(schema)
        # The declared column order, read once. It fixes the key order of
        # every frame, and a replayed row must encode to the same bytes as the
        # live one it repeats (I6) — so this cannot be re-derived per message
        # from whatever keys a caller's dict happened to carry.
        #
        # None for a stream with no log: there is no declared schema, so a
        # frame takes the row's own order. Such a stream is a multicaster and
        # nothing replays from it, so there is no second encoding to match.
        self._columns = (
            _log.columns(log)
            if log is not None
            else None
            if declared_live is None
            else tuple(declared_live.names)
        )
        # The declared columns as Arrow, the source of the stream's shape.
        self._declared = _log.declared(log.schema) if log is not None else declared_live
        # The shape a subscriber is told at subscribe, built once. None for a
        # stream with no log: there are no declared columns to publish. Without
        # `streamcast_ts`, which no frame carries — see `_log.declared`.
        self._shape = (
            None if self._declared is None else _schema.from_arrow(self._declared)
        )
        # That shape read back as columns — what `where=` and the codec read —
        # and the wire conversions they need, compiled once. Read from the
        # greeting's JSON rather than from the Arrow, because a client compiles
        # its codec from that same JSON with `_columns.parse`: one reading at
        # both ends, so a column cannot convert one way here and another
        # there. A stream of scalars gets `NONE`, and pays for none of it on
        # the hot path.
        #
        # A log with no columns of the application's own — litelink creates one
        # whose only column is `streamcast_ts` — publishes an empty
        # `properties`. `parse` refuses that as a declaration, and rightly; as
        # a reading of a log it means no columns to convert, so it is read as
        # exactly that rather than refusing a log this handle already serves.
        self._parsed = (
            None
            if self._declared is None
            else Columns(())
            if not self._declared.names
            else parse(_schema.from_arrow(self._declared))
        )
        self._codec = compile_codec(self._parsed)
        # **The same check a log would make, with no log.** litelink's own
        # `validate_row` — the DDL and helpers `append` uses — so a live-only
        # stream accepts exactly the rows a durable one would, and attaching
        # a log later changes nothing about what is accepted. None when there
        # is nothing to check against: a stream with a log, whose `append`
        # checks, or one with no schema, which is shape-agnostic on purpose.
        self._validate = (
            None
            if declared_live is None
            else partial(litelink.validate_row, declared_live)
        )
        # **A durable row is checked on the loop, before it is queued**, against
        # the log's whole schema — what `append` itself checks. The writer
        # commits queued rows in groups, and one bad row in a group would fail
        # every other publisher's rows in its transaction; refused here, it
        # fails alone. Started lazily, on the first send: constructing a
        # `StreamHandle` still starts nothing.
        self._check_stored = (
            None if log is None else partial(litelink.validate_row, log.schema)
        )
        # Sends that queue behind a commit in flight share the next one, unless
        # the stream opts out — then each send is its own transaction. The
        # greeting says which promise this stream makes.
        self._group_commit = group_commit and log is not None
        # Rows queued for the writer and not yet delivered, and the senders
        # waiting for that to fall below `max_inbound`. See `_room`.
        self._queued = 0
        self._waiting: list[asyncio.Future[None]] = []
        # A retired stream is read-only: its log is opened for reading, and
        # `_submit` refuses before anything could reach a writer.
        self._retirement = retirement
        self._exactly_once = exactly_once
        self._writer = (
            None
            if log is None or retirement is not None
            else Writer(
                log,  # ty: ignore[invalid-argument-type]
                self._deliver,
                self._fail,
                group=group_commit,
                publishers=_dedupe.Publishers(
                    window=DEDUPE_WINDOW, capacity=max_publishers
                )
                if exactly_once
                else None,
            )
        )
        # Which connection holds each exactly-once publisher id: one at a
        # time, and the newest claim wins (`serve_publisher`).
        self._admission = None
        self._claims: dict[str, tuple[object, Peer]] = {}
        # Superseded connections being closed, held so the tasks are not
        # collected mid-close.
        self._closing: set[asyncio.Task[None]] = set()
        # Whether `send` fills `streamcast_ts`. Decided once, per log: a log
        # created before the column existed, or one a caller opened and passed
        # in, may not have it, and its shape is not this library's to change.
        self._stamped = log is not None and _log.stamped(log)
        self._floor = floor
        # Read off the metadata file at `ensure_metadata`, which the broker calls
        # before the first subscribe; the greeting names it so a reader can
        # check the file it opens is this stream's.
        self._stream_id: str | None = None
        self._replay_published = replay_published
        self._retired = tuple(retired)
        self._s3 = s3_options
        # Closed by `aclose` only when this object owns it. A log the caller
        # opened stays the caller's — they may be sharing it, and a library
        # that closes a handle it was lent is a library you cannot lend one
        # to.
        self._owned = log if (owns_log and log is not None) else None
        self._name = name
        self._log = log
        # Limits belong to this handle, including live-only and lent-log handles.
        self._subscriber_yield_every = SUBSCRIBER_YIELD_EVERY
        self._max_backlog = max_backlog
        self._max_inbound = max_inbound
        self._max_in_flight = max_in_flight
        self._max_message_bytes = max_message_bytes
        self._max_replay = max_replay
        # Read ONCE, here, and maintained by `send` thereafter. litelink's
        # `end_offset()` is a SQLite read and `append` returns the offset it
        # assigned, so asking the log per message would be a round trip for a
        # number the previous call already returned. The one risk of a cached
        # counter — drifting from the log — cannot happen, because nothing
        # else writes this log: litelink allows exactly one writer.
        #
        # None with no log, and there is deliberately no counter to stand in.
        # An in-memory sequence would look exactly like a resume cursor to
        # every subscriber and to every operator reading a greeting, and would
        # be wrong the moment the process restarted. Nothing assigned an
        # offset, so nothing reports one.
        #
        # This is the one read left in this initialiser, and it is a read on
        # an INJECTED collaborator rather than the construction of one — a
        # fake log with an `end_offset()` substitutes cleanly, which is the
        # property litelink's rule exists to protect. Deferring it would put
        # a branch on `send`, which is the hot path, to buy nothing.
        self._end_offset: int | None = log.end_offset() if log is not None else None
        self._subscribers: set[Subscriber] = set()
        # Two clocks, deliberately. The monotonic pair is what ages are
        # measured from, so an NTP step cannot turn a live stream into an
        # apparently stale one; the wall-clock pair is what a human reads and
        # what correlates with the caller's own logs. Reading a clock is not
        # building a collaborator, so this stays out of the factory.
        self._started = time.monotonic()
        self._started_ts = time.time()
        self._started_boot_s = boot_seconds()
        # None until the first send, and it MEANS "not in this process" — the
        # log may hold millions of rows from before the last restart. That is
        # exactly why `uptime_s` is published beside it: a large `end_offset`
        # with no send is ordinary four seconds into a restart and alarming
        # six hours in, and neither number says so alone.
        self._last_send: float | None = None
        self._last_send_ts: float | None = None
        # The local watermark accessor takes SQLite's lock. Stats must not
        # take that lock on the event loop, even when another writer holds it.
        self._published_through: int | None = None
        self._stats_refresh: asyncio.Task[None] | None = None
        self._stats_closed = False

    @classmethod
    def open(
        cls, stream: Stream, *, initialization: Initialization = "open_existing"
    ) -> StreamHandle:
        """Open a durable definition, and own the returned log.

        ``create_if_absent`` creates only when neither disk nor the published
        prefix holds it. ``restore_published`` restores a published replica
        when the local log is absent, using ``restore``'s default reserves.
        Neither intent overwrites an existing replica with an empty stream.
        A failed store lookup propagates. Credentials come from ``storage``
        and are retained for metadata uploads and child processes.

        Upload settings are validated by Storage; an existing log retains its
        persisted policy and warns once if the requested upload settings differ.

        The definition is available as ``handle.definition``. Direct construction
        takes an already-open log, or builds a live-only handle, without a definition.
        """
        return cls._open(
            stream, initialization=initialization, upload_config=stream.storage.config
        )

    @classmethod
    def _open(
        cls,
        stream: Stream,
        *,
        initialization: Initialization,
        upload_config: litelink.LogConfig | None,
    ) -> StreamHandle:
        # Managed storage retains its recorded intent; the warning compares
        # today's profile without replacing that intent for create/restore.
        if initialization not in get_args(Initialization):
            raise ValueError("invalid initialization")

        spec, storage = stream.spec, stream.storage
        name, schema = spec.name, spec.schema_
        duckdb = _stream_duckdb(storage.duckdb, name, storage.root, storage.published)
        home = _metadata.home(storage.root, name)
        published = storage.published
        if published is not None and home != storage.root:
            published = _metadata.within(published, name)

        options = {
            key: getattr(spec, key)
            for key in (
                "max_replay",
                "replay_published",
                "group_commit",
                "exactly_once",
                "max_publishers",
                "max_backlog",
                "max_inbound",
                "max_in_flight",
                "max_message_bytes",
            )
        }
        options["replicate"] = storage.replicate
        retired = _open_retired(
            home, name, duckdb=duckdb, schema=schema, s3_options=storage.s3_options
        )
        if retired is not None:
            log, metadata = retired
            # Retirement needs published replay: its local tiers were evicted.
            options["replay_published"] = True
            retirement = metadata.retirement
        else:
            try:
                log, metadata = _open_or_create(
                    home,
                    name,
                    duckdb=duckdb,
                    schema=schema,
                    sort_by=spec.sort_by,
                    config=storage.config,
                    published=published,
                    s3_options=storage.s3_options,
                    prefix=storage.published,
                    create=initialization == "create_if_absent",
                )
            except _PublishedStream:
                if initialization != "restore_published" or storage.published is None:
                    raise

                opened = cls._restore(
                    name,
                    duckdb=duckdb,
                    root=storage.root,
                    published=storage.published,
                    schema=schema,
                    sort_by=spec.sort_by,
                    config=storage.config,
                    s3_options=storage.s3_options,
                    handle_options=options,
                )
                opened._definition = stream
                return opened

            retirement = None

        _warn_upload_config(name, log.config, upload_config)

        try:
            opened = cls(
                name,
                log=cast("WriteHandle | LocalReadHandle", log),
                owns_log=True,
                floor=_floor(metadata),
                retired=_retired(home, metadata),
                s3_options=storage.s3_options,
                retirement=retirement,
                **options,
            )
        except BaseException:
            log.close()
            raise

        opened._definition = stream
        return opened

    @classmethod
    def migrate(
        cls,
        name: str = "",
        *,
        root: str | PathLike[str],
        schema: Mapping[str, object],
        sort_by: Sequence[str] | None = None,
        config: object | None = None,
        s3_options: object | None = None,
        duckdb: litelink.DuckDBPolicy | None = None,
        max_replay: int | None = MAX_REPLAY,
        replay_published: bool = False,
        group_commit: bool = True,
        exactly_once: bool = False,
    ) -> StreamHandle:
        """Move a stream onto a new log with a new schema, and return it.

            stream = streamcast.StreamHandle.migrate("trades", root="data", schema=V2)
            app = streamcast.create_app(streams=stream)
            async with app.router.lifespan_context(app):
                ...

        **With the server stopped.** Nothing is migrated live: publishers are
        sending the old shape until they are changed too, so a migration is a
        deploy — stop the server, migrate, serve the result.

        Three steps, in this order:

        1. **The current log is retired.** Every buffered row is sealed, the
           whole log is published, and litelink refuses any writer from then
           on.
        2. **The next log is created** — `trades-v2`, then `-v3` — with the new
           schema, starting at EXACTLY the offset the old one ended at. The
           offsets stay one dense sequence across the seam: no fence, because
           with the server stopped nothing can send in between.
        3. **The metadata records both**, the new one as current, locally and
           beside the published tables on S3. See `_metadata`.

        **Idempotent**, so it can sit in a server's startup: a stream whose
        current log already has this schema AND every system column there is
        today (`_log.SYSTEM`) is opened, not migrated again. So migrating with
        an unchanged schema is the upgrade: a log from before a system column
        existed — `streamcast_ts`, or any added later — moves onto one that
        has it.

        **What may change: columns added, columns removed, and nullability.**
        A column's TYPE is fixed for the life of the stream, including after
        it is removed — re-adding a name takes the type it had. A stream's
        logs are read together with `UNION ALL BY NAME`, where a changed type
        coerces silently rather than failing; see `_metadata.check_types`.

        **There is no rename.** A column under a new name is one column
        removed and another added, and nothing is backfilled or merged: a
        read across the seam returns both, each null in the logs that did not
        have it. Treating them as one — `coalesce(px, price)` — is the
        application's decision, made on the table it reads back.

        `config` and `sort_by` default to the current log's, and the published
        location is the current log's — the metadata lives beside it — unless
        that was litelink's local default, which lives inside the old log's
        directory; then the new log gets its own.

        **This server replays only the current log.** A subscriber resuming
        from below the seam is refused `evicted`, naming where the current log
        starts; `catch_up=True` reads below it through `StreamHandle.snapshot`,
        which reads every log. A consumer that was caught up when the server
        stopped resumes exactly at the seam and loses nothing.

        **Exactly-once publishers' marks are carried across the seam.** Read
        from the old log before it is retired, kept in a file beside the
        metadata (`_dedupe.carried`) so a migration that dies after the
        retire still has them, and written into the new log before the
        metadata names it current. A publisher's next seq is the same on
        either side.
        """
        duckdb = _stream_duckdb(duckdb, name, root)
        root = _metadata.home(root, name)
        opened = _open_retired(
            root, name, duckdb=duckdb, schema=schema, s3_options=s3_options
        )
        if opened is not None:
            # Retired, so served as it is: never migrated onto a new log, which
            # is what reviving does (`restore(..., revive=True)`).
            log, found = opened
            return cls._read_only(
                name,
                root,
                log,
                found,
                s3_options=s3_options,
                max_replay=max_replay,
                replay_published=replay_published,
            )

        declared = _declaration(schema)
        metadata = _metadata.load(root, name)
        current = name if metadata is None else metadata.current.name
        retired = False
        try:
            old: LogHandle | None = litelink.open(
                root, current, duckdb=duckdb, s3_options=_options(s3_options)
            )
        except litelink.RetiredError:
            # **A migration that died after retiring this log** and before
            # committing the metadata. The retire is done and cannot be undone
            # — litelink refuses a writer on the log from here on — so this
            # run carries on from creating, or adopting, its successor.
            old = litelink.open(
                root,
                current,
                duckdb=duckdb,
                read_only=True,
                s3_options=_options(s3_options),
            )
            retired = True
        except FileNotFoundError:
            msg = (
                f"there is no stream {name!r} at {root} to migrate. "
                f"StreamHandle.open(..., initialization='create_if_absent') creates one."
            )
            raise FileNotFoundError(msg) from None

        try:
            if metadata is None:
                # Never served under this version, so no metadata file yet:
                # one log at the stream's name, described now — or a home
                # that lost its metadata, which takes the published copy's.
                metadata = _metadata.recovered(name, old, _options(s3_options))

            if metadata.retirement is not None:
                # Adoption can reveal an explicitly retired stream. Reopen
                # through the same schema check and read-only path as startup;
                # a retired log alone can also be an interrupted migration.
                old.close()
                old = None
                opened = _open_retired(
                    root, name, duckdb=duckdb, schema=schema, s3_options=s3_options
                )
                assert opened is not None
                log, found = opened
                return cls._read_only(
                    name,
                    root,
                    log,
                    found,
                    s3_options=s3_options,
                    max_replay=max_replay,
                    replay_published=replay_published,
                )

            _metadata.check_types(metadata.logs, _schema.from_arrow(declared))

            if (
                not retired
                and isinstance(old, litelink.WriteHandle)
                and list(_log.declared(old.schema)) == list(declared)
                and _log.is_current(old)
                and (sort_by is None or tuple(sort_by) == old.sort_by)
            ):
                # Already this shape: opened, not migrated again. Nothing is
                # written here — the broker saves and syncs the metadata of every
                # stream it starts, which also finishes a migration that died
                # between saving it and uploading it.

                opened = old
                old = None
                return cls(
                    name,
                    log=opened,
                    owns_log=True,
                    max_replay=max_replay,
                    floor=_floor(metadata),
                    retired=_retired(root, metadata),
                    s3_options=s3_options,  # ty: ignore[invalid-argument-type]
                    replay_published=replay_published,
                    group_commit=group_commit,
                    exactly_once=exactly_once,
                )

            retired_schema = old.schema
            carried = _dedupe.carried(root, name)
            if not retired and isinstance(old, litelink.WriteHandle):
                # The marks, read while the log can still be read through a
                # transaction, and kept on disk before it is retired. Written
                # even when empty, so a file left by an earlier migration can
                # never be taken for this log's.
                _dedupe.stash(carried, old.name, _dedupe.read_all(old))

            new_log, sealed = _seal_and_succeed(
                old,
                root,
                metadata.next_name(),
                duckdb=duckdb,
                declared=declared,
                sort_by=sort_by,
                config=config,
                s3_options=s3_options,
                retired=retired,
            )
        finally:
            if old is not None:
                old.close()

        try:
            # Before the metadata names the new log current, so no server ever
            # serves it without them; idempotent, so a re-run writes them again.
            marks = _dedupe.unstash(carried, current)
            if marks:
                _dedupe.write_all(new_log, marks)

        except BaseException:
            new_log.close()
            raise

        start = new_log.end_offset()
        metadata = metadata.advance(
            start,
            _metadata.describe(
                new_log.name,
                start,
                None,
                new_log.schema,
                published=new_log.published,
                sort_by=new_log.sort_by,
            ),
            span=_metadata.span(sealed),
        )
        # The retired log's statistics join the manifest, which is written
        # BEFORE `metadata.json`: the metadata is the commit, and it must
        # never point at a manifest that does not exist yet (#27).
        retired = metadata.sealed_logs[-1]
        manifest = _manifest.extend(
            _manifest.load(root, name),
            _manifest.entry(
                retired.name,
                retired.start_offset,
                retired.end_offset,
                retired_schema,
                sealed,
            ),
        )
        metadata = dataclasses.replace(metadata, manifest=_manifest.name(name))
        try:
            _versions.commit(
                root,
                metadata,
                manifest=manifest,
                published=new_log.published,
                s3_options=s3_options,  # ty: ignore[invalid-argument-type]
            )

        except BaseException:
            new_log.close()
            raise

        # The new log holds the marks and is current: the copy has done its job.
        carried.unlink(missing_ok=True)
        return cls(
            name,
            log=new_log,
            owns_log=True,
            max_replay=max_replay,
            floor=_floor(metadata),
            retired=_retired(root, metadata),
            s3_options=s3_options,  # ty: ignore[invalid-argument-type]
            replay_published=replay_published,
            group_commit=group_commit,
            exactly_once=exactly_once,
        )

    @classmethod
    def restore(
        cls,
        name: str = "",
        *,
        root: str | PathLike[str],
        published: str,
        s3_options: object | None = None,
        duckdb: litelink.DuckDBPolicy | None = None,
        binary: str | None = None,
        replay_published: bool = False,
        group_commit: bool = True,
        exactly_once: bool = False,
        max_replay: int | None = MAX_REPLAY,
        schema: Mapping[str, object] | None = None,
        sort_by: Sequence[str] | None = None,
        config: object | None = None,
        replica_reserve: int | None = None,
        published_reserve: int | None = None,
        revive: bool = False,
    ) -> StreamHandle:
        """Stand a stream up on a box that never held its log.

            stream = streamcast.StreamHandle.restore(
                "trades", root="data", published="s3://market-data/prod"
            )

        Producer-side failover, and the counterpart to `connect(cursor=)` on
        the consumer side. `StreamHandle.open` restores it only with `initialization="restore_published"`;
        this rebuilds it from its replicated WAL when there is one, and
        otherwise from its published table alone (litelink 0.10), then hands
        back a stream ready for the broker to serve and to `send` to.

        **Offsets are fenced, not reissued, and that is what makes the move
        invisible to consumers.** litelink skips `replica_reserve` (2**20)
        past what a replica recorded, or `published_reserve` (2**40) past what
        the published table says the log issued — rows written after the last
        publish are gone with the machine — so the restored stream resumes
        above anything the dead machine may have served. A consumer reconnects with the cursor it already had, sees a
        gap, and carries on — no offset it holds is ever reused for different
        data, which is the one thing a resume cannot survive. `recv` allows a
        forward jump for exactly this reason.

        **Rows inside the replication lag are lost.** Anything appended after
        the last WAL frame shipped was served to callers and never left the
        box. A PLANNED cutover has none: stop the writer, let the sidecar ship
        its last frames, then restore. Only unplanned failover loses rows, and
        it loses the ones the old box never managed to replicate.

        The staging table comes back EMPTY — its Parquet was on the dead
        machine — so a replay from local tiers sees nothing below the buffer.
        Pass `replay_published=True` to serve history from the published
        table. Nothing copies published files back down.

        **The log's shape comes from the stream's metadata**: its exact
        schema — binary encodings and system columns included, which an
        Iceberg schema does not keep — and its `sort_by`. litelink checks them
        against the replica or the table, and needs them outright for a table
        no litelink 0.10 publish stamped. `schema=` (JSON Schema, as `open`
        takes) and `sort_by=` are for a stream whose metadata predates
        recording them, or to override; `config=` replaces the restored
        log's policy, which is otherwise the replica's, or litelink's default.

        **A retired stream is refused** unless `revive=True`, which continues
        it on its next log at exactly the retired end — no fence, since
        retiring fixed the end — with the retired log's columns and sort and
        `config`. See `StreamHandle.retire`.

        **Exactly-once publishers' marks are best effort here** (`_dedupe`).
        They live in the log's buffer, so a restore from a WAL replica brings
        them back consistent with the rows it restored, and the replication
        lag loses both together. A restore from the published table alone,
        and a revive, start with none: a publisher's next row is judged
        against seq 0, and its sender is told so by the greeting's
        `last_seq`. `exactly_once` is
        otherwise as `open` takes it.

        ⚠️ **Two writers on one log corrupts it.** The fence stops offsets
        being reused; nothing stops the machine you are failing over FROM if
        it is still alive. litelink cannot detect a live writer on another
        host — measured: a restore against a live primary succeeds, both
        handles append, and both publish to the same table. Stop the old
        producer first. See `docs/SPEC.md`.
        """
        duckdb = _stream_duckdb(duckdb, name, root, published)
        return cls._restore(
            name,
            duckdb=duckdb,
            root=root,
            published=published,
            s3_options=s3_options,
            binary=binary,
            replay_published=replay_published,
            group_commit=group_commit,
            exactly_once=exactly_once,
            max_replay=max_replay,
            schema=schema,
            sort_by=sort_by,
            config=config,
            replica_reserve=replica_reserve,
            published_reserve=published_reserve,
            revive=revive,
        )

    @classmethod
    def _restore(
        cls,
        name: str = "",
        *,
        root: str | PathLike[str],
        published: str,
        s3_options: object | None = None,
        duckdb: litelink.DuckDBPolicy | None = None,
        binary: str | None = None,
        replay_published: bool = False,
        group_commit: bool = True,
        exactly_once: bool = False,
        max_replay: int | None = MAX_REPLAY,
        schema: Mapping[str, object] | None = None,
        sort_by: Sequence[str] | None = None,
        config: object | None = None,
        replica_reserve: int | None = None,
        published_reserve: int | None = None,
        revive: bool = False,
        handle_options: Mapping[str, Any] | None = None,
    ) -> StreamHandle:
        # **The metadata first**, because it says which log is current. Without
        # it this would rebuild a migrated stream's FIRST log and serve that as
        # though nothing had happened since.
        #
        # **Its own directory under the prefix first**, then the prefix
        # itself, where a stream created before that layout keeps its copy —
        # and the stream is rebuilt in the layout it was found in.
        metadata = None
        prefixes = tuple(dict.fromkeys((_metadata.within(published, name), published)))
        for prefix in prefixes:
            if _versions.occupied(prefix, name, _options(s3_options)) is not None:
                metadata = (
                    _versions.fetch(prefix, name, _options(s3_options))
                    if _metadata.remote(prefix)
                    else _metadata.load(Path(prefix.removeprefix("file://")), name)
                )
                break

        else:
            msg = (
                f"no published stream {name!r} at {' or '.join(prefixes)}; "
                "there is nothing to restore"
            )
            raise FileNotFoundError(msg)

        if _metadata.remote(published):
            if prefix != published:
                root = Path(root) / name

        else:
            root = _metadata.home(root, name)

        published = prefix

        if metadata is None:
            # A local published location has no copy beside its tables; a box
            # that holds the stream has the metadata itself. Read for one
            # thing only — whether it is retired — so a revive works there.
            local = _metadata.load(root, name)
            if local is not None and local.retirement is not None:
                metadata = local

        if metadata is not None and metadata.retirement is not None:
            if not revive:
                retirement = metadata.retirement
                raise StreamRetired(name, retirement.at, retirement.end_offset)

            # In the layout the stream was found in, as every other log it
            # makes: a stream never changes layout.
            return cls._revive(
                name,
                root,
                metadata,
                duckdb=duckdb,
                published=published,
                config=config,
                s3_options=s3_options,
                max_replay=max_replay,
                replay_published=replay_published,
                group_commit=group_commit,
                exactly_once=exactly_once,
            )

        # The shape, exactly as the stream recorded it, unless the caller
        # says otherwise; a part not recorded is left to litelink to read.
        current = None if metadata is None else metadata.current
        shape = (
            _log.with_system(_declaration(schema))
            if schema is not None
            else None
            if current is None
            else _metadata.shape(current)
        )
        if sort_by is None and current is not None:
            sort_by = current.sort_by

        # litelink's own reserves unless the caller set them: one owner.
        reserves: dict[str, Any] = {
            key: value
            for key, value in (
                ("replica_reserve", replica_reserve),
                ("published_reserve", published_reserve),
            )
            if value is not None
        }
        log = litelink.restore(
            root,
            name if current is None else current.name,
            duckdb=duckdb,
            published=published,
            s3_options=s3_options,  # ty: ignore[invalid-argument-type]
            binary=binary,
            schema=shape,
            sort_by=sort_by,
            config=config,  # ty: ignore[invalid-argument-type]
            **reserves,
        )
        try:
            if metadata is not None:
                _versions.commit(root, metadata)

            options: dict[str, Any] = {
                "max_replay": max_replay,
                "replay_published": replay_published,
                "group_commit": group_commit,
                "exactly_once": exactly_once,
                **(handle_options or {}),
            }
            return cls(
                name,
                log=log,
                owns_log=True,
                floor=_floor(metadata),
                retired=_retired(root, metadata),
                s3_options=_options(s3_options),
                **options,
            )
        except BaseException:
            log.close()
            raise

    @classmethod
    def retire(
        cls,
        name: str = "",
        *,
        root: str | PathLike[str],
        s3_options: object | None = None,
        duckdb: litelink.DuckDBPolicy | None = None,
    ) -> _metadata.Retirement:
        """Finish a stream for good: every row published, nothing more taken.

            streamcast.StreamHandle.retire("trades", root="data")

        Run with the server stopped, as `migrate` is. In order:

        1. **The published table is made complete.** litelink's `retire`
           seals every buffered row and publishes the whole log — the
           trailing run a plain `publish` holds back included — so the table
           every other machine reads ends exactly where the log does. A stream
           that merely stops being written leaves that tail on this disk.
        2. **The log refuses writers**, from any handle, for good.
        3. **The metadata records it** — when, where the log ended, how it was
           sorted and the `streamcast_ts` span — locally and beside the
           tables, with the log's statistics added to the manifest. That is
           everything reviving needs, on a box that never held the log.

        From then on the stream is served READ-ONLY: `open` and `migrate` open
        it for reading — subscribers replay and catch up, a live view simply
        sees nothing new — every send raises `StreamRetired`, and the broker
        refuses a publisher with 4410. Its maintainers do not run.

        **Undone by `restore(..., revive=True)`**, here or on another box: the
        stream continues on a new log starting where this one ended. Retiring
        published everything first, so reviving loses nothing.

        Safe to run again: an already retired stream returns its record, and
        a retire that died partway finishes.
        """
        duckdb = _stream_duckdb(duckdb, name, root)
        root = _metadata.home(root, name)
        metadata = _metadata.load(root, name)
        if metadata is not None and metadata.retirement is not None:
            return metadata.retirement

        current = name if metadata is None else metadata.current.name
        finished = False
        try:
            log: LogHandle = litelink.open(
                root, current, duckdb=duckdb, s3_options=_options(s3_options)
            )
        except litelink.RetiredError:
            # litelink retired it — a retire that died before the metadata
            # was written. Only the record is left to make.
            log = litelink.open(
                root,
                current,
                duckdb=duckdb,
                read_only=True,
                s3_options=_options(s3_options),
            )
            finished = True
        except FileNotFoundError:
            msg = f"there is no stream {name!r} at {root} to retire"
            raise FileNotFoundError(msg) from None

        try:
            if metadata is None:
                metadata = _metadata.recovered(name, log, _options(s3_options))

            if not finished and isinstance(log, litelink.WriteHandle):
                if log.config.wal_replication:
                    with _replicate.retiring(log, s3_options=s3_options):  # ty: ignore[invalid-argument-type]
                        log.retire()
                else:
                    log.retire()

            # The whole log, now all of it published.
            statistics = log.column_statistics()
            end = log.end_offset()
            schema = log.schema
            sort_by = tuple(log.sort_by) or None
            published = log.published
        finally:
            log.close()

        start_ts, end_ts = _metadata.span(statistics)
        live = metadata.live_log
        retirement = _metadata.Retirement(
            at=time.time_ns() // 1000,
            end_offset=end,
            sort_by=sort_by,
            start_ts=live.start_ts if live.start_ts is not None else start_ts,
            end_ts=end_ts,
        )
        # Its statistics join the manifest now, while they can be read: a
        # revived stream seals this log without it, maybe on another box.
        manifest = _manifest.extend(
            _manifest.load(root, name),
            _manifest.entry(live.name, live.start_offset, end, schema, statistics),
        )
        metadata = dataclasses.replace(
            metadata, manifest=_manifest.name(name), retirement=retirement
        )
        # The manifest first, then the metadata that points at it (#27).
        _versions.commit(
            root,
            metadata,
            manifest=manifest,
            published=published,
            s3_options=s3_options,  # ty: ignore[invalid-argument-type]
        )

        return retirement

    @classmethod
    def retain(
        cls,
        name: str = "",
        *,
        root: str | PathLike[str],
        max_age: timedelta | None,
        s3_options: object | None = None,
        duckdb: litelink.DuckDBPolicy | None = None,
    ) -> None:
        """Keep a stream's rows for `max_age`, or for good with None, the default.

            streamcast.StreamHandle.retain("trades", root="data", max_age=timedelta(days=30))

        **Off unless set: nothing ever leaves a stream that was not told to
        let it.** Set, a row whose `streamcast_ts` is older than `max_age`
        leaves every log of the stream — the live one and every retired one,
        here or only in its published table — on the maintainer's next pass
        and those after (`_retention`). Retired logs wholly older go entirely.

        Readers are given a grace (`_retention.GRACE`, an hour): first the
        stream's metadata says it starts at the new floor, and only after the
        grace are the files deleted, so a reader that resolved the stream
        before finishes. A subscriber or catch-up asking below the floor is
        refused; a snapshot starts there.

        Recorded in the stream's metadata, so it holds wherever the stream is
        served and needs no restart: an explicit call, as `migrate` and
        `retire` are, so two servers cannot keep different windows. A build
        from before this one ignores the setting, and one that rewrites the
        metadata drops it — set it again after running one.
        """
        duckdb = _stream_duckdb(duckdb, name, root)
        if max_age is not None and max_age <= timedelta(0):
            msg = f"max_age={max_age}: a positive window, or None to keep everything"
            raise ValueError(msg)

        root = _metadata.home(root, name)
        retention = None if max_age is None else int(max_age.total_seconds() * 1e6)
        # Over the version read, or not at all: a retention pass committing
        # meanwhile would otherwise have its floor undone, and this retried
        # against what it wrote (`_versions.commit`'s `expected`).
        for attempt in range(5):
            # From the version's own file, so it matches the name compared.
            read, metadata, _manifest_read = _versions.load(root, name)
            if metadata is None:
                # Not served yet, so no metadata: what the broker would write.
                try:
                    log = litelink.open(
                        root,
                        name,
                        duckdb=duckdb,
                        read_only=True,
                        s3_options=_options(s3_options),
                    )
                except FileNotFoundError:
                    msg = f"there is no stream {name!r} at {root} to set retention on"
                    raise FileNotFoundError(msg) from None

                try:
                    with log:
                        metadata = _metadata.recovered(name, log, _options(s3_options))
                except _versions.Conflict:
                    # Another commit gave the home a version first: read it.
                    if attempt == 4:
                        raise

                    continue

                # Adopting the published copy wrote a version: compared
                # against that, not against the none read above.
                read = _versions.version(root, name)

            try:
                _versions.commit(
                    root,
                    dataclasses.replace(metadata, retention=retention),
                    published=metadata.live_log.published,
                    s3_options=s3_options,  # ty: ignore[invalid-argument-type]
                    expected=read,
                )
            except _versions.Conflict:
                if attempt == 4:
                    raise

            else:
                return

    @classmethod
    def ingest(
        cls,
        name: str = "",
        source: pa.Table | pa.RecordBatchReader | None = None,
        *,
        root: str | PathLike[str],
        s3_options: object | None = None,
        duckdb: litelink.DuckDBPolicy | None = None,
        publish: bool = True,
        flush: bool | None = None,
    ) -> tuple[int, int] | None:
        """Append `source`, an Arrow table or batch reader, to a stopped stream.

            reader = pq.ParquetFile("trades-2025.parquet").iter_batches()
            streamcast.StreamHandle.ingest("trades", pa.RecordBatchReader.from_batches(
                schema, reader), root="data")

        Returns the offsets the rows took, `[start, end)`, or None for a source
        with no rows. litelink's `ingest`: the rows go straight to Parquet,
        not through the buffer a `send` commits to — measured there at 5.1
        million rows a second against 183 thousand — and take the next offsets
        at the END of the stream's current log, as any append does. Old rows
        loaded into a new stream before it goes live are the same call.

        **Run with the server stopped**, as `migrate` and `retire` are. These
        rows are never fanned out, so a subscriber reading live would see its
        offsets jump past the range — a hole it cannot see. Stopped, every
        subscriber comes back by offset and replays the range like any other.
        litelink also claims the whole log for the load and needs its single
        writer, so a server sharing it would have its appends and maintenance
        held for the length of the load.

        `streamcast_ts` is stamped here, at the time each batch is loaded — it
        is when the server took the row — and a source that carries it is
        refused, as a `send` is. Every declared column must be present, in any
        order, and castable to its declared type; litelink checks that before
        it reserves any offsets, so a refused source leaves no hole.

        `publish` and `flush` are litelink's: the load is pushed to the
        published table when it is durable, and its short last file too by
        default when the log replicates its WAL, which cannot carry a load. A
        push that fails leaves the rows loaded and raises: publish again (a
        server's maintainer will), never ingest again, which would load them
        twice.

        **A load that fails raises `IngestFailed`.** litelink commits a load
        a group of files at a time, so files committed before the failure
        stay, and the offsets of those written but never committed are a gap.
        The error says what landed — the source's first `rows_loaded` rows,
        at `loaded` — and, when the data was at fault, the batch and row that
        was, so the load resumes with the source from `rows_loaded`.

        A retired stream raises `StreamRetired`: revive it first.
        """
        duckdb = _stream_duckdb(duckdb, name, root)
        if source is None:
            msg = "ingest needs a source: a pyarrow Table or RecordBatchReader"
            raise TypeError(msg)

        root = _metadata.home(root, name)
        metadata = _metadata.load(root, name)
        if metadata is not None and metadata.retirement is not None:
            retirement = metadata.retirement
            raise StreamRetired(name, retirement.at, retirement.end_offset)

        current = name if metadata is None else metadata.current.name
        try:
            log = litelink.open(root, current, duckdb=duckdb, s3_options=s3_options)  # ty: ignore[invalid-argument-type]
        except litelink.RetiredError:
            # Retired in litelink by a retire that died before the metadata
            # said so — rerunning `retire` finishes it, and reviving follows.
            raise StreamRetired(name) from None
        except FileNotFoundError:
            msg = f"there is no stream {name!r} at {root} to ingest into"
            raise FileNotFoundError(msg) from None

        with log:
            reader = source.to_reader() if isinstance(source, pa.Table) else source
            if _log.STAMP in reader.schema.names:
                msg = f"{_log.STAMP!r} is stamped by the server; a source cannot supply it"
                raise ValueError(msg)

            loading = _ingest.Source(
                reader,
                stamp=_log.stamped(log),
                keep_bytes=2 * log.config.target_row_group_size,
            )
            # litelink loads only behind rows already in files, so what the
            # last server left in the buffer is cut first — what the seal
            # role does on a graceful stop, for a server that did not have one.
            while log.seal(flush=True) is not None:
                pass

            log.await_seal()
            before = log.end_offset()
            try:
                return log.ingest(loading.reader, publish=publish, flush=flush)
            except Exception as exc:
                raise _failed(name, log, loading, before, exc) from exc

    @classmethod
    def _read_only(
        cls,
        name: str,
        root: str | PathLike[str],
        log: LogHandle,
        metadata: _metadata.Metadata,
        *,
        s3_options: object | None,
        max_replay: int | None,
        replay_published: bool,
    ) -> StreamHandle:
        """A retired stream, opened to be read: it replays, and refuses sends.

        Replays from the published table whatever `replay_published` says:
        retiring evicted staging and emptied the buffer, so the table is the
        log's only copy, and a replay of the local tiers would find nothing.
        `replay_published` is taken, and ignored, so the call that opens a
        stream reads the same retired or not.
        """
        del replay_published
        return cls(
            name,
            log=log,  # ty: ignore[invalid-argument-type]
            owns_log=True,
            max_replay=max_replay,
            floor=_floor(metadata),
            retired=_retired(root, metadata),
            s3_options=s3_options,  # ty: ignore[invalid-argument-type]
            replay_published=True,
            retirement=metadata.retirement,
        )

    @classmethod
    def _revive(
        cls,
        name: str,
        root: str | PathLike[str],
        metadata: _metadata.Metadata,
        *,
        published: str,
        config: object | None,
        s3_options: object | None,
        duckdb: litelink.DuckDBPolicy | None = None,
        max_replay: int | None,
        replay_published: bool,
        group_commit: bool,
        exactly_once: bool,
    ) -> StreamHandle:
        """A retired stream continued on a new log, where the retired one ended.

        The retired log is never written again — litelink refuses — so the
        stream rotates, as `migrate` does: the next name, the same columns
        and sort, starting at exactly the retired end, so the offsets stay
        one dense sequence. Everything it needs is in the metadata, so the
        retired log need not be on this box.
        """
        retirement = metadata.retirement
        assert retirement is not None  # the caller checked
        current = metadata.current
        location = current.published or published
        successor = metadata.next_name()
        declared = _declaration(current.schema)
        if (Path(root) / successor).exists():
            # **A revive that died after creating the log** and before saving
            # the metadata: carried on from, if it is what that run made.
            log = litelink.open(
                root, successor, duckdb=duckdb, s3_options=_options(s3_options)
            )
            if (
                log.end_offset() != retirement.end_offset
                or _log.lowest(log) is not None
            ):
                log.close()
                msg = (
                    f"{Path(root) / successor} exists and is not an empty log at "
                    f"offset {retirement.end_offset}, where {current.name!r} was "
                    f"retired; nothing was revived"
                )
                raise FileExistsError(msg)

        else:
            log = litelink.new(
                root,
                successor,
                duckdb=duckdb,
                schema=_log.with_system(declared),
                sort_by=retirement.sort_by,
                config=config,  # ty: ignore[invalid-argument-type]
                published=None if not _metadata.remote(location) else location,
                s3_options=s3_options,  # ty: ignore[invalid-argument-type]
                start_offset=retirement.end_offset,
            )

        revived = metadata.revive(
            _metadata.describe(
                log.name,
                retirement.end_offset,
                None,
                log.schema,
                published=log.published,
                sort_by=log.sort_by,
            )
        )
        try:
            _versions.commit(
                root,
                revived,
                published=log.published,
                s3_options=s3_options,  # ty: ignore[invalid-argument-type]
            )

        except BaseException:
            log.close()
            raise

        return cls(
            name,
            log=log,
            owns_log=True,
            max_replay=max_replay,
            floor=_floor(revived),
            retired=_retired(root, revived),
            s3_options=s3_options,  # ty: ignore[invalid-argument-type]
            replay_published=replay_published,
            group_commit=group_commit,
            exactly_once=exactly_once,
        )

    def __repr__(self) -> str:
        durable = "durable" if self._log is not None else "live-only"
        return (
            f"<streamcast.StreamHandle {self._name!r} {durable} "
            f"end_offset={self._end_offset} subscribers={len(self._subscribers)}>"
        )

    # -- identity ----------------------------------------------------------

    # -- reading a stream's history -------------------------------------------

    @staticmethod
    async def snapshot(
        metadata_uri: str,
        *,
        as_of_offset: int | None = None,
        as_of_ts: int | None = None,
        broker: str | None = None,
        s3_options: S3Options | None = None,
        max_tail: int = MAX_TAIL,
        tail_columns: Sequence[str] | None = None,
        tail_filters: Sequence[_manifest.Term] = (),
        max_tail_bytes: int | None = None,
        memory_cache: bool = True,
        disk_cache: bool = False,
        cache_key: str | PathLike[str] | None = None,
        disk_cache_volume_limit: float = 0.8,
        memory_limit: str | None = None,
    ) -> _snapshot.Snapshot:
        """A stream's history as of one point, read from its published tables.

            snapshot = await StreamHandle.snapshot(uri)                          # all published
            snapshot = await StreamHandle.snapshot(uri, as_of_offset=123)        # that point
            snapshot = await StreamHandle.snapshot(uri, as_of_ts=t)              # by streamcast_ts
            snapshot = await StreamHandle.snapshot(uri, as_of_offset=LATEST, broker=ws)

        `metadata_uri` is the stream's metadata file: `StreamHandle.metadata_uri` on
        the server, or the greeting's on a subscriber. A `Snapshot` reads, it
        does not write: `scan`, `sql` and `rows`, then `close` (or
        `async with`). See `_snapshot` for what each point means, when the
        broker is consulted, and what is refused rather than answered short.

        `tail_columns` projects broker rows before retaining them, always
        keeping offset and stamp. Include every column a later query needs:
        omitted columns read as NULL in tail rows. `tail_filters` applies
        ANDed scan terms before projection, without changing `end_offset`.
        Neither option changes the published rows. `max_tail_bytes` bounds
        the sum of JSON-encoded kept rows, system columns included, and raises
        `SnapshotUnavailable` past it. Defaults keep full rows without a byte
        cap; `max_tail` still bounds the number of kept rows.

        **Caching is litelink's, and the caller's choice.** `memory_cache`
        (on) keeps what was read in DuckDB's external file cache for the
        process; `disk_cache` (off) keeps `s3://` reads on disk with
        `cache_httpfs`, across restarts, under `cache_key` — a directory
        relative to litelink's cache root (a stream id, say), absolute as
        given, or None for its shared `default`. `disk_cache_volume_limit` is
        how full that disk may get, everything on it counted. Only the
        caller knows what deserves a cache of its own, so nothing is keyed
        for it. Readers with different settings read through different
        databases; see `litelink.duckdb_connection`. The same keywords are on
        `scan`, `sql` and `live`. Not on `connect`: a catch-up reads its gap
        once, which no cache helps.

        **`memory_limit` caps the reader's DuckDB database** (`"1GB"`, in
        DuckDB's notation), for a reader that must leave room for more than
        DuckDB: the default is 80% of what the process may use, its cgroup's
        cap under one. A query past the limit spills where it can and raises
        `OutOfMemoryException` where it cannot. A limit is a setting of the
        database, so readers asking for different limits read through
        different databases, as with the caches. `connect(catch_up=True)`
        takes it too, for the snapshot its catch-up reads the gap through.
        """
        return await _snapshot.snapshot(
            metadata_uri,
            as_of_offset=as_of_offset,
            as_of_ts=as_of_ts,
            broker=broker,
            s3_options=s3_options,
            max_tail=max_tail,
            tail_columns=tail_columns,
            tail_filters=tail_filters,
            max_tail_bytes=max_tail_bytes,
            cache=ReadCache.of(
                memory_cache=memory_cache,
                disk_cache=disk_cache,
                cache_key=cache_key,
                disk_cache_volume_limit=disk_cache_volume_limit,
                memory_limit=memory_limit,
            ),
        )

    @staticmethod
    def scan(
        metadata_uri: str,
        *,
        as_of_offset: int | None = None,
        as_of_ts: int | None = None,
        broker: str | None = None,
        s3_options: S3Options | None = None,
        max_tail: int = MAX_TAIL,
        memory_cache: bool = True,
        disk_cache: bool = False,
        cache_key: str | PathLike[str] | None = None,
        disk_cache_volume_limit: float = 0.8,
        memory_limit: str | None = None,
        columns: Sequence[str] | None = None,
        where: str | None = None,
        filters: Sequence[_manifest.Term] = (),
        start_offset: int | None = None,
        end_offset: int | None = None,
        batch_size: int = BATCH,
    ) -> _snapshot.Reader:
        """`Snapshot.scan` on a snapshot of its own, as a `Reader`, as litelink's
        `scan` is a reader.

            table = await StreamHandle.scan(uri, where="side = 1").read_all()

        The snapshot opens at the reader's first read, so that is where a
        refusal is raised, and closes once the reader is done.
        """

        async def opening() -> _snapshot.Reader:
            snap = await StreamHandle.snapshot(
                metadata_uri,
                as_of_offset=as_of_offset,
                as_of_ts=as_of_ts,
                broker=broker,
                s3_options=s3_options,
                max_tail=max_tail,
                memory_cache=memory_cache,
                disk_cache=disk_cache,
                cache_key=cache_key,
                disk_cache_volume_limit=disk_cache_volume_limit,
                memory_limit=memory_limit,
            )
            return snap.scan(
                columns=columns,
                where=where,
                filters=filters,
                start_offset=start_offset,
                end_offset=end_offset,
                batch_size=batch_size,
            )

        return _snapshot.Reader._owning(opening)  # noqa: SLF001

    @staticmethod
    def sql(
        metadata_uri: str,
        query: str,
        *,
        as_of_offset: int | None = None,
        as_of_ts: int | None = None,
        broker: str | None = None,
        s3_options: S3Options | None = None,
        max_tail: int = MAX_TAIL,
        memory_cache: bool = True,
        disk_cache: bool = False,
        cache_key: str | PathLike[str] | None = None,
        disk_cache_volume_limit: float = 0.8,
        memory_limit: str | None = None,
        filters: Sequence[_manifest.Term] = (),
        start_offset: int | None = None,
        end_offset: int | None = None,
        batch_size: int = BATCH,
    ) -> _snapshot.Reader:
        """`Snapshot.sql` — over the table `log` — on a snapshot of its own, as
        a `Reader`, as litelink's `sql` is a reader.

            table = await StreamHandle.sql(uri, "SELECT count(*) FROM log").read_all()

        `filters` and the offsets narrow `log` and prune whole logs; the
        query's own `WHERE` does not prune. See `Snapshot.sql`. The snapshot
        opens at the reader's first read and closes once it is done.
        """

        async def opening() -> _snapshot.Reader:
            snap = await StreamHandle.snapshot(
                metadata_uri,
                as_of_offset=as_of_offset,
                as_of_ts=as_of_ts,
                broker=broker,
                s3_options=s3_options,
                max_tail=max_tail,
                memory_cache=memory_cache,
                disk_cache=disk_cache,
                cache_key=cache_key,
                disk_cache_volume_limit=disk_cache_volume_limit,
                memory_limit=memory_limit,
            )
            return snap.sql(
                query,
                filters=filters,
                start_offset=start_offset,
                end_offset=end_offset,
                batch_size=batch_size,
            )

        return _snapshot.Reader._owning(opening)  # noqa: SLF001

    @staticmethod
    async def live(
        broker: str,
        *,
        s3_options: S3Options | None = None,
        rebase_every: float = _live.REBASE_EVERY,
        where: dict[str, object] | None = None,
        start_offset: int | None = None,
        max_tail: int = MAX_TAIL,
        memory_cache: bool = True,
        disk_cache: bool = False,
        cache_key: str | PathLike[str] | None = None,
        disk_cache_volume_limit: float = 0.8,
        memory_limit: str | None = None,
        page_bytes: int | None = PAGE_BYTES,
        page_rows: int | None = PAGE_ROWS,
    ) -> _live.Live:
        """A stream's history kept current in memory: `scan` and `sql` as of now.

            async with await StreamHandle.live("ws://broker:8765/trades") as live:
                await live.sql("SELECT side, sum(amount) FROM log GROUP BY side")
                await live.wait_for(offset)     # until that row is visible

        The published tables as a base, and the broker's rows appended as they
        arrive. The broker is the only address: its greeting names where the
        history is published, read again at every reconnect. Memory holds only what is not yet published: every
        `rebase_every` seconds the base is re-pinned and the rows it covers
        are dropped. A dropped connection reconnects with catch-up; a failure
        it cannot fix is raised by the next query. See `_live`.

        `where=` narrows the view as `connect(where=)` narrows a subscription
        — equality or membership over non-null scalars — on the server and on
        the published tables alike, so every query sees only matching rows.
        `start_offset=` is the lowest offset any query sees; `LATEST` is the
        broker's frontier at open, a view of what happens from now.

        `page_bytes=` and `page_rows=` are `connect`'s, for the catch-up a
        reconnect reads: at most that much of the gap per query. See
        `_limits.PAGE_BYTES`.
        """
        return await _live.live(
            broker,
            s3_options=s3_options,
            rebase_every=rebase_every,
            where=where,
            start_offset=start_offset,
            max_tail=max_tail,
            cache=ReadCache.of(
                memory_cache=memory_cache,
                disk_cache=disk_cache,
                cache_key=cache_key,
                disk_cache_volume_limit=disk_cache_volume_limit,
                memory_limit=memory_limit,
            ),
            page_bytes=page_bytes,
            page_rows=page_rows,
        )

    @property
    def metadata_uri(self) -> str | None:
        """Where a reader finds this stream's metadata, or None with no log:
        the hint naming its current version, beside its published tables when
        they are on `s3://`, else in the stream's home as an absolute
        `file://` URI — readable on this machine only, which the `stream_id`
        check catches anywhere else.

        Every version the hint names is immutable, so a reader that opens the
        stream again reads only the hint (#123).
        """
        if self._log is None:
            return None

        return _versions.hint_uri(self._log.root, self._name, self._log.published)

    @property
    def _plain_uri(self) -> str | None:
        """The plain copy, which a protocol-4 greeting's `metadata` names for
        clients from before the versions (#135)."""
        if self._log is None:
            return None

        return _versions.plain_uri(self._log.root, self._name, self._log.published)

    @property
    def definition(self) -> Stream | None:
        """The durable definition passed to ``open``, or None when built directly."""
        return self._definition

    @property
    def replicate(self) -> bool:
        """Whether the broker runs WAL replication for this handle's log."""
        return self._replicate

    @property
    def name(self) -> str:
        """What this stream is served at. `""` is served at `/`."""
        return self._name

    @property
    def log(self) -> WriteHandle | None:
        """The litelink handle, or None.

        Closed by `aclose` when this `StreamHandle` created it from `root=`+`schema=`,
        and never when it was passed in — that one is the caller's.

        A retired stream's is opened read-only (`litelink.LocalReadHandle`):
        reads work, writes are refused by litelink.
        """
        return self._log  # ty: ignore[invalid-return-type]

    @property
    def schema(self) -> dict[str, object] | None:
        """The stream's shape as JSON Schema, or None without a log.

        What the greeting publishes, so a subscriber in another language can
        read the columns without this repo.
        """
        return None if self._shape is None else dict(self._shape)

    @property
    def retirement(self) -> _metadata.Retirement | None:
        """When the stream was retired and where it ended, or None if it is not.

        Not `retired`, which lists the logs a migration sealed.

        A retired stream is served read-only: it replays, snapshots and
        catches up, and refuses every send with `StreamRetired`. See
        `StreamHandle.retire`.
        """
        return self._retirement

    @property
    def durable(self) -> bool:
        """Whether a log is attached, and so whether offsets survive a restart."""
        return self._log is not None

    @property
    def end_offset(self) -> int | None:
        """The offset the next row will be assigned, or None without a log.

        The same quantity as litelink's `end_offset()`, and deliberately the
        same name — but an attribute here and a call there, because litelink
        reads it from SQLite and this is the counter `send` already maintains.

        None means nothing is assigning offsets, which is a different fact
        from "no rows yet" and should not be confused with 0 or 1.
        """
        return self._end_offset

    def ensure_metadata(self) -> None:
        """Write this stream's metadata file if it has none, and sync its S3 copy.

        What the broker's lifespan calls for every stream before it admits a
        connection; a failure is a failure to start. See `_metadata.ensure`. A
        stream with no log has no metadata and this does nothing.

        Also where a `StreamHandle(log=…)` learns it is part of a migrated stream:
        its initialiser does no I/O, so the seam and the retired logs are read
        off the metadata here, before the first subscriber can ask below it.
        """
        log = self._log
        if log is None:
            return

        metadata = _metadata.ensure(self._name or log.name, log, self._s3)
        self._stream_id = metadata.stream_id
        self._floor = _floor(metadata)
        self._retired = _retired(log.root, metadata)

    @property
    def retired(self) -> tuple[tuple[Path, str], ...]:
        """The `(root, name)` of each retired log still on this disk.

        The logs a MIGRATION sealed, not whether this stream is retired —
        that is `retirement`. Empty for a stream that has never migrated.
        The broker excludes them from the maintainer: retirement has already
        published, evicted and swept them.
        """
        return self._retired

    @property
    def subscribers(self) -> int:
        """How many are attached right now."""
        return len(self._subscribers)

    # -- publish -----------------------------------------------------------

    async def send(self, row: Row) -> int | None:
        """Make one row durable, then fan it out. Returns its offset.

        **None without a log**, because nothing assigned one. A live-only
        stream fans out and forgets; handing back a per-process counter would
        give the caller a number that behaves like a resume cursor until the
        day the server restarts.

        `row` is a mapping over the log's declared columns — litelink's `Row`,
        the same thing `litelink.append` takes. litelink validates it against
        the schema, so a wrong type or an unknown column raises here with a
        message naming the column, and nothing is broadcast. A live-only
        stream declared with `schema=` is held to the same rule, through
        litelink's `validate_row`.

        **A live-only stream with no schema checks nothing**, on purpose. JSON
        has no NaN or infinity, so a non-finite float sent on one reaches
        subscribers as `null` — declare a schema to have it refused.

        **Durable first.** With a log attached this returns only once the row
        is committed — one SQLite transaction at `synchronous=FULL`, which
        litelink measures at a ~400 us median — and a failure there raises
        with nothing broadcast. That ordering is the reason a crashed server
        is recoverable: a message a subscriber has seen is always a message
        the log holds, never the other way round.

        **It never awaits a consumer.** With a log it awaits its own commit,
        which runs on the stream's writer thread so that no other stream on
        the broker waits on this one's disk (`_writer`); the fan-out is a
        queue insert per subscriber, done on the loop once the commit is back.
        Without a log there is nothing to commit, and it does not await at all.
        With one it may also wait for room: past the broker's `max_inbound`
        rows queued for commit, a send waits for the disk — never for a
        consumer.

        The frame is the row as JSON text, encoded once and shared by every
        subscriber (I6) — measured at 0.285 us for a six-column row. The key
        order comes from the log's schema rather than from this dict, which is
        what makes a replay of this row byte-identical to what goes out now.

        Throughput on the durable path is one fsync per call: each send is its
        own transaction while nothing else is committing. `send_many` is the
        lever: it commits a whole group in one. By default (`group_commit`)
        sends from several publishers that queue behind a commit in flight
        share the next transaction; a stream created with `group_commit=False`
        commits each on its own, and its greeting says which.

        **On a stream with no log, a publish loop that never awaits starves
        every subscriber.** There nothing yields, so a
        `for … : await stream.send(…)` over a list in memory runs to
        completion before any pump gets the loop back, and every subscriber
        sees the whole run arrive at once — which for a run longer than
        `max_backlog` means every one of them is dropped for falling behind.
        A real publisher awaits its upstream between messages and never meets
        this. A backfill from memory should `await asyncio.sleep(0)` in its
        loop, or hand the group to `send_many` and let the subscribers take
        it at their own pace.
        """
        await self._room(1)
        [offset] = await self._submit([row])
        return offset

    async def send_many(self, rows: Iterable[Row]) -> list[int | None]:
        """Make a group of rows durable in ONE transaction, then fan each out.

        The write-throughput lever, and it is a call-site choice rather than a
        setting: one fsync for the group instead of one per message. litelink
        measures the same difference on `extend`.

        Each row still gets its own offset and its own frame, so a subscriber
        cannot tell a group from the same rows sent one at a time. That is
        deliberate — batching is the server's durability decision, and making
        it visible on the wire would make every subscriber's parser depend on
        how the publisher happened to poll.
        """
        batch = list(rows)
        if not batch:
            return []

        await self._room(len(batch))
        return list(await self._submit(batch))

    async def _room(self, rows: int) -> None:
        """Wait until `rows` more fit under `max_inbound`. Call `_submit` next,
        with no await between: what was checked here is what is queued there.

        A batch larger than the bound on its own is let in when nothing else
        is queued, so it waits rather than deadlocks. A stream with no log
        queues nothing and never waits.
        """
        if self._admission is not None and self._retirement is None:
            self._admission()

        while (
            self._writer is not None
            and self._queued
            and self._queued + rows > self._max_inbound
        ):
            waiter: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            self._waiting.append(waiter)
            await waiter

    def _drained(self, rows: int) -> None:
        """`rows` left the queue — committed or failed. Wake every waiter to
        re-check; one that still does not fit waits again. No await."""
        self._queued -= rows
        waiting, self._waiting = self._waiting, []
        for waiter in waiting:
            if not waiter.done():
                waiter.set_result(None)

    def _submit(self, batch: list[Row]) -> asyncio.Future[list[int | None]]:
        """Check `batch` and queue it — or, with no log, deliver it now.

        NO AWAIT. One step that `send`, `send_many` and a pipelined publisher
        connection all take, so the order rows are submitted in is the order
        they are committed and delivered in. Returns what resolves to their
        offsets once they are durable and fanned out; raises here, with
        nothing queued, for a row the schema refuses.

        ONE stamp for the batch, not one per row: a `send_many` is a single
        transaction and its rows commit together, so per-row values would
        imply a precision the commit does not have.
        """
        now = self._check(batch)
        if self._writer is not None:
            return self._commit(batch, now).done

        # Live-only: nothing to commit, so the delivery is this one step.
        codec = self._codec
        self._stamp(now)
        ts = self._wire_ts(now)
        for row in batch:
            wire = row if codec.outbound is None else codec.outbound(row)
            self._fan_out(row, encode(None, ts, wire, self._columns))

        done: asyncio.Future[list[int | None]] = (
            asyncio.get_running_loop().create_future()
        )
        done.set_result([None] * len(batch))
        return done

    def _submit_claimed(self, batch: list[Row], publisher: str, seq: int) -> Job:
        """`_submit` for an exactly-once publisher's frame: rows `seq`, `seq + 1`, …

        NO AWAIT, for the same reason as `_submit`, and its caller checks its
        claim directly before it. Returns the job, whose `done` resolves to
        the offsets -- the original ones for rows already in the log, `skip`
        of them -- or raises `SequenceGap`. The writer decides which, in the
        commit (`_writer`).
        """
        return self._commit(batch, self._check(batch), publisher=publisher, seq=seq)

    def _check(self, batch: list[Row]) -> int:
        """Refuse `batch` with nothing queued, or return its stamp. No await."""
        if self._retirement is not None:
            raise StreamRetired(
                self._name, self._retirement.at, self._retirement.end_offset
            )

        if self._admission is not None:
            self._admission()

        now = time.time_ns()
        codec = self._codec
        if codec.check is not None:
            # Every row, before anything is queued: one bad map refuses the
            # batch — a map sent as pairs would be stored, and then replayed
            # as a different frame.
            for row in batch:
                codec.check(row)

        if self._validate is not None:
            # A live-only stream with a schema: refused as `append` would,
            # before anything is fanned out.
            for row in batch:
                self._validate(row)

        return now

    def _commit(
        self, rows: list[Row], now: int, *, publisher: str | None = None, seq: int = 0
    ) -> Job:
        """Check `rows`, queue them for the writer, and return the job, whose
        `done` resolves to their offsets once they are committed AND
        delivered. No await: validating and queueing are one step, so two
        senders queue in the order they called."""
        writer = self._writer
        check = self._check_stored
        assert writer is not None  # only called with a log
        assert check is not None
        stored = [self._stamp_row(row, now) for row in rows] if self._stamped else rows
        for row in stored:
            check(row)

        done: asyncio.Future[list[int | None]] = (
            asyncio.get_running_loop().create_future()
        )
        job = Job(
            rows=rows, stored=stored, now=now, done=done, publisher=publisher, seq=seq
        )
        writer.submit(job)
        self._queued += len(rows)
        return job

    def _deliver(self, jobs: list[Job], offsets: list[int]) -> None:
        """Commits, back from the writer in commit order: advance the frontier
        and fan out. NO AWAIT — see the module docstring.

        One call per commit, which may be several `send`s grouped into one
        transaction; each job's appended rows are adjacent in `offsets`, in
        queue order. An exactly-once job may have appended fewer than it
        carried, or none: its leading `skip` rows were already in the log
        and are answered with their original offsets, unbroadcast, and a
        job the writer found a gap in fails with it.
        """
        codec = self._codec
        start = 0
        drained = 0
        for job in jobs:
            drained += len(job.rows)
            if job.gap is not None:
                if not job.done.done():
                    job.done.set_exception(job.gap)

                continue

            fresh = job.rows[job.skip :] if job.skip else job.rows
            mine = offsets[start : start + len(fresh)]
            start += len(fresh)
            if mine:
                self._end_offset = mine[-1] + 1
                self._stamp(job.now)
                ts = self._wire_ts(job.now)
                for offset, row in zip(mine, fresh, strict=True):
                    wire = row if codec.outbound is None else codec.outbound(row)
                    self._fan_out(row, encode(offset, ts, wire, self._columns))

            # A sender that gave up waiting has still had its rows committed
            # and delivered; there is just no one to tell.
            if not job.done.done():
                job.done.set_result([*job.prior, *mine] if job.skip else list(mine))

        self._drained(drained)

    def _fail(self, jobs: list[Job], exc: BaseException) -> None:
        """A commit that raised: nothing landed, so nothing is delivered."""
        for job in jobs:
            if not job.done.done():
                job.done.set_exception(exc)

        self._drained(sum(len(job.rows) for job in jobs))

    def _stamp(self, now: int) -> None:
        """Record that a send happened at `now`, in epoch nanoseconds. No await.

        `now` is the same wall-clock reading `_stamp_row` stored, so the
        stats' `last_send_ts` and the log's last `streamcast_ts` agree rather
        than differing by the length of the append.

        On the hot path by necessity — nothing can know afterwards when the
        last row arrived. Measured at 42 ns per clock against 2.0 ms for a
        durable `send` and 316 ns for a live-only one with no subscribers
        attached, which is the least realistic case: a stream with no log and
        nobody listening is not doing anything.
        """
        self._last_send = time.monotonic()
        self._last_send_ts = now / 1e9

    def _wire_ts(self, now: int) -> int | None:
        """The `ts` a frame for a row sent at `now` carries. No await.

        What the log stores, so a replay sends what the live frame did (I10):
        microseconds, truncated as `_stamp_row` truncates. A stream with no log
        sends it too — the server took the row then whether or not it kept it
        — and a log created before `streamcast_ts` existed sends `null`, since
        that is all its replay could send.
        """
        if self._log is not None and not self._stamped:
            return None

        return now // 1_000

    @staticmethod
    def _stamp_row(row: Row, now: int) -> Row:
        """`row` with `streamcast_ts` added, for the log. A copy, never `row`.

        A copy because the caller's dict is theirs, and because the fan-out
        and the `where=` predicate read the original: the stamp is stored as a
        column and sent by position, never as a key in the row (I6).

        **A row that already carries the column is refused**, not overwritten.
        It is the server's to fill, and a publisher that sent one would
        otherwise learn nothing about why its value never appeared — the same
        answer litelink gives for `litelink_offset`.
        """
        if _log.STAMP in row:
            msg = f"{_log.STAMP!r} is stamped by the server; a row cannot supply it"
            raise ValueError(msg)

        return {**row, _log.STAMP: now // 1_000}

    @property
    def stats(self) -> Stats:
        """This stream's facts, as of now. No verdict — see `_stats`.

        Counters and the last completed publication sample; no I/O is awaited
        here. A poll on an event loop requests a local metadata refresh, with
        at most one in flight. See `Stats.published_through` for unavailable
        samples and the inclusive/exclusive offset boundary.
        """
        if (
            self._log is not None
            and not self._stats_closed
            and (self._stats_refresh is None or self._stats_refresh.done())
        ):
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                pass
            else:
                self._stats_refresh = loop.create_task(self._refresh_publication())

        last = self._last_send
        return Stats(
            name=self._name,
            durable=self._log is not None,
            end_offset=self._end_offset,
            subscribers=len(self._subscribers),
            started_ts=self._started_ts,
            uptime_s=time.monotonic() - self._started,
            last_send_ts=self._last_send_ts,
            last_send_age_s=None if last is None else time.monotonic() - last,
            published_through=self._published_through,
        )

    async def _refresh_publication(self) -> None:
        assert self._log is not None
        try:
            value = await thread(self._log.published_through)
        except Exception:
            # An unavailable observation must not take down /stats or retain
            # a previous success as though the failed read had confirmed it.
            value = None

        if not self._stats_closed:
            self._published_through = value

    def _fan_out(self, row: Row, frame: bytes) -> None:
        """One encoded frame into every subscriber's queue that wants it.

        Encoded once by the caller and shared, so a queue entry is a pointer
        rather than a copy — which stays true with `where=` in play, because a
        filter decides whether to enqueue the shared frame rather than what to
        build. The row travels alongside it for the predicate to read.

        `offer` cannot block, raise, or detach anything, which is what makes
        iterating the set here safe without a snapshot.
        """
        for subscriber in self._subscribers:
            subscriber.offer(row, frame)

    async def aclose(self, reason: str = "server shutting down") -> None:
        """Drop every subscriber with a 1001, drain the writer, and close an
        owned log. A borrowed handle stays open.

        Concurrently, because `close` waits for each peer's close handshake
        and doing that in series is `close_timeout` per dead connection.
        """
        self._stats_closed = True
        self._published_through = None
        cancelled = False
        if self._stats_refresh is not None:
            # `thread` joins the actual read even if this waiter is cancelled;
            # an owned log must not be closed underneath the SQLite operation.
            cancelled = await join(self._stats_refresh)

        await asyncio.gather(
            *(
                subscriber.close(CloseCode.GOING_AWAY, reason)
                for subscriber in list(self._subscribers)
            ),
            return_exceptions=True,
        )

        # Whatever is queued is committed and delivered first, then the thread
        # stops — before the log it writes to can be closed underneath it.
        if self._writer is not None:
            await thread(self._writer.close)

        # A log this object opened is a log this object closes. One handed in
        # is left alone: the caller may be sharing it, and closing a borrowed
        # handle is how a library becomes one you cannot lend to.
        if self._owned is not None:
            await thread(self._owned.close)
            self._owned = None

        if cancelled:
            raise asyncio.CancelledError

    # -- subscribe ---------------------------------------------------------

    async def serve_publisher(
        self, connection: Peer, publisher: str | None = None
    ) -> None:
        """Take rows from a remote publisher and commit them as this process.

        **The whole point is that this adds no authority.** A publisher hands
        over rows; `send` and `send_many` are the same calls a local publisher
        makes, on the same handle, in the same process. litelink allows one
        writer per log and that writer is still this server — which is what
        makes remote publishing safe where a second `WriteHandle` on another
        box is not (litelink refuses neither, and cannot detect one).

        I1 is what makes concurrency free here. Each send is checked and
        queued for the stream's writer in one step, committed in that order,
        and delivered in commit order, so two handlers cannot interleave:
        `send_many` stays one transaction, and a batch's offsets are adjacent
        even with another publisher racing it.

        **A frame is a row, or a list of rows**, and the publisher chooses
        which — exactly the choice a local publisher makes between `send` and
        `send_many`, with the same consequences. The reply is the offsets
        assigned, so a publisher learns its rows are durable the way an
        `await send(...)` does.

        **Pipelined.** Each frame is queued for the writer as it is read,
        without waiting for the one before it to commit, and answered in the
        order it arrived. At most `max_in_flight` replies are owed one
        connection; past that it stops being read, which is backpressure at
        the socket, not an error.

        A row the schema refuses is answered and the connection stays open,
        because that is what the local call does: `send` raises, the caller
        catches it, and the next call works. Closing would make one bad row
        cost every good one behind it.

        **A retired stream refuses publishers**, with 4410 (`Close.RETIRED`):
        its log is open read-only and takes nothing. The stream decides, from
        what it is; subscribers still read its history.

        **`publisher` makes the connection exactly-once** (`?publisher=`),
        on a stream served with `exactly_once=True`; any other stream refuses
        it with 4412 rather than taking its rows at least once. Its frames
        carry a seq (`[seq, row]`, `[seq, [rows]]`), and the stream's writer
        judges each against the publisher's mark in the commit (`_dedupe`).

        **One live connection per publisher id.** A new claim takes the id at
        once, so the older connection queues nothing after it -- its handler
        checks the claim directly before `_submit_claimed`, with no await
        between -- and the older connection is closed with 4409. The mark the
        greeting reports is asked of the writer after the claim moved, so it
        includes every row the older connection queued: a sender that deletes
        its rows at or below `last_seq` never resends one that landed.
        """
        if self._retirement is not None:
            await connection.close(
                Close.RETIRED,
                refusal(
                    "stream_retired",
                    at=self._retirement.at,
                    end_offset=self._retirement.end_offset,
                ),
            )
            return

        token: object | None = None
        mark: dict[str, object] | None = None
        if publisher is not None:
            if not self._exactly_once or self._writer is None:
                await connection.close(
                    Close.EXACTLY_ONCE_UNAVAILABLE,
                    refusal("exactly_once_unavailable", why="stream"),
                )
                return

            token = object()
            previous = self._claims.get(publisher)
            self._claims[publisher] = (token, connection)
            # No await since the claim moved: the probe queues behind every
            # job the older connection could still queue, which is none.
            try:
                probe = self._writer.probe(publisher)
            except BaseException:
                self._release(publisher, token)
                raise

            if previous is not None:
                closing = asyncio.create_task(
                    previous[1].close(Close.SUPERSEDED, refusal("superseded"))
                )
                self._closing.add(closing)
                closing.add_done_callback(self._closing.discard)

            try:
                last_seq, last_offset = await probe
            except BaseException:
                self._release(publisher, token)
                raise

            mark = {"id": publisher, "last_seq": last_seq, "last_offset": last_offset}

        try:
            await self._serve_publisher(connection, publisher, token, mark)
        finally:
            if publisher is not None and token is not None:
                self._release(publisher, token)

    def _holds(self, publisher: str, token: object) -> bool:
        """Whether `token`'s connection still holds `publisher`. No await."""
        claim = self._claims.get(publisher)
        return claim is not None and claim[0] is token

    def _release(self, publisher: str, token: object) -> None:
        if self._holds(publisher, token):
            del self._claims[publisher]

    async def _serve_publisher(
        self,
        connection: Peer,
        publisher: str | None,
        token: object | None,
        mark: dict[str, object] | None,
    ) -> None:
        await connection.send(
            greeting(
                stream=self._name,
                end_offset=self._end_offset,
                replay=None,
                durable=self._log is not None,
                group_commit=self._group_commit,
                schema=self._shape,
                metadata=self._plain_uri,
                metadata_hint=self.metadata_uri,
                stream_id=self._stream_id,
                publisher=mark,
            )
        )

        # **Pipelined.** Each frame is checked and queued for the writer the
        # moment it is read — without waiting for the one before it to commit
        # — and its reply follows in a task of its own, in frame order. So a
        # publisher with several sends in flight keeps the writer fed, and
        # its rows group into one commit rather than waiting a round trip
        # each. The writer commits in queue order, so replies leave in the
        # order frames arrived, and a refusal takes its place in that line.
        # Bounded: a client that ignores its own window is held at the socket.
        replies: asyncio.Queue[asyncio.Future[list[int | None]] | Job | str | None] = (
            asyncio.Queue(maxsize=self._max_in_flight)
        )
        replying = asyncio.create_task(self._reply(connection, replies))
        oversized: str | None = None
        fenced = False
        try:
            async for frame in connection:
                seq = 0
                limit = self._max_message_bytes
                if limit is not None:
                    # UTF-8 bytes, as the frame came in. An ASCII `str` is
                    # measured without the copy an encode would make.
                    size = (
                        len(frame)
                        if isinstance(frame, bytes) or frame.isascii()
                        else len(frame.encode())
                    )
                    if size > limit:
                        # Closed as websockets closes a frame over its own
                        # limit, once the frames before it are answered: a
                        # publisher meets one refusal for an oversized frame,
                        # whichever stream's limit is the transport's.
                        oversized = refusal(
                            "too_big", size=size, limit=limit, stream=self._name
                        )
                        break

                try:
                    if publisher is None:
                        rows = decode_publish(frame)
                    else:
                        seq, rows = decode_publish_seq(frame)
                except ProtocolError as exc:
                    await replies.put(publish_error("bad_frame", detail=str(exc)))
                    continue

                try:
                    # **Text to bytes, before anything else.** A publisher over
                    # JSON can only send a binary value as text, in its
                    # column's encoding, and litelink refuses a `str` for a
                    # binary column.
                    inbound = self._codec.inbound
                    if inbound is not None:
                        rows = (
                            [inbound(row) for row in rows]
                            if isinstance(rows, list)
                            else inbound(rows)
                        )

                    batch: list[Row] = list(rows) if isinstance(rows, list) else [rows]
                    # Room first: at `max_inbound` this stops reading the
                    # socket, and TCP holds the publisher back.
                    await self._room(len(batch))
                    if publisher is not None and token is not None:
                        if not self._holds(publisher, token):
                            # Superseded while this frame waited for room:
                            # nothing more from this connection is queued.
                            break

                        queued = self._submit_claimed(batch, publisher, seq)
                    else:
                        queued = self._submit(batch) if batch else None

                except Unavailable:
                    # Not this row's fault, and nothing of it was queued: the
                    # connection ends as an outage, which a publisher retries,
                    # rather than `rejected`, which an outbox drops for good.
                    fenced = True
                    break

                except (ValueError, TypeError) as exc:
                    # litelink names the column and what it found. Passed
                    # through rather than summarised: a publisher debugging a
                    # schema mismatch needs the column name more than it
                    # needs a tidy sentence.
                    await replies.put(publish_error("rejected", detail=str(exc)))
                    continue

                await replies.put(queued if queued is not None else publish_ack([]))

        finally:
            # Every row read was queued and will commit; the replies still owed
            # go out if the connection lets them.
            await replies.put(None)
            await replying

        if oversized is not None:
            await connection.close(CloseCode.MESSAGE_TOO_BIG, oversized)
        elif fenced:
            await connection.close(1001, "stream unavailable")

    @staticmethod
    async def _reply(
        connection: Peer,
        replies: asyncio.Queue[asyncio.Future[list[int | None]] | Job | str | None],
    ) -> None:
        """Send each queued frame's reply, in frame order, until told to stop."""
        while (item := await replies.get()) is not None:
            if isinstance(item, str):
                reply = item
            elif isinstance(item, Job):
                try:
                    offsets = await item.done
                except SequenceGap as gap:
                    # Nothing of the frame was appended, and the connection
                    # stays open: the publisher resends from `expected`.
                    reply = publish_error("gap", expected=gap.expected, got=gap.got)
                except Exception as exc:  # noqa: BLE001 — answered, not raised
                    reply = publish_error("commit_failed", detail=str(exc))
                else:
                    reply = publish_ack(offsets, dup=item.skip)
            else:
                try:
                    reply = publish_ack(await item)
                except Exception as exc:  # noqa: BLE001 — answered, not raised
                    # The commit itself failed — the disk, SQLite — so nothing
                    # landed. Answered for this frame alone; dying here would
                    # leave the reader blocked on a queue nothing drains.
                    reply = publish_error("commit_failed", detail=str(exc))

            with contextlib.suppress(ConnectionClosed):
                await connection.send(reply)

    async def serve_subscriber(
        self,
        connection: Peer,
        requested: int | None,
        where: Where | None = None,
        *,
        control: bool = False,
    ) -> None:
        """Attach one subscriber and serve it until the connection ends.

        Raises `NotReplayable` for an offset this stream cannot serve, which
        the broker turns into a 4416, and `ValueError` for a `where=` it cannot,
        which becomes a 4400. Everything else — the greeting, the replay, the
        live pump — happens here, and the order is load-bearing.

        **`where=` filters both halves through the same compiled predicate.**
        The replay and the live queue are one stream to a subscriber, so a
        filter applied to only one of them would make a resume deliver what
        the live connection never would. `_log.rows` already yields dicts, so
        there is no second implementation and nothing to diverge — and see
        `_log.replay` for why the first replayed row is checked before it is
        filtered.

        **`control` is whether the connection selected `CONTROL`.** Its
        greeting then lists the kinds this broker sends, and its pump sends
        `{"control":"replay_end","end_offset":frontier}` between the replay
        and the live queue. The frame is encoded here from the same
        `frontier` local the greeting and the replay range use, so the three
        cannot disagree, and it means the I2 partition: nothing below
        `frontier` that this subscriber has not already been sent.
        """
        predicate = None
        terms = None
        if where is not None:
            # Validated and compiled BEFORE anything is sent, so a filter
            # naming a column this stream does not have is a refusal at
            # subscribe rather than a subscription that never delivers.
            _filter.validate(where, self._columns)
            terms = _filter.prepare(where, self._parsed)
            predicate = _filter.compile_where(terms)

        # `(log, start)` rather than `start`, so the handle a replay needs
        # travels with the decision that it is needed. The alternative is
        # re-narrowing `self._log` at the use site, which is an assertion
        # about a branch three statements away.
        resolved = await self._resolve(requested)

        subscriber = Subscriber(
            connection,
            max_backlog=self._max_backlog,
            yield_every=self._subscriber_yield_every,
            where=predicate,
        )
        # ── ATOMIC. Do not put an await between these two statements. ──
        # Joining the set first means nothing sent from here on is missed;
        # reading the frontier second means everything below it is already
        # durable. See the module docstring.
        self._subscribers.add(subscriber)
        frontier = self._end_offset
        # ──────────────────────────────────────────────────────────────

        replay: AsyncGenerator[tuple[int, bytes], None] | None = None
        replaying: tuple[int, int] | None = None
        try:
            if resolved is not None:
                if frontier is None:  # pragma: no cover — implied by `resolved`
                    # A resolved replay means `_resolve` found a log, and a
                    # log means the counter is an integer. Stated as a raise
                    # rather than an assert because the alternative — skipping
                    # the replay — would be a silent gap at the join.
                    msg = "a replay resolved against a stream with no offsets"
                    raise RuntimeError(msg)

                replaying = (resolved[1], frontier)
                replay = await self._replay_from(*resolved, frontier, predicate, terms)

            await connection.send(
                greeting(
                    stream=self._name,
                    end_offset=frontier,
                    replay=replaying,
                    durable=self._log is not None,
                    group_commit=self._group_commit,
                    schema=self._shape,
                    # Where the history is read, and whose: a subscriber
                    # checks the id against the file, so a file at the same
                    # path that belongs to another stream is refused.
                    metadata=self._plain_uri,
                    metadata_hint=self.metadata_uri,
                    stream_id=self._stream_id,
                    where=dict(where) if where is not None else None,
                    control=sorted(KINDS) if control else None,
                )
            )
            mark = control_frame("replay_end", end_offset=frontier) if control else None
            await subscriber.run(replay, mark)
        finally:
            self._subscribers.discard(subscriber)
            if replay is not None:
                # Releases the DuckDB result the scan is holding. A subscriber
                # that disconnects mid-replay leaves this generator suspended
                # otherwise, and under a reconnect storm that is an unbounded
                # number of live scans against one log.
                await replay.aclose()

    async def _resolve(self, requested: int | None) -> tuple[LogHandle, int] | None:
        """The log and offset a replay should start at, or None for live-only.

        Every refusal here is cheap and answerable before a scan is opened.
        The one that is not — an offset below what the log still holds — is
        settled in `_replay_from`, because only the scan knows.
        """
        if requested is None:
            return None

        log = self._log
        if log is None:
            raise NotReplayable("not_durable")

        frontier = self._end_offset
        if frontier is None:  # pragma: no cover — a log always has a counter
            msg = "a stream with a log has no offset counter"
            raise RuntimeError(msg)

        if requested == EARLIEST:
            # The only call that asks the log where it starts, and it is in a
            # thread because `coverage()` resolves offset extents from table
            # statistics — local file reads, and a metadata GET when the log
            # has been evicted to its published table.
            first = await thread(
                partial(_log.earliest, log, published=self._replay_published)
            )
            if first is None and self._floor is not None:
                # A migrated stream's new log is empty until its first send,
                # and the stream is not: its history is in the retired logs.
                # The earliest THIS server serves is where the current log
                # begins, so that is what EARLIEST means here.
                first = self._floor

            elif first is None:
                # **Nothing to replay: EARLIEST starts at the frontier** — where
                # a never-written log's first row will land, and all a log
                # evicted dry can still serve ("everything the stream can
                # still serve"; its history is a catch-up's to read). Not a
                # refusal: a refusal made the client subscribe again, "from
                # now", and any row committed between the two was in neither
                # — replayed by nothing, sent live to nobody. `frontier` was
                # read before the await above, so a row committed since is at
                # or above it, and the replay to the frontier at attach (I2)
                # carries it.
                first = frontier

            requested = first

        if self._floor is not None and requested < self._floor:
            # **Below the seam is a retired log, which this server does not
            # read.** Refused here rather than left to the scan, because the
            # scan cannot see it: the current log holds nothing below its
            # start, so an empty replay would pass for "nothing outstanding"
            # and the subscriber would receive a stream with the old log's
            # tail silently missing — invariant 4's hole at the join.
            raise NotReplayable("evicted", offset=requested, earliest=self._floor)

        if requested > frontier:
            raise NotReplayable("ahead", offset=requested, end_offset=frontier)

        behind = frontier - requested
        # **None means no bound, and `too_old` then never fires.** The
        # request is served from wherever the log can serve it, which on a
        # log opened with `replay_published=True` is the whole history out of
        # object storage. That is the setting that makes a plain WebSocket
        # client in any language able to replay a stream from the beginning
        # with no litelink, no credentials and no dependency on this repo —
        # see `StreamHandle.open` for what it costs.
        if self._max_replay is not None and behind > self._max_replay:
            # **The offset distance said too far. Ask what it actually costs.**
            # `max_replay` bounds the work a replay does, and that work is
            # rows — offset distance is a proxy, exact only while the offset
            # space is dense. It is not: a `restore` fences 2**20 offsets
            # that were never issued (2**40 with no WAL replica), so a consumer 150 rows behind a
            # failed-over producer measures as a million and is refused a
            # replay the server could serve instantly.
            #
            # Only reached when the free check has already failed, so an
            # ordinary subscribe never pays for it — and a subscribe about to
            # be REFUSED can afford 30 ms to find out whether it should be.
            behind = await thread(
                partial(
                    _log.rows_from, log, requested, published=self._replay_published
                )
            )

        if self._max_replay is not None and behind > self._max_replay:
            raise NotReplayable(
                "too_old", offset=requested, behind=behind, max_replay=self._max_replay
            )

        return log, requested

    async def _replay_from(
        self,
        log: LogHandle,
        start: int,
        frontier: int,
        where: Predicate | None = None,
        terms: Mapping[str, object] | None = None,
    ) -> AsyncGenerator[tuple[int, bytes], None]:
        """The replay stream, with its first row checked against the request.

        `terms` is `where` as values, for the part of it the scan can apply
        (`_log.pushdown`); `where` still decides every row.

        **Pulled one row early on purpose.** A log whose retention has passed
        the requested offset would otherwise serve from wherever it does
        start, and the subscriber would receive a stream that silently begins
        above where it asked — a hole at the join, which is the one wrong
        answer a resume must never give. Reading the first row before the
        greeting turns that into a 4416 with the offset that would have
        worked.

        An empty range is not a hole: `start == frontier` is a subscriber
        resuming with nothing outstanding, and it is the common case for a
        reconnect that lost the connection rather than the race.
        """
        stream = _log.replay(
            log,
            start,
            frontier,
            where,
            self._codec.outbound,
            terms=terms,
            published=self._replay_published,
        )
        # A log evicted below `start` holds nothing local there, and a local
        # read leaves those rows out rather than refusing; the first row's
        # offset is then above the request, and is refused just below.
        first = await anext(stream, None)
        if first is None:
            # **Nothing local in `[start, frontier)`: two causes, one a hole.**
            # A log evicted below `start` holds those rows in its published
            # table only, and a local replay leaves them out rather than
            # refusing — serving that as an empty replay would hand the
            # subscriber a stream silently missing them (invariant 4). A
            # restored log's fence is the other cause: offsets that were never
            # issued, where an empty replay is the right answer. The
            # published table tells them apart. A rare path, so `coverage()`
            # may read its manifests.
            if start < frontier and not self._replay_published:
                held = (await thread(log.coverage)).published
                if held is not None and held[1] > start:
                    first_local = await thread(
                        partial(_log.earliest, log, published=False)
                    )
                    raise NotReplayable(
                        "evicted",
                        offset=start,
                        earliest=frontier if first_local is None else first_local,
                    )

            return _empty()

        offset, _frame = first
        if offset > start:
            await stream.aclose()
            raise NotReplayable("evicted", offset=start, earliest=offset)

        # Decoded from the frame, so a binary column is text again — and the
        # filter compares bytes. `inbound` turns it back, as the client does.
        message = decode(first[1])[2]
        if self._codec.inbound is not None:
            message = self._codec.inbound(message)

        if where is not None and not where(message):
            # `_log.replay` yields its first row whatever the filter says, so
            # the check above measures the LOG's floor rather than the first
            # match. Having used it for that, drop it — the subscriber asked
            # not to be sent this row.
            #
            # Decoded rather than threaded back out of `_log.replay` as a
            # dict: it is ONE row per subscribe, 386 ns, against a second
            # return shape on the hot replay path.
            return stream

        return _prepend(first, stream)


def _open_retired(
    root: str | PathLike[str],
    name: str,
    *,
    schema: Mapping[str, object],
    s3_options: object | None = None,
    duckdb: litelink.DuckDBPolicy | None = None,
) -> tuple[LogHandle, _metadata.Metadata] | None:
    """The retired stream's log opened read-only, and its metadata — or None
    if the stream is not retired. The declared schema is checked as for a
    live stream: a declaration that disagreed would be silently ignored."""
    metadata = _metadata.load(root, name)
    if metadata is None or metadata.retirement is None:
        return None

    declared = _declaration(schema)
    log = litelink.open(
        root,
        metadata.current.name,
        duckdb=duckdb,
        read_only=True,
        s3_options=_options(s3_options),
    )
    if list(_log.declared(log.schema)) != list(declared):
        found = list(_log.columns(log))
        log.close()
        msg = (
            f"the retired stream {name!r} has columns {found}, and this call "
            f"declares {declared.names}; declare the columns it has"
        )
        raise ValueError(msg)

    return log, metadata


class _PublishedStream(FileExistsError):
    """A replica was found while opening an absent local log, before creation."""


def _open_or_create(
    root: str | PathLike[str],
    name: str,
    *,
    schema: Mapping[str, object],
    sort_by: Sequence[str] | None,
    config: object | None,
    published: str | None,
    s3_options: object | None,
    duckdb: litelink.DuckDBPolicy | None = None,
    prefix: str | None = None,
    create: bool = False,
) -> tuple[WriteHandle, _metadata.Metadata | None]:
    """The log for this stream, created if it is not there yet, and its metadata.

    Creation is explicitly requested and only happens when neither the local
    log nor a published replica exists. Restore dispatch belongs to `open`,
    which still has the caller's root and published prefix.

    **An existing log is checked against the declared schema**, because `open`
    takes none of the shape — it reads it from disk — so a declaration that
    disagreed would be silently ignored and every send would be validated
    against columns the caller did not write down. That is the failure this
    convenience would otherwise introduce.
    """
    declared = _declaration(schema)
    # A migrated stream is written to its metadata's CURRENT log, whose name
    # is not the stream's. No metadata file means it has not been served by
    # this version yet, and so has never migrated: one log, at its name.
    metadata = _metadata.load(root, name)
    current = name if metadata is None else metadata.current.name
    try:
        log = litelink.open(
            root, current, duckdb=duckdb, s3_options=_options(s3_options)
        )
    except litelink.RetiredError:
        if metadata is not None:
            raise

        # Sealed, with no metadata here to say what follows it: a home that
        # lost its metadata after a migration or a retire. Its published copy
        # says, and adopted, it is what the next open reads.
        with litelink.open(
            root,
            current,
            duckdb=duckdb,
            read_only=True,
            s3_options=_options(s3_options),
        ) as first:
            adopted = _metadata.recovered(name, first, _options(s3_options))

        if _metadata.load(root, name) is None:
            raise

        msg = (
            f"stream {name!r} had no metadata in {root}, and its log "
            f"{current!r} is sealed. Its published copy, which says what "
            f"follows it (live log {adopted.live_log.name!r}), is now in "
            f"{root}; run this again to open it."
        )
        raise ValueError(msg) from None
    except FileNotFoundError:
        if published is not None:
            # Nothing of it on this disk. A prefix that holds it is a box that
            # lost its disk, and an empty stream made here would be uploaded
            # over the metadata when a broker first serves it, and shipped over the WAL
            # replica as its next transaction: a restore after that returns
            # nothing. Restoring is the caller's choice to make, so refused.
            # Under the prefix itself too, where a stream from before its own
            # directory keeps its copy and its log: a box that lost one sees
            # a new stream's layout here (`_metadata.home`).
            held = None
            for where in dict.fromkeys((published, prefix or published)):
                held = _versions.occupied(where, name, _options(s3_options))
                if held is not None:
                    break

            if held is not None:
                msg = (
                    f"there is no stream {name!r} at {root}, and {held} already "
                    f"holds it. Pass initialization='restore_published' to StreamHandle.open, or bring "
                    f"it back with StreamHandle.restore({name!r}, "
                    f"root=..., published=...); to start it afresh, give it a "
                    f"prefix that holds nothing of it."
                )
                raise _PublishedStream(msg) from None

        if metadata is not None:
            msg = (
                f"the metadata at {_metadata.path(root, name)} names {current!r} "
                f"as the current log, and there is no log at {root}/{current}"
            )
            raise FileNotFoundError(msg) from None

        if not create:
            msg = (
                f"there is no stream {name!r} at {root}"
                + (
                    f" or its published prefix {prefix or published}"
                    if published
                    else ""
                )
                + "; pass initialization='create_if_absent' to create it"
            )
            raise FileNotFoundError(msg) from None

        return litelink.new(
            root,
            name,
            duckdb=duckdb,
            schema=_log.with_system(declared),
            sort_by=sort_by,
            config=config,  # ty: ignore[invalid-argument-type]
            published=published,
            s3_options=s3_options,  # ty: ignore[invalid-argument-type]
        ), None

    # Compared WITHOUT `streamcast_ts`, so a log created before the column
    # existed still opens: it keeps its shape and is simply never stamped. A
    # log's columns are fixed for its life; `StreamHandle.migrate` is how a stream
    # gains one.
    if list(_log.declared(log.schema)) != list(declared):
        # Read BEFORE closing. `log.schema` goes to the buffer's `meta` table,
        # so building this message after `close()` raises "Cannot operate on a
        # closed database" and buries the real complaint.
        found = list(_log.columns(log))
        log.close()
        msg = (
            f"the log at {root}/{current} has columns {found}, and this "
            f"stream declares {declared.names}. litelink fixes a log's shape at "
            f"creation, so an existing one cannot be re-declared. To change the "
            f"schema, stop the server and use StreamHandle.migrate; to keep it, "
            f"declare the columns the log has."
        )
        raise ValueError(msg)

    return log, metadata


def _options(s3_options: object | None) -> S3Options | None:
    """The `S3Options` a signature here takes as `object`, typed for the
    `litelink.open` that reopens a log.

    Every open of a stream's log is given the stream's own options. An open
    without them resolved credentials from the environment, which on a server
    whose streams publish to different stores is another store's key: the
    restart after a stream's first publish could not read its own metadata.
    """
    return cast("S3Options | None", s3_options)


def _declaration(schema: Mapping[str, object]) -> pa.Schema:
    """A declaration as Arrow, refusing the one name streamcast owns."""
    declared = _schema.to_arrow(schema)
    reserved = [name for name in declared.names if name in _log.SYSTEM]
    if reserved:
        msg = (
            f"{', '.join(map(repr, reserved))} is a column streamcast owns and "
            f"fills itself; declare the stream's own under another name"
        )
        raise ValueError(msg)

    return declared


def _floor(metadata: _metadata.Metadata | None) -> int | None:
    """Where a migrated stream's live log starts; None if it never migrated.

    None for a stream with no sealed log even though its metadata knows a
    start: below it there is nothing to point a subscriber at, and an empty
    log's `EARLIEST` starts at its first row.
    """
    if metadata is None or not metadata.sealed_logs:
        return None

    return metadata.live_log.start_offset


def _retired(
    root: str | PathLike[str], metadata: _metadata.Metadata | None
) -> tuple[tuple[Path, str], ...]:
    """The retired logs still on THIS disk, as `(root, name)`.

    Only those present: a restored stream has its current log and nothing
    else, and a maintainer asked to open a log that is not there would fail
    every pass.
    """
    if metadata is None:
        return ()

    return tuple(
        (Path(root), entry.name)
        for entry in metadata.retired
        if (Path(root) / entry.name).is_dir()
    )


def _seal_and_succeed(
    old: LogHandle,
    root: str | PathLike[str],
    name: str,
    *,
    declared: pa.Schema,
    sort_by: Sequence[str] | None,
    config: object | None,
    s3_options: object | None,
    duckdb: litelink.DuckDBPolicy | None = None,
    retired: bool = False,
) -> tuple[WriteHandle, TierStatistics]:
    """Seal `old` for good, then create the log that follows it.

    Returns the new log and `old`'s statistics (`column_statistics()`, the
    whole log). Read here — after the seal and the push, before anything new
    exists — so a failure to read them leaves the stream exactly as it was.

    The seal comes FIRST and entirely: a failure there — a published location that is
    unreachable — leaves the stream exactly as it was, one log, current, with
    its rows merely sealed earlier than the maintainer would have.
    """
    # litelink's own end-of-life: every buffered row sealed, everything
    # published IN FULL, the staging table evicted, and the log refusing any
    # append from here — from this handle or any that opens it later. It is
    # resumable, so a migration that died partway finishes it on the rerun.
    if retired:
        pass  # a rerun after a migration that died once the log was retired
    elif not isinstance(
        old, litelink.WriteHandle
    ):  # pragma: no cover — opened as a writer
        msg = f"{old.name} must be opened as a writer to retire it"
        raise TypeError(msg)
    elif old.config.wal_replication:
        with _replicate.retiring(old, s3_options=s3_options):  # ty: ignore[invalid-argument-type]
            old.retire()
    else:
        old.retire()

    # The whole log (`tier=None`). After `retire` everything is in the
    # published table, so this is the same answer `tier="published"` would
    # give — but None is the one that means "the whole log" whatever litelink
    # later does with tiers.
    statistics = old.column_statistics()

    start = old.end_offset()
    try:
        created = litelink.new(
            root,
            name,
            duckdb=duckdb,
            schema=_log.with_system(declared),
            sort_by=old.sort_by if sort_by is None else sort_by,
            config=old.config if config is None else config,  # ty: ignore[invalid-argument-type]
            # The same published location, unless it was litelink's local
            # default, which lives INSIDE the old log's directory: the new log
            # gets its own default rather than a table nested in a retired log.
            published=None if _metadata.default_published(old) else old.published,
            s3_options=s3_options,  # ty: ignore[invalid-argument-type]
            start_offset=start,
        )
    except FileExistsError:
        # **An orphan from a migration that died before its metadata was
        # saved.** Adopted only if it is exactly what this call would have
        # made and nothing has written to it; anything else is a log with
        # rows the metadata does not account for, which is not a decision to
        # make on the caller's behalf.
        orphan = litelink.open(
            root, name, duckdb=duckdb, s3_options=_options(s3_options)
        )
        if (
            orphan.end_offset() == start
            and _log.lowest(orphan) is None
            and list(_log.declared(orphan.schema)) == list(declared)
            and _log.is_current(orphan)
        ):
            return orphan, statistics

        orphan.close()
        msg = (
            f"a log already exists at {root}/{name} and the metadata does not "
            f"name it. It is not an empty log of the requested shape starting "
            f"at {start}, so it was not adopted — inspect it, and remove it if "
            f"it is the remains of an abandoned migration."
        )
        raise FileExistsError(msg) from None

    return created, statistics


async def _empty() -> AsyncGenerator[tuple[int, bytes], None]:
    """Nothing to replay. A generator rather than None so the pump has one path."""
    return
    yield  # pragma: no cover — unreachable, and what makes this a generator


async def _prepend(
    first: tuple[int, bytes], rest: AsyncGenerator[tuple[int, bytes], None]
) -> AsyncGenerator[tuple[int, bytes], None]:
    """Put back the row `_replay_from` pulled to inspect it.

    **Closes `rest` when it is closed itself.** `serve_subscriber` releases a
    replay's scan by closing what this returns, and closing a generator does
    not close the one it was iterating: without `aclosing`, the page a
    subscriber left in stays open until the abandoned generator is
    finalized, some loop turns after the subscriber has gone. A `_prepend`
    closed before its first item is asked for never runs this body, so its
    `rest` is still left to the finalizer.
    """
    yield first
    async with contextlib.aclosing(rest):
        async for item in rest:
            yield item


__all__ = ["MAX_REPLAY", "StreamHandle"]


def _failed(
    name: str,
    log: WriteHandle,
    loading: _ingest.Source,
    before: int,
    exc: Exception,
) -> IngestFailed:
    """What a failed `ingest` landed, and where in the source it failed.

    litelink commits files in groups as the load goes, so the committed part
    ends where staging does; the offsets past that and below the log's end
    were reserved for files never committed. Offsets follow the source's
    order, so the committed part is its first rows.

    **Explaining the failure must never replace it.** Anything that goes wrong
    working out where leaves litelink's message, with no location.
    """
    try:
        found = loading.locate(log.schema)
    except Exception:  # noqa: BLE001 — see the docstring
        found = None

    extent = log.staging_extent()
    committed = before if extent is None else max(before, extent[1])
    end = log.end_offset()
    batch, row, reason = (None, None, str(exc)) if found is None else found
    return IngestFailed(
        name,
        reason,
        loaded=(before, committed) if committed > before else None,
        gap=(committed, end) if end > committed else None,
        batch=batch,
        row=row,
    )


def _stream_duckdb(
    policy: litelink.DuckDBPolicy | None,
    name: str,
    root: str | PathLike[str],
    published: str | None = None,
) -> litelink.DuckDBPolicy | None:
    if policy is None or policy.spill is None:
        return policy

    if name and NAME.fullmatch(name) is None:
        raise ValueError("invalid stream name")

    # A spill base may also be the storage root: never clear a stream home.
    # The unnamed offline stream has its own leaf in the reserved namespace.
    leaf = policy.spill.directory / _spill.STREAMS / (name or ".root")
    home = _metadata.home(root, name)
    _spill.validate(leaf, (Path(root), home), _spill.data_paths(home, name, published))
    _spill.prepare(leaf)
    return dataclasses.replace(
        policy, spill=dataclasses.replace(policy.spill, directory=leaf)
    )


def _warn_upload_config(
    name: str, persisted: litelink.LogConfig, requested: litelink.LogConfig | None
) -> None:
    policy = requested if requested is not None else litelink.LogConfig()
    if any(getattr(persisted, key) != getattr(policy, key) for key in UPLOAD_SETTINGS):
        logging.getLogger(__name__).warning(
            "stream %s keeps persisted upload_concurrency and upload_part_size; "
            "storage profile upload settings do not change an existing log",
            name,
        )
