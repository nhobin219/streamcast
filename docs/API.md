# API

Everything public, on one page. [`SPEC.md`](SPEC.md) says what the system is and why;
this says what you can call.

```python
import streamcast
from streamcast import Cursor, EARLIEST, Maintain, StreamHandle, Subscription, to_arrow
```

Declare columns in JSON Schema and open a `StreamHandle`; the canonical FastAPI
application owns serving, maintenance and shutdown. Clients use `connect` and
`publish`, with `websockets` transport keywords. Server transport settings belong
to the ASGI host, rather than the stream runtime.

**Iterating a subscription yields `(offset, ts, msg)`**, not `message`. The offset is the
only thing that makes a reconnect a resume rather than a restart, and a subscriber that
has to ask for it separately will forget to. `ts` is `streamcast_ts`, when the server took
the row. `msg` is a `dict` over your declared columns **and nothing else** — the offset
and the stamp are framing, not data, and never appear inside it.

**A subscription is read-only.** It has no `send` — rather than a `send` that raises —
because publishing uses `StreamHandle.send` locally or `publish` remotely. Nothing inherits a
method it has to refuse.

**`compression` is `None` here and `"deflate"` there.** permessage-deflate is per
connection while the encode is shared: `send` encodes a frame once and hands the same
bytes to every subscriber, and deflate compresses those identical bytes once per
subscriber. Measured on a six-column trade row:

| subscribers | CPU per message, off | on |
|---|---|---|
| 1 | 0.564 µs | 4.02 µs |
| 6 | 0.564 µs | 21.3 µs |
| 50 | 0.564 µs | 173 µs |
| 200 | 0.564 µs | 691 µs |

At 50 subscribers and 30,000 msg/s that asks for 1.5M compressions/s where a core
manages roughly 290k: the server goes CPU-bound and `max_backlog` drops the subscribers
that fall behind. Off, the cost is bandwidth instead — 26.9 against 4.6 Mbit/s per
subscriber, since deflate is **5.8× smaller** here (112 bytes to 19).

Pass `compression="deflate"` when bandwidth costs more than CPU, which is a WAN with few
subscribers. There is no middle setting: without context takeover — the variant that
would let one compressed frame be shared across connections — the same frames compress
1.1×.

## Install

`uv add streamcast-client` installs the light `streamcast_client` package for
`publish`, `Publication`, `PublisherMark`, `connect`, `Subscription`, `Cursor`,
`Greeting`, `EARLIEST`, the control items (`ReplayEnd`, `Control`, `ControlKind`)
and the wire errors. It uses `websockets`, `msgspec` and
`opentelemetry-api`; it needs no broker or storage libraries.

```python
import streamcast_client

streamcast_client.connect(uri, *, offset=..., cursor=None, where=None,
                          control=None, compression=None, **kwargs)
```

The omitted `offset` reads the cursor if supplied; `offset=None` explicitly takes
the live stream. Transport keywords such as `additional_headers` pass through to
`websockets`. Subscription, publish, filter and local cursor behavior follow the
reference below. Archive and remote cursor keywords raise `TypeError` at the call.

`uv add streamcast` installs the full package, including an exact pin on the client
at the same version because the two share private wire modules. `streamcast`
re-exports the same client objects; its `connect` additionally supports catch-up,
remote cursors and their options. Broker, snapshot, inbox and outbox APIs require
this full install. The three distributions release in lockstep with one tag and
one changelog; wire compatibility remains governed by the protocol version.

`streamcast-watch` (in `watch/`) is a subscriber that alerts on rules over streams,
built on the client alone; see [Alerting on a stream](#alerting-on-a-stream-streamcast-watch).
First published in 0.33.0, install it with `pip install streamcast-watch` or run
`ghcr.io/nhobin219/streamcast-watch:0.34.3`.

## `StreamHandle`

```python
streamcast.Stream(spec=streamcast.StreamSpec(...), storage=streamcast.Storage(...))
streamcast.StreamHandle(name="", *, log=None, owns_log=False, schema=None,
    max_replay=100_000, floor=None, retired=(), s3_options=None,
    replay_published=False, group_commit=True, retirement=None,
    exactly_once=False, max_publishers=4096, max_backlog=8192,
    max_inbound=65_536, max_in_flight=64, max_message_bytes=None, replicate=False)
streamcast.StreamHandle.open(stream, *, initialization="open_existing") -> StreamHandle

streamcast.StreamHandle.migrate(name="", *, root, schema, duckdb=None, ...)  # a new log, a new schema
streamcast.StreamHandle.restore(name="", *, root, published,    # on a box without the log
                          s3_options=None, schema=None, sort_by=None, config=None,
                          replica_reserve=None, published_reserve=None,
                          revive=False, duckdb=None, ...)
streamcast.StreamHandle.retire(name="", *, root, s3_options=None, duckdb=None)  # for good; returns the
                                                            # record: .at, .end_offset
streamcast.StreamHandle.retain(name="", *, root, max_age, s3_options=None, duckdb=None)  # timedelta or None
streamcast.StreamHandle.ingest(name="", source, *, root, s3_options=None,  # Arrow, in bulk;
                         publish=True, flush=None, duckdb=None)                    # -> (start, end)
```

`name` is where it is served: `"trades"` at `/trades`, `""` at `/`. It is the name's only
home — routing and the greeting both read it, so they cannot disagree.

**`Stream` is a frozen definition** composed of `spec: StreamSpec` and
`storage: Storage`. Both reject unknown fields. `StreamSpec` validates the JSON
Schema whitelist, sort columns and stream policy. `Storage.root` must be absolute
after expanding `~`; `s3_options` is excluded from serialization, repr and equality.

`Storage.duckdb` optionally takes a `litelink.DuckDBPolicy` (or its mapping form)
for every reader opened on behalf of the stream, including recovery and schema
migration. Its `Spill.directory` is a base: each stream owns
`<base>/.spill/streams/<name>`, creates its parents and clears leftovers when
opening. The reserved namespace keeps spill separate from stream homes even
when the base is the storage root. Creation failures are
logged; serving continues, and a query needing spill may then fail. A replay
that exhausts its pool or spill budget closes that subscription with WebSocket
1011 `stream unavailable`; other subscriptions and publishers keep running.
Without a policy the DuckDB defaults are unchanged. These limits bound DuckDB's
buffer pool, not Arrow allocations or total process RSS.
The offline APIs' legacy unnamed stream uses `<base>/.spill/streams/.root`.
Stop the broker before calling offline `retain`, `ingest` or `retire` with the
same spill base: those calls also clear that stream's leaf. Spill bases and
namespaces must belong exclusively to their owners; do not alias them to data
with symbolic links. Startup and offline operations raise `ValueError` before
creating or clearing spill if the leaf is a symbolic link, equals or contains a
known storage root or stream home, or overlaps a known log directory or local
published prefix. A leaf on or inside an existing log identified by `buffer.db`
is also refused. Scratch bases inside a storage root or named legacy home can
be used subject to these checks. Comparisons resolve relative paths and symbolic
links in parents, with an identity fallback for existing paths.

These checks do not discover every storage location. Cross-root symlinks inside
the reserved namespace are outside the exclusive-ownership contract and are not
generally refused. For example, if `R/.spill/streams` points to another storage
root `R2`, the leaf for stream `t` can resolve to the other stream's home `R2/t`;
its log is below that home at `R2/t/t`, so the existing-log ancestor check does
not detect it. Clearing spill can then delete the other stream's data. Bind
mounts and native case-insensitive volume aliases are also outside the ownership
contract and are not reliably refused. Do not rely on validation to make these
layouts safe, or change filesystem aliases between validation and cleanup.

An inspection failure on an unavailable spill path is not a validation refusal:
creation failures are logged and serving continues, as with an unavailable disk.

**`StreamHandle.open` owns the log it opens.** `initialization="open_existing"`
is the default and refuses an absent local log. `"create_if_absent"` creates only
when neither disk nor the published prefix holds the stream. `"restore_published"`
restores a published replica when the local log is absent; it never creates an
empty stream. All three preserve an existing log, check its declaration and
forward every policy and storage field. A failed store lookup propagates.
Restoring uses litelink's default reserve settings; `StreamHandle.restore` keeps
its explicit reserve overrides. Stop the old writer before restoring elsewhere.
A factory failure closes the acquired log.

`handle.definition` is the original `Stream`; direct construction has no definition
and returns `None`. The constructor opens no storage. It takes a lent log or builds
a live-only handle and validates its limits by the `StreamSpec` rules. Every limit
is a strict positive integer, except `max_replay` permits zero and `None`, and
`max_message_bytes` permits `None`. `handle.replicate` holds its replication policy.
An adopted or restored log with stored `wal_replication` enabled can be served
with `replicate=False`, including through a managed profile. The broker warns
and starts no WAL sidecar for it; set `replicate=True` or run litestream
separately to protect its WAL.
An existing log keeps its stored configuration and published location. Credentials
are passed on creation and reopening and retained for metadata uploads and child
processes. Credentials are not persisted; supply them on each open or use the environment.

**`log` is what makes an offset a resume cursor**, and it is optional — a
[tickerplant](https://code.kx.com/q/architecture/)'s log is optional too, and some kdb
implementations omit it. Without one nothing assigns
offsets at all — `send` returns None and every frame carries `null` — so `?offset=` is
refused outright rather than appearing to work until the day a subscriber needs it. With
it, every row is durable *before* any subscriber sees it.

**A stream without a log can still declare a schema**, and then it accepts exactly the rows a
stream with a log would:

```python
stream = streamcast.StreamHandle("trades", schema=SCHEMA)   # no log, still checked
```

Every row goes through litelink's own `validate_row` — the same checks `append` makes — so a
wrong type, an unknown or missing column, or a NaN or infinity raises with the message a log
would give, and nothing is sent to anyone. The greeting publishes the schema, frames follow
its column order, `where=` is checked against it, and binary and map columns work as they do
with a log. Attaching a log later changes nothing about what is accepted. The check costs
~4–14 µs a row (it depends on the machine), which a stream that declares nothing doesn't pay.
Passing `schema=` with `log=` is refused: a log carries its own.

**Without a schema a stream checks nothing**, on purpose: it is a shape-agnostic relay. One
consequence: JSON has no NaN or infinity, so a non-finite float sent on such a stream reaches
subscribers as `null`. Declare a schema to have it refused instead.

```python
from pathlib import Path

stream = streamcast.StreamHandle.open(
    streamcast.Stream(
        spec=streamcast.StreamSpec(name='trades', schema=SCHEMA, sort_by=('event_ts',)),
        storage=streamcast.Storage(root=Path('data').absolute()),
    ),
    initialization="create_if_absent",
)
```

**Any shape of log works** — the schema is yours, and `StreamHandle` reads its column order once
at construction to fix the key order on the wire.

**Who closes it depends on who opened it.** `aclose` closes a log the `StreamHandle` owns —
which `StreamHandle.open` sets — and never one passed to the initialiser, since that one stays
yours, for a process that also reads or writes it through litelink. Pass `owns_log=True`
alongside `log=` to hand over the lifetime of a handle you opened. An existing log is checked against
a declared `schema=` rather than adopted, because a declaration that disagreed with the
disk would be silently ignored and every `send` validated against columns the caller never
wrote down.

`max_replay` bounds how many rows a subscribe may replay; **`None` removes the bound**,
so nothing is ever refused as `too_old`. With `replay_published=True` that makes the
server a complete gateway to the log — any language can replay the retained history over
a plain WebSocket, with no litelink and no credentials of its own. A long replay
accumulates live messages behind it; size the handle's `max_backlog` against that backlog.
The defaults are exported as `streamcast.MAX_BACKLOG` and `streamcast.MAX_REPLAY`, for a
caller that wants to scale from them rather than restate them.

`group_commit` (on by default) lets the stream commit sends from several publishers in one
transaction when they queue behind a commit in flight — more throughput under concurrent
publishers. `group_commit=False` makes each send its own commit. See Publishing; the
greeting says which a stream makes.

### Publishing

```python
await stream.send(row: Row) -> int                      # Row = Mapping[str, object]
await stream.send_many(rows: Iterable[Row]) -> list[int]
```

`Row` is litelink's — the same mapping `litelink.append` takes, over your declared
columns. litelink validates it, so a wrong type or an unknown column raises here naming
the column, and **nothing is broadcast**.

Both return the assigned offsets, and with a log attached **the rows are durable when the
call returns** — one SQLite transaction at `synchronous=FULL`.

`send_many` commits the whole group in one transaction: *measured*, 1,707 us per message
one at a time against 10 us at a group of 100. That call size is the write-throughput
lever and it is a call-site choice; no setting tunes it.

Each row in a group still gets its own offset and its own frame, so a subscriber cannot
tell a group from the same rows sent singly. That is deliberate — batching is the server's
durability decision, and making it visible on the wire would make every subscriber's
parser depend on how the publisher happened to poll.

**Neither awaits a consumer.** With a log, each awaits its own commit, which runs on the
stream's writer thread so no other stream on the broker waits on this one's disk; without
one, neither awaits at all. See `SPEC.md` §3 for the ordering that is a correctness
property rather than a performance note — and for the one hazard on a stream with no log:
a publish loop with no `await` of its own starves every subscriber.

**Sends that queue behind a commit share the next one**, by default: under concurrent
publishers that is the throughput — measured 4,232 rows/s from 8 publishers against
~1,300 committed one at a time. Every row is still durable before its send returns and
before any subscriber sees it, in the same order, and each send's rows stay adjacent. A
lone publisher never waits for a group to form. `group_commit=False` makes each send its
own commit; the greeting's `group_commit` says which guarantee a stream makes.

The frame is the row as JSON text, encoded once with msgspec and shared by every
subscriber (I6). **Key order comes from the log's schema, not from your dict**, which is
what makes a replay of a row byte-identical to what went out live.

### Observing

```python
stream.end_offset -> int     # the offset the next message will be assigned
stream.subscribers -> int    # how many are attached right now
stream.durable -> bool       # whether a log is attached
stream.name -> str
stream.log -> WriteHandle | None
```

`end_offset` is the same quantity as litelink's `end_offset()`, and deliberately the same
name — but an attribute here and a call there, because litelink reads it from SQLite and
this is the counter `send` already maintains.

```python
await stream.aclose(reason="server shutting down") -> None
```

Drops every subscriber with a 1001, concurrently, drains the writer and closes a log the
stream owns. A handle passed with `owns_log=False` stays open.

## `create_app` and `BrokerConfig`

```python
streamcast.create_app(config=None, *, streams=()) -> fastapi.FastAPI
streamcast.BrokerConfig(
    maintain=True, transport_max_bytes=1<<20,
    subscriber_yield_every=64, stats=True, ...)
```

This is the sole broker application and runtime. `streams` is a static `StreamHandle`
or iterable; a registry configuration adds dynamic management to the same
runtime. Construction opens no files or sockets. Static streams cannot be
changed through HTTP, and their names must not overlap registered definitions.
Names route exactly: no wildcard subscription or hierarchy. Duplicate static
names are rejected. Existing logs are preserved; startup does not reset offsets.

FastAPI and uvicorn are dependencies, and uvicorn is the supported server. Run
**one worker**, lifespan enabled, without reload or pre-fork workers: the
lifespan owns each stream's writer and storage locks, so a second worker would
be a second writer. A second worker over the same logs fails to start on
their ownership locks (`BlockingIOError`); one over live-only streams, which
have nothing to lock, would start and split publishers from subscribers.
Multiple workers are not supported. Set the server's
frame ceiling to `transport_max_bytes` too: application validation happens after
ASGI transport allocation. TLS, bind address, keepalive and compression belong
to that server. Disable permessage-deflate for shared-encode fan-out unless its
per-connection CPU cost is justified for the deployment.

```python
import uvicorn
app = streamcast.create_app(streams=[trades, quotes])
# Equivalent CLI: uvicorn module:app --workers 1 --lifespan on \
#     --ws-per-message-deflate false --ws-max-size 1048576
uvicorn.run(app, host="127.0.0.1", port=8765, workers=1,
            lifespan="on", ws_per_message_deflate=False, ws_max_size=1<<20)
```

The top-level lifespan owns admission, connections, replay tasks, writers and
children. Static streams and registry-backed streams use that same owner.
Shutdown fences writes, closes peers, joins replay and writer work, then reaps
children and closes owned handles. Borrowed log handles remain the caller's.

Startup and child passes start children without waiting for readiness.
Maintainers never gate writes. A generation that requires WAL replication
opens writes only after its sidecar group is first observed ready. While
waiting for that first readiness, its observed state is `starting` for
`readiness_timeout` (30 seconds) from the initial wait, then `error` with
`children_unavailable`. Writes stay closed throughout that initial wait.
Membership changes and retries do not restart the wait. Accepted serving
intent is kept, and later observed readiness changes the state to `serving`
and opens writes without another request. After first readiness, it remains
writable for `readiness_timeout` since the last observed readiness; once
that grace lapses it reports `error` with `children_unavailable` and closes
writes. Membership changes and retries do not renew that grace.
A stream without a sidecar is writable while accepting.
A local `stream.send` then raises `ValueError("stream unavailable")`; retry
after a moment. A publisher connection is closed with 1001, as at a stop, with
nothing of the refused frame queued: `publish` raises `ConnectionClosed` and an
`outbox` reconnects and resends. It is never answered `rejected`, which an
outbox would drop from the caller's database.

| setting | default | bounds |
|---|---|---|
| `max_backlog` | 8,192 | queued frames per subscriber; overflow drops that subscriber |
| `max_inbound` | 65,536 | rows queued for commit; producers wait at capacity |
| `max_in_flight` | 64 | outstanding replies per publisher connection |
| `max_message_bytes` | `transport_max_bytes` | each incoming publisher frame |
| `subscriber_yield_every` | 64 | positive number of outbound data frames between scheduling checkpoints |

The four per-stream bounds are handle settings, also present in `StreamSpec`.
Each takes a strict positive integer; `max_message_bytes=None` uses the transport
ceiling. `subscriber_yield_every` remains a broker setting.
`transport_max_bytes` is a positive application-wide ceiling; per-stream frame
limits must fit beneath it. A batch larger than `max_inbound` enters alone.

`subscriber_yield_every` is how many data frames a subscriber is sent before
its task yields to the event loop. A send to a writable socket need not
suspend, so without the checkpoint one subscriber's ready replay would run
every other task on the loop — publishers included — out until it finished.
Replay and live delivery share one counter; 1 yields after every frame, and
there is no setting that never yields. The checkpoint is outside the atomic
commit, delivery and subscribe partition, so it changes neither frame order nor
durability. 64 is provisional: the measurement that chooses the default is not
made yet. Static streams take it from `BrokerConfig`; managed streams too.

### Mounting

A mount does not start a child lifespan. The host enters it explicitly:

```python
from contextlib import asynccontextmanager
from fastapi import FastAPI
streams = streamcast.create_app(streams=[trades, quotes])
@asynccontextmanager
async def lifespan(app):
    async with streams.router.lifespan_context(streams):
        yield
app = FastAPI(lifespan=lifespan)
app.mount("/streams", streams)
```

The child owns the same runtime whether direct or mounted. Never start another
application over those streams. See `examples/fastapi_app.py`.

### Where a stream's files live

Each stream has a directory of its own under `root`, so a root serving many streams lists
one entry per stream:

```
data/                                s3://bucket/prefix/
  trades/                              trades/
    trades.metadata/                     trades.metadata/
      version-hint.text                    version-hint.text
      00004-9f2c….metadata.json            00004-9f2c….metadata.json
      00004-9f2c….manifest.parquet         00004-9f2c….manifest.parquet
    trades.metadata.json                 trades.metadata.json      a plain copy
    trades.manifest.parquet              trades.manifest.parquet
    trades/          the first log       trades/       its published table
    trades-v2/       after a migrate     trades-v2/
  quotes/                              quotes/
```

**A stream never changes layout.** One created before 0.18 keeps the one it has, for
good: `data/trades.metadata/` beside `data/trades/`, which is its first log's
directory, with `<published>/trades.metadata/` and `<published>/trades/` on the
published side. Every log it adds keeps that layout too, through migrations, restores on
another box and revivals. A new stream starts in its own directory and stays there.
Which layout a stream has is read from what's on disk, or from where `restore` finds its
metadata, and both layouts are served alike.

To move a stream to the new layout, create a new stream and load the old one's rows into it
with [`StreamHandle.ingest`](#loading-rows-in-bulk-streamingest).

### The metadata file

Before it listens, `create_app` writes the first version of the metadata, in
`root/<stream>/<stream>.metadata/`, for every stream with a log that doesn't have one yet,
and, when the log publishes to S3, makes sure the current version under
`<published>/<stream>/<stream>.metadata/` matches it. That costs one GET, plus a PUT only when
something changed. **If either fails, `create_app` raises instead of starting.** The file is
what lets anything other than this server read the stream (#32), so a broken one is found
at deploy. The ASGI app does the same when its lifespan starts.

```json
{"streamcast_metadata": 2, "stream": "trades", "stream_id": "6f1c…",
 "sealed_logs": [], "live_log": {"name": "trades", "published": "s3://…",
 "start_offset": 1, "start_ts": 1790038800123456, …}, "manifest": null}
```

**Each change is a new version, behind a hint**, as an Iceberg table's metadata is. A
migration, retirement, revival or restore writes an immutable
`<stream>.metadata/<n>-<id>.metadata.json`, plus a new manifest beside it when there is
one, and then rewrites `<stream>.metadata/version-hint.text` to name it. The last ten
versions are kept. A reader opens the hint, which the greeting gives as `metadata_hint`. The
version and manifest it names are never rewritten, so a reader that opens the stream again,
such as a `Live` view every few seconds, reads only the hint, a few bytes. A reader
caches each file per process, per set of credentials, up to 16 MiB in all.

**A plain copy of the current version** is written beside the versions after each commit,
`<stream>.metadata.json` and `<stream>.manifest.parquet`, for clients from before the hint,
which open the greeting's `metadata`. A stream from before 0.18 has only those, read until
its first version is written. `StreamHandle.snapshot` and `connect(metadata=)` take a
`<stream>.metadata.json` URI too, and read it through the hint beside it.

Clients accept protocol 4 or 5; the server sends 4. `info.metadata` is the best URI
in the greeting: the hint when one is present. The rolling-upgrade pairs exercised
by CI are listed in [`tests/test_interop.py`](../tests/test_interop.py); the 0.20.1
[CHANGELOG](../CHANGELOG.md) entry describes the upgrade order around 0.20.0.

The upload uses the `s3_options=` the stream was created with (`StreamHandle.open`, `StreamHandle.migrate`,
`StreamHandle.restore`, or `StreamHandle(log=…, s3_options=…)`), and otherwise the environment. A stream from
an earlier release gets its file on its first `create_app`, and a version-1 file is rewritten
as version 2. A `StreamHandle(log=…)` handed a log the
file says is sealed is refused.

### `maintain`

**`maintain=True` starts one maintainer covering every stream that has a log** — a set of
five subprocesses, one per role of litelink's recommended split — and stops them when the
server closes:

| role | runs | every |
|---|---|---|
| `seal` | `seal()`, and `seal(flush=True)` once per `flush_every` | 0.25 s |
| `compact` | `compact()` | 10 s |
| `publish` | `publish()`, and `publish(flush=True)` once per `flush_every` | 10 s |
| `clean` | `evict("buffer")` in chunks, `evict("staging")`, `reclaim("staging")`, `sweep("staging")`, then `reclaim("buffer")` when that is cheap or the file has outgrown the stream | 10 s |
| `clean-published` | `reclaim("published")`, `sweep("published")` | 60 s |

A step gets its own process when it is heavy on CPU or the network, so a minute-long push
to a slow bucket never delays a seal, and compaction never competes with it for an
interpreter. One set for the server, not one per log: each process is a full interpreter
with litelink, pyarrow, pyiceberg and duckdb loaded — 149 MB RSS measured — so the set
costs five of those, shared by every log.

`StreamSpec(..., maintenance=Maintenance(dedicated=True))` gives a declarative
stream a set of its own. It can override `seal_every`, `compact_every`,
`publish_every`, `clean_every`, `clean_published_every` and `flush_every`; null
means inherit the host default. Cadences require dedication, accept only finite
positive numbers, and reject booleans. Shared streams use host defaults.
Lent handles without definitions remain shared; there is no log-name tuple.
When every log is dedicated there is no empty shared group. Without maintenance,
nothing in this library ever calls litelink's
`seal()` — measured on 100,000 rows (~14 MB, past the 8 MiB seal target): the buffer
held every one of them, the table held zero Parquet files, and `buffer.db` was 15.7 MB and
growing. litelink says it plainly: *"A maintainer is not optional."*

```python
streamcast.create_app(streams=streams)                          # one set of five, all logs
streamcast.create_app(streams=stream, config=streamcast.BrokerConfig(maintain=False))           # you run your own
streamcast.create_app(streams=stream, config=streamcast.BrokerConfig(
    maintain=streamcast.Maintain(seal_every=0.1, publish_every=30)))
```

`Maintain` is a frozen dataclass of one cadence per role — `seal_every`, `compact_every`,
`publish_every`, `clean_every`, `clean_published_every`, with the defaults above —
and `flush_every`. Role cadences must be finite positive numbers;
`flush_every=None` disables forced flush. `BrokerConfig(maintain=Maintain(...))`
also works with a registry; `maintain=False` is refused there. The cadences
differ by orders of magnitude because the costs do: `seal` is an
indexed read of one row when there is nothing to seal, compaction rewrites files, and the
published table's cleanup lists a bucket. **`clean` is the only role that deletes buffer
rows confirmed published** (litelink's `evict("buffer")`): `seal` and `publish` move data
and delete nothing, so a maintainer without it grows `buffer.db` without bound.

`Maintain` also takes flat optional DuckDB fields:
`duckdb_default_memory_mib` / `duckdb_default_threads` bind the interpreter's
module default at broker startup and at every child's startup;
`duckdb_retention_memory_mib` / `duckdb_retention_threads` cap retention's
short-lived query roots, with the external file cache disabled.
Each pair must be supplied together (memory at least 16 MiB, threads at least 1).
`duckdb_retention_spill_mib` (at least 1) requires the retention pair and an
absolute `Path` in `duckdb_spill_root`. Every role and maintenance group,
including dedicated groups, receives these fields as flat child flags. Changing
a field replaces its children. Each child clears its own spill directory before
opening logs; the supervisor removes obsolete directories after child reaping.
Child directories are `<duckdb_spill_root>/.spill/maintainers/<role>-<key>`.
The supervisor creates that namespace and, on its first pass only, sweeps
unwanted entries matching a known role and its 20-character hexadecimal key.
Other entries are left alone. Give each broker an exclusive maintainer base;
brokers sharing one could sweep each other's child directories.
The supervisor validates the namespace and child leaves against all configured
storage roots and known stream homes, including stopped records and obsolete
children. Each child validates its leaf against its log, retired-log and stream
homes and live log directories before opening logs. The supervisor also includes
known local published prefixes. An overlap with those known data paths raises
`ValueError` before creating or clearing spill; a symlinked namespace or child
leaf is also refused. The resolved-path and existing-path identity checks, and
the ownership exclusions described for stream spill above, apply here too;
validation does not discover arbitrary data below a redirected namespace.
A failed floor-discovery query leaves metadata unchanged. A failed recount after
truncation keeps the pending operation and unknown row count for the next pass.
Broker startup cannot bound a caller's already-open lent handles;
applications needing the default bound before constructing them should call
`litelink.bound_default_connection` first.

**`flush_every` (60 s) is the RPO without WAL replication, and how far the published table
trails the writer.** A plain `seal()` cuts only at litelink's `target_seal_size` and a plain
`publish()` pushes only finished files — 512 MiB on disk since litelink 0.11 — so unflushed,
the published table trails by up to a whole file per log: days, on a stream of 100 rows a
second, all of it on this machine only. Once per `flush_every` the seal role passes
`flush=True`, cutting whatever is buffered, and the publish role does too a few seconds
later, pushing what was cut. A row then reaches the published table about `flush_every +
publish_every` after it is written, plus the upload. Every other pass is unflushed, so files
still end up at litelink's targets: what a flushed publish pushes early is swapped for the
finished file later, at the cost of uploading those rows twice and one published commit per
log per flush. On a log with `compact_max_files` (litelink 0.15.4), it is instead swapped for
the in-progress file once that many early copies follow it. The published table then holds at
most its finished files plus `compact_max_files` + 1, at the cost of uploading the growing
file once per `compact_max_files` flushes and one more published commit per growth. The
cadence and the roles are the same either way, because the count trigger needs no flush.
Flushes fall on wall-clock multiples of the interval, so the two processes
agree on them across restarts. `flush_every=None` never flushes, leaving RPO to WAL
replication (`replicate=True`), which bounds it in seconds either way. Compaction is never
flushed.

Sealed rows remain in the buffer until publication is confirmed, including with
WAL replication off and a local published table. Size the buffer for arrivals
between successful publications and the next `clean` pass, rather than one seal
target. With maintenance keeping up, the default scheduling allowance is about
85 seconds of arrivals: 60 seconds to the flush boundary, up to 5 seconds of
publish lag, 10 seconds to a publish pass, and 10 seconds to cleanup, plus work
and upload time. This is a sizing estimate, not a hard cap: stalled publication
can grow the buffer without bound. `staging_max_bytes` limits staging, and
`max_inbound` limits queued writes; neither caps retained buffer rows. The cleaner
evicts buffer rows before staging so the files proving publication remain
available, then reclaims SQLite free pages; that reclaim can block appends.

The cleaner targets 2 MiB per delete, measured from the oldest published rows
eligible for the next delete, including record overhead for NULL columns.
A row wider than the target goes on its own.
After each step the cleaner waits as long as the call took, up to 0.1 s and
within the pass's time budget, to give waiting appends a turn at SQLite's lock.
It raises the byte target to aim for twice the bytes that arrive while the pass
runs. After 20 seconds of paced cleanup it asks litelink to delete
the rest of the pass's published prefix in one call. The in-flight and final
deletes can run past the budget, stall appends, and add to the 85 seconds above.
Staging cleanup follows the buffer deletion and stops at the prefix actually
cleared, before any buffer vacuum.

SQLite reuses freed pages before it grows the file, so without a vacuum `buffer.db`
keeps its high-water allocation through usual traffic and a publication outage.
The cleaner vacuums when at least 8 MiB is free and either its preflight
estimates at most 2 MiB of live pages or the file exceeds twice the largest
live allocation seen before the last five passes that deleted rows. The second
case returns space on a continuously written stream once five smaller deletions
have displaced the outage in that history. Smaller allocations are kept for
reuse while the stream is busy. The preflight runs before litelink acquires
the vacuum's write lock. A busy writer can grow the live allocation past 2 MiB
in that interval, and appends then wait while the vacuum copies the larger live
allocation: about 80 ms at 16 MiB live in local runs, against 2 ms at 0.1 MiB.
A log's own `vacuum_free_ratio` (`Storage.config`, or
`[storage_profiles.NAME.config]`) replaces both cases with a free share of the
file. The 8 MiB minimum still applies, and `1.0` keeps the free pages for reuse.
With WAL replication a restore downloads the free pages too, so lower the
ratio for such a log if restore time matters more than append latency.

The published table is what a catch-up, a snapshot and a `Live` view read, so this is also
their freshness: a `Live` view holds every row not yet published in memory, up to
`max_tail`.

```python
streamcast.create_app(streams=stream, config=streamcast.BrokerConfig(
    maintain=streamcast.Maintain(flush_every=900)))  # 15 min
```

**A graceful stop fences writes before draining**, then stops the seal role,
which seals with `flush=True`, and the publish role, which publishes with
`flush=True`, then the remaining children. The publish role gets 20 seconds
before it is killed; other roles get 5 seconds each. The host owns the overall
shutdown budget. `flush_every=None` skips the publish flush. Managed transitions
also verify final publication before relinquishing ownership.

**It is always a subprocess, and there is deliberately no thread option.** A seal is
CPU-bound pure Python, so it starves a thread sharing its interpreter even holding no
lock — litelink measured appends running 45.2 ms behind an in-process seal. On a fan-out
server that is 45 ms with nothing fanned out and no keepalive answered, which surfaces as
latency spikes that look like a network problem.

It dies with the server, which is safe because litelink allows one writer: nothing is
appending, so an unsealed buffer is not growing. On Linux that includes a `SIGKILL` of the
server: the child is started with `PR_SET_PDEATHSIG`, as the sidecar is below. Elsewhere
only an orderly shutdown stops it. Both children run in sessions of their own, so a
terminal's Ctrl-C reaches the server alone, and the server stops them. The other direction is supervised — a
maintainer that exits while the server runs is restarted with backoff, because losing it
silently returns the server to never sealing.

`maintain=False` is right when you run the roles yourself — litelink's `examples/adsb/`, or
one container per role — or when the log is shared with something else that sweeps it.
`python -m streamcast maintain --role ROLE --every SECONDS --log PATH NAME` is one role's
loop, runnable by hand; repeat `--log` to sweep several from one process, which is what
`create_app` does for each role.

A migrated stream's retired logs are not maintained: `retire()` published, evicted and
swept them completely, and litelink refuses them a writer.

### `replicate`

**`replicate=True` on a handle runs litestream** for any stream whose log has `wal_replication` on,
which is what makes that log survive losing its machine. `create_app` is the one thing you
start; there is no second process to remember.

```python
log = litelink.new(root, "trades", schema=SCHEMA,
                   config=litelink.LogConfig(wal_replication=True),
                   published="s3://bucket/prefix")

app = streamcast.create_app(
    streams=streamcast.StreamHandle("trades", log=log, replicate=True),
    config=streamcast.BrokerConfig(),
)
# Serve app with one ASGI worker and lifespan enabled.
```

**It is off by default** — opt in with `Storage(replicate=True)` for a factory definition,
or `StreamHandle(..., replicate=True)` for an already-open log. `wal_replication` is opt-in on the
log too, so for almost every deployment there is nothing to replicate anyway. A log that
has `wal_replication` on, served without `replicate=True`, gets a `UserWarning` naming it
at every start — one line — because silence would leave you believing the log is
protected. That includes running your own, more finely tuned litestream, where the line
is a reminder rather than a fault.

**Two litestream instances on one database is the thing litestream forbids**, and the
sidecar is built around not doing it:

- an `flock` taken non-blocking and held for the server's life, on a file **beside the
  log** — litelink's own example locks `log.root`, which is the *parent* and shared
  between streams;
- `PR_SET_PDEATHSIG` on the child, so a `SIGKILL` of the server cannot orphan it — a
  handler cannot cover `SIGKILL`, only the kernel can;
- a server that cannot take the lock **stands by and retries**, so one started beside a
  dying one takes over when the kernel frees it.

Replication lives exactly as long as the writer, which is the property litelink's example
cannot offer — it hangs the sidecar off the maintainer, and notes that a writer without
one has `wal_replication=True` and no replication. That is also why `replicate` is its own
argument rather than part of `maintain`.

A missing litestream binary raises `SidecarUnavailable` when the app's lifespan starts, not at the first
missed push: a server that came up and replicated nothing would leave you believing you
had protection you did not have. The wheel bundles one, so this is only reachable on a
platform litelink ships no binary for.

### Credentials

**Both subprocesses get the stream's `S3Options`, through their environment.** litelink
never persists credentials, so a child that opens a log by name has no other way to learn
them. `create_app` starts each child with the variables below set from the `S3Options` the
`StreamHandle` was given (`StreamHandle.open(Stream(..., storage=Storage(s3_options=…)))`), laid over the server's own
environment. Explicit keys also remove an inherited `AWS_SESSION_TOKEN`, which belongs to
other keys. A field you leave unset is left to that environment, so a profile, instance
metadata or SSO all work untouched, and a stream with no `S3Options` resolves in its
children exactly as it does in the server. The environment is used rather than the command
line because only the process's own user can read it, while anyone on the box can see a
command line in `ps`.

```bash
AWS_ENDPOINT_URL=...  AWS_ACCESS_KEY_ID=...  AWS_SECRET_ACCESS_KEY=...  AWS_REGION=...  # the maintainer
LITESTREAM_ACCESS_KEY_ID=...  LITESTREAM_SECRET_ACCESS_KEY=...                         # litestream
```

One environment holds one set of options, so streams given different `S3Options` are
maintained, and replicated, by processes of their own: one per role per set.

litestream reads its own pair rather than the AWS ones, which is why the config litelink
generates carries no secret and is safe to commit. On AWS with an instance role, none of
this needs setting.

The server never calls `recv` on a subscription. A client that sends anyway fills its own
receive buffer, stops being able to send, and is closed by the keepalive.

## `StreamHandle.stats`

```python
stream.stats        # -> Stats
```

Counters this object already holds — no log query, no socket, nothing that can block or
fail. Poll it as often as you like.

| field | |
|---|---|
| `name`, `durable` | which stream, and whether it has a log |
| `end_offset` | the offset the next message gets, or None with no log |
| `subscribers` | attached right now |
| `started_ts`, `uptime_s` | when this `StreamHandle` was constructed, and how long ago |
| `last_send_ts`, `last_send_age_s` | the most recent `send`, or **None** |

**Ages come from `time.monotonic`; timestamps are wall clock.** An age is therefore
immune to an NTP step and means the same thing on a machine whose clock disagrees with
yours, while the timestamps are what a human reads and what correlates with your own
logs. A caller subtracting `last_send_ts` from its own `time.time()` would be measuring
clock skew as much as staleness, which is why both are published.

**`last_send_*` is None until this process sends**, and that means *not in this process*
rather than *never*: the log may hold millions of rows from before the last restart.
`uptime_s` is what disambiguates, and a health check needs both — see the `/health` route
in `examples/fastapi_app.py`.

### What it deliberately does not carry

**No `status`.** Freshness is domain knowledge and a threshold here would be wrong for
someone while looking authoritative. Classification belongs to the application.

**No `rows_1m`.** Read `end_offset` twice and you have the rate over the window you
actually care about. A window chosen here is the same mistake as a threshold.

**No `maintain`.** A `StreamHandle` carries its replication setting but does not own its children — `create_app` does, and
a mounted app's object does — so it would be answering for something it cannot see.

### Statistics

`children.roles.*.last_pass` entries contain `ok_at`, `error`, `boot_s` and
`kernel_boot_id`. `boot_s` is the completion time in the kernel boot clock and
`kernel_boot_id` identifies that boot; both are null where unknown. A persisted
boot timestamp is comparable only within the same known boot.

`/stats` also reports `retention` and `filesystems`:

- `retention` maps each readable stream in the external `clean-published` plan
  to `{ok_at, age_s, error}`. `ok_at` is the wall-clock time of the last completed
  retention invocation, including a no-op, or null; it is information for humans
  only. `age_s` uses Linux `CLOCK_BOOTTIME` (including suspend), from the later
  of success and stream open, and never goes negative. Wall-clock steps do not
  change it. A success is usable only when its persisted kernel boot id matches
  the current readable `/proc/sys/kernel/random/boot_id`. A different or unreadable
  boot id, an old record without boot information, or missing/corrupt status means
  unknown age: as with no completed pass yet, age grows from this process's stream
  open. `ok_at` can still show the historical success. On platforms without
  `CLOCK_BOOTTIME`, the fallback is `time.monotonic()`; it may exclude suspend,
  and without a readable kernel boot id persisted ages remain unknown.
  `error` is an exception class name (for example `Conflict`, `RuntimeError`, or
  `NotOpened`), never exception text. Failure keeps the last success.
  The status file is `/run/streamcast/status/clean-published.<group>.json` by
  default. The chart mounts the same 16 MiB memory-backed `emptyDir` at that run
  directory in the broker and sidecars, preserving it across container restarts
  within a pod; pod replacement removes it. Containers share the node kernel,
  so the boot clock and kernel identity remain comparable across those restarts.
  Records are bounded to one per plan stream. In-process maintenance reports
  `retention: null`.
- `filesystems` maps each storage profile to `{used_bytes, available_bytes,
  capacity_bytes}`. One `statvfs` sample per profile runs in a thread per request.
  Used bytes are `(f_blocks - f_bfree) * f_frsize`, available bytes are
  `f_bavail * f_frsize`, and capacity is `f_blocks * f_frsize`. Compute utilization
  as `used_bytes / (used_bytes + available_bytes)` to exclude root-reserved blocks,
  as `df` does. A failed sample omits that profile and logs its errno once until
  the profile recovers; the endpoint still succeeds.

`BrokerConfig(stats=True)` serves `/stats` on the same listener; a string
selects another absolute path and False disables it. `stats.read` grants filter
individual streams. `served_at` permits clock-skew measurement. `StreamHandle.stats`
is the same per-stream object for application-specific health decisions.

## Dynamic management

Use root exports `BrokerConfig`, `Storage`, `Authorization`, `CreationAuthorization`,
`HistoryGuard`, `initialize_registry`, `upgrade_registry` and `create_app`. Provision a registry
once, explicitly, then start the application; startup never creates one:

```python
from pathlib import Path

config = streamcast.BrokerConfig(
    broker_id="primary", registry=Path("state/broker.db"),
    storage_profiles={"local": streamcast.Storage(root=Path("data").absolute())},
    authorization=authorization,
)
streamcast.initialize_registry(config)  # once; existing files are refused
app = streamcast.create_app(config)     # optionally streams=[static_stream]
```

Profiles are named `Storage` objects, with the same validation as the static
factory: absolute roots after `expanduser()`, and a published prefix when
`replicate=True`. `config.wal_replication` requires replication. With no
profiles configured, the broker provides `default` under
`~/.streamcast/<broker_id>/`, publishing nothing. Any configured mapping replaces
that default. Broker identities and profile names follow the stream-name rule.

### Ownership and recovery

The top-level lifespan owns one runtime: registry, intent worker, readiness
monitor, stream generations, connections, writer threads, maintenance roles,
and replication sidecars. It acquires an exclusive registry lock and holds
canonical logical-stream and physical-log locks even for stopped definitions.
Profile/layout/symlink aliases cannot create a second managed owner. These
are local cooperative locks, **not a distributed writer lease**; writers outside this runtime and other hosts must be stopped by the deployment owner first.
Hard-link aliases, lock-file deletion, and external mutation of managed logs
are unsupported. Keep the registry and log directories on durable local
storage that supports SQLite fsync and advisory locks.

Startup requires the explicitly provisioned registry with the configured
broker identity. It replays pending intent before reconciling other desired
states. It never initializes a missing registry or recreates a bound missing
log. A new definition starts stopped and creates no log. First serving may
create only an unbound `create_if_absent` declaration, or restore an unbound
`restore_published` declaration from published storage. Once a stream identity
is bound, disk and authoritative version-hint metadata must match it.

Each accepted mutation atomically commits the declaration/desired state and
one pending intent on that stream. A single worker applies intents in FIFO
order. HTTP disconnect, timeout or cancellation does not cancel accepted work.
The HTTP wait is outside acceptance and the control serialization lock; reads,
other control requests and data traffic continue during it. Blocking
storage work runs off the event loop. Subprocess creation runs on the
lifespan thread so its parent-death relationship survives worker completion.

Stop fences new reads and writes, closes connections, joins replay workers
including cancelled scans, drains the writer, stops and reaps children,
seals/publishes, closes handles, then releases ownership. A failed final
publication is an operation failure; handles and locks are retained rather
than handed to another owner. The process must exit and recover. Repeated
ASGI cancellation joins owned startup/shutdown tasks before returning.

Each maintenance role and sidecar has an immutable identity containing its
effective inputs. A single owner reconciles the desired set: it stops only
changed groups, preserving seal → publish → other roles, awaits their reap,
and starts missing groups without waiting for readiness. Unchanged groups,
neighbor stream objects and connections stay in place. A trigger during a
pass causes another pass on fresh state. Offline runs an excluding pass
before final publication; shutdown stops every child once before its offline
loop and starts none. Readiness files are unique per boot and start.

A maintainer reports its PID only after opening its whole group. A replication
sidecar must own every member and accept a connection on its control socket.
This establishes local readiness, **not remote object-store durability**.
Watch ticks continue during child passes. Only a stream's sidecar group gates
its writes, with the grace described above; reads may continue. Missing or
failing maintainers affect readiness telemetry alone. There is no promise
of uninterrupted writes during sidecar membership changes.

Construction, start and supervision failures are logged and retried while the
identity remains desired, with backoff from 0.5 seconds to 30 seconds. An
accepted stream transition is not reverted for a child failure. A dead
supervision task is still stopped and reaped before replacement, and sidecar
locks are released. Convergence means the running and desired sets match and
every child is ready.

`/stats` includes aggregate `children: {converged, wanted, running, failing}`
counts. `GET /control/v1` includes `children: {converged, failing}`; each failure
has `kind`, `role` (null for sidecars), authorized `streams`, and a fixed `error`
code: `construction_failed`, `start_failed`, `supervision_failed` or `not_ready`.
Paths, credential keys and exception text are not returned. A stream's
`children_ready` covers only its own groups: missing desired children count
as unready, and no requirements count as ready.

The host owns shutdown deadlines. Killing a process before draining may
leave accepted intent to recover on the next boot. An unavailable or failed
operation never proves a destructive transition had no effect.

### Host policy and authorization

`BrokerConfig(storage_profiles={name: Storage(...)})` holds host locations,
litelink configuration and explicit `s3_options`. The registry stores resolved
storage and the profile name, never keys. Existing streams keep their recorded
paths even if the profile changes. Opening and offline transitions use that
profile's current keys; removing the profile makes the stream observe
`error: unknown_storage_profile`, without falling back to environment credentials.
Rotating keys takes effect on restart. GET returns configured `LogConfig`; it can
differ from the configuration persisted by an existing litelink log.

`Storage.config` passes `LogConfig` through to litelink, including
`upload_concurrency` (default 4, integer 1–32) and `upload_part_size`
(default 16 MiB, integer 5 MiB–5 GiB). Building `Storage`, including loading
service TOML, refuses invalid upload settings with the setting name and bounds.
The profile settings apply only at log creation, restore or migration; opening
an existing log keeps its persisted settings (4 and 16 MiB for a log created
with defaults). A mismatch logs one warning at open naming the stream and both
settings, including when a managed stream retains its recorded storage intent.
Managed streams retain the storage configuration recorded at registration;
later profile edits do not replace it, including during managed transitions.

`compact_max_files` (litelink 0.15.4, None by default) passes through the same
way and is persisted per log like the upload settings: it applies at log
creation, restore or migration, and an existing log keeps its persisted value
until `set_config` changes it. A changed profile value logs no warning; only
the upload settings are compared at open. Nothing checks the value when the
profile loads: registration records it, and starting the stream fails as
`transition_failed`, creating no log, when litelink refuses it (anything but
None or an integer of at least 1). The growing in-progress file is one
published file, and retention removes whole files, so its rows can outlive a
retention floor until it fills: size `target_compact_size` to fill well inside
the stream's retention. litelink's `docs/API.md` gives the upload cost as a
formula of the configuration.

A stream registered under 0.34.2 or later with a `config` in its profile
stores `compact_max_files` in its registry record, null or not, because the
record dumps the profile's whole `LogConfig`. litelink 0.15.3 and earlier
refuse that key. The refusal comes from litelink, not streamcast, so whether
a 0.34.1 broker starts on such a registry depends on the litelink it runs
with:

- 0.34.1's image and lock pin litelink 0.15.3. That broker refuses to start,
  and every stream is refused with it, because the startup check covers every
  record: stopped records, and retired records not yet deleted.
- 0.34.1 installed from PyPI with pip resolves `litelink>=0.15.3,<0.16` to
  0.15.4. That broker reads these records and serves every stream.

Roll forward only all the same. Rolling back the image puts litelink back on
0.15.3, which litelink 0.15.4's commit-retry fix (litelink#247) forbids: an
older litelink would then delete without validation. The pip install works
only because it keeps litelink 0.15.4, so it is not a rollback of the
storage engine.

A profile with `compact_max_files: 0` can still be registered (202), and the
stream then fails to start as `transition_failed`, creating no log, while the
other streams keep serving, across restarts too. Fixing the profile does not
repair it, because the record keeps the storage it was registered with. To
recover, `DELETE` the stream with its current ETag (204: it never bound, and
its pending intent failed), correct the profile, restart the broker so the
new profile loads, and register the stream again.

To change an existing log, stop the broker and its maintenance roles, open the
current log with litelink 0.15.2's `litelink.open(root, current_log_name)`, and
call `log.set_config(dataclasses.replace(log.config, upload_concurrency=2,
upload_part_size=5 << 20))`, then close it and restart. `WriteHandle.set_config`
validates and persists both upload fields for future work. Use the current log's
root/name from stream metadata after migration. Keep the storage profile in sync
to avoid a mismatch warning. There is no Streamcast HTTP control route for this
policy change. `StreamHandle.migrate(config=...)` also carries these fields, but
creates a successor log rather than updating the existing log's policy.

`compact_max_files` changes on an existing log the same way, with litelink
0.15.4 or later: `log.set_config(dataclasses.replace(log.config,
compact_max_files=M, target_compact_size=T))`.

HTTP callers never supply paths, URLs, WAL settings or credentials. Principals
with `control.read` can see storage paths and published prefixes, including in
profile discovery. No response includes `s3_options` or credential values.
Capabilities summarize only `replicate` and `publishes` for each profile.

`BrokerConfig` also accepts `history_guards={}`, `transport_max_bytes=1<<20`,
`control_max_bytes=256*1024`, `max_pending=32`, `max_streams=1024`, `max_dedicated=0`,
`control_apply_wait_s=10.0`, `max_waiters=256`, `readiness_timeout=30.0` and
`readiness_every=0.25`. Integer bounds are positive except `max_waiters`, which
may be zero, and `max_dedicated` is a strict nonnegative integer. The control
wait is finite and nonnegative; zero always returns
202 for real work. A per-stream frame limit cannot exceed the transport ceiling.
Pending intents (including failed ones) and in-flight acceptance tasks are
bounded by `max_pending`; overflow returns 429 with `Retry-After: 1`.
`max_streams` refuses the next create with `409 stream_limit` and `limit`;
lowering it never removes or prevents serving existing streams. Waiter overflow
returns 202 immediately. There is no durable operation or receipt history:
each stream holds at most one pending intent, and per-attempt futures are
removed when resolved. The worker queue deduplicates stream names.

`max_dedicated` admits only new dedicated definitions and false-to-true edits.
At the cap they fail with `409 dedicated_limit` and `limit`, without a registry
write. `GET /control/v1` reports `max_dedicated` and `dedicated`: all non-retired
managed definitions, including stopped and pending ones, plus non-retired
static declarative handles. Lowering the cap keeps existing dedication. Replay,
retuning, de-dedication, pending joins, retries and satisfied no-ops bypass new
admission. An already dedicated stream can resume while over cap. Only
`control.mutate` authorizes maintenance changes; there is no additional action.

The injected `Authorization` protocol has two asynchronous methods:

```python
async def authenticate(scope) -> str | None: ...
async def allows(principal: str, action: str, resource: str) -> bool: ...
```

An authorization object can also implement the optional `CreationAuthorization`
protocol by adding:

```python
async def allows_creation(
    principal: str, resource: str, storage_profile: str | None
) -> bool: ...
```

This is an additional grant for new managed streams, after `control.mutate`.
The broker passes the authenticated principal, exact stream name and requested
profile, including `None` when omitted, before resolving a default. It decides
whether the record exists and calls the hook under the same mutation lock,
before any registry write or transition enqueue. False returns 403. Updates
do not call it: omitted profiles retain recorded storage, and a changed profile
returns 409. The hook must not re-enter broker mutations. Keep it fast: a slow
hook holds the mutation lock and delays all other control mutations.

With this hook, supplied profile query keys and values must use their literal,
unencoded spelling; encoded selections return `422 invalid_query`. Duplicate
query keys are always refused. Hosts requiring an explicit profile reject
`None` in the hook. For example, a shared host can grant a principal only
stream names and profiles whose text before the first hyphen equals that
principal. Ordinary `Authorization` objects keep their two-method contract,
default profile selection and existing query decoding.

The principal is a stable nonsecret identity. Actions are `data.read`,
`data.publish`, `stats.read`, `control.read`, `control.mutate`,
`control.migrate` and `control.delete`. Resources are exact stream names, with `"*"` for collection
discovery. Discovery also filters each returned stream by its individual grant.

Authentication and the applicable grant precede body parsing, stream lookup
and WebSocket upgrade. Unauthenticated requests receive 401 with a Basic
challenge; authenticated denials receive 403. A URI's percent-escaped user
information supplies ordinary Basic authorization to WebSocket clients and
to HTTP stats clients; credentials in query parameters are not interpreted.
The host validates Basic credentials or any other authentication mechanism,
trusted ingress, Origin and proxy headers. Registry hosting requires an explicit authorization policy. Static-only hosting defaults to public data and stats access; supply an authorization policy to restrict it. Do not log credential-bearing URIs.

### HTTP contract, version 1

All paths below are relative to the application mount. Requests and
responses are JSON, except the empty 204 delete response. PUT mutations require
`Content-Type: application/json`. DELETE has no request body.
`Idempotency-Key` is ignored; no key is required, checked or persisted. Duplicate
JSON keys, nonfinite numbers and malformed JSON receive 400. Bodies over the
configured control limit receive 413 before the application accumulates them.
Framework validation is supplemented by the existing schema compiler;
body reading is explicit so authorization and byte limits precede parsing.
The application exposes no Swagger, ReDoc or unauthenticated OpenAPI route.

Declarations describe the physical schema supported by `to_arrow`, rather
than a general JSON Schema validator. Unknown keywords, including `enum`,
`minimum` and `maximum`, are rejected with 422. A controller adopting an
existing application schema can explicitly declare
`streamcast.from_arrow(streamcast.to_arrow(application_schema))`. This
preserves column order, widths, nullability and nested encoding; it does not
enforce discarded application constraints. The application remains responsible
for those constraints, as with the static stream API. Review that conversion
before adoption rather than silently stripping keywords in the broker.

| Method and path | Result |
| --- | --- |
| `GET /control/v1` | Contract version, broker/boot identities, bounds, public profiles, protected names, wire versions. |
| `GET /control/v1/streams?limit=100&cursor=...` | Name-ordered page: `revision`, `streams`, nullable `next_cursor`. Limit is 1–1000. |
| `GET /control/v1/streams/{name}` | Full `stream: {spec, storage}`, `storage_profile`, `initialization`, desired/observed state, revision, identity and pending intent; `ETag`. |
| `GET /control/v1/storage-profiles` | Named host `Storage` objects without keys; requires `control.read` on `"*"`. |
| `GET /control/v1/storage-profiles/{name}` | One host `Storage` without keys; the same discovery grant. |
| `PUT /control/v1/streams/{name}` | Create or replace the full declaration. Create requires `If-None-Match: *`; replace requires `If-Match`. |
| `PUT /control/v1/streams/{name}/desired` | `{"state":"serving"}`, `"stopped"`, or terminal `"retired"`; requires `If-Match`. |
| `PUT /control/v1/streams/{name}/schema` | `stream_id`, target `schema` and target `sort_by`; requires `If-Match` and `control.migrate`. |
| `DELETE /control/v1/streams/{name}` | **Delete a stream:** removes its definition from the broker; it never deletes its data. Only retired or never-bound records; requires `If-Match` and `control.delete`. Returns empty 204. |
| `GET /stats` | The existing stats payload, filtered by `stats.read`. |

A data purge is deliberately not offered: removing a deleted stream's storage is the
host's operation.

Names match `[A-Za-z0-9][A-Za-z0-9_.-]{0,127}`. The ETag is the exact quoted
decimal revision, for example `"3"`. Missing preconditions receive 428; a
stale or malformed precondition receives 412. Both precondition headers
together are refused. Collection cursors bind the collection revision and
last name; a mutation invalidates an older cursor with 409. Restart from the
first page. A no-op does not change collection or stream revision. Delete also
invalidates collection cursors. New and re-created records start at the persistent
revision high-water mark plus one; every accepted revision advances that mark
to at least its revision in the same transaction. Existing records increment
their own revision on changed intent. Delete never changes the high-water mark,
so an ETag from any earlier incarnation of the same name always gets 412.

PUT takes `StreamSpec` JSON, the same portable model as the static factory:

```json
{
  "name": "events",
  "schema": {
    "type": "object",
    "properties": {"value": {"type": "integer"}},
    "required": ["value"]
  },
  "sort_by": [],
  "exactly_once": false,
  "replay_published": false,
  "max_replay": 100000,
  "group_commit": true,
  "max_publishers": 4096,
  "max_backlog": 8192,
  "max_inbound": 65536,
  "max_in_flight": 64,
  "max_message_bytes": null
}
```

`name` and `schema` are required. The body name must match the path
(`422 name_mismatch`). All other defaults come from `StreamSpec`;
`max_message_bytes: null` means the transport ceiling and remains null in GET.
Limits are strict positive integers; `max_replay` may be null or nonnegative.
Flags accept JSON booleans only. Unknown fields, including the old nested
`limits`, fail closed as `422 invalid_declaration`. Its `errors` array contains
only `loc` and `type`, never input values or validator messages.

`Maintenance` is public in 0.28, and non-default values are serialized with
the definition. `maintenance` is the only live field: a maintenance-only PUT
is allowed while serving and runs one child pass without replacing the
generation, draining the writer or closing connections. Stopped and retired
maintenance-only edits are record-only. Other definition changes still require
stopped state; schema or sort-order changes still require migration. Schema
property order participates in both comparisons. Existing ETag, pending-target,
retry and satisfied-no-op rules apply to these PUTs.

The 0.27.1 reader accepts `maintenance` only when it is the default: an empty
object, `dedicated: false`, and null or omitted `seal_every`, `compact_every`,
`publish_every`, `clean_every`, `clean_published_every` and `flush_every`.
It normalizes that field away in serialized specs and pending definition
targets; other defaults and schema property order remain unchanged. Shared
maintenance behavior is unchanged. `Maintenance` is private in 0.27.1.
Non-default maintenance is refused with `422 invalid_declaration`; the error's
fixed `message` says `non-default maintenance requires streamcast 0.28`.
Cadences must be finite positive numbers and require `dedicated: true`.

Upgrade readers to 0.27.1 before introducing 0.28 definitions. 0.27.1 accepts
only default maintenance; non-default dedication and cadence declarations
require 0.28 on every broker that reads them. Before downgrading to 0.27.0,
ensure all active specs and pending definition targets omit `maintenance`:
0.27.0 rejects even an explicit default. Reading a registry does not rewrite
all its records, so inspect its persisted shapes before a downgrade. Arbitrary
0.28 registry contents are not compatible with 0.27.0 or 0.27.1.

Storage and initialization are query parameters:
`PUT /control/v1/streams/events?storage_profile=local&initialization=create_if_absent`.
On create they default to `default` and `open_existing`; initialization also
accepts `create_if_absent` and `restore_published`. Unknown or repeated query
parameters are refused with 422. Unknown profiles return
`422 unknown_storage_profile` with sorted `available` names.

Replace preserves omitted query values. A different storage profile is refused
with `409 immutable_storage`, including before the first bind. Initialization
is create-only and ignored on replace. Storage is fixed for a stream's life;
the record contains its concrete resolved paths, never a live reference to a
host profile. Static streams have no registry record and GET returns 404.

Schema property order is significant. The schema compiler in
[`API.md`](API.md#stream) defines supported types, nullability, integer and
float formats, binary, arrays, structs and maps. The control API rejects
unsupported constraints and unknown keywords instead of accepting ignored
validation. `title` and `description` are annotations. Explicit
`additionalProperties: true` is refused. Reserved `streamcast_ts` and
`litelink_offset` columns are refused. Sort columns must be distinct declared
column names. Row validation and protocol framing remain the existing core's.

Non-schema definition changes require observed `stopped`. A stream's storage profile cannot change. Schema/order/sort changes require an explicit
migration, with the current stream identity and both desired and observed
stopped (or a failed stopped transition). Migration keeps the active
definition separate from the durable target until metadata and target
schema are verified. Failed irreversible intent cannot be overwritten with
a different target. With a current ETag, an equal normalized target joins an
accepted/running attempt, or retries a failed attempt at the same revision with
`attempt + 1`. Any other target returns `409 transition_pending`. Request body
validation, history guards and migration identity checks precede preconditions;
preconditions precede the pending rule and all state/no-op shortcuts.
`/schema` always runs a migration, even for the active user schema: a log may
lack current system columns. Retirement is terminal and leaves replay available
without writes.

A mutation waits up to `control_apply_wait_s` for its accepted attempt.
Success returns 200; work still pending or waiter overflow returns 202 with
`Location: /control/v1/streams/{name}` (including any application mount).
Both return only:

```json
{"name":"events","revision":2,"pending":null,"observed":{"state":"serving","error":null}}
```

A non-null `pending` contains only `kind`, `revision`, `status`, `attempt` and
`error`. Mutation responses never expose the stream, storage or target, so a
mutate-only principal can receive them. The full GET requires `control.read`
and includes `pending.target`. A satisfied definition/desired no-op returns 200,
writes nothing and preserves both revisions. Equal intent with a mismatched
observation schedules a repair at the current revision. Each waiting request
answers for its own attempt, even if a later writer has already changed the
record. Timeout and cancellation end only that request's wait.

An attempt failure returns 500 with its own error code, `retryable: true`,
`name` and `revision`. Worker exit or shutdown resolves unfinished waits with
503 `control_unavailable`. Each of these results carries the attempt's `ETag`.
The removed operation route and old POST migrations route return 404.

#### Lost responses

A stale precondition always gets 412, including a resend of a successful change
with its original `If-Match`, or a successful create resent with
`If-None-Match: *`. Recover with `GET /control/v1/streams/{name}` and compare:

- active definition/desired equals the target and `pending` is null: applied;
- `pending.target` equals the target: in progress, or failed with `pending.error`;
  resend the target with the current ETag to join or retry;
- neither: not applied, or overwritten by another writer. Decide whether to
  resend with the current ETag.

Controllers that recover lost responses need `control.read` on their streams.
A principal with only mutation or migration permission has no recovery read.
No request key or operation-polling endpoint supplies one.

The full GET's observed state carries `state`, `boot_id`, `generation`,
`revision`, `at` (Unix seconds), `read_admission`, `write_admission`, and
`children_ready`. These are observations of this boot, not durable proof of
current health. Errors use
`{"error":{"code":...,"message":...,"retryable":false}}`; messages contain
no storage paths, credentials or rows. Statuses include 400 malformed input,
401 authentication, 403 grants or history guard, 404 unknown resources,
409 conflict, 410 deleted while waiting, 412 preconditions, 413 size, 415 media type, 422 unsupported
declaration, 428 preconditions required, 429 capacity, 500 attempt failure,
and 503 unavailable. 429/503 include `Retry-After: 1`. Transition errors are
`transition_failed` or `unknown_storage_profile` for a removed host profile;
inspect host-side evidence before retrying an irreversible transition.

### Deleting a managed record

**Delete a stream:** `DELETE /control/v1/streams/{name}` removes its definition from the
broker; it never deletes its data.
A data purge is deliberately not offered: removing a deleted stream's storage is the
host's operation.

DELETE authorizes `control.delete` on the stream name. `PublicAccess` does not
provide this grant; a host policy that grants every action does. Authorization
precedes stream lookup. Static streams cannot be deleted. A missing record
gets 404; a missing `If-Match` gets 428 and anything but the exact current ETag,
including `If-Match: *`, or both precondition headers gets 412.

Under the mutation lock, deleting is allowed for either:

- an applied retirement: `desired == "retired"` and `pending == null`;
- a never-bound record (`stream_id == null`) with no pending intent or one
  whose status is `accepted` or `failed`.

A running transition gets 409 `transition_running`; every other ineligible
record gets 409 `not_deletable`. An accepted initial intent is safe to cancel
because no data route has exposed a stream before binding its identity.
Deleting closes any retired generation and its subscribers, deletes the
registry record and advances the collection counter atomically, then drops its
in-memory observations, queued work and ownership claims. A shared lock remains
held for other records and static streams. It neither opens nor deletes storage.
Before the registry deletion commits, restart still finds the record; afterwards
it is absent, and process exit releases the old locks. A repeated DELETE sees 404.
The host separately owns storage cleanup.

Every unresolved attempt for the deleted name receives the same snapshot:
`outcome: "deleted"`, `error: "stream_deleted"`, its revision, and its last
compact status with `observed: {"state":"deleted","error":null}`. Waiting PUTs
return 410 `stream_deleted` with name and revision, without an ETag. A PUT
whose wait already expired keeps its 202 response; its Location then returns
404. GET likewise returns 404. Re-create uses `If-None-Match: *` and a fresh
revision greater than every previous revision of that name.

### Registry v4 upgrade

Stop the broker and call `streamcast.upgrade_registry(config)` explicitly
before startup. V1, v2 and v3 otherwise refuse with
`registry version <version>: run upgrade_registry`. A lifetime registry lock
covers all steps. Every step copies SQLite to its `<registry>.v1`,
`<registry>.v2` or `<registry>.v3` backup and fsyncs the file and parent directory before its transaction.

The v1 → v2 transaction resolves profiles, verifies each bound identity against
authoritative disk metadata, flattens limits while preserving resolved message
limits, and normalizes pending definition targets with 0.26 defaults. Configure
those profiles as named `Storage` objects. Its committed identity is exactly 2.
The v2 → v3 transaction folds each referenced operation into its stream's
`pending`: `running` becomes `accepted`, `failed` preserves target and error,
and `attempt` starts at 1. It preserves active definitions and revisions,
drops the operations and receipts tables, then commits identity 3. A dangling
reference aborts with `registry upgrade: stream <name> pending operation missing`.
Startup executes every pending slot, including failed ones, before admission.

A pre-commit failure leaves that step's source intact; rerun replaces an
incomplete backup. An interrupted chain resumes at its committed version.
The v3 → v4 transaction initializes the single high-water counter to
`max(collection counter, maximum stored record revision)`, using zero when
there are no stored revisions, then commits identity 4. No earlier registry can delete a record, so
the migration covers every revision previously issued. Rerunning at v4 leaves
the mark and backups unchanged. Older brokers refuse v4. Downgrade restores the matching backup and loses
subsequent changes; the backups are the operator's to delete.

### Data consumer contract and protected history

Data remains `ws[s]://host/{name}`; publishing uses `?publish` and, for
exactly-once streams, `&publisher={stable_id}`. Subscriptions support the
existing `offset`, projection and filtering query semantics. Wire readers
accept versions 4 and 5; greetings still write 4. Rows are text JSON
`[offset, timestamp_us, application_row]`. Existing publisher sequence,
duplicate ACK, refusal, retirement, replay and per-subscriber backpressure
rules are unchanged. There is no new client database or archive dependency.
Unknown/inactive streams close 4404 after authorized upgrade, malformed data
requests 4400, and oversized frames 1009. A stop closes connections with
1001; clients reconnect with their durable cursor and publisher identity.

For an application whose thread/history reader starts at `offset=0`, current
log replay is insufficient after migration or retention. Such a deployment
**must inject** `history_guards={name: HistoryGuard(stream_id, known_offset,
known_row)}` from a handoff audit. Before data admission the broker verifies
the authoritative identity, no migration/retention/pending metadata, live
origin at offset one, exactly-once publishing, published replay, unbounded
replay, a dense complete prefix through the current tail, and the captured
old row. It scans history through the same broker replay machinery; this can
make startup expensive for large histories. No latency claim is made for
that audit. Protected migration and retirement are rejected **before
journaling** even with control grants. An already migrated/trimmed stream fails admission;
it needs a separately reviewed multi-log history design. Removing a host
guard or mutating storage outside this owner invalidates that assurance.

### Integration responsibilities

The library owns runtime, protocol, durable intent and local lifecycle
invariants. A deployment controller owns declaration reconciliation, ETags,
and lost-response recovery with GET and comparison. The host operator owns storage
profiles, authentication, ingress, shutdown budgets, retained-state handoff,
and stopping previous writers. Each consuming application owns its stream
bindings, stable producer identities, durable cursors, frame sizing and
reconnect behavior. Release and adoption require those owners' acceptance,
supported-version interoperability, real replication checks and a reviewed
consumer change. The canonical application replaces the standalone and static ASGI hosting APIs. This is a breaking API change; release and adoption require separate review.


## `publish`

```python
streamcast.publish(uri, *, publisher=None, max_in_flight=64,
                   **websockets_kwargs) -> Publication

await producer.send(row) -> int | None          # durable, then fanned out
await producer.send_many(rows) -> list          # ONE transaction for the group
await producer.submit(row) -> Future[int | None]        # written; the future: durable
await producer.submit_many(rows) -> Future[list]        # the same, for a group
producer.info -> Greeting                       # incl. the stream's schema
producer.connection -> ClientConnection
await producer.close(code=1000, reason="") -> None
```

Publishing from a process that is not the server's.

**This one is not a `websockets` function.** WebSocket has no publish — RFC 6455 defines
frames, not verbs, and `websockets` exposes `create_app`, `connect` and `broadcast`. Pub/sub
protocols layered over WebSocket do define one (WAMP's `PUBLISH`, MQTT's), but streamcast
implements none of them: this is shaped like `connect` — awaitable, async context manager,
keywords passed through — so it reads the same way, and the request is a query parameter
rather than a message type, exactly as `?offset=` is for a subscribe. The server appends
with the same `StreamHandle.send` / `send_many` a local publisher calls, so `send` returns once the row is
durable and `send_many` is the same throughput lever it is locally.

```python
async with streamcast.publish("ws://localhost:8765/trades") as producer:
    offset = await producer.send({"event_ts": 1790038800123456, "price": 85565.0})
```

**Every served stream takes publishers.** Whether a stream can be written is the
stream's to say, not the server's: a retired one refuses a publisher with 4410
(`StreamRetired`). There is no authentication yet, so a port any client can reach is
one any client can read and write.

The URI is the stream's, the same string `connect` takes — `?publish` is added by the
client, so one address in a config file serves both ends.

| | |
|---|---|
| **one writer** | any number of publishers, one `WriteHandle`, held by the server. Offsets stay contiguous and a batch stays one commit with publishers racing — I1 is what makes that free |
| **`Rejected`** | a row the schema refuses, with litelink's message naming the column. Nothing committed; the connection stays open and the next row works |
| **`CommitFailed`** | the broker could not commit the frame: its disk or SQLite, not the row. Nothing committed and no mark moved; the same rows can be sent again unchanged. Not a `Rejected`, so a loop that drops refused rows does not drop these |
| **all or nothing** | a rejected row in a `send_many` commits none of the group, because it is one transaction |
| **pipelined** | up to `max_in_flight` (64) frames unanswered per connection, answered in the order sent, so a reply needs no correlation id. `send` waits for its own; `submit` does not |

**`submit` is the lever for one publisher.** A loop of `await producer.send(row)` waits a
round trip per row: about 1,000 rows/s on localhost, less over any real network. A loop of
`await producer.submit(row)` keeps up to `max_in_flight` frames on the wire; the server
queues each as it reads it, so rows that arrive while a commit is in flight share the next
(`group_commit`) — measured 8,198 rows/s from one publisher, against 998 with `send`.
`submit` returns once the frame is written, waiting first if the window is full, with a
future that resolves to the offset once the row is durable or raises what `send` would.
Acknowledgements come back in the order rows were sent, and `close()` waits for the ones
still owed. The server bounds what it will owe one connection with
`StreamHandle(max_in_flight=)`, 64 by default; a client allowed more is held at the socket.

```python
async with streamcast.publish("ws://localhost:8765/trades") as producer:
    futures = [await producer.submit(row) for row in rows]
    offsets = await asyncio.gather(*futures)   # whenever you need them
```

A frame may contain a batch. **A plain publisher is at-least-once under retry.** A row
is durable when `send` returns, but if the connection drops before the reply arrives the
publisher cannot tell whether the append happened — and with `submit`, up to
`max_in_flight` frames may be in that state at once. **`publisher=` makes it exactly
once** — see below and [`SPEC.md`](SPEC.md) §6b.

### Exactly-once: `publisher=`

```python
from pathlib import Path

stream = streamcast.StreamHandle.open(
    streamcast.Stream(
        spec=streamcast.StreamSpec(name='orders', schema=SCHEMA, exactly_once=True),
        storage=streamcast.Storage(root=Path('data').absolute()),
    ),
    initialization="create_if_absent",
)

async with streamcast.publish(uri, publisher="enricher") as out:
    out.info.publisher -> PublisherMark(id, last_seq, last_offset)   # where the broker has us
    await out.send(row, seq=n)                  # rows 1, 2, 3, … with no holes
    await out.send_many(rows, seq=n)            # rows n, n + 1, …
```

The publisher names one ordered sequence (1 to 128 bytes of UTF-8, stable across
restarts, distinct per parallel producer) and numbers its rows with no holes. The broker
keeps the last seq it appended for that publisher, committed in the same transaction as
the rows in a table of its own in the log's buffer, and judges every frame against it:

| | |
|---|---|
| **next seq** | appended |
| **at or below the mark** | not appended; `send` returns the original offset, or `None` where the broker no longer remembers it (after a restart, below the mark) |
| **past the next** | `SequenceGap(expected, got)`, nothing appended, the connection open. Not a `Rejected`: a gap is never a row to drop |
| **another connection, same id** | the older one ends with `Superseded` (4409); the newer greeting's `last_seq` counts every row the older one queued |
| **stream not `exactly_once`** | `ExactlyOnceUnavailable(why="stream")` at `publish()` (4412) |
| **server before 0.23** | `ExactlyOnceUnavailable(why="broker")` at `publish()`: it refuses the parameter, nothing appended |

`seq=` is required on every send of an exactly-once publication and refused on a plain
one. After a reconnect, drop what you hold at or below `info.publisher.last_seq` (it
landed) and send from the next.

**Best effort across a lost buffer.** The marks survive a restart and `StreamHandle.migrate`,
and come back with a WAL-replica restore (minus the replication lag, rows and marks
together). A restore from the published table alone, or a revive, starts with none. The broker caches `MAX_PUBLISHERS` (4,096)
publishers per stream and `DEDUPE_WINDOW` (64) committed ranges for each; the table holds
every mark.

## `outbox` and `inbox`: exactly-once through the caller's database

```python
store = await streamcast.SqliteStore.open(path, *, create=True)
store = await streamcast.PostgresStore.connect(dsn, *, create=True, **psycopg_kwargs)
async with store.transaction() as tx:           # BEGIN ... COMMIT; ROLLBACK on a raise
    await tx.execute(sql, params) -> int         # the driver's placeholders: ? or %s
    await tx.fetch(sql, params) -> list[tuple]
    tx.on_commit(callback)                      # after COMMIT, never on a rollback
streamcast.store_ddl(dialect) -> list[str]      # for a role without DDL rights

streamcast.outbox(uri, *, publisher, store, max_in_flight=64, send_batch=100,
                  poll_every=1.0, backoff=BACKOFF, notice=log.warning,
                  backlog_after_s=None, on_backlog_change=None) -> Outbox
await out.send(row, *, tx) -> int               # its seq; shipped once tx commits
await out.send_many(rows, *, tx) -> int         # the first seq
await out.landed(seq) -> int | None             # the broker's offset
await out.flush(timeout=None) -> None           # until nothing is pending
await out.pending_rows() -> int                # committed, unacknowledged rows
await out.pending_bytes() -> int               # encoded streamcast_row UTF-8 bytes
await out.oldest_pending_age() -> float | None  # seconds since oldest enqueue
await out.close() -> None                       # pending rows stay; flush first to drain

streamcast.inbox(uri, *, subscriber, store, offset=None,
                 inbox_max_bytes=INBOX_MAX_BYTES, inbox_max_rows=None,
                 inbox_resume_at=INBOX_RESUME_AT, catch_up=False,
                 on_pause_change=None,            # Callable[[bool], None] | None
                 on_receiver_error=None) -> Inbox  # Callable[[Exception], None] | None
async for offset, ts, row, tx in sub: ...       # tx holds the row's delete
await sub.recv() -> (offset, ts, row, tx)
await sub.recv_many(limit) -> (rows, tx)        # one tx for the batch
await sub.commit() -> None                      # end the open tx now
sub.caught_up() -> bool                         # not "the inbox is empty"
sub.paused -> bool                              # read-only: held at the window's bound
```

`inbox` opens subscriptions through the full `streamcast.connect`, so a receiver
can recover beyond the broker's replay window. It forwards `catch_up_retries`,
`page_bytes`, `page_rows`, `memory_limit`, `metadata`, `cursor`, `cursor_uri`,
`s3_options` and `upload_every` with `connect`'s defaults and validation, applied
on inbox entry before opening the socket. `catch_up` defaults to `False`.

**One transaction holds the work, its input and its output.** An inbox row's
`tx` already holds the row's delete; an outbox `send` takes the same `tx`. A
crash before COMMIT redelivers the input and enqueues nothing; after it, the
accepted output is deduped by the broker ([SPEC §6b](SPEC.md#exactly-once-the-broker-dedupes-each-publisher-on-its-seq)),
subject to its buffer-loss limit. External side effects are outside this transaction.

| | |
|---|---|
| **the stream's id** | bound at the first connect in each state table, checked at every one after: a recreated stream is `StreamMismatch`, before anything is sent or received |
| **outbox seqs** | assigned at enqueue in the caller's transaction, gapless; a rollback returns them. Parallel producers take distinct publisher ids |
| **the sender** | connects when it has rows or unresolved acknowledgement waiters; reconciles with the greeting (landed rows deleted unsent; `AcknowledgedRowsLost`, `StoreBehindBroker`); ordered pipelined batches; a refused row dropped and the rest renumbered; an outage said once |
| **inbox resume** | from `last_received_offset + 1`; unprocessed rows first. A new subscriber starts at the latest offset or `offset=`; one with state refuses `offset=` |
| **the receive window** | at `inbox_max_bytes` or `inbox_max_rows` the receiver stops and CLOSES its subscription; it reconnects below `inbox_resume_at` of each bound. An empty inbox always takes one row |
| **startup** | decided from the durable inbox and the same bounds; no pause state is stored or accepted. See [the receive window](#the-receive-window-paused-and-on_pause_change) |
| **one tx per store at a time** | a task asking for a second while it holds one gets `RuntimeError`, not a hang: `sub.commit()` first |

The next `recv` commits the previous processing transaction. A clean inbox context exit
also commits it; an exit by exception rolls it back. Closing an outbox stops its sender
without draining it. Schema-rejected rows are logged and deleted; their seqs are removed
from the pending sequence. `landed` returns an offset only while it is still known.

The outbox retries transient Postgres connection errors from polling and delivery
transactions under `backoff` (default 0.5, 1, 2, 5, then 10 seconds per attempt,
with no attempt limit for typed connection errors). libpq omits SQLSTATE for
both outages and permanent connection refusals, such as invalid credentials or
a missing database. These unclassified failures retry for a five-minute grace
period; if they persist, the sender stops with a `RuntimeError` chained to the
latest driver error. Check credentials, database existence and connection policy,
then reopen the outbox. A genuine unclassified outage lasting beyond the grace
also needs the outbox reopened. Other permanent database errors stop it immediately.
A healthy idle poll resets outage notices, backoff and the grace period. A final
ACK whose COMMIT reply was lost reconciles existing `landed()` waiters even when
no pending rows remain, without requiring another enqueue.
An enqueue during a database outage raises the current `psycopg.OperationalError`;
retry the application operation after recovery, accounting for an uncertain COMMIT.
An enqueue with a healthy transaction can commit while the sender backs off.
`PostgresStore` reopens broken connections at the next transaction with the original
DSN and keywords, resolving the hostname again unless the caller pins `hostaddr`.
It never replays the caller's block. Explicit `close()` prevents reconnection.

### Outbox backlog visibility

`pending_rows()`, `pending_bytes()` and `oldest_pending_age()` read this
stream and publisher's committed, unacknowledged rows through the outbox's
transaction interface. They work while the broker is unreachable. Bytes are
the sum of the encoded `streamcast_row` text's UTF-8 lengths, excluding
sequence numbers, timestamps, framing and database overhead. Empty means
zero rows, zero bytes and age `None`. Age is wall-clock seconds since the
minimum `streamcast_enqueued_at`, clamped to zero if the clock moves behind
that timestamp. Each call is a fresh read, rather than a shared snapshot;
call these outside an open transaction on the same store.

`backlog_after_s` is a finite, non-negative age in seconds, or `None` (the
default, observation disabled). `on_backlog_change` is a synchronous
`Callable[[bool], None]`, or `None`. With a callback, it is called once with
the starting state before `outbox()` returns, then only when that state
changes. The state is True when a pending row's oldest age is **at least**
the threshold, and False below it or when empty. With no threshold it is
always False. A separate observer checks every `poll_every` seconds, including
during reconnect backoff or a stalled acknowledgement; a transaction holding
the store can delay the next check. It stops on close.

Keep the callback quick and non-blocking: set a flag or put on a queue. It
runs synchronously in the observer's task (at startup, in the entering task),
so blocking it blocks the event loop. Callback and observation errors are
logged and do not fail the sender; observation is retried at the next poll.
If the startup read fails, the first successful poll supplies the initial
state. A failed callback is not repeated for the same state. These stats never
pause, refuse, throttle or drop an enqueue or delivery. The outbox holds the
application's committed obligations and has no fill limit; alerting and
storage provisioning are the application's choices.

### The receive window: `paused` and `on_pause_change`

The inbox is a bounded window onto the stream, not a copy of its backlog, and
streamcast alone decides when it is full. Let R and B be this subscriber's
unprocessed rows and bytes in `streamcast_inbox`:

| | condition | what the receiver does |
|---|---|---|
| **high water** | `B >= inbox_max_bytes`, or `R >= inbox_max_rows` when it is set | stops inserting and **closes its subscription**; `paused` becomes True |
| **low water** | `B < inbox_max_bytes × inbox_resume_at` **and** (no row bound, or `R < inbox_max_rows × inbox_resume_at`) — both strict | reconnects from `last_received_offset + 1`; `paused` becomes False |

Only a full window pauses. A connection that ends while receiving — the
broker restarting, a network drop — reconnects at once with backoff, from the
band too, and `paused` stays False: a reconnect is not a pause, and
`caught_up()` is what says whether the receiver is connected and current.

Inserting counts each row as it goes, so the row that crosses the byte bound
is the last one taken, and an empty inbox always takes one row, however large.
While paused the receiver recounts the store every `poll_every` and whenever
this inbox processes a row, so rows processed by other workers or processes
count too.

**Startup.** `inbox()` checks the saved stream identity and offset against the
first connection, then recounts R and B, so processing during that connect is
seen:

- **at or over either high bound** — equality included — it starts **paused**,
  and closes the checking subscription before `inbox()` returns;
- **under both** it starts **active**, in the band between low and high water
  too, and exactly at low water;
- `inbox_resume_at` decides only the way out of a pause, never the start.

Thresholds cannot reconstruct the previous process's hysteresis, and none is
stored: a receiver that stopped paused inside the band restarts active and
fills to the high bound, which the window allows anyway. Nothing the caller
passes sets the pause.

**`on_pause_change(paused)`** is how an application learns the state without
polling or recomputing it:

- called **once with the starting state before `inbox()` returns**, so an
  application that only listens never starts out wrong;
- then on **every transition**, paused to receiving and back, once each and in
  order, and never with an unchanged value. Closing the inbox reports nothing;
- **synchronously, in the receiver's own task**, after `paused` already holds
  the new value. The receiver waits for it, so keep it quick and
  non-blocking: set a flag, `put_nowait` on a queue, update a gauge. Awaiting,
  I/O, or taking a lock another task holds stalls receiving. What it raises
  fails the inbox: from `inbox()` itself at startup, its subscription closed,
  and afterwards from `recv` once the rows already received are processed;
- `None`, the default, calls nothing. `paused` is the same state, read-only.

Never persist it, feed it back, or derive it from counts: the window's rules
include the crossing row and the oversized first row, which a count of R and B
cannot replay.

**`on_receiver_error(error)`** reports a terminal receiver failure once, after
the inbox stores the exception and wakes waiting readers. It runs synchronously
in the receiver's task; keep it quick and non-blocking. Recoverable disconnects
continue reconnecting without calling it, and normal close or cancellation calls
nothing. Exceptions raised by this callback are logged without escaping the
receiver; `recv` still raises the original failure after received rows are
processed. The default, `None`, calls nothing. Startup errors raised directly by
`inbox()` do not call it.

A worked example, with `inbox_max_rows=100, inbox_resume_at=0.5`:

```python
async def billing(store):
    status = {"paused": None}

    def on_pause_change(paused: bool) -> None:
        status["paused"] = paused          # quick: no await, no I/O

    async with streamcast.inbox(
        uri, subscriber="billing", store=store,
        inbox_max_rows=100, inbox_resume_at=0.5,
        on_pause_change=on_pause_change,
    ) as sub:
        assert status["paused"] is sub.paused   # already reported, once
        async for offset, ts, row, tx in sub:
            await tx.execute("INSERT INTO invoices ...", (...))
```

| held at start, then | calls so far | why |
|---|---|---|
| 0, 40 or 50 rows | `False` | under 100: active, low water (50) included |
| 100 or 120 rows | `True` | at or over 100: paused, subscription closed |
| processing brings 100 down to 50 | `True` | 50 is not strictly below 50 |
| one more processed: 49 | `True, False` | below low water: reconnects, receives |
| the inbox reaches 100 again | `True, False, True` | the high bound, closed again |
| a restart with 70 held | `False` | the band starts active, whatever the last run's state |

Rows are JSON text in both tables, as on the wire: send a binary column in its
text encoding. The file `Cursor` (`connect(cursor=)`) stays for a consumer
with no database. [`SPEC.md`](SPEC.md) §6c has the reasoning.

## `connect`

```python
streamcast.connect(uri, *, offset=<unset>, cursor=None, cursor_uri=None,
                   s3_options=None, upload_every=30.0, where=None,
                   catch_up=False, catch_up_retries=3,
                   page_bytes=PAGE_BYTES, page_rows=PAGE_ROWS,
                   memory_limit=None, metadata=None, control=None,
                   compression=None, **websockets_kwargs) -> Subscription
```

Awaitable and an async context manager, like `websockets.connect`.

```python
async with streamcast.connect("ws://localhost:8765/trades", offset=123) as stream:
    async for offset, ts, msg in stream:
        ...
```

`offset` is the resume point:

| | |
|---|---|
| **absent** | live only, from now |
| `streamcast.EARLIEST` | everything the log still holds |
| an integer | resume from it, **inclusive** |

It may be written into the URI instead — `ws://localhost:8765/trades?offset=123`, which is
what makes `wscat` a working subscriber — but never both. Given both, `connect` raises
rather than picking: two values that disagree is a resume from the wrong place, and
neither is more likely to be the intended one.

**The greeting is awaited before `connect` returns**, so entering the block means the
server accepted the subscribe. A refused offset raises here, not minutes later inside
some `recv`.

### `Subscription`

```python
await sub.recv() -> tuple[int | None, int | None, dict[str, object]]   # (offset, ts, msg)
async for offset, ts, msg in sub: ...
await sub.recv_many(limit=500) -> list[tuple]   # at least one row, then what has arrived
async for batch in sub.batches(limit=500): ...  # recv_many until an ordinary close
await sub.close(code=1000, reason="") -> None   # drains what is in flight
sub.commit(offset=None) -> None   # save the cursor now — see Resuming


sub.offset -> int | None          # the last offset RECEIVED — the resume cursor
sub.info -> Greeting              # what the server said at subscribe
sub.control_kinds -> frozenset[str]  # control kinds this connection is sent
sub.connection -> ClientConnection  # the websockets object, unwrapped
```

With `control=` the same calls also yield the requested control items, such as
`ReplayEnd`, in order with the rows — see [`control=`](#control--control-frames-in-order-with-the-rows).

`msg` is a `dict` over the stream's declared columns — **exactly** the row the publisher
sent, with no offset key and nothing else injected, so it can be logged, forwarded or
appended to another stream whole. There is nothing to parse: the server's table is typed,
so the parse happened once at the publisher.

`offset` is `None` on a stream with no log. Nothing assigned one, and `?offset=` is
refused on such a stream, so there is nothing to resume from.

`ts` is `streamcast_ts`: when the server took the row, in UTC microseconds — the value
its log stored, so a replayed or caught-up row carries the same `ts` it carried live. A
stream with no log sends its send time. `None` only for a row of a log created before the
column existed.

Iteration **stops** on a normal close (1000/1001) and **raises** on anything else — the
same contract as iterating a `websockets` connection, with the refusals below filling in
for what a bare code cannot say.

**`recv_many` takes what has already arrived, and never waits for more.** It waits for
the first row as `recv` does, then takes every row already on the connection, up to
`limit` — the rule group commit follows on the publishing side. A consumer that keeps up
gets small batches at `recv`'s latency; one that falls behind gets everything that
queued, which costs it less per row, so it catches up and the batches shrink again.
Catch-up rows are in memory once read, so a catch-up's batches come full.

```python
async for batch in sub.batches(limit=500):
    await database.insert_many(row for _offset, _ts, row in batch)
```

The same rows in the same order as `recv`, checked the same way. The cursor counts a
batch as handled when the next one is asked for, so a handler that raises reads the whole
batch again. If the connection ends partway through, the rows before it are returned and
the next call raises the refusal, whose resume offset is the last row you were given.
With `control=`, a control item ends its batch as the last element, so no batch spans
the end of the replay.

`info` is the greeting: `end_offset` (the server's frontier at subscribe), `replay` (the
`[start, end)` about to be replayed, or `None`), `durable` (whether these offsets survive
a server restart), `group_commit` (whether sends may share a commit; false means each
send is its own), `schema` (the stream's columns as JSON Schema), `metadata`,
`stream_id`, `stream`, `version`.

**`info.metadata` is enough to read the stream's history yourself.** It is the URI of the
hint naming the stream's current metadata, which is what
[`StreamHandle.snapshot`](#reading-a-streams-history) takes, and `stream_id` is the id that
metadata records:

```python
table = await streamcast.StreamHandle.scan(
    sub.info.metadata
).read_all()
```

Both are `None` when the stream has no log. Credentials are never published — they are
the reader's own, resolved from its environment the way litelink resolves them. A stream
that publishes to a local directory names a `file://` URI, which reads only on the
server's machine; anywhere else the read says so.

### `where=` — filtering a subscription

```python
connect(uri, where={"ticker": "AAPL"})              # equality
connect(uri, where={"ticker": ["AAPL", "NVDA"]})    # membership
connect(uri, where={"ticker": "AAPL", "qty": 100})  # AND
connect(uri, where={})                              # no restriction
```

A JSON object of column to value, carried as `?where=` so `wscat` can use it too. Scalars
compare by equality; a list means membership, unambiguously, because `_schema` refuses
array columns outright — a column can never hold one. Terms combine with AND.

There is no expression language and no `eval`: the predicate comes from a client over a
socket. Refused with a 4400, naming the problem:

| | |
|---|---|
| a column the schema does not have | `where names column 'tikcer', which this stream does not have` |
| a value that is not a scalar or list of them | `where['ticker'] is {...}; a filter value is a scalar` |
| an empty list | `where['ticker'] is an empty list, which matches nothing` |
| `?publish&where=` | `publish takes no where=; a publisher receives nothing` |

Refused rather than accepted-and-silent, because a filter is the one request whose failure
mode is indistinguishable from a quiet stream.

**The filter holds for every row a subscription delivers:** live, replayed, and caught up.
The server filters what it sends; rows a `catch_up` reads from the published tables never
pass through it, so the client applies the same predicate to them, with a binary column's
value compared as bytes as the server compares it.

**Cost.** The predicate is compiled once at subscribe and specialised on its arity, then
runs per message per filtered subscriber against the dict `send` was called with. Measured
on a four-column row: 162 ns for one term, 260 ns for two, against 961 ns for the
`msgspec` encode already on the path. The encode stays shared — a filter decides whether
to enqueue the frame, not what to build — so filtering never costs a second serialisation.

**The replay is filtered identically**, through the same predicate. `_log.rows` already
yields dicts, so there is one implementation and nothing to diverge; pushing the predicate
into the scan's SQL would prune more but Python and SQL disagree about coercion and NULL,
and that disagreement would surface as a resume delivering what the live stream did not.

**`replay` in the greeting is an offset window, not a row count.** Filtering and
restore fences both make `end - start` differ from the number of rows delivered.

`Greeting.where` echoes the applied filter, so a subscriber can confirm the server
understood the predicate rather than assume it.

On a **live-only** stream with no `schema=`, there are no declared columns, so no name can be checked and any
is accepted. A typo silently matches nothing there — a property of having no schema rather
than of the filter.

### `control=` — control frames in order with the rows

```python
async with streamcast.connect(uri, offset=1, where={"ticker": "AAPL"},
                              control={"replay_end"}) as sub:
    if "replay_end" not in sub.control_kinds:
        ...                                    # this broker does not mark; you decide
    async for item in sub:
        match item:
            case streamcast.ReplayEnd(end_offset=n): ...   # in order, exactly once
            case (offset, ts, msg): ...
```

`control=` names the **control kinds** to receive, in order with the rows on the one
connection; `ControlKind` is `Literal["replay_end"]` in this release. The client offers
the WebSocket subprotocol `streamcast.control.1`, and a broker that selects it lists the
kinds it sends in the greeting: that list is `sub.control_kinds`. Without `control=`, the
subscription yields `Row` exactly as before, and the broker sends exactly the bytes it
always did. With it, the element type is `Row | Control` (`Control = ReplayEnd`), typed by
two overloads of `connect`.

**`ReplayEnd(end_offset)`** comes once, after the last replayed row and before the first
live row — whether or not any replayed row matched `where=`, and straight after the
greeting on a live-only subscribe. It means: **this subscription will receive no row
below `end_offset` that it has not already received.** `end_offset` is
`sub.info.end_offset`, the server's frontier at subscribe, and `None` on a stream with no
log; it is not a count, and a restore fence or a filter can leave the last replayed row
far below it. Under `catch_up=True` the published tables' rows come first, then the
server's replay, then the mark with the live connection's `end_offset`.

- **Only the kinds you asked for, and the broker listed, are yielded.** Anything else is
  skipped, including kinds a later broker adds, so `offset, ts, msg = item` never meets a
  kind you did not ask for.
- **A control item moves neither `sub.offset` nor the cursor.** They stay the last row
  handed over: the mark is not a row you handled.
- **Iteration still ends quietly on 1000/1001.** A connection that ends before the mark
  never sent it: a consumer that needs the replay complete checks that it got
  `ReplayEnd`, and reconnects from its cursor for a new one if it did not.
- **Against a broker from before control frames**, the subscription opens as always:
  `sub.control_kinds` is empty and no control item comes. Nothing raises; the caller
  decides what to do without the mark.
- **Raised at `connect`:** `ValueError` for a kind this build does not know, or none;
  `TypeError` for `control=` together with `subprotocols=` (one subprotocol is selected
  per connection, so the two are not merged).
- **`ProtocolError`** for a control frame on a connection that did not select the token
  (a proxy that drops only the response header), a requested kind the greeting did not
  list, a second `ReplayEnd`, an `end_offset` that differs from the greeting's, a row
  below `end_offset` after the mark, or an object frame without a string `"control"`.

**Upgrade order: brokers first, then turn on `control=`.** The reverse is safe for a
Python caller, which sees an empty `control_kinds`. A browser page that offers the token
to an older broker has its connection fail with 1006; [SPEC §2](SPEC.md#control-frames)
gives the one-retry fallback. Measured cost, on the client's own per-row work: see the
CHANGELOG.

## Resuming

**`cursor=path` is the whole of it.** The file holds the last offset finished with; the
subscription loads it at connect, resumes one above, and saves as the loop runs.

```python
async with streamcast.connect(uri, cursor=".trades.offset") as stream:
    async for offset, ts, msg in stream:
        handle(msg)
```

Stop the consumer, start it again, and it picks up where it stopped.

| `cursor` | `offset` | resumes from |
|---|---|---|
| — | — | live, from now |
| — | `N` | `N`, inclusive |
| path | — | the file, one above |
| path | `N` | `N` — the file is overridden, and still updated |
| path | `None` | live, from now — the file is ignored, and still updated |

`offset`'s default is a sentinel rather than `None`, because with a cursor those last two
rows have to be different things: *not given* means "use the file", `None` means "ignore
it and take the live stream".

**The cursor lags deliberately, and must never lead or rewind.** A cursor behind the work
re-delivers, which is safe and visible; a cursor ahead of it skips messages for ever,
which is neither. So four things are arranged around that:

- it advances when you ask for the **next** message, not when you receive this one —
  coming back for another is the only evidence the library has that the last was handled;
- saves are throttled to once a second, because an atomic rename per message is three
  syscalls to record something allowed to be stale;
- a block that exits with an **exception** saves nothing, so the message whose handler
  raised is re-delivered;
- the automatic save only ever moves **forward**. Not for ordering reasons: within a
  subscription that is TCP's guarantee — one connection, one byte stream, in order — so
  keeping a consumer's offset and resuming from it is safe on its own. The rewind this
  guards is an operator's, not a network's: an explicit `offset=` sharing a cursor file.
  A one-off `connect(uri, offset=1, cursor=path)` beside a production run wrote 1, 2, 3
  over a file that said 400. `offset=` now overrides the *read* and cannot corrupt the
  *write*.

  `recv` separately refuses a frame whose offset did not increase. That one is for the
  **catch-up join**, where the rows below the socket came from object storage and the
  splice depends on `Catcher.start` and the server's replay window agreeing on an
  inclusive/exclusive boundary — a place TCP says nothing about. It doubles as an
  assertion on the replay/live partition. It does not span a reconnect.

`commit(offset)` **is** allowed to move it backwards, because that is you stating what is
durable and correcting an optimistic value downward is the point. It also cancels the
clean-exit save, so leaving the block does not undo it.

**A consumer that batches with `recv_many` or `batches` can use the automatic save**: it
counts a batch as handled when the next is asked for. One that builds its own batches out
of `recv` should not — that save advances per row read, ahead of what it has flushed — and
calls `commit()` once each batch is durable, or drives `streamcast.Cursor` itself.

```python
sub.commit()          # force a save now — for a batching or non-idempotent consumer
sub.commit(offset)    # ...at an offset you actually committed
```

### `catch_up` — when the server will not replay that far back

`streamcast.connect` builds archive recovery and cursor shipping separately from
its socket connector. It keeps the full keyword set: pagination remains available
with catch-up, defaults to `PAGE_BYTES` and `PAGE_ROWS`, and invalid budgets
such as `page_bytes=0` raise `ValueError` at the call, before any I/O.

A consumer that has been down long enough falls past `max_replay`, and the server refuses
with `NotReplayable(why="too_old")`. The rows are not gone — they are in the stream's
published tables — but getting them means knowing where those are, reading them without
running out of memory, and working out where to resume the socket. `catch_up=True` does
all of it:

```python
async with streamcast.connect(uri, cursor=".trades.offset", catch_up=True) as stream:
    async for offset, ts, msg in stream:
        handle(msg)
```

The consumer sees one stream. Underneath, rows below the server's window come from object
storage and the rest from the socket.

It is built on [`StreamHandle.snapshot`](#reading-a-streams-history): each round takes a
snapshot of everything published above the consumer's offset, streams its rows, and
connects at the offset the snapshot ended at.

**Nothing is connected while the tables are read**, and that is the part that matters.
Holding the socket open through the read would make the server queue for a subscriber that
will not take a message until it has pulled millions of rows out of S3 — and `max_backlog`
is 8,192, so it would be dropped with `TooSlow` before the catch-up finished, failing
exactly the consumers that need it. Tested at `max_backlog=16`, catching up 20,000 rows.

So it is a **loop**: read the published tables, try to connect at the offset they reached,
and if the server has moved on far enough to refuse again, read the newly published rows
and try once more. It converges when the published tables get inside the server's window.
`catch_up_retries` (default 3) bounds it for when that never happens, and the failure says
which of three things to change.

| | |
|---|---|
| `catch_up=False` *(default)* | the plain `NotReplayable` refusal; handle the gap yourself |
| `catch_up_retries=3` | rounds of read-then-connect before giving up |
| `metadata="s3://bucket/prefix/trades/trades.metadata/version-hint.text"` | the metadata to read from; otherwise the greeting's |
| `s3_options=streamcast.S3Options(...)` | credentials; otherwise the environment |

**Where the metadata file comes from.** The greeting names it, with the stream's id, so a
refused client spends one throwaway connection asking. The refusal does not: a close frame
is 123 bytes and a bucket URI does not fit beside the numbers. The id is checked against
the file, so a file that belongs to another stream is refused rather than read. An
explicit `metadata=` wins, and is trusted to be the file the caller meant.

**Failures land at `connect`, not at the first `recv`.** The first snapshot is opened before the
subscription is handed back, so unreadable credentials raise where you called `connect`
rather than minutes later from whatever line read next. The message is long on purpose —
it names what was tried, which credential source, and four ways out:

```
cannot read stream 'trades' from s3://market-data/prod to catch up.

  tried:       endpoint http://..., region us-east-1
  credentials: the ambient credential chain (profile, instance metadata, SSO)
  underlying:  OSError: ...

  * On AWS, the usual fix is an instance role or profile that can GET and LIST under ...
  * Elsewhere, set AWS_ENDPOINT_URL, AWS_ACCESS_KEY_ID, ...
  * `catch_up=False` turns this back into the plain NotReplayable refusal ...
  * To skip the gap and accept the loss, reconnect with offset=streamcast.EARLIEST ...
```

**What it cannot fix.** If the published tables end below the server's window, a range
exists that neither holds — the server has forgotten it and it was never published. The
same is true at the other end: tables that start above the consumer's offset do not hold
the rows it asked for. That is reported with both numbers rather than half-served, because a
consumer that silently resumed above the gap would have lost data and been told it
recovered.

Only `too_old` and `evicted` are recoverable this way. `not_durable`, `empty` and `ahead`
are a stream with no log, a log with nothing in it, and a cursor from the future; reading
object storage fixes none of them.

### `cursor_uri` — resuming on another box

A local cursor recovers a consumer that restarted. It does not recover one whose machine
is gone, which is what this is for — the same idea as the server's WAL replication, one
layer out:

```python
async with streamcast.connect(
    uri,
    cursor=".trades.offset",
    cursor_uri="s3://streamcast/consumer1/stream.offset",
) as stream:
    ...
```

**`cursor_uri` names the object, not the prefix holding it.** The local path and the
remote key are independent — `.trades.offset` locally and `…/consumer1/stream.offset`
remotely is an ordinary pairing — and a URI ending in `/` is refused rather than completed
with the local filename. Deriving one from the other meant renaming a local file moved the
remote object, and one `cursor_uri` shared by two consumers with different local names
wrote to two places while reading as one setting.

A **daemon thread** uploads the cursor every `upload_every` seconds (30 by default) and
once more on a clean exit. It is a thread rather than the event loop or `asyncio.to_thread`
because the PUT is blocking and best-effort, and that pool — `min(32, cpu + 4)` — is what
every replay scan uses.

**On connect the local cursor wins**; the remote is read only when there is no local one.
That is the disaster-recovery case, and the only one where a copy that lags by up to
`upload_every` should decide. When it is used, the value is written down locally too, so a
second restart on the new box needs no bucket.

Credentials resolve from the environment and `s3_options=streamcast.S3Options(...)` overrides them
— litelink's model, so a profile, instance metadata or SSO all work untouched. The upload
goes through pyarrow, which litelink already brings, so this adds no dependency.

**What it deliberately does not solve.** It is periodic, so recovering on another box
re-delivers whatever happened in the last `upload_every`. Two consumers sharing one key is
last-writer-wins and is not supported. Use `inbox` to commit processing and receipt
state in the caller's database.

Logging is `logging.getLogger("streamcast.cursor")` at DEBUG. Failures to reach the bucket
are logged and never raised: a disaster-recovery convenience must not become a dependency
of the stream. A *configuration* error — a `cursor_uri` that is not `s3://` — raises at
`connect`, because a consumer that believed it was shipping a cursor and never was is the
failure this whole feature exists to prevent.

### Storage

**It is a file, not SQLite**, written beside the target and renamed over it — atomic on
POSIX and Windows both. SQLite was considered and is the wrong tool for one integer: the
case it would genuinely earn is a cursor committed in the *same transaction* as the
consumer's work, and that only works in the consumer's own database, which is not a file
this library can own. `inbox` provides that transaction; a file cursor cannot.

An unreadable or empty file is treated as absent rather than as an error — a cursor is a
recovery hint, and refusing to start because a save was torn turns a crash into an outage.

## Refusals

```
StreamcastError
├── ProtocolError      the peer is not speaking streamcast, or sent a bad subscribe
├── StreamNotFound     nothing served at that path; `.serves` lists what is
├── NotReplayable      that offset cannot be served; `.why` says which of four
├── CatchUpUnavailable `catch_up=True` could not read the gap; says what to change
├── Rejected           a published row the schema refuses; nothing committed
├── CommitFailed       the broker could not commit a published frame; send it again
├── StreamRetired      the stream is retired and takes no rows; `.at`, `.end_offset`
├── IngestFailed       `StreamHandle.ingest` stopped partway; `.rows_loaded` is where to resume
├── Superseded         another connection claimed this publisher id
├── SequenceGap        publisher seq is above the next expected seq
├── ExactlyOnceUnavailable the stream or broker cannot dedupe publishers
├── StreamMismatch     the store is bound to another stream id
├── AcknowledgedRowsLost the broker mark is below the outbox's acknowledged position
├── StoreBehindBroker  the broker mark is ahead of the store's next seq
└── TooSlow            dropped for falling behind; `.offset` is where to resume
```

`NotReplayable.why` is the one worth branching on, because the next move differs:

| `.why` | what to do |
|---|---|
| `not_durable` | drop `offset=`, or give the server a log |
| `ahead` | your cursor is above the server's frontier — it was restored or rebuilt |
| `too_old` | `catch_up=True`, or read the log directly and subscribe from where you stopped |
| `evicted` | below what the scan's tier holds; `catch_up=True` if the published tables go back further, else accept the gap |

`EARLIEST` on a log that holds nothing yet is not refused: it starts at the log's first
row, and a row committed while the subscribe is being answered is replayed, not missed.
An older server refuses it with `why == "empty"`.

`EARLIEST` with `catch_up=True` takes everything the published tables still hold, from
wherever they begin: the stream's first row, or the floor retention has moved it to. Nothing
below that is reported lost, because `EARLIEST` asks for what is left.

`.fields` carries whatever numbers survived the close frame — `offset`, `earliest`,
`behind`, `max_replay`, `end_offset` — and `str(exc)` is a sentence built from them.

`Close` is the code enum: `BAD_REQUEST` 4400, `NO_SUCH_STREAM` 4404, `SUPERSEDED` 4409,
`RETIRED` 4410, `EXACTLY_ONCE_UNAVAILABLE` 4412, `NOT_REPLAYABLE` 4416, `TOO_SLOW` 4429.

## The schema is yours

You declare the columns, in **JSON Schema**, because the wire is JSON and this is a
library about JSON websockets:

```python
from pathlib import Path

SCHEMA = {
    "type": "object",
    "properties": {
        "event_ts": {"type": "integer"},                   # int64
        "price": {"type": "number"},                       # float64
        "amount": {"type": "number"},
        "side": {"type": "integer", "format": "int32"},    # narrower, on purpose
        "tag": {"type": ["string", "null"]},               # nullable
    },
    "required": ["event_ts", "price", "amount", "side"],
}

stream = streamcast.StreamHandle.open(
    streamcast.Stream(
        spec=streamcast.StreamSpec(name='trades', schema=SCHEMA, sort_by=('event_ts',)),
        storage=streamcast.Storage(root=Path('data').absolute()),
    ),
    initialization="create_if_absent",
)
```

`StreamHandle` creates the log at `root/name` if it is not there and opens it if it is — the
create-or-open choice every server makes — and **closes it on `aclose`, because it opened
it.** A log you open yourself and pass as `log=` stays yours, closed by you. Passing both
is refused.

An existing log whose columns disagree with the declaration is **refused, not adopted**:
litelink fixes a log's shape at creation and `open` takes none of it, so a disagreement
would otherwise be ignored and every send validated against columns you never wrote down.

**The table carries two columns you did not declare.** `litelink_offset` is litelink's, and
every frame carries it as its offset. **`streamcast_ts`** is streamcast's: the time the server
took the row, in UTC microseconds — so `streamcast_ts - event_ts` is feed latency per row,
live as `ts - msg["event_ts"]` and queryable over the whole history. Every frame carries it
as its `ts`, the value the log stored, so a replay sends what the live frame did; the
greeting's `schema` leaves it out. A stream with no log sends its send time. `send_many`
gives its whole group one value, because the group commits as one transaction. It is wall
clock, so a clock step on the server shows in it.

The name is reserved. A declaration that uses it is refused, and so is a row that
supplies it. A log created before the column existed opens unchanged and is not stamped,
and a log you pass as `log=` is stamped only if its schema has the column — each log's
`system_schema` in the metadata file says which.

| JSON | `format` | Arrow |
|---|---|---|
| `boolean` | — | `bool` |
| `integer` | — or `int64` | `int64` |
| `integer` | `int32` | `int32` |
| `number` | — or `double` | `float64` |
| `number` | `float` | `float32` |
| `string` | — | `string` |
| `string` + `contentEncoding: "base16"` or `"base64"` | — or `bytesN` | `binary`, or `fixed_size_binary(N)` |
| `object` + `properties` | — | `struct` |
| `object` + `additionalProperties: {…}` | — | `map<string, …>` |
| `array` + `items` | — | `list` |

**`format` carries the width, because JSON Schema does not.** `integer` does not choose
between int32 and int64; left out, the wider of each pair wins — a feed that overflows an
int32 is a silent wrong answer, while one that would have fitted costs four bytes a row.

### `required` is presence; `"null"` in a type is the value

These are different rules, and conflating them is the easy mistake. Verified against a
real validator (`tests/test_schema.py` asserts this table against `jsonschema`, and CI
runs it):

| schema | `{"c":"x"}` | `{"c":null}` | `{}` |
|---|---|---|---|
| required + `"string"` | valid | **invalid** — by `type` | **invalid** — by `required` |
| required + `["string","null"]` | valid | valid | invalid — by `required` |
| optional + `"string"` | valid | **invalid** — by `type` | valid |
| optional + `["string","null"]` | valid | valid | valid |

A schema whose columns are all nullable is the shape for **best-effort capture** — parse
what you can, keep the raw message in its own column, and never lose a message to a feed
that changed. The README has the pattern.

Arrow has two states, not four — a column is nullable or it is not, and there is no
"absent", because **a row that omits a column stores NULL**. So:

```
nullable = (not in `required`) or ("null" in its type)
```

Three of those rows map exactly. The fourth — **optional with a non-null type — is
refused**, not widened. It means "may be absent, but never null when present", which a
stream cannot express, and accepting it would make streamcast take rows your own declared
schema rejects. The message names both fixes: mark it `required`, or add `"null"` to its
type.

So the rule is: **every property is either required with a plain type, or nullable through
its type.** And everything the greeting publishes is something `to_arrow` would accept,
because a nullable column is published as `["string","null"]` rather than merely left out
of `required` — a subscriber validating against it needs to know the value may be null.

`required` *is* enforced, one library down: it becomes `nullable=False` and
`litelink.append` refuses both a missing column and an explicit `None`, telling them
apart.

Anything litelink cannot store is refused **here**, where the message names JSON Schema's
vocabulary rather than Arrow's: `date-time` (store epoch integers), the narrow and unsigned
integer widths Iceberg would widen or can't hold, and unions.

### Binary and nested columns

```python
SCHEMA = {
    "type": "object",
    "properties": {
        "trace_id": {"type": "string", "contentEncoding": "base16", "format": "bytes16"},
        "payload": {"type": ["string", "null"], "contentEncoding": "base64"},
        "attrs": {"type": "object", "additionalProperties": {"type": "string"}},
        "res": {"type": "object", "properties": {"service": {"type": "string"}},
                "required": ["service"], "additionalProperties": False},
        "tags": {"type": ["array", "null"], "items": {"type": "string"}},
    },
    "required": ["trace_id", "attrs", "res"],
}
```

- **Binary** is `bytes` in Python and text on the wire, in the column's `contentEncoding`:
  `base16` (hex, as OTLP/JSON writes trace and span IDs) or `base64` (a third smaller).
  `format: "bytesN"` fixes the size. A remote publisher sends the text; `send` takes
  `bytes`; a `Subscription` hands you `bytes` back, and so does catch-up.
- **A map is a JSON object** from string keys. Pass a `dict` to `send`: a list of pairs is
  refused, because it would replay as a different frame than it was sent as.
- **`where=`** works on binary columns, with the value given as text in the column's
  encoding (`where={"trace_id": "4bf92f35…"}`). Struct, list and map columns can't be
  filtered on.
- A `binary` column is for small values. Large payloads wait for litelink's blob fields
  (#40).

```python
streamcast.to_arrow(SCHEMA)     -> pa.Schema      # if you want the litelink schema
streamcast.from_arrow(schema)   -> dict           # what the greeting publishes
```

**The greeting carries the schema**, so a subscriber in another language reads the columns
without this repo:

```json
{"streamcast":4,"stream":"trades","end_offset":1861,"replay":null,"durable":true,
 "schema":{"type":"object","properties":{"event_ts":{"type":"integer","format":"int64"}}}}
```

Widths are stated explicitly on the way out, so what a subscriber reads back is what the
column actually is.

**A caveat JSON cannot fix:** integers beyond 2^53 do not survive every parser. Python and
msgspec carry int64 exactly; a JavaScript subscriber silently rounds. A nanosecond
`event_ts` is past it — microseconds, which the examples use, are not.

### Changing the schema: `StreamHandle.migrate`

A log's shape is fixed when it is created, so a new schema means a new log. With the
server stopped:

```python
stream = streamcast.StreamHandle.migrate("trades", root="data", schema=SCHEMA_V2)
app = streamcast.create_app(streams=stream)
async with app.router.lifespan_context(app):
    ...
```

The current log is retired: sealed for good, published in full, and refusing writers
from then on. Then `trades-v2` is created with the new schema, starting at exactly the
offset the old log ended at. A new version of the metadata in
`root/trades/trades.metadata/` (and one beside the published tables, when they are on
S3) records the sequence. A migration that dies partway finishes on the rerun. Migration
introduces no gap at the seam. `StreamHandle.open` and `StreamHandle.restore` open whichever log the
metadata names as current.

It is **idempotent**: a stream whose current log already has that schema and every
system column streamcast defines today is opened rather than migrated again, so the call
can live in your startup. Migrating with an *unchanged* schema is therefore the upgrade: a
log created before a system column existed (`streamcast_ts`, or one added in a later
release) moves onto a log that has it. `metadata.json` records each log's
`system_schema` beside its `schema`, so which logs have which is readable at a glance.

**What may change:** columns added, columns removed, nullability. **What may not:** a
column's type, ever, including after it has been removed. Re-adding a name takes the type
it had. A stream's logs are read together with `UNION ALL BY NAME`, where a changed type
coerces silently (`int64` beside `string` becomes a string column) rather than failing.
Widening is refused too. A rename removes one column and adds another; historical rows
are not backfilled. The server replays only the current log. `catch_up=True` reads older
logs through `StreamHandle.snapshot` when a consumer resumes below the migration seam.

### Loading rows in bulk: `StreamHandle.ingest`

Rows sent one at a time are made durable one group commit at a time. A load you already
have as Parquet or Arrow doesn't need that, and `StreamHandle.ingest` writes it straight to the
log's files with litelink's `ingest`: 5.1 million rows a second measured there, against
183 thousand through the buffer. With the server stopped:

```python
table = pq.read_table("trades-2025.parquet")                        # or a RecordBatchReader
start, end = streamcast.StreamHandle.ingest("trades", table, root="data")  # offsets [start, end)
```

Measured end to end on a 2-vCPU VM: 50 million trade-like rows (five columns, about 18
bytes a row in Parquet) loaded in 24 s, 2.1 million rows a second, with peak memory around
1 GB however large the load, since a reader is read and written a row group at a time.
That is about 4 minutes per 500 million rows, before reading the source and uploading the
result, and the time scales with bytes, so wider rows take longer. The whole load is
staged on local disk until it is published.

The rows take the next offsets at the end of the stream's current log, as any append does;
a subscriber reads them by offset, like any other rows. Every declared column must be in
the source, in any order and castable to its type, and nothing reserves offsets until
litelink has checked that, so a refused source leaves no gap. `streamcast_ts` is stamped
with the time each batch is loaded, and a source carrying it is refused. The load is
published when it is durable (`publish=False` to skip). A push that fails leaves the rows
loaded and raises: publish again rather than ingesting again.

**Only with the server stopped.** Loaded rows are never sent to subscribers, so a
subscriber reading live would see the offsets jump past them, a gap it can't detect;
stopped, every subscriber comes back by offset and replays them. Rows the last server left
in the buffer are sealed first, which litelink needs. A retired stream raises
`StreamRetired`.

**A load that fails partway raises `IngestFailed`, which says where to resume.** litelink
commits a load 20 files at a time, so a failure leaves the files committed before it in the
log, and the offsets of files written but not yet committed become a gap. Offsets follow the
source's order, so what landed is exactly the source's first `rows_loaded` rows:

```python
try:
    streamcast.StreamHandle.ingest("trades", table, root="data")
except streamcast.IngestFailed as failed:
    failed.loaded, failed.gap          # [start, end) of each, or None
    failed.batch, failed.row           # where the data was refused, or None
    # fix the data, then load the rest, before the server starts again
    streamcast.StreamHandle.ingest("trades", fixed.slice(failed.rows_loaded), root="data")
```

When litelink refuses a value (a null in a required column, a NaN, an integer too wide
for its column), streamcast checks again the batches litelink had been reading, which is all
the extra work a failure costs, and names the batch and row. litelink's own exception is
`__cause__`. A failure that isn't the data's, such as a full disk, keeps litelink's message,
with `batch` and `row` None.

### Keeping a window: `StreamHandle.retain`

**Nothing leaves a stream unless it is told to.** Given a window, the maintainer drops the
rows older than it, by `streamcast_ts`, from every log of the stream: the live one and
every retired one, including a retired log that now exists only as its published table.

```python
streamcast.StreamHandle.retain("trades", root="data", max_age=timedelta(days=30))
streamcast.StreamHandle.retain("trades", root="data", max_age=None)   # keep everything again
```

The setting is recorded in the stream's metadata, so it holds wherever the stream is
served and takes effect without a restart. It is an explicit call, like `migrate` and
`retire`, so two servers can't keep different windows. A build from before ignores it, and
one that rewrites the metadata drops it.

**Each pass happens in two halves, an hour apart.** The `clean-published` maintainer
process runs one pass an hour:

1. **The new floor is published.** It is the smallest offset whose `streamcast_ts` is newer
   than the cutoff, which also handles a clock that stepped backwards. A new version of the
   stream's metadata starts the stream there: retired logs wholly older than the cutoff are
   dropped from it, along with their statistics. From then on, a snapshot reads nothing
   below the floor, and a catch-up asking below it is refused with a message naming
   retention.
2. **After the grace** (`_retention.GRACE`, an hour), the dropped logs are deleted entirely,
   the retired log the floor cuts through is truncated, and the live log is truncated.
   Readers that resolved the stream before the floor moved get that hour to finish, because
   litelink deletes a retired log's files immediately.
   Each step writes the metadata's published copy on S3 before the local one, since
   readers elsewhere read that copy: if the write to S3 fails, the step is retried on the
   next pass, and the hour counts only from a floor S3 readers could see.

What still has to be done is recorded in the metadata, so a restart between the two halves
loses nothing. Logs are truncated in whole files, so a log can keep rows just below the
floor until the file holding them goes, though no reader sees them. The maintainer writes
the metadata with the stream's `S3Options` (see [Credentials](#credentials)).

### Finishing a stream: `StreamHandle.retire`

A stream that just stops being written isn't finished: its last rows stay on the box,
because `publish` holds back the trailing run for compaction, and nothing refuses a late
write. With the server stopped:

```python
streamcast.StreamHandle.retire("trades", root="data")                 # finished
stream = streamcast.StreamHandle.restore(
    "trades", root="data", published="s3://market-data/prod", revive=True,
)                                                                # and undone
```

Retiring publishes every row (the trailing run included), retires the log in litelink so
it refuses writers for good, and records it in `metadata.json`: when (`at`, UTC
microseconds), where the log ended, its `sort_by` and its `streamcast_ts` span, locally
and beside the tables. A retire that dies partway finishes on the rerun.

**A retired stream is read-only, and still served.** `open` and `migrate` open its log for
reading and set `stream.retirement`. Subscribers replay and catch up, always from the
published table, its only copy; a `live` view sees nothing new. A local `send` raises
`StreamRetired`, a publisher is refused with 4410, and it gets no maintainer or sidecar.

**`restore(..., revive=True)` undoes it**, on the same box or another one: the stream
continues on its next log, `trades-v2` or later, starting at exactly the retired end, with
the same columns and sort. Retiring published everything first, so reviving loses nothing,
and nothing is needed from the old box. Without `revive=True`, `restore` refuses a
retired stream.

A retired stream's `metadata.json` is version 3, so a streamcast build from before
retirement refuses it, rather than taking the retired log for a migration that died and
quietly starting the next one. Reviving writes version 2 again.

### Or bring your own litelink log

```python
log = litelink.new("data", "trades", schema=streamcast.to_arrow(SCHEMA),
                   sort_by=("event_ts",))
stream = streamcast.StreamHandle("trades", log=log, replicate=True)
```

Which is what you want for `litelink.restore`, or a log shared with something else.

**`sort_by` is a read-shape decision, not a knob** — only a leading column prunes, and
changing it later rewrites every file. litelink's default is offset order, which is right
when every query you will run is an offset range.

That is what puts litelink underneath this rather than an append-only file:

| | |
|---|---|
| **pruning** | Iceberg statistics per column, so a bounded query never reads the rest |
| **compression** | a `price` column of float64 compresses against its neighbours |
| **the published tables** | any Iceberg engine reads them, with nothing installed |
| **the replay** | rows come off Arrow as columns, not as strings to re-parse |

A log written by streamcast is an ordinary litelink log, so everything litelink offers
applies unchanged: `scan`, `sql`, publishing to S3 and WAL replication. A whole stream —
every log a migration left behind — reads from another machine with
[`StreamHandle.snapshot`](#reading-a-streams-history).

```python
with litelink.open("data", "trades", read_only=True) as reader:
    reader.sql("SELECT count(*), max(price) FROM log").read_all()
```

Note litelink's own caution about opening a reader in the writer's process — a separate
process is the supported shape.

**A frame that is not a row has nowhere to go.** Subscription acks, heartbeats and
reconnect notices are dropped by the feed handler, which is the same division of labour a
kdb tickerplant has: the feed handler parses, the plant stores typed rows.

## Reading a stream's history

```python
await streamcast.StreamHandle.snapshot(metadata_uri, *, as_of_offset=None, as_of_ts=None,
                                 broker=None, s3_options=None,
                                 max_tail=1_000_000, tail_columns=None,
                                 tail_filters=(), max_tail_bytes=None, memory_cache=True,
                                 disk_cache=False, cache_key=None,
                                 disk_cache_volume_limit=0.8) -> Snapshot
streamcast.StreamHandle.scan(metadata_uri, *, <snapshot options except tail_* and max_tail_bytes>, columns=None, where=None, filters=(),
                       start_offset=None, end_offset=None, batch_size=1_000_000) -> Reader
streamcast.StreamHandle.sql(metadata_uri, query, *, <snapshot options except tail_* and max_tail_bytes>, filters=(), start_offset=None,
                      end_offset=None, batch_size=1_000_000) -> Reader

stream.metadata_uri -> str | None     # on the server
sub.info.metadata -> str | None       # on a subscriber
```

A subscription delivers rows one at a time, in order. To ask a question of a stream — an
aggregate, a join, a scan of last Tuesday — read it as a table. There are two readers, and
both present every log the stream has been through (migrations included) as one table,
`log`, with the same `scan` and `sql`:

| | `StreamHandle.snapshot` | `StreamHandle.live` |
|---|---|---|
| **answers as of** | one fixed point, chosen when it opens | the newest row, at every query |
| **reads** | the published tables | the published tables, plus the broker's rows as they arrive |
| **needs the server** | no — offline unless asked for rows not yet published | yes, always |
| **holds in memory** | a query's result, or one batch of it (and the broker's rows, if asked for them) | the rows not yet published |
| **addressed by** | the stream's metadata file | the broker's URI |

A stream is a sequence of logs — one per schema, after `StreamHandle.migrate` — and its
metadata file says which, in order, where each is published, and the offsets and
`streamcast_ts` range each holds. `StreamHandle.snapshot` reads that file and then the published
tables, on the reader's own machine with its own credentials. **Given the S3 metadata file,
it never touches the server**:

```python
s3 = streamcast.S3Options(region="us-east-1")    # or the environment / AWS profile

async with await streamcast.StreamHandle.snapshot(
    "s3://market-data/prod/trades/trades.metadata/version-hint.text", s3_options=s3
) as snapshot:
    await snapshot.sql("SELECT side, sum(amount) FROM log GROUP BY side").read_all()
```

The broker is consulted only for rows no table holds yet, and only when asked: a point
past the published end needs `broker=`, and is refused without it. Every other read is a
read of files.

```python
async with await streamcast.StreamHandle.snapshot(sub.info.metadata) as snapshot:
    await snapshot.sql("SELECT side, sum(amount) FROM log GROUP BY side").read_all()
    await snapshot.scan(columns=["price"], filters=[("price", ">", 500.0)]).read_all()
    async for offset, ts, row in snapshot.rows(1):
        ...
```

`StreamHandle.scan` and `StreamHandle.sql` are the one-shot forms: open, read once, close. They
return a `Reader`, as litelink's `scan` and `sql` return a reader, on a snapshot of its
own: opened at the reader's first read — which is where a refusal is raised — and closed
once the reader is done.

**A fixed point, three ways to name it** — at most one of them:

| | |
|---|---|
| *(neither)* | everything published. The live log's unpublished tail is left out, and no broker is involved |
| `as_of_offset=N` | every row up to and including offset `N`. Past what is published the rest comes from `broker=`, and is refused without it |
| `as_of_offset=streamcast.LATEST` | the broker's frontier when it connects; needs `broker=` |
| `as_of_ts=T` | every row whose `streamcast_ts` is at most `T`. Published rows only — the broker is consulted as of an offset, not a time — so a `T` past what is published is refused rather than answered short |

`snapshot.end_offset` is exclusive: every row the snapshot holds is below it, and a reader
carrying on live subscribes there.

`snapshot` can reduce the broker tail **before retaining it**. `tail_columns=None`
keeps all columns; a sequence keeps only those names plus `litelink_offset` and
`streamcast_ts`. Unknown names raise `ValueError` before connecting. Include every
column a later query needs: omitted columns read as NULL for tail rows, including
when nothing has been published. Published rows retain their full schema and values.

`tail_filters=()` keeps all rows. Otherwise the same ANDed `(column, operator, value)`
terms as `scan(filters=)` (`==`, `<`, `<=`, `>`, `>=`, `in`) run in Python before
projection. Missing or NULL column values do not match. These terms only reduce the
tail; apply `scan(filters=)` as well to filter the published rows. Discarded rows
still advance the offset: the frontier, gap refusal and `end_offset` are unchanged.

`max_tail` bounds the kept row count. `max_tail_bytes=None` adds no byte bound;
otherwise it caps the sum of the kept rows' JSON-encoded sizes, offset and stamp
columns included, using the publisher's encoder. Exceeding either bound raises
`SnapshotUnavailable` with a publishing-behind diagnostic and closes the reader;
no partial snapshot is returned. The byte bound is on retained encoded rows, not
process RSS: a full wire row and reader setup still need transient memory. Defaults
retain today's full-row tail. These three options are on `snapshot`, not the one-shot
`StreamHandle.scan` or `StreamHandle.sql` wrappers.

| | |
|---|---|
| `scan(columns=, where=, filters=, start_offset=, end_offset=, batch_size=)` | rows in `[start_offset, end_offset)`, oldest first, as a `Reader` |
| `sql(query, filters=, start_offset=, end_offset=, batch_size=)` | `query` over the snapshot, which it reads as the table `log`, holding only the rows in `[start_offset, end_offset)` that match `filters`, as a `Reader` |
| `rows(start, stop=None)` | one `(offset, ts, row)` at a time, built exactly as a server replays them |
| `close()` | or `async with` |

**`scan` and `sql` return a `Reader`: the result as it streams.** `await
reader.read_all()` is the whole result as a `pa.Table`; `async for batch in reader` is one
`pa.RecordBatch` at a time, `batch_size` rows (1,000,000 by default), so a result larger
than memory can still be read — a `GROUP BY` or a join has no offset order to page by.

```python
async with snapshot.sql("SELECT id, max(litelink_offset) AS last FROM log GROUP BY id") as result:
    result.schema                                  # once the query has run
    async for batch in result:
        ...
```

The query runs once, when the reader is first read, on a DuckDB cursor of its own and in
a worker thread, so another read of the same snapshot cannot end it short and the event
loop never waits on it. A reader is valid while its snapshot is open: a batch asked for
after the snapshot closed raises rather than ending the result early. Reading it to the
end, `read_all()`, `aclose()` or leaving `async with` releases its cursor.

`where` is SQL over the stream's columns. `filters` are `(column, operator, value)` terms,
ANDed with `where`. Across a migration the logs read as one table with `UNION ALL BY
NAME`, so a column a log lacked reads as null there, in a condition as in a result.

**`filters=` and `where=` both filter rows, but only `filters=` can skip a log.** The
result is the same either way; what differs is how much gets read.

- **`filters=`** is a list of `(column, operator, value)` terms — `==`, `<`, `<=`, `>`, `>=`,
  `in` — ANDed together. Because each term is that simple, it can be checked against every
  log's per-column min and max (the stream's manifest) *before the log is opened*: a
  log whose prices all sit below 85,000 is never read. The terms are then applied to the
  rows too, so what you get never depends on what was skipped. Numeric and boolean columns
  skip; others still filter, they just can't rule out a log.
- **`where=`** (and a `WHERE` in `sql`'s query) is any SQL expression: arithmetic, `OR`,
  functions, other columns. It is applied to the rows of every log in range, and skips
  none. Reading arbitrary SQL well enough to rule logs out is easy to get subtly wrong —
  an `OR` or a cast misread drops a log that held matches, and the answer comes back short
  with nothing to show for it — so it isn't attempted
  ([#57](https://github.com/nhobin219/streamcast/issues/57)).

So state the cheap, prunable part of a predicate as `filters=` and the rest as `where=`.
Offset bounds (`start_offset=`, `end_offset=`) skip logs the same way `filters=` does.
Within a log, DuckDB's own Parquet statistics still prune files for both.

```python
await snapshot.scan(
    columns=["event_ts", "price"],
    filters=[("price", ">", 85_000.0)],            # skips whole logs that can't match
    where="side = 1 AND amount * price > 1000",    # any SQL, applied to rows
).read_all()
await snapshot.sql("SELECT max(price) FROM log WHERE side = 1",
                   filters=[("price", ">", 85_000.0)]).read_all()   # narrows `log`
```

**Correct or it raises `SnapshotUnavailable`.** A missing metadata file, a file whose
`stream_id` is not the one the greeting named, a retired log whose table holds fewer rows
than it had when it was retired, and a range neither the tables nor the broker holds, all
raise. The last one names both numbers. A short answer to an analytical question is a
wrong number, not an error, so it is never given.

**`max_tail` bounds what a snapshot reads from the broker**: the rows the published tables
do not hold yet, which it keeps in memory. That stays small while publishing keeps up; past
`max_tail` rows (1,000,000 by default, counted as read) the snapshot is refused, saying
publishing is behind, rather than running the reader out of memory.

**Caching what is read is litelink's, and yours to choose.** The four keywords are
`litelink.duckdb_connection`'s, with its defaults, and the same on `snapshot`, `scan`,
`sql` and `live` — the reads that repeat:

| keyword | default | what it does |
|---|---|---|
| `memory_cache` | on | DuckDB's external file cache: what was read stays in memory for the process |
| `disk_cache` | off | `s3://` reads kept on disk by `cache_httpfs`, across restarts |
| `cache_key` | `None` | the disk cache's directory: relative to litelink's cache root (`cache_key="<stream id>"` is `~/.cache/litelink/<stream id>`), absolute as given, or `None` for its `default` |
| `disk_cache_volume_limit` | 0.8 | how full the disk cache's volume may get, everything on it counted |

Nothing chooses a key for you, because only you know what deserves a cache of its own: a
stream id, a team, a job. Readers asking for different settings read through different
DuckDB databases. A disk cache earns its keep where reads cross a network to object
storage; against a store on the same machine, it measured no faster than reading it
again. `connect` takes none of them: a catch-up reads the gap to its cursor once, never
the same files twice, so it reads with litelink's defaults, as does a `live` view's
catch-up at open or after a dropped connection.

**A newly opened snapshot resolves the latest published commit.** An existing snapshot
stays pinned. Opening resolves the table's current metadata with `litelink.current_metadata`, outside DuckDB's caches: through a disk-cached
connection, `version-hint.text` would pin a reader to an old snapshot (litelink#141).
Everything the hint names is written once, and caches safely. At table open, offset
bounds and row counts come from Iceberg manifest statistics without reading data files.
If a file lacks offset bounds or has delete files, opening falls back to a data scan.
Both paths use `s3_options`, resolved from the environment when omitted.

**Where the metadata file is.** With an `s3://` published location, the copy beside the
tables, which reads from anywhere. Without one, every log publishes under its own
directory and the URI is the local `file://` file, which reads only on the server's
machine. On another machine the read says so and suggests an `s3://` location.

### Keeping it current: `StreamHandle.live`

```python
await streamcast.StreamHandle.live(broker, *, s3_options=None, rebase_every=10.0, where=None,
                             start_offset=None, max_tail=1_000_000, memory_cache=True,
                             disk_cache=False, cache_key=None,
                             disk_cache_volume_limit=0.8) -> Live

async with await streamcast.StreamHandle.live("ws://localhost:8765/trades") as live:
    await live.wait_for(offset)                  # until that row is visible
    await live.wait_for(ts=t)                    # until every row stamped by t is
    await live.sql("SELECT side, sum(amount) FROM log GROUP BY side").read_all()
    await live.scan(columns=["price"], filters=[("price", ">", 500.0)]).read_all()
    live.end_offset                              # one above the newest row a query sees
```

A `Live` is a `Snapshot` kept moving — **real-time analytics on a stream in one line**:
the published tables as a base, and the broker's rows appended in memory as they arrive,
so every `scan` and `sql` answers as of the newest row received. It is **online by
design**: it takes only the broker's address, because a view of the stream *now* has to be
listening to it. For an offline read, or a fixed point to come back to, use a snapshot. They take the same arguments as on a `Snapshot`, and the rows read the same
— the broker's carry their `streamcast_ts` like published ones. A reader from `live.scan`
or `live.sql` is the view as of the call: rows received while it is read are not in it,
and a rebase keeps the base it reads open until it is done.

| | |
|---|---|
| **open** | one connection for the greeting, a published snapshot of the metadata file it names, then a subscription at the snapshot's end with `catch_up=True`: no gap and no duplicate at the join |
| **where** | the broker is the only address. Its greeting names the metadata file and the stream's id, read again at every reconnect, so the view follows the stream as the broker serves it now. A stream with no log has nothing published and raises `ValueError` |
| **memory** | only what is not yet published. Every `rebase_every` seconds, and after every reconnect, the base is re-pinned to what is published now and the rows it covers are dropped. If publishing stalls, the view stops at `max_tail` rows (1,000,000 by default) and its next query raises, rather than holding whatever a stalled publisher leaves it |
| **reading** | a background task only appends; rows become Arrow when a query asks, and a query runs in a thread, so a slow one never stalls the socket |
| **drops** | a closed connection, `TooSlow` or a network error reconnects from the last row received, with catch-up and a capped backoff |
| **`wait_for`** | exactly one of `offset` (that row has arrived) or `ts=` (every row stamped at or before it has). A time is proven only by a row stamped after it, so on a quiet stream `wait_for(ts=)` waits for the next row: bound it with `asyncio.timeout` where the stream can go idle. Published rows count. Refused on a log without `streamcast_ts` |
| **`where=`** | narrows the view as `connect(where=)` narrows a subscription, on both sides of the join: the server sends only matching rows, and the published tables are read with the same terms as `filters=`, so every query sees only matches and retired logs that can't match are skipped. Equality and membership over **non-null scalars on scalar columns** only — `None` means "is null" to the subscription and matches nothing in SQL, and a binary column is text on the wire and bytes in the table — so those are refused at open; filter them in the query instead. With `where=`, `wait_for(offset)` returns once a *matching* row at or past it has arrived |
| **`start_offset=`** | the lowest offset any query sees. `streamcast.LATEST` is the broker's frontier at open: a view of what happens from now. Rows still move to the published tables at each rebase, read from there above the start, so memory stays the publish lag |
| **failures** | anything reconnecting can't fix is kept and raised by the next query or `wait_for`, so a broken view never answers from stale data |

Queries run one at a time: each reads one DuckDB connection, which cannot run two.

## On the wire

Every frame is a text frame of JSON. The greeting, then a **three-element array** per
message: the offset, the time the server took the row, then the row. Reading a row in another language, including binary columns, is
spelled out step by step in [SPEC §2](SPEC.md#reading-a-row-in-another-language).

```
{"streamcast":4,"stream":"trades","end_offset":1861,"replay":[1200,1861],
 "metadata":"s3://market-data/prod/trades/trades.metadata.json",
 "metadata_hint":"s3://market-data/prod/trades/trades.metadata/version-hint.text",
 "stream_id":"5f0c…","schema":{...},"durable":true}
[1861,1790038800124001,{"event_ts":1790038800123456,"price":85565.0,"amount":0.015,"side":0}]
```

(The greeting is one line on the wire; it is wrapped here to fit.)

The offset and the stamp are **positional**, not keys in the object —
`const [offset, ts, msg] = JSON.parse(frame)` — so `msg` is the publisher's row and nothing
else, with no column to strip before forwarding it. `offset` is `null` on a stream with no
log; `ts` is `null` only for a row of a log created before `streamcast_ts` existed. No binary header, no length prefix, no payload kind.

`wscat ws://localhost:8765/trades?offset=0` is a working subscriber, and a consumer in any
language needs a JSON parser rather than this document.

A subscriber that offers the subprotocol `streamcast.control.1` is also sent **control
frames**: JSON objects naming their kind, `{"control":"replay_end","end_offset":1861}`,
between the rows. A row is an array and a control frame an object, so a reader branches
on `Array.isArray`, and skips a kind it does not know. The greeting lists the kinds the
broker sends, as `"control"`, on that connection only; one that does not offer the token
is sent none of this. [SPEC §2](SPEC.md#control-frames) has the rules and a browser
reader with its fallback for older brokers.

Encoding is [msgspec](https://github.com/jcrist/msgspec), which sits on the hot path in
both directions — every publish encodes a row, every replayed row re-encodes one. Measured
on a six-column trade row: **0.285 us against 5.815 us** for stdlib `json` to encode
(20.4x), and 0.386 against 4.989 to decode (12.9x). The ratio narrows as one large string
column comes to dominate a frame; `just bench` prints both for your own shape.


## Container role supervision

`streamcast-supervise --status PATH --run-dir PATH --role ROLE --group GROUP
[--probe-period 10] [--probe-threshold 6] [--probe-timeout 15] -- COMMAND [ARG ...]`
runs one maintenance role under a small supervisor. It imports only the standard
library, raises the child's `oom_score_adj` to 1000 before exec, forwards SIGTERM
and SIGINT, and exits with the child's status on shutdown. Other exits restart
after 1 second, doubling to a 60-second cap and resetting after 600 seconds of
runtime. Consecutive failed or timed-out role probes kill and restart the child.
The role probe reads the plan and heartbeat in a subprocess that imports only
the standard library. The subprocess lets the supervisor time out a stalled
read. `streamcast probe role` uses the same readiness check.

The atomic status JSON overwrites one bounded record containing `pid`, `restarts`, `last_exit`
(`code`, `signal`, `oom`, `liveness`), `oom_kills`, `child_started_at`, `heartbeat_at`
and `oom_group`. Timestamps are Unix seconds. `streamcast-supervise probe --status
PATH --max-age SECONDS` succeeds only for a fresh heartbeat. An unwritable status
file leaves supervision running and causes that probe to fail. The chart uses
this probe for container liveness; the supervisor itself runs under tini.
See [the chart requirements](../charts/streamcast/README.md) for kubelet settings
and the limits of readiness isolation.

## Alerting on a stream: `streamcast-watch`

`streamcast-watch` is a separate distribution under `watch/`. It depends on
`streamcast-client` at the same version and on PyYAML, never on the broker. It
follows the streams a rules file names, keeps in memory a bounded reduction of the
rows each rule matches (never the rows), and sends one notice when a rule starts to
hold and one when it clears, and one when a rule cannot be evaluated for long enough
to say so. [`watch/README.md`](../watch/README.md) has the rules file and the
reasoning. Its other command, `publish`, writes what the Kubernetes API says of a
list of workloads to a metrics stream. First published in 0.33.0, it is installed
with `pip install streamcast-watch` (or `pip install 'streamcast-watch[aws]'` for
SNS and CloudWatch). The release workflow publishes its image,
`ghcr.io/nhobin219/streamcast-watch:0.34.3`, from `docker/watch.Dockerfile`, with the
AWS extra installed; CI builds and checks it on every pull request.

```
streamcast-watch alert --rules PATH --broker ws://HOST:PORT [--notifier log|sns]
                       [--topic-arn ARN] [--liveness none|cloudwatch] [--health-port 8080]
streamcast-watch publish --targets PATH --broker ws://HOST:PORT --stream NAME
                         [--health-port 8080]
streamcast-watch notify-test [--notifier log|sns] [--topic-arn ARN]
streamcast-watch spec --stream NAME
```

`--notifier`, `--topic-arn` and `--liveness` default to `STREAMCAST_WATCH_NOTIFIER`,
`STREAMCAST_WATCH_TOPIC_ARN` and `STREAMCAST_WATCH_LIVENESS`. `alert` and `publish`
serve `GET /healthz` on `--health-port` (0 for none, at most 65535). No argument
error repeats the refused value, `--health-port`'s included.

`alert` checks the whole rules file and builds its rules before it connects. A file it
cannot build, a threshold whose ring needs more than `max_buckets` and a stale rule
whose `keep_firing_for` is shorter than its `after` included, exits with status 2 and
names the rule and the field, never the value.

**One alerter per stream at a time is a prerequisite**: run `alert` as one replica,
replaced with `strategy: Recreate`. Nothing coordinates two alerters on a stream; each
would restore before the other announced, both would notify, and each would publish
its own announced state over the other's. It then follows `<broker>/<stream>`
for each stream the rules name and evaluates every 15 seconds until SIGTERM. `spec`
prints `{"NAME": {"name": "NAME", "schema": ...}}` with
`streamcast_watch.otel.METRICS_SCHEMA`, the OTel metrics schema's one home, which
`examples/otel/` also imports.

```python
streamcast_watch.RulesFile.load(path) -> RulesFile          # raises RulesError
streamcast_watch.build_rules(rules_file, settings) -> list[Rule]  # the one factory
streamcast_watch.build_windows(rules, settings, started, *, extra=None) -> dict[str, Window]
streamcast_watch.Follower(uri, window, names, settings, *, clock=time.time,
                          connect=streamcast_client.connect, sleep=asyncio.sleep)
streamcast_watch.Alerter(rules, windows, views, notifier, liveness, settings, *,
                         clock=time.time, sleep=asyncio.sleep, announcements=None)
streamcast_watch.Settings(replay_rows=5_000, max_skew=15.0, max_lag=300.0,
                          unknown_after=20, max_series=64, max_buckets=256,
                          evaluate_every=15.0, backoff_min=1.0, backoff_max=30.0,
                          retry_max=120.0, beat_every=60.0, overdue=120.0,
                          restore_within=60.0, announce_every=60.0,
                          healthy_within=45.0)
streamcast_watch.StreamAnnouncer(rules, sinks, *, every=60.0, clock=time.time)
streamcast_watch.StreamSink(uri, *, publish=streamcast_client.publish, timeout=10.0)
streamcast_watch.TargetsFile.load(path) -> TargetsFile        # raises TargetsError
streamcast_watch.WorkloadPublisher(targets, kube, sink, settings, *, clock=time.time,
                                   monotonic=time.monotonic, sleep=asyncio.sleep)
streamcast_watch.PublisherSettings(every=60.0, cut=45.0, healthy_within=150.0)
streamcast_watch.KubeApi.in_cluster() -> KubeApi              # raises KubeError
streamcast_watch.aws.SnsNotifier.new(topic_arn)               # the `aws` extra
streamcast_watch.aws.CloudWatchLiveness.new(region)
streamcast_watch.Window(watched, *, max_skew, max_lag, started)
streamcast_watch.Watched(rule, match, evidence)
```

- **`Follower.run()`** seeds a bounded replay at `max(EARLIEST, end_offset -
  replay_rows)` from a live-only subscribe's greeting, subscribes with
  `where={"name": [...]}` and `control={"replay_end"}`, and follows live. The seed
  is its resume point from the moment it is chosen; the point then moves only to
  the row after one delivered, or up to a `ReplayEnd` mark's `end_offset`. After a
  drop at any moment it resumes there and never probes again, so it skips and
  repeats no row. A refused resume (`ahead`, `too_old`, `evicted`) seeds again. It
  never returns or raises on a broker's refusal or a network error, never logs an
  exception's text, a close reason or a frame, and never uses `catch_up`.
- **`Follower.run()`** also tells its window `new_epoch(seeded=…)` at every
  subscription accepted at a new seed (the first, and each after a refusal), seeded
  unless the seed is `EARLIEST`; every live-only subscription to a stream without a
  log is a seeded epoch. A resume after a drop says nothing.
- **`Window`** holds, for each rule on its stream, the `Evidence` that rule declared
  (`Rule.evidence(settings)`), and routes each delivered row only to the rules whose
  `match` takes it: **`Newest`**, one number (`stale`: the newest matching
  `min(streamcast_ts, receipt)`), or **`Buckets`** (`threshold`: per series, a ring of
  `period`-aligned buckets of `min`, `max` and `last` by `time_unix_nano`, at most
  `max_series` series, pruned by bucket index). Its **`Coverage`** is four numbers:
  `epoch`, `low`, `max_at` and `high = max_at − 2·max_skew`; every row observed after
  `low` and before `high` has been delivered. `add` checks every row against
  `max_skew` three ways (publisher against broker, broker ahead of receipt, broker
  stepping back); a row that fails is not reduced, and no bucket of the rules it
  reaches is complete for one ring span: they read OK on nothing, and BREACH only
  where held rows already breach a subset-safe reduction (`min below`, `max above`). A row without `streamcast_ts` is dropped. `live` says
  whether the follower is past its replay, for `describe` only; `replayed` says a
  replay has ended since the window started, and stays set through later drops.
  Nothing is written to disk.
- **`Rule`** is abstract: `name`, `stream`, `match` (`Match`: metric name, optional
  service, attribute equalities), `says`, `keep_firing_for`, `evidence(settings)`,
  and `holds(window, now) -> Finding`, whose `verdict` is a **`Verdict`**: `BREACH`,
  `OK` or `UNKNOWN`, with `reasons` for UNKNOWN, and `clears`, false for an OK that
  may not run a FIRING rule's clear timer. A subclass registered with
  `@register("kind")` is a `kind:` in rules files; its classmethod `check(options,
  keep_firing_for)` refuses, at load, options that do not fit the clear delay.
  **`Stale`** is BREACH when no matching row was taken within `after`, measured from
  the window's start until one arrives, else OK; never UNKNOWN. Its OK `clears` only
  once a row taken after the window's start has arrived, so a rule restored FIRING
  stays firing through an unchanged outage; and its `keep_firing_for` must be at least
  its `after`, since an OK holds for `after` past the newest row whether or not another
  arrives. **`Threshold`** reads two windows of `of` buckets,
  one ending with the bucket holding `now` and one ending at the last full bucket
  before `min(now, high)`. It is BREACH when either has `points` breach buckets (a
  bucket breaches on held rows for `min below` and `max above`, and otherwise only
  when complete); OK when the settled one has fewer than `points` breach and unknown
  buckets and `now − high <= max_lag`; otherwise UNKNOWN, naming the cause: the
  replay's seed, the series cap, a clock fault, or no row past `max_lag`. A rule
  whose ring (`of + 3 + ⌈max_lag/period⌉ + ⌈2·max_skew/period⌉`) exceeds
  `max_buckets` is refused at load. A `match` name is any OpenTelemetry instrument
  name (`streamcast_watch.otel.METRIC_NAME`).
- **`Alerter.tick(now)`** evaluates every rule and moves each between OK and
  FIRING: one ALARM on BREACH, then one OK after `keep_firing_for` of unbroken OK.
  UNKNOWN sends nothing, keeps FIRING, and restarts that timer; after
  `unknown_after` UNKNOWN evaluations in a row it sends one `[UNKNOWN]`, and the next
  BREACH or OK one `[EVALUABLE]`. At most four notices per rule wait. It
  delivers pending notices in order and beats liveness at most every `beat_every`,
  and only after a tick in which every rule was evaluated and while no
  notice has waited longer than `overdue`. The pure `liveness.due(now, *,
  evaluated, oldest_pending, last_beat, beat_every, overdue)` decides this
  cadence without reading findings or broker state. A rule's blindness is told
  by its `[UNKNOWN]` notice; if undelivered, that notice stops the beat through
  the pending-notice bound. `run()` ticks every `evaluate_every`.
- **`Alerter(announcements=)`** (a `StreamAnnouncer`) restores a stream once its
  window's replay has ended (`Window.replayed`), and only then: each rule the stream
  last announced FIRING, and not announced since by this process, becomes FIRING, and
  an ALARM this process queued for it and has not delivered is withdrawn.
  `restored(stream)` says whether that has happened. If the replay has not ended
  `restore_within` after the start, the stream's rules are evaluated anyway, in
  fallback, which is not a restore: the announcer holds what is delivered and
  publishes nothing until the replay ends, however late, and then reconciles. An
  ALARM delivered in fallback may repeat an earlier process's: that is the
  at-least-once case. It hands each delivered ALARM and OK to the announcer, which
  publishes `watch.alert.announced` (1 or 0, attribute `watch.rule`) for a restored
  stream after the delivery and every `announce_every`. A tick in which a rule waited
  sends no liveness beat.
- **`Notifier`**: `async send(notice: Notice) -> None`, raising `NotifyFailed`,
  whose message names a status and never a body. `LogNotifier` logs;
  **`aws.SnsNotifier`** publishes to an SNS topic, raising `NotifyFailed` with the
  error's class and HTTP status only. **`Liveness`**: `async beat(now) -> None`;
  `NoLiveness` does nothing; **`aws.CloudWatchLiveness`** puts `Watch/Alerter`
  `Alive = 1` (`Alerter = sortie`) and never raises. `streamcast_watch.aws` is the
  only module that imports boto3.
- **`WorkloadPublisher.run()`** reads each target in a `TargetsFile` through a
  `KubeApi` (GET only, the mounted token read per request, the mounted CA required,
  10 s and 8 MiB per response, errors by status) every `every`, cut at `cut`, and
  sends one batch through a `Sink`: `watch.target.serving`,
  `k8s.service.endpoint.count`, `k8s.container.restart.count`, and `watch.heartbeat`
  only when every target was read. A batch the sink refuses (`SendFailed`) is
  dropped and logged once while it fails the same way.

