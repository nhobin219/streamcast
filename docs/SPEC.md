# Stream multicasting

What the system is, why each piece is the shape it is, and what must stay true.
[`API.md`](API.md) says what you can call.

Numbers marked *measured* were taken on the machine this was developed on with
`just bench`; they move with hardware and are there for their ratios.

---

## 1. Architecture

**A log-backed pub/sub broker.** One process owns the log and the fan-out;
publishers and subscribers are both its clients. A publisher is the server's
own feed handler calling `StreamHandle.send`, or `streamcast.publish` from another
machine — either way the server is litelink's single writer, which is what
makes the offsets one sequence.

The common shape is one process holding the upstream subscription. Everything
else on the box reads from it.

**Any websocket feed.** Nothing in this section is specific to market data —
that is only the case it was built against, and the one the examples use. A
feed is a websocket that sends messages; a message is a row.

```
upstream ws feed
      │  ONE connection
      ▼
┌─────────────────────────────────────────┐
│ server process                          │
│                                         │
│   StreamHandle.send(message)                  │
│       │                                 │
│       ├─► litelink.append   durable     │   ← before anyone sees it
│       │                                 │
│       └─► queue per subscriber          │   ← one insert each, never awaited
│             │                           │
│             ├─► pump ──► subscriber A   │
│             ├─► pump ──► subscriber B   │
│             └─► pump ──► subscriber C   │
│                                         │
│   its lifespan also starts, per stream: │
│     maintainer  (5 subprocesses)  §5    │   ← nothing seals without it
│     litestream  (sidecar)               │   ← only with replicate=True, if the log ships its WAL
└─────────────────────────────────────────┘
```

Three problems, one shape:

**Subscription limits.** Websocket APIs cap connections per account, per IP,
or both — exchanges are the case this was built against, but it is not special
to them. Six consumers on a VM is six connections; one server is one.

**Divergence.** Six connections can be served six subtly different streams —
different reconnect points, different dropped frames, a rebalance that reaches
one and not another. One connection cannot, and every subscriber here receives
the *same bytes* from the *same* `encode` call.

**Recovery.** A consumer that stops has, without a log, no way back to what it
missed. With one, it has an offset.

### Scope

The canonical application in [`API.md`](API.md#dynamic-management) places data WebSockets
and HTTP control in one FastAPI application. One top-level ASGI lifespan
owns its registry, durable intent, stream generations and maintenance
children. Local ownership locks exclude a second managed writer; they do
not replace deployment fencing of another host or writers outside this runtime. The host
injects authentication and storage profiles. An optional creation grant binds
the authenticated principal to the requested profile under the mutation lock,
before a new managed record is written; updates retain immutable storage.
Child reconciliation restarts
only changed groups, leaving neighbor stream objects and connections in place.
Only a stream's WAL-replication sidecar group gates its writes; maintainers
contribute readiness telemetry alone. Dedication belongs to `StreamSpec.maintenance`,
with null cadence overrides inherited from host defaults. A maintenance-only
edit retains a serving generation and its writer and connections; stopped or
retired edits touch only the registry record. New dedications require admission
under `max_dedicated`; replay and existing dedication are never evicted by a
lower host cap. Default maintenance is omitted from serialized definitions.
Non-default definitions require 0.28 readers; the 0.27.1 reader rejects them.

In: fan-out, ordering, offsets, replay, per-subscriber backpressure isolation,
and the recovery that rests on them — a consumer's cursor, and reading the
published tables when a consumer has fallen past what the server will replay.
Reading a stream's whole history from another machine (`StreamHandle.snapshot`) is
in too, because catch-up is built on it.

Out: broker-side consumer acknowledgements and consumer groups, topic hierarchies and
wildcard subscriptions, authentication, and transport security. Publisher
acknowledgements and the transactional outbox/inbox are described in §6b–6c. Wildcards
are out for a reason worth stating, since "broker" invites them: a subscriber resumes by
offset and an offset belongs to one log, so a subscription spanning streams would need a
cursor per stream rather than the single integer §3 rests on. The last two belong to
whatever owns the socket — the ASGI server running the broker application, and the host
application it is mounted in — and are passed through rather than reimplemented
([`SECURITY.md`](../SECURITY.md)).

---

## 2. The wire

**Every frame is a WebSocket text frame of JSON.** The greeting, then
`[offset, ts, msg]` per message:

```
{"streamcast":4,"stream":"trades","end_offset":1861,"replay":[1200,1861],
 "metadata":"s3://market-data/prod/trades/trades.metadata.json",
 "metadata_hint":"s3://market-data/prod/trades/trades.metadata/version-hint.text",
 "stream_id":"5f0c…","durable":true}
[1861,1790038800124001,{"event_ts":1790038800123456,"price":85565.0,"amount":0.015,"side":0}]
```

**The frame's parts are different kinds of thing.** The offset and the stamp
are the server's framing; `msg` is the publisher's row, untouched — no offset
key, no timestamp key, no injected metadata, so a subscriber can log it,
forward it or append it to another stream whole (§6, where a row carrying
`streamcast_ts` as a key would be refused by the next server).

- **`offset`** is the log's `litelink_offset`, or `null` on a stream with no
  log.
- **`ts`** is `streamcast_ts`: when the server took the row, in UTC
  microseconds — the value the log stored, so a replay sends exactly what the
  live frame did (invariant 10). A stream with no log sends its send time.
  It is `null` only for a row of a log created before the column existed,
  live and replayed alike. A microsecond epoch (about 1.8e15) is well inside
  the integers a JavaScript number holds exactly.

Positional, not keys in the object. A subscriber consumes them positionally
either way — `offset, ts, msg = await sub.recv()` in Python,
`const [offset, ts, msg] = JSON.parse(frame)` in JS — so a key would be a name
in the contract that nothing reads, and injecting one would mean `msg` is not
quite the row that was published. The server's fields come first, the row
last.

There is no binary header, no length prefix and no payload kind. A message is
a row of a typed table (§5), and a row is a JSON object — there is nothing for
a header to describe. What text buys:

```
wscat ws://localhost:8765/trades?offset=0
```

A working subscriber with no client library at all, printing rows a human can
read. A consumer in another language needs a JSON parser, and, for a stream
with binary columns, the few decoding rules in "Reading a row in another
language" below. Nothing else.

**msgspec, not `json`.** Serialisation is on the hot path in both directions —
every publish encodes a row, every replayed row re-encodes one — which is what
earns a compiled dependency. Measured on a six-column trade row: **0.285 us
against 5.815 us** to encode (20.4x) and 0.386 against 4.989 to decode (12.9x).
At stdlib speed the encode would cost more than the Parquet read it rides on.
The ratio narrows as one large string column comes to dominate a frame.

**Key order comes from the log's schema, not from the caller's dict.** A live
row arrives in whatever order the publisher built it; a replayed row arrives
from Arrow in the order the scan projected. Both resolve to the declared
columns, so a replayed frame is byte-identical to the live one it repeats —
which is I6 across the one boundary where it could break, and what stops two
subscribers holding the same offset from holding different bytes.

A nullable column the caller omits becomes JSON `null`, because that is exactly
what the table stores for it and therefore exactly what a replay will send.

**`offset` is `null` on a stream with no log.** Such a stream assigns nothing,
and a per-process counter would hand a subscriber an integer that looks exactly
like a resume cursor and is not one — right until the server restarts and the
same integers mean different messages. `null` cannot be mistaken for a cursor;
arithmetic on it fails where `7 + 1` quietly succeeds.

### A subscribe is a URL

```
ws://localhost:8765/trades?offset=1200
      └── stream ──┘ └── resume ──┘
```

There is no application handshake in front of the data. The stream is the path
and the resume point is the query, so subscribing is the WebSocket open. The
price is that a refusal has to be a close code rather than a reply; the return
is the `wscat` line above.

### The greeting

It exists so that "the connection opened" means something on a stream that is
silent, which for market data outside a session is most of them. A subscriber
that receives it knows the server understood its offset, knows whether the
offsets it is about to see survive a restart, and knows what is about to be
replayed before any of it arrives.

`connect` awaits it before returning, so entering the `async with` block MEANS
the server accepted the subscribe. The alternative surfaces a refused offset as
a failure of whatever `recv` the application happened to reach first, which on a
quiet stream is minutes later and somewhere else.

**It names where the history is read.** `metadata_hint` is the URI of the
hint naming the stream's current metadata (§5), `metadata` a plain copy of it
for clients from before the hint, and `stream_id` the id that metadata
records; both are null on a
stream with no log. They are all a reader on another machine needs, with its
own credentials, to read every log the stream has had — which is what
`catch_up` and `StreamHandle.snapshot` start from. The id is checked against the
file, because a `file://` path can exist on two machines for two different
streams. Credentials are never sent.

### Reading a row in another language

**Everything a client needs to read a row is in the greeting's `schema`**: the
stream's columns as JSON Schema, in the spellings of §5 ("Binary and nested
columns"). JSON carries every value directly except binary, which has no JSON
form and travels as text. So a client in any language reads a row like this:

1. **Keep the greeting's `schema`.** It is the first frame. `null` means the
   stream has no log and declares no columns: its rows are plain JSON, with
   nothing to decode.
2. **For each data frame**, parse it as JSON into `[offset, ts, msg]`. Then **walk
   `msg` against `schema`**, one property at a time, recursing into nested
   values:

   | property schema | the value in `msg` | read it as |
   |---|---|---|
   | `type` is a list with `"null"`, e.g. `["string", "null"]` | `null`, or a value of the other type | null, or the rest of this table for the other type |
   | `"string"` with `"contentEncoding": "base16"` | hex text | bytes. RFC 4648 base16: two characters per byte. The server writes lowercase; accept either case |
   | `"string"` with `"contentEncoding": "base64"` | base64 text | bytes. RFC 4648 base64: the standard alphabet, padded |
   | … plus `"format": "bytesN"` | as above | exactly N bytes |
   | `"object"` with `properties` (a struct) | a JSON object | each named field, by its own schema. `additionalProperties: false`: no other keys |
   | `"object"` with `additionalProperties: {…}` (a map) | a JSON object | every value by that one schema. Keys are strings |
   | `"array"` with `items` | a JSON array | every element by `items` |
   | `"integer"`, `"format": "int32"` or `"int64"` | a JSON number | an integer. **An int64 can exceed 2⁵³**, e.g. a nanosecond timestamp, and a parser that reads every number as a double (JavaScript's `JSON.parse`) rounds it. Use one that keeps 64-bit integers if the column needs them |
   | `"number"`, `"format": "float"` or `"double"` | a JSON number | a float. Always finite: a stream with a log refuses NaN and ±inf, so it never sends one |
   | `"boolean"`, `"string"` | as is | as is |
   | anything this table doesn't list | as is | leave it as it arrived: a newer server may spell something this client doesn't know, and one unfamiliar column is no reason to drop a row |

3. **The offset is the frame's first element**, an integer, or `null` on a
   stream with no log (above), and **`ts` the second**, an integer, or `null`
   for a row of a log that predates it. Keys arrive in `schema`'s property order.
   Nothing depends on that, but it makes frames diffable.

**Writing is the same rules in reverse.** A remote publisher sends a binary
value as text in its column's encoding, and a map as a JSON object, never a
list of pairs. A `where=` value for a binary column is text in its encoding
too: `where={"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"}`.

A JavaScript reader, as a sketch:

```js
const hex = (s) => Uint8Array.from(s.match(/../g) ?? [], (b) => parseInt(b, 16));
const b64 = (s) => Uint8Array.from(atob(s), (c) => c.charCodeAt(0));

function read(schema, value) {
  if (value === null || schema == null) return value;
  const type = Array.isArray(schema.type) ? schema.type.find((t) => t !== "null") : schema.type;
  if (type === "string" && schema.contentEncoding === "base16") return hex(value);
  if (type === "string" && schema.contentEncoding === "base64") return b64(value);
  if (type === "array") return value.map((v) => read(schema.items, v));
  if (type === "object" && schema.properties)
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, read(schema.properties[k], v)]));
  if (type === "object" && schema.additionalProperties)
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, read(schema.additionalProperties, v)]));
  return value;
}

// the greeting, the first message: const schema = JSON.parse(event.data).schema;
// each message after it:            const [offset, ts, msg] = JSON.parse(event.data);
//                                   const row = read(schema, msg);
```

The Python client does exactly this: `Subscription.recv` compiles `_codec`
from the greeting's `schema` once, and decodes each frame, so a consumer gets
`bytes` from the socket just as it does from catch-up. `tests/test_node.py`
runs this reader, verbatim, in Node's built-in `WebSocket` — the API every
browser exposes — against a real server, in CI.

**Why text frames.** The payload is JSON, and a text frame is what a
browser's `WebSocket` hands straight to `JSON.parse`, what devtools display,
and what JSON feeds of this kind send; binary frames are for binary formats.
It costs nothing on the server: `StreamHandle.send` encodes a frame ONCE as UTF-8
bytes, every subscriber shares them, and `websockets` sends them as a text
frame without re-encoding (`send(frame, text=True)`). The ASGI transport has
to hand ASGI a `str`, so it decodes once per subscriber, ~50 ns. A receiver
validates UTF-8 on a text frame — ~50 ns on a typical 87-byte frame, against
~590 ns for msgspec to parse it.

### Control frames

A subscriber can ask to be sent **control frames**: JSON objects, in order
with the rows on the one data connection, that say something about the
subscription rather than carry a row. It asks by offering the WebSocket
subprotocol `streamcast.control.1` (`Sec-WebSocket-Protocol`). The broker
selects it only on a subscribe — a publisher is sent nothing after its
greeting — and only when it was offered; a connection that does not select
it is sent exactly what it always was, greeting included.

```
{"streamcast":4,"stream":"trades","end_offset":1861,"replay":[1200,1861],…,"control":["replay_end"]}
[1200,1790038800120001,{"event_ts":1790038800119456,"price":85561.0,"amount":0.2,"side":1}]
…
[1860,1790038800123999,{"event_ts":1790038800123401,"price":85565.0,"amount":0.01,"side":0}]
{"control":"replay_end","end_offset":1861}
[1861,1790038800124001,{"event_ts":1790038800123456,"price":85565.0,"amount":0.015,"side":0}]
```

**How a reader tells them apart.** The first frame is the greeting, an
object with `"streamcast"`. After it, an **array** is a row,
`[offset, ts, msg]`, and an **object** is a control frame: it always has a
string `"control"` naming its kind, and its other keys are that kind's
fields. One `Array.isArray` in any language. These are application frames,
not RFC 6455's control frames (close, ping, pong).

**The greeting lists the kinds this broker sends**, as `"control"`, on a
connection that selected the token and on no other. **A reader skips a
control frame whose kind it does not know**, which is what lets a later
broker add a kind under the same token: adding one is a value of `"control"`
here, an entry in the greeting's list, and an entry in the clients' table.
The Python client also skips a kind it knows and its caller did not ask
for. A kind goes to every selected connection unrequested only if its rate
is bounded by the stream's own events — once per connection, or once per
publish; a kind with a timer of its own would need a selection per
subscription, which this convention does not have.

**One token for the whole convention, not one per kind**, because RFC 6455
§4.2.2 lets a server select at most one subprotocol per connection: a token
per feature could never be combined with a second. The `.1` is the
convention's revision. It changes only if an existing kind's meaning changes
or a kind needs the client to act on the wire; a client that knows `.2`
offers `streamcast.control.2, streamcast.control.1` and the broker selects
the highest it knows.

#### `replay_end`

```
{"control":"replay_end","end_offset":1861}
```

Sent **exactly once** per selected subscribe: after the greeting, after the
last replayed row whether or not any row matched `where=`, and before the
first live row — and before a 4429 close, since the replay did finish. On a
live-only subscribe, or one whose replay is empty, it follows the greeting
directly.

**It means: this subscription will receive no row below `end_offset` that it
has not already received.** `end_offset` is the greeting's `end_offset`, the
frontier read at the I2 join (§3), and `null` on a stream with no log. It is
not a row count and not the last offset sent: a restore fence or a filter can
leave the last replayed row far below it, and the greeting's `replay` window
cannot say how many rows the replay will hold. Without the mark a filtered
subscriber cannot tell "the replay is over" from "a matching row is still
being read"; with it, it can, in order with the rows.

**A connection that ends before the mark never sent it**, so its absence
means "not known to be complete" — after a 4416 mid-replay, a disconnect or
a shutdown alike. The mark is per connection and never assumed: a reconnect
gets a new frontier and a new mark. It moves neither the Python client's
`Subscription.offset` nor its cursor, which stay the last row handed over.

**Against a broker from before the convention.** It ignores the offer and
selects nothing. The Python client then opens as before, with
`Subscription.control_kinds` empty and no control frame. **A browser's
`WebSocket` does not:** the WHATWG standard fails a connection that requested
protocols and was answered with none, so it closes with 1006, before
`open`, with no reason — what a network error looks like. **A reader whose
connection fails like that against an older broker reconnects once without
the subprotocol, and treats that broker as sending no control frames for
that connection.** A page served by its own broker never meets this. The
sketch acts on whichever of `error` and `close` comes first before `open`,
once: a browser fires both, and Node 22's `WebSocket` fires only the
`error`. A connection cannot close before it opens for any reason but a
failed handshake, so an unreachable broker is retried once too, and fails
the same way. `tests/test_node.py` runs the sketch verbatim in Node's
`WebSocket`, against a new broker and an old one:

```js
const CONTROL = "streamcast.control.1";
const KINDS = ["replay_end"]; // the kinds this reader knows; others are skipped

function subscribe(url, { onGreeting, onRow, onControl }) {
  const open = (protocols) => {
    const ws = new WebSocket(url, protocols);
    let opened = false;
    let retried = false;
    let greeting;
    const fallBack = () => {
      // An older broker selects nothing, and the browser fails the handshake.
      if (!opened && !retried && protocols.length > 0) {
        retried = true;
        open([]);
      }
    };
    ws.onopen = () => (opened = true);
    ws.onerror = fallBack; // Node 22 reports only this
    ws.onclose = fallBack; // a browser follows it with a close, 1006
    ws.onmessage = (event) => {
      const data = JSON.parse(event.data);
      if (greeting === undefined) {
        greeting = data;
        onGreeting(data, ws.protocol === CONTROL ? data.control ?? [] : []);
      } else if (Array.isArray(data)) {
        onRow(data); // [offset, ts, msg]
      } else if (KINDS.includes(data.control)) {
        onControl(data); // {"control": "replay_end", "end_offset": N}
      }
    };
  };
  open([CONTROL]);
}
```

**A proxy between the two** changes this only if it rewrites the header. One
that strips the request's offer looks like an older broker. One that strips
only the response's selection leaves the broker sending control frames to a
client that saw none selected: the Python client raises `ProtocolError` at
the first one, and a browser fails the handshake.

### Refusals

A close frame gives the reason 123 bytes, which is not a sentence. So a refusal
travels as compact JSON and the sentence is built at the subscriber:

```
4416  {"error":"not_replayable","why":"evicted","offset":100,"earliest":5000}
      ↓
      offset 100 is below 5000, the earliest offset this stream's log still
      serves. Reconnect with catch_up=True to read the rows between from
      the published tables if they still hold them — it will say so if not —
      or with offset=streamcast.EARLIEST to take what is left.
```

The English has exactly one home (`_errors._WHY`) and can be reworded without a
protocol change. `refusal()` trims by dropping whole fields from the end, so a
server serving three hundred streams still sends a valid 4404 — the list goes,
the code stays.

**The close CODE is what the client dispatches on; the reason only fills in the
numbers.** A reason can be trimmed or rewritten by an intermediary, and a
refusal that lost its detail is still a refusal — reporting it as a clean end
would turn a rejected subscribe into an empty stream.

| code | meaning | becomes |
|---|---|---|
| 4400 | the path or query will not parse | `ProtocolError` |
| 4404 | nothing served there | `StreamNotFound` |
| 4409 | another connection claimed this exactly-once publisher id (§6b) | `Superseded` |
| 4410 | the stream is retired and takes no rows (to a publisher) | `StreamRetired` |
| 4412 | the stream does not take exactly-once publishers, `why` (§6b) | `ExactlyOnceUnavailable` |
| 4416 | that offset cannot be served | `NotReplayable` |
| 4429 | you fell too far behind | `TooSlow` |
| 1000/1001 | the server finished on purpose | ends the iteration |

---

## 3. Ordering, and the subscribe partition

Two atomicity claims, both load-bearing, both invisible when broken.

### I1 — commits are queued, made and delivered in one order

A durable row is committed off the event loop, on a writer thread of the
stream's own, and delivered back on the loop in commit order. Two concurrent
senders cannot produce a subscriber that sees offset 8 before offset 7:

```python
# on the loop — _commit: no await
check(stored_row)                        # what append checks, before queueing
writer.submit(Job(rows, stored, now, done))   # FIFO: queue order is call order

# on the stream's writer thread
offsets = log.extend(rows)               # one transaction; durable on return
loop.call_soon_threadsafe(deliver, jobs, offsets)   # FIFO: commit order

# on the loop — _deliver: no await
self._end_offset = offsets[-1] + 1       # the frontier, then …
self._fan_out(encode(offset, ts, row))   # … put_nowait per subscriber
```

Both loop-side steps contain no `await`, and `tests/test_invariants.py` reads
the AST to keep it so: checking and queueing are one step, so rows are queued
in the order `send` was called; one thread commits them first in, first out;
and `call_soon_threadsafe` runs one thread's callbacks in the order it
scheduled them, so `_deliver` sees commits in commit order and advances the
frontier and fans out in one step. A pipelined publisher connection queues
each frame through the same step (`_submit`) as it reads it, so its rows are
queued in the order its frames arrived. A stream with no log has nothing to commit
and does the delivery inside `send`.

**Why the commit is off the loop.** Every stream a broker serves shares one
event loop. A commit on it — a SQLite transaction and fsync at
`synchronous=FULL`, ~2 ms — stalled every other stream for its length, and a
publisher sending in a loop never yielded at all: measured, a broker's event
loop did not run for the whole 3 s of a flat-out publisher. On the writer
thread SQLite releases the GIL while it waits on the disk, so streams commit in
parallel and the loop stays responsive.

**Sends that queue behind a commit share the next one, by default.** Under
concurrent publishers, sends that queued while a commit was in flight share the
next transaction, each one's rows still adjacent and in queue order, every row
still durable before its send returns and before any subscriber sees it.
Measured 4,232 rows/s from 8 concurrent publishers against ~1,300 one commit
at a time. A lone publisher never waits for a group to form: groups are only
what queued anyway. What it gives up is that a commit's failure — the disk,
SQLite itself — fails every send in the group, which would fail the next send
regardless. A stream created with `group_commit=False` commits each `send` and
each `send_many` in a transaction of its own. The greeting's `group_commit`
says which guarantee a stream makes. Rows are checked on the
loop before they are queued, so one bad row is refused alone rather than
failing a group.

**On a stream with no log, a publish loop that never awaits starves every
subscriber.** `for … : await stream.send(…)` over a list in memory runs to
completion before any pump gets the loop back, so every subscriber sees the run
arrive at once — and a run longer than `max_backlog` drops all of them. A real
publisher awaits its upstream between messages and never meets this; a backfill
from memory uses `send_many`, or yields.

### I2 — attaching reads the frontier with nothing in between

```python
self._subscribers.add(subscriber)     # from here on, nothing is missed
frontier = self._end_offset           # below here, everything is durable
```

Every offset below `frontier` is already committed to the log — because `send`
appends *before* it bumps the counter, and I1 says nothing can observe the
between-state. Every offset from `frontier` up is already in this subscriber's
queue, because it joined the set first.

**The two sets partition the stream exactly.** Nothing is in both; nothing is in
neither. This prevents a gap or duplicate at the replay/live join while publishers
are running. It does not make application processing across reconnects exactly-once;
that needs the transaction in §6c.

```
       replayed from the log          live, from this subscriber's queue
   ├───────────────────────────────┤├──────────────────────────────────►
requested                      frontier
```

**The `replay_end` mark (§2) sits on this line.** `serve_subscriber` encodes
it from the same `frontier` local the greeting and the replay range use, and
hands it to the subscriber's pump, which sends it between the loop that sends
the replay and the loop that drains the live queue. After the greeting the
pump is the connection's only writer, so program order in one task, then
TCP, orders it after every replayed row and before every live one: a row
published mid-replay waits in the queue behind it. It never enters the
queue, so it takes no `max_backlog` slot, and the overflow sentinel is read
only by the live loop, so an overflow during the replay is told after the
mark. No statement goes between the join and the frontier read for it.
`tests/test_invariants.py` checks where the send sits, and
`tests/test_replay_end.py` forces a publish into a held replay page.

Both invariants are checked out of the AST by `tests/test_invariants.py`,
because both compile fine when broken and fail only under a race nobody will
reproduce on purpose.

### I3 — durable before delivered

A message a subscriber has seen is always a message the log holds; never the
other way round. A server that dies between the two has published nothing it
cannot replay, which is what makes recovery a replay rather than a
reconciliation.

This is `send`'s statement order and nothing else. An implementation that
broadcast first and appended after would be faster and would make every
`TooSlow` recovery a guess.

---

## 4. Backpressure

**The obvious broadcast is the bug.** `for s in subscribers: await s.send(frame)`
makes the slowest consumer the rate of the whole stream, because every other
subscriber's frame is queued behind an `await` on a TCP window that is not
opening. No amount of tuning fixes it; the broadcast must not await a consumer
at all.

So: one `asyncio.Queue` and one task per subscriber, and `offer` is synchronous,
never blocks, never raises.

The pump yields every 64 frames across replay and live delivery. Awaiting a
writable transport's send need not suspend: without this checkpoint, a ready
subscriber can drain its whole backlog before another connection or publisher
acknowledgement gets a turn. The checkpoint belongs in the pump, so broadcast
and the subscribe partition remain atomic.

*Measured*: 500 sends of 64 KB with a subscriber that had stopped reading, under
2 s total — the stalled socket is not on the publish path at all.

### What a full queue means

There is no free answer, and the one taken is to **drop the subscriber**.

| | leaves | |
|---|---|---|
| drop oldest | a hole in the middle, unmarked | offsets still increase across it, so nothing can see it |
| grow unbounded | the server's memory set by its worst consumer | the OOM this design exists to avoid |
| **drop the subscriber** | **a contiguous prefix** | reconnect at `last + 1` and the log fills the gap |

Only the third is compatible with "every client receives the same data", which
is §1's second problem. With a log it is not even data loss; without one it is,
said out loud with a 4429 rather than discovered later.

The sentinel travels **in** the queue rather than beside it, in a slot reserved
by making the queue `max_backlog + 1` deep. A flag would only be read between
`queue.get()` and `connection.send()`, where the pump is not; and evicting a
message to make room for the sentinel punches exactly the hole the whole policy
is avoiding.

### Sizing

`max_backlog` is counted in **messages**, not bytes, because that is what the
queue holds — a pointer to a frame every subscriber shares. The frame is encoded
once (*measured*: 0.285 us for a six-column row with msgspec, independent of
subscriber count) and the per subscriber cost is the insert.

**`max_backlog` and `max_replay` are sized against each other**, not
independently. A replay streams while live messages queue behind it, so a
subscriber that takes longer to catch up than `max_backlog` messages of live
traffic is dropped the moment it arrives, having done all the work.

*Measured* (§5): a replay runs at ~390,000 rows/s warm, so `max_replay` of
100,000 is **~0.27 s**, and a feed above **~30,000 messages/s** would put 8,192
messages in the queue while it ran. The first replay in a process also pays
~0.6 s of cold cost — extension loading and Iceberg metadata — which drops that
threshold to ~13,000 messages/s for that one subscriber. `just bench-replay`
prints both, and the arithmetic, for your own shape and hardware.

**Those figures are for narrow rows, which a replay reads in one page.** Wide
rows are read in pages of `REPLAY_PAGE_BYTES` (§5, "The replay"), and DuckDB
decodes a whole Parquet row group for each page that reaches into it, so
their replay is much slower per row. *Measured* on one machine, where
`bench-replay` ran the narrow row at ~134,000 rows/s warm: 100,000 rows of
~1 KB in ~1.8 s (~55,000 rows/s) and of ~8 KB in ~5.9 s (~17,000 rows/s).
A feed above ~4,500 or ~1,400 messages/s respectively fills the default 8,192
messages before such a replay ends, and the subscriber is dropped with
`TooSlow` having done all the work. Size `max_backlog` for the widest rows a
stream carries.

Every number here comes from `benchmarks/replay.py`. Raise one of the two
settings and check the other.

### The inbound side: `max_inbound`

A slow consumer is dropped; a slow DISK cannot be. Every publisher on a stream
feeds one writer thread, and if commits fall behind what arrives, rows queue
in memory — with nothing bounding them, until the broker is out of it.
`StreamHandle(max_inbound=)` (65,536 rows by default) bounds that queue per stream, across
all its publishers, and at the bound a sender **waits** rather than being
refused: a local `send` waits for room, and a publisher connection's reader
stops reading its socket, so TCP holds the remote publisher back and its
`submit` waits on its window. The check and the queueing are adjacent
statements with no `await` between them — `tests/test_invariants.py` holds
them so — or two senders could take the same room. A batch larger than the
bound is let in when the queue is empty, so it waits rather than deadlocks.

Per connection the bound is `StreamHandle(max_in_flight=)`, 64 frames: the replies
one publisher may be owed. Each frame is at most `transport_max_bytes`, so
a connection's share of memory is bounded too, and `max_inbound` caps what
any number of connections add up to.

Per stream, a frame is at most `StreamHandle(max_message_bytes=)`, 1 MiB by
default, under one `transport_max_bytes` for every stream. One server often carries small rows
beside large ones. A single limit has to fit the largest, and then every
stream takes frames that large. A frame over its stream's limit closes the
connection with 1009, as one over `transport_max_bytes` is closed, with a
reason naming both sizes. Below the transport's limit, the frames before it
are answered first. The ASGI server allocates a frame before the application
sees it, so its own limit (uvicorn's `ws_max_size`) is set to
`transport_max_bytes` as well.

The broker's bounds are `BrokerConfig`'s fields, not the `StreamHandle`'s: they are the
serving process's settings, and change with a restart rather than with the stream. Each
is one int for every stream or a map naming every stream served, checked in full before
any stream is set. `max_in_flight` is still a per-connection window: the mapping chooses
it for connections to each stream, while `max_inbound` is shared across the stream's
publishers.

### What bounds memory, at each end

These are queue and read budgets, not a process memory limit. Rows vary in width,
connections add their own queues, and an oversized inbound batch is admitted alone:

| where | what | bound | at the bound |
|---|---|---|---|
| broker | a subscriber's outbound queue | `StreamHandle(max_backlog=)`, 8,192 frames | the subscriber is dropped (`TooSlow`) |
| broker | a stream's rows queued for commit | `StreamHandle(max_inbound=)`, 65,536 rows | sends wait; publishers are held at the socket |
| broker | replies owed one publisher connection | `StreamHandle(max_in_flight=)`, 64 frames | the connection stops being read |
| both | a connection's received frames | `max_queue` (16) × the frame limit (`transport_max_bytes` at the broker, `max_size` at a client) | the connection stops being read |
| broker | one publish frame | `StreamHandle(max_message_bytes=)` per stream, 1 MiB | the connection is closed, 1009 |
| broker | a replay | a page of at most `REPLAY_PAGE_BYTES` (16 MiB of Arrow, or one row wider) per scan, cut by each row's own bytes, made into dicts 4,096 rows at a time, into the bounded subscriber queue — plus DuckDB's decode and the buffer's unsealed tail, below | the next page is read after this one |
| client | a publisher's unanswered sends | `publish(max_in_flight=)`, 64 frames | `submit` waits |
| client | a catch-up | `page_bytes` (64 MiB of Arrow) and optional `page_rows` per query | the next page is read after this one |
| client | a `recv_many` batch, and the read it leaves waiting | `limit` rows, plus one during a catch-up | — |
| client | a snapshot's rows from the broker | `max_tail`, 1,000,000 rows | the snapshot is refused |
| client | a live view's unpublished rows | `max_tail`, 1,000,000 rows | the view stops; its next query raises |

A replay's page is not all a replay costs. DuckDB decodes a whole Parquet row
group (64 MiB of Arrow by litelink's default) for each page that reaches into
it, once per DuckDB thread, and keeps what it read in its memory cache;
`Storage(duckdb=DuckDBPolicy(...))` bounds both. And a scan that reaches the
buffer registers litelink's whole unsealed tail, from the staging boundary up,
and filters it by offset. That tail is cached per handle and shared by every
query on it, not paid per replay or per subscriber, and it is bounded by the
seal threshold only while a maintainer keeps sealing.

The cleaner fixes the published prefix at the start of each pass. Every
delete asks litelink to verify publication and can only narrow that range.
A stop between steps leaves a prefix removed and its staging proof intact.
Staging eviction follows the buffer deletion and stops at the prefix it
cleared, so a publication during a pass keeps its proof for the next one.
The cleaner limits how long it paces deletes before finishing the prefix in
one call. See [API.md](API.md#maintain) for the pacing and reclaim policy.

### A subscriber that walks away

A disconnect is noticed by `send` raising — but only if there is something to
send. On a quiet stream the pump is parked in `queue.get()` and nothing wakes
it: the task lives for ever and the `Subscriber` stays in the fan-out set.

So the pump races the connection's own closed future. Two tasks per
*subscriber*, created once at attach — not two per message, which is what racing
inside the pump's loop would have cost.

This was a real defect, found by the first end-to-end test. It leaks one task
and one set entry per disconnect and is invisible until the box runs out of
something.

---

## 5. The durable tier

**The schema is the caller's, per stream.** The log is an ordinary litelink
table with whatever shape the application gave it, which is litelink's own model — *"the library owns exactly one column,
`litelink_offset`; everything else is the caller's schema"* — and the whole
reason to put litelink underneath this rather than an append-only file.

```python
SCHEMA = pa.schema([
    pa.field("event_ts", pa.int64(), nullable=False),
    pa.field("price", pa.float64()),
    pa.field("amount", pa.float64()),
    pa.field("side", pa.int64()),
])
log = litelink.new("data", "trades", schema=SCHEMA, sort_by=("event_ts",))
await stream.send({"event_ts": …, "price": …, "amount": …, "side": …})
```

### Why a typed table, not the frame whole

The alternative shape is a fixed three-column schema — a receive timestamp, a
kind, and the upstream frame verbatim in a string column. litelink's own
websocket example rules it out in as many words: *"Every field the feed sends
that is worth a column. §7 prunes on Iceberg statistics, so a query for one
minute of trades never reads the rest — **which is the reason to declare a
schema rather than store the frame whole**."*

A blob column gives up every property the table exists for:

| | with a blob column | with real columns |
|---|---|---|
| **pruning** | nothing to prune on; a one-minute query reads every byte in range | statistics per column (§7) |
| **compression** | JSON text, poorly | float64 against its neighbours |
| **the published table** | one string per row; parse JSON in SQL to ask anything | a table any Iceberg engine reads |
| **the replay** | strings out of Arrow, re-encoded per row | columns, already typed |
| **the subscriber** | a blob to parse, once per consumer | the row, parsed once at the publisher |

`send` takes a row and the caller fills it, so there is no column the library
would have to invent a value for.

**The consequence is that a frame which is not a row has nowhere to go.**
Subscription acks, heartbeats and reconnect notices are dropped by the feed
handler. That is the same division of labour a kdb tickerplant has — the feed
handler parses, the plant stores typed rows — and it forces the decision to be
made once, by the publisher, instead of independently by every consumer.

### The system columns

**`_log.SYSTEM` defines them, as JSON Schema, in one place.** It is what a new
log is created with, which names a declaration may not use, which columns the
wire and the greeting leave out, and whether a log is current enough that
`StreamHandle.migrate` leaves it alone. Each log's entry in `metadata.json` records
its `system_schema` beside its user `schema`, because the two differ between
logs: one from before a system column existed lacks it.

**A system column's type never changes**, for the same reason a user column's
does not: the logs are read together with `UNION ALL BY NAME`. One that needs
a different type is a new name beside the old, `streamcast_ts_v2`. A test pins
every existing entry.

Today there is one, `streamcast_ts`: int64 microseconds since the epoch,
stamped by the server at append, beside the application's columns and
litelink's `litelink_offset`. It answers "when did this server have it", which no
application column carries — a row's own timestamps are the publisher's — and
`streamcast_ts - event_ts` is feed latency per row, over the whole history.

It is owned on exactly the terms litelink owns its offset:

* **On the wire as framing, never as a key.** It is element 1 of every frame
  (§2), beside the row as the offset is. `_log.columns` leaves it out of the
  row, and that tuple fixes the key order of every frame, live and replayed —
  so `msg` stays exactly the publisher's row, and invariant 10 holds with the
  stamp read back from the log on replay.
* **Never in the greeting's `schema`**, which is filtered by the same rule.
  Each log's `system_schema` in the metadata file names it instead.
* **The server's to fill.** A row that carries it is refused rather than
  overwritten, and a declaration that names it is refused at `StreamHandle.open`.

**This is not owning the shape, and the line is worth drawing precisely.** The
design this section argues against owned the ROW — a fixed schema with the
frame stored whole — and so gave up pruning, compression and a readable
published table. One scalar beside the application's own columns gives up none of
those: every declared column is still a real column.

The rest is decided, not incidental:

* **One value per send.** Rows in a `send_many` share a stamp. Group commit may
  combine several sends, each retaining the stamp assigned when it was queued.
* **Wall clock**, because a stored time has to mean something on another
  machine. A clock step on the server shows in it; it is monotonic in offset
  only while the server's clock is.
* **An int64 epoch, in microseconds.** That is how litelink stores every
  timestamp — the same value in the table, in a JSON frame and in a
  subtraction, with no conversion between them — and microseconds is the unit
  `event_ts` already uses.
* **Per log, not per server.** A log created before the column existed opens
  unchanged and is never stamped — adding a column is not a side effect an
  `open` should have (litelink#29). A handle passed as `StreamHandle(log=)` is
  stamped only if its own schema has the column. The metadata file's
  `system_schema` says which.

### The counter

`StreamHandle.end_offset` is read from the log **once**, at construction, and maintained by
`send` thereafter — `append` returns the offset it assigned, so asking the log per
message would be a round trip for a number the previous call already returned. It stays
consistent provided this broker is the log's only writer; litelink does not enforce that
across hosts (§8b).

A server restarted against an existing log continues its offsets. It must: a
restart that reset them would hand the same integers to different data, and
every consumer cursor in the system would silently point somewhere else.

### The replay

```python
for each plan of offsets and row widths:    # _log._plan
  for each page [low, top) cut from it:     # _log._paged
    reader = await asyncio.to_thread(log.scan, columns=…, where=…, start_offset=low, end_offset=top)
    while (batch := await asyncio.to_thread(_next_batch, reader)) is not None:
        ...                                 # 4,096 rows of dicts at a time
```

**Every blocking call is in a thread, and that is not an optimisation.** On the
event loop a replay is the whole server stopped — no live message fanned out, no
other subscriber served, no keepalive answered. litelink is built for this: its
buffer and reader each hold their own lock and its SQLite connections are opened
`check_same_thread=False`.

Batches rather than rows, because that is the unit litelink hands back and the
unit a thread hop should cost.

**Pages rather than one scan, because one scan holds its whole range.**
litelink's scan sorts its range in DuckDB and hands it back as one Arrow batch
of up to a million rows, and that batch became dicts before the first row was
sent, so one subscriber replaying `max_replay` wide rows could take more memory
than the broker had. A replay reads `[start, frontier)` a page of offsets
to a scan, and each page's scan, Arrow and dicts are released before the next
is read. The first page is one offset, because nothing is known about a row's
width before one has been read.

**A page is cut by the bytes of the rows in it, not by an average.** Sized
from the last page's bytes per row, as a catch-up's are, a page overshoots by
however much wider the next rows are: 2,000 rows of ~2 KB followed by 1,000 of
~256 KB came back as one page of 254 MiB against a 16 MiB budget. So a plan
query reads each row's offset and its Arrow width — computed in SQL from the
row's own values, erring high — over the next eight pages' worth of offsets,
at most 2^18 of them, and the pages are cut from it: each takes the rows that
fit in `REPLAY_PAGE_BYTES`, and at least one. A page can only come back with
fewer rows than its plan saw, never more, because every row below the frontier
was committed before the replay began and the log only loses rows from its
floor. A plan that finds nothing is a fence or a filter's miss, and the next
row is found with one query rather than walked to.

`where=` is pushed into the plan and the scan where SQL compares as the
compiled predicate does — a `str` on a string column, an `int` its integer
column can hold, a `bool` on a boolean one, and lists of those — and the
predicate still decides every row, so the pushdown only reads less. A filtered
replay's pages are cut by the bytes of the rows that match, so a selective
filter reads few, wide pages. The first row is read unfiltered, for the floor
check in `_replay_from`.

**One scan was one snapshot; pages are not.** Between two reads eviction or
retention can raise the log's floor, and the next read would come back short —
a hole in the middle of what the subscriber was sent. So once a plan, a page or
the query that skips a fence returns nothing at its own low, the log's floor is
read after it and before any of its rows is sent: either moves only upward and
takes a prefix, so a floor at or below that low means the read saw every row it
should. A floor above it ends the subscription with 4416 `evicted` at that
offset: the subscriber holds a contiguous prefix and a refusal naming where it
stops, as at subscribe. Checked before the rows rather than after them,
because a floor raised into the middle of a page leaves that page's rows from
the new floor up; sent first, they put the subscriber's cursor past the hole.

Measured on one machine (Linux aarch64, 4 cores), peak RSS above an idle,
warmed broker process and the time to send the replay, two runs or more each.
The 120,000-row logs hold 113,000 rows in one compacted staging file and the
rest in the buffer, and the replays are their last 100,000 rows; the filtered
replay matches 2,000 rows on one string column. The narrow-then-wide log is
2,000 rows of ~2 KB followed by 1,000 of ~256 KB, replayed whole.

| rows | replay | one scan | pages |
|---|---|---|---|
| ~1 KB | all | 0.40 GiB, 1.3 s | 0.14 GiB, 1.7–1.8 s |
| ~1 KB | filtered | 0.40 GiB, 0.9 s | 0.04–0.06 GiB, 0.2 s |
| ~8 KB | all | 2.1 GiB, 3.3–3.5 s | 0.30–0.40 GiB, 5.8–6.2 s |
| ~8 KB | filtered | 2.1 GiB, 2.2 s | 0.32–0.37 GiB, 0.7–0.8 s |
| narrow then wide | all | 1.2–1.3 GiB, 0.8 s | 0.49–0.56 GiB, 2.2 s |

The widest page in each is at most 16 MiB of Arrow. What remains is mostly
DuckDB decoding a 64 MiB row group a page reaches into and caching what it
read, and that is also what the time costs: a page smaller than a row group
decodes it again for each, and its plan once more, which is why a wide
unfiltered replay takes nearly twice as long as one scan. A
`Storage(duckdb=DuckDBPolicy(memory_limit_mib=128, threads=1,
memory_cache=False))` holds the 8 KB replay to 0.14 GiB, where one scan could
not run at all: DuckDB refused its sort as out of memory. The narrow-then-wide
log needs a limit of 256 MiB, where the pages hold 0.19 GiB and one scan is
refused; at 128 MiB DuckDB cannot decode one of its row groups at all.

**Measured, and the shape matters more than the number.** A replay is dominated
by DuckDB reading Parquet, not by anything this library does:

| | |
|---|---|
| fixed, per scan | ~11 ms warm, paid by each page and plan of a paged replay; **~0.6 s cold** for the first scan in a process |
| marginal | **~2.5 us/row** (≈390,000 rows/s) |
| where it goes | ~48% DuckDB, ~11% Arrow→Python, ~41% encode |

The cold figure is extension loading and Iceberg metadata resolution, and it is
paid by the first subscriber to resume after a server starts.

**The split moved, and the reason is worth recording.** Under the old blob
schema the same profile read 91% DuckDB and 1% encode — the scan was dragging a
long string column off disk, and the "encode" was `struct.pack` over bytes that
were already bytes. Typed columns make the read far cheaper and give the
encoder real work, so the two came into balance.

The dicts the encoder receives are built by Arrow, not by Python. `scan`
projects each batch into `(litelink_offset, *columns)` order, so
`batch.to_pylist()` builds them in C — 1.55 us a row against 2.38 for
rebuilding them in Python, for identical bytes. `_log.rows` checks the batch's
column order against what it projected before relying on it, once per batch:
the saving holds only while that does, and a silent reordering would break I6.

**Which tiers a replay reads was decided when the log was opened.** litelink
passes `published=` per read, and a server reads staging and the buffer only
unless `StreamHandle.open(Stream(spec=StreamSpec(..., replay_published=True), storage=...), initialization="create_if_absent")` says otherwise — serving a replay
out of object storage is a long network read held on a worker thread while
the subscriber's socket sits attached, which is the failure `catch_up` avoids
by doing the same read client-side with nothing connected. A replay that
reaches below what staging still holds is refused `evicted` rather than
served from wherever staging starts.

### The schema, in JSON

**A stream's columns are declared in JSON Schema and converted here**, not in
litelink. That is a division of labour rather than a convenience: litelink
speaks Arrow and is deliberately general about what it stores, while
streamcast is specifically about JSON websockets — so the layer mapping one
onto the other sits on the side that knows about JSON. Putting it in litelink
was considered and rejected; it would make a JSON codec part of the public
surface of a library whose value is being general.

What it buys is an import list of one. `StreamHandle.open(Stream(spec=…, storage=…), initialization="create_if_absent")` creates
the log, the broker maintains it (and replicates it, with `replicate=True`), and a caller reaches for neither
litelink nor pyarrow.

**`format` carries the width, because JSON Schema does not.** `integer` does
not choose between int32 and int64 and `number` does not choose between
float32 and float64, so the format names JSON Schema already reserves —
`int32`, `int64`, `float`, `double` — do it. Omitted, the WIDER of each pair
wins: a feed that overflows an int32 is a silent wrong answer, while one that
would have fitted costs four bytes a row.

| JSON | format | Arrow |
|---|---|---|
| `boolean` | — | `bool` |
| `integer` | — / `int64` / `int32` | `int64` / `int64` / `int32` |
| `number` | — / `double` / `float` | `float64` / `float64` / `float32` |
| `string` | — | `string` |

**`required` is about presence; `"null"` in a type is about the value.**
Different rules, verified against a real validator rather than a reading of
the spec — a null is rejected by `type`, an absence by `required`. Arrow has
two states and no "absent", since a row omitting a column stores NULL, so:

    nullable = (not in `required`) or ("null" in its type)

Three of the four combinations map exactly. The fourth — optional with a
non-null type — means "may be absent, but never null when present", which a
stream cannot express, and is **refused rather than widened**: accepting it
would make streamcast take rows its own declared schema rejects. The rule that
leaves is that every property is either required with a plain type, or nullable
through its type, and every schema published is one that would be accepted.

**It refuses up front what litelink would refuse at the first append**:
`date-time`, the narrow and unsigned integer widths Iceberg widens or can't
represent, and unions. The message can then name JSON Schema's vocabulary
rather than Arrow's.

### Binary and nested columns

| JSON Schema | Arrow |
|---|---|
| `object` + `properties` | `struct`, whose fields follow every rule above |
| `object` + `additionalProperties: {…}` | `map<string, …>` (JSON has only string keys) |
| `array` + `items` | `list` |
| `string` + `contentEncoding: "base16"/"base64"` | `binary` |
| … + `format: "bytesN"` | `fixed_size_binary(N)` |

**JSON has no bytes, so a binary column says how it is written.** `base16`
(hex) is what OTLP/JSON uses for trace and span ids and what every trace tool
shows. `base64` is JSON Schema's convention, and a third smaller. The choice
is per column, and it is kept in the Arrow field's metadata
(`streamcast.encoding`), which litelink preserves at every depth, so a
reopened log still knows it. `_codec` does the converting, compiled once per
stream, and a stream of scalars pays nothing. Both ends compile it from the
greeting's `schema`, read by `_columns.parse` with no pyarrow: the broker from
its own spelling of its log's shape, and a client from the greeting that
carries exactly that, so the two cannot convert a column differently.

- **Out:** msgspec writes bytes as base64 by itself. A `base16` column is
  converted to hex before the frame is encoded, on the live path and on replay
  alike.
- **In:** a remote publisher can only send text, and litelink refuses a `str`
  for a binary column. So every binary value, at any depth, is decoded with its
  column's encoding before it is validated or stored. The client decodes what
  it receives the same way, so a consumer gets `bytes` whether a row came off
  the socket or out of the published tables by catch-up.

**A map has to arrive as a dict, and the reason is invariant 10.** Arrow hands
a replayed map back as a list of pairs, which would encode as `[["k","v"]]`
against the live frame's `{"k":"v"}`. So `_log.rows` reads maps as dicts
(`maps_as_pydicts="strict"`, which raises on a duplicate key rather than
keeping the last one). And `send` refuses a map value that is not a dict,
**before** the append: litelink would store a list of pairs, and it would then
replay as a different frame than was sent live.

**`where=` compares scalar and binary columns.** A binary filter value is text
in the column's encoding, decoded once at subscribe, so
`{"trace_id": "4bf92f35…"}` works. A struct, list or map column is refused:
equality on whole nested values is not a filter anyone means.

**The greeting publishes it**, with the widths stated explicitly, so a
subscriber in another language reads the columns without this repo and gets
back exactly the types the columns are.

One caveat the mapping cannot fix, only document: **JSON integers beyond 2^53
do not survive every parser.** Python and msgspec carry int64 exactly; a
JavaScript subscriber silently rounds. A nanosecond `event_ts` is past it,
and a microsecond one — which the examples use — is not.

### An existing log is checked, not adopted

`StreamHandle.open(Stream(spec=…, storage=…), initialization="create_if_absent")` opens a log that is already there, and litelink's
`open` takes none of the shape: it reads it from disk. So a declaration that
disagreed would be silently ignored and every send validated against columns
the caller never wrote down. It is compared and refused instead, which is the
one failure this convenience would otherwise introduce.

To change the schema, a stream is **migrated** instead.

### Migration: a stream becomes a sequence of logs

litelink fixes a log's shape at creation, so a new schema means a new log.
`StreamHandle.migrate` makes the stream a sequence of them, with the server
stopped:

1. **The current log is retired** (litelink's `retire()`): every buffered row
   is sealed, the whole log is published — including the trailing run a plain
   `publish()` holds back for compaction that will now never come — staging is
   evicted, and the log refuses every writer from then on. A log with
   `wal_replication` needs its sidecar running to retire, so `migrate` starts
   one for the call, under the same `flock` the server's takes.
2. **The next log is created**, `trades-v2` and so on, starting at exactly the
   old log's `end_offset`.
3. **The metadata records both**, the new one live, in a new version under
   `root/<stream>/<stream>.metadata/` and, when the logs publish to S3,
   `<published>/<stream>/<stream>.metadata/` (`root/<stream>.metadata/` and
   `<published>/<stream>.metadata/` for a stream created before 0.18).

**Offline, so dense.** A live rotation would have to create the next log
(100–300 ms, measured) while `send` kept writing the old one, and so could not
know where the next should start without fencing a gap. Nothing is migrated
live. A migration is a deploy, because publishers have to change shape at the
same time. With nothing sending, the seam is exact and the offsets are one
sequence with no gap.

**The metadata is written last, by atomic rename**, so a crash never leaves it
naming a log that does not exist. A crash before it leaves an orphan log that
the metadata doesn't name. The next `migrate` adopts the orphan if it is empty,
starts at the seam and has the requested shape. Otherwise it refuses, because
adopting a log holding rows the metadata cannot account for is not a decision to
make silently. A crash after the retire is resumable too: the retired log is
opened read-only on the rerun, and the migration carries on from there.

### The metadata file

```json
{"streamcast_metadata": 2, "stream": "trades", "stream_id": "6f1c…",
 "sealed_logs": [{"name": "trades", "published": "s3://market-data/prod",
                  "start_offset": 1, "end_offset": 1001,
                  "start_ts": 1790038800123456, "end_ts": 1790042400654321,
                  "schema": {…}, "system_schema": {…}}],
 "live_log": {"name": "trades-v2", "published": "s3://market-data/prod",
              "start_offset": 1001, "start_ts": 1790042411000000,
              "schema": {…}, "system_schema": {…}},
 "manifest": "00004-9f2c….manifest.parquet"}
```

**Every durable stream has one, written by the broker.** Before its lifespan
admits a connection, the broker writes the file for any stream that has none, and when the logs
publish to S3 compares it with the copy there and uploads it if they differ. **A failure
is a failure to start.** The file is what a reader on another machine starts
from, so a stream without one can only be read through its own server, and
that is better found out at deploy than at the first remote read. It is
the broker's job rather than `StreamHandle.open`'s so that a `StreamHandle(log=…)` gets one
too: an initialiser does no I/O. A pre-0.9 log gains its file the first time a
broker serves it, and nothing about the log changes.

**It is written as versions, behind a hint**, as an Iceberg table's metadata
is. Each change is an immutable `<stream>.metadata/<n>-<id>.metadata.json`,
with the manifest it names beside it, and `version-hint.text` in the same
directory names the current one; the greeting's `metadata_hint` names the hint.
The same files sit in the stream's home and under its published prefix, and
after each commit a plain `<stream>.metadata.json` and
`<stream>.manifest.parquet` beside the logs copy the current version, for
clients from before the hint. A stream from before 0.18 has only those, read
until its first version is written.

- **`sealed_logs` and `live_log` are separate keys.** Only sealed logs have
  statistics (#27), so only they can be pruned, and the structure says so.
- **`stream_id` is minted once**, when the file is first written, as
  Iceberg's `table-uuid` is. A `file://` path can exist on two machines for
  two different streams, and the id is how a reader tells them apart.
  A home that has lost its metadata while its logs survive does not mint
  another: the broker, `migrate`, `retire` and `retain` adopt the published
  copy, manifest included, and refuse when that copy's live log is not the
  one they opened. A new id uploaded over the copy would turn away every
  reader that recorded the old one, and drop the copy's sealed logs with it.
  An adopted retirement remains read-only, including through `migrate`:
  only `restore(..., revive=True)` creates its writable successor. Before
  adoption commits its local hint, a retry adopts again; after that commit,
  startup reads the retirement locally. Neither path advances the frontier.
- **Each log says where it is read from.** `published` is the prefix its
  table sits under, at `<published>/<name>` — every log publishes, to
  `file://<root>/<name>/published` when nothing else is configured. A reader
  opens each table at the snapshot its `version-hint.text` names.
- **Each log carries its `streamcast_ts` range**, `start_ts` and, once
  sealed, `end_ts`, so a read as of a time skips logs that begin after it
  without opening them. Null on a log without the column, and on a live log
  that has no rows yet.
- **`manifest` points to the sealed logs' statistics**, and is null until
  there is a sealed log to describe.
- **Version 1 is still read.** A version-1 file has no `published` or
  timestamps; the broker fills them in from the logs on this disk and rewrites
  it as version 2.
- **The live log it names is the only one the broker will serve.** A
  `StreamHandle(log=…)` handed a sealed log is refused at start, because serving
  it would write to a log the file says is finished. Handed the live one, it
  reads its seam and its retired logs from the file at start.

**A missing bucket is not a missing file.** pyarrow reports both as "not
found", and a restore that read a mistyped bucket as "no copy" would rebuild
the stream's first log as though it were live. So the bucket is checked.

**Idempotent**, so `StreamHandle.migrate(...)` can sit in a server's startup: a
current log that already has the requested schema and every system column is
opened, not migrated. Migrating with an UNCHANGED schema is therefore the
upgrade onto today's system columns — how a log from before `streamcast_ts`
gains it, and how one will gain any column a later release adds.

**The type rule.** A stream's logs are read together with `UNION ALL BY NAME`.
There a changed type fails nothing, which is the problem. Measured in DuckDB:

| one log | the next | union |
|---|---|---|
| `int32` | `int64` | `BIGINT`, exact |
| `int64` | `float64` | `DOUBLE`, loses integers past 2^53 |
| `int64` | `string` | `VARCHAR`, a different column under the old name |

So **a column's type is fixed for the life of the stream**, with no exception
for widening: one rule a reader never has to look up. It covers removed
columns too. The metadata records every log's schema, and a re-added name must
take the type it had. Adding columns, removing them and changing nullability
are free.

**There is no rename at the storage layer.** A rename is an application
concept. Here it is a removal and an addition, which is exactly what is
stored: nothing is backfilled and no two columns are merged. A read across the
seam returns both, each null in the logs that did not have it, and treating
them as one is the application's job on the table it reads back. The type
rule is what keeps that honest: a name can only ever mean one type, so a
column that comes back is the same column.

**This server replays only the current log.** A subscribe below the seam is
refused `evicted`, naming where the current log starts. It is refused because
the scan cannot see the problem: the current log holds nothing below its
start, so a replay of the range would come back empty and read as "nothing
outstanding". That is the hole at the join invariant 4 forbids. A consumer
that was caught up when the server stopped resumes exactly at the seam and
loses nothing. Reading across the seam belongs to `StreamHandle.snapshot`, not to
the server's replay. `EARLIEST` on a freshly migrated stream is where the
current log begins.

Retired logs stay on disk and in their published tables. The broker's maintainer leaves
them alone: `retire()` published, evicted and swept them completely, and litelink
refuses them a writer, so there is nothing left to maintain.
litestream replicates only the current log, since nothing writes to a retired
one.

**Not built: rollback.** Undoing a migration would be an update to the metadata file that
makes the previous log current again. That log would also have to be fenced
above everything the abandoned one issued, the way `restore` fences, so that no
offset is reused.

### The manifest: skipping whole logs

Iceberg's manifests hold per-file bounds and prune files within one table.
Nothing in Iceberg says which *tables* a query can skip, and a migrated stream
is several. The stream's manifest, a Parquet file beside each version of its
metadata, is that summary, one level up: one row
per **sealed** log, with a struct per column (`min`, `max`, `null_count`,
`value_count`, and `nan_count` for floats), rolled up from the log's own
Iceberg statistics (litelink#85). The live log has no row and is never pruned.

**`StreamHandle.migrate` writes it.** After the old log is retired,
and before the next log exists, `migrate` reads the retired log's
`column_statistics()` across every tier. A failure at that point leaves the
stream exactly as it was. The retired log's row is added to the manifest
(replacing any earlier row of the same name, so a retried migration does
not duplicate it), and the manifest is saved and published **before**
`metadata.json`, which is the commit and then points to it by its name,
relative to itself. If writing the manifest fails, nothing is committed: the
next `migrate` adopts the empty log the failed one created, and writes both.

**Pruning fails towards include, in every rule.** Including a log with no
match is a wasted scan. Excluding one that holds a match is a wrong answer
with no symptom. So:

- **A predicate is rewritten against the bounds**, never evaluated against a
  statistics row. `x > v` becomes "`max > v`", and `x == v` becomes
  "`min <= v <= max`". Terms are ANDed. Anything else cannot decide: an
  operator outside `==, <, <=, >, >=, in`, a column not in the manifest, a
  `None` or NaN literal, or a value the column's type does not compare with.
- **Missing statistics never prune.** That covers a sealed log with no row, a
  column the log lacks, an all-null column (no bounds), and a count the log
  did not record.
- **Floats are finite, and a NaN count that says otherwise stops pruning.**
  litelink refuses NaN and ±inf on every write path (litelink#87), so its
  `column_statistics()` (litelink#85) reports a NaN count of 0 and every
  float column is prunable. The rule for a count that is non-zero or
  *unknown* (which is what pyiceberg records by itself) stays as a defence.
  It costs nothing, and without it the bounds would be unsafe: they exclude
  NaN, and DuckDB sorts NaN above every float. Measured on 1.5.5, a file
  holding `[10.0, NaN]` returns the NaN for `x > 5` and not for `x > 50`,
  through `iceberg_scan`, `read_parquet` and litelink's `sql` alike. That
  layout-dependent answer is why litelink bans NaN rather than stores it.
- **Only numeric and boolean columns.** Iceberg truncates string bounds, and
  binary and nested columns have no useful order.

**It is evaluated in Python, not as a PyArrow expression.** A vectorised
filter drops rows whose expression is NULL, and NULL here means "no
statistics". The natural default of the filter would be to exclude exactly
the logs it knows nothing about. The manifest has one row per sealed log, so
there is nothing to vectorise.

**The reader's `sealed_logs` are the authority.** A manifest row for a log the
reader's `metadata.json` does not list is ignored, so a migration landing
between the two reads adds nothing.

`tests/test_manifest.py` checks every exclusion against DuckDB, using a
native table as the most inclusive answer, over generated logs: NULLs,
all-null columns, logs missing a column, NaN and infinity (on purpose, since
no real log holds one and a defence nothing exercises can break unnoticed),
and predicates over
several terms.

### The four refusals

| `why` | when | the caller's next move |
|---|---|---|
| `not_durable` | no log attached | drop `offset=`, or give the server a log |
| `ahead` | above the frontier | the server was restored or rebuilt; investigate |
| `too_old` | further back than `max_replay` | `catch_up=True`, or read the log directly |
| `evicted` | below what the scan's tier holds | `catch_up=True` if the published tables go back further, else accept the gap |

Four rather than one, because the move differs for each and collapsing them made
every one of them a guess.

`EARLIEST` on a log that holds nothing is not refused: it is a replay from the
frontier read before the subscriber joins — empty, unless rows committed in
between, which it then carries. An older server refused it as `empty`, and a
client that took that as "subscribe from now" missed any row committed between
the refusal and the second subscribe: in neither the replay nor the live queue.
A client still understands `empty`, from such a server.

`evicted` is the only one that cannot be decided before the scan opens, so
`_replay_from` pulls the first row and compares it to the request. Serving from
wherever the log happens to start would give a stream that silently begins above
where it asked — a hole at the join, which is the one wrong answer a resume must
never give.

**An empty scan below the frontier is not always a hole.** A restore fences
2**20 offsets that were never issued (2**40 with no WAL replica), so a replay inside the fence reads
nothing and there is nothing to refuse. Rows evicted from staging read nothing
too. The published tier tells them apart: if it holds rows from the requested
offset on, the rows exist and staging has dropped them, so the replay is
refused `evicted`; otherwise the range was never written and the replay is
empty.

**`earliest` reads the tiers the replay reads.** `coverage()` reports three —
published, staging and buffer — and a server that replays from staging and the
buffer reports the lowest of those two, so `EARLIEST` is never a promise the
scan cannot keep.

### Reading a stream's history: `StreamHandle.snapshot`

A stream is a sequence of logs, each publishing an ordinary Iceberg table, and its
metadata file says which, in order, where each is published, and the offsets and
`streamcast_ts` range each holds. `StreamHandle.snapshot(metadata_uri)` reads that file and
then the tables, on the reader's machine with the reader's credentials. The tables are
read through DuckDB's `iceberg_scan`, each pinned to the snapshot its
`version-hint.text` named when it was opened, and the logs are read as one table with
`UNION ALL BY NAME`. Opening a table reads offset bounds and row counts from its Iceberg
manifests, without scanning data files. Missing offset statistics or delete files
require a fallback scan. S3 reads in both paths use the caller's options, resolved from
the environment when omitted.

**A fixed point, named at most one way.** Nothing: everything published.
`as_of_offset=N`: every row up to and including `N`, with the rows above the
published end read from `broker=` and refused without one (`LATEST` is the
broker's frontier). `as_of_ts=T`: every row stamped at or before `T`, from
published rows only, since the broker is consulted as of an offset and not a
time; a `T` past what the live log has published is refused rather than
answered short. A
server clock step can put two rows out of order by stamp while their offsets
stay monotonic, and that is the one way `as_of_ts` is not exact.

**Correct or it raises.** A missing metadata file, a file whose `stream_id`
is not the one the greeting named, and a range neither the tables nor the
broker holds all raise `SnapshotUnavailable`, the last with both numbers. So
does **a retired log whose table holds fewer rows than the manifest's
`record_count`**, the whole log's count read at retirement. A short table
reads as a smaller log, and offsets are not dense across a restore fence, so
nothing downstream could tell missing rows from fenced ones; the count can.

**The heavy work is the reader's.** Pruning, the table reads and the query
run on the reader; the broker's cost is one greeting and, when asked, a
bounded tail. `filters=` terms and offset bounds, on `scan` and `sql` alike,
are pruned against the manifest first, so a retired log they exclude is never
opened, and are applied to the rows as well, so the answer does not depend on
what was pruned. SQL is not mined for terms: a misread predicate would drop a
log that held matches and answer short, so that waits on a sound extractor
(#57).

**The fixed snapshot's broker tail can be reduced before retention.**
`tail_filters` applies the scan's ANDed terms in Python to each full received row;
a missing or NULL value does not match. `tail_columns` then keeps only the named
columns plus offset and stamp. Unknown column names are refused before connecting.
The broker still sends full rows, and the published tables are unchanged. Dropped
rows advance the offset, so neither option moves the frontier, changes `end_offset`
or bypasses a gap refusal. A later query sees NULL for an omitted tail column, even
with no published table; callers include every column they need in `tail_columns`.

`max_tail` bounds retained rows. `max_tail_bytes` optionally bounds the running
sum of their JSON-encoded sizes, system columns included, using the publisher's
encoder, after filtering and projection. Exceeding either bound raises
`SnapshotUnavailable` rather than returning anything partial. A disconnect still
fails the snapshot. Defaults keep full rows, no filters and no byte cap. This is
entirely a reader-side reduction, with no protocol or persistent-state change.

**The caller's conditions apply over the union, not inside each log.** A log
from before a migration added a column has no such column, so a condition on
it inside that log's read would not bind. Over the union the column is NULL
there, as in any other read. The snapshot's own limits (the offsets, and the
`as_of_ts` bound on logs that carry the stamp) stay inside, where they always
bind and push down.

### Keeping it current: `StreamHandle.live`

A `Live` is a snapshot kept moving: the published tables as a base, the
broker's rows appended in memory as they arrive, and every query answered as
of the newest row received. It is built entirely from what exists, and takes
only the broker's address: the greeting names the metadata file and the
stream's id, read again at every reconnect, because a live view wants the
stream as the broker serves it now. Opening it is one connection for the
greeting, a published snapshot of that file, and a subscription at the
snapshot's `end_offset` with `catch_up=True` — the join catch-up already makes without a gap or a
duplicate. A query freezes the tail at the newest row and runs the snapshot's
own read, with the tail as one more piece, so `scan` and `sql` mean the same
thing on both.

**Memory is the publish lag, not the stream's age.** Every `rebase_every`
seconds, and after every reconnect, a fresh published snapshot replaces the
base and the tail rows it now covers are dropped. A row that arrives below the
base's end, or below the newest row received, is dropped on arrival, so
nothing is counted twice. Rebasing after a reconnect is what picks up a
migration: a restart is when one happens, and its new log is in the fresh
metadata.

**Reading never waits on a query.** The receiving task only appends dicts;
they become Arrow when a query asks. Queries run in threads, so a slow
aggregate stalls neither the loop nor the socket, and the server never drops
the view for falling behind because of one (invariant 2).

**Narrowing applies on both sides of the join.** `where=` goes to the
subscription, so the server sends only matching rows, and the same terms go to
the published base as `filters=`, which also skips retired logs that can't
match. One view has to see one stream, so only terms both sides read the same
way are taken: equality and membership over non-null scalars on scalar
columns. `None` is "is null" to the subscription's Python comparison and
matches nothing as SQL `= NULL`; a binary column is text in its encoding on
the wire and bytes in the table. Both are refused at open.

**A start offset bounds what a view sees, not what it holds.** `start_offset=`
is the floor of every query, and `LATEST` is the broker's frontier at open. A
view from now still drops rows as they are published and reads them from the
tables above its start, so its memory is the publish lag like any other
view's: there is no need for a row-count or time-window bound.

**Waiting for a time is proven by a later row.** `wait_for(ts=T)` means every
row stamped at or before T is visible. A view knows that only once it holds a
row stamped after T: rows arrive in stamp order (while the server's clock is
monotonic), so a later one proves nothing earlier is still coming. On a quiet
stream that row may be long in coming, and the wait lasts until it does; the
caller bounds it. Published rows count, so a time the tables have already
passed needs no new row. A server that sent its clock periodically would let
an idle stream prove time passing without a row (#63).

**A broken view raises.** A closed connection, `TooSlow`, a network error or
an HTTP 503 handshake rejection on reconnect retries from the last row received,
with catch-up, under a capped backoff. Other HTTP statuses remain fatal.
Anything else is kept and raised by the next query, so the view never answers
from data it has stopped receiving.

### Catching up from the published tables

`too_old` and `evicted` are the two refusals that mean *the rows exist, just not
here*. `connect(catch_up=True)` is the client reading them out of the stream's
published tables itself, so recovering a consumer that has been down a long
time is a flag rather than an orchestration problem.

The rule that shapes it: **nothing is connected while the tables are read.**
The obvious design opens the socket at the published end first, which closes
the gap by construction — and makes the server queue for a subscriber that will
not read a message until it has pulled millions of rows out of object storage.
`max_backlog` is 8,192, so it is dropped with `TooSlow` before the catch-up
finishes: a recovery that guarantees its own failure on exactly the consumers
that need it. *Measured* with `max_backlog=16`, where the first shape died
immediately and this one caught up 20,000 rows.

**It is built on `StreamHandle.snapshot`.** Each round takes a snapshot of everything
published, streams its rows from the consumer's offset, and connects at the
snapshot's `end_offset` — or at the last row plus one, if that is higher. The
snapshot reads every log the stream has had, so a catch-up crosses a
migration's seam as it crosses anything else.

| round ends | because |
|---|---|
| connected | the published tables got inside the server's replay window |
| refused again | the server moved on while the gap was read; more was published too, so go again |
| `catch_up_retries` exhausted | the stream is written faster than it is published — raise `max_replay`, publish more often, or allow more rounds |

Rows already yielded are not re-read: a round that fails starts the next above
where it stopped. Memory is one `RecordBatch`, and every blocking call crosses
into a thread, exactly as the server's replay does.

**The gaps that nothing holds.** If the published tables end below the
server's window, a range exists that the server has forgotten and was never
published. If they start above the consumer's offset, the rows it asked for
are in neither. Both are reported with the numbers rather than half-served: a
consumer that silently resumed above a gap would have lost data and been told
it recovered.

**Where the metadata file comes from**: an explicit `connect(metadata=)`, else
the greeting. The refusal does not carry it — a close frame is 123 bytes and
a bucket URI does not fit beside the numbers — so a refused client spends one
throwaway connection asking. The greeting's `stream_id` is checked against the
file; an explicit `metadata=` is trusted to be the file the caller meant.

**The published tables, not the WAL replica.** A WAL replica carries the
buffer — the unsealed tail and the range between `published_through` and the
frontier — and that band is exactly what the SERVER still holds and streams
once the catch-up hands back to the socket. Restoring it here would fetch a
second copy of the next few seconds of the subscription. It would also fail
on a log with no replica, and `wal_replication` is opt-in, so most have none.
And it needs the litestream binary on the CONSUMER, where a catch-up needs
read access to the tables and nothing else — no subprocess, no scratch
directory, nothing to provision on every box that might fall behind.

**Credentials are the client's.** The server never sends any, and the client
resolves them the way litelink does — the ordinary AWS chain, overridable with
`S3Options`. Tables that cannot be read raise `CatchUpUnavailable` at
`connect` rather than at the first `recv`, because a consumer told its
subscription was open and handed a credentials error minutes later from
whatever line read next is the failure the eager greeting exists to prevent.
A stream that publishes only to local `file://` tables can be caught up on the
server's own machine; anywhere else the read says the history is local.

---

## 6. Chaining

Each stage is a server, so a pipeline is servers end to end and every hop is
independently resumable:

```
market feed ─► streamcast A ─► live runner ─► streamcast B ─► dashboard
                   │                              │
                litelink                       litelink
```

The live runner is a *subscriber* of A and *embeds* B in its own process — a
`StreamHandle` plus a broker app, exactly as §1 shows. Nothing publishes into a server
over the wire in this topology — each stage publishes into a `StreamHandle` it
holds. A stage that cannot hold one publishes remotely instead (§6b).

**Offsets are per server.** A message that travels A → runner → B has one offset
in A's log and a different one in B's. They are not translated and must not be
compared: a consumer's cursor is only meaningful against the server that issued
it. A pipeline that needs end-to-end correlation puts its own id in the payload.

---

## 6b. Remote publishing

`streamcast.publish(uri)` hands rows to a server, which appends them with the
same `StreamHandle.send` / `send_many` a local publisher calls. Every served stream
takes publishers; one that cannot be written, a retired stream, refuses them
(4410).

**It adds no authority, and that is the whole argument for it.** litelink
allows one writer per log, refuses neither a second nor detects one, and has
no lease that spans machines — so two `WriteHandle`s on one log is a
corruption path with no guard (§8b). Publishing to the process that already
owns the handle resolves the concurrency where it can actually be resolved:
any number of publishers, one writer.

**Concurrency is free because of I1.** Each send is queued for the stream's
writer in one step and delivered in commit order, so two handlers calling it
cannot interleave. `send_many` stays one transaction, so a batch's offsets
are adjacent even with another publisher racing it. Nothing coordinates the
publishers and nothing needs to.

**Granularity is the publisher's, exactly as it is locally.** A frame is a row
or a list of rows, and the shape is the request: an object means `send`, a
list means `send_many`. The consequences are the local ones too — §3's note
about a publish loop that never yields, on a stream with no log, applies to a
remote publisher in the same way and for the same reason.

A row the schema refuses is answered and the connection stays open, because
that is what the local call does: `send` raises, the caller catches it, the
next call works. Closing would make one bad row cost every good one behind it.

### Publish lag

The library emits `streamcast.publish.lag`, an OpenTelemetry API histogram in
seconds, with the stream name as its sole attribute. Each successful ACK
records one sample per row. A plain `Publication` measures monotonic time from
submission, including a wait for the in-flight window. An `Outbox` measures
wall-clock time from each row's stored `streamcast_enqueued_at`; queue time
before streamcast receives a row is outside this interval. Negative intervals
are clamped to zero. Rejections, failed commits, and rows removed by reconnect
reconciliation have no successful ACK time and record nothing.

The advised bucket boundaries are `0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300`.
The 30-second boundary supports an exact count above that threshold. Applications
configure the provider and exporter; streamcast imports no SDK and installs no
global provider. Without a configured provider the API is a no-op.

### A plain publisher is at-least-once under retry

A row is durable when `send` returns. If the connection drops before the reply arrives,
the publisher cannot tell whether the append happened — and with `submit`, which keeps
up to `max_in_flight` frames unanswered on one connection, that is true of every row
still in flight, including whole batches. Retrying may duplicate the row; not retrying
may lose it.

### Exactly-once: the broker dedupes each publisher on its seq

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
    seq = out.info.publisher.last_seq + 1          # where the broker has us
    await out.send(row, seq=seq)                   # rows 1, 2, 3, … no holes
```

**A publisher id names one ordered sequence.** 1 to 128 bytes of UTF-8,
stable across restarts, distinct per parallel producer. The publisher numbers
its rows 1, 2, 3, … with no holes; a frame is `[seq, row]` or `[seq, [rows]]`,
a group's rows taking `seq`, `seq + 1`, … The broker keeps, per publisher, the
last seq it appended and the offset that row got, and judges every frame
against it:

| frame | answer |
|---|---|
| `seq == last_seq + 1` | appended, and the mark moves with the rows |
| every row `<= last_seq` | appended nothing; original offsets where still known, otherwise `null`; `"dup": k` |
| a group straddling `last_seq` | the rows above it appended; the rest answered as duplicates |
| `seq > last_seq + 1` | `{"error": "gap", "expected": e, "got": s}`, nothing appended, the connection open |

**Gapless, and a gap is refused rather than skipped.** With seqs that have no
holes, a gap can only mean rows that were never sent or were lost on the way,
or a sender bug. `SequenceGap` is deliberately not a `Rejected`: a sender that
drops a refused row and carries on must never treat a gap the same way, or
the rows in it are lost silently. `CommitFailed` (`{"error": "commit_failed"}`,
the broker's storage failing) is not one for the same reason: nothing landed,
and the rows are sent again, not dropped.

**The mark is committed with the rows.** It is a table of streamcast's own in
the log's buffer, `streamcast_publishers(streamcast_publisher_id,
streamcast_last_seq, streamcast_last_offset)`, written through litelink's
buffer transaction (`log.transaction()`, `extend(tx=)`) in the same SQLite
transaction as the rows it describes. So it can never disagree with them: a
crash before the commit loses both, after it keeps both. A second database
would need two commits, and a crash between them either drops rows or
duplicates them. litelink owns everything else in that file and exposes no
state API; streamcast touches only its own table.

**The judgement runs on the stream's writer thread, in the commit** (`_writer`),
because only there is the mark exactly what the log holds: every job queued
before has committed or failed. A failed commit moves no mark, so the jobs
queued behind it from the same publisher are refused as gaps rather than
committed out of order. Plain publishers' rows share commits with
exactly-once ones and never touch the table.

**The greeting says where the broker has the publisher**: `publisher: {id,
last_seq, last_offset}` (`0` and `null` for a new one). A publisher that
reconnects drops what it holds at or below `last_seq` — it landed — and sends
from the next. Nothing else is needed to resume: there is no read-back of the
log and no publisher cursor.

**One live connection per publisher id.** A new claim takes the id at once and
closes the older connection with 4409 (`Superseded`). The older handler checks
its claim directly before it queues a frame, with no await between, so it
queues nothing after the claim moved; the mark the newer greeting reports is
asked of the writer after that, so it includes every row the older connection
queued. Two processes sharing one id is the failure this cannot fix: their
rows are answered as each other's duplicates, which is silent loss. The id
names one sequence.

**Duplicates are answered from memory; the mark from the table.** The broker
caches each publisher's mark (`max_publishers`, 4,096 per stream, least
recently used out first) together with its last `DEDUPE_WINDOW` committed
ranges (64), which is what answers a resent row below the mark with its
original offset. The ranges are not stored. After a restart, or once an entry
is evicted, a duplicate AT the mark is answered with `last_offset` and an
older one with `null`. A sender that reads the greeting never resends at or
below `last_seq`, so only a caller numbering rows by hand meets a `null`.
Storing the ranges would rewrite about 1.6 KB per publisher in every commit to
answer a question the greeting already settles. Evicting is always safe: the
next row re-reads the mark by key.

**Opting in is a query parameter, `?publish&publisher=<id>`**, and both ends
opt in, so nothing changes for anyone who did not ask:

| publisher | broker | stream | result |
|---|---|---|---|
| plain, any version | any | any | at least once, as before; never deduped |
| `publisher=` | 0.22 or earlier | — | refused at the open: an older broker refuses an unknown parameter with 4400 before anything is appended, and the client raises `ExactlyOnceUnavailable(why="broker")` |
| `publisher=` | 0.23 | not `exactly_once` | refused, 4412 `why="stream"` |
| `publisher=` | 0.23 | `exactly_once=True` | exactly once, within the limit below |

It never falls back to at least once by itself: a publisher that asked for
exactly-once and silently got at-least-once would duplicate rows without
knowing it. The protocol stays 4; the greeting's `publisher` key and the
reply's `dup` key appear only on a connection that asked for them, so every
other greeting and reply is byte for byte what it was.

**Best effort across a lost buffer.** The mark lives and dies with
`buffer.db`, and this is a documented limit, not something engineered around:

| event | the mark |
|---|---|
| broker restart, or a crash with the disk intact | kept, committed with its rows |
| `StreamHandle.migrate` | carried: read before the old log retires, kept beside the metadata (`<name>.publishers.json`) so a migration that dies after the retire still has it, written into the new log before the metadata names it current |
| retention, truncation | unaffected; the mark is not rows |
| restore from a WAL replica, or failover to one | consistent with the rows it restored; the replication lag loses rows and marks together |
| restore from the published table alone, or a revive | lost: the published table holds the log's rows and nothing else, and the greeting reports `last_seq = 0` |

There is no recovery from the log itself, because the log carries no publisher columns.
A publisher that sees `last_seq` below what it saw acknowledged knows its
acknowledgement history is no longer intact; rows may still be in the published table
even when their marks are lost.

## 6c. Exactly-once end to end: the caller's database

§6b makes the broker append each publisher's row once. That is half of
exactly-once. The other half is the process: its own state, the rows it
publishes and the place it has read to must commit together, or a crash
between them duplicates or loses work. They can only commit together in the
database the state already lives in. So streamcast keeps an outbox and an
inbox there, written in the caller's own transaction.

```python
store = await streamcast.SqliteStore.open("state.db")       # or PostgresStore.connect(dsn)

async with (
    streamcast.inbox(in_uri, subscriber="enricher", store=store) as sub,
    streamcast.outbox(out_uri, publisher="enricher", store=store) as out,
):
    async for offset, ts, row, tx in sub:                  # tx holds the row's delete
        await tx.execute("UPDATE totals SET n = n + 1")
        await out.send(transform(row), tx=tx)              # enqueued in the same tx
```

**The chain, each handoff one local transaction or idempotent across a crash:**

1. The receiver writes received rows into the inbox, and the received position with them.
2. One caller transaction holds the caller's writes, the inbox row's delete, and the outbox rows with their seqs.
3. The sender ships the outbox. The broker appends each `(publisher, seq)` once (§6b), and the sender deletes rows as they are acknowledged.

Nothing needs a shared or two-phase transaction. This covers writes in the caller's
transaction, not external side effects. Broker buffer loss still has the limits in §6b,
and schema-rejected outbox rows are logged and dropped, as described below.

### `Store` and `Transaction`

The protocols are public; `SqliteStore` (the stdlib's `sqlite3`, its one
connection on a thread of its own so an fsync never blocks the loop) and
`PostgresStore` (psycopg 3, `streamcast[postgres]`, explicit `BEGIN` on an
autocommit connection with no session state, so it works behind a
transaction pooler) implement them.

- **The transaction is an explicit object, never a reentrant depth.** A
  depth counted per connection lets another task's block join one that
  suspended; a `tx` passed by value makes "which transaction" a fact.
- **One transaction at a time per store.** A task that asks for a second
  while it holds one is refused (`RuntimeError`) rather than left waiting on
  itself. An inbox row's transaction is open until the loop asks for the
  next row; `Inbox.commit()` ends it early.
- **A lost connection inside a block is the caller's to see**, never a
  silent re-run, and everything the block wrote rolls back with it.
- **A COMMIT whose answer was lost may have committed**, so every library
  write is safe to find already done.

### The tables

The stream leads every key, every column is prefixed, rows are JSON text and
times are integer UTC microseconds on both databases (`store_ddl(dialect)`
for a role without DDL rights):

| table | key | holds |
|---|---|---|
| `streamcast_outbox` | stream, publisher id, seq | pending rows; deleted on acknowledgement; no offset column |
| `streamcast_publisher_state` | stream, publisher id | `streamcast_next_seq`, `streamcast_stream_id` |
| `streamcast_inbox` | stream, subscriber id, `litelink_offset` | received, unprocessed rows with `streamcast_ts`; deleted when processed |
| `streamcast_subscriber_state` | stream, subscriber id | `streamcast_last_received_offset`, `streamcast_stream_id` |

**The stream's id lives in the two state tables only**, bound at the first
connect and checked at every one after. A stream recreated under the same
name, whose offsets and seqs started again, is refused with
`StreamMismatch` before a row is sent or received: a subscriber resuming
above its new end would wait silently, and a publisher's rows would be
answered as duplicates of the old stream's.

### The outbox

- **The outbox is observed, never bounded.** Its rows are the publisher's
  own committed obligations, written atomically with application state.
  Refusing an enqueue would turn a broker outage into an application outage;
  dropping one would break exactly-once delivery. Unlike the inbox, it has
  no upstream log from which to refill a bounded window. `pending_rows()`,
  `pending_bytes()` (encoded row text's UTF-8 size) and
  `oldest_pending_age()` read the committed rows through the outbox's
  transaction interface, with no schema change or stored counters.
  `outbox(backlog_after_s=, on_backlog_change=)` observes the oldest age:
  True at or above the threshold, False below it or when empty, once at
  startup before entry returns and then only on transitions. `None` disables
  the threshold. Age distinguishes stalled delivery from a healthy sender
  briefly holding many rows. Observation polls at `poll_every`, independently
  of sender retries and socket waits, and stops on close. The synchronous
  callback must be quick and non-blocking; observer and callback errors are
  logged without failing the sender. No statistic or callback state controls
  enqueue, commit, delivery or deletion.
- **Seqs are assigned at enqueue, inside the caller's transaction, gapless.**
  The counter moves with the rows that take it, so a rollback returns its
  seqs. The UPDATE takes the publisher's row lock (Postgres) or the database's
  (SQLite) before anything is read, so a second enqueuer waits for the first
  to commit and takes the next seq: seqs commit in seq order. Parallel
  producers take distinct publisher ids.
- **The greeting reconciles the two sides at every connect**: rows at or
  below `last_seq` landed and are deleted unsent; `last_seq` below what was
  acknowledged (the lowest pending seq minus one, or `next_seq - 1`) is
  `AcknowledgedRowsLost`; `last_seq` at or above `next_seq` is
  `StoreBehindBroker`. Both stop the sender. No acknowledged seq is stored:
  the lowest pending seq already says it.
- **The sender** connects when it has rows or unresolved acknowledgement
  waiters, ships ordered batches
  (`SEND_BATCH`) pipelined to `max_in_flight`, sends a refused batch again row
  by row and renumbers the refused row away so seqs stay 1..n, treats a
  commit the broker could not make (`CommitFailed`) as an outage and keeps its
  rows, says an outage
  once and its end once, backs off (`BACKOFF`), and polls (`POLL_EVERY`) for
  rows another process committed. A refusal of the connection itself is
  raised from the next `send` and the block's exit.
- **A database connection outage does not stop the sender.** Polling,
  reconciliation, reads and acknowledgement transactions all retry under
  the same capped backoff, including outages longer than its final delay.
  A final ACK deletion whose COMMIT reply was lost reconciles existing waiters
  through a fresh broker greeting even when no rows remain and no new row is
  enqueued. A healthy idle poll resets outage notices and backoff.
  Postgres connection exceptions (SQLSTATE class 08), shutdown/crash/startup
  (57P01–03) are retried without an attempt limit. libpq connection failures
  without SQLSTATE are ambiguous: both outages and permanent credential,
  database or connection-policy refusals look this way. They retry for a
  five-minute grace period of consecutive unclassified failures. A successful
  sender cycle, including a healthy idle poll, resets the grace; a typed outage
  starts a separate classified retry and resets it too. After the grace a
  `RuntimeError` chained to the latest driver error stops the sender and asks
  the caller to check connection settings and reopen the outbox. A genuine
  unclassified outage longer than five minutes also needs reopening. Other
  database errors stop the sender immediately and surface to callers. An enqueue
  during a database outage raises its current driver error, never a stored
  transient exception. A healthy enqueue can commit during sender backoff.
  `PostgresStore` replaces a broken connection at the next transaction,
  using the original DSN and connection keywords so hostnames resolve again;
  explicit caller-supplied `hostaddr` still pins an address. Caller blocks
  are never replayed, and a lost COMMIT reply is still an uncertain commit.
  Reconnecting does not create or repair the schema. Explicit close is final.

### The inbox

- **Resume is from `last_received_offset + 1`**, and rows received but not
  processed are handed out first. A subscriber with no state starts at the
  latest offset or at `offset=`; one with state refuses `offset=`.
- **Rows are processed in any order**, each deleted in the transaction that
  processed it. On Postgres several workers take different rows
  (`FOR UPDATE SKIP LOCKED`).
- **An empty inbox does NOT mean caught up.** It means what was received has
  been processed. `caught_up()` answers the other question: everything the
  broker held at the current connection's greeting is in, and nothing more
  waits on the socket.
- **The inbox is a bounded receive window, not a backlog store.** The
  backlog stays in the log. At `inbox_max_bytes` (`INBOX_MAX_BYTES`, 64 MiB)
  or `inbox_max_rows` (None) of unprocessed rows, the receiver inserts
  nothing more and **closes its subscription**: a subscriber that only
  stopped reading would hold broker memory until `max_backlog` dropped it
  (§4). It reconnects from `last_received_offset + 1` once the inbox is below
  `inbox_resume_at` (`INBOX_RESUME_AT`, half) of each bound. The received
  position advances only to the last row inserted, so frames read past the
  bound come again. An empty inbox always takes one row, so a row larger
  than the bound is delivered rather than blocking for ever.
- **Startup decides from the durable window, by the same bounds.** After
  the saved identity and offset are checked against the greeting, the
  receiver counts this subscriber's unprocessed rows and bytes again,
  so processing during that connect is seen. At or over either high bound it
  starts paused, closes the checking subscription before `inbox()` returns,
  and reconnects once both counts are strictly below `inbox_resume_at` of
  their bound, recounted every `poll_every` because other processes may be
  the ones processing. Under both high bounds it starts active, in the band
  between low and high water too, and at the low-water mark exactly.
  `inbox_resume_at` governs only leaving a pause. The previous process's
  hysteresis cannot be rebuilt from thresholds, and none is stored: a
  receiver that stopped paused in the band restarts active and fills to the
  high bound, which the window allows anyway. Nothing the caller supplies
  sets the pause; `Inbox.paused` reports it. The receiver owns the checking
  socket before its task is scheduled, so an exit before the task first
  runs still closes it.
- **The pause is the receiver's state, so it is observed through a hook,
  not delivered as data.** `inbox(on_pause_change=)` is called once with
  the starting state before `inbox()` returns, then on each transition, in
  order and never with an unchanged value, synchronously in the receiver's
  task once `paused` holds the new value. Three alternatives were rejected.
  A pause event in `recv` would be data: it would occupy a place in the row
  order and need a transaction it does not have. A revision counter with a
  wait call is a second, competing way to read one boolean. A caller
  recomputing the state from counts would miss the crossing row and the
  oversized first row, which only the receiver sees. The cost of the hook
  is that the receiver waits for it, so it must be quick and non-blocking.
  Whatever it raises fails the inbox, at `inbox()` or from `recv`, rather
  than being swallowed; a status that silently stopped updating would be
  worse than none. Applications must not persist the value or feed it back:
  the next process decides again from the durable window.
- **A terminal receiver failure is observable without calling `recv`.**
  `inbox(on_receiver_error=)` calls a synchronous hook once with the exception,
  after storing it and waking waiting readers. Recoverable disconnects keep
  reconnecting without notifying it; startup errors and normal shutdown do not
  notify it either. The hook must be quick and non-blocking. Its exceptions are
  logged without escaping the receiver, preserving the original failure for
  `recv` after received rows are processed. The default, `None`, calls nothing.

The file `Cursor` (`connect(cursor=)`) stays the at-least-once option for a
consumer without a database: one file, no driver, right for an idempotent
consumer.

---

## Canonical runtime ownership

`create_app` constructs one FastAPI application. Its lifespan owns static and
registry-backed generations, admission, connections, writer drains, maintenance
and replication children. A mounted host enters that same lifespan explicitly.
The host runs one ASGI worker; shared storage locks refuse local alias owners,
not a distributed lease. Registry intent is durable before acknowledgement and
recovered before admission. One owner diffs immutable child identities, stops
and reaps removals before starting additions, and repeats on fresh state for
triggers during a pass. Construction/start failures retry with 0.5–30 second
backoff while desired; failed supervision cannot skip process reap or lock
release. Passes do not wait for readiness. A sidecar's first observed readiness
opens a generation's write gate; later unavailability fences that stream after
`readiness_timeout` since the last observed readiness. Watch ticks continue
during passes; retries and membership changes do not refresh grace. Missing
maintainers never fence writes. Per-stream `children_ready` covers all its
groups, while `/stats` counts and control capabilities report convergence and
failures without credentials or exception text. Offline excludes its generation
before final publication; shutdown fences before drain, stops all children once
before the offline loop, and starts none. The management contract and crash/recovery
ordering are in [API.md](API.md#dynamic-management). Delete holds the mutation
lock and removes only applied retirements or never-bound non-running intents.
Registry deletion and collection invalidation commit together; storage remains
the host's. Per-record ownership claims preserve shared locks. A separate
persistent high-water counter advances atomically with every revision write
and survives delete, fencing stale ETags across re-creation. Explicit registry
v4 migration initializes it before a broker can delete anything.

Subscriber checkpoints count outbound data frames across replay and live paths.
The positive interval is independent of commit grouping, queue sizes and inbox
processing. It introduces no await into atomic stream operations or the adjacent
frontier/fan-out join. Network send may complete synchronously, which is why an
explicit scheduling checkpoint is required.

## 7. Invariants

| | |
|---|---|
| **I1** | `StreamHandle._commit` and `_deliver` contain no `await`. Rows are queued in call order, committed in queue order on the stream's writer thread, and delivered — frontier and fan-out — in commit order. |
| **I2** | Joining the fan-out set and reading the frontier are adjacent statements. The replay range and the live queue partition the stream exactly. |
| **I3** | A message is durable before it is delivered, never after. |
| **I4** | What a subscriber receives is a contiguous prefix of the stream from where it subscribed, in increasing offset order. A drop ends it; nothing punches a hole in it. The order is CHECKED at the subscriber, not assumed — see below. |
| **I5** | Offsets are assigned once and never reused for the life of a log. Inherited from litelink, which owns the column. |
| **I6** | Every subscriber receives the identical frame bytes for a given offset — one `encode` call, shared — and a **replayed** frame is byte-identical to the live one it repeats, because both project through the log's declared column order. |

**I4's ordering on ONE connection is TCP's, and is not what `recv` checks.**
A subscription is one connection and TCP delivers a byte stream in order, so
frames on it cannot overtake each other. That part needs no guard, and storing
a consumer's offset and resuming from it is safe on that guarantee alone.

`Subscription.recv` compares each offset against the last anyway, for the two
places an offset arrives from somewhere TCP does not cover:

| what it catches | why TCP does not |
|---|---|
| **the catch-up join** | `_offset` is set by rows read from OBJECT STORAGE, and the first frame off the socket is compared against it. Two sources spliced into one stream, and the splice depends on `Catcher.start` and the server's replay window agreeing about an inclusive/exclusive boundary |
| **our own replay/live partition (I2)** | the server writes the replay and then the live queue onto one connection; TCP preserves the order they were *written*, not whether `_attach` picked the frontier correctly. An overlap repeats an offset |

The first is the only one reachable today. What both would otherwise be is
silent: processing a stream whose offsets went backwards means skipping data
once a cursor is involved. `<=` rather than `!= previous + 1`, because
litelink's offset space has legitimate gaps — a `restore` fences 2**20 of them,
or 2**40 with no WAL replica — so a jump forward is ordinary and only a step backwards is wrong.

It does **not** span a reconnect: a new `Subscription` starts with no previous
offset, so nothing is compared across the gap. The log is what makes resuming
safe there, not this check.

I1, I2 and the mechanisms behind I4 are checked by `tests/test_invariants.py`
against the source. I3 and I4 are checked end to end. I5 is litelink's.

---

## 8. Failure modes

| what happens | what the system does |
|---|---|
| a subscriber stops reading | its queue fills, it is dropped with 4429, everyone else is unaffected |
| a subscriber disconnects | the pump's race with `wait_closed` unwinds the handler; the set entry goes |
| a subscriber closes mid-replay | `close` drains what is in flight so the handshake completes. Without that, `websockets` pauses its reader at `max_queue` and the peer's Close is never read — measured at a full 10s `close_timeout` and a 1006 |
| the upstream feed drops | the producer's business — `examples/trades/producer.py` reconnects and the offsets simply continue |
| the server dies | subscribers see a reset; on restart they resume from their cursors and the log fills the gap |
| the log is full / the disk is full | `append` raises, `send` raises, **nothing is broadcast** — the failure is at the publisher, where it can be handled |
| a replay outruns `max_backlog` | the subscriber is dropped right after catching up. Size the two together (§4) |
| two servers write one log | unsupported; litelink has no cross-host writer lock, so stop the old writer before restoring (§8b) |
| the server is restored from a replica | offsets are fenced by litelink and jump; a consumer resuming into the fence gets `ahead` rather than silence |
| a publisher writes to a retired stream | refused with 4410 (`StreamRetired`); its readers are unaffected |
| a consumer was down past `max_replay` | refused with `too_old`; `catch_up=True` reads the gap from the published tables and then connects (§5) |
| a catching-up consumer has no credentials | `CatchUpUnavailable` at `connect`, naming the endpoint, the credential source, and four ways out |

---

## 8b. Recovering a server

`StreamHandle.restore(name, root=…, published=…)` stands a stream up on a box that
never held its log: litelink rebuilds it from its replicated WAL when there is
one, and otherwise from its published table alone (litelink 0.10), and the
result serves and appends like any other. Its schema and `sort_by` come from
the stream's metadata, exactly — an Iceberg schema keeps no Arrow field
metadata, where a binary column's encoding lives — and litelink checks them
against the replica or the table.

**`StreamHandle.open` opens an existing local log by default.** `initialization="create_if_absent"` permits
creation only when neither disk nor published prefix holds the stream. With neither
copy and no creation request it raises `FileNotFoundError`, naming where it looked.
`initialization="restore_published"` restores a published replica only when the local log is absent; it
does not imply creation. The default initialization is `"open_existing"`. `StreamHandle.restore` raises
`FileNotFoundError` on an empty prefix. Store errors propagate, never count as absence.

**`StreamHandle.open` refuses to create a stream where its published prefix already
holds it.** That means its metadata, its first log's table, or that log's WAL
replica, and the refusal is a `FileExistsError` naming `initialization="restore_published"` and `StreamHandle.restore`. It
looks only when the stream is not on this disk, with one metadata read and a
one-level listing. Creating an empty one there was the ordinary startup on a
box that lost its disk. Its first start of the broker uploaded the empty stream's
metadata over the copy. litestream 0.5.16 also does not refuse an empty
database behind an existing replica: it ships it as the replica's next
transaction, so every restore after that returns the empty stream.
Restoring, or starting afresh at another prefix, is the caller's choice.

**Offsets are fenced, not reissued**, and that is what makes the move safe for
consumers. litelink skips 2**20 past what a replica recorded, or 2**40 past what
the published table says the log issued — rows written after the last publish
are gone with the machine — so the restored stream resumes above anything the
dead machine may have served. No offset a consumer holds is ever
handed out again carrying different data — the one thing a resume cannot
survive. `recv` permits a forward jump for exactly this reason (I4).

**The fence is a million offsets wide, or a trillion without a replica, and it
does not strand anyone,
because `max_replay` counts ROWS rather than offset distance.** A consumer
150 rows behind a failed-over producer is 150 rows behind; measuring it as
1,048,746 was a property of the proxy, not of the work.

`max_replay` exists to bound what a replay costs, and that cost is rows.
Offset distance is a proxy for it and an exact one only while the offset space
is dense — which litelink's is not, by design: a `restore` fences 2**20
offsets that were never issued (2**40 with no WAL replica), and I4 already says a forward jump is
ordinary. So the distance check runs first, free, and only a subscribe it
would REFUSE pays to find out what the replay actually costs:

```
behind = frontier - requested            # free
if behind > max_replay:
    behind = rows the log holds from `requested` on    # ~30 ms, in a thread
    if behind > max_replay:  refuse
```

*Measured* at 30.8 ms over 1,000,000 rows in 59 files, and it scales with FILE
COUNT — roughly 0.4 ms each, because the manifests are read per file rather
than pruned. Affordable once per subscribe against a replay that costs 0.27 s
for 100,000 rows, and never paid by a consumer near the frontier.

An existing consumer therefore resumes from the cursor it already had, with a
default server and a plain `connect` — no raised bound, no `catch_up`.

| what is recovered | what is not |
|---|---|
| the published table in full, adopted via `version-hint.text` | the staging table — rebuilt EMPTY; its Parquet was on the dead machine |
| the unsealed tail and the band between `published_through` and `end_offset`, from the replicated `buffer.db` | rows appended inside the replication lag — served to callers, never shipped |

Nothing copies published files back into staging, so staging stays empty and
a replay without `replay_published=True` sees nothing below the buffer. With
it, the server reads history from the published table.

**A planned cutover loses nothing**: stop the writer, let the sidecar ship its
last frames, then restore. Only unplanned failover loses rows, and it loses
the ones the old box never managed to replicate.

### ⚠️ Two writers on one log corrupts it

The fence stops offsets being REUSED. Nothing stops the machine you are
failing over from, if it is still alive. litelink cannot detect a live writer
on another host — there is no lock that spans machines — and `restore`
succeeds against one.

*Measured*: a restore against a live primary returned a handle fenced
1,048,575 offsets above it. Both handles then appended (offset 202 on the
primary, 1048777 on the revived one — no collision, because the fence works),
and both published to the same table. Nothing refused, nothing warned.

**Stop the old producer before restoring.** This is an operational
requirement, not something either library enforces, and it is
[tracked upstream](https://github.com/nhobin219/litelink/issues/75).

**A planned move needs no fence: retire, then revive.** `StreamHandle.retire` fixes
the log's end — litelink stops appends and publishes every row before it — and
records it in the metadata. `StreamHandle.restore(..., revive=True)` then continues
the stream on its next log at exactly that end, on any box: nothing after it
was ever issued, so nothing is skipped, and nothing was left unpublished, so
nothing is lost. Until revived, a retired stream is served read-only, from its
published table.

---

## 9. Open

**A catch-up that does not re-read what it already has.** `catch_up` reads
the published tables from the consumer's offset each round, and a round that fails
after yielding rows starts the next above them — so nothing is re-delivered
WITHIN one `connect`. Across two, a consumer that died mid-catch-up starts
from its cursor again, which may be well below where it got to, because the
cursor only advances as rows are handled. That is the safe direction and it
costs a re-read; a consumer that cannot afford it should commit more often.

**Bytes, not messages, for `max_backlog`.** The queue is bounded in messages
because that is what it holds; an operator thinks in memory. A byte bound needs
the frame length per entry, which is one `len()` — the open question is whether
two bounds or one replaced bound.

**Arrow IPC as a negotiated wire format.** Measured: one IPC batch of 10,000
rows encodes 492x faster than 10,000 JSON frames and is 2.4x smaller (0.48 MB
against 1.13). That lands almost entirely on replay, which is the bulk path — a
live single row in a 1-row batch is mostly framing overhead. The cost is the
`wscat` affordance and a subscriber that needs pyarrow, so it would be
`?format=arrow` alongside the default rather than instead of it, with the
client unpacking batches transparently. Two encoders and two client paths is
the price; nobody has needed it yet.

**A consumer cursor that is not last-writer-wins.** `cursor_uri` ships one
integer to object storage on an interval so a consumer can resume on another
box, and two consumers sharing a key overwrite each other. That is documented
rather than solved: the fix is a compare-and-set, which S3 gained only
recently — and the failure it prevents is re-delivery, which is the safe direction.
A consumer that needs transactional processing can use `inbox` (§6c).

**Compression per stream rather than per connection.** permessage-deflate keeps
a compressor per connection, so a frame encoded once is compressed N times; the
default here is therefore off. A shared dictionary applied at `encode` would
restore the once-per-message property, at the cost of speaking something no
off-the-shelf client understands.
