"""Defaults for stream and client queue bounds; SPEC §4 names each queue.

Server queue settings live on StreamSpec or the StreamHandle constructor.
Client queues are configured where the client is created, for example
``publish(uri, max_in_flight=128)``. The broker owns its transport ceiling
and subscriber scheduling interval.
"""

from __future__ import annotations

from typing import Final

from litelink import LogConfig

MAX_REPLAY: Final = 100_000
"""How far back a subscribe may ask to resume from.

It bounds the server, not the log: a replay is a DuckDB scan in a worker
thread and a subscriber asking for ten million rows would hold one for
minutes. Past this, the answer is to read the log directly — which needs
nothing from streamcast and is what litelink is for.

**It is sized against `MAX_BACKLOG`, not independently.** A replay streams
while live messages queue behind it, so a subscriber that takes longer to
catch up than `MAX_BACKLOG` messages of live traffic is dropped the moment it
arrives, having done all the work. For narrow rows the defaults hold with
room: a replay of the benchmark's trade row runs at ~390,000 rows/s warm
(docs/SPEC.md §4, "Sizing"), so 100,000 messages is ~0.27 s, and a feed would
have to run above ~30,000 messages/s to put 8,192 messages into the queue in
that time.

**Wide rows replay far slower, and the margin shrinks with them.** A replay is
read in pages of `REPLAY_PAGE_BYTES`, and DuckDB decodes a whole Parquet row
group for each page that reaches into it. Measured on one machine, where the
benchmark's row ran at ~134,000 rows/s, 100,000 rows of ~1 KB replayed in
~1.8 s (~55,000 rows/s) and of ~8 KB in ~5.9 s (~17,000 rows/s), so a feed above ~4,500 or ~1,400 messages/s respectively
fills the default backlog before the replay ends, and the subscriber is
dropped with `TooSlow` having done all the work. Raise one and check the other.
"""


SUBSCRIBER_YIELD_EVERY: Final = 64
"""Data frames a subscriber is sent before its task yields to the event loop.

A send to a writable transport need not suspend at all, so without an explicit
checkpoint one subscriber drains its whole ready replay or backlog in one turn,
and every publisher's acknowledgement and every other connection waits behind
it. Batched, so fairness does not cost a task switch per row; replay and live
delivery share one count. `BrokerConfig(subscriber_yield_every=)` sets it per
broker. 64 is provisional: the measurement that chooses it is not made yet.
"""

MAX_BACKLOG: Final = 8_192
"""Messages a subscriber may fall behind before it is dropped.

Counted in MESSAGES, not bytes, because that is what the queue holds — a
pointer to a frame every subscriber shares. A backlog is ~8 bytes per
subscriber per queued message plus one copy of each frame, so 8,192 across 200
subscribers is ~13 MB of pointers over whatever the frames themselves weigh.
Size it in bytes by multiplying by your own message size; there is no setting
that does it for you, because the library never sees a typical message until
it is running.
"""

MAX_INBOUND: Final = 65_536
"""Rows a durable stream may have queued for commit before a send waits.

The inbound twin of `max_backlog`. Every publisher on a stream feeds one
writer thread; if the disk falls behind, rows queue in memory, and without a
bound they queue until the broker is out of it. At the bound a `send` waits
for room — a remote publisher's connection stops being read, and TCP holds
the publisher back — rather than anything being refused. Per stream, across
all its publishers.
"""

MAX_IN_FLIGHT: Final = 64
"""Publish frames a connection may have unanswered — both ends' default.

The client's window: enough that a publisher calling `submit` keeps the
server's writer fed, so its rows group into one commit rather than one round
trip each; few enough that a dropped connection leaves a short tail to check
on reconnect (`docs/SPEC.md` §6b). The server's bound: how many replies it
will owe one connection before it stops reading it — backpressure at the
socket, not an error. `BrokerConfig` take one int or a map choosing the
window for connections to each served stream; it is not a stream-wide total.
The two ends share a default.
"""

MAX_MESSAGE_BYTES: Final = 2**20
"""Bytes one publish frame to a stream may carry, as the server receives it.

the runtime's default, and websockets' own `max_size` default, so a server that
sets neither behaves as it did before the per-stream form existed. The frame,
not the rows decoded from it: the frame is what the server holds in memory
before anything is checked, and its UTF-8 length is what a publisher can
measure before sending.

**Per stream, because rows are.** One server often carries small control
rows beside a stream of large text rows; a single limit has to fit the
largest, and then every stream takes frames that large. The transport's own
limit (`max_size`) is the largest stream's, so it still bounds what one frame
can hold in memory; each stream then refuses what is over its own.

**Refused as websockets refuses a frame over `max_size`**: the connection
is closed with 1009, its reason naming both sizes. One refusal whichever
stream's limit is the transport's, where a per-frame error would have
differed between the largest stream (a close, from websockets) and the rest.
A stream below the transport's limit answers the frames before the refused
one first; over the transport's own, websockets closes at once, as it
always has.
"""

MAX_TAIL: Final = 1_000_000
"""Rows a snapshot or live view will hold from the broker, in memory.

What the published tables do not hold yet is read off the socket and kept; it
stays small while publishing keeps up. Past this, a snapshot is refused and a
live view stops, each saying the published tables are too far behind, rather
than the reader running out of memory waiting on a publisher that has
stalled. Counted in rows read, not offset distance, which a restore fence
stretches by 2**20, or 2**40 with no WAL replica.
"""

PAGE_BYTES: Final = LogConfig().target_row_group_size
"""Arrow bytes a catch-up reads from a published table in one query, at most.

What `page_bytes=` bounds, on `connect(catch_up=True)`, `StreamHandle.live` and
`Snapshot.rows`: a page is one `ORDER BY` query over a range of offsets,
which DuckDB sorts and hands back whole before its first row, so a page is
what a catch-up holds at once. The rows it is turned into weigh a multiple of
it as Python objects, which is the caller's to allow for.

litelink's default row group (`LogConfig.target_row_group_size`, 64 MiB of
Arrow), and taken from litelink rather than chosen here. It is the unit a
published file is sorted and written in, so an offset range of this size
reads one or two row groups rather than a sliver of many. It is also what a
log's own compaction holds at a time (about 2.5x it at the peak, by
litelink's measurement), so a process already sized for writing a stream is
sized for reading one back. litelink's default rather than the table's own
setting, because the reader is not the writer and does not know it.
"""

PAGE_ROWS: Final = None
"""Rows in one catch-up query, at most, besides `PAGE_BYTES`: none by default.

What `page_rows=` adds: a page ends at whichever budget it reaches first. A
row count alone cannot bound memory, because rows have no bounded width (a
million 10 KB rows is 10 GB), so bytes are the budget and this is a ceiling
for a caller whose cost is per row rather than per byte. With both None a
page is the whole range, one query, and nothing bounds it.
"""


REPLAY_PAGE_BYTES: Final = 16 * 2**20
"""Arrow bytes one page of a broker's replay holds, at most: 16 MiB.

A replay is read in pages of offsets, each one scan, and each page is cut by
the bytes of the rows in it (`_log._paged`): a plan query reads every row's
offset and Arrow width first, and a page takes the rows that fit. So a page
holds at most this much Arrow, or one row wider than it, whatever the rows'
widths; what one replay holds at a time is a page — its sort in DuckDB, its
Arrow and the dicts made from it — rather than its whole range. Measured on
100,000-row replays of a 120,000-row log, peak RSS above idle fell from 0.4
GiB to 0.14 GiB with ~1 KB rows and from 2.1 GiB to 0.3-0.4 GiB with ~8 KB
rows; and on 2,000 rows of ~2 KB followed by 1,000 of ~256 KB, from 1.2-1.3
GiB to 0.5-0.6 GiB, with no page over 16 MiB (docs/SPEC.md §5, "The
replay").

**What it does not bound** is DuckDB's own working memory — it decodes a
whole Parquet row group (64 MiB of Arrow by litelink's default) for any page
that touches it, once per thread, and caches what it read unless
`DuckDBPolicy(memory_cache=False)` — and litelink's unsealed buffer, which a
scan reaching the buffer registers whole from the staging boundary up. That
tail is shared by every query on the handle rather than paid per replay, and
it is bounded by the seal threshold only while a maintainer keeps sealing.
A true bound on one sorted scan needs a row- or byte-capped reader from
litelink (nhobin219/litelink#235).

**Smaller than a catch-up's `PAGE_BYTES`, because the broker is shared.** A
catch-up's page is one consumer's memory; a replay's is the broker's, once per
subscriber replaying at the time, and every publisher's connection rides on
the broker staying up. The cost is time: a page smaller than a row group
decodes it again for each, and the plan decodes it once more. Measured: an
8 KB replay took 5.8-6.2 s against 3.3-3.5 s in one scan; 1 KB, 1.7-1.8 s
against 1.3 s.
Sized from the last page's average row instead, with no plan, the same 8 KB
replay at 8, 16, 32 and 64 MiB took 9.0, 5.8, 4.4 and 3.5 s, holding 0.24,
0.29, 0.38 and 0.45 GiB above idle: 16 MiB halves the slowdown 8 MiB costs,
for a fifth more memory, and the larger budgets buy less time for each MiB
they add.

Not a setting: a module constant, which a test may patch on `_log`.
"""


def pages(page_bytes: int | None, page_rows: int | None) -> None:
    """Refuse a page budget that is not a positive int or None, at the call."""
    for keyword, value in (("page_bytes", page_bytes), ("page_rows", page_rows)):
        if value is None:
            continue

        if not isinstance(value, int) or isinstance(value, bool) or value < 1:
            msg = f"{keyword}={value!r}: a budget is an int of at least 1, or None"
            raise ValueError(msg)


DEDUPE_WINDOW: Final = 64
"""Committed ranges an exactly-once stream remembers per publisher, in memory.

What answers a resent duplicate below the publisher's last seq with the
offset it was first appended at (`_dedupe`). Matches the default
`MAX_IN_FLIGHT`; a larger window or cache eviction can leave a duplicate
without a remembered offset, but never causes it to be appended again.
About 1.5 KiB per cached publisher. Not stored: after a restart a duplicate below the last seq
is answered with `null`.
"""

MAX_PUBLISHERS: Final = 4_096
"""Publishers per exactly-once stream whose marks the broker caches.

Past it the least recently active is evicted and re-read from the table by
key at its next row, so the bound costs a lookup, never correctness: the
table in the log's buffer is the truth. About 2 KiB each with its ranges, so
about 8 MiB per stream at the default.
"""

INBOX_MAX_BYTES: Final = 64 * 2**20
"""Bytes of received, unprocessed rows a subscriber's inbox holds before the
library stops receiving (`streamcast.inbox(..., inbox_max_bytes=)`).

The inbox is a bounded receive window, not a backlog store: the backlog stays
in the log, durable and published, and is read again from the received
position. 64 MiB is 64 frames at the broker's 1 MiB `max_size`, so a stream of
the largest rows still has a working window, and about 65,000 rows at 1 KB,
enough to keep a processor fed across a reconnect. Counted as the stored JSON
text's UTF-8 length.
"""

INBOX_RESUME_AT: Final = 0.5
"""The low-water mark: receiving resumes once the inbox is below this
fraction of each of its bounds. Half, so a subscriber held at its bound does
not reconnect once per processed row."""

SEND_BATCH: Final = 100
"""Pending outbox rows sent as one frame, `[first_seq, [rows]]`."""

POLL_EVERY: Final = 1.0
"""Seconds between an outbox's or an inbox's looks at its own tables, for
rows another process's transaction committed or deleted."""

BACKOFF: Final = (0.5, 1.0, 2.0, 5.0, 10.0)
"""Seconds before each reconnect of an outbox's sender or an inbox's
receiver; the last repeats."""

__all__ = [
    "BACKOFF",
    "DEDUPE_WINDOW",
    "INBOX_MAX_BYTES",
    "INBOX_RESUME_AT",
    "MAX_BACKLOG",
    "MAX_INBOUND",
    "MAX_IN_FLIGHT",
    "MAX_MESSAGE_BYTES",
    "MAX_PUBLISHERS",
    "MAX_TAIL",
    "PAGE_BYTES",
    "PAGE_ROWS",
    "POLL_EVERY",
    "REPLAY_PAGE_BYTES",
    "SEND_BATCH",
    "pages",
]
