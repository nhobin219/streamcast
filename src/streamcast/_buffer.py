"""Freeing a log's buffer without stopping its publishers.

SQLite has one writer at a time, so whatever the clean role does to `buffer.db`
is time in which no append commits and no publisher is answered. Both of its
steps on the buffer are litelink's, and litelink leaves how long each may hold
the write lock to its caller:

- **`evict("buffer")` is one `DELETE`** over everything published since the last
  one, which on a flushing log is a minute of rows. It costs more than its row
  count suggests: Debian's SQLite, which the published image runs, is built with
  `SECURE_DELETE`, so every freed page is overwritten through the WAL. `evict`
  asks for it about 2 MiB at a time.
- **`reclaim("buffer")` is a `VACUUM`**, which copies every live page while it
  holds the lock. On a stream that is still being written, the pages it returns
  are ones the next minute needs back. `vacuum` runs it only when there is
  little left to copy.
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from time import monotonic, sleep
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    import litelink

CHUNK_BYTES: Final = 2 * 1024 * 1024
"""How much of `buffer.db` one `DELETE` frees, on average.

Bytes rather than rows, because the time a delete takes follows what it
overwrites, and one stream's rows are a hundred bytes where another's are a
megabyte."""

CHUNK_ROWS: Final = 1000
"""The most offsets one `DELETE` covers, whatever they weigh. It also bounds a
chunk on a log with a gap in its offsets, where the mean row looks smaller than
it is."""

VACUUM_FREE: Final = 0.95
"""The free share of `buffer.db` at which it is vacuumed, on a log whose
`vacuum_free_ratio` is unset.

What a vacuum copies is the live share, so this keeps the copy to a twentieth of
the file, and the file has to grow twentyfold before the next. A stream written
at a steady rate stays below it at the default cadences: a file sized for about
85 seconds of rows always keeps the newest 5 to 25 seconds, so at most about
0.94 of it is free. One that goes quiet, or has caught up after a long publish
outage, passes it."""


def evict(log: litelink.WriteHandle) -> int:
    """Delete the buffer rows the published table holds, in short steps. Returns
    the end of the range it covered, exclusive.

    **Lowest offsets first, and each step is a commit of its own**, so a pass
    that dies between two leaves what litelink always leaves: a buffer missing a
    prefix that the published table holds. The next pass starts from whatever
    row is then the lowest.

    litelink decides what may go, on every step. The bound given it only ever
    narrows that, so a wrong one here could delay a deletion and never cause one.

    Between steps it waits as long as the step took. An append waiting for the
    lock polls for it, so steps run back to back could pass the lock between
    themselves and leave it waiting. At most half the pass is therefore spent
    holding the lock. That is fast enough: a minute of rows at 1,556 a second
    measured about 10 seconds, waits included, and one broker takes about 2,200 a
    second at most.
    """
    # Read once: rows published while this runs are the next pass's, which is
    # what makes this one end.
    stop = log.published_through() + 1
    uri = log.databases[0].resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        before = None
        while (held := _held(db)) is not None:
            first, chunk = held
            # litelink can hold back rows that are published: with no staging
            # file left to prove it, they stay until the next one is sealed.
            # Every further step would delete nothing either.
            if first >= stop or first == before:
                break

            before = first
            started = monotonic()
            log.evict("buffer", end_offset=min(first + chunk, stop))
            sleep(monotonic() - started)

    return stop


def _held(db: sqlite3.Connection) -> tuple[int, int] | None:
    """The lowest offset buffered and how many offsets weigh `CHUNK_BYTES`, or
    None when the buffer is empty.

    Off litelink's own table, read-only, because its public surface does not say:
    `coverage()` reports the buffer above the staging table, and the rows to
    delete are below that.
    """
    # `fetchall`, so no statement stays open holding a snapshot: that would keep
    # the WAL from being reused for as long as the pass runs.
    [(first, last)] = db.execute(
        "SELECT (SELECT min(litelink_offset) FROM buffer),"
        " (SELECT max(litelink_offset) FROM buffer)"
    ).fetchall()
    if first is None:
        return None

    size, pages, free = (
        db.execute(f"PRAGMA {name}").fetchall()[0][0]
        for name in ("page_size", "page_count", "freelist_count")
    )
    # Offsets are dense, so their span counts the rows without reading them.
    mean = size * (pages - free) // (last - first + 1)
    return first, min(CHUNK_ROWS, max(1, CHUNK_BYTES // max(1, mean)))


def vacuum(log: litelink.WriteHandle) -> None:
    """Vacuum `buffer.db` once nearly all of it is free.

    **Nothing is lost by waiting.** SQLite reuses the pages a delete frees before
    it grows the file, so without a vacuum the file stops at the most the buffer
    ever held at once: about 85 seconds of arrivals while publishing keeps up,
    and the whole backlog after an outage. The vacuum is for giving that backlog
    back.
    """
    ratio = log.config.vacuum_free_ratio
    log.reclaim("buffer", min_free_ratio=VACUUM_FREE if ratio is None else ratio)
