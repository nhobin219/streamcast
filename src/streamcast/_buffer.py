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
  are ones the next minute needs back. `vacuum` runs it only when the copy is
  small or the file has outgrown the stream.

**The disk's bound comes before the stall's.** A writer that always has rows
queued seldom lets go of the lock, so a step can wait seconds for it. A pass that
kept its steps small regardless would free less than arrives and grow the file for
ever. So `evict` weighs what arrives while it runs, and deletes twice that.
"""

from __future__ import annotations

import sqlite3
from collections import deque
from contextlib import closing
from time import monotonic, sleep
from typing import TYPE_CHECKING, Final
from weakref import WeakKeyDictionary

if TYPE_CHECKING:
    import litelink

CHUNK_BYTES: Final = 2 * 1024 * 1024
"""How many bytes of rows one `DELETE` takes while the pass keeps up.

Bytes rather than rows, because that is what the time it holds the lock follows:
measured at 6 to 19 ms for 2 MiB, whether in rows of 200 bytes or of 64 KiB."""

KEEP_UP: Final = 2
"""How many times what arrives during a pass the pass deletes.

More than once is what bounds the buffer: a pass can leave at most half of what
it deleted, and what arrived in its last step. Twice leaves steps at `CHUNK_BYTES`
until rows arrive at half the rate those delete at."""

PAUSE_MOST: Final = 0.1
"""The longest wait between two steps. SQLite tries a held lock again at least
every 100 ms, so by then an append that was waiting has had its turn."""

PEAKS: Final = 5
"""How many passes that deleted `vacuum` looks back over for the size a stream
needs: about five minutes at the default cadences."""

_peaks: Final[WeakKeyDictionary[litelink.WriteHandle, deque[int]]] = WeakKeyDictionary()
"""What each open log's buffer weighed just before its last `PEAKS` passes that
deleted, which is where it is largest. In memory: a role that restarts waits for
as many more before it judges, which costs disk for a few minutes and nothing
else."""


def evict(log: litelink.WriteHandle) -> int:
    """Delete the buffer rows the published table holds, in short steps. Returns
    the end of the range it covered, exclusive.

    **Lowest offsets first, and each step is a commit of its own**, so a pass
    that dies between two leaves what litelink always leaves: a buffer missing a
    prefix that the published table holds. The next pass starts from whatever
    row is then the lowest.

    litelink decides what may go, on every step. The bound given it only ever
    narrows that, so a wrong one here could delay a deletion and never cause one.

    **Between steps it waits as long as the step took**, up to `PAUSE_MOST`. An
    append waiting for the lock polls for it, so steps run back to back could
    pass the lock between themselves and leave it waiting. A step's time includes
    its own wait for the lock, which litelink does not report apart. That is most
    of it when the writer always has rows queued, and such a writer needs no
    pause to get the lock back.

    **A pass that falls behind takes larger steps.** Each is `CHUNK_BYTES`, or
    whatever brings the pass to `KEEP_UP` times the bytes that have arrived since
    it began, if that is more. So a longer wait for the lock makes a longer
    delete, never a longer backlog. It is judged by what arrives rather than by
    a deadline because a publication outage leaves a backlog that takes minutes
    to delete at any rate: with a deadline the last of it would go in one
    `DELETE`, long enough to fail the appends waiting for it.
    """
    # Read once: rows published while this runs are the next pass's, which is
    # what makes this one end.
    stop = log.published_through() + 1
    with closing(_read_only(log)) as db:
        first = _lowest(db)
        if first is None or first >= stop:
            return stop

        weight = _weight(db)
        [(last,)] = _all(db, "SELECT max(litelink_offset) FROM buffer")
        held, _size = _pages(db)
        _peaks.setdefault(log, deque(maxlen=PEAKS)).append(held)
        came = gone = 0
        while first is not None and first < stop:
            size, last = _arrived(db, weight, last)
            came += size
            budget = max(CHUNK_BYTES, KEEP_UP * came - gone)
            end, size = _step(db, weight, first, stop, budget)
            started = monotonic()
            log.evict("buffer", end_offset=end)
            sleep(min(monotonic() - started, PAUSE_MOST))
            gone += size
            before, first = first, _lowest(db)
            # litelink can hold back rows that are published: with no staging
            # file left to prove it, they stay until the next one is sealed.
            # Every further step would delete nothing either.
            if first == before:
                break

    return stop


def vacuum(log: litelink.WriteHandle) -> None:
    """Return the free pages of `buffer.db` to the disk when that is cheap, or
    when the file has outgrown the stream.

    SQLite reuses the pages a delete frees before it grows the file, so without
    a vacuum the file stays at the most the buffer ever held at once. That is the
    size a steady stream needs again within the minute, and more than it needs
    after a publication outage. A log with `vacuum_free_ratio` set is vacuumed at
    that free share instead. Otherwise it is when either holds:

    - **What is left weighs no more than a step**, so the copy holds the lock no
      longer than a delete does. This is a slow stream after each deletion, and
      any stream that stops.
    - **The file is over twice what the buffer held** at its largest in the last
      `PEAKS` passes that deleted. On a busy stream the copy is the seconds of rows not yet
      published, and appends wait for all of it: measured at about 0.5 s for
      30 MiB. That is paid once per outage, because the file has to outgrow the
      stream again before the next.

    A free share cannot tell those apart by itself. A steady stream's file is up
    to 94% free after each deletion, and one three times too large for its
    stream can be less.

    litelink adds its own floor to every case: it never vacuums for less than
    8 MiB. With WAL replication the free pages are replicated too, so a restore
    downloads a file up to twice the size the stream needs, and one of the
    outage's size until the vacuum after it.
    """
    ratio = log.config.vacuum_free_ratio
    if ratio is None:
        with closing(_read_only(log)) as db:
            held, size = _pages(db)

        peaks = _peaks.get(log, ())
        outgrown = len(peaks) == PEAKS and size > 2 * max(peaks)
        if held > CHUNK_BYTES and not outgrown:
            return

        ratio = 0.0

    log.reclaim("buffer", min_free_ratio=ratio)


def _step(
    db: sqlite3.Connection, weight: str, first: int, stop: int, budget: int
) -> tuple[int, int]:
    """Where the next `DELETE` ends, exclusive, and what it takes: `budget` bytes
    of rows from `first`, or one row that is wider.

    The rows are weighed one by one, because the mean of the buffer says nothing
    of the ones at its front: newer rows, or rows not published yet, may be a
    thousandth of their width. It reads about what the delete is going to
    overwrite, and holds no lock.
    """
    taken = 0
    with closing(
        db.execute(
            f"SELECT litelink_offset, {weight} FROM buffer"
            " WHERE litelink_offset >= ? AND litelink_offset < ?"
            " ORDER BY litelink_offset",
            (first, stop),
        )
    ) as rows:
        for offset, size in rows:
            if taken and taken + size > budget:
                return offset, taken

            taken += size

    return stop, taken


def _arrived(db: sqlite3.Connection, weight: str, last: int) -> tuple[int, int]:
    """The bytes of rows appended after `last`, weighed as `_step` weighs them,
    and the newest of them. One statement, so that a row is counted once."""
    sql = (
        f"SELECT ifnull(sum({weight}), 0), ifnull(max(litelink_offset), ?)"
        " FROM buffer WHERE litelink_offset > ?"
    )
    return db.execute(sql, (last, last)).fetchall()[0]


def _weight(db: sqlite3.Connection) -> str:
    """One row's bytes, as SQL: its columns, and 16 for its offset and header, so
    that a row of nulls still counts."""
    columns = [
        column.replace('"', '""')
        for _, column, *_ in _all(db, "PRAGMA table_info(buffer)")
        if column != "litelink_offset"
    ]
    sizes = (f'ifnull(length(CAST("{column}" AS BLOB)), 0)' for column in columns)
    return " + ".join(["16", *sizes])


def _read_only(log: litelink.WriteHandle) -> sqlite3.Connection:
    """litelink's own table, because its public surface does not say what is
    needed: `coverage()` reports the buffer above the staging table, and the
    rows to delete are below that."""
    uri = log.databases[0].resolve().as_uri() + "?mode=ro"
    return sqlite3.connect(uri, uri=True)


def _all(db: sqlite3.Connection, sql: str) -> list[tuple]:
    # `fetchall`, so no statement stays open holding a snapshot: that would keep
    # the WAL from being reused for as long as the pass runs.
    return db.execute(sql).fetchall()


def _lowest(db: sqlite3.Connection) -> int | None:
    """The lowest offset buffered, or None when the buffer is empty."""
    return _all(db, "SELECT min(litelink_offset) FROM buffer")[0][0]


def _pages(db: sqlite3.Connection) -> tuple[int, int]:
    """The bytes of `buffer.db` in use, and the bytes it takes."""
    size, pages, free = (
        _all(db, f"PRAGMA {name}")[0][0]
        for name in ("page_size", "page_count", "freelist_count")
    )
    return size * (pages - free), size * pages
