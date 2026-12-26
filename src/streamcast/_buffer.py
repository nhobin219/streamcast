"""Free a log's buffer while limiting stalls for its publishers.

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
  are ones the next minute needs back. By default `vacuum` requests it when
  the preflight estimates a small copy or the file has outgrown the stream.

**The disk's bound comes before the stall's.** A writer that always has rows
queued seldom lets go of the lock, so a step can wait seconds for it. A pass that
kept its steps small regardless would free less than arrives and grow the file for
ever. So `evict` grows its steps as rows arrive, then drains the remaining
published prefix in one delete if the pass uses up its time for small steps.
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

Twice leaves steps at `CHUNK_BYTES` until rows arrive at half the rate those
delete at. This is a pacing target: contention can last past the next step,
and only a finite prefix is eligible for deletion in this pass."""

STEP_TIME: Final = 20.0
"""Seconds a pass spends trying paced deletes before asking litelink to finish
in one acquisition. Two default clean intervals give a delayed publication
more time to drain in short steps while limiting how long pacing postpones
completion of the prefix and staging cleanup. An in-flight delete and the
final delete can run past it."""

PAUSE_MOST: Final = 0.1
"""The longest wait between steps. SQLite's busy handler backs off by up to
100 ms, so this gives a waiting append a chance to retry."""

PEAKS: Final = 5
"""How many passes that deleted `vacuum` looks back over for the size a stream
needs: about five minutes at the default cadences."""

_peaks: Final[WeakKeyDictionary[litelink.WriteHandle, deque[int]]] = WeakKeyDictionary()
"""What each open log's buffer weighed just before its last `PEAKS` passes that
deleted. The overgrown-file test needs a full history after a role restart."""


def evict(log: litelink.WriteHandle) -> int:
    """Delete the buffer rows the published table holds, in short steps. Returns
    the end of the range it covered, exclusive.

    **Lowest offsets first, and each step is a commit of its own**, so a pass
    that dies between two leaves what litelink always leaves: a buffer missing a
    prefix that the published table holds. The next pass starts from whatever
    row is then the lowest.

    litelink decides what may go, on every step. The bound given it only ever
    narrows that, so a wrong one here could delay a deletion and never cause one.

    **Between steps it waits as long as the step took**, up to `PAUSE_MOST` and
    the time left in the pacing window. An append waiting for the lock polls for
    it, so steps run back to back could pass the lock between themselves and
    leave it waiting. litelink reports one duration for the lock wait and delete.

    **A pass that falls behind takes larger steps.** Each targets `CHUNK_BYTES`,
    or whatever brings the pass to `KEEP_UP` times the bytes that have arrived
    since it began, if that is more. The arrival estimate uses rows already
    appended, so it cannot account for time waiting for the next lock.
    After `STEP_TIME` the cleaner finishes the captured prefix in one delete.
    That can stall appends for as long as the remaining rows take to free, but
    the alternative under sustained lock contention is a growing backlog.
    """
    # Read once: rows published while this runs are the next pass's, which is
    # what makes this one end.
    stop = log.published_through() + 1
    deadline = monotonic() + STEP_TIME
    with closing(_read_only(log)) as db:
        first = _lowest(db)
        if first is None or first >= stop:
            return stop

        weight = _weight(db)
        [(last,)] = _all(db, "SELECT max(litelink_offset) FROM buffer")
        held, _size = _pages(db)
        initial = first
        came = gone = 0
        while first is not None and first < stop:
            if monotonic() >= deadline:
                log.evict("buffer", end_offset=stop)
                first = _lowest(db)
                break

            size, last = _arrived(db, weight, last)
            came += size
            budget = max(CHUNK_BYTES, KEEP_UP * came - gone)
            end, size = _step(db, weight, first, stop, budget)
            started = monotonic()
            log.evict("buffer", end_offset=end)
            finished = monotonic()
            sleep(min(finished - started, PAUSE_MOST, max(0.0, deadline - finished)))
            gone += size
            before, first = first, _lowest(db)
            # litelink can hold back rows that are published: with no staging
            # file left to prove it, they stay until the next one is sealed.
            # Every further step would delete nothing either.
            if first == before:
                break

        if first != initial:
            _peaks.setdefault(log, deque(maxlen=PEAKS)).append(held)

    # A missing proof can leave rows below the watermark. Give staging back
    # only the part we actually drained, even after the full-prefix delete.
    return stop if first is None else min(stop, first)


def vacuum(log: litelink.WriteHandle) -> None:
    """Return the free pages of `buffer.db` to the disk when that is cheap, or
    when the file has outgrown the stream.

    SQLite reuses the pages a delete frees before it grows the file, so without
    a vacuum the file stays at the most the buffer ever held at once. That is the
    size a steady stream needs again within the minute, and more than it needs
    after a publication outage. A log with `vacuum_free_ratio` set is vacuumed at
    that free share instead. Otherwise it is when either holds:

    - **The preflight estimates no more than a step of live pages**. This
      read runs before litelink acquires the vacuum lock, so a busy writer can
      grow the live allocation past 2 MiB between the check and the copy.
      Appends then wait for the larger live-page copy under the write lock.
    - **The file is over twice what the buffer held** at its largest in the last
      `PEAKS` passes that deleted. Appends wait while the vacuum copies the
      live pages. Later passes reuse the space up to the observed high-water
      allocation, so it takes another increase relative to recent live sizes
      to trigger this condition again.

    The free share also varies with how many rows are waiting for publication,
    so recent live allocations identify how much space the stream usually needs.

    litelink adds its own floor to every case: it never vacuums for less than
    8 MiB of free pages. With WAL replication a restore downloads the free
    pages too, including the allocation a publication outage leaves on disk
    until a vacuum runs.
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
    overwrite and finishes before the delete asks for the write lock.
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
    """Estimate a row's bytes as SQL. Every column takes at least one serial-type
    byte, including NULLs. The fixed allowance covers the offset and record
    framing, including the header-size varint."""
    columns = [
        column.replace('"', '""')
        for _, column, *_ in _all(db, "PRAGMA table_info(buffer)")
        if column != "litelink_offset"
    ]
    sizes = [
        str(16 + len(columns)),
        *(f'ifnull(length(CAST("{column}" AS BLOB)), 0)' for column in columns),
    ]
    # SQLite accepts more columns in a table than terms in a flat sum.
    # Group the additions so weighing a wide schema stays under its depth limit.
    terms_per_group = 256
    while len(sizes) > terms_per_group:
        sizes = [
            f"({' + '.join(sizes[start : start + terms_per_group])})"
            for start in range(0, len(sizes), terms_per_group)
        ]

    return " + ".join(sizes)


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
