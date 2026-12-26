"""The clean role on `buffer.db`: published rows leave it, and appends go on.

SQLite has one writer, so each of these is about how long the role may hold it
and what it leaves if it stops part way. The interleavings are forced from
`_buffer.sleep`, which `evict` calls after each paced delete, and from
`around_deletes`, where a delete waits for the lock.
"""

from __future__ import annotations

import contextlib
import sqlite3
from datetime import timedelta
from itertools import accumulate
from typing import TYPE_CHECKING

import litelink
import pyarrow as pa
import pytest

from streamcast import _buffer, _maintain, _schema

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

SCHEMA = pa.schema(
    [pa.field("n", pa.int64(), nullable=False), pa.field("body", pa.string())]
)

# The floor below which litelink never vacuums is 8 MiB, so a test about the
# ratio has to free more than that. Few and wide, which keeps it in milliseconds.
WIDE = 64 * 1024


ROW = 100 + 6 + 16 + 2
"""What `_buffer` weighs one of `rows` at: its body, its number, and the row."""


def rows(count: int, width: int = 100) -> list[dict]:
    # Offset by a constant, so that every row of one width weighs the same.
    return [{"n": 100_000 + i, "body": "x" * width} for i in range(count)]


def steps_of(monkeypatch, count: int) -> None:
    monkeypatch.setattr(_buffer, "CHUNK_BYTES", count * ROW)


@pytest.fixture
def make(tmp_path, monkeypatch):
    monkeypatch.setattr(_buffer, "monotonic", lambda: 0.0)
    with contextlib.ExitStack() as stack:

        def new(**config) -> litelink.WriteHandle:
            return stack.enter_context(
                litelink.new(
                    tmp_path,
                    "trades",
                    schema=SCHEMA,
                    config=litelink.LogConfig(**config),
                )
            )

        yield new


def publish(log: litelink.WriteHandle) -> None:
    log.seal(flush=True)
    log.publish(flush=True)


def database(log: litelink.WriteHandle) -> Path:
    return log.databases[0]


def query(log: litelink.WriteHandle, sql: str) -> list[tuple]:
    uri = f"{database(log).as_uri()}?mode=ro"
    with contextlib.closing(sqlite3.connect(uri, uri=True)) as db:
        return db.execute(sql).fetchall()


def buffered(log: litelink.WriteHandle) -> list[int]:
    """The offsets physically in `buffer.db`, sealed or not."""
    found = query(log, "SELECT litelink_offset FROM buffer ORDER BY 1")
    return [offset for (offset,) in found]


def pages(log: litelink.WriteHandle) -> int:
    """The database's length, wherever its newest pages are: a checkpoint
    decides when the file itself catches up."""
    return query(log, "PRAGMA page_count")[0][0]


def between_deletes(monkeypatch, hook: Callable[[], None]) -> None:
    monkeypatch.setattr(_buffer, "sleep", lambda _seconds: hook())


def around_deletes(
    monkeypatch, log: litelink.WriteHandle, wait: Callable[[], None]
) -> list[int]:
    """Runs `wait` where a delete waits for the write lock: after the pass has
    chosen its rows and before they go. Returns the list each delete adds the
    rows it took to."""
    steps = []
    delete = log.evict

    def evict(table: str, *, end_offset: int) -> None:
        if table == "buffer":
            wait()

        before = len(buffered(log))
        delete(table, end_offset=end_offset)  # ty: ignore[invalid-argument-type]
        if table == "buffer":
            steps.append(before - len(buffered(log)))

    monkeypatch.setattr(log, "evict", evict)
    return steps


def test_published_rows_leave_in_steps_that_let_an_append_in(make, monkeypatch):
    """Every published row goes, no other does, and the write lock is free
    between two deletes: an append does not wait for the whole pass."""
    # Not a divisor of the rows, so the last step would overrun if it could.
    steps_of(monkeypatch, 300)
    log = make()
    log.extend(rows(1_000))
    publish(log)
    log.extend(rows(50))
    left = []

    def look() -> None:
        # `timeout=0`: a lock still held is an error here rather than a wait.
        with contextlib.closing(sqlite3.connect(database(log), timeout=0)) as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("ROLLBACK")

        left.append(len(buffered(log)))

    between_deletes(monkeypatch, look)
    _maintain.ROLES["clean"](log, False)

    assert left == [750, 450, 150, 50]
    assert buffered(log) == list(range(1_001, 1_051))


def test_a_step_is_bounded_in_bytes(make, monkeypatch):
    """A row can be a megabyte, and a delete's cost is what it overwrites."""
    log = make()
    log.extend(rows(200, WIDE))
    publish(log)
    left = [200]
    between_deletes(monkeypatch, lambda: left.append(len(buffered(log))))
    _buffer.evict(log)

    steps = [before - after for before, after in zip(left, left[1:], strict=False)]
    assert sum(steps) == 200
    assert max(steps) * WIDE <= _buffer.CHUNK_BYTES


def test_a_step_is_sized_by_the_rows_it_deletes(make, monkeypatch):
    """Wide rows at the front of a buffer whose mean row is narrow, unpublished
    rows included, and narrow ones ahead of wide ones in the same step."""
    log = make()
    width = 256 * 1024
    mixed = [*rows(40, width), *rows(900), *rows(40, width)]
    log.extend(mixed)
    publish(log)
    log.extend(rows(20_000))
    steps = around_deletes(monkeypatch, log, lambda: None)
    _buffer.evict(log)

    ends = list(accumulate(steps))
    assert ends[-1] == len(mixed)
    weights = [
        sum(len(row["body"]) for row in mixed[end - step : end])
        for step, end in zip(steps, ends, strict=True)
    ]
    assert max(weights) <= _buffer.CHUNK_BYTES
    # And no smaller than it need be: 80 wide rows, at most 7 a step.
    assert len(weights) <= 13


def test_the_cleaner_can_weigh_a_wide_schema(tmp_path, monkeypatch):
    monkeypatch.setattr(_buffer, "CHUNK_BYTES", 256)
    monkeypatch.setattr(_buffer, "monotonic", lambda: 0.0)
    monkeypatch.setattr(_buffer, "sleep", lambda _seconds: None)
    schema = pa.schema([pa.field(f"field_{i}", pa.string()) for i in range(1_100)])
    with litelink.new(tmp_path, "wide", schema=schema) as log:
        log.extend([{"field_1099": "x" * 128}] * 3)
        publish(log)
        steps = around_deletes(monkeypatch, log, lambda: None)
        _maintain.ROLES["clean"](log, False)

        assert steps == [1, 1, 1]
        assert buffered(log) == []


def test_a_step_counts_record_headers_for_sparse_rows(tmp_path, monkeypatch):
    monkeypatch.setattr(_buffer, "monotonic", lambda: 0.0)
    monkeypatch.setattr(_buffer, "sleep", lambda _seconds: None)
    schema = _schema.to_arrow(
        {
            "type": "object",
            "properties": {
                f"field_{i}": {"type": ["string", "null"]} for i in range(1_100)
            },
        }
    )
    with litelink.new(tmp_path, "sparse", schema=schema) as log:
        log.extend([{"field_1099": "x"}] * 3_000)
        publish(log)
        steps = around_deletes(monkeypatch, log, lambda: None)
        _buffer.evict(log)

        # Even the NULL columns take one serial-type byte per row.
        assert max(steps) * len(schema) <= _buffer.CHUNK_BYTES, steps
        assert buffered(log) == []


def test_a_row_wider_than_a_step_still_leaves(make, monkeypatch):
    monkeypatch.setattr(_buffer, "CHUNK_BYTES", 1000)
    log = make()
    log.extend(rows(3, 5000))
    publish(log)
    steps = around_deletes(monkeypatch, log, lambda: None)
    _buffer.evict(log)

    assert steps == [1, 1, 1]


def test_the_pause_is_as_long_as_the_step_up_to_a_tenth_of_a_second(make, monkeypatch):
    """Long enough for an append that polls to find the lock free, and no
    longer: a step's time is mostly its own wait when the writer is busy."""
    steps_of(monkeypatch, 100)
    log = make()
    log.extend(rows(400))
    publish(log)
    now = 0.0
    costs = iter([0.02, 0.05, 0.3, 4.0])
    pauses = []

    def wait() -> None:
        nonlocal now
        now += next(costs)

    def sleep(seconds: float) -> None:
        nonlocal now
        now += seconds
        pauses.append(seconds)

    around_deletes(monkeypatch, log, wait)
    monkeypatch.setattr(_buffer, "monotonic", lambda: now)
    monkeypatch.setattr(_buffer, "sleep", sleep)
    _buffer.evict(log)

    assert pauses == pytest.approx([0.02, 0.05, 0.1, 0.1])


def test_a_writer_that_keeps_the_lock_does_not_outrun_the_pass(make, monkeypatch):
    """The disk's bound. Ten times a small step arrives in every wait for the
    lock, so a pass of small steps would leave ten times what it deleted, and
    each pass more than the last."""
    monkeypatch.setattr(_buffer, "sleep", lambda _seconds: None)
    steps_of(monkeypatch, 10)
    # Its staging files are final, and past their retention, at once.
    log = make(
        target_seal_size=128 * 1024,
        target_compact_size=1,
        staging_retention=timedelta(0),
    )
    log.extend(rows(2_000))
    left = []
    for _ in range(4):
        publish(log)
        published = len(buffered(log))
        waits = 0

        def wait() -> None:
            nonlocal waits
            waits += 1
            assert waits <= 20, "a pass of fixed small steps cannot keep up"
            log.extend(rows(100))

        with monkeypatch.context() as patch:
            steps = around_deletes(patch, log, wait)
            _maintain.ROLES["clean"](log, False)

        # Everything that was published when the pass began.
        assert sum(steps) == published
        # Spread over the pass: a step makes up for one wait, not for all.
        assert max(steps) <= 210
        # Staging's own cleanup waits for the buffer's, so it is bounded too.
        assert log.staging_files() == 0
        left.append(len(buffered(log)))

    # What arrived meanwhile, which is about half of what went, every time.
    assert left == sorted(left, reverse=True)
    assert left[0] <= 2_000 / 2 + 200
    assert left[-1] <= 400


def test_repeated_lock_delays_make_the_pass_finish_its_prefix(make, monkeypatch):
    """Even a wait that outlasts the pacing budget gets one more acquisition.
    Publication during that wait leaves both rows and proof for the next pass."""
    steps_of(monkeypatch, 10)
    log = make(
        target_seal_size=8192,
        target_compact_size=1,
        staging_retention=timedelta(0),
        staging_snapshot_retention=timedelta(0),
    )
    log.extend(rows(250))
    now = 0.0
    monkeypatch.setattr(_buffer, "monotonic", lambda: now)
    pauses = []
    monkeypatch.setattr(_buffer, "sleep", pauses.append)
    staged = []
    monkeypatch.setattr(
        _buffer, "vacuum", lambda log: staged.append(log.staging_files())
    )

    waits = 0

    def wait() -> None:
        nonlocal now, waits
        now += _buffer.STEP_TIME + 1
        log.extend(rows(100))
        if not waits:
            publish(log)

        waits += 1
        assert waits <= 2, "the pass keeps trying paced deletes"

    for _ in range(4):
        waits = 0
        publish(log)
        published = len(buffered(log))
        old_files = set((database(log).parent / "data").rglob("*.parquet"))
        assert old_files
        passes = len(staged)

        with monkeypatch.context() as patch:
            steps = around_deletes(patch, log, wait)
            _maintain.ROLES["clean"](log, False)

        assert steps == [10, published - 10]
        assert len(buffered(log)) == 200
        assert len(staged) == passes + 1
        assert staged[-1] == log.staging_files() > 0
        assert not any(path.exists() for path in old_files)

    assert pauses == [0.0] * 4


def test_a_backlog_goes_in_small_steps_while_the_pass_keeps_up(make, monkeypatch):
    """A backlog is no reason to grow deletes while they keep pace and fit
    within the pass's time budget."""
    monkeypatch.setattr(_buffer, "sleep", lambda _seconds: None)
    steps_of(monkeypatch, 10)
    log = make()
    log.extend(rows(1_500))
    publish(log)
    steps = around_deletes(monkeypatch, log, lambda: log.extend(rows(4)))
    _buffer.evict(log)

    assert steps == [10] * 150


def test_a_pass_that_dies_between_steps_is_finished_by_the_next(make, monkeypatch):
    steps_of(monkeypatch, 100)
    log = make()
    log.extend(rows(500))
    publish(log)
    log.extend(rows(50))

    def die() -> None:
        raise KeyboardInterrupt  # what SIGTERM is, in a role

    with monkeypatch.context() as patch:
        between_deletes(patch, die)
        with pytest.raises(KeyboardInterrupt):
            _maintain.ROLES["clean"](log, False)

    # A prefix is gone, and a reader finds every row all the same.
    assert buffered(log) == list(range(101, 551))
    found = log.scan(columns=["litelink_offset"]).read_all()
    assert sorted(found["litelink_offset"].to_pylist()) == list(range(1, 551))

    _maintain.ROLES["clean"](log, False)
    assert buffered(log) == list(range(501, 551))


def test_rows_litelink_holds_back_end_the_pass(make, monkeypatch):
    """Published rows whose staging files are gone wait for the next seal, and
    the pass must not go on asking for them."""
    steps_of(monkeypatch, 100)
    log = make(
        target_seal_size=4096, target_compact_size=1, staging_retention=timedelta(0)
    )
    log.extend(rows(500))
    publish(log)
    log.evict("staging")
    assert log.staging_files() == 0
    asked = []

    def ask() -> None:
        asked.append(1)
        assert len(asked) < 10, "the pass never ends"

    between_deletes(monkeypatch, ask)
    _buffer.evict(log)

    assert len(asked) == 1
    assert len(buffered(log)) == 500
    assert log not in _buffer._peaks  # noqa: SLF001


def test_a_publish_during_the_pass_keeps_its_proof(make, monkeypatch):
    """Rows published after the pass began stay for the next one, and so must
    the staging files that say they are published."""
    log = make(
        target_seal_size=4096, target_compact_size=1, staging_retention=timedelta(0)
    )
    log.extend(rows(200))
    publish(log)
    landed = []

    def land() -> None:
        if not landed:
            landed.append(1)
            log.extend(rows(200))
            publish(log)

    between_deletes(monkeypatch, land)
    _maintain.ROLES["clean"](log, False)
    assert landed
    assert buffered(log) == list(range(201, 401))

    _maintain.ROLES["clean"](log, False)
    assert buffered(log) == []


def test_a_busy_buffer_reuses_its_pages_and_is_not_vacuumed(make, monkeypatch):
    """What bounds the disk without a vacuum: the file stops at the most the
    buffer held at once, because the next rows go into the pages freed."""
    monkeypatch.setattr(_buffer, "sleep", lambda _seconds: None)
    monkeypatch.setattr(_buffer, "PEAKS", 2)
    log = make()
    sizes = []
    log.extend(rows(40, WIDE))
    for _ in range(4):
        log.extend(rows(200, WIDE))
        publish(log)
        # A sixth of the buffer not yet published, and more than one step.
        log.extend(rows(40, WIDE))
        held = pages(log)
        _maintain.ROLES["clean"](log, False)
        assert pages(log) == held, "vacuumed"
        sizes.append(held)

    assert max(sizes) <= sizes[0] * 1.1


@pytest.mark.parametrize("restarted", [False, True])
def test_the_space_an_outage_took_comes_back_once(make, monkeypatch, restarted):
    """On a stream that never stops, and whose file is never as free as a
    steady one's can be: it is judged by what the stream has needed since. A
    role that restarted judges by as many deletions, not by its first."""
    monkeypatch.setattr(_buffer, "sleep", lambda _seconds: None)
    monkeypatch.setattr(_buffer, "PEAKS", 2)
    log = make()
    log.extend(rows(400, WIDE))  # what no publication has taken yet
    sizes = []
    for _ in range(7):
        publish(log)
        log.extend(rows(40, WIDE))
        _maintain.ROLES["clean"](log, False)
        assert len(buffered(log)) == 40
        sizes.append(pages(log))
        log.extend(rows(120, WIDE))
        if restarted and len(sizes) == 1:
            _buffer._peaks.clear()  # noqa: SLF001

    # The outage's own deletion is one of the `PEAKS` until as many follow it.
    kept, returned = sizes[: _buffer.PEAKS], sizes[_buffer.PEAKS]
    assert len(set(kept)) == 1
    assert returned < kept[0] / 5
    # The file grows back to what the stream needs, and stays: one vacuum.
    after = sizes[_buffer.PEAKS + 1 :]
    assert min(after) > 2 * returned
    assert max(after) < kept[0] / 2


@pytest.mark.parametrize(
    ("ratio", "live", "vacuumed"),
    [
        # More is left than one step takes, or less.
        (None, 40, False),
        (None, 20, True),
        # The log's own setting wins, in both directions.
        (0.5, 40, True),
        (1.0, 1, False),
    ],
)
def test_the_buffer_is_vacuumed_past_its_free_share(
    make, monkeypatch, ratio, live, vacuumed
):
    monkeypatch.setattr(_buffer, "sleep", lambda _seconds: None)
    log = make(vacuum_free_ratio=ratio)
    log.extend(rows(200, WIDE))
    publish(log)
    log.extend(rows(live, WIDE))
    held = pages(log)
    _maintain.ROLES["clean"](log, False)

    assert len(buffered(log)) == live
    assert (pages(log) < held / 2) == vacuumed


def test_a_writer_can_outgrow_the_small_vacuum_preflight(make, tmp_path, monkeypatch):
    monkeypatch.setattr(_buffer, "sleep", lambda _seconds: None)
    log = make()
    log.extend(rows(400, WIDE))
    publish(log)
    _buffer.evict(log)
    assert buffered(log) == []

    allocated = pages(log)
    [(page_size,)] = query(log, "PRAGMA page_size")
    reclaim = log.reclaim

    def refill_then_reclaim(table: str, *, min_free_ratio: float) -> None:
        [(free,)] = query(log, "PRAGMA freelist_count")
        assert (allocated - free) * page_size <= _buffer.CHUNK_BYTES
        writer.extend(rows(250, WIDE))
        [(free,)] = query(log, "PRAGMA freelist_count")
        assert (pages(log) - free) * page_size > _buffer.CHUNK_BYTES
        assert free * page_size >= 8 * 1024 * 1024
        reclaim(table, min_free_ratio=min_free_ratio)

    with litelink.open(tmp_path, "trades") as writer:
        monkeypatch.setattr(log, "reclaim", refill_then_reclaim)
        _buffer.vacuum(log)

    assert _buffer.CHUNK_BYTES < pages(log) * page_size < allocated * page_size
    assert buffered(log) == list(range(401, 651))
