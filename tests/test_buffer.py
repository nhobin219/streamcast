"""The clean role on `buffer.db`: published rows leave it, and appends go on.

SQLite has one writer, so each of these is about how long the role may hold it
and what it leaves if it stops part way. The interleavings are forced from
`_buffer.sleep`, which `evict` calls exactly once between two deletes.
"""

from __future__ import annotations

import contextlib
import sqlite3
from datetime import timedelta
from typing import TYPE_CHECKING

import litelink
import pyarrow as pa
import pytest

from streamcast import _buffer, _maintain

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

SCHEMA = pa.schema(
    [pa.field("n", pa.int64(), nullable=False), pa.field("body", pa.string())]
)

# The floor below which litelink never vacuums is 8 MiB, so a test about the
# ratio has to free more than that. Few and wide, which keeps it in milliseconds.
WIDE = 64 * 1024


def rows(count: int, width: int = 100) -> list[dict]:
    return [{"n": i, "body": "x" * width} for i in range(count)]


@pytest.fixture
def make(tmp_path):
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


def test_published_rows_leave_in_steps_that_let_an_append_in(make, monkeypatch):
    """Every published row goes, no other does, and the write lock is free
    between two deletes: an append does not wait for the whole pass."""
    # Not a divisor of the rows, so the last step would overrun if it could.
    monkeypatch.setattr(_buffer, "CHUNK_ROWS", 300)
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


def test_a_pass_that_dies_between_steps_is_finished_by_the_next(make, monkeypatch):
    monkeypatch.setattr(_buffer, "CHUNK_ROWS", 100)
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
    monkeypatch.setattr(_buffer, "CHUNK_ROWS", 100)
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
    log = make()
    sizes = []
    log.extend(rows(20, WIDE))
    for _ in range(4):
        log.extend(rows(200, WIDE))
        publish(log)
        log.extend(rows(20, WIDE))  # a tenth of the buffer, not yet published
        held = pages(log)
        _maintain.ROLES["clean"](log, False)
        assert pages(log) == held, "vacuumed"
        sizes.append(held)

    assert max(sizes) <= sizes[0] * 1.1


@pytest.mark.parametrize(
    ("ratio", "live", "vacuumed"),
    [
        (None, 20, False),
        (None, 1, True),
        # The log's own setting wins, in both directions.
        (0.5, 20, True),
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
