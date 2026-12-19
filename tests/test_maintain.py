"""The maintainer: the half of the library that keeps a log from growing.

Nothing here sealed before `_maintain` existed, and the reason it went
unnoticed is worth knowing: litelink's `target_seal_size` defaults to 8 MiB,
so a short test or a short demo never crosses it and every log looks fine.
These tests deliberately cross the threshold — a small one, set on the log,
because what is under test is who calls `seal`, not where the line is,
and crossing 8 MiB took 100,000 rows and most of these tests' run time.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import sqlite3
import time
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import litelink
import pyarrow as pa
import pytest
from litelink._table import DataFile, LogTable
from pyiceberg.table import DataScan

import streamcast
from streamcast import _maintain, _published
from streamcast._broker import runtime
from streamcast._children import _supervisors
from streamcast._maintain import ROLES, Maintain, Supervisor
from tests.hosting import serve_streams

# ~140 bytes a row, so ROWS is ~560 KB — comfortably past SEAL_SIZE, at
# which litelink's policy says a seal is due.
PAD = "x" * 120
SEAL_SIZE = 256 * 1024
ROWS = 4_000

SCHEMA = pa.schema(
    [
        pa.field("event_ts", pa.int64(), nullable=False),
        pa.field("price", pa.float64()),
        pa.field("tag", pa.string()),
    ]
)


def rows(lo: int, hi: int) -> list[dict]:
    return [
        {"event_ts": i, "price": 1.0 * i, "tag": f"{i:08}{PAD}"} for i in range(lo, hi)
    ]


@pytest.fixture
def wide_log(tmp_path):
    handle = litelink.new(
        tmp_path / "data",
        "trades",
        schema=SCHEMA,
        sort_by=("event_ts",),
        config=litelink.LogConfig(target_seal_size=SEAL_SIZE),
    )
    with handle:
        yield handle


async def fill(stream, total=ROWS, chunk=500):
    for start in range(0, total, chunk):
        await stream.send_many(rows(start, start + chunk))
        # A publisher yields between groups; see `StreamHandle.send`.
        await asyncio.sleep(0)


async def settle(log, *, want_files=1, timeout=20.0):
    """Wait for the maintainer to do something, or give up."""
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if log.staging_files() >= want_files:
            return True

        await asyncio.sleep(0.25)

    return False


class TestTheDefect:
    @pytest.mark.slow
    async def test_without_a_maintainer_nothing_ever_seals(self, wide_log):
        """The state this library shipped in, pinned.

        Not a litelink bug: `seal` respects the policy, and the policy is
        satisfied here — ~560 KB against a 256 KiB target. It simply never runs,
        because nothing calls it. The buffer grows for the life of the server
        and the DuckDB read cache mirrors it.
        """
        stream = streamcast.StreamHandle("trades", log=wide_log)
        async with serve_streams(stream, "127.0.0.1", 0, maintain=False):
            await fill(stream)

            # **No sleep, deliberately.** This used to wait two seconds and
            # then check that nothing had sealed, which proves a negative by
            # hoping: on a slower box two seconds is not evidence, and on any
            # box it is two seconds of nothing. Nothing here is SCHEDULED to
            # seal — `maintain=False` starts no subprocess and the library
            # calls `seal` nowhere else — so there is no race for a wait
            # to lose, and a longer one could not catch anything.
            #
            # What proves the policy was satisfied is the POSITIVE CONTROL
            # below: `test_with_one_the_buffer_drains_into_parquet` runs the
            # same fixture through the same `fill` and does seal. An empty
            # table here means the maintainer, not an unmet threshold.
            # (`seal()` would answer it directly and must not be called —
            # it SEALS, which is the whole point of this test.)
            assert wide_log.buffered_rows() == ROWS
            assert wide_log.staging_files() == 0

    @pytest.mark.slow
    async def test_with_one_the_buffer_drains_into_parquet(self, wide_log):
        stream = streamcast.StreamHandle("trades", log=wide_log)
        async with serve_streams(stream, "127.0.0.1", 0, maintain=FAST):
            await fill(stream)
            assert await settle(wide_log), "the maintainer sealed nothing"

            assert wide_log.staging_files() >= 1
            assert wide_log.buffered_rows() < ROWS

    @pytest.mark.slow
    async def test_sealed_rows_leave_the_buffer(self, wide_log, monkeypatch):
        """Sealed rows stay in `buffer.db` until confirmed publication.

        `buffered_rows()` counts UNSEALED rows, so it drops on a seal alone and
        cannot prove either retention before publication or eviction after it.
        Count the physical rows, and start the publisher only after checking
        retention, so an early flush cannot hide premature eviction.
        """
        publishers = []
        start = Supervisor.start

        def gated_start(child):
            if child.role == "publish":
                publishers.append(child)
            else:
                start(child)

        monkeypatch.setattr(Supervisor, "start", gated_start)
        stream = streamcast.StreamHandle("trades", log=wide_log)
        plan = replace(FAST, flush_every=1.0)
        async with serve_streams(stream, "127.0.0.1", 0, maintain=plan):
            await fill(stream)
            assert await settle(wide_log)

            _maintain._clean(wide_log, False)  # noqa: SLF001
            assert wide_log.published_through() == 0
            assert in_buffer(wide_log) == ROWS, "unpublished rows were evicted"
            sealed_rows = ROWS - wide_log.buffered_rows()
            assert sealed_rows > 0

            assert len(publishers) == 1
            start(publishers[0])

            deadline = time.monotonic() + 15
            while (
                time.monotonic() < deadline
                and wide_log.published_through() < sealed_rows
            ):
                await asyncio.sleep(0.25)

            assert wide_log.published_through() >= sealed_rows, "nothing was published"

            deadline = time.monotonic() + 15
            while (
                time.monotonic() < deadline and in_buffer(wide_log) > ROWS - sealed_rows
            ):
                await asyncio.sleep(0.25)

            assert in_buffer(wide_log) <= ROWS - sealed_rows, (
                "published sealed rows were never evicted"
            )

    @pytest.mark.slow
    async def test_a_replay_still_spans_the_seam_the_maintainer_made(self, wide_log):
        # The maintainer moves rows from the buffer into Parquet underneath a
        # running server. A replay has to cross that boundary without noticing.
        stream = streamcast.StreamHandle("trades", log=wide_log)
        async with serve_streams(stream, "127.0.0.1", 0, maintain=FAST) as server:
            # All of ROWS: fewer would leave the buffer under the target,
            # with nothing due, and this would assert on a seal the policy
            # correctly declined to make.
            await fill(stream)
            assert await settle(wide_log)

            port = server.sockets[0].getsockname()[1]
            uri = f"ws://127.0.0.1:{port}/trades"
            async with streamcast.connect(uri, offset=streamcast.EARLIEST) as sub:
                got = [await sub.recv() for _ in range(500)]

        assert [offset for offset, _ts, _row in got] == list(range(1, 501))
        assert got[0][2]["event_ts"] == 0


def _a_log(root, name):
    """Another durable log, for the tests about covering more than one."""

    return litelink.new(
        root, name, schema=pa.schema([pa.field("n", pa.int64(), nullable=False)])
    )


def test_publish_role_retains_no_published_history(tmp_path):
    """Completed history belongs on disk, not on the long-lived role handle."""
    with litelink.new(
        tmp_path,
        "history",
        schema=SCHEMA,
        config=litelink.LogConfig(
            target_seal_size=4096,
            target_compact_size=1,
            staging_retention=timedelta(0),
        ),
    ) as log:
        for cycle in range(12):
            log.extend(rows(cycle * 2, cycle * 2 + 2))
            ROLES["seal"](log, True)
            ROLES["publish"](log, True)
            log.evict("buffer")
            log.evict("staging")
            assert log.published_through() == (cycle + 1) * 2
            assert log.published_files() == cycle + 1
            assert log.staging_files() == 0

            # Follow collaborators and containers, without entering module
            # globals. Moving a history cache to another collaborator must
            # still fail. Staging may cache its last one-file view; completed
            # publication must not add history-sized retained summaries.
            pending: list[object] = [log]
            seen: set[int] = set()
            retained: list[DataFile] = []
            while pending:
                value = pending.pop()
                if id(value) in seen:
                    continue

                seen.add(id(value))
                if isinstance(value, DataFile):
                    retained.append(value)
                elif isinstance(value, dict):
                    pending.extend(value.values())
                elif isinstance(value, (list, tuple, set, frozenset)):
                    pending.extend(value)
                elif type(value).__module__.startswith("litelink.") and hasattr(
                    value, "__dict__"
                ):
                    pending.extend(vars(value).values())

            assert len(retained) <= 1, (
                f"cycle {cycle}: {len(retained)} retained summaries"
            )


# litelink 0.15.3's bound on a staging commit's manifest work (litelink#244).
# Written out rather than read from litelink's own table properties: what the
# seal role's memory rests on is this value on the table (streamcast#295).
MANIFEST_TARGET = "commit.manifest.target-size-bytes"


async def test_a_writer_open_gives_the_staging_table_the_manifest_target(tmp_path):
    """A log written before the target gets it from the first writer open.

    The live logs were built by litelink 0.15.1 and carry no target, so the
    seal role's bound arrives only through an open of an existing log, which
    is every maintainer role's and the broker's open. The setup strips the
    target to leave the staging table as an older litelink wrote it.
    """
    stream = streamcast.Stream(
        spec=streamcast.StreamSpec(name="trades", schema=streamcast.from_arrow(SCHEMA)),
        storage=streamcast.Storage(root=tmp_path),
    )
    created = streamcast.StreamHandle.open(stream, initialization="create_if_absent")
    try:
        assert created.log is not None
        staging = created.log._table  # noqa: SLF001

        def strip() -> None:
            with staging._table.transaction() as transaction:  # noqa: SLF001
                transaction.remove_properties(MANIFEST_TARGET)

        # A litelink that never set the target has nothing to strip, and
        # pyiceberg refuses to remove an absent property.
        if MANIFEST_TARGET in staging.properties:
            staging._commit(strip)  # noqa: SLF001

        staging.reload()
        assert MANIFEST_TARGET not in staging.properties, "the setup must remove it"
    finally:
        await created.aclose()

    opened = streamcast.StreamHandle.open(stream)
    try:
        assert opened.log is not None
        staging = opened.log._table  # noqa: SLF001
        staging.reload()
        assert staging.properties.get(MANIFEST_TARGET) == "1048576"
    finally:
        await opened.aclose()


# Enough published seals that planning once per input shows as that many
# calls. The incident's backlog was ~8,300; the claim is per input, not a
# size, and each seal is an Iceberg commit (~0.1 s here).
SEALS = 32


def test_the_compact_role_merges_without_planning_per_input(tmp_path, monkeypatch):
    """The compact role merges a run of published seals by reading each from
    the file the run names, never by planning the table again per input.

    Planned per input, a merge of N files decodes N x N manifest entries from a
    snapshot `staging_snapshot_retention` can expire under it, and a pass over
    the live backlog never committed (litelink#243, #245; streamcast#295).
    `LogTable.scan_range` is that planning reader and pyiceberg's
    `DataScan.plan_files` the planning under it.
    """
    with litelink.new(
        tmp_path,
        "trades",
        schema=SCHEMA,
        sort_by=("event_ts",),
        # Any growth is due, so the open stretch of seals is one run now.
        config=litelink.LogConfig(target_compact_step_size=1),
    ) as log:
        for i in range(SEALS):
            log.extend(rows(i, i + 1))
            ROLES["seal"](log, True)

        ROLES["publish"](log, True)
        assert log.staging_files() == SEALS
        assert log.published_through() == SEALS

        planned: list[str] = []
        scan_range, plan_files = LogTable.scan_range, DataScan.plan_files

        def counted_scan_range(self, *args, **kwargs):
            planned.append("scan_range")
            return scan_range(self, *args, **kwargs)

        def counted_plan_files(self, *args, **kwargs):
            planned.append("plan_files")
            return plan_files(self, *args, **kwargs)

        monkeypatch.setattr(LogTable, "scan_range", counted_scan_range)
        monkeypatch.setattr(DataScan, "plan_files", counted_plan_files)
        ROLES["compact"](log, False)
        monkeypatch.undo()

        assert log.staging_files() == 1, "the run did not merge"
        assert log.staging_rows() == SEALS
        assert planned == []


# litelink 0.15.4's count trigger (litelink#250): with it, the in-progress
# file grows once this many published copies wait after it, and the next
# publish swaps it in, so the open region holds at most COPIES + 1 files.
COPIES = 3
BOUNDARIES = 12
COUNTER = {
    "type": "object",
    "properties": {"i": {"type": "integer"}},
    "required": ["i"],
}


def counted_stream(tmp_path, config):
    """A stream on a local published table that replays only its last 5 rows,
    so a subscriber from `EARLIEST` is caught up from the published table."""
    return streamcast.StreamHandle.open(
        streamcast.Stream(
            spec=streamcast.StreamSpec(name="counts", schema=COUNTER, max_replay=5),
            storage=streamcast.Storage(
                root=tmp_path,
                published=(tmp_path / "published").as_uri(),
                config=config,
            ),
        ),
        initialization="create_if_absent",
    )


async def flush_boundary(stream, sent: int) -> int:
    """One `flush_every` boundary, as the roles meet it: rows arrive, the seal
    and publish roles flush, and the compact role passes unflushed."""
    await stream.send_many([{"i": sent + k} for k in range(5)])
    ROLES["seal"](stream.log, True)
    ROLES["publish"](stream.log, True)
    ROLES["compact"](stream.log, False)
    return sent + 5


async def through(sub, last: int) -> list[int]:
    """The offsets `sub` delivers up to and including `last`. Read to an offset
    rather than a count, so a skipped or repeated row fails the comparison
    instead of leaving the read waiting."""
    got: list[int] = []
    while not got or got[-1] < last:
        got.append((await sub.recv())[0])

    return got


async def test_a_flushing_stream_keeps_its_published_files_bounded(tmp_path, serve):
    """`compact_max_files` holds a flushing stream's published table to the
    in-progress file plus that many copies, and a catch-up reads it whole.

    Without it, every flush leaves one more early copy published until the
    in-progress file reaches a target this stream never reaches: one file per
    boundary, 12 of them here. A catch-up, a snapshot and a `Live` view read
    every one.
    """
    stream = counted_stream(tmp_path, litelink.LogConfig(compact_max_files=COPIES))
    try:
        sent, published = 0, []
        for _ in range(BOUNDARIES):
            sent = await flush_boundary(stream, sent)
            published.append(stream.log.published_files())

        assert max(published) <= COPIES + 1, published
        # The bound is reached and a swap brings the count back down, more than
        # once: a stream whose file count never cycled would pass the bound by
        # never growing to it.
        assert published.count(COPIES + 1) >= 2, published
        stream.ensure_metadata()
        async with serve(stream) as uri:
            with pytest.raises(streamcast.NotReplayable):
                await streamcast.connect(uri, offset=streamcast.EARLIEST)

            async with streamcast.connect(
                uri, offset=streamcast.EARLIEST, catch_up=True
            ) as sub:
                got = await through(sub, sent)

        assert got == list(range(1, sent + 1))
    finally:
        await stream.aclose()


async def test_catchup_spans_a_swap_of_the_in_progress_file(
    tmp_path, serve, monkeypatch
):
    """A catch-up that planned its read before a swap finishes it after, with
    every offset once and in order.

    The swap replaces the in-progress file and the copies it absorbed in one
    published commit while the catch-up still reads the version it pinned,
    and the published cleaner, run in the same hook, must leave those files
    for it. The hook runs at the catch-up's first page query: the table is
    open and pinned, and no row has been read from it.
    """
    stream = counted_stream(tmp_path, litelink.LogConfig(compact_max_files=COPIES))
    try:
        sent = 0
        for _ in range(COPIES + 1):
            sent = await flush_boundary(stream, sent)

        # The in-progress file and COPIES copies published, and the growth
        # that absorbed them owed its swap.
        assert stream.log.published_files() == COPIES + 1
        stream.ensure_metadata()
        swaps: list[tuple[int, int]] = []
        scan = _published.Table.scan

        def swapping(table, *args, **kwargs):
            if not swaps:
                before = stream.log.published_files()
                ROLES["publish"](stream.log, False)
                ROLES["clean-published"](stream.log, False)
                swaps.append((before, stream.log.published_files()))

            return scan(table, *args, **kwargs)

        monkeypatch.setattr(_published.Table, "scan", swapping)
        async with serve(stream) as uri:
            async with streamcast.connect(
                uri, offset=streamcast.EARLIEST, catch_up=True, page_rows=4
            ) as sub:
                got = await through(sub, sent)

        assert swaps == [(COPIES + 1, 1)], "the swap must land mid-read"
        assert got == list(range(1, sent + 1))
    finally:
        await stream.aclose()


class TestLifecycle:
    async def test_a_live_only_stream_starts_no_process(self, serve):
        # Nothing to sweep, so nothing is spawned — not a process with no work.

        assert _supervisors({"a": streamcast.StreamHandle("a")}, True) == []

    async def test_maintain_false_starts_nothing(self, log):

        assert _supervisors({"a": streamcast.StreamHandle("a", log=log)}, False) == []

    async def test_one_set_of_five_covers_every_log(self, log, tmp_path):
        """**Five processes for the server — one per role — not five per log.**

        Each maintainer is a full interpreter with litelink, pyarrow,
        pyiceberg and duckdb loaded — ~150-200 MB RSS — so a set per log made
        adding a stream that takes a row a minute cost as much as the busiest
        one. The roles are split from each other because their work is; the
        logs are not.

        Falsify by returning a set of `Supervisor`s per log in `_supervisors`.
        """

        others = [_a_log(tmp_path / f"extra{i}", f"s{i}") for i in range(3)]
        try:
            routes = {
                "a": streamcast.StreamHandle("a", log=log),
                "live": streamcast.StreamHandle("live"),
            }
            routes.update(
                {
                    handle.name: streamcast.StreamHandle(handle.name, log=handle)
                    for handle in others
                }
            )
            made = _supervisors(routes, True)

            assert sorted(sup.role for sup in made) == sorted(ROLES), (
                "one process per role, and only one"
            )
            # By the LOG's name, not the route key: the maintainer opens the
            # log, and the broker may route it under a different path.
            for sup in made:
                assert {name for _root, name in sup.targets} == {
                    "trades",
                    "s0",
                    "s1",
                    "s2",
                }, f"a log was left out of {sup.role}"

        finally:
            for handle in others:
                handle.close()

    async def test_declarative_dedication_and_no_empty_shared_process(
        self, log, tmp_path
    ):
        dedicated = streamcast.StreamHandle.open(
            streamcast.Stream(
                spec=streamcast.StreamSpec(
                    name="busy",
                    schema=streamcast.from_arrow(SCHEMA),
                    maintenance=streamcast.Maintenance(dedicated=True),
                ),
                storage=streamcast.Storage(root=tmp_path / "dedicated"),
            ),
            initialization="create_if_absent",
        )
        shared = streamcast.StreamHandle("route", log=log)
        try:
            made = _supervisors({"route": shared, "busy": dedicated}, Maintain())
            assert len(made) == 2 * len(ROLES)
            assert {
                role: sorted(
                    sorted(name for _root, name in child.targets)
                    for child in made
                    if child.role == role
                )
                for role in ROLES
            } == {role: [["busy"], ["trades"]] for role in ROLES}
            dedicated_only = _supervisors({"busy": dedicated}, Maintain())
            assert len(dedicated_only) == len(ROLES)
            assert all(child.targets for child in dedicated_only)
        finally:
            await dedicated.aclose()

    def test_dedication_is_not_a_host_tuple(self):
        with pytest.raises(TypeError, match="dedicated"):
            Maintain(dedicated=("unknown",))  # ty: ignore[unknown-argument]

    async def test_the_maintainer_stops_when_the_server_closes(self, log):
        stream = streamcast.StreamHandle("trades", log=log)
        server = await serve_streams(stream, "127.0.0.1", 0)
        alive = list(server._children)  # noqa: SLF001
        assert len(alive) == len(ROLES)
        for child in alive:
            assert child._process is not None  # noqa: SLF001
            assert child._process.poll() is None  # noqa: SLF001

        server.close()
        await server.wait_closed()

        # Terminated AND reaped: a dropped reference here is one zombie per
        # server for the life of the parent.
        for child in alive:
            assert child._process is None  # noqa: SLF001
            assert child._stopped is None  # noqa: SLF001

    async def test_a_maintainer_that_dies_is_restarted(self, log):
        """The direction that matters.

        A maintainer dying unnoticed puts the server straight back to never
        sealing, which is invisible until the disk fills. litelink's leases
        lapse, so the replacement takes them cleanly.
        """
        stream = streamcast.StreamHandle("trades", log=log)
        server = await serve_streams(stream, "127.0.0.1", 0)
        supervisor = server._children[0]  # noqa: SLF001
        try:
            first = supervisor._process  # noqa: SLF001
            assert first is not None
            first.kill()

            for _ in range(200):
                current = supervisor._process  # noqa: SLF001
                if current is not None and current is not first:
                    break

                await asyncio.sleep(0.05)

            assert current is not first, "it was not restarted"
            assert current.poll() is None

        finally:
            server.close()
            await server.wait_closed()

    async def test_the_server_still_proxies_what_websockets_exposes(self, log):
        # `_Served` wraps rather than replaces, so everything else is reached
        # through `__getattr__` untouched.
        stream = streamcast.StreamHandle("trades", log=log)
        async with serve_streams(stream, "127.0.0.1", 0) as server:
            assert server.sockets
            assert server.is_serving()
            async with streamcast.connect(
                f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/trades"
            ) as sub:
                await stream.send({"event_ts": 1, "price": 1.0})
                assert (await sub.recv())[0] == 1

            assert len(server.connections) >= 0


def test_the_cadences_differ_because_the_costs_do():
    # `seal` is an indexed read when idle; every other role reads table
    # metadata or waits on a network. A single interval would make one wrong.
    plan = Maintain()
    for role in ROLES:
        if role != "seal":
            assert plan.every(role) / plan.seal_every >= 10, role

    # The published table's cleanup lists a bucket: rarest of all.
    assert plan.clean_published_every > plan.clean_every


def test_there_is_no_thread_mode_to_get_wrong():
    """litelink measured appends 45.2 ms behind an in-process seal.

    On a fan-out server that is 45 ms with nothing fanned out and no keepalive
    answered — latency spikes that look like a network problem. A flag whose
    wrong setting is invisible until production should not exist, so this
    asserts the ABSENCE of one rather than its default.
    """

    assert "thread" not in inspect.signature(Maintain.__init__).parameters
    assert "thread" not in inspect.signature(serve_streams).parameters
    assert set(Maintain.__dataclass_fields__) == {
        "seal_every",
        "compact_every",
        "publish_every",
        "clean_every",
        "clean_published_every",
        # When `seal` and `publish` pass `flush=True`: the RPO interval.
        "flush_every",
        "duckdb_default_memory_mib",
        "duckdb_default_threads",
        "duckdb_retention_memory_mib",
        "duckdb_retention_threads",
        "duckdb_retention_spill_mib",
        "duckdb_spill_root",
    }

    # And the child is a real subprocess, not a thread pretending to be one.
    spawn = inspect.getsource(Supervisor._spawn)
    assert "subprocess.Popen" in spawn
    assert "popen(" in spawn
    assert "sys.executable" in inspect.getsource(Supervisor._spawn_argv)


# `TestWalReplication` lived here and tested that `serve` REFUSED a log with
# `wal_replication` on, because the maintainer did not run litestream. It now
# does — see `test_replicate.py`, which exercises the sidecar against a real
# endpoint rather than asserting an apology.


# Every slow role once a second, so a test sees a whole pipeline turn over.
FAST = Maintain(
    compact_every=1.0, publish_every=1.0, clean_every=1.0, clean_published_every=1.0
)


def in_buffer(log) -> int:
    """Rows physically in `buffer.db`, sealed or not — read-only, beside the writer."""
    path = Path(log.root) / log.name / "buffer.db"
    with contextlib.closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as db:
        return db.execute("SELECT count(*) FROM buffer").fetchone()[0]


class Recorder:
    """A log that records whether each call was flushed."""

    def __init__(self, failing: int = 0) -> None:
        self.calls: list[tuple[str, bool]] = []
        self._failing = failing

    def _record(self, step: str, flush: bool) -> None:  # noqa: FBT001
        self.calls.append((step, flush))
        if flush and self._failing:
            self._failing -= 1
            msg = "the bucket is unreachable"
            raise OSError(msg)

    def seal(self, *, flush: bool = False) -> None:
        self._record("seal", flush)

    def publish(self, *, flush: bool = False) -> None:
        self._record("publish", flush)

    def compact(self) -> None:
        self._record("compact", False)  # noqa: FBT003


def passes(monkeypatch, role: str, log: Recorder, at: list[float]) -> list[bool]:
    """Run `sweep` for one pass at each wall-clock time in `at`.

    The clock is the test's; every pass is due, since what is under test is
    which ones flush, not the cadence.
    """
    clock = iter(at)
    now = [next(clock)]

    def sleep(_: float) -> None:
        try:
            now[0] = next(clock)
        except StopIteration:
            raise KeyboardInterrupt from None

    monkeypatch.setattr(_maintain.time, "time", lambda: now[0])
    monkeypatch.setattr(_maintain.time, "sleep", sleep)
    with contextlib.suppress(KeyboardInterrupt):
        _maintain.sweep([("t", log)], role, 1e-9, flush_every=60.0)  # ty: ignore[invalid-argument-type]

    return [flush for _step, flush in log.calls]


class TestFlushing:
    """`flush_every`: the seal and publish passes that bound RPO."""

    def test_the_seal_flushes_once_per_boundary(self, monkeypatch):
        # Boundaries at 1020 and 1080: the first pass after each flushes.
        got = passes(monkeypatch, "seal", Recorder(), [1010, 1015, 1021, 1030, 1081])
        assert got == [False, False, True, False, True]

    def test_the_publish_flushes_after_the_seal_has(self, monkeypatch):
        """A few seconds past the boundary, so it pushes what the seal cut."""
        got = passes(monkeypatch, "publish", Recorder(), [1010, 1021, 1026, 1030])
        assert got == [False, False, True, False]

    def test_a_flush_that_failed_is_tried_again_next_pass(self, monkeypatch):
        got = passes(
            monkeypatch, "publish", Recorder(failing=1), [1010, 1026, 1027, 1030]
        )
        assert got == [False, True, True, False]

    def test_compaction_is_never_flushed(self, monkeypatch):
        """`compact(flush=True)` rewrites the in-progress file every call."""
        got = passes(monkeypatch, "compact", Recorder(), [1010, 1021, 1081])
        assert got == [False, False, False]

    def test_only_seal_and_publish_are_told_the_interval(self, tmp_path):
        plan = Maintain(flush_every=30.0)
        for role in ROLES:
            argv = Supervisor([(tmp_path, "t")], plan, role)._spawn_argv()  # noqa: SLF001
            assert ("--flush-every" in argv) == (role in {"seal", "publish"}), role

        argv = Supervisor([(tmp_path, "t")], Maintain(flush_every=None), "seal")
        assert "--flush-every" not in argv._spawn_argv()  # noqa: SLF001

    def test_the_interval_is_positive_or_none(self):
        with pytest.raises(ValueError, match="flush_every"):
            Maintain(flush_every=0)

    def test_a_graceful_stop_publishes_what_is_sealed(self, wide_log):
        """The publish role's last work, with no flush due: what is sealed
        leaves the machine. Called directly, since a server stopped at once
        would kill the child before its SIGTERM handler is installed."""
        for r in rows(0, 50):
            wide_log.append(r)

        while wide_log.seal(flush=True) is not None:
            pass

        _maintain.on_exit([("trades", wide_log)], "compact", 60.0)
        assert wide_log.published_through() == 0, "only the publish role pushes"

        _maintain.on_exit([("trades", wide_log)], "publish", 60.0)
        assert wide_log.published_through() == 50

    def test_none_publishes_nothing_on_the_way_out(self, wide_log):
        for r in rows(0, 50):
            wide_log.append(r)

        while wide_log.seal(flush=True) is not None:
            pass

        _maintain.on_exit([("trades", wide_log)], "publish", None)
        assert wide_log.published_through() == 0

    @pytest.mark.slow
    async def test_a_served_row_reaches_the_published_table(
        self, wide_log, monkeypatch, tmp_path
    ):
        """End to end: unflushed, litelink publishes only 512 MiB files, so on
        this stream nothing would be published at all."""
        # Importing five independent interpreters is outside the publication
        # deadline. Each receipt names the child that actually opened its log;
        # a listening socket alone says nothing about maintenance readiness.
        children = []
        start = Supervisor.start

        def tracked_start(child):
            child._ready_file = tmp_path / f"{child._role}.ready"  # noqa: SLF001
            children.append(child)
            start(child)

        monkeypatch.setattr(Supervisor, "start", tracked_start)
        stream = streamcast.StreamHandle("trades", log=wide_log)
        plan = Maintain(flush_every=1.0, publish_every=0.25, compact_every=60.0)
        server = await serve_streams(stream, "127.0.0.1", 0, maintain=plan)
        try:
            deadline = time.monotonic() + 60
            while not all(child.ready for child in children):
                assert time.monotonic() < deadline, "maintainers did not become ready"
                await asyncio.sleep(0.1)

            assert len(children) == len(ROLES)
            await stream.send_many(rows(0, 50))
            deadline = time.monotonic() + 10
            while wide_log.published_through() < 50 and time.monotonic() < deadline:
                await asyncio.sleep(0.1)

            assert wide_log.published_through() == 50
        finally:
            server.close()
            await server.wait_closed()


class Recording(Supervisor):
    """A supervisor that runs nothing, and records when it is stopped."""

    __slots__ = ("events",)

    def __init__(self, role: str, events: list[str]) -> None:
        super().__init__([], Maintain(), role)
        self.events = events

    def terminate(self) -> None:
        self.events.append(f"terminate {self.role}")

    async def wait_closed(self) -> None:
        await asyncio.sleep(0)
        self.events.append(f"closed {self.role}")


class TestStopping:
    """The order the exit flushes need, while the server keeps taking writes."""

    async def test_seal_then_publish_then_the_rest(self):
        events: list[str] = []
        children = [Recording(role, events) for role in reversed(list(ROLES))]
        await _maintain.stop(children)

        assert events[:4] == [
            "terminate seal",
            "closed seal",
            "terminate publish",
            "closed publish",
        ]
        assert sorted(events[4:]) == sorted(
            f"{step} {role}"
            for role in ("compact", "clean", "clean-published")
            for step in ("terminate", "closed")
        )

    async def test_writes_are_fenced_before_children_finish(self, log, monkeypatch):

        gate, finishing = asyncio.Event(), asyncio.Event()

        class Finishing:
            ready = False
            _ready_file = None

            def start(self):
                self.ready = True

            def terminate(self):
                self.ready = False
                finishing.set()

            async def wait_closed(self):
                await gate.wait()

        monkeypatch.setattr(runtime, "build", lambda *_: Finishing())
        stream = streamcast.StreamHandle("trades", log=log)
        server = await serve_streams(stream, "127.0.0.1", 0)
        uri = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/trades"
        async with streamcast.publish(uri) as producer:
            assert await producer.send(rows(0, 1)[0]) == 1
            server.close()
            try:
                await asyncio.wait_for(finishing.wait(), 5)
                with pytest.raises(ValueError, match="unavailable"):
                    await stream.send(rows(1, 2)[0])

                assert stream.end_offset == 2
                assert not server.stopping.done()
            finally:
                gate.set()
                await server.wait_closed()


@pytest.mark.parametrize(
    "cadence",
    [
        "seal_every",
        "compact_every",
        "publish_every",
        "clean_every",
        "clean_published_every",
        "flush_every",
    ],
)
@pytest.mark.parametrize(
    "value", [0, -1, float("nan"), float("inf"), -float("inf"), True, "1", None]
)
def test_host_cadences_are_finite_positive(cadence, value):
    if cadence == "flush_every" and value is None:
        assert Maintain(flush_every=None).flush_every is None
    else:
        with pytest.raises(ValueError, match=cadence):
            Maintain(**{cadence: value})
