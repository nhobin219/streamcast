"""That `just bench-load` reports what happened, on made cases of it.

No broker runs here. Each test makes, on purpose, the one moment its figure
used to be wrong in: a probe reaped mid-read, a refused row, a killed owner.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import select
import signal
import sqlite3
import subprocess
import sys
import time
from array import array
from contextlib import closing, suppress
from dataclasses import asdict
from datetime import timedelta
from pathlib import Path
from textwrap import dedent
from typing import Any, cast

import _load_keep
import _load_measure
import load
import pyarrow as pa
import pytest
from _load_measure import Backlog, Busy, Disk, Health, Tree, Usage, split, tree
from _load_publish import Counts, Lines, Publisher, Traffic, text_pool
from litelink import LogConfig, WriteHandle
from streamcast_client import Publication, Rejected
from streamcast_client._protocol import greeting, parse_greeting
from websockets.exceptions import ConnectionClosedError
from websockets.protocol import State

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="reads Linux's /proc")

HERE = Path(__file__).parent


# -- CPU ---------------------------------------------------------------------------

BURNS = """
import subprocess, sys
burn = "import time\\nwhile time.process_time() < 0.3: pass\\nprint(flush=True)\\ninput()"
child = subprocess.Popen(
    [sys.executable, "-c", burn], stdin=subprocess.PIPE, stdout=subprocess.PIPE
)
child.stdout.readline()
print(child.pid, flush=True)
sys.stdin.readline()
child.communicate(b"\\n")
print("reaped", flush=True)
sys.stdin.readline()
"""


@pytest.fixture
def parent():
    """A process whose child has burned 0.3 CPU-s and exits, and is waited
    for, when told to: a supervisor and its probe."""
    with subprocess.Popen(
        [sys.executable, "-c", BURNS],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as process:
        assert process.stdout is not None
        process.stdout.readline()
        yield process
        process.kill()


@pytest.mark.parametrize("listed", [False, True], ids=["before", "after"])
def test_a_child_reaped_during_the_read_is_counted_once(parent, monkeypatch, listed):
    children = _load_measure.children
    reaped = []

    def reap_now(pid: int) -> list[int]:
        found = children(pid)
        if pid == parent.pid and not reaped:
            parent.stdin.write("\n")
            parent.stdin.flush()
            reaped.append(parent.stdout.readline())
            # Listed first, it is gone by the time it is read.
            return found if listed else children(pid)

        return found

    monkeypatch.setattr(_load_measure, "children", reap_now)
    seen = tree(parent.pid)

    assert reaped == ["reaped\n"]
    assert seen is not None and not seen.below
    # Twice would be 0.6. User and system time each lose part of a tick.
    assert 0.25 < seen.own.reaped_cpu_s < 0.5
    assert seen.cpu_s == pytest.approx(seen.own.cpu_s + seen.own.reaped_cpu_s)


def supervised(own: float, reaped: float, **below: float) -> Tree:
    living = {int(pid[1:]): Tree(Usage(cpu_s=cpu)) for pid, cpu in below.items()}
    return Tree(Usage(cpu_s=own, reaped_cpu_s=reaped), living)


def test_the_split_adds_up_across_a_probe_boundary():
    # One probe is alive at the first sample and reaped by the second.
    was = supervised(1.0, 10.0, _7=5.0, _8=0.4)
    now = supervised(1.5, 13.0, _7=7.0, _9=0.2)

    parts = split((was, 7), (now, 7))

    assert parts.role == pytest.approx(2.0)
    assert parts.supervisor == pytest.approx(0.5)
    assert parts.probes == pytest.approx(2.8)
    assert parts.whole == pytest.approx(5.3)


@pytest.mark.parametrize(
    ("after", "pid"),
    [
        (supervised(1.0, 15.0, _9=0.5), 9),  # started again
        (supervised(1.0, 15.0), 7),  # reaped, and its supervisor has yet to say so
        (supervised(1.0, 15.0), None),  # waiting to start again
    ],
)
def test_a_restarted_role_has_no_split(after, pid):
    parts = split((supervised(1.0, 10.0, _7=5.0), 7), (after, pid))

    assert parts.role is None and parts.probes is None
    assert parts.whole == pytest.approx(after.cpu_s - 16.0)


def sample(at: float, busy: float, trees: dict[str, Tree], backlog=None) -> load.Sample:
    roles: dict[str, int | None] = dict.fromkeys(load.ROLES, 7)
    return load.Sample(at, Busy(user=busy), Busy(), Disk(), trees, roles, backlog)


def test_the_cpu_columns_add_up_to_the_whole_cores():
    start = dict.fromkeys(load.ROLES, supervised(0, 0, _7=0))
    end = dict.fromkeys(load.ROLES, supervised(0.1, 0.2, _7=0.4))
    broker = {"broker": Tree(Usage())}, {"broker": Tree(Usage(cpu_s=2.0))}

    spent = load.cpu(sample(0, 0, start | broker[0]), sample(10, 6, end | broker[1]))

    parts = ("broker", "roles", "supervisors", "probes", "other")
    assert spent["total"] == pytest.approx(0.6)
    assert sum(spent[part] for part in parts) == pytest.approx(0.6)
    assert spent["other"] == pytest.approx(0.05)


# -- what the publishers lost ------------------------------------------------------


class Broker:
    """A `Publication` that answers as it is told, one answer a row, and then
    not at all."""

    def __init__(self, *answers: int | Exception) -> None:
        self._answers = list(answers)

    async def submit(self, row: dict) -> asyncio.Future:
        future = asyncio.get_running_loop().create_future()
        if self._answers:
            answer = self._answers.pop(0)
            if isinstance(answer, Exception):
                future.set_exception(answer)
            else:
                future.set_result(answer)

        return future


async def test_every_row_a_sortie_loses_shows_in_its_own_column(tmp_path):
    counts, latencies = Counts(), array("d")
    traffic = Traffic(1, 1.3, 70, 1265, 3079, 61)
    now = time.monotonic()
    publisher = Publisher(
        "ws://unused",
        Lines(0, traffic, text_pool(61, 1 << 16)),
        iter([now]),
        traffic.burst,
        now + 60,
        counts,
        latencies,
    )
    await publisher.offer()
    counts.offered += 3
    counts.dropped += 3
    with pytest.raises(TimeoutError):
        # Two are answered, so 66 of the 70 are sent and 64 wait.
        async with asyncio.timeout(0.2):
            await publisher._pump(Broker(5, Rejected("no such column")))

    ended = asdict(counts) | publisher.unsettled() | {"errors": {}}
    output = tmp_path / "publishers-0.json"
    output.write_text(json.dumps(ended))
    output.with_suffix(".latencies").write_bytes(latencies.tobytes())
    report = load.traffic_report([output], traffic, 60)

    printed = dict(load.COLUMNS)
    names = (
        "rejected",
        "dropped",
        "attempted, unanswered",
        "never sent",
        "acked late",
    )
    assert [printed[name](report) for name in names] == [1, 3, 64, 4, 0]
    assert report["rows"]["acknowledged_in_window"] == 1
    assert report["unaccounted"] == 0


class Closing:
    """A connection that closes under the first send: before its frame is
    written, or once it is and before the send returns."""

    def __init__(self, *, writes: bool) -> None:
        self.written: list[str] = []
        self._writes = writes
        self.protocol = self
        self.state = State.OPEN
        self.close_exc = ConnectionClosedError(None, None)

    async def send(self, frame: str, *, text: bool) -> None:
        if self._writes:
            self.written.append(frame)

        self.state = State.CLOSED
        raise self.close_exc


@pytest.mark.parametrize("writes", [False, True], ids=["unwritten", "written"])
async def test_a_send_cut_short_is_only_an_attempt(writes):
    """The publisher sees the same of both, so it claims neither."""
    traffic = Traffic(1, 1.3, 2, 1265, 3079, 61)
    now = time.monotonic()
    publisher = Publisher(
        "ws://unused",
        Lines(0, traffic, text_pool(61, 1 << 16)),
        iter([now]),
        traffic.burst,
        now + 60,
        Counts(),
        array("d"),
    )
    await publisher.offer()
    connection = Closing(writes=writes)
    info = parse_greeting(
        greeting(stream="sortie-logs", end_offset=1, replay=None, durable=True)
    )
    with pytest.raises(ConnectionClosedError):
        await publisher._pump(Publication(cast(Any, connection), info, "sortie-logs"))

    assert len(connection.written) == writes
    assert publisher.unsettled() == {"attempted": 1, "never_sent": 1}


async def test_a_row_answered_twice_is_counted_once():
    counts = Counts()
    traffic = Traffic(1, 1.3, 1, 1265, 3079, 61)
    now = time.monotonic()
    publisher = Publisher(
        "ws://unused",
        Lines(0, traffic, text_pool(61, 1 << 16)),
        iter([now]),
        1,
        now + 60,
        counts,
        array("d"),
    )
    await publisher.offer()
    (held,) = publisher._box
    for offset in (5, 6):  # the second, of a row sent again after a reconnect
        answer = asyncio.get_running_loop().create_future()
        answer.set_result(offset)
        publisher._ack(answer, held)

    assert counts.acknowledged_in_window == 1
    assert not publisher.unsettled()


# -- lag, backlog and health -------------------------------------------------------

NOW = 1_800_000_030.0
"""Thirty seconds past a minute, so 25 past the last flushed publish."""


@pytest.fixture
def database(tmp_path):
    """A log's own tables, as far as `Backlog` reads them."""
    path = tmp_path / "log" / "buffer.db"
    path.parent.mkdir()
    config = LogConfig(
        staging_snapshot_retention=timedelta(minutes=15),
        published_snapshot_retention=timedelta(hours=1),
    )
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE meta (k TEXT, v TEXT);
            CREATE TABLE buffer (
                litelink_offset INTEGER PRIMARY KEY AUTOINCREMENT, streamcast_ts INTEGER
            );
            CREATE TABLE extent (
                start_offset INTEGER, end_offset INTEGER, rel_path TEXT, named_at INTEGER
            );
            CREATE TABLE pending_delete (rel_path TEXT, superseded_at INTEGER);
            CREATE TABLE awaiting_swap (rel_path TEXT);
        """)
        db.execute("INSERT INTO meta VALUES ('config', ?)", (config.to_json(),))
        yield path, db


def test_kept_files_are_not_a_backlog(database):
    path, db = database
    db.execute("INSERT INTO meta VALUES ('published_through', '10')")
    db.execute("INSERT INTO buffer VALUES (10, ?)", (int(NOW - 90) * 10**6,))
    db.execute("DELETE FROM buffer")  # published, and cleaned
    (path.parent / "one.parquet").write_bytes(b"x")
    db.execute("INSERT INTO extent VALUES (1, 11, 'log/one.parquet', ?)", (NOW - 60,))
    db.execute("INSERT INTO pending_delete VALUES ('log/old', ?)", (NOW - 60,))
    db.execute("INSERT INTO pending_delete VALUES ('s3://b/old', ?)", (NOW - 1800,))
    db.commit()

    seen = Backlog.read(path, NOW)

    assert not any(seen.due.values())
    assert seen.unpublished_rows == 0 and seen.oldest_unpublished_s == 0
    assert seen.kept["published, in staging"] == 1
    assert seen.kept["deletes in grace, staging"] == 1
    assert seen.kept["deletes in grace, published"] == 1


def test_work_is_due_to_the_role_that_does_it(database):
    path, db = database
    db.execute("INSERT INTO meta VALUES ('published_through', '10')")
    db.executemany(
        "INSERT INTO buffer VALUES (?, ?)",
        [(offset, int(NOW - 100 + offset) * 10**6) for offset in range(8, 41)],
    )
    for start, end, name, named in (
        (11, 21, "log/before-the-flush", NOW - 40),
        (21, 31, "log/since-the-flush", NOW - 10),
        (31, 36, None, None),
    ):
        db.execute("INSERT INTO extent VALUES (?, ?, ?, ?)", (start, end, name, named))
        if name:
            (path.parents[1] / name).write_bytes(b"x")

    db.execute("INSERT INTO pending_delete VALUES ('log/old', ?)", (NOW - 1000,))
    db.execute("INSERT INTO pending_delete VALUES ('s3://b/old', ?)", (NOW - 4000,))
    db.commit()

    seen = Backlog.read(path, NOW)

    assert seen.due == {
        "seal": 1,
        "compact": 0,
        "publish": 1,
        "clean": 3,  # rows 8 to 10
        "clean files": 1,
        "clean-published": 1,
    }
    assert seen.kept["sealed, before their flush"] == 1
    assert seen.unpublished_rows == 30
    assert seen.oldest_unpublished_s == 89  # row 11's own stamp


MIB = 1 << 20


@pytest.mark.parametrize(
    ("config", "flushes", "taken", "held"),
    [
        # Full as soon as it is sealed, so compaction is finished with it.
        (LogConfig(target_compact_size=1), 0, 1, {}),
        (LogConfig(), 0, 0, {"sealed, before their flush": 1}),
        # The in-progress file, grown over copies a flush had pushed.
        (LogConfig(compact_max_files=2), 3, 1, {}),
        (
            LogConfig(target_compact_size=MIB, target_compact_step_size=1),
            3,
            0,
            {"merged, before their swap": 1},
        ),
    ],
    ids=["finished", "unfinished", "swap", "swap held"],
)
def test_publish_is_due_what_a_pass_between_flushes_takes(
    tmp_path, config, flushes, taken, held
):
    """Against litelink's own `publish`, on a log of its own."""
    path = tmp_path / "log" / "buffer.db"
    schema = pa.schema([("streamcast_ts", pa.int64())])

    def read() -> Backlog:
        # Before any flush there has been, so none of it is late.
        return Backlog.read(path, 0)

    def unpublished() -> int:
        seen = read()
        with closing(sqlite3.connect(path)) as db:
            (owed,) = db.execute("SELECT count(*) FROM awaiting_swap").fetchone()

        return owed + (seen.unpublished_rows > 0)

    with WriteHandle.new(tmp_path, "log", schema=schema, config=config) as log:
        for _ in range(max(1, flushes)):
            log.append({"streamcast_ts": 1})
            log.seal(flush=True)
            if flushes:
                log.publish(flush=True)

        if flushes:
            log.compact()

        before, waiting = read(), unpublished()
        log.publish()

        assert waiting == 1
        assert before.due["publish"] == taken
        assert waiting - unpublished() == taken
        assert read().due["publish"] == 0
        kept = ("sealed, before their flush", "merged, before their swap")
        assert {name: before.kept[name] for name in kept if before.kept[name]} == held


def test_a_missed_sample_is_not_a_published_log():
    late = Backlog(5, 40.0, {"publish": 2}, {})
    none = Backlog(0, 0.0, {"publish": 0}, {})
    trees: dict[str, Tree] = {}
    samples = [
        sample(at, 0, trees, backlog)
        for at, backlog in enumerate([none, late, None, late, none])
    ]

    report = load.backlog_report(samples, 2)

    assert report["missed"] == 1
    assert report["worst_unpublished_s"] == 40
    assert report["due"]["publish"]["at_stop"] is None
    assert report["due"]["publish"]["longest_due_s"] == 2
    assert load.lag({"backlog": report}) == "40 (1 missed)"
    assert load.lag({"backlog": load.backlog_report([samples[2]], 0)}) == (
        "n/a (1 missed)"
    )


def test_a_503_and_a_timeout_are_failed_checks():
    answers = iter([200, 503, None, 503, 200, 503])

    def ask(timeout: float) -> int:
        status = next(answers)
        if status is None:
            time.sleep(timeout)
            raise TimeoutError

        return status

    health = Health(ask, period_s=10, timeout_s=0.05)
    for _ in range(6):
        health.check()

    assert (health.checks, health.failures, health.longest_run) == (6, 4, 3)
    assert health.slowest_s >= 0.05


# -- teardown ----------------------------------------------------------------------

DRIVER = """
import os, sys
from pathlib import Path
import _load_keep

with _load_keep.kept(Path(sys.argv[1])) as keeper:
    # A supervisor and its role: a leader with a child in a session of its own.
    role = "import os, time; os.setsid(); print(os.getpid(), flush=True); time.sleep(600)"
    leader = (
        "import subprocess, sys;"
        f"subprocess.run([sys.executable, '-c', {role!r}])"
    )
    log = Path(sys.argv[1], "log")
    supervisor = keeper.start("seal", [sys.executable, "-c", leader], dict(os.environ), log)
    while not log.read_text().endswith("\\n"):
        pass
    print(os.getpid(), keeper.pid, supervisor, log.read_text().strip(), keeper.work, flush=True)
    sys.stdin.readline()
    keeper.finished()
"""


@pytest.mark.parametrize("killed", ["driver", "keeper", "leader"])
def test_a_killed_owner_leaves_no_process_and_no_file(tmp_path, killed):
    with subprocess.Popen(
        [sys.executable, "-c", DRIVER, str(tmp_path)],
        env=os.environ | {"PYTHONPATH": str(HERE)},
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as process:
        assert process.stdout is not None
        *pids, work = process.stdout.readline().split()
        pids = dict(
            zip(("driver", "keeper", "leader", "role"), map(int, pids), strict=True)
        )
        assert Path(work).is_dir()
        handles = {name: os.pidfd_open(pid) for name, pid in pids.items()}
        try:
            signal.pidfd_send_signal(handles[killed], signal.SIGKILL)
            if killed == "leader":  # the driver finds out when it next asks
                assert select.select([handles["keeper"]], [], [], 20)[0]

            _, said = process.communicate("\n", timeout=20)
            for handle in handles.values():
                assert select.select([handle], [], [], 10)[0], "still running"

        finally:  # a failure must not leave behind what it found
            for handle in handles.values():
                with suppress(ProcessLookupError):
                    signal.pidfd_send_signal(handle, signal.SIGKILL)

                os.close(handle)

    assert not Path(work).exists()
    if killed == "leader":
        assert "RunEnded: seal exited -9 during the run" in said


SETUP = """
import os, sys
from pathlib import Path
import load

class Store:
    def __init__(self, **_): pass
    def mkdir(self, _): pass

load.s3fs.S3FileSystem = Store
record = b'{"pending": null, "observed": {"state": "serving"}}'
load.request = lambda *_, **__: (200, "", record)
here, cpus = Path(sys.argv[1]), os.sched_getaffinity(0)
rig = load.Rig(str(here / "bin/rustfs"), here / "bin", cpus, cpus, here)
with load.office(rig, "off", here):
    pass
"""


@pytest.mark.parametrize("helper", ["streamcast init-registry", "python", "sh"])
def test_a_driver_killed_during_setup_leaves_no_helper(tmp_path, helper):
    """`load.office` itself, with the helper hung where the driver is killed."""
    hung = tmp_path / "hung"
    hang = f"echo $$ > {hung}.part; mv {hung}.part {hung}; exec sleep 600"
    (tmp_path / "bin").mkdir()
    for name, does in (
        ("rustfs", "exec sleep 600"),
        ("streamcast", '[ "$1" = init-registry ] || exec sleep 600'),
        ("python", ""),
        ("sh", 'exec /bin/sh "$@"'),
    ):
        tool = tmp_path / "bin" / name
        first, _, argument = helper.partition(" ")
        hangs = f'[ "{argument}" != "" ] && [ "$1" != "{argument}" ] || {{ {hang}; }}'
        lines = ["#!/bin/sh", *([hangs] if name == first else []), does]
        tool.write_text("\n".join(lines) + "\n")
        tool.chmod(0o755)

    with subprocess.Popen(
        [sys.executable, "-c", SETUP, str(tmp_path)],
        env=os.environ | {"PYTHONPATH": str(HERE)},
    ) as driver:
        while not hung.exists():
            assert driver.poll() is None, "setup ended before the helper"
            time.sleep(0.01)

        assert list(tmp_path.glob("*-load"))
        handle = os.pidfd_open(int(hung.read_text()))
        try:
            driver.kill()
            assert select.select([handle], [], [], 10)[0], "still running"
        finally:  # a failure must not leave behind what it found
            with suppress(ProcessLookupError):
                signal.pidfd_send_signal(handle, signal.SIGKILL)

            os.close(handle)

    # Deleted last, by the keeper, once nothing of the run is alive.
    deadline = time.monotonic() + 10
    while left := list(tmp_path.glob("*-load")):
        assert time.monotonic() < deadline, left
        time.sleep(0.01)


def test_a_secret_reaches_a_service_and_no_file(tmp_path):
    seen = tmp_path / "seen"
    read = (
        "import os, stat;"
        "file = open('/proc/self/fd/0');"
        "mode = stat.S_IMODE(os.fstat(file.fileno()).st_mode);"
        "print(oct(mode), len(file.read()))"
    )
    driver = f"""
import os, sys
from pathlib import Path
import _load_keep

with _load_keep.kept(Path({str(tmp_path)!r})) as keeper:
    command = [sys.executable, "-c", {read!r}]
    keeper.start("broker", command, dict(os.environ), Path({str(seen)!r}),
                 secret="s" * 43, finishes=True)
    while not keeper.finished():
        pass
    for path in Path({str(tmp_path)!r}).rglob("*"):
        assert path.is_dir() or "s" * 43 not in path.read_text()
"""
    subprocess.run(
        [sys.executable, "-c", driver],
        env=os.environ | {"PYTHONPATH": str(HERE)},
        check=True,
        timeout=30,
    )

    assert seen.read_text() == "0o600 43\n"


# -- the setup recipe --------------------------------------------------------------


def recipe() -> str:
    """The README's whole block, the benchmark's own command included."""
    text = (HERE / "README.md").read_text()
    block = text[text.index("version=") :]
    return block[: block.index("```")]


@pytest.mark.parametrize(
    ("breaks", "reaches"),
    [
        ({"curl": "exit 22"}, []),
        ({"curl": "echo not RustFS > $archive"}, []),
        ({"sha256sum": "exit 0", "unzip": "echo unzip >> $ran; exit 9"}, ["unzip"]),
        ({"sha256sum": "exit 0"}, ["unzip", "just"]),
    ],
    ids=["no download", "another archive", "no extraction", "verified"],
)
def test_the_rustfs_recipe_stops_at_what_fails(tmp_path, breaks, reaches):
    """In a shell without `set -e`, as a reader pastes it, over the binary an
    earlier setup left."""
    tools = tmp_path / "tools"
    tools.mkdir()
    ran = tmp_path / "ran"
    stale = tmp_path / "rustfs" / "rustfs"
    stale.parent.mkdir()
    stale.touch(0o755)
    does = {
        "curl": "echo RustFS > $archive",
        "unzip": "echo unzip >> $ran",
        "just": "echo just >> $ran",
    } | breaks
    for name, script in does.items():
        tool = tools / name
        tool.write_text(
            dedent(f"""\
            #!/bin/sh
            ran={ran}
            for archive; do archive="${{archive##*/}}"; done
            {script}
        """)
        )
        tool.chmod(0o755)

    shell = subprocess.run(
        ["bash", "-c", recipe()],
        cwd=tmp_path,
        env={"PATH": f"{tools}:{os.environ['PATH']}", "HOME": str(tmp_path)},
        capture_output=True,
        timeout=30,
    )

    assert (shell.returncode == 0) == ("just" in reaches)
    assert (ran.read_text().split() if ran.exists() else []) == reaches


def test_the_keeper_reads_only_the_standard_library():
    # It starts in the middle of a measurement, beside what is measured.
    names = re.findall(
        r"^(?:from|import) (\w+)", Path(_load_keep.__file__).read_text(), re.MULTILINE
    )
    assert set(names) - {"__future__"} <= sys.stdlib_module_names
