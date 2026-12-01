"""What one replay costs the broker in memory: about a page, not its range.

A replay used to be one scan of its whole range: DuckDB sorted it and handed
it back as one Arrow batch, and every row of that batch became a dict before
the first was sent. Measured on 100,000 rows of ~8 KB, that was 2.0 GiB above
idle for one subscriber, on a broker whose `max_replay` admitted it. Now it is
read in pages of at most `REPLAY_PAGE_BYTES` (`_log.replay`), each released
before the next, and this test holds the peak to a bound the old path exceeds
severalfold.

Measured in a child process, so the peak is this replay's and not whatever the
suite allocated before it. The child warms up with a short replay first —
DuckDB, its extensions and the log's metadata are paid once per process, and
they are not what this is about — and reports its resident set before the
large replay and its high-water mark after. The high-water mark includes the
warm-up's, so the difference can only overstate the replay's own growth.
"""

from __future__ import annotations

import asyncio
import subprocess
import sys
from pathlib import Path

import litelink
import pyarrow as pa
import pytest

import streamcast
from streamcast import _log

ROWS = 40_000
WIDTH = 4_096
"""~160 MiB of text in Arrow. Repetitive, so the Parquet is small and the
test spends its time reading rather than writing; what a replay holds is the
decoded rows, which compression does not shrink."""

BOUND_MIB = 300
"""Measured on Linux aarch64, 4 cores, Python 3.13, with `DUCKDB`: 566-623 MiB
above the warm process with the single scan, 103-126 MiB paged — most of that
DuckDB decoding a whole 64 MiB Parquet row group for each page that touches
it. The bound sits at about half the old cost, so the old path cannot pass it,
with room above the new one for a runner's allocator. A replay plan that
summed its widths in a DuckDB window, which buffers every row's text, measured
310 MiB and failed it too."""

DUCKDB = litelink.DuckDBPolicy(memory_limit_mib=1_024, threads=2)
"""Pinned, so the bound measures the paging and not the runner.

DuckDB decodes a row group per thread, and its default thread count is the
host's cores: the same replay grew 76, 153, 195 and 225 MiB at 1, 4, 8 and 16
threads, so on an unpinned larger runner the bound drifts toward its ceiling.
Its default memory limit is a share of the host's RAM, for the same reason.
The limit is well above what a page needs and below what the single scan's
sort would, so it bounds DuckDB's pool without deciding the measurement."""

SCHEMA = {
    "type": "object",
    "properties": {"key": {"type": "string"}, "body": {"type": "string"}},
    "required": ["key", "body"],
}

pytestmark = pytest.mark.skipif(
    not Path("/proc/self/status").exists(),
    reason="reads the resident set from /proc",
)


def _kib(field: str) -> int:
    with Path("/proc/self/status").open() as status:
        for line in status:
            if line.startswith(field):
                return int(line.split()[1])

    msg = f"no {field} in /proc/self/status"
    raise RuntimeError(msg)


async def _measure(root: str) -> None:
    stream = streamcast.StreamHandle.open(
        streamcast.Stream(
            spec=streamcast.StreamSpec(name="wide", schema=SCHEMA),
            storage=streamcast.Storage(root=Path(root), duckdb=DUCKDB),
        ),
        initialization="create_if_absent",
    )
    try:
        log = stream.log
        assert log is not None
        end = log.end_offset()
        async for _ in _log.replay(log, end - 10, end):
            pass

        before = _kib("VmRSS:")
        count = 0
        async for _ in _log.replay(log, 1, end):
            count += 1

        peak = _kib("VmHWM:")
        assert count == ROWS, count
        print((peak - before) // 1024)
    finally:
        await stream.aclose()


def child(root: str) -> None:
    """The measurement, run in a fresh interpreter by the test below."""
    asyncio.run(_measure(root))


def test_a_large_replay_holds_a_page_not_its_range(tmp_path):
    made = streamcast.StreamHandle.open(
        streamcast.Stream(
            spec=streamcast.StreamSpec(name="wide", schema=SCHEMA),
            storage=streamcast.Storage(root=tmp_path),
        ),
        initialization="create_if_absent",
    )
    assert made.log is not None
    made.log.close()
    table = pa.table(
        {
            "key": [f"k{i % 50}" for i in range(ROWS)],
            "body": [f"{i:08d}" + "x" * (WIDTH - 8) for i in range(ROWS)],
        }
    )
    streamcast.StreamHandle.ingest(
        "wide", table, root=tmp_path, publish=False, flush=True
    )

    script = (
        "import sys; from tests.test_replay_memory import child; child(sys.argv[1])"
    )
    done = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)],
        cwd=Path(__file__).resolve().parent.parent,
        capture_output=True,
        text=True,
        timeout=50,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    growth = int(done.stdout.split()[-1])
    print(f"peak RSS growth of a {ROWS:,}-row replay: {growth} MiB")
    assert growth < BOUND_MIB, growth
