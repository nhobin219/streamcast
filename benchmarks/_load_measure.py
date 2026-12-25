"""What `load.py` reads while a run is under way: /proc, and the log's own state.

Everything here is read from outside the broker and its roles, on the CPUs
they do not have, so measuring them costs them nothing but the locks a read
takes.
"""

from __future__ import annotations

import os
import sqlite3
from contextlib import closing
from dataclasses import dataclass, fields
from pathlib import Path

PROC = Path("/proc")
TICKS = os.sysconf("SC_CLK_TCK")


@dataclass
class Usage:
    """One process, or a tree of them, since each started."""

    cpu_s: float = 0.0
    write_bytes: int = 0
    rss_kib: int = 0
    anon_kib: int = 0
    """The part of RSS no page-cache reclaim can give back, so the part that
    gets a container OOM-killed."""

    def __add__(self, other: Usage) -> Usage:
        return Usage(
            *(getattr(self, f.name) + getattr(other, f.name) for f in fields(self))
        )


def usage(pid: int) -> Usage:
    """One process, with the children it has already waited for: the kernel
    adds a reaped child's CPU and I/O to its parent's, which is how a probe
    that lived two seconds between samples is still counted."""
    directory = PROC / str(pid)
    try:
        # The command is in parentheses and can hold anything, spaces included.
        stat = (directory / "stat").read_text().rpartition(")")[2].split()
        status = _pairs(directory / "status")
    except (FileNotFoundError, ProcessLookupError):
        return Usage()

    try:
        io = _pairs(directory / "io")
    except (OSError, ValueError):
        io = {}  # refused while a process exits; its parent has it by the next sample

    return Usage(
        cpu_s=sum(map(int, stat[11:15])) / TICKS,
        write_bytes=int(io.get("write_bytes", "0")),
        rss_kib=int(status.get("VmRSS", "0").split()[0]),
        anon_kib=int(status.get("RssAnon", "0").split()[0]),
    )


def tree(pid: int) -> Usage:
    """`usage` of a process and every living descendant."""
    total = usage(pid)
    try:
        children = (PROC / str(pid) / "task" / str(pid) / "children").read_text()
    except (FileNotFoundError, ProcessLookupError):
        return total

    return sum(map(tree, map(int, children.split())), total)


def peak_rss_kib(pid: int) -> int:
    """The kernel's own high-water mark, which no sampling can miss."""
    try:
        return int(_pairs(PROC / str(pid) / "status").get("VmHWM", "0").split()[0])
    except (FileNotFoundError, ProcessLookupError):
        return 0


def _pairs(path: Path) -> dict[str, str]:
    pairs = (line.partition(":") for line in path.read_text().splitlines())
    return {key: value.strip() for key, _, value in pairs}


def busy_s(cpus: set[int]) -> float:
    """CPU seconds spent on `cpus` since boot, by any process on the machine."""
    names = {f"cpu{cpu}" for cpu in cpus}
    ticks = 0
    for line in (PROC / "stat").read_text().splitlines():
        name, *values = line.split()
        if name in names:
            user, nice, system, _idle, _iowait, irq, softirq, steal = values[:8]
            ticks += sum(map(int, (user, nice, system, irq, softirq, steal)))

    return ticks / TICKS


@dataclass(frozen=True)
class Disk:
    """A block device's writes since boot, everything on the machine included."""

    writes: int = 0
    bytes: int = 0

    @classmethod
    def under(cls, path: Path) -> Disk:
        device = path.stat().st_dev
        wanted = [str(os.major(device)), str(os.minor(device))]
        for line in (PROC / "diskstats").read_text().splitlines():
            values = line.split()
            if values[:2] == wanted:
                return cls(int(values[7]), int(values[9]) * 512)

        return cls()  # an overlay or a tmpfs has no device of its own


@dataclass(frozen=True)
class Backlog:
    """The work each role has waiting, from the log's own bookkeeping."""

    unsealed_files: int
    """Files the appender has cut and `seal` has not written yet."""
    staged_files: int
    staged_bytes: int
    pending_deletes: int

    @classmethod
    def read(cls, database: Path) -> Backlog:
        # Never through litelink: its open path recovers, which writes.
        with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True)) as db:
            (unsealed,) = db.execute(
                "SELECT count(*) FROM extent"
                " WHERE end_offset IS NOT NULL AND rel_path IS NULL"
            ).fetchone()
            files, staged = db.execute(
                "SELECT count(*), coalesce(sum(bytes), 0) FROM extent"
                " WHERE rel_path IS NOT NULL"
            ).fetchone()
            (deletes,) = db.execute("SELECT count(*) FROM pending_delete").fetchone()

        return cls(unsealed, files, staged, deletes)
