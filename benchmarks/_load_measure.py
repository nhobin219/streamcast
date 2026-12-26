"""What `load.py` reads while a run is under way: /proc, the log, and `/livez`.

Everything here is read from outside the broker and its roles, on the CPUs
they do not have, so measuring them costs them nothing but the locks a read
takes.
"""

from __future__ import annotations

import http.client
import os
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from pathlib import Path

from _load_keep import children

PROC = Path("/proc")
TICKS = os.sysconf("SC_CLK_TCK")


# -- processes ---------------------------------------------------------------------


@dataclass(frozen=True)
class Usage:
    """One process since it started."""

    cpu_s: float = 0.0
    reaped_cpu_s: float = 0.0
    """The CPU of the children it has already waited for, which the kernel adds
    to its parent's. It is how a probe that lived 50 ms between two samples is
    still counted."""
    write_bytes: int = 0
    """Its reaped children's too: the kernel keeps no separate figure."""
    rss_kib: int = 0
    anon_kib: int = 0
    """The part of RSS no page-cache reclaim can give back."""


@dataclass(frozen=True)
class Tree:
    """A process and every living descendant, read as of one moment."""

    own: Usage
    below: dict[int, Tree] = field(default_factory=dict)

    @property
    def cpu_s(self) -> float:
        below = sum(child.cpu_s for child in self.below.values())
        return self.own.cpu_s + self.own.reaped_cpu_s + below

    @property
    def write_bytes(self) -> int:
        below = sum(child.write_bytes for child in self.below.values())
        return self.own.write_bytes + below

    @property
    def rss_kib(self) -> int:
        """Pages two of them share count twice, unlike in a cgroup's charge."""
        return self.own.rss_kib + sum(child.rss_kib for child in self.below.values())

    @property
    def anon_kib(self) -> int:
        return self.own.anon_kib + sum(child.anon_kib for child in self.below.values())


def usage(pid: int) -> Usage | None:
    """One process, or None if it is gone. A zombie is not: its CPU is still
    its own until its parent waits for it."""
    directory = PROC / str(pid)
    try:
        # The command is in parentheses and can hold anything, spaces included.
        stat = (directory / "stat").read_text().rpartition(")")[2].split()
        status = _pairs(directory / "status")
    except (FileNotFoundError, ProcessLookupError):
        return None

    if stat[0] == "X":  # being waited for: its parent has its CPU already
        return None

    try:
        io = _pairs(directory / "io")
    except (OSError, ValueError):
        io = {}  # refused while a process exits; its parent has it by the next sample

    user, system, reaped_user, reaped_system = (int(n) / TICKS for n in stat[11:15])
    return Usage(
        cpu_s=user + system,
        reaped_cpu_s=reaped_user + reaped_system,
        write_bytes=int(io.get("write_bytes", "0")),
        rss_kib=int(status.get("VmRSS", "0").split()[0]),
        anon_kib=int(status.get("RssAnon", "0").split()[0]),
    )


def tree(pid: int) -> Tree | None:
    """`pid` and its descendants, or None if it is gone.

    A child waited for between reading its parent's counters and listing its
    parent's children is in neither, and one waited for a moment later could
    be in both. Reading the parent again tells: its counters of reaped children
    moved, or a listed child has gone. Then the whole of it is read again. What
    is left is a child too short for a counter to move: under 10 ms each of user
    and system time.
    """
    while True:
        own = usage(pid)
        if own is None:
            return None

        below = {child: tree(child) for child in children(pid)}
        after = usage(pid)
        whole = {child: read for child, read in below.items() if read is not None}
        if (
            after is not None
            and after.reaped_cpu_s == own.reaped_cpu_s
            and len(whole) == len(below)
        ):
            return Tree(own, whole)


@dataclass(frozen=True)
class Split:
    """The CPU one container used between two samples, in seconds.

    `role` and `probes` are None when the role restarted between them: what
    its first life used is then with its supervisor's reaped children, among
    the probes', and no counter tells the two apart. `whole` still holds."""

    whole: float
    role: float | None
    supervisor: float
    probes: float | None


def split(before: tuple[Tree, int | None], after: tuple[Tree, int | None]) -> Split:
    """Each end is a supervisor's tree and the pid it gave for its role."""
    (was, role), (now, still) = before, after
    whole = now.cpu_s - was.cpu_s
    supervisor = now.own.cpu_s - was.own.cpu_s
    if role is None or role != still or role not in was.below or role not in now.below:
        return Split(whole, None, supervisor, None)

    own = now.below[role].cpu_s - was.below[role].cpu_s
    return Split(whole, own, supervisor, whole - own - supervisor)


def peak_rss_kib(pid: int) -> int:
    """The kernel's own high-water mark, for one process that is still alive."""
    try:
        return int(_pairs(PROC / str(pid) / "status").get("VmHWM", "0").split()[0])
    except (FileNotFoundError, ProcessLookupError):
        return 0


def _pairs(path: Path) -> dict[str, str]:
    pairs = (line.partition(":") for line in path.read_text().splitlines())
    return {key: value.strip() for key, _, value in pairs}


# -- the machine -------------------------------------------------------------------


@dataclass(frozen=True)
class Busy:
    """CPU seconds spent on some CPUs since boot, by anything on the machine."""

    user: float = 0.0
    system: float = 0.0
    interrupts: float = 0.0
    stolen: float = 0.0
    """By the hypervisor, for another guest."""

    @property
    def total(self) -> float:
        return self.user + self.system + self.interrupts + self.stolen

    @classmethod
    def on(cls, cpus: set[int]) -> Busy:
        names = {f"cpu{cpu}" for cpu in cpus}
        found = [0, 0, 0, 0]
        for line in (PROC / "stat").read_text().splitlines():
            name, *values = line.split()
            if name in names:
                user, nice, system, _, _, irq, softirq, steal = map(int, values[:8])
                spent = user + nice, system, irq + softirq, steal
                found = [a + b for a, b in zip(found, spent, strict=True)]

        return cls(*(ticks / TICKS for ticks in found))

    def since(self, before: Busy, seconds: float) -> dict[str, float]:
        """In vCPU."""
        return {
            name: (getattr(self, name) - getattr(before, name)) / seconds
            for name in ("total", "user", "system", "interrupts", "stolen")
        }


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


# -- the log -----------------------------------------------------------------------


@dataclass(frozen=True)
class Unpublished:
    """Rows above the published watermark, as of one read."""

    unpublished_rows: int
    oldest_unpublished_s: float
    """Since the broker stamped it, on taking it; 0 when all are published."""

    @classmethod
    def read(cls, database: Path, now: float | None = None) -> Unpublished:
        now = time.time() if now is None else now
        # Never through litelink: its open path recovers, which writes. One
        # transaction, so the watermark and what it is compared with agree.
        with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            meta = dict(db.execute("SELECT k, v FROM meta").fetchall())
            through = int(meta.get("published_through", 0))
            last = db.execute(
                "SELECT coalesce(max(seq), 0) FROM sqlite_sequence WHERE name = 'buffer'"
            ).fetchone()[0]
            # Unpublished rows never leave the buffer, sealed or not.
            stamped = db.execute(
                "SELECT streamcast_ts FROM buffer WHERE litelink_offset > ?"
                " ORDER BY litelink_offset LIMIT 1",
                (through,),
            ).fetchone()

        return cls(
            unpublished_rows=last - through,
            oldest_unpublished_s=0.0 if stamped is None else now - stamped[0] / 1e6,
        )


# -- the broker's health -----------------------------------------------------------


class Health:
    """One question asked at a cadence, on a thread of its own: a saturated
    broker takes seconds to answer, and the samples must not wait with it.

    Anything but a 200 within the timeout is a failure, and its time counts:
    the slowest answers are the ones that never came."""

    def __init__(
        self, ask: Callable[[float], int], *, period_s: float, timeout_s: float
    ) -> None:
        self._ask = ask
        self._period_s = period_s
        self._timeout_s = timeout_s
        self.checks = 0
        self.failures = 0
        self._running = 0
        self.longest_run = 0
        """Consecutive failures: a kubelet restarts the container at 3."""
        self.slowest_s = 0.0

    def check(self) -> None:
        asked = time.monotonic()
        try:
            status = self._ask(self._timeout_s)
        except (OSError, http.client.HTTPException):
            status = 0

        took = time.monotonic() - asked
        failed = status != 200 or took > self._timeout_s
        self.checks += 1
        self.failures += failed
        self._running = self._running + 1 if failed else 0
        self.longest_run = max(self.longest_run, self._running)
        self.slowest_s = max(self.slowest_s, took)

    @contextmanager
    def asking(self) -> Iterator[None]:
        done = threading.Event()

        def ask() -> None:
            due = time.monotonic()
            while not done.wait(max(0.0, due - time.monotonic())):
                self.check()
                due = max(due + self._period_s, time.monotonic())

        thread = threading.Thread(target=ask)
        thread.start()
        try:
            yield
        finally:
            done.set()
            thread.join()

    def report(self) -> dict[str, float]:
        return {
            "period_s": self._period_s,
            "timeout_s": self._timeout_s,
            "checks": self.checks,
            "failures": self.failures,
            "longest_run": self.longest_run,
            "slowest_s": self.slowest_s,
        }
