"""The maintainer: a subprocess that keeps a stream's log from growing forever.

**Nothing in this library sealed before this existed, and that was a defect
rather than a missing convenience.** litelink is explicit — *"A maintainer is
not optional. Nothing seals unless something calls `seal()`"* — and a
streamcast server calls neither it nor `advance()`. Measured on 120,000 rows
through a server: every row still in the SQLite buffer, zero Parquet files, a
2.6 MB `buffer.db` still growing, and a DuckDB read cache mirroring the
unsealed tail at roughly 1.1x the payload. One maintainer pass turned that
into one 0.7 MB Parquet file and an empty buffer.

**A subprocess, always, and not a thread.** A seal is CPU-bound pure Python —
most of its commit is pyiceberg copying table metadata — so it starves a thread
sharing its interpreter even while holding no lock. litelink measured appends
running 45.2 ms behind an in-process seal. On a fan-out server that is 45 ms in
which no message is fanned out, no subscriber is served and no keepalive is
answered, surfacing as latency spikes that look like a network problem. There
is deliberately no `thread=True` to get that wrong with.

**Five processes, one per role — litelink's recommended split.** A step gets
its own process when it is heavy on CPU or the network:

| role | runs | why it stands alone |
|---|---|---|
| `seal` | `seal()`, flushed per `flush_every` | pure-Python CPU work; bounds the unsealed tail |
| `compact` | `compact()` | the heaviest CPU work; beside `seal` it would delay it |
| `publish` | `publish()`, flushed per `flush_every` | the network: one push to a slow bucket can take a minute |
| `clean` | `evict("buffer")` in chunks, `evict("staging")`, `reclaim("staging")`, `sweep("staging")`, then optional `reclaim("buffer")` | local disk, freed promptly |
| `clean-published` | `reclaim("published")`, `sweep("published")` | deletes and listing on the published table |

Local cleanup is one process, in that order. Buffer eviction deletes rows in
SQLite. Staging eviction and reclaim update metadata, with eviction queuing
files for reclaim to delete. The sweep clears stranded staging metadata
before any buffer vacuum copies live SQLite pages.
The published table's cleanup is apart because on object storage it is
network calls, and a slow listing of a bucket must not delay freeing local
disk. **`evict()` is what deletes buffer rows confirmed published** — `seal()`
and `publish()` move data and delete nothing — so a split without `clean`
grows `buffer.db` without bound.

The cost is memory: each process is a full interpreter with litelink, pyarrow,
pyiceberg and duckdb loaded, ~150-200 MB RSS, so five per server where there
was one. That buys isolation between the steps — a minute-long push never
delays a seal — which is the trade litelink's split makes.

**Two processes on one log is litelink's own shape**, not a liberty taken here:
its `examples/adsb/` runs the writer and the maintainer separately, and the
claim table coordinates them. Each pass claims the offset range it works on, so
the server's appends and this process's seals never contend for the same rows.

**It dies with the server, on purpose** — however the server dies, SIGKILL
included (`_process`). litelink allows one writer, so when the server is gone
nothing is appending and an unsealed buffer is not growing — there is nothing
for an orphaned maintainer to do but hold ~207 MB and contend for the next
server's leases. The interesting direction
is the other one: a maintainer that dies while the server lives puts the
library straight back into the state above, silently. So `Supervisor` restarts
it, which litelink's leases make safe — they lapse, and the next process takes
them.
"""

from __future__ import annotations

import _thread
import argparse
import asyncio
import contextlib
import itertools
import math
import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass, field, replace
from pathlib import Path
from threading import Event, Lock, Thread, Timer
from typing import TYPE_CHECKING, Final, Protocol

import litelink
import msgspec
from streamcast_client._passes import Completed as Completed
from streamcast_client._passes import Failed as Failed

from streamcast import _buffer, _metadata, _plan, _replicate, _retention, _spill
from streamcast._process import popen
from streamcast_supervise._names import Role

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

# Cadences per role, litelink's own (`examples/adsb/maintainer.py`). They
# differ by orders of magnitude because the costs do: `seal` is an indexed
# read of one row when there is nothing to seal, compaction reads and rewrites
# whole files, local cleanup is metadata commits, and the published table's
# cleanup waits on a network — and its sweep lists at most every four hours
# however often it is called.
SEAL_EVERY: Final = 0.25
COMPACT_EVERY: Final = 10.0
PUBLISH_EVERY: Final = 10.0
CLEAN_EVERY: Final = 10.0
CLEAN_PUBLISHED_EVERY: Final = 60.0

# **What bounds RPO without WAL replication, and how far the published table
# trails the writer.** Since litelink 0.11 a plain `seal()` cuts only at
# `target_seal_size` and a plain `publish()` pushes only finished files —
# `target_compact_size`, 512 MiB on disk — so on a stream of 100 rows a second
# the published table trailed by days, and every row in that gap existed on
# this machine only. `seal(flush=True)` cuts whatever is buffered and
# `publish(flush=True)` pushes whatever is sealed; both are needed, which is
# why this is one interval and not one per role. What a flushed publish pushes
# early is swapped for the finished file later, at the cost of uploading
# those rows twice and one published commit per log per flush. On a log with
# `compact_max_files` (litelink 0.15.4), it is instead swapped for the
# in-progress file once that many early copies follow it: the published table
# then holds at most its finished files plus `compact_max_files` + 1, at the
# cost of uploading the growing file once per `compact_max_files` flushes. The
# cadence and the roles are the same either way, because the count trigger
# needs no flush, so compaction stays unflushed.
#
# A minute, because the published table is what a catch-up, a snapshot and a
# `Live` view's base read: a `Live` view holds every unpublished row in
# memory up to `max_tail`, and a published table hours behind is a view that
# stops on a busy stream. litelink's own example flushes every 15 minutes,
# for a table nothing reads live.
FLUSH_EVERY: Final = 60.0

# How far past each flush boundary the publish role flushes: after the seal
# role has, so a boundary's publish pushes that boundary's seal rather than
# leaving it for the next one. A seal is bounded by `target_seal_size`, and
# seconds is generous for it.
_PUBLISH_FLUSH_LAG: Final = 5.0

FLUSHED: Final = frozenset({"seal", "publish"})
"""The roles a flush applies to: `compact(flush=True)` rewrites the in-progress
file every call, which litelink keeps for shutdown and tests."""

# How long a maintainer gets to exit on its own before it is killed.
_STOP_GRACE: Final = 5.0
# The publish role pushes to the bucket on the way out, after the seal role has
# cut at most `target_seal_size` locally — so the push gets the time, and the
# seal the usual grace. The server keeps taking writes meanwhile, so this
# delays only `close()`; the worst case, 5 + 20 + 5 s, is the 30 s a
# container platform gives a stopping pod (Kubernetes' default).
_PUBLISH_GRACE: Final = 20.0

# How often a supervisor looks at its child. Polled rather than waited on;
# see `_supervise` for why a thread is the wrong tool here.
_POLL: Final = 0.5

# Restart backoff after an unexpected exit. Capped, because a maintainer that
# cannot start is usually a permanent condition — a missing root, a corrupt
# log — and retrying it every 100 ms would bury the reason in its own noise.
_BACKOFF: Final = (0.5, 1.0, 2.0, 5.0, 10.0)


@dataclass(frozen=True, slots=True)
class Maintain:
    """How often a stream's log is swept. `BrokerConfig(maintain=Maintain(...))`.

    Cadences and optional DuckDB budgets have one declaration, carried into
    each role's subprocess through flat command-line flags.
    """

    seal_every: float = SEAL_EVERY
    compact_every: float = COMPACT_EVERY
    publish_every: float = PUBLISH_EVERY
    clean_every: float = CLEAN_EVERY
    clean_published_every: float = CLEAN_PUBLISHED_EVERY

    flush_every: float | None = FLUSH_EVERY
    """Seal and publish with `flush=True` this often, in seconds: the RPO without
    WAL replication, and how far the published table trails the writer.

    Every other pass is unflushed, so files still come out at litelink's
    targets. Flushes fall on wall-clock multiples of this, so the seal and
    publish processes agree on when, across restarts; the publish role
    flushes a few seconds after the seal role, to push what it cut. A row
    reaches the published table about `flush_every + publish_every` after it
    is written, plus the upload. None never flushes: the published table then
    takes only finished files, and RPO is WAL replication's alone.
    """

    duckdb_default_memory_mib: int | None = None
    duckdb_default_threads: int | None = None
    duckdb_retention_memory_mib: int | None = None
    duckdb_retention_threads: int | None = None
    duckdb_retention_spill_mib: int | None = None
    duckdb_spill_root: Path | None = None

    def __post_init__(self) -> None:
        for name in (
            *[f"{role.replace('-', '_')}_every" for role in ROLES],
            "flush_every",
        ):
            value = getattr(self, name)
            if name == "flush_every" and value is None:
                continue

            if (
                type(value) not in (float, int)
                or not math.isfinite(value)
                or value <= 0
            ):
                raise ValueError(f"{name}: a finite positive interval required")

        for name, minimum in (
            ("duckdb_default_memory_mib", 16),
            ("duckdb_default_threads", 1),
            ("duckdb_retention_memory_mib", 16),
            ("duckdb_retention_threads", 1),
            ("duckdb_retention_spill_mib", 1),
        ):
            value = getattr(self, name)
            if value is not None and (type(value) is not int or value < minimum):
                raise ValueError(f"{name}: an integer of at least {minimum} required")

        for kind in ("default", "retention"):
            memory = getattr(self, f"duckdb_{kind}_memory_mib")
            threads = getattr(self, f"duckdb_{kind}_threads")
            if (memory is None) != (threads is None):
                raise ValueError(f"duckdb_{kind}: memory and threads required together")

        if self.duckdb_spill_root is not None and (
            not isinstance(self.duckdb_spill_root, Path)
            or not self.duckdb_spill_root.is_absolute()
        ):
            raise ValueError("duckdb_spill_root: an absolute Path required")

        if self.duckdb_retention_spill_mib is not None and (
            self.duckdb_spill_root is None or self.duckdb_retention_memory_mib is None
        ):
            raise ValueError(
                "duckdb_retention_spill_mib requires retention and spill root"
            )

    def every(self, role: str) -> float:
        """The cadence of `role`'s passes, in seconds."""
        return getattr(self, f"{role.replace('-', '_')}_every")


# -- the child ---------------------------------------------------------------


def _seal(log: litelink.WriteHandle, flush: bool) -> None:
    log.seal(flush=flush)


def _compact(log: litelink.WriteHandle, _flush: bool) -> None:
    log.compact()


def _publish(log: litelink.WriteHandle, flush: bool) -> None:
    # Every log publishes since litelink 0.6 — to an `s3://` prefix, or by
    # default a directory beside it — and must: eviction never deletes an
    # unpublished file, so a log that never published never frees its disk.
    log.publish(flush=flush)


def _clean(log: litelink.WriteHandle, _flush: bool) -> None:
    # In this order: eviction queues the files `reclaim` deletes, and the
    # staging files are what proves to litelink that a buffer row is published.
    # So staging gives up only what the buffer's own pass covered: a publish
    # that lands while it runs would otherwise lose its proof before its rows,
    # and they would stay buffered until the next seal is published. Copying
    # live buffer pages in a vacuum can wait until after those files are freed.
    end = _buffer.evict(log)
    log.evict("staging", end_offset=end)
    log.reclaim("staging")
    log.sweep("staging")
    _buffer.vacuum(log)


def _clean_published(log: litelink.WriteHandle, _flush: bool) -> None:
    log.reclaim("published")
    log.sweep("published")


ROLES: Final[dict[str, Callable[[litelink.WriteHandle, bool], None]]] = {
    Role.SEAL.value: _seal,
    Role.COMPACT.value: _compact,
    Role.PUBLISH.value: _publish,
    Role.CLEAN.value: _clean,
    Role.CLEAN_PUBLISHED.value: _clean_published,
}
"""litelink's process split: one process per role, in pipeline order."""


def finish_retiring(
    pending: Sequence[tuple[Path, str]],
    checkpoint: Callable[[], None] | None = None,
) -> list[tuple[Path, str]]:
    """Retire, through litelink, the retired logs litelink does not know are.

    **A stream migrated before streamcast 0.10 left its old logs sealed but
    not retired**: streamcast sealed them its own way, and with no archive
    they were never published. litelink 0.7 opens one as an ordinary log that
    has published nothing, and since retired logs take no maintainer passes,
    nothing else would ever publish it — a snapshot, a live view or a
    catch-up across its seam would fail for good. `retire()` is what
    `StreamHandle.migrate` does today: publish everything, evict staging, sweep both
    tables, and mark the log retired, after which it is skipped like any
    other.

    One that litelink already reports retired is done. Returns the ones that
    failed, to try again next pass.
    """

    left = []
    for root, name in pending:
        if checkpoint is not None:
            checkpoint()

        try:
            with litelink.open(root, name) as log:
                if log.config.wal_replication:
                    with _replicate.retiring(log):
                        log.retire()
                else:
                    log.retire()

            print(f"[publish] {name}: retired, published in full", flush=True)

        except litelink.RetiredError:
            pass  # already retired: nothing left to do

        except Exception as exc:  # noqa: BLE001
            print(
                f"[publish] {name}: could not retire, retrying: {exc}",
                file=sys.stderr,
                flush=True,
            )
            left.append((root, name))

    return left


def _flush_slot(role: str, flush_every: float) -> int:
    """Which flush interval the wall clock is in, for `role`.

    Wall clock rather than monotonic, so that two processes started apart —
    or one restarted — agree on the boundaries.
    """
    # Capped at a quarter of the interval, so a short one keeps its meaning.
    lag = min(_PUBLISH_FLUSH_LAG, flush_every / 4) if role == "publish" else 0.0
    return math.floor((time.time() - lag) / flush_every)


class NotOpened(Exception):
    """Retention cannot run before its live log is opened."""


def retain(
    streams: Sequence[tuple[Path, str]],
    logs: dict[str, litelink.WriteHandle],
    *,
    duckdb: litelink.DuckDBPolicy | None = None,
    checkpoint: Callable[[], None] | None = None,
    report: Callable[[str, Completed | Failed], None] | None = None,
) -> None:
    """One retention pass over each stream that has a window (`_retention`).

    Per stream, and guarded per stream, as `sweep` guards per log. Only a
    stream whose live log this process opened: that is the handle its live
    log is truncated through. Each stream reports one outcome; a held claim
    reports its failure kind without exporting exception text to public stats.
    """
    for home, name in streams:
        if checkpoint is not None:
            checkpoint()

        try:
            metadata = _metadata.load(home, name)
            live = (
                None
                if metadata is None
                else logs.get(str(home / metadata.live_log.name))
                or logs.get(metadata.live_log.name)
            )
            outcome: Completed | Failed = Failed(NotOpened())
            if live is not None:
                _retention.run(home, name, live, duckdb=duckdb)
                outcome = Completed()

        except RuntimeError as exc:
            outcome = Failed.from_exception(exc)
            print(f"[retain] {name}: skipped: {exc}", file=sys.stderr, flush=True)

        except Exception as exc:  # noqa: BLE001 — see `sweep`
            outcome = Failed.from_exception(exc)
            print(
                f"[retain] {name}: retrying next pass: {exc}",
                file=sys.stderr,
                flush=True,
            )

        if report is not None:
            report(str(home / name), outcome)


def sweep(
    logs: Sequence[tuple[str, litelink.WriteHandle]],
    role: str,
    every: float,
    retiring: Sequence[tuple[Path, str]] = (),
    flush_every: float | None = None,
    streams: Sequence[tuple[Path, str]] = (),
    duckdb: litelink.DuckDBPolicy | None = None,
    follow: _Follow | None = None,
) -> None:
    """One role's passes over every log this process maintains, until SIGTERM.

    **Every log is isolated from every other one.** The `try` is INSIDE the
    per-log loop rather than around it, so a log whose recovery fails, whose
    published location is unreachable, or whose claim is held elsewhere costs
    that log a pass and costs the others nothing. Around the loop it would
    cost every log after it in the iteration order its whole pass, which is
    the failure mode sharing a process introduces and the one thing that must
    not happen.

    **The slow roles are staggered across logs.** All of them coming due in
    the same pass would put N table-metadata reads back to back, which is the
    latency spike this file moved to a subprocess to avoid — reintroduced at
    1/N the frequency and N times the size. `seal` is not: an idle seal is an
    indexed read, and every log wants one every pass.

    **A log's pass is flushed once per `flush_every` boundary** (`seal` and
    `publish` only): the first pass after the boundary, and every pass after
    that until one succeeds.
    """
    work = ROLES[role]
    flushing = flush_every if role in FLUSHED else None
    flushed = {name: _flush_slot(role, flushing) if flushing else 0 for name, _ in logs}
    pending = list(retiring)
    retry_at = time.monotonic()
    retain_at = time.monotonic()
    span = 0.0 if role == "seal" else every / max(len(logs), 1)
    due = {
        name: time.monotonic() + index * span for index, (name, _) in enumerate(logs)
    }
    while True:
        if follow is not None:
            follow.checkpoint()

        if pending and time.monotonic() >= retry_at:
            retry_at = time.monotonic() + every
            pending = (
                finish_retiring(pending, follow.checkpoint)
                if follow is not None
                else finish_retiring(pending)
            )

        if streams and time.monotonic() >= retain_at:
            retain_at = time.monotonic() + _retention.EVERY
            retain(
                streams,
                dict(logs),
                duckdb=duckdb,
                checkpoint=follow.checkpoint if follow is not None else None,
                report=follow.retained if follow is not None else None,
            )

        for name, log in logs:
            if follow is not None:
                follow.checkpoint()

            if time.monotonic() < due[name]:
                continue

            # Scheduled before the work, so a pass that raises waits its full
            # interval rather than retrying on the next tick.
            due[name] = time.monotonic() + every
            slot = _flush_slot(role, flushing) if flushing else 0
            try:
                work(log, slot > flushed[name])
                flushed[name] = slot
                if follow is not None:
                    follow.passed(name, None)

            except RuntimeError as exc:
                # Another owner holds a claim over the range this pass wanted.
                # Not worth dying over: it means the work is already being done.
                print(f"[{role}] {name}: skipped: {exc}", file=sys.stderr, flush=True)
                if follow is not None:
                    follow.passed(name, str(exc))

            except Exception as exc:  # noqa: BLE001, PERF203
                # Anything else — a lost commit race, a transient object-storage
                # error. A maintainer that died here would trade a delay for
                # an outage: nothing has landed, and the work is still there
                # next pass. Named, because with one process for many logs
                # "something failed" no longer says which.
                print(
                    f"[{role}] {name}: retrying next pass: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
                if follow is not None:
                    follow.passed(name, str(exc))

        # Once per loop, not once per log: N logs share one sleep rather than
        # each waiting behind the others.
        time.sleep(min(every, SEAL_EVERY))


def on_exit(
    opened: Sequence[tuple[str, litelink.WriteHandle]],
    role: str,
    flush_every: float | None,
) -> None:
    """A role's last work on a graceful stop."""
    # The seal role's last pass each on the way out, so a short-lived
    # server does not leave its whole run in the buffer. `seal(flush=True)`
    # rather than `seal()`: an orderly shutdown is the one moment closing
    # the open group is right. Guarded per log, for the reason `sweep` is.
    for _name, log in opened if role == "seal" else ():
        with contextlib.suppress(Exception):
            while log.seal(flush=True) is not None:
                pass

    # And the publish role's, so what is sealed leaves this machine: a
    # graceful stop is often followed by losing the disk — a pod's
    # ephemeral volume, a spot instance. **Not ordered after the seal
    # role's**, and not given a longer grace: both start on the same
    # SIGTERM, so rows that seal cuts on the way out can miss this push,
    # and that is accepted. Holding the server's restart for an ordered
    # drain would trade a few seconds of rows for a longer window with
    # no broker at all. A push past `_STOP_GRACE` is killed, which loses
    # nothing — a commit is atomic, and the rows are still on disk.
    # Skipped with `flush_every=None`, which asks for finished files only.
    flushing = role == "publish" and flush_every is not None
    for _name, log in opened if flushing else ():
        with contextlib.suppress(Exception):
            log.publish(flush=True)


def main(argv: list[str] | None = None) -> int:
    """`python -m streamcast maintain --log ROOT NAME [--log ROOT NAME ...]`

    `--log` takes its two values separately rather than one `root:name`
    string, because a root is a filesystem path and a path may contain a
    colon — a separator would have to be escaped, and the escape would be
    wrong exactly once, on somebody's machine, in a subprocess whose failure
    is a log that silently stops sealing.
    """
    parser = argparse.ArgumentParser(description="Sweep streamcast logs.")
    parser.add_argument(
        "--log",
        action="append",
        nargs=2,
        metavar=("ROOT", "NAME"),
        default=[],
        dest="logs",
    )
    parser.add_argument(
        "--retire",
        action="append",
        nargs=2,
        metavar=("ROOT", "NAME"),
        default=[],
        help="a stream's retired log to retire through litelink if it is not",
    )
    parser.add_argument(
        "--stream",
        action="append",
        nargs=2,
        metavar=("HOME", "NAME"),
        default=[],
        help="a stream whose retention this process applies (clean-published)",
    )
    parser.add_argument("--role", choices=list(ROLES), required=True)
    parser.add_argument("--every", type=float)
    parser.add_argument("--follow", type=Path)
    parser.add_argument("--group")
    parser.add_argument("--flush-every", type=float, default=None)
    for name in (
        "default-memory-mib",
        "default-threads",
        "retention-memory-mib",
        "retention-threads",
        "retention-spill-mib",
    ):
        parser.add_argument(f"--duckdb-{name}", type=int)

    parser.add_argument("--duckdb-spill-dir", type=Path)
    args = parser.parse_args(argv)
    if args.follow is not None:
        if (
            not args.group
            or args.logs
            or args.retire
            or args.stream
            or any(
                getattr(args, name) is not None
                for name in vars(args)
                if name.startswith("duckdb_") or name in ("every", "flush_every")
            )
        ):
            parser.error(
                "--follow requires --group and takes settings only from the plan"
            )

        return _follow(args.follow, args.role, args.group, argv)

    if not args.logs or args.every is None or args.group is not None:
        parser.error("static maintenance requires --log and --every, without --group")

    return _run(args)


def _run(args: argparse.Namespace, follow: _Follow | None = None) -> int:
    # Validate flags at the same boundary as in-process declarations.
    plan = Maintain(
        duckdb_default_memory_mib=args.duckdb_default_memory_mib,
        duckdb_default_threads=args.duckdb_default_threads,
        duckdb_retention_memory_mib=args.duckdb_retention_memory_mib,
        duckdb_retention_threads=args.duckdb_retention_threads,
        duckdb_retention_spill_mib=args.duckdb_retention_spill_mib,
        duckdb_spill_root=args.duckdb_spill_dir,
    )
    if plan.duckdb_default_memory_mib is not None:
        assert plan.duckdb_default_threads is not None
        litelink.bound_default_connection(
            litelink.DuckDBPolicy(
                plan.duckdb_default_memory_mib, plan.duckdb_default_threads
            )
        )

    if args.duckdb_spill_dir is not None:
        _spill.validate(
            args.duckdb_spill_dir,
            (Path(root) for root, _name in args.logs + args.retire + args.stream),
            (Path(root) / name for root, name in args.logs + args.retire),
        )
        _spill.prepare(args.duckdb_spill_dir)

    duckdb = None
    if plan.duckdb_retention_memory_mib is not None:
        assert plan.duckdb_retention_threads is not None
        spill = None
        if plan.duckdb_retention_spill_mib is not None:
            spill = litelink.Spill(
                args.duckdb_spill_dir, plan.duckdb_retention_spill_mib
            )

        duckdb = litelink.DuckDBPolicy(
            plan.duckdb_retention_memory_mib,
            plan.duckdb_retention_threads,
            spill=spill,
            memory_cache=False,
        )

    def stop(*_: object) -> None:
        raise KeyboardInterrupt

    if follow is None:
        signal.signal(signal.SIGTERM, stop)

    # `open`, never `new`: the server created these logs and is writing to
    # them. Opened one at a time and kept only if it works, so one unopenable
    # log — a corrupt buffer, a root that moved — costs itself and not every
    # other log this process was given.
    with contextlib.ExitStack() as stack:
        opened: list[tuple[str, litelink.WriteHandle]] = []
        try:
            for root, name in args.logs:
                if follow is not None:
                    follow.checkpoint()

                try:
                    opened.append(
                        (
                            str(Path(root) / name) if follow is not None else name,
                            stack.enter_context(litelink.open(Path(root), name)),
                        )
                    )
                    if follow is not None:
                        follow.opened()

                except Exception as exc:  # noqa: BLE001, PERF203
                    print(
                        f"[{args.role}] {name}: cannot open, not maintained: {exc}",
                        file=sys.stderr,
                        flush=True,
                    )
                    if follow is not None:
                        follow.passed(str(Path(root) / name), str(exc))

            if not opened and follow is None:
                # The supervisor must see a failed start rather than a silent idle loop.
                print(
                    f"[{args.role}] no logs could be opened",
                    file=sys.stderr,
                    flush=True,
                )

                return 1

            ready = os.environ.get("STREAMCAST_MAINTAIN_READY")
            if ready and len(opened) == len(args.logs):
                Path(ready).write_text(str(os.getpid()))

            if follow is not None:
                follow.report()

            sweep_args = (
                opened,
                args.role,
                args.every,
                [(Path(root), name) for root, name in args.retire],
                args.flush_every,
                [(Path(home), name) for home, name in args.stream],
                duckdb,
            )
            if follow is None:
                sweep(*sweep_args)
            else:
                sweep(*sweep_args, follow=follow)

        except KeyboardInterrupt:
            pass

        finally:
            on_exit(opened, args.role, args.flush_every)

    return 0


# -- following a broker-owned plan -------------------------------------------


def _reexec(argv: list[str] | None) -> None:
    # Reconstruct the module invocation for console scripts as well as python -m.
    args = sys.argv[2:] if argv is None else argv
    os.execv(sys.executable, [sys.executable, "-m", "streamcast", "maintain", *args])


def _read_follow_plan(run_dir: Path) -> tuple[_plan.Plan | None, str | None]:
    try:
        return _plan.read_plan(run_dir), None

    except FileNotFoundError:
        return None, "missing_plan"

    except (OSError, ValueError, msgspec.DecodeError):
        return None, "invalid_plan"


@dataclass
class _Follow:
    run_dir: Path
    role: str
    group: str
    plan: _plan.Plan
    argv: list[str] | None
    status: _plan.Status
    changed: Event = field(default_factory=Event)
    finished: Event = field(default_factory=Event)
    mutex: Lock = field(default_factory=Lock)
    deadline: Timer | None = None
    terminating: bool = False

    def report(self) -> None:
        with self.mutex:
            self.status.heartbeat_at = time.time()
            _plan.write_status(self.run_dir, self.role, self.group, self.status)

    def opened(self) -> None:
        with self.mutex:
            self.status.logs_open += 1

    def passed(self, name: str, error: str | None) -> None:
        with self.mutex:
            previous = self.status.last_pass.get(name, _plan.Pass())
            self.status.last_pass[name] = _plan.Pass(
                time.time() if error is None else previous.ok_at, error
            )

    def retained(self, name: str, outcome: Completed | Failed) -> None:
        with self.mutex:
            previous = self.status.last_retain.get(name, _plan.Pass())
            self.status.last_retain[name] = previous.record(outcome, now=time.time())

    def change(self) -> bool:
        with self.mutex:
            if self.changed.is_set() or self.terminating:
                return False

            self.changed.set()
            grace = _PUBLISH_GRACE if self.role == "publish" else _STOP_GRACE
            self.deadline = Timer(grace, _reexec, (self.argv,))
            self.deadline.daemon = True
            self.deadline.start()
            return True

    def checkpoint(self) -> None:
        plan, _error = _read_follow_plan(self.run_dir)
        if plan != self.plan:
            self.change()
            raise KeyboardInterrupt

    def watch(self) -> None:
        while not self.finished.wait(_POLL):
            if self.terminating:
                return

            plan, _error = _read_follow_plan(self.run_dir)
            if plan != self.plan and not self.changed.is_set():
                if self.change():
                    _thread.interrupt_main()

            try:
                self.report()
            except OSError:
                # A dead watcher must not leave an uninterruptible role behind.
                if self.change():
                    _thread.interrupt_main()

                return


def _follow_args(role: str, group: str, spec: _plan.RolePlan) -> argparse.Namespace:
    # Validate with Maintain, the same boundary used by the static flags.
    values = {
        name: getattr(spec, name)
        for name in Maintain.__dataclass_fields__
        if name.startswith("duckdb_")
    }
    if spec.duckdb_spill_root is not None:
        values["duckdb_spill_root"] = Path(spec.duckdb_spill_root)

    policy = replace(
        Maintain(flush_every=spec.flush_every, **values),
        **{f"{role.replace('-', '_')}_every": spec.every},
    )
    spill = (
        policy.duckdb_spill_root / _spill.MAINTAINERS / _plan.key(role, group)
        if policy.duckdb_spill_root is not None
        else None
    )
    return argparse.Namespace(
        role=role,
        logs=spec.logs,
        retire=spec.retire,
        stream=spec.streams,
        every=spec.every,
        flush_every=spec.flush_every,
        duckdb_spill_dir=spill,
        **{
            name: value for name, value in values.items() if name != "duckdb_spill_root"
        },
    )


def _follow(run_dir: Path, role: str, group: str, argv: list[str] | None) -> int:
    name = _plan.key(role, group)
    follow = None

    def stop(*_: object) -> None:
        if follow is not None:
            follow.terminating = True
            if follow.deadline is not None:
                follow.deadline.cancel()

        raise KeyboardInterrupt

    previous = signal.signal(signal.SIGTERM, stop)
    try:
        with _plan.role_lock(run_dir, role, group):
            try:
                seed = _plan.read_status(run_dir, role, group).last_retain
            except (OSError, ValueError, msgspec.DecodeError):
                seed = {}

            while True:
                plan, error = _read_follow_plan(run_dir)
                if plan is not None:
                    spec = plan.roles.get(name)
                    keys = {
                        str(Path(home) / stream)
                        for home, stream in (() if spec is None else spec.streams)
                    }
                    seed = {key: value for key, value in seed.items() if key in keys}

                    if (plan.streamcast, plan.litelink) != _plan.versions():
                        error = "version_mismatch"
                    elif name not in plan.roles:
                        error = "unknown_group"
                    elif plan.state == "serving":
                        args = _follow_args(role, group, plan.roles[name])
                        follow = _Follow(
                            run_dir,
                            role,
                            group,
                            plan,
                            argv,
                            _plan.Status(
                                plan.boot_id, plan.generation, last_retain=seed
                            ),
                        )
                        watcher = Thread(target=follow.watch, daemon=True)
                        watcher.start()
                        try:
                            with contextlib.suppress(KeyboardInterrupt):
                                _run(args, follow)
                        finally:
                            follow.finished.set()
                            watcher.join()

                        if follow.changed.is_set() and not follow.terminating:
                            _reexec(argv)

                        return 0

                # No handles are open here. A fenced plan can be acknowledged;
                # invalid versions and absent groups cannot masquerade as ready.
                status = _plan.Status(
                    boot_id=plan.boot_id if plan is not None else None,
                    applied_generation=plan.generation
                    if plan is not None and error is None
                    else None,
                    error=error,
                    heartbeat_at=time.time(),
                    last_retain=seed,
                )
                _plan.write_status(run_dir, role, group, status)
                time.sleep(_POLL)

    except BlockingIOError:
        print(f"[{role}] role/group already running", file=sys.stderr, flush=True)
        return 1

    except KeyboardInterrupt:
        return 0

    finally:
        if follow is not None and follow.deadline is not None:
            follow.deadline.cancel()

        signal.signal(signal.SIGTERM, previous)


# -- the parent --------------------------------------------------------------


class Supervisor:
    """One role's maintainer subprocess for one or more logs, restarted if it dies.

    **One per role per serving process, not per log**, which is what it was. Each
    maintainer process is a full interpreter with litelink, pyarrow, pyiceberg and
    duckdb loaded: measured at ~207 MB RSS each, so a producer serving four
    small streams spent ~830 MB on maintenance for a producer of ~460 MB.
    Worse than the total was the marginal cost — adding a stream that takes a
    few rows a minute cost the same ~207 MB as the busiest one, which turns
    "should this be its own stream" into a resource question it should not be.

    The work itself was never per-process: `seal()` on an idle log is an
    indexed read of one row, so N of them in a loop is the same shape as one.
    `StreamSpec.maintenance.dedicated` isolates a declarative stream's roles.
    """

    __slots__ = (
        "_ready_file",
        "_env",
        "_names",
        "_plan",
        "_process",
        "_retiring",
        "_role",
        "_streams",
        "_spill",
        "_stopped",
        "_targets",
        "_watch",
    )

    def __init__(
        self,
        targets: Sequence[tuple[Path, str]],
        plan: Maintain,
        role: str,
        retiring: Sequence[tuple[Path, str]] = (),
        streams: Sequence[tuple[Path, str]] = (),
        env: Mapping[str, str | None] | None = None,
        spill: Path | None = None,
    ) -> None:
        self._ready_file: Path | None = None
        self._targets = list(targets)
        # The logs' `S3Options`, as the child's environment (`_process`): it
        # opens the logs itself, by name, and has no other way to get them.
        self._env = dict(env or {})
        self._retiring = list(retiring)
        self._streams = list(streams)
        self._names = f"{role}: " + ", ".join(sorted(name for _root, name in targets))
        self._plan = plan
        self._spill = spill
        self._role = role
        self._process: subprocess.Popen[bytes] | None = None
        self._stopped: subprocess.Popen[bytes] | None = None
        self._watch: asyncio.Task[None] | None = None

    @property
    def role(self) -> str:
        """Which of the five roles this process runs."""
        return self._role

    @property
    def retiring(self) -> list[tuple[Path, str]]:
        """Retired logs this process retires through litelink if they are not."""
        return list(self._retiring)

    @property
    def targets(self) -> list[tuple[Path, str]]:
        """The logs this process sweeps. Read by the tests, and by nothing else."""
        return list(self._targets)

    def _spawn(self) -> subprocess.Popen[bytes]:
        # A fresh interpreter rather than a fork. A forked child would inherit
        # this process's event loop and its open SQLite connections, and
        # litelink's handles are not built to be used across a fork.
        env = dict(self._env)
        if self._ready_file is not None:
            self._ready_file.unlink(missing_ok=True)
            env["STREAMCAST_MAINTAIN_READY"] = str(self._ready_file)

        return popen(self._spawn_argv(), env)

    def _spawn_argv(self) -> list[str]:
        argv = [sys.executable, "-m", "streamcast", "maintain"]
        for root, name in self._targets:
            argv += ["--log", str(root), name]

        for root, name in self._retiring:
            argv += ["--retire", str(root), name]

        for home, name in self._streams:
            argv += ["--stream", str(home), name]

        argv += ["--role", self._role, "--every", str(self._plan.every(self._role))]
        if self._plan.flush_every is not None and self._role in FLUSHED:
            argv += ["--flush-every", str(self._plan.flush_every)]

        for name in (
            "duckdb_default_memory_mib",
            "duckdb_default_threads",
            "duckdb_retention_memory_mib",
            "duckdb_retention_threads",
            "duckdb_retention_spill_mib",
        ):
            value = getattr(self._plan, name)
            if value is not None:
                argv += ["--" + name.replace("_", "-"), str(value)]

        if self._spill is not None:
            argv += ["--duckdb-spill-dir", str(self._spill)]

        return argv

    @property
    def ready(self) -> bool:
        """All requested logs opened in this exact child, not a stale PID."""
        process = self._process
        if process is None or process.poll() is not None or self._ready_file is None:
            return False

        try:
            return self._ready_file.read_text() == str(process.pid)
        except OSError:
            return False

    @property
    def failed(self) -> bool:
        """A dead supervision task needs a reap before replacement."""
        return self._watch is not None and self._watch.done()

    def start(self) -> None:
        self._process = self._spawn()
        self._watch = asyncio.create_task(self._supervise())

    async def _supervise(self) -> None:
        """Restart it if it exits while we are still serving.

        The direction that matters. A maintainer that dies unnoticed puts the
        server back to never sealing, which is invisible until the box runs
        out of disk — so this is not tidiness, it is the defect reappearing.
        litelink's leases make the restart safe: they lapse, and the next
        process takes them.
        """
        # The last delay repeats for ever. An `itertools` chain rather than a
        # padded tuple, which the first version of this line was — and which
        # allocated a million floats to express "and then keep trying".
        forever = itertools.chain(_BACKOFF, itertools.repeat(_BACKOFF[-1]))
        for delay in forever:
            process = self._process
            if process is None:
                return

            # POLLED, not `to_thread(process.wait)`. Waiting in a thread
            # parks a default-executor worker for the child's whole life —
            # the entire server run — and that pool is `min(32, cpu + 4)`,
            # six on a two-core box, shared with every replay scan. Three
            # maintained streams would have taken half of it permanently.
            while process.poll() is None:
                if self._process is not process:
                    # Stopped deliberately; `terminate` swapped it out.
                    return

                await asyncio.sleep(_POLL)

            if self._process is not process:
                return

            code = process.returncode

            print(
                f"[streamcast] maintainer for {self._names} exited ({code}); "
                f"restarting in {delay:g}s",
                file=sys.stderr,
                flush=True,
            )
            await asyncio.sleep(delay)
            if self._process is not process:
                return

            self._process = self._spawn()

    def terminate(self) -> None:
        """Ask it to stop. Synchronous, to match `websockets.Server.close`."""
        process, self._process = self._process, None
        # Held so `wait_closed` can REAP it. Dropping the reference here left
        # a zombie for the life of the parent, which on a server that restarts
        # its listener is one per restart.
        self._stopped = process
        if self._watch is not None:
            self._watch.cancel()

        if process is not None and process.poll() is None:
            process.terminate()

    async def wait_closed(self) -> None:
        """Wait for it to go, and kill it if it will not."""
        if self._watch is not None:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._watch

        process, self._stopped = self._stopped, None
        if process is None:
            return

        grace = _PUBLISH_GRACE if self._role == "publish" else _STOP_GRACE
        try:
            await asyncio.wait_for(asyncio.to_thread(process.wait), timeout=grace)
        except TimeoutError:
            # It had its grace period. A maintainer wedged mid-commit would
            # otherwise hold the server's shutdown open indefinitely, and
            # litelink's claims lapse on their own, so killing it costs a
            # lease expiry rather than consistency.
            process.kill()
            await asyncio.to_thread(process.wait)


class _Stoppable(Protocol):
    def terminate(self) -> None: ...

    async def wait_closed(self) -> None: ...


async def stop(children: Sequence[_Stoppable]) -> None:
    """Stop a server's children in the order their last work needs.

    The seal role first, and waited for, so its exit `seal(flush=True)` has cut
    the buffer before the publish role's exit `publish(flush=True)` pushes
    what is sealed; then everything else — compaction, cleanup, and
    litestream, which keeps shipping the WAL until then.
    """

    def role(child: _Stoppable) -> str | None:
        return child.role if isinstance(child, Supervisor) else None

    for group in (
        [c for c in children if role(c) == "seal"],
        [c for c in children if role(c) == "publish"],
        [c for c in children if role(c) not in FLUSHED],
    ):
        for child in group:
            child.terminate()

        for child in group:
            await child.wait_closed()
