"""The one owner of a run's processes and files, for `load.py`.

    python benchmarks/_load_keep.py DIRECTORY        # started by `kept`

`load.py` cannot be that owner itself: a SIGKILL runs none of its `finally`
blocks, and a process group misses whatever left it (`start_new_session`) or
lost its parent. So each run has a keeper, a small process of its own that
starts every service, and every command that sets one up, and holds the run's
directories. It ends the run, killing every process in it and deleting both
directories, as soon as

- `load.py` asks, once the run is measured, when services get to stop in order;
- `load.py` dies, however it dies: the pipe between them closes; or
- a service dies by itself, since what is left is no longer the office.

It finds what to kill by descent, never by a name. `PR_SET_CHILD_SUBREAPER`
makes the kernel hand it any orphan below it, so the role a killed supervisor
leaves behind is still its descendant. `load.py` sets the same on itself, so a
killed keeper's processes fall to it. Only a SIGKILL of both at once leaves
any of a run's processes running. What `load.py` asks git, the install and
RustFS about their versions, before its first run, is no run's and not kept.

Linux only, and standard library only: it lives beside what is measured.
"""

from __future__ import annotations

import ctypes
import json
import os
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path

PR_SET_CHILD_SUBREAPER = 36
STOP_S = 30
"""How long a service gets to stop on a SIGTERM before it is killed."""


class RunEnded(RuntimeError):
    """The run was taken down before it was measured."""


# -- both ends ---------------------------------------------------------------------


def adopt_orphans() -> None:
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0):
        raise OSError(ctypes.get_errno(), "PR_SET_CHILD_SUBREAPER")


def children(pid: int) -> list[int]:
    """The living and unreaped children of every thread of `pid`."""
    found: list[int] = []
    for listed in Path(f"/proc/{pid}/task").glob("*/children"):
        with suppress(FileNotFoundError, ProcessLookupError):
            found += map(int, listed.read_text().split())

    return found


def end_descendants() -> None:
    """Kill everything below this process, until nothing is.

    More than one pass, because a process can fork between the listing and its
    death. Its child is then this process's own, and the next pass has it."""
    while True:
        below = children(os.getpid())
        for pid in below:
            below += children(pid)  # grows as it is walked: a breadth-first descent

        for pid in below:
            with suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)

        try:
            while os.waitpid(-1, os.WNOHANG)[0]:
                pass
        except ChildProcessError:
            return

        time.sleep(0.02)


# -- load.py's end -----------------------------------------------------------------


class Keeper:
    """The keeper, as `load.py` talks to it: one line asked, one answered."""

    def __init__(self, process: subprocess.Popen[str], work: Path, run: Path) -> None:
        self._process = process
        self.pid = process.pid
        self.work = work
        """On the data volume: the logs, the registry and the object store."""
        self.run = run
        """Where the broker and the roles meet."""

    def start(
        self,
        name: str,
        command: list[str],
        env: dict[str, str],
        log: Path,
        *,
        secret: str | None = None,
        finishes: bool = False,
    ) -> int:
        """Start a service and return its pid.

        `secret` is written to its standard input, which it can open as a file
        at `/proc/self/fd/0`: a pipe is mode 0600 and never on a disk. Only one
        that `finishes` may exit 0 without ending the run."""
        return self._ask(
            start=name,
            command=command,
            env=env,
            log=str(log),
            secret=secret,
            finishes=finishes,
        )["pid"]

    def finish(
        self,
        name: str,
        command: list[str],
        env: dict[str, str],
        log: Path,
        *,
        secret: str | None = None,
    ) -> None:
        """Run a command to its end; `RunEnded` if that is not an exit of 0.

        For what sets a run up. A child of `load.py` would outlive its SIGKILL."""
        self.start(name, command, env, log, secret=secret, finishes=True)
        while name not in self.finished():
            time.sleep(0.05)

    def finished(self) -> set[str]:
        """Which services have exited 0; `RunEnded` if any exited otherwise."""
        return set(self._ask()["finished"])

    def stop(self) -> None:
        """Stop the services, the last started first, and delete the files."""
        self._ask(stop=True)

    def _ask(self, **request: object) -> dict:
        assert self._process.stdin is not None and self._process.stdout is not None
        # A keeper that ended the run has already said why, and is gone.
        with suppress(BrokenPipeError):
            self._process.stdin.write(json.dumps(request) + "\n")
            self._process.stdin.flush()

        answer = json.loads(self._process.stdout.readline() or "{}")
        if "why" in answer or not answer:
            raise RunEnded(answer.get("why", "the run's keeper died"))

        return answer


@contextmanager
def kept(data: Path | None) -> Iterator[Keeper]:
    """A keeper for one run, with its directories under `data`."""
    adopt_orphans()
    process = subprocess.Popen(
        [sys.executable, __file__, str(data or tempfile.gettempdir())],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        # A Ctrl-C at the terminal is `load.py`'s to act on, which asks for an
        # orderly stop.
        start_new_session=True,
    )
    work = run = None
    try:
        assert process.stdout is not None
        work, run = map(Path, json.loads(process.stdout.readline()))
        keeper = Keeper(process, work, run)
        try:
            yield keeper
        except RunEnded:
            raise
        except Exception as error:
            # Reading a run that has just been taken down fails in many ways;
            # the keeper has the one that explains them.
            try:
                keeper.finished()
            except RunEnded as why:
                raise why from error

            raise

        keeper.stop()
    finally:
        with suppress(BrokenPipeError):
            process.communicate()  # closes the pipe, which ends the run

        # Both are for a keeper that was itself killed.
        end_descendants()
        for directory in (run, work):
            if directory is not None:
                shutil.rmtree(directory, ignore_errors=True)


# -- the keeper's end --------------------------------------------------------------


class Services:
    def __init__(self) -> None:
        self._running: dict[int, tuple[str, subprocess.Popen[bytes]]] = {}
        self._finishing: set[str] = set()
        self.finished: list[str] = []
        self.why = ""
        """What ended the run, once something has."""

    def start(self, request: dict) -> int:
        secret = request["secret"]
        with open(request["log"], "w") as log:
            process = subprocess.Popen(
                request["command"],
                env=request["env"],
                stdin=subprocess.DEVNULL if secret is None else subprocess.PIPE,
                stdout=log,
                stderr=log,
                start_new_session=True,
            )

        if secret is not None:
            assert process.stdin is not None
            process.stdin.write(secret.encode())  # far under a pipe's 64 KiB
            process.stdin.close()

        self._running[process.pid] = request["start"], process
        if request["finishes"]:
            self._finishing.add(request["start"])

        return process.pid

    def reap(self) -> None:
        """Collect what has exited: the services, and any orphan below one."""
        while True:
            try:
                pid, status = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                return

            if not pid:
                return

            if pid not in self._running:
                continue

            name, process = self._running.pop(pid)
            process.returncode = code = os.waitstatus_to_exitcode(status)
            if code == 0 and name in self._finishing:
                self.finished.append(name)
            else:
                self.why = self.why or f"{name} exited {code} during the run"

    def stop(self) -> None:
        for pid in reversed(list(self._running)):
            with suppress(ProcessLookupError):
                os.kill(pid, signal.SIGTERM)

            deadline = time.monotonic() + STOP_S
            while pid in self._running and time.monotonic() < deadline:
                self.reap()
                time.sleep(0.02)


def run_directory(work: str) -> str:
    """Memory where there is some, as in the chart: the supervisors rewrite
    their status five times a second."""
    try:
        return tempfile.mkdtemp("-load", dir="/dev/shm")
    except OSError:  # none, or a sandbox that keeps it from us
        return tempfile.mkdtemp("-run", dir=work)


def main() -> None:
    adopt_orphans()
    # Unwinds, as the pipe closing does.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    directories = [tempfile.mkdtemp("-load", dir=sys.argv[1])]
    services = Services()
    try:
        directories.append(run_directory(directories[0]))
        print(json.dumps(directories), flush=True)
        while not services.why:
            asked, _, _ = select.select([sys.stdin], [], [], 0.2)
            services.reap()
            if not asked or services.why:
                continue

            line = sys.stdin.readline()
            if not line:
                return  # load.py is gone

            request = json.loads(line)
            if "stop" in request:
                services.stop()
                services.why = ""
                break

            answer = (
                {"pid": services.start(request)}
                if "start" in request
                else {"finished": services.finished}
            )
            print(json.dumps(answer), flush=True)
    finally:
        end_descendants()
        for directory in reversed(directories):
            shutil.rmtree(directory, ignore_errors=True)

    with suppress(BrokenPipeError):
        last = {"why": services.why} if services.why else {"stopped": True}
        print(json.dumps(last), flush=True)


if __name__ == "__main__":
    main()
