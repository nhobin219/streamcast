"""What N sorties do to the office's broker, and to the roles beside it.

    just bench-load --publishers 12 50 100 200
    just bench-load --publishers 100 --rate 2.6 5.2 10.4 --probes on
    just bench-load --install ../streamcast-0.34.2/.venv    # another release

A real `streamcast serve` and the five maintenance roles, each under
`streamcast-supervise`, configured as the office runs them and confined to two
CPUs, with RustFS standing in for S3. The publishers and RustFS run on other
CPUs. Every value of every option is a run of its own, on a fresh broker and
an empty log, and prints one row. README.md has what each number means, where
the configuration and the traffic come from, and what this leaves out.
"""

from __future__ import annotations

import argparse
import http.client
import itertools
import json
import os
import secrets
import shutil
import signal
import socket
import sqlite3
import statistics
import sys
import tempfile
import time
from array import array
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import IO, Any

import s3fs
from _load_keep import Keeper, kept
from _load_measure import (
    Backlog,
    Busy,
    Disk,
    Health,
    Split,
    Tree,
    Usage,
    peak_rss_kib,
    split,
    tree,
)
from _load_publish import SCHEMA, Traffic, Work
from _load_record import provenance, session_tag

STREAM = "sortie-logs"
GROUP = "sortie"
BUCKET = "streamcast-demo"
KEY, SECRET = "streamcast", "streamcast-secret"

LIMITS_MIB = {
    "broker": 3072,
    "publish": 2048,
    "compact": 2048,
    "seal": 512,
    "clean": 1024,
    "clean-published": 1024,
}
"""The office's container memory limits. Printed beside the RSS seen, not
enforced: a process cannot give itself a cgroup."""
ROLES = tuple(name for name in LIMITS_MIB if name != "broker")

PROBE_PERIOD_S = {"on": 10, "off": 1_000_000}
"""The chart's, and none: the supervisor has no off switch, and a period past
any run is the same."""

LIVEZ_PERIOD_S, LIVEZ_TIMEOUT_S, LIVEZ_THRESHOLD = 10, 5, 3
"""The kubelet's liveness check of the broker, from the chart's values.yaml."""

BASELINE_S = 10
ACK_DRAIN_S = 60
PUBLISH_DRAIN_S = 180
"""What the publish role gets to catch up once the load stops. An unhurried one
needs up to about 80 s: a flush each minute, then its pass."""

# Without this, one command in the supervisor stops it from starting in a
# container that forbids raising an OOM score; see `supervisor`.
UNSCORED = (
    "import sys, streamcast_supervise as s;"
    "s.prefer_child = lambda: None;"
    "sys.exit(s.main())"
)

# As hhr-infra's `provision.py` keeps the stream: for 90 days.
RETAIN = (
    "import datetime, sys, streamcast;"
    "streamcast.StreamHandle.retain(sys.argv[1], root=sys.argv[2],"
    " max_age=datetime.timedelta(days=90))"
)

# Tried in a process of its own: the score cannot be lowered again.
SCORE = "echo 1000 > /proc/self/oom_score_adj && echo raised; true"


# -- starting it -------------------------------------------------------------------


def free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def request(
    port: int,
    method: str,
    path: str,
    body: object = None,
    headers: dict[str, str] | None = None,
    timeout: float = 30,
) -> tuple[int, str, Any]:
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        payload = None if body is None else json.dumps(body)
        typed = {} if payload is None else {"Content-Type": "application/json"}
        connection.request(method, path, payload, typed | (headers or {}))
        response = connection.getresponse()
        data = response.read()
        return response.status, response.getheader("ETag") or "", data
    finally:
        connection.close()


def wait_for(what: str, ready: Callable[[], bool], timeout: float = 90) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if ready():
                return

        except (OSError, http.client.HTTPException):
            pass  # not listening yet, or a file not written yet

        time.sleep(0.25)

    raise TimeoutError(f"{what} was not ready after {timeout:.0f} s")


def pinned(command: list[str], cpus: set[int]) -> list[str]:
    return ["taskset", "--cpu-list", ",".join(map(str, sorted(cpus))), *command]


def environment(binaries: Path, endpoint: str) -> dict[str, str]:
    """This process's environment without what would point a child elsewhere,
    and with the install under test first on its PATH."""
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("AWS_", "STREAMCAST_", "RUSTFS_"))
        and key not in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV")
        and not key.lower().endswith("_proxy")
    }
    # The office's image ships compiled bytecode. Without it a probe costs
    # about three times as much, compiling what it imports each time; this lets
    # the roles' own start leave it compiled.
    env.pop("PYTHONDONTWRITEBYTECODE", None)
    return env | {
        "PATH": f"{binaries}{os.pathsep}{env['PATH']}",
        "AWS_ACCESS_KEY_ID": KEY,
        "AWS_SECRET_ACCESS_KEY": SECRET,
        "AWS_ENDPOINT_URL": endpoint,
        "AWS_REGION": "us-east-1",
        "AWS_EC2_METADATA_DISABLED": "true",
        "RUSTFS_ACCESS_KEY": KEY,
        "RUSTFS_SECRET_KEY": SECRET,
        "RUSTFS_CONSOLE_ENABLE": "false",
        # The broker's standard input: see `Keeper.start`.
        "STREAMCAST_CONTROL_TOKEN_FILE": "/proc/self/fd/0",
    }


def broker_toml(work: Path, run: Path, port: int) -> str:
    """hhr-infra's `cluster/sortie-broker/values-sortie.yaml`, as TOML."""
    return f"""
[server]
host = "127.0.0.1"
port = {port}

[broker]
broker_id = "sortie-broker"
registry = "{work}/registry.db"
max_streams = 8
stats = true
authorization = "streamcast:TokenFileAccess.from_env"

[broker.maintain]
duckdb_default_memory_mib = 96
duckdb_default_threads = 1
duckdb_retention_memory_mib = 96
duckdb_retention_spill_mib = 128
duckdb_retention_threads = 1
duckdb_spill_root = "{work}/spill"
external = {{groups = ["{GROUP}"], run_dir = "{run}"}}

[storage_profiles.{GROUP}]
root = "{work}/streams"
published = "s3://{BUCKET}/sortie"
replicate = false

[storage_profiles.{GROUP}.config]
compact_max_files = 60
target_compact_size = 67108864
target_row_group_size = 16777216
"""


def provision(port: int, token: str) -> None:
    """The stream, as hhr-infra's `provision.py` declares it: created from the
    storage profile and served."""
    path = f"/control/v1/streams/{STREAM}"
    auth = {"Authorization": f"Bearer {token}"}

    def put(path: str, body: object, headers: dict[str, str]) -> None:
        status, _, data = request(port, "PUT", path, body, auth | headers)
        if status not in (200, 202):
            raise RuntimeError(f"PUT {path}: {status} {data!r}")

    def record() -> tuple[str, dict]:
        status, tag, data = request(port, "GET", path, headers=auth)
        if status != 200:
            raise RuntimeError(f"GET {path}: {status} {data!r}")

        return tag, json.loads(data)

    put(
        f"{path}?storage_profile={GROUP}&initialization=create_if_absent",
        {"name": STREAM, "schema": SCHEMA},
        {"If-None-Match": "*"},
    )
    wait_for("the stream", lambda: record()[1]["pending"] is None)
    put(f"{path}/desired", {"state": "serving"}, {"If-Match": record()[0]})
    wait_for("serving", lambda: record()[1]["observed"]["state"] == "serving")


def supervisor(
    role: str, run: Path, probe_period: int, python: Path, *, scored: bool
) -> list[str]:
    """One role container's command, as the chart writes it. `scored` says
    whether a process may raise its OOM score here."""
    start = ["streamcast-supervise"] if scored else [str(python), "-P", "-c", UNSCORED]
    return [
        *start,
        *("--status", f"{run}/{role}-{GROUP}.supervise.json", "--run-dir", str(run)),
        *("--role", role, "--group", GROUP, "--probe-period", str(probe_period)),
        *("--probe-threshold", "6", "--probe-timeout", "15", "--"),
        *("streamcast", "maintain", "--follow", str(run)),
        *("--role", role, "--group", GROUP),
    ]


@dataclass(frozen=True)
class Office:
    """A running broker and its roles."""

    port: int
    keeper: Keeper
    pids: dict[str, int]
    """The broker's own, and each role's supervisor's."""

    def livez(self, timeout: float) -> int:
        return request(self.port, "GET", "/livez", timeout=timeout)[0]

    def supervised(self, role: str) -> dict:
        name = f"{role}-{GROUP}.supervise.json"
        return json.loads((self.keeper.run / name).read_text())

    def status(self, role: str) -> dict:
        name = f"{role}.{GROUP}.json"
        return json.loads((self.keeper.run / "status" / name).read_text())


@dataclass(frozen=True)
class Rig:
    """What every run of one session shares."""

    rustfs: str
    binaries: Path
    """The `bin` of the environment whose broker and roles are measured."""
    broker: set[int]
    load: set[int]
    data: Path | None

    @property
    def python(self) -> Path:
        return self.binaries / "python"


@contextmanager
def office(rig: Rig, probes: str, out: Path) -> Iterator[Office]:
    with kept(rig.data) as keeper:
        work, run = keeper.work, keeper.run
        port, s3_port = free_port(), free_port()
        endpoint = f"http://127.0.0.1:{s3_port}"
        env = environment(rig.binaries, endpoint)
        config = out / "broker.toml"
        config.write_text(broker_toml(work, run, port))
        (work / "objects").mkdir()
        # Held here and piped to the broker, so it is never in a file.
        token = secrets.token_urlsafe(32)

        def start(
            name: str, command: list[str], cpus: set[int], secret: str | None = None
        ) -> int:
            log = out / f"{name}.log"
            return keeper.start(name, pinned(command, cpus), env, log, secret=secret)

        def finish(name: str, command: list[str], secret: str | None = None) -> str:
            log = out / f"{name}.log"
            keeper.finish(name, pinned(command, rig.load), env, log, secret=secret)
            return log.read_text()

        address = f"127.0.0.1:{s3_port}"
        start("rustfs", [rig.rustfs, "--address", address, f"{work}/objects"], rig.load)
        # Any answer means it listens: an anonymous request is refused.
        wait_for("RustFS", lambda: request(s3_port, "GET", "/")[0] < 500)
        s3fs.S3FileSystem(
            key=KEY,
            secret=SECRET,
            client_kwargs={"endpoint_url": endpoint, "region_name": "us-east-1"},
            config_kwargs={"proxies": {}},
        ).mkdir(BUCKET)
        finish(
            "init-registry",
            ["streamcast", "init-registry", "--config", str(config)],
            token,
        )
        serve = ["streamcast", "serve", "--config", str(config)]
        pids = {"broker": start("broker", serve, rig.broker, token)}
        wait_for("the broker", lambda: request(port, "GET", "/readyz")[0] == 200)
        provision(port, token)
        retain = [str(rig.python), "-P", "-c", RETAIN, STREAM, f"{work}/streams"]
        finish("retain", retain)
        scored = finish("oom-score", ["sh", "-c", SCORE]) == "raised\n"
        for role in ROLES:
            command = supervisor(
                role, run, PROBE_PERIOD_S[probes], rig.python, scored=scored
            )
            pids[role] = start(role, command, rig.broker)

        running = Office(port, keeper, pids)
        wait_for(
            "every role's first pass",
            lambda: all(running.status(role).get("last_pass") for role in ROLES),
        )
        yield running


# -- one run -----------------------------------------------------------------------


@dataclass
class Role:
    peak_mib: float = 0.0
    """The most RSS seen in its container: a sum over its processes, a probe
    included, or its role's own high-water mark if that is higher."""
    peak_anon_mib: float = 0.0
    worst_pass_age_s: float = 0.0
    end_pass_age_s: float = 0.0
    restarts: int = 0
    exits: list[dict] = field(default_factory=list)
    errors: set[str] = field(default_factory=set)


@dataclass
class Sample:
    """Everything read at one moment, for the differences between two."""

    at: float
    confined: Busy
    load: Busy
    disk: Disk
    trees: dict[str, Tree]
    """By container: the broker's, and each role's under its supervisor."""
    roles: dict[str, int | None]
    """The pid each supervisor gave for its role."""
    backlog: Backlog | None
    """None when the log could not be read: a gap, and never a zero."""


class Watch:
    """One run's readings: a sample a second, and the peaks across them."""

    def __init__(self, office: Office, rig: Rig, series: IO[str]) -> None:
        self._office = office
        self._series = series
        self._rig = rig
        self.samples: list[Sample] = []
        self.containers = {name: Role() for name in LIMITS_MIB}
        self.disk_mib = 0.0
        self._database = next(office.keeper.work.glob("streams/**/buffer.db"))

    def sample(self) -> None:
        office = self._office
        now = time.monotonic()
        roles = {name: self._role(name, self.containers[name]) for name in ROLES}
        # A container whose process is gone reads as empty; the keeper is about
        # to end the run for it.
        trees = {name: tree(pid) or Tree(Usage()) for name, pid in office.pids.items()}
        for name, container in self.containers.items():
            main = office.pids[name] if name == "broker" else roles[name]
            peak = max(trees[name].rss_kib, peak_rss_kib(main or 0)) / 1024
            container.peak_mib = max(container.peak_mib, peak)
            anon = trees[name].anon_kib / 1024
            container.peak_anon_mib = max(container.peak_anon_mib, anon)

        try:
            backlog = Backlog.read(self._database)
        except (sqlite3.OperationalError, FileNotFoundError):
            # Locked past the driver's five seconds, or a file deleted between
            # the read that listed it and the one that sized it.
            backlog = None

        sample = Sample(
            now,
            Busy.on(self._rig.broker),
            Busy.on(self._rig.load),
            Disk.under(office.keeper.work),
            trees,
            roles,
            backlog,
        )
        self.samples.append(sample)
        held = held_mib(office.keeper.work / "streams")
        self.disk_mib = max(self.disk_mib, held)
        line = {
            "at": now - self.samples[0].at,
            "confined_s": sample.confined.total - self.samples[0].confined.total,
            "streams_mib": held,
            "backlog": backlog and asdict(backlog),
            "containers": {
                name: {"cpu_s": t.cpu_s, "write_bytes": t.write_bytes,
                       "rss_kib": t.rss_kib, "anon_kib": t.anon_kib}
                for name, t in trees.items()
            },
        }  # fmt: skip
        self._series.write(json.dumps(line) + "\n")

    def _role(self, name: str, role: Role) -> int | None:
        supervised = self._office.supervised(name)
        if supervised["restarts"] > role.restarts:
            role.restarts = supervised["restarts"]
            role.exits.append(supervised["last_exit"])

        status = self._office.status(name)
        for done in status["last_pass"].values():
            role.end_pass_age_s = time.time() - (done["ok_at"] or 0)
            role.worst_pass_age_s = max(role.worst_pass_age_s, role.end_pass_age_s)
            if done["error"]:
                role.errors.add(done["error"])

        for done in status["last_retain"].values():
            if done["error"]:
                role.errors.add(f"retention: {done['error']}")

        return supervised["pid"]

    def published(self) -> bool:
        backlog = self.samples[-1].backlog
        return backlog is not None and backlog.unpublished_rows == 0


def held_mib(directory: Path) -> float:
    """What the logs hold on the data volume, superseded files included."""
    held = 0
    for path in directory.rglob("*"):
        with suppress(FileNotFoundError):  # cleaned since it was listed
            held += path.stat().st_blocks * 512

    return held / 2**20


def refusals(log: Path) -> Counter[str]:
    """What a role printed of the passes it did not finish: `skipped` waited on
    another role's claim, and `retrying` failed."""
    text = log.read_text()
    return Counter({word: text.count(f": {word}") for word in ("skipped", "retrying")})


def cpu(first: Sample, last: Sample) -> dict[str, Any]:
    """Where the confined CPUs' time went between two samples, in vCPU.

    `broker`, `roles`, `supervisors`, `probes` and `other` add up to `total`,
    which is whatever the machine ran on those CPUs. `other` is the rest of it:
    nothing below the keeper, so the kernel's own threads, other tenants of the
    machine, and the error of a `/proc/stat` counted in whole clock ticks.
    `roles` and `probes` are None after a restart; see `Split`."""
    span = last.at - first.at
    broker = last.trees["broker"].cpu_s - first.trees["broker"].cpu_s
    containers = {
        name: split(
            (first.trees[name], first.roles[name]), (last.trees[name], last.roles[name])
        )
        for name in ROLES
    }
    containers["broker"] = Split(broker, broker, 0.0, 0.0)

    def total(part: str) -> float | None:
        parts = [getattr(containers[name], part) for name in ROLES]
        return None if None in parts else sum(parts) / span

    confined = last.confined.since(first.confined, span)
    whole = sum(container.whole for container in containers.values()) / span
    return {
        "total": confined["total"],
        "broker": broker / span,
        "roles": total("role"),
        "supervisors": total("supervisor"),
        "probes": total("probes"),
        "other": confined["total"] - whole,
        "modes": confined,
        "containers": {
            name: {
                part: None if seconds is None else seconds / span
                for part, seconds in asdict(container).items()
            }
            for name, container in containers.items()
        },
    }


def backlog_report(samples: list[Sample], stopped: int) -> dict:
    """Each role's work, over every sample that could be read.

    `longest_due_s` is the longest that some was due without a break. A role
    that keeps up empties its queue within a pass or two."""
    read = [(sample.at, sample.backlog) for sample in samples if sample.backlog]
    if not read:
        return {"samples": len(samples), "missed": len(samples)}

    at_stop = samples[stopped].backlog
    longest = dict.fromkeys(read[0][1].due, 0.0)
    since: dict[str, float] = {}
    for at, backlog in read:
        for name, due in backlog.due.items():
            if not due:
                since.pop(name, None)
                continue

            longest[name] = max(longest[name], at - since.setdefault(name, at))

    loaded = [s.backlog for s in samples[: stopped + 1] if s.backlog]
    return {
        "samples": len(samples),
        "missed": len(samples) - len(read),
        "worst_unpublished_s": max(
            (backlog.oldest_unpublished_s for backlog in loaded), default=None
        ),
        "due": {
            name: {
                "worst": max(backlog.due[name] for _, backlog in read),
                "at_stop": None if at_stop is None else at_stop.due[name],
                "at_end": read[-1][1].due[name],
                "longest_due_s": longest[name],
            }
            for name in longest
        },
        "kept_at_end": read[-1][1].kept,
    }


def window(watch: Watch, last: int, rig: Rig) -> dict:
    """What the machine did from the first sample to `last`, per second."""
    before, after = watch.samples[0], watch.samples[last]
    span = after.at - before.at
    pairs = itertools.pairwise(watch.samples[: last + 1])
    busy = [(b.confined.total - a.confined.total) / (b.at - a.at) for a, b in pairs]
    spent = cpu(before, after)
    containers: dict[str, Any] = {}
    for name, container in watch.containers.items():
        written = after.trees[name].write_bytes - before.trees[name].write_bytes
        containers[name] = {
            "vcpu": spent["containers"][name],
            "write_mib_s": written / span / 2**20,
            "limit_mib": LIMITS_MIB[name],
            **asdict(container),
            "errors": sorted(container.errors),
        }

    full = 0.95 * len(rig.broker)
    return {
        "seconds": span,
        "vcpu": {name: part for name, part in spent.items() if name != "containers"},
        "confined_vcpu_p95": statistics.quantiles(busy, n=20)[-1],
        "seconds_saturated": sum(share > full for share in busy) / len(busy),
        "load_vcpu": after.load.since(before.load, span)["total"],
        "streams_peak_mib": watch.disk_mib,
        "write_mib_s": sum(c["write_mib_s"] for c in containers.values()),
        "device_write_mib_s": (after.disk.bytes - before.disk.bytes) / span / 2**20,
        "device_writes_s": (after.disk.writes - before.disk.writes) / span,
        "containers": containers,
    }


def percentile(ordered: list[float], share: float) -> float | None:
    return (
        ordered[min(len(ordered) - 1, int(len(ordered) * share))] if ordered else None
    )


SETTLED = (
    "acknowledged_in_window",
    "acknowledged_late",
    "rejected",
    "dropped",
    "attempted",
    "never_sent",
)
"""Where an offered row can end; see `Counts`."""


def traffic_report(outputs: list[Path], traffic: Traffic, seconds: float) -> dict:
    total: Counter[str] = Counter()
    errors: Counter[str] = Counter()
    peaks = {"held_peak": 0, "late_s": 0.0, "cpu_s": 0.0}
    rows = array("d")
    for output in outputs:
        counts = json.loads(output.read_text())
        errors.update(counts.pop("errors"))
        for name in peaks:
            peaks[name] = max(peaks[name], counts.pop(name))

        total.update(counts)
        rows.frombytes(output.with_suffix(".latencies").read_bytes())

    waits = sorted(rows[1::2])
    # Separately, because a run that falls steadily behind has a good median.
    latest = max(rows[::2], default=0.0) - 60
    last = sorted(
        wait for due, wait in zip(rows[::2], rows[1::2], strict=True) if due > latest
    )
    return {
        "nominal_rows_s": traffic.publishers * traffic.rate,
        "offered_rows_s": total["offered"] / seconds,
        "acknowledged_rows_s": total["acknowledged_in_window"] / seconds,
        "unaccounted": total["offered"] - sum(total[name] for name in SETTLED),
        "row_bytes": total["offered_bytes"] / max(1, total["offered"]),
        # Of acknowledged rows alone, each from when it was due to its callback:
        # the wait behind the window counts, and so do the acks of the drain.
        "ack_s": {
            "p50": percentile(waits, 0.5),
            "p99": percentile(waits, 0.99),
            "max": waits[-1] if waits else None,
            "p99_last_minute": percentile(last, 0.99),
        },
        "rows": dict(total),
        "errors": dict(errors),
        "held_peak": peaks["held_peak"],
        "driver_late_s": peaks["late_s"],
        "driver_vcpu_max": peaks["cpu_s"] / seconds,
    }


def measure(
    running: Office, traffic: Traffic, seconds: float, rig: Rig, out: Path
) -> dict:
    # Long enough for the workers to build their text and connect.
    start = time.monotonic() + 15
    stop = start + seconds
    outputs = [out / f"publishers-{first}.json" for first in range(len(rig.load))]
    kubelet = Health(running.livez, period_s=LIVEZ_PERIOD_S, timeout_s=LIVEZ_TIMEOUT_S)
    # Asked more often and waited for longer, for how slow it gets.
    patient = Health(running.livez, period_s=1, timeout_s=30)
    with (out / "samples.jsonl").open("w") as series:
        watch = Watch(running, rig, series)
        for first, output in enumerate(outputs):
            share = Work(
                uri=f"ws://127.0.0.1:{running.port}/{STREAM}",
                traffic=traffic,
                first=first,
                step=len(outputs),
                start=start,
                stop=stop,
                drain_s=ACK_DRAIN_S,
                output=str(output),
            )
            script = str(Path(__file__).with_name("_load_publish.py"))
            running.keeper.start(
                output.stem,
                pinned([sys.executable, script, json.dumps(asdict(share))], rig.load),
                dict(os.environ),
                out / f"{output.stem}.log",
                finishes=True,
            )

        def until(
            moment: float, done: Callable[[set[str]], bool] = lambda _: False
        ) -> None:
            while (now := time.monotonic()) < moment:
                if done(running.keeper.finished()):
                    return

                time.sleep(min(1.0, moment - now))
                watch.sample()

        # The device's writes are counted, and starting up left some to flush.
        os.sync()
        time.sleep(start - time.monotonic())
        watch.sample()
        with kubelet.asking(), patient.asking():
            until(stop)
            loaded = len(watch.samples) - 1
            until(stop + ACK_DRAIN_S + 10, lambda done: len(done) == len(outputs))
            until(stop + PUBLISH_DRAIN_S, lambda _: watch.published())

    return {
        **traffic_report(outputs, traffic, seconds),
        **window(watch, loaded, rig),
        "livez": {"kubelet": kubelet.report(), "patient": patient.report()},
        "publish": {
            "caught_up": watch.published(),
            "caught_up_after_s": watch.samples[-1].at - stop,
        },
        "backlog": backlog_report(watch.samples, loaded),
        "passes_refused": {r: refusals(out / f"{r}.log") for r in ROLES},
    }


# -- the report --------------------------------------------------------------------


def shown(value: float | None, digits: int = 2) -> str:
    # `z`: a difference of two tick counts can round to -0.00.
    return "n/a" if value is None else f"{value:z.{digits}f}"


def livez_failures(result: dict) -> str:
    kubelet = result["livez"]["kubelet"]
    return f"{kubelet['failures']} of {kubelet['checks']}, {kubelet['longest_run']}"


def lag(result: dict) -> str:
    """The oldest unpublished row, with the samples that could not be read."""
    backlog = result["backlog"]
    missed = f" ({backlog['missed']} missed)" if backlog["missed"] else ""
    return shown(backlog.get("worst_unpublished_s"), 0) + missed


COLUMNS = (
    ("publishers", lambda r: r["traffic"]["publishers"]),
    ("rows/s each", lambda r: f"{r['traffic']['rate']:g}"),
    ("probes", lambda r: r["label"]),
    ("offered rows/s", lambda r: f"{r['offered_rows_s']:.0f}"),
    ("acked rows/s", lambda r: f"{r['acknowledged_rows_s']:.0f}"),
    (
        "ack ms p50 / p99 / max, acked rows",
        lambda r: " / ".join(
            "–" if r["ack_s"][k] is None else f"{r['ack_s'][k] * 1000:.0f}"
            for k in ("p50", "p99", "max")
        ),
    ),
    ("acked late", lambda r: r["rows"]["acknowledged_late"]),
    ("attempted, unanswered", lambda r: r["rows"]["attempted"]),
    ("never sent", lambda r: r["rows"]["never_sent"]),
    ("rejected", lambda r: r["rows"]["rejected"]),
    ("dropped", lambda r: r["rows"]["dropped"]),
    ("disconnects", lambda r: sum(r["errors"].values())),
    ("vCPU of 2, whole cores", lambda r: shown(r["vcpu"]["total"])),
    *(
        (name, lambda r, name=name: shown(r["vcpu"][name]))
        for name in ("broker", "roles", "supervisors", "probes", "other")
    ),
    ("time at full CPU", lambda r: f"{r['seconds_saturated']:.0%}"),
    ("slowest /livez s", lambda r: f"{r['livez']['patient']['slowest_s']:.1f}"),
    (
        f"kubelet checks failed, longest run (restarts at {LIVEZ_THRESHOLD})",
        livez_failures,
    ),
    ("oldest unpublished s, sampled", lag),
    ("write MiB/s", lambda r: f"{r['write_mib_s']:.1f}"),
    ("device writes/s", lambda r: f"{r['device_writes_s']:.0f}"),
    ("driver vCPU", lambda r: f"{r['load_vcpu']:.2f}"),
)


def row(result: dict | None = None) -> str:
    cells = [name if result is None else str(read(result)) for name, read in COLUMNS]
    return f"| {' | '.join(cells)} |"


def containers_table(result: dict) -> str:
    lines = [
        "| container | role vCPU | supervisor | probes | all of it | sampled peak RSS sum MiB | anon | limit | worst pass age s | restarts | errors |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for name, c in result["containers"].items():
        used = c["vcpu"]
        lines.append(
            f"| {name} | {shown(used['role'], 3)} | {shown(used['supervisor'], 3)} |"
            f" {shown(used['probes'], 3)} | {shown(used['whole'], 3)} |"
            f" {c['peak_mib']:.0f} | {c['peak_anon_mib']:.0f} | {c['limit_mib']} |"
            f" {c['worst_pass_age_s']:.0f} | {c['restarts']} | {len(c['errors'])} |"
        )

    return "\n".join(lines)


def backlog_table(result: dict) -> str:
    lines = [
        "| work due to | worst | at the stop | at the end | longest without a break s |",
        "|---|---|---|---|---|",
    ]
    for name, due in result["backlog"].get("due", {}).items():
        at_stop = "missed" if due["at_stop"] is None else due["at_stop"]
        lines.append(
            f"| {name} | {due['worst']} | {at_stop} | {due['at_end']} |"
            f" {due['longest_due_s']:.0f} |"
        )

    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--publishers", type=int, nargs="+", default=[100])
    parser.add_argument(
        "--rate", type=float, nargs="+", default=[1.3], help="rows/s, each"
    )
    parser.add_argument(
        "--probes", nargs="+", choices=PROBE_PERIOD_S, default=list(PROBE_PERIOD_S)
    )
    parser.add_argument("--burst", type=int, default=16, help="rows offered at once")
    parser.add_argument("--body-median", type=float, default=1265, help="characters")
    parser.add_argument("--body-mean", type=float, default=3079, help="characters")
    parser.add_argument("--seconds", type=float, default=300)
    parser.add_argument("--seed", type=int, default=61)
    parser.add_argument("--broker-cpus", type=int, nargs="+", default=[0, 1])
    parser.add_argument("--load-cpus", type=int, nargs="+", default=[2, 3])
    parser.add_argument("--rustfs", default="rustfs", help="the RustFS binary")
    parser.add_argument(
        "--install",
        type=Path,
        default=Path(sys.prefix),
        help="the virtualenv whose broker and roles run; this one by default",
    )
    parser.add_argument("--data", type=Path, help="where the logs go; a real disk")
    parser.add_argument("--output", type=Path, help="keeps each run's logs and JSON")
    parser.add_argument(
        "--session", default=session_tag(), help="marks runs made to be compared"
    )
    args = parser.parse_args()
    broker, load = set(args.broker_cpus), set(args.load_cpus)
    if len(broker) != 2:
        parser.error("--broker-cpus takes two: every table is of the office's 2 vCPUs")

    if broker & load or not broker | load <= os.sched_getaffinity(0):
        parser.error("--broker-cpus and --load-cpus must be disjoint CPUs you have")

    if not (rustfs := shutil.which(args.rustfs)):
        parser.error(f"no RustFS binary at {args.rustfs}; benchmarks/README.md has one")

    binaries = args.install.resolve() / "bin"
    if not (binaries / "streamcast-supervise").exists():
        parser.error(f"no streamcast installed in {args.install}")

    if args.body_mean < args.body_median:
        parser.error("--body-mean cannot be below --body-median")

    os.sched_setaffinity(0, load)
    # A SIGTERM unwinds the context managers, so it stops the services in order.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    rig = Rig(rustfs, binaries, broker, load, args.data and args.data.resolve())
    made = provenance(
        session=args.session,
        python=rig.python,
        env=environment(binaries, ""),
        rustfs=rustfs,
        broker=broker,
        load=load,
    )
    version = made["installed"]["streamcast"]
    output = args.output or Path(tempfile.mkdtemp("-bench-load"))
    results = []
    for publishers, rate, probes in itertools.product(
        args.publishers, args.rate, args.probes
    ):
        traffic = Traffic(
            publishers, rate, args.burst, args.body_median, args.body_mean, args.seed
        )
        out = output / f"{publishers}-{rate:g}-{version}-{probes}"
        out.mkdir(parents=True)
        # What those CPUs were doing before any of this ran on them.
        idle = Busy.on(broker)
        time.sleep(BASELINE_S)
        baseline = Busy.on(broker).since(idle, BASELINE_S)
        with office(rig, probes, out) as running:
            result: dict[str, Any] = {
                "provenance": made,
                "traffic": asdict(traffic),
                "probes": probes,
                "label": f"{version}'s" if probes == "on" else f"off, {version}",
                "baseline_vcpu": baseline,
                **measure(running, traffic, args.seconds, rig, out),
            }

        (out / "result.json").write_text(json.dumps(result, indent=2) + "\n")
        results.append(result)
        if len(results) == 1:
            print(row(), "|---" * len(COLUMNS) + "|", sep="\n")

        print(row(result), flush=True)

    for result in results:
        print(f"\n{result['traffic']['publishers']} publishers at "
              f"{result['traffic']['rate']:g} rows/s, probes {result['label']}\n")  # fmt: skip
        print(containers_table(result), backlog_table(result), sep="\n\n")

    print(f"\nEach run's logs and result.json: {output}")


if __name__ == "__main__":
    main()
