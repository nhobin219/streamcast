"""What N sorties do to the office's broker, and to the roles beside it.

    just bench-load --publishers 12 50 100 200
    just bench-load --publishers 100 --rate 2.6 5.2 10.4 --probes office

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
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from array import array
from collections import Counter
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import IO, Any

import s3fs
from _load_measure import Backlog, Disk, Usage, busy_s, peak_rss_kib, tree, usage
from _load_publish import SCHEMA, Traffic, Work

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
"""The office's container memory limits. Compared against, not enforced: a
process cannot give itself a cgroup, and one that passes its limit here would
have been OOM-killed there."""
ROLES = tuple(name for name in LIMITS_MIB if name != "broker")

PROBE_PERIOD_S = {"office": 10, "off": 1_000_000}
"""The supervisor has no off switch; a period past any run is the same."""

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


# -- starting it -------------------------------------------------------------------


def free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def request(
    port: int, method: str, path: str, body: object = None, **headers: str
) -> tuple[int, str, Any]:
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        payload = None if body is None else json.dumps(body)
        if payload is not None:
            headers["Content-Type"] = "application/json"

        connection.request(method, path, payload, headers)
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


@contextmanager
def service(
    name: str, command: list[str], cpus: set[int], env: dict[str, str], output: Path
) -> Iterator[subprocess.Popen]:
    """`command` on `cpus` and in a session of its own, its log in `output`."""
    pinned = ["taskset", "--cpu-list", ",".join(map(str, sorted(cpus))), *command]
    with (output / f"{name}.log").open("w") as log:
        process = subprocess.Popen(
            pinned, env=env, stdout=log, stderr=log, start_new_session=True
        )

    try:
        yield process
    finally:
        process.terminate()
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()


def environment(work: Path, endpoint: str) -> dict[str, str]:
    """This process's environment without what would point a child elsewhere."""
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("AWS_", "STREAMCAST_", "RUSTFS_"))
        and not key.lower().endswith("_proxy")
    }
    # The office's image ships compiled bytecode. Without it a probe costs
    # about three times as much, compiling what it imports each time; this lets
    # the roles' own start leave it compiled.
    env.pop("PYTHONDONTWRITEBYTECODE", None)
    return env | {
        "PATH": f"{Path(sys.executable).parent}{os.pathsep}{env['PATH']}",
        "AWS_ACCESS_KEY_ID": KEY,
        "AWS_SECRET_ACCESS_KEY": SECRET,
        "AWS_ENDPOINT_URL": endpoint,
        "AWS_REGION": "us-east-1",
        "AWS_EC2_METADATA_DISABLED": "true",
        "RUSTFS_ACCESS_KEY": KEY,
        "RUSTFS_SECRET_KEY": SECRET,
        "RUSTFS_CONSOLE_ENABLE": "false",
        "STREAMCAST_CONTROL_TOKEN_FILE": str(work / "token"),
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


def provision(port: int, work: Path, env: dict[str, str]) -> None:
    """The stream, as hhr-infra's `provision.py` declares it: created from the
    storage profile, served, and kept for 90 days."""
    path = f"/control/v1/streams/{STREAM}"
    auth = {"Authorization": f"Bearer {(work / 'token').read_text().strip()}"}

    def put(path: str, body: object, **headers: str) -> None:
        status, _, data = request(port, "PUT", path, body, **auth, **headers)
        if status not in (200, 202):
            raise RuntimeError(f"PUT {path}: {status} {data!r}")

    def record() -> tuple[str, dict]:
        status, tag, data = request(port, "GET", path, **auth)
        if status != 200:
            raise RuntimeError(f"GET {path}: {status} {data!r}")

        return tag, json.loads(data)

    put(
        f"{path}?storage_profile={GROUP}&initialization=create_if_absent",
        {"name": STREAM, "schema": SCHEMA},
        **{"If-None-Match": "*"},
    )
    wait_for("the stream", lambda: record()[1]["pending"] is None)
    put(f"{path}/desired", {"state": "serving"}, **{"If-Match": record()[0]})
    wait_for("serving", lambda: record()[1]["observed"]["state"] == "serving")
    retain = (
        "import datetime, sys, streamcast;"
        "streamcast.StreamHandle.retain(sys.argv[1], root=sys.argv[2],"
        " max_age=datetime.timedelta(days=90))"
    )
    subprocess.run(
        [sys.executable, "-c", retain, STREAM, f"{work}/streams"], env=env, check=True
    )


def supervisor(role: str, run: Path, probe_period: int) -> list[str]:
    """One role container's command, as the chart writes it."""
    score = Path("/proc/self/oom_score_adj")
    # Tried in a child: the score cannot be lowered again.
    allowed = subprocess.run(["sh", "-c", f"echo 1000 > {score}"], capture_output=True)
    start = (
        ["streamcast-supervise"]
        if allowed.returncode == 0
        else [sys.executable, "-c", UNSCORED]
    )
    return [
        *start,
        *("--status", f"{run}/{role}-{GROUP}.supervise.json", "--run-dir", str(run)),
        *("--role", role, "--group", GROUP, "--probe-period", str(probe_period)),
        *("--probe-threshold", "6", "--probe-timeout", "15", "--"),
        *("streamcast", "maintain", "--follow", str(run)),
        *("--role", role, "--group", GROUP),
    ]


@dataclass(frozen=True)
class Answer:
    at: float
    livez_s: float
    end_offset: int
    published_through: int


@dataclass(frozen=True)
class Office:
    """A running broker and its roles."""

    port: int
    run: Path
    data: Path
    pids: dict[str, int]
    """The broker's own, and each role's supervisor's."""

    def answer(self) -> Answer:
        """What the broker says of the stream, and how long the kubelet's own
        question takes it: the two wait on one event loop."""
        asked = time.monotonic()
        request(self.port, "GET", "/livez")
        waited = time.monotonic() - asked
        stats = json.loads(request(self.port, "GET", "/stats")[2])["streams"][0]
        through = stats["published_through"] or 0
        return Answer(time.monotonic(), waited, stats["end_offset"], through)

    def supervised(self, role: str) -> dict:
        return json.loads((self.run / f"{role}-{GROUP}.supervise.json").read_text())

    def status(self, role: str) -> dict:
        return json.loads((self.run / "status" / f"{role}.{GROUP}.json").read_text())


def run_directory(work: Path) -> tempfile.TemporaryDirectory:
    """Where the broker and the roles meet. Memory where there is some, as in
    the chart: the supervisors rewrite their status five times a second."""
    try:
        return tempfile.TemporaryDirectory("-load", dir="/dev/shm")
    except OSError:  # none, or a sandbox that keeps it from us
        return tempfile.TemporaryDirectory("-load", dir=work)


@contextmanager
def office(
    rustfs: str, probes: str, broker: set[int], load: set[int], data: Path, out: Path
) -> Iterator[Office]:
    with ExitStack() as stack:
        work = Path(stack.enter_context(tempfile.TemporaryDirectory("-load", dir=data)))
        run = Path(stack.enter_context(run_directory(work)))
        port, s3_port = free_port(), free_port()
        endpoint = f"http://127.0.0.1:{s3_port}"
        env = environment(work, endpoint)
        config = out / "broker.toml"
        config.write_text(broker_toml(work, run, port))
        (work / "objects").mkdir()

        def start(name: str, command: list[str], cpus: set[int]) -> int:
            return stack.enter_context(service(name, command, cpus, env, out)).pid

        address = f"127.0.0.1:{s3_port}"
        start("rustfs", [rustfs, "--address", address, f"{work}/objects"], load)
        # Any answer means it listens: an anonymous request is refused.
        wait_for("RustFS", lambda: request(s3_port, "GET", "/")[0] < 500)
        s3fs.S3FileSystem(
            key=KEY,
            secret=SECRET,
            client_kwargs={"endpoint_url": endpoint, "region_name": "us-east-1"},
            config_kwargs={"proxies": {}},
        ).mkdir(BUCKET)
        for command in (
            ["token-file", "create", f"{work}/token"],
            ["init-registry", "--config", str(config)],
        ):
            streamcast = Path(sys.executable).with_name("streamcast")
            subprocess.run([streamcast, *command], env=env, check=True)

        serve = ["streamcast", "serve", "--config", str(config)]
        pids = {"broker": start("broker", serve, broker)}
        wait_for("the broker", lambda: request(port, "GET", "/readyz")[0] == 200)
        provision(port, work, env)
        for role in ROLES:
            command = supervisor(role, run, PROBE_PERIOD_S[probes])
            pids[role] = start(role, command, broker)

        running = Office(port, run, work, pids)
        wait_for(
            "every role's first pass",
            lambda: all(running.status(role).get("last_pass") for role in ROLES),
        )
        yield running


# -- one run -----------------------------------------------------------------------


@dataclass
class Role:
    peak_mib: float = 0.0
    """The most its container held: every process in it, a probe included."""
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
    confined_s: float
    load_s: float
    disk: Disk
    trees: dict[str, Usage]
    """By container: the broker's, and each role's with its supervisor."""
    roles: dict[str, Usage]
    """Each role's own process, without its supervisor and its probes."""


class Watch:
    """One run's readings: a sample a second, and the peaks across them."""

    def __init__(
        self,
        office: Office,
        broker: set[int],
        load: set[int],
        series: IO[str],
        asking: ThreadPoolExecutor,
    ) -> None:
        self._office = office
        self._asking = asking
        self._asked: Future[Answer] | None = None
        self._series = series
        self._cpus = broker, load
        self.samples: list[Sample] = []
        self.containers = {name: Role() for name in LIMITS_MIB}
        self.unpublished_s: list[float] = []
        self.unpublished_rows = 0
        self.unanswered = 0
        """Questions the broker refused, or left for 30 s."""
        self.livez_s = 0.0
        self.disk_mib = 0.0
        self.backlogs: list[Backlog] = []
        self._frontier: list[tuple[float, int]] = []
        self._database = next(office.data.glob("streams/**/buffer.db"))

    def sample(self) -> None:
        office = self._office
        now = time.monotonic()
        trees = {name: tree(pid) for name, pid in office.pids.items()}
        roles: dict[str, Usage] = {}
        for name, container in self.containers.items():
            pid = office.pids[name]
            if name != "broker":
                pid = self._role(name, container) or 0
                roles[name] = usage(pid)

            peak = max(trees[name].rss_kib, peak_rss_kib(pid)) / 1024
            container.peak_mib = max(container.peak_mib, peak)
            anon = trees[name].anon_kib / 1024
            container.peak_anon_mib = max(container.peak_anon_mib, anon)

        broker, load = self._cpus
        self.samples.append(
            Sample(
                now, busy_s(broker), busy_s(load), Disk.under(office.data), trees, roles
            )
        )
        self._published()
        self.backlogs.append(Backlog.read(self._database))
        held = held_mib(office.data / "streams")
        self.disk_mib = max(self.disk_mib, held)
        line = {
            "at": now - self.samples[0].at,
            "confined_s": self.samples[-1].confined_s - self.samples[0].confined_s,
            "unpublished_rows": self.unpublished_rows,
            "unpublished_s": self.unpublished_s[-1] if self.unpublished_s else None,
            "streams_mib": held,
            "backlog": asdict(self.backlogs[-1]),
            "containers": {name: asdict(use) for name, use in trees.items()},
        }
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

    def _published(self) -> None:
        # Asked on a thread: a saturated broker takes seconds to answer, and
        # the samples must not wait with it.
        asked = self._asked
        if asked is not None and not asked.done():
            return

        self._asked = self._asking.submit(self._office.answer)
        if asked is None:
            return

        if isinstance(asked.exception(), (OSError, http.client.HTTPException)):
            self.unanswered += 1
            return

        answer = asked.result()
        end, through = answer.end_offset, answer.published_through
        self.livez_s = max(self.livez_s, answer.livez_s)
        if not self._frontier or end > self._frontier[-1][1]:
            self._frontier.append((answer.at, end))

        # When the oldest row still unpublished was first seen, to a second.
        waiting = [at for at, offset in self._frontier if offset > through + 1]
        self.unpublished_s.append(answer.at - waiting[0] if waiting else 0.0)
        self.unpublished_rows = end - 1 - through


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


def window(watch: Watch, first: int, last: int) -> dict:
    """What the machine did between two samples, per second."""
    before, after = watch.samples[first], watch.samples[last]
    span = after.at - before.at
    pairs = itertools.pairwise(watch.samples[first : last + 1])
    busy = [(b.confined_s - a.confined_s) / (b.at - a.at) for a, b in pairs]
    containers: dict[str, Any] = {}
    for name, container in watch.containers.items():
        whole = after.trees[name].cpu_s - before.trees[name].cpu_s
        written = after.trees[name].write_bytes - before.trees[name].write_bytes
        # A role's supervisor, and the probes it has run.
        beside = 0.0
        if name != "broker":
            own = after.roles[name].cpu_s - before.roles[name].cpu_s
            # A role that restarted took its first life's CPU to its supervisor.
            beside = 0.0 if container.restarts else whole - own

        containers[name] = {
            "vcpu": (whole - beside) / span,
            "probe_vcpu": beside / span,
            "write_mib_s": written / span / 2**20,
            "limit_mib": LIMITS_MIB[name],
            **asdict(container),
            "errors": sorted(container.errors),
        }

    return {
        "seconds": span,
        "confined_vcpu": (after.confined_s - before.confined_s) / span,
        "confined_vcpu_p95": statistics.quantiles(busy, n=20)[-1],
        "seconds_saturated": sum(share > 1.9 for share in busy) / len(busy),
        "load_vcpu": (after.load_s - before.load_s) / span,
        "unanswered": watch.unanswered,
        "livez_worst_s": watch.livez_s,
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
        "row_bytes": total["offered_bytes"] / max(1, total["offered"]),
        "ack_ms": {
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
    running: Office,
    traffic: Traffic,
    seconds: float,
    broker: set[int],
    load: set[int],
    out: Path,
) -> dict:
    # Long enough for the workers to build their text and connect.
    start = time.monotonic() + 15
    stop = start + seconds
    outputs = [out / f"publishers-{first}.json" for first in range(len(load))]
    with ExitStack() as stack:
        series = stack.enter_context((out / "samples.jsonl").open("w"))
        asking = stack.enter_context(ThreadPoolExecutor(1))
        watch = Watch(running, broker, load, series, asking)
        workers = []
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
            command = [sys.executable, script, json.dumps(asdict(share))]
            name = f"publishers-{first}"
            workers.append(
                stack.enter_context(service(name, command, load, dict(os.environ), out))
            )

        def until(moment: float, done: Callable[[], bool] = lambda: False) -> None:
            while (now := time.monotonic()) < moment and not done():
                if running_out := [w.returncode for w in workers if w.poll()]:
                    raise RuntimeError(f"a publisher process exited {running_out}")

                time.sleep(min(1.0, moment - now))
                watch.sample()

        # The device's writes are counted, and starting up left some to flush.
        os.sync()
        time.sleep(start - time.monotonic())
        watch.sample()
        until(stop)
        loaded = len(watch.samples) - 1
        lag = max(watch.unpublished_s, default=0.0)
        backlog = watch.backlogs[-1]
        until(stop + ACK_DRAIN_S + 10, lambda: all(w.poll() == 0 for w in workers))
        until(stop + PUBLISH_DRAIN_S, lambda: watch.unpublished_rows == 0)

    drained = watch.samples[-1].at - stop
    return {
        **traffic_report(outputs, traffic, seconds),
        **window(watch, 0, loaded),
        "publish": {
            "worst_unpublished_s": lag,
            "caught_up": watch.unpublished_rows == 0,
            "caught_up_after_s": drained,
            "rows_left": watch.unpublished_rows,
        },
        "passes_refused": {r: refusals(out / f"{r}.log") for r in ROLES},
        "backlog_at_stop": asdict(backlog),
        "backlog_worst": {
            name: max(getattr(b, name) for b in watch.backlogs)
            for name in asdict(backlog)
        },
        "backlog_at_end": asdict(watch.backlogs[-1]),
    }


# -- the report --------------------------------------------------------------------

COLUMNS = (
    ("publishers", lambda r: r["traffic"]["publishers"]),
    ("probes", lambda r: r["probes"]),
    ("offered rows/s", lambda r: f"{r['offered_rows_s']:.0f}"),
    ("acked rows/s", lambda r: f"{r['acknowledged_rows_s']:.0f}"),
    (
        "ack ms p50 / p99 / max",
        lambda r: " / ".join(
            "–" if r["ack_ms"][k] is None else f"{r['ack_ms'][k] * 1000:.0f}"
            for k in ("p50", "p99", "max")
        ),
    ),
    ("dropped / unacked / disconnects", lambda r: " / ".join(
        str(n) for n in (
            r["rows"]["dropped"], r["rows"]["unacknowledged"], sum(r["errors"].values())
        )
    )),
    ("vCPU of 2", lambda r: f"{r['confined_vcpu']:.2f}"),
    ("broker", lambda r: f"{r['containers']['broker']['vcpu']:.2f}"),
    ("roles", lambda r: f"{sum(r['containers'][n]['vcpu'] for n in ROLES):.2f}"),
    ("probes + supervisors", lambda r: f"{sum(r['containers'][n]['probe_vcpu'] for n in ROLES):.2f}"),
    ("s at full CPU", lambda r: f"{r['seconds_saturated']:.0%}"),
    ("slowest /livez s", lambda r: f"{r['livez_worst_s']:.1f}"),
    ("oldest unpublished s", lambda r: f"{r['publish']['worst_unpublished_s']:.0f}"),
    ("write MiB/s", lambda r: f"{r['write_mib_s']:.1f}"),
    ("device writes/s", lambda r: f"{r['device_writes_s']:.0f}"),
    ("driver vCPU", lambda r: f"{r['load_vcpu']:.2f}"),
)  # fmt: skip


def row(result: dict | None = None) -> str:
    cells = [name if result is None else str(read(result)) for name, read in COLUMNS]
    return f"| {' | '.join(cells)} |"


def containers_table(result: dict) -> str:
    lines = [
        "| container | vCPU | probe + supervisor | peak RSS MiB | peak anon | limit | worst pass age s | restarts | errors |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for name, c in result["containers"].items():
        lines.append(
            f"| {name} | {c['vcpu']:.3f} | {c['probe_vcpu']:.3f} |"
            f" {c['peak_mib']:.0f} | {c['peak_anon_mib']:.0f} | {c['limit_mib']} |"
            f" {c['worst_pass_age_s']:.0f} | {c['restarts']} | {len(c['errors'])} |"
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
    parser.add_argument("--data", type=Path, help="where the logs go; a real disk")
    parser.add_argument("--output", type=Path, help="keeps each run's logs and JSON")
    args = parser.parse_args()
    broker, load = set(args.broker_cpus), set(args.load_cpus)
    if broker & load or not broker | load <= os.sched_getaffinity(0):
        parser.error("--broker-cpus and --load-cpus must be disjoint CPUs you have")

    if not (rustfs := shutil.which(args.rustfs)):
        parser.error(f"no RustFS binary at {args.rustfs}; benchmarks/README.md has one")

    if args.body_mean < args.body_median:
        parser.error("--body-mean cannot be below --body-median")

    os.sched_setaffinity(0, load)
    # A SIGTERM unwinds the context managers, so it leaves nothing running.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    kept = args.output or Path(tempfile.mkdtemp("-bench-load"))
    results = []
    for publishers, rate, probes in itertools.product(
        args.publishers, args.rate, args.probes
    ):
        traffic = Traffic(
            publishers, rate, args.burst, args.body_median, args.body_mean, args.seed
        )
        out = kept / f"{publishers}-{rate:g}-{probes}"
        out.mkdir(parents=True)
        with office(rustfs, probes, broker, load, args.data, out) as running:
            result = {
                "traffic": asdict(traffic),
                "probes": probes,
                **measure(running, traffic, args.seconds, broker, load, out),
            }

        (out / "result.json").write_text(json.dumps(result, indent=2) + "\n")
        results.append(result)
        if len(results) == 1:
            print(row(), "|---" * len(COLUMNS) + "|", sep="\n")

        print(row(result), flush=True)

    for result in results:
        print(f"\n{result['traffic']['publishers']} publishers at "
              f"{result['traffic']['rate']:g} rows/s, probes {result['probes']}\n")  # fmt: skip
        print(containers_table(result))

    print(f"\nEach run's logs and result.json: {kept}")


if __name__ == "__main__":
    main()
