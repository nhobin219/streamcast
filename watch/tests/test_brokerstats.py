"""Stats failures with deterministic transport hooks and source-computed ages."""

import asyncio
import json
import socket

import pytest
import uvicorn
from streamcast_client import _passes
from streamcast_watch import brokerstats, names
from streamcast_watch.alerter import Alerter
from streamcast_watch.brokerstats import BrokerStats, StatsError, StatsSettings
from streamcast_watch.config import Settings
from streamcast_watch.publisher import (
    PublisherSettings,
    StatsTarget,
    TargetsError,
    TargetsFile,
    WorkloadPublisher,
)
from streamcast_watch.rules import Match, Stale
from streamcast_watch.signals import AgeOfLastSuccess, FilesystemUse
from streamcast_watch.window import Watched, Window
from test_alerter import Beats, View
from test_alerter import Recording as Notices
from test_publisher import Recording

import streamcast
from streamcast._application import Opening
from streamcast._broker.model import ExternalMaintain

T0 = 1_800_000_000.0


def data(age=14500, used=75, available=25, capacity=110):
    return {
        "retention": {"events": {"ok_at": None, "age_s": age, "error": "secret"}},
        "filesystems": {
            "data": {
                "used_bytes": used,
                "available_bytes": available,
                "capacity_bytes": capacity,
            }
        },
        "children": {"last_pass": {"error": "secret"}},
    }


def publisher(reader, sink):
    return WorkloadPublisher(
        TargetsFile((), (StatsTarget("broker", "http://broker/stats"),)),
        NoKube(),
        sink,
        PublisherSettings(),
        stats=reader,
        clock=lambda: T0,
    )


class NoKube:
    async def list(self, path, params):
        raise AssertionError("no workload configured")


class Reader:
    def __init__(self, value):
        self.value = value
        self.calls = []

    async def read(self, url):
        self.calls.append(url)
        if isinstance(self.value, Exception):
            raise self.value

        return self.value


async def test_stats_source_publishes_retention_and_filesystem_rows():
    reader, sink = Reader(data()), Recording()
    await publisher(reader, sink).iterate()
    assert reader.calls == ["http://broker/stats"]
    rows = sink.batches[0]
    assert [r["name"] for r in rows] == [
        names.RETENTION_AGE,
        names.FILESYSTEM_USAGE,
        names.FILESYSTEM_LIMIT,
        names.FILESYSTEM_UTILIZATION,
        names.HEARTBEAT,
    ]
    assert rows[0]["value_double"] == 14500.0
    assert rows[0]["attributes"] == {
        names.TARGET: {"string_value": "broker"},
        names.STREAM: {"string_value": "events"},
    }
    assert rows[1]["value_int"] == 75
    assert rows[1]["temporality"] == rows[2]["temporality"] == 2
    assert rows[1]["is_monotonic"] is rows[2]["is_monotonic"] is False
    assert rows[1]["attributes"][names.FILESYSTEM_STATE] == {"string_value": "used"}
    assert rows[2]["value_int"] == 110
    assert rows[3]["value_double"] == 0.75
    assert rows[3]["attributes"][names.STORAGE_PROFILE] == {"string_value": "data"}
    assert "secret" not in json.dumps(rows)


@pytest.mark.parametrize(
    "failure",
    [
        StatsError("ConnectionRefusedError"),
        TimeoutError(),
        {},
        {"retention": {}},
        {"filesystems": {}},
        {"retention": None, "filesystems": {}},
        data(age=float("nan")),
        {**data(), "retention": {"events": {"ok_at": None, "error": "secret"}}},
        data(age=-1),
        data(used=-1),
        data(used=1.5),
        data(available=-1),
        data(available=1.5),
        data(capacity=-1),
        data(capacity=1.5),
        data(used=0, available=0),
    ],
)
async def test_stats_unreachable_slow_or_old_withholds_source_and_heartbeat(
    failure, caplog
):
    reader, sink = Reader(failure), Recording()
    p = publisher(reader, sink)
    await p.iterate()
    await p.iterate()
    assert sink.batches == []
    assert caplog.text.count("cannot be read") == 1
    reader.value = data()
    await p.iterate()
    assert len(sink.batches) == 1
    reader.value = failure
    await p.iterate()
    assert caplog.text.count("cannot be read") == 2
    assert "secret" not in caplog.text


@pytest.mark.parametrize(
    "url",
    [
        "http://user:secret@host/stats",
        "ftp://host",
        "http://host/?secret",
        "http://host/#secret",
        "http://host:99999",
        "http://host/\nsecret",
    ],
)
def test_targets_file_refuses_a_bad_stats_url_naming_the_field(url):
    with pytest.raises(TargetsError) as caught:
        TargetsFile.parse(
            {
                "targets": [
                    {"name": "broker", "namespace": "ns", "pods": {"app": "broker"}}
                ],
                "stats": [{"name": "broker", "url": url}],
            }
        )

    assert "url" in str(caught.value)
    assert "secret" not in str(caught.value)


class Response:
    status = 200

    def __init__(self, body=b"{}", length=None):
        self.body = body
        self.length = length
        self.reads = []

    def getheader(self, name):
        return self.length

    def read1(self, count):
        self.reads.append(count)
        result, self.body = self.body[:count], self.body[count:]
        return result


class Connection:
    sock = None

    def __init__(self, response):
        self.response = response
        self.requests = []
        self.closed = False

    def request(self, *args, **kwargs):
        self.requests.append((args, kwargs))

    def getresponse(self):
        return self.response

    def close(self):
        self.closed = True


@pytest.mark.parametrize("length", ["8388609", None])
def test_stats_body_over_bound_is_refused_unread(monkeypatch, length):
    response = Response(b"x" * 17, length)
    connection = Connection(response)
    monkeypatch.setattr(
        brokerstats.http.client, "HTTPConnection", lambda *a, **k: connection
    )
    with pytest.raises(StatsError, match="above bound"):
        BrokerStats(StatsSettings(max_body=16))._get("http://broker/stats")

    assert connection.closed
    if length:
        assert response.reads == []
    else:
        assert sum(response.reads) <= 17


@pytest.mark.parametrize(
    "problem",
    [
        ConnectionRefusedError("secret"),
        TimeoutError("secret"),
        b' {"secret": "arn:aws:s3:::private-bucket"',
        403,
    ],
)
async def test_reader_sanitizes_failures_and_gets_without_credentials(
    monkeypatch, problem, caplog
):
    response = Response(json.dumps(data()).encode())
    connection = Connection(response)
    if isinstance(problem, Exception):

        def fail():
            raise problem

        monkeypatch.setattr(connection, "getresponse", fail)
    elif isinstance(problem, int):
        response.status = problem
    else:
        response.body = problem

    monkeypatch.setattr(
        brokerstats.http.client, "HTTPConnection", lambda *a, **k: connection
    )
    with pytest.raises(StatsError) as caught:
        BrokerStats(StatsSettings())._get("http://broker/stats")

    assert "secret" not in str(caught.value)
    assert connection.requests == [
        (("GET", "/stats"), {"headers": {"Accept": "application/json"}})
    ]
    assert connection.closed
    if isinstance(problem, bytes):
        response.body = problem
        sink = Recording()
        await publisher(BrokerStats(StatsSettings()), sink).iterate()
        assert sink.batches == []
        assert "invalid stats JSON" in caplog.text
        assert "secret" not in caplog.text
        assert "arn:" not in caplog.text


async def test_slow_reader_hits_total_deadline(monkeypatch):
    called = []

    async def slow(function, *args):
        called.append(True)
        await asyncio.Future()

    monkeypatch.setattr(brokerstats.asyncio, "to_thread", slow)
    async with asyncio.timeout(0.1):
        with pytest.raises(TimeoutError):
            await BrokerStats(StatsSettings(timeout=0.001)).read("http://broker/stats")

    assert called == [True]


async def test_boot_change_and_never_success_use_each_sources_age(monkeypatch):
    monkeypatch.setattr(_passes, "boot_id", lambda: "A")
    monkeypatch.setattr(_passes, "boot_seconds", lambda: 1000)
    record = _passes.Pass().record(_passes.Completed(), now=8200)
    reader, sink = (
        Reader(data(record.entry(now_boot_s=15400, started_boot_s=900)["age_s"])),
        Recording(),
    )
    p = publisher(reader, sink)
    await p.iterate()
    monkeypatch.setattr(_passes, "boot_id", lambda: "B")
    reader.value = data(record.entry(now_boot_s=100, started_boot_s=50)["age_s"])
    await p.iterate()
    reader.value = data(
        _passes.Pass().entry(now_boot_s=14550, started_boot_s=50)["age_s"]
    )
    await p.iterate()
    assert [batch[0]["value_double"] for batch in sink.batches] == [14400, 50, 14500]


@pytest.mark.parametrize("used,breach", [(74, False), (75, False), (76, True)])
@pytest.mark.parametrize("signal", ["disk", "retention"])
async def test_retention_and_disk_rules_fire_on_value_and_on_absence(
    used, breach, signal
):
    producer = brokerstats.FILESYSTEM if signal == "disk" else brokerstats.RETENTION
    rule = producer.threshold("Late", "m", names.PUBLISHER)
    stale = Stale(name="Missing", stream="m", match=rule.match, after=900)
    settings = Settings()
    w = Window(
        [Watched(r.name, r.match, r.evidence(settings)) for r in (rule, stale)],
        max_skew=settings.max_skew,
        max_lag=settings.max_lag,
        started=T0,
    )
    w.new_epoch(seeded=False)
    notices = Notices()
    a = Alerter([rule, stale], {"m": w}, {"m": View()}, notices, Beats(), settings)
    for seconds in range(0, 901, 60):
        at = T0 + seconds
        if isinstance(producer, FilesystemUse):
            observed = producer.rows(
                used,
                100 - used,
                110,
                at=at,
                service=names.PUBLISHER,
                attributes={names.TARGET: "broker"},
            )
        else:
            observed = producer.rows(
                producer.above + used - 75,
                at=at,
                service=names.PUBLISHER,
                attributes={names.TARGET: "broker"},
            )

        for row in observed:
            w.offer(int(at * 1e6), row, at)

        await a.tick(at)

    assert ("[ALARM] Late" in [n.subject for n in notices.sent]) is breach
    await a.tick(T0 + 1901)
    assert "[ALARM] Missing" in [n.subject for n in notices.sent]


async def test_real_broker_stats_to_publisher(tmp_path):
    definition = streamcast.Stream(
        spec=streamcast.StreamSpec(
            name="events",
            schema={
                "type": "object",
                "properties": {"n": {"type": "integer"}},
                "required": ["n"],
            },
        ),
        storage=streamcast.Storage(root=tmp_path / "data"),
    )
    handle = streamcast.StreamHandle.open(definition, initialization="create_if_absent")
    await handle.aclose()
    app = streamcast.create_app(
        streams=Opening(definition),
        config=streamcast.BrokerConfig(
            maintain=ExternalMaintain(
                streamcast.Maintain(), tmp_path / "run", {"default": None}
            ),
            storage_profiles={"data": definition.storage},
        ),
    )
    ready = asyncio.Event()

    class Server(uvicorn.Server):
        async def startup(self, sockets=None):
            await super().startup(sockets)
            ready.set()

    server = Server(uvicorn.Config(app, lifespan="off", log_level="critical"))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        async with app.router.lifespan_context(app):
            task = asyncio.create_task(server.serve(sockets=[sock]))
            try:
                async with asyncio.timeout(5):
                    await ready.wait()

                reader = BrokerStats(StatsSettings())
                sink = Recording()
                p = WorkloadPublisher(
                    TargetsFile(
                        (), (StatsTarget("broker", f"http://127.0.0.1:{port}/stats"),)
                    ),
                    NoKube(),
                    sink,
                    PublisherSettings(),
                    stats=reader,
                )
                await p.iterate()
                assert [row["name"] for row in sink.batches[0]] == [
                    names.RETENTION_AGE,
                    names.FILESYSTEM_USAGE,
                    names.FILESYSTEM_LIMIT,
                    names.FILESYSTEM_UTILIZATION,
                    names.HEARTBEAT,
                ]
                assert sink.batches[0][0]["value_double"] >= 0
                assert sink.batches[0][3]["value_double"] > 0
            finally:
                server.should_exit = True
                await task


async def test_timeout_keeps_only_one_worker_and_recovers(monkeypatch):
    entered, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def work(function, url):
        calls.append(url)
        entered.set()
        await release.wait()
        return data()

    monkeypatch.setattr(brokerstats.asyncio, "to_thread", work)
    reader = BrokerStats(StatsSettings(timeout=0.001))
    async with asyncio.timeout(0.1):
        with pytest.raises(TimeoutError):
            await reader.read("http://broker/stats")

    await entered.wait()
    for _ in range(3):
        with pytest.raises(StatsError, match="still running"):
            await reader.read("http://broker/stats")

    assert len(calls) == 1
    release.set()
    await reader._pending["http://broker/stats"]
    assert await reader.read("http://broker/stats") == data()
    assert len(calls) == 2
    assert reader._pending == {}


def test_deadline_shuts_down_a_socket_blocked_in_headers(monkeypatch):
    shutdowns, timers = [], []

    class Socket:
        def settimeout(self, seconds):
            pass

        def shutdown(self, how):
            shutdowns.append(how)

    class Timer:
        def __init__(self, seconds, callback):
            self.seconds, self.callback, self.cancelled = seconds, callback, False
            timers.append(self)

        def start(self):
            pass

        def cancel(self):
            self.cancelled = True

    connection = Connection(Response())
    monkeypatch.setattr(connection, "sock", Socket())

    def headers():
        timers[0].callback()  # the deadline fires at the blocked header read
        raise OSError("secret")

    monkeypatch.setattr(connection, "getresponse", headers)
    monkeypatch.setattr(brokerstats.threading, "Timer", Timer)
    monkeypatch.setattr(
        brokerstats.http.client, "HTTPConnection", lambda *a, **k: connection
    )
    with pytest.raises(StatsError):
        BrokerStats(StatsSettings())._get("http://broker/stats")

    assert shutdowns == [brokerstats.socket.SHUT_RDWR]
    assert timers[0].seconds == 10 and timers[0].cancelled


class BackupAge(AgeOfLastSuccess):
    pass


class VolumeUse(FilesystemUse):
    pass


def test_signals_reuse_for_another_service():
    age = BackupAge("backup.success.age", 120)
    disk = VolumeUse(0.9)
    assert age.rows(42, at=T0, service="backup", attributes={})[0]["value_double"] == 42
    assert age.threshold("BackupLate", "other", "backup").match == Match(
        name="backup.success.age", service="backup"
    )
    rows = disk.rows(
        60, 40, 110, at=T0, service="backup", attributes={"volume": "archive"}
    )
    assert rows[2]["value_double"] == 0.6
    assert rows[2]["service"] == "backup"
    assert disk.threshold("Full", "other", "backup").value == 0.9


async def test_slow_source_does_not_blind_healthy_source(monkeypatch):
    # Hold the timed-out worker at its completion boundary, so this reproduces
    # the shared-slot defect without depending on the socket timer's scheduling.
    release = asyncio.Event()
    original = brokerstats.asyncio.to_thread
    slow_url = None

    async def held(function, url):
        try:
            return await original(function, url)
        finally:
            if url == slow_url:
                await release.wait()

    monkeypatch.setattr(brokerstats.asyncio, "to_thread", held)

    async def silent(reader, writer):
        try:
            await reader.read()
        finally:
            writer.close()
            await writer.wait_closed()

    async def healthy(reader, writer):
        await reader.readuntil(b"\r\n\r\n")
        body = json.dumps(data(used=90, available=10)).encode()
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Length: "
            + str(len(body)).encode()
            + b"\r\nConnection: close\r\n\r\n"
            + body
        )
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    async with await asyncio.start_server(silent, "127.0.0.1", 0) as slow:
        async with await asyncio.start_server(healthy, "127.0.0.1", 0) as good:
            slow_url = f"http://127.0.0.1:{slow.sockets[0].getsockname()[1]}/stats"
            good_url = f"http://127.0.0.1:{good.sockets[0].getsockname()[1]}/stats"
            reader = BrokerStats(StatsSettings(timeout=0.1))
            sink = Recording()
            p = WorkloadPublisher(
                TargetsFile(
                    (), (StatsTarget("slow", slow_url), StatsTarget("good", good_url))
                ),
                NoKube(),
                sink,
                PublisherSettings(),
                stats=reader,
            )
            try:
                for _ in range(3):
                    await p.iterate()
                    batch = sink.batches[-1]
                    assert len(batch) == 4
                    assert batch[3]["value_double"] == 0.9
                    assert all(
                        r["attributes"][names.TARGET] == {"string_value": "good"}
                        for r in batch
                    )

                assert len(sink.batches) == 3
            finally:
                release.set()
                pending = reader._pending
                tasks = (
                    list(pending.values()) if isinstance(pending, dict) else [pending]
                )
                await asyncio.gather(
                    *(t for t in tasks if t is not None), return_exceptions=True
                )


@pytest.mark.parametrize("signal", ["age", "disk"])
async def test_toy_service_rules_and_notices(signal):
    producer = (
        BackupAge("backup.success.age", 120) if signal == "age" else VolumeUse(0.9)
    )
    scope = {"backup.volume": "archive"}
    rule = producer.threshold(
        "BackupLate",
        "other",
        "backup",
        period=10,
        points=1,
        of=1,
        attributes=scope,
        says="Backup archive volume needs attention",
    )
    stale = producer.stale(
        rule,
        "BackupMissing",
        after=600,
        says="Backup archive volume signal is missing",
    )
    assert rule.match == Match(
        name=producer.metric, service="backup", attributes=tuple(scope.items())
    )
    assert (rule.period, rule.points, rule.of) == (10, 1, 1)
    assert stale.match == rule.match and stale.after == 600
    settings = Settings()
    window = Window(
        [Watched(r.name, r.match, r.evidence(settings)) for r in (rule, stale)],
        max_skew=settings.max_skew,
        max_lag=settings.max_lag,
        started=T0,
    )
    window.new_epoch(seeded=False)
    notices = Notices()
    alerter = Alerter(
        [rule, stale], {"other": window}, {"other": View()}, notices, Beats(), settings
    )
    observed = (
        producer.rows(180, at=T0, service="backup", attributes=scope)
        if isinstance(producer, AgeOfLastSuccess)
        else producer.rows(95, 5, 110, at=T0, service="backup", attributes=scope)
    )
    for row in observed:
        window.offer(int(T0 * 1e6), row, T0)

    await alerter.tick(T0)
    assert notices.sent[0].subject == "[ALARM] BackupLate"
    assert "Backup archive volume needs attention" in notices.sent[0].body
    assert producer.metric in notices.sent[0].body
    await alerter.tick(T0 + 601)
    assert notices.sent[-1].subject == "[ALARM] BackupMissing"
    assert "Backup archive volume signal is missing" in notices.sent[-1].body

    # A single recovery sample must not clear an outage that resumes at once.
    for row in observed:
        window.offer(
            int((T0 + 602) * 1e6),
            {**row, "time_unix_nano": int((T0 + 602) * 1e9)},
            T0 + 602,
        )

    await alerter.tick(T0 + 602)
    await alerter.tick(T0 + 903)
    await alerter.tick(T0 + 1203)
    assert [n.state for n in notices.sent if n.rule == stale.name] == ["ALARM"]
