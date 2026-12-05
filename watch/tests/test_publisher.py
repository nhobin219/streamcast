"""The Kubernetes publisher: the real `KubeApi` against an API server faked
at the transport, and a sink that records, or the in-process broker."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import pytest
import streamcast_client
from streamcast_watch import names
from streamcast_watch.kube import KubeApi
from streamcast_watch.publisher import (
    PublisherSettings,
    Target,
    TargetsError,
    TargetsFile,
    WorkloadPublisher,
)
from streamcast_watch.sink import StreamSink
from watch_support import STREAM, FakeApi, certificate, mounted

NS = "sortie-system"
PODS = f"/api/v1/namespaces/{NS}/pods"
SLICES = f"/apis/discovery.k8s.io/v1/namespaces/{NS}/endpointslices"
T0 = 1_800_000_000.0


@pytest.fixture(scope="module")
def tls(tmp_path_factory):
    return certificate(tmp_path_factory.mktemp("tls"))


@pytest.fixture
async def api(tls):
    cert, key = tls
    fake = FakeApi(cert, key)
    async with fake.serving():
        yield fake


@pytest.fixture
def kube(api, tls, tmp_path):
    cert, _ = tls
    return KubeApi.in_cluster(
        {
            "KUBERNETES_SERVICE_HOST": "127.0.0.1",
            "KUBERNETES_SERVICE_PORT": str(api.port),
        },
        mounted(tmp_path / "sa", cert),
    )


class Recording:
    def __init__(self) -> None:
        self.batches: list[list[dict[str, Any]]] = []

    async def send(self, rows):
        self.batches.append(list(rows))


def target(
    name: str = "sortie-broker", services: tuple[str, ...] = ("svc-a",)
) -> Target:
    return Target(name, NS, (("app", name),), services)


def publisher(kube, sink, *targets: Target) -> WorkloadPublisher:
    return WorkloadPublisher(
        TargetsFile(targets or (target(),)),
        kube,
        sink,
        PublisherSettings(),
        clock=lambda: T0,
    )


def pod(
    name: str, uid: str, *, init: int | None = None, main: int = 0
) -> dict[str, Any]:
    status: dict[str, Any] = {
        "containerStatuses": [{"name": "broker", "restartCount": main}]
    }
    if init is not None:
        status["initContainerStatuses"] = [{"name": "litestream", "restartCount": init}]

    return {"metadata": {"name": name, "uid": uid}, "status": status}


def slices(*ready: bool | None, uid_prefix: str = "u") -> dict[str, Any]:
    endpoints = []
    for i, state in enumerate(ready):
        conditions = {} if state is None else {"ready": state}
        endpoints.append(
            {
                "addresses": [f"10.0.0.{i}"],
                "conditions": conditions,
                "targetRef": {"kind": "Pod", "uid": f"{uid_prefix}{i}"},
            }
        )

    return {"items": [{"addressType": "IPv4", "endpoints": endpoints}]}


def by_name(rows: list[dict[str, Any]], name: str) -> list[dict[str, Any]]:
    return [row for row in rows if row["name"] == name]


def attrs(row: dict[str, Any]) -> dict[str, str]:
    return {key: value["string_value"] for key, value in row["attributes"].items()}


async def test_serving_needs_every_service_ready(api, kube):
    """Serving is 1 only when a pod matched and every declared Service has a
    ready endpoint. Falsified by `any` in place of `all` over the Services
    (the second case reads 1), and by treating "no pod" as serving."""
    sink = Recording()
    p = publisher(kube, sink, target(services=("svc-a", "svc-b")))

    api.answer(PODS, {"items": [pod("b-0", "uid-1")]})
    api.answer(SLICES, slices(True))  # every Service's slices, by label
    await p.iterate()
    asked = [a.query.get("labelSelector") for a in api.asked if a.path == SLICES]
    assert asked == [
        "kubernetes.io/service-name=svc-a",
        "kubernetes.io/service-name=svc-b",
    ]
    assert [a.query for a in api.asked if a.path == PODS] == [
        {"labelSelector": "app=sortie-broker"}
    ]
    [serving] = by_name(sink.batches[-1], names.SERVING)
    assert serving["value_int"] == 1
    assert attrs(serving) == {names.TARGET: "sortie-broker", names.NAMESPACE: NS}

    # One Service with only a not-ready endpoint: not serving.
    api.answer(SLICES, slices(False), selector="kubernetes.io/service-name=svc-b")
    await p.iterate()
    [serving] = by_name(sink.batches[-1], names.SERVING)
    counts = {
        attrs(r)[names.SERVICE_NAME]: r["value_int"]
        for r in by_name(sink.batches[-1], names.ENDPOINT_COUNT)
    }
    assert serving["value_int"] == 0
    assert counts == {"svc-a": 1, "svc-b": 0}
    assert all(
        attrs(r)[names.ENDPOINT_CONDITION] == "ready"
        for r in by_name(sink.batches[-1], names.ENDPOINT_COUNT)
    )

    # Ready absent is ready (the API's own reading); a pod in two slices
    # (dual-stack) is one endpoint.
    api.routes.clear()
    api.answer(PODS, {"items": [pod("b-0", "uid-1")]})
    api.answer(
        SLICES,
        {
            "items": [
                slices(None)["items"][0],
                {**slices(True)["items"][0], "addressType": "IPv6"},
            ]
        },
    )
    await p.iterate()
    counts = [r["value_int"] for r in by_name(sink.batches[-1], names.ENDPOINT_COUNT)]
    assert counts == [1, 1]

    # No pod matched: not serving, whatever the slices say.
    api.answer(PODS, {"items": []})
    await p.iterate()
    [serving] = by_name(sink.batches[-1], names.SERVING)
    assert serving["value_int"] == 0


async def test_counts_native_sidecar_restarts(api, kube):
    """A restart counted only in `initContainerStatuses` (a native sidecar)
    is published, as semconv's cumulative, non-monotonic sum, keyed by the
    pod's uid. Falsified by reading `containerStatuses` alone."""
    sink = Recording()
    api.answer(PODS, {"items": [pod("sortie-broker-0", "uid-7", init=3, main=0)]})
    api.answer(SLICES, slices(True))
    await publisher(kube, sink).iterate()

    restarts = {
        attrs(r)[names.CONTAINER_NAME]: r
        for r in by_name(sink.batches[-1], names.RESTART_COUNT)
    }
    assert set(restarts) == {"litestream", "broker"}
    sidecar = restarts["litestream"]
    assert sidecar["value_int"] == 3
    assert (sidecar["type"], sidecar["temporality"], sidecar["is_monotonic"]) == (
        "sum",
        2,
        False,
    )
    assert attrs(sidecar) == {
        names.TARGET: "sortie-broker",
        names.POD_NAME: "sortie-broker-0",
        names.POD_UID: "uid-7",
        names.CONTAINER_NAME: "litestream",
    }
    assert sidecar["time_unix_nano"] == int(T0 * 1e9)


async def test_heartbeat_withheld_when_a_target_is_unreadable(api, kube, tls, tmp_path):
    """One target the API refuses: its rows and the heartbeat are withheld,
    the other target's rows still go out; once readable, the heartbeat
    counts both. Falsified by publishing the heartbeat when any target was
    read."""
    sink = Recording()
    other = Target("watch-drill", "drill", (("app", "drill"),), ())
    p = publisher(kube, sink, target(), other)
    api.answer(PODS, {"items": [pod("b-0", "uid-1")]})
    api.answer(SLICES, slices(True))
    api.answer("/api/v1/namespaces/drill/pods", {"kind": "Status"}, status=403)

    await p.iterate()
    rows = sink.batches[-1]
    assert by_name(rows, names.HEARTBEAT) == []
    assert {attrs(r)[names.TARGET] for r in rows} == {"sortie-broker"}

    api.answer("/api/v1/namespaces/drill/pods", {"items": [pod("d-0", "uid-d")]})
    await p.iterate()
    [beat] = by_name(sink.batches[-1], names.HEARTBEAT)
    assert beat["value_int"] == 2
    assert beat["service"] == names.PUBLISHER
    assert beat["attributes"] == {}


async def test_api_error_logs_status_not_body(api, kube, caplog):
    """A 403 whose body holds a sentinel: the log names the target and the
    status, once while it fails that way, and never the body. Falsified by
    logging the response text in `KubeApi`."""
    sink = Recording()
    api.answer(PODS, b'{"message": "BODY_SENTINEL pods is forbidden"}', status=403)
    p = publisher(kube, sink)
    with caplog.at_level(logging.WARNING):
        await p.iterate()
        await p.iterate()

    lines = [r.getMessage() for r in caplog.records]
    assert [line for line in lines if "cannot be read" in line] == [
        "target sortie-broker cannot be read (HTTP 403): none of its rows is "
        "published, and the heartbeat is withheld; logged once while it fails "
        "this way"
    ]
    assert not any("BODY_SENTINEL" in line for line in lines)
    assert sink.batches == []


async def test_nothing_buffered_while_broker_down(api, kube, broker, tmp_path, caplog):
    """Iterations while the broker is down drop their rows, logged once; the
    first one after it is back publishes only its own minute. Falsified by
    keeping a failed batch and sending it with the next."""
    await broker.start(tmp_path)
    api.answer(PODS, {"items": [pod("b-0", "uid-1")]})
    api.answer(SLICES, slices(True))
    clock = iter(float(T0 + 60 * i) for i in range(10))
    p = WorkloadPublisher(
        TargetsFile((target(),)),
        kube,
        StreamSink(broker.uri),
        PublisherSettings(),
        clock=lambda: next(clock),
    )

    await p.iterate()  # two reads of the clock: the target, then the beat
    await broker.stop()
    with caplog.at_level(logging.WARNING):
        await p.iterate()
        await p.iterate()

    drops = [r.getMessage() for r in caplog.records if "dropping" in r.getMessage()]
    assert len(drops) == 1, drops
    stream = await broker.start(tmp_path)
    await p.iterate()

    async with streamcast_client.connect(
        broker.uri, offset=streamcast_client.EARLIEST
    ) as sub:
        got = [await sub.recv() for _ in range(2 * 4)]

    heartbeats = [row for _, _, row in got if row["name"] == names.HEARTBEAT]
    assert [row["time_unix_nano"] for row in heartbeats] == [
        int((T0 + 60) * 1e9),
        int((T0 + 7 * 60) * 1e9),
    ], "only the first and the last iteration's rows are on the stream"
    assert stream.end_offset == 9


async def test_undeclared_stream_is_logged_once_and_tried_each_iteration(
    api, kube, broker, tmp_path, caplog
):
    """A stream nobody declared (4404): each iteration tries again, and the
    log says so once, by the refusal's kind. Falsified by logging every
    failure."""
    await broker.start(tmp_path)
    api.answer(PODS, {"items": []})
    tries = 0

    def counting(uri):
        nonlocal tries
        tries += 1
        return streamcast_client.publish(uri)

    sink = StreamSink(broker.uri.replace(STREAM, "undeclared"), publish=counting)
    p = WorkloadPublisher(
        TargetsFile((target(services=()),)), kube, sink, PublisherSettings()
    )
    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            await p.iterate()

    assert tries == 3
    drops = [r.getMessage() for r in caplog.records if "dropping" in r.getMessage()]
    assert len(drops) == 1 and "(StreamNotFound)" in drops[0], drops


async def test_an_iteration_is_cut_and_the_next_one_runs(caplog):
    """An API that never answers: the iteration is cut at `cut`, nothing is
    published, and the loop sleeps only what is left of the period.
    Falsified by removing the timeout (the test hangs, then fails on its
    own bound)."""
    hung = asyncio.Event()
    sink = Recording()

    class Hung:
        async def list(self, path, params):
            await hung.wait()
            return {}

    slept: list[float] = []

    async def sleep(delay: float) -> None:
        slept.append(delay)
        if len(slept) == 2:
            raise asyncio.CancelledError

    p = WorkloadPublisher(
        TargetsFile((target(),)),
        Hung(),
        sink,
        PublisherSettings(every=0.2, cut=0.05),
        sleep=sleep,
    )
    with caplog.at_level(logging.WARNING), pytest.raises(asyncio.CancelledError):
        async with asyncio.timeout(5):
            await p.run()

    assert sink.batches == []
    assert len(slept) == 2 and all(0 < delay < 0.2 for delay in slept)
    assert sum("was cut" in r.getMessage() for r in caplog.records) == 2
    assert p.healthy()


@pytest.mark.parametrize(
    ("entry", "field"),
    [
        ({"name": "t", "namespace": "ns", "pods": {}}, "pods"),
        ({"name": "t", "namespace": "NS_SENTINEL", "pods": {"a": "b"}}, "namespace"),
        ({"name": "t", "namespace": "ns", "pods": {"a": "b=SENTINEL"}}, "pods"),
        ({"name": "t", "namespace": "ns", "pods": {"a,SENTINEL": "b"}}, "pods"),
        (
            {
                "name": "t",
                "namespace": "ns",
                "pods": {"a": "b"},
                "services": ["S_SENTINEL"],
            },
            "services",
        ),
        (
            {"name": "t", "namespace": "ns", "pods": {"a": "b"}, "extra_SENTINEL": 1},
            "keys",
        ),
    ],
)
def test_targets_file_refuses_naming_the_field_not_the_value(entry, field):
    """Falsified by accepting an empty selector, which lists every pod."""
    with pytest.raises(TargetsError) as refused:
        TargetsFile.parse({"targets": [entry]})

    assert str(refused.value).startswith(f"target 't': field {field!r}")
    assert "SENTINEL" not in str(refused.value)


def test_targets_file_refuses_a_duplicate_and_loads_the_approved_shape(tmp_path):
    path = tmp_path / "targets.yaml"
    path.write_text(
        "targets:\n"
        "  - name: sortie-broker\n"
        "    namespace: sortie-system\n"
        "    pods: {app.kubernetes.io/name: streamcast, streamcast.io/broker: sortie-broker}\n"
        "    services: [sortie-broker, sortie-broker-pods]\n"
    )
    [loaded] = TargetsFile.load(path).targets
    assert (
        loaded.selector
        == "app.kubernetes.io/name=streamcast,streamcast.io/broker=sortie-broker"
    )
    assert loaded.services == ("sortie-broker", "sortie-broker-pods")

    one = {"name": "t", "namespace": "ns", "pods": {"a": "b"}}
    with pytest.raises(TargetsError, match="another target has this name"):
        TargetsFile.parse({"targets": [one, one]})
