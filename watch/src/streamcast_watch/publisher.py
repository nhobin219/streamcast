"""`WorkloadPublisher`: workload and broker stats sources, as OTel metric rows.

    targets:
      - name: sortie-broker
        namespace: sortie-system
        pods: {app.kubernetes.io/name: streamcast, streamcast.io/broker: sortie-broker}
        services: [sortie-broker, sortie-broker-pods]

Every `every` (60 s) it lists each target's pods by its label selector and
each declared Service's EndpointSlices by `kubernetes.io/service-name`, and
publishes one batch to the metrics stream (`names`):

* `watch.target.serving` (gauge, `watch.target`, `k8s.namespace.name`): 1 when
  at least one pod matched and every declared Service has at least one
  endpoint whose `conditions.ready` holds, else 0;
* `k8s.service.endpoint.count` (gauge, semconv, `watch.target`,
  `k8s.service.name`, `k8s.service.endpoint.condition=ready`): those ready
  endpoints;
* `k8s.container.restart.count` (sum, cumulative, not monotonic, semconv's
  UpDownCounter; `watch.target`, `k8s.pod.name`, `k8s.pod.uid`,
  `k8s.container.name`): each container's `restartCount`, from
  `initContainerStatuses` (native sidecars restart there) and
  `containerStatuses`;
* `watch.heartbeat` (gauge, `service` = `streamcast-watch-publisher`): the
  number of workload targets and stats sources read, **only when all were read**. A heartbeat
  says the publisher is alive, sees every target, and the broker took its
  batch; one target it cannot read (an RBAC 403, a missing namespace) stops
  it, and the stale rule says the watch is blind.

Optional `stats: [{name, url}]` sources are read through `BrokerStats` once per
iteration. Retention ages and filesystem use become rows through reusable signal
classes. Each source validates whole before contributing; a failed stats read also
withholds the heartbeat. The watch retains no age or boot-clock history.

A Service's ready endpoints are counted once each across its slices (by the
pod they point at, else by their addresses), so a dual-stack Service's two
slices do not count one pod twice. `conditions.ready` absent is ready, as the
EndpointSlice API defines it.

**A target is read whole or not at all.** If any of its requests fails, none
of its rows is published: a serving gauge built from half the reads would
say something the API did not.

**Nothing is buffered.** A batch the broker does not take is dropped and the
drop logged once per outage, by kind; the next iteration reads the API
afresh (`sink`). A stream nobody declared (4404) is logged the same way and
tried again every iteration.

**Iterations never overlap.** Each is cut at `cut` (45 s), and the next starts
`every` after the previous started, or at once if that has passed. A slow API
delays an iteration; it never starts a second.

**No row content reaches a log line.** A failure is a target's name (checked
against Kubernetes' name grammar at load), an HTTP status or a failure's
kind.
"""

from __future__ import annotations

import asyncio
import logging
import math
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Protocol

import yaml

from streamcast_watch import brokerstats, names, otel
from streamcast_watch.kube import KubeError
from streamcast_watch.sink import SendFailed

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

    from streamcast_watch.sink import Sink

log = logging.getLogger(__name__)

# -- the targets file ---------------------------------------------------------------

_LABEL_NAME: Final = r"[A-Za-z0-9](?:[-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?"
_DNS_LABEL: Final = re.compile(r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?")
"""RFC 1123 label: a namespace, and a target's name."""

_SERVICE: Final = re.compile(r"[a-z](?:[-a-z0-9]{0,61}[a-z0-9])?")
"""RFC 1035 label: a Service's name."""

_LABEL_KEY: Final = re.compile(
    rf"(?:[a-z0-9](?:[-a-z0-9]*[a-z0-9])?(?:\.[a-z0-9](?:[-a-z0-9]*[a-z0-9])?)*/)?"
    rf"{_LABEL_NAME}"
)
_LABEL_VALUE: Final = re.compile(rf"(?:{_LABEL_NAME})?")
_PREFIX_MAX: Final = 253

_KEYS: Final = frozenset({"name", "namespace", "pods", "services"})


class TargetsError(ValueError):
    """A targets file that cannot be used, naming the target and field."""


class _Invalid(ValueError):
    def __init__(self, field: str, why: str) -> None:
        self.field = field
        self.why = why
        super().__init__(f"{field}: {why}")


@dataclass(frozen=True, slots=True)
class Target:
    """One workload: its pods by label equality, and the Services in front."""

    name: str
    namespace: str
    pods: tuple[tuple[str, str], ...]
    services: tuple[str, ...]

    @property
    def selector(self) -> str:
        """The pods' `labelSelector`: every pair is a label key and value
        by Kubernetes' own grammar, so neither holds `,` or `=`."""
        return ",".join(f"{key}={value}" for key, value in self.pods)


@dataclass(frozen=True, slots=True)
class StatsTarget:
    name: str
    url: str


@dataclass(frozen=True, slots=True)
class TargetsFile:
    """The publisher's targets, checked whole at load.

    Everything a targets file can get wrong is refused, naming the target and
    the field and never the value: a key the file does not read, a name,
    namespace or Service that is not a Kubernetes name, a label key or value
    that is not one, an empty `pods:` (it would select every pod in the
    namespace), and a duplicate target name.
    """

    targets: tuple[Target, ...]
    stats: tuple[StatsTarget, ...] = ()

    @classmethod
    def load(cls, path: Path | str) -> TargetsFile:
        try:
            data = yaml.safe_load(Path(path).read_text())
        except yaml.YAMLError as exc:
            mark = getattr(exc, "problem_mark", None)
            where = f" at line {mark.line + 1}" if mark is not None else ""
            msg = f"{path}: not valid YAML{where}"
            raise TargetsError(msg) from None

        try:
            return cls.parse(data)
        except TargetsError as exc:
            msg = f"{path}: {exc}"
            raise TargetsError(msg) from None

    @classmethod
    def parse(cls, data: object) -> TargetsFile:
        if (
            not isinstance(data, dict)
            or "targets" not in data
            or set(data) - {"targets", "stats"}
        ):
            msg = "a targets file is a mapping with targets: and optional stats:"
            raise TargetsError(msg)

        entries = data["targets"]
        if not isinstance(entries, list) or not entries:
            msg = "targets: is a list of at least one target"
            raise TargetsError(msg)

        targets = []
        seen: set[str] = set()
        for index, entry in enumerate(entries, 1):
            label = (
                f"target {entry['name']!r}"
                if isinstance(entry, dict)
                and isinstance(entry.get("name"), str)
                and _DNS_LABEL.fullmatch(entry["name"])
                else f"target #{index}"
            )
            try:
                target = _target(entry)
            except _Invalid as exc:
                msg = f"{label}: field {exc.field!r}: {exc.why}"
                raise TargetsError(msg) from None

            if target.name in seen:
                msg = f"{label}: field 'name': another target has this name"
                raise TargetsError(msg)

            seen.add(target.name)
            targets.append(target)

        stats = data.get("stats", [])
        if not isinstance(stats, list):
            raise TargetsError("field 'stats': is a list")

        sources = []
        seen = set()
        for index, entry in enumerate(stats, 1):
            prefix = f"stats #{index}: field"
            if not isinstance(entry, dict) or set(entry) != {"name", "url"}:
                raise TargetsError(f"{prefix} 'stats': requires name and url")

            name = entry["name"]
            if (
                not isinstance(name, str)
                or not _DNS_LABEL.fullmatch(name)
                or name in seen
            ):
                raise TargetsError(
                    f"{prefix} 'name': requires a distinct RFC 1123 label"
                )

            if not brokerstats.valid_url(entry["url"]):
                raise TargetsError(
                    f"{prefix} 'url': requires http(s) without credentials, query or fragment"
                )

            seen.add(name)
            sources.append(StatsTarget(name, entry["url"]))

        return cls(tuple(targets), tuple(sources))


def _target(raw: object) -> Target:
    if not isinstance(raw, dict):
        raise _Invalid("target", "is not a mapping")

    if set(raw) - _KEYS:
        raise _Invalid(
            "keys", f"has a key a target does not read; it reads {sorted(_KEYS)}"
        )

    name = raw.get("name")
    if not isinstance(name, str) or not _DNS_LABEL.fullmatch(name):
        raise _Invalid("name", "is not a Kubernetes name (RFC 1123 label)")

    namespace = raw.get("namespace")
    if not isinstance(namespace, str) or not _DNS_LABEL.fullmatch(namespace):
        raise _Invalid("namespace", "is not a Kubernetes namespace (RFC 1123 label)")

    pods = raw.get("pods")
    if not isinstance(pods, dict) or not pods:
        raise _Invalid(
            "pods", "is required, as a mapping of at least one label to its value"
        )

    for key, value in pods.items():
        if not _label_key(key):
            raise _Invalid("pods", "a key is not a Kubernetes label key")

        if not isinstance(value, str) or not _LABEL_VALUE.fullmatch(value):
            raise _Invalid("pods", "a value is not a Kubernetes label value")

    services = raw.get("services", [])
    if not isinstance(services, list) or len(set(map(str, services))) != len(services):
        raise _Invalid("services", "is a list of distinct Service names")

    for service in services:
        if not isinstance(service, str) or not _SERVICE.fullmatch(service):
            raise _Invalid(
                "services", "an entry is not a Service name (RFC 1035 label)"
            )

    return Target(
        name=name,
        namespace=namespace,
        pods=tuple(sorted(pods.items())),
        services=tuple(services),
    )


def _label_key(key: object) -> bool:
    if not isinstance(key, str) or not _LABEL_KEY.fullmatch(key):
        return False

    prefix, _, _ = key.rpartition("/")
    return len(prefix) <= _PREFIX_MAX


# -- settings ------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PublisherSettings:
    """The publisher's cadence. Literal defaults, checked here once."""

    every: float = 60.0
    """Seconds from one iteration's start to the next's."""

    cut: float = 45.0
    """Seconds an iteration may take before it is cut, publishing nothing."""

    healthy_within: float = 150.0
    """`/healthz` answers 200 while an iteration finished within this many
    seconds: two periods and a half, so one cut iteration is not a restart."""

    def __post_init__(self) -> None:
        for field in ("every", "cut", "healthy_within"):
            value = getattr(self, field)
            if not math.isfinite(value) or value <= 0:
                msg = f"{field} must be a finite number above zero"
                raise ValueError(msg)

        if self.cut >= self.every:
            msg = "cut must be below every, so iterations never overlap"
            raise ValueError(msg)


# -- reading and publishing ----------------------------------------------------------


class Kube(Protocol):
    """What the publisher needs of the API (`kube.KubeApi`)."""

    async def list(self, path: str, params: Mapping[str, str]) -> dict[str, Any]: ...


class StatsReader(Protocol):
    async def read(self, url: str) -> dict[str, Any]: ...


class _Shape(ValueError):
    """A list object without the fields the publisher reads."""


class WorkloadPublisher:
    def __init__(
        self,
        targets: TargetsFile,
        kube: Kube,
        sink: Sink,
        settings: PublisherSettings,
        *,
        stats: StatsReader | None = None,
        clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if targets.stats and stats is None:
            raise ValueError("stats sources require a reader")

        self.targets = targets.targets
        self.stats = targets.stats
        self._stats = stats
        self._kube = kube
        self._sink = sink
        self._settings = settings
        self._clock = clock
        self._monotonic = monotonic
        self._sleep = sleep
        self.last_iteration: float | None = None
        """When an iteration last finished or was cut, or the loop started,
        by `monotonic`; None before `run`."""

        self._unreadable: dict[tuple[str, str], str] = {}
        """Each target that failed last time, and how: logged on a change."""

        self._dropping: str | None = None
        """How the last batch failed, if it did: logged on a change."""

    def healthy(self) -> bool:
        """Whether the loop finished an iteration recently (`/healthz`)."""
        return (
            self.last_iteration is not None
            and self._monotonic() - self.last_iteration <= self._settings.healthy_within
        )

    async def run(self) -> None:
        """Iterate every `every`, each cut at `cut`, until cancelled."""
        # The loop's start counts as an iteration for `healthy`, so a probe
        # during the first one does not restart a publisher that is working.
        self.last_iteration = self._monotonic()
        while True:
            started = self._monotonic()
            try:
                async with asyncio.timeout(self._settings.cut):
                    await self.iterate()
            except TimeoutError:
                log.warning(
                    "an iteration took longer than %gs and was cut; nothing "
                    "was published",
                    self._settings.cut,
                )

            self.last_iteration = self._monotonic()
            await self._sleep(
                max(0.0, self._settings.every - (self._monotonic() - started))
            )

    async def iterate(self) -> None:
        """Read every target, then publish one batch: the rows of each target
        read whole, and the heartbeat if every one was."""
        rows: list[dict[str, Any]] = []
        read = 0
        for target in self.targets:
            try:
                rows.extend(await self._observe(target))
            except KubeError as exc:
                self._failed(target, str(exc))
                continue

            self._read(target)
            read += 1

        for source in self.stats:
            try:
                assert self._stats is not None
                data = await self._stats.read(source.url)
                observed = brokerstats.rows(data, source.name, self._clock())
            except (brokerstats.StatsError, TimeoutError) as exc:
                why = type(exc).__name__ if isinstance(exc, TimeoutError) else str(exc)
                self._failed(source, why)
                continue

            rows.extend(observed)
            self._read(source)
            read += 1

        if read == len(self.targets) + len(self.stats):
            rows.append(
                otel.point(
                    names.HEARTBEAT, read, at=self._clock(), service=names.PUBLISHER
                )
            )

        if not rows:
            return

        try:
            await self._sink.send(rows)
        except SendFailed as exc:
            if self._dropping != str(exc):
                log.warning(
                    "the broker did not take this minute's rows (%s); dropping "
                    "them and trying again next iteration; logged once while "
                    "it fails this way",
                    exc,
                )

            self._dropping = str(exc)
            return

        if self._dropping is not None:
            log.warning("the broker takes the rows again")

        self._dropping = None

    # -- one target ----------------------------------------------------------------

    async def _observe(self, target: Target) -> list[dict[str, Any]]:
        pods = await self._kube.list(
            f"/api/v1/namespaces/{target.namespace}/pods",
            {"labelSelector": target.selector},
        )
        slices = {
            service: await self._kube.list(
                f"/apis/discovery.k8s.io/v1/namespaces/{target.namespace}"
                "/endpointslices",
                {"labelSelector": f"kubernetes.io/service-name={service}"},
            )
            for service in target.services
        }
        at = self._clock()
        try:
            return _rows(target, pods, slices, at)
        except (_Shape, KeyError, TypeError, AttributeError):
            failure = "a list of an unexpected shape"

        raise KubeError(failure)

    def _failed(self, target: Target | StatsTarget, why: str) -> None:
        if self._unreadable.get((type(target).__name__, target.name)) != why:
            log.warning(
                "target %s cannot be read (%s): none of its rows is published, "
                "and the heartbeat is withheld; logged once while it fails "
                "this way",
                target.name,
                why,
            )

        self._unreadable[(type(target).__name__, target.name)] = why

    def _read(self, target: Target | StatsTarget) -> None:
        if self._unreadable.pop((type(target).__name__, target.name), None) is not None:
            log.warning("target %s is readable again", target.name)


def _items(listed: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    items = listed.get("items")
    if items is None:
        return []

    if not isinstance(items, list) or not all(isinstance(i, dict) for i in items):
        raise _Shape

    return items


def _text(value: object) -> str:
    if not isinstance(value, str):
        raise _Shape

    return value


def _ready(slices: Mapping[str, Any]) -> int:
    """Ready endpoints across a Service's slices, each counted once."""
    ready: set[tuple[object, ...]] = set()
    for item in _items(slices):
        for endpoint in item.get("endpoints") or []:
            conditions = endpoint.get("conditions") or {}
            if conditions.get("ready") is False:
                continue

            ref = endpoint.get("targetRef") or {}
            uid = ref.get("uid")
            ready.add(
                ("pod", uid)
                if isinstance(uid, str)
                else ("addresses", tuple(map(str, endpoint.get("addresses") or ())))
            )

    return len(ready)


def _rows(
    target: Target,
    pods: Mapping[str, Any],
    slices: Mapping[str, Mapping[str, Any]],
    at: float,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    ready = {service: _ready(listed) for service, listed in slices.items()}
    matched = _items(pods)
    serving = int(bool(matched) and all(ready.values()))
    rows.append(
        otel.point(
            names.SERVING,
            serving,
            at=at,
            service=names.PUBLISHER,
            attributes={names.TARGET: target.name, names.NAMESPACE: target.namespace},
        )
    )
    for service, count in ready.items():
        rows.append(
            otel.point(
                names.ENDPOINT_COUNT,
                count,
                at=at,
                service=names.PUBLISHER,
                attributes={
                    names.TARGET: target.name,
                    names.SERVICE_NAME: service,
                    names.ENDPOINT_CONDITION: "ready",
                },
            )
        )

    for pod in matched:
        metadata = pod["metadata"]
        pod_name = _text(metadata["name"])
        pod_uid = _text(metadata["uid"])
        status = pod.get("status") or {}
        for key in ("initContainerStatuses", "containerStatuses"):
            for container in status.get(key) or []:
                restarts = container.get("restartCount", 0)
                if isinstance(restarts, bool) or not isinstance(restarts, int):
                    raise _Shape

                rows.append(
                    otel.point(
                        names.RESTART_COUNT,
                        restarts,
                        at=at,
                        service=names.PUBLISHER,
                        kind="sum",
                        temporality=2,
                        is_monotonic=False,
                        attributes={
                            names.TARGET: target.name,
                            names.POD_NAME: pod_name,
                            names.POD_UID: pod_uid,
                            names.CONTAINER_NAME: _text(container["name"]),
                        },
                    )
                )

    return rows
