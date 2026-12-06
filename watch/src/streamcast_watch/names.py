"""The metric names this package publishes, and the attributes it keys them by.

One home for each: the publisher and the alerter write these, and a rules
file or a deployment's own checks can name them from here. **This is not an
allow-list for rules**: a rule may match any metric that fits OpenTelemetry's
instrument name syntax (`otel.METRIC_NAME`), so a service that publishes its
own metrics needs rule entries only. The `k8s.*` names are OpenTelemetry's
Kubernetes semantic conventions, which are "Development" stability; if they
move, they move here.
"""

from __future__ import annotations

from typing import Final

SERVING: Final = "watch.target.serving"
"""Gauge: 1 when a target's pods matched and every declared Service has a
ready endpoint, else 0."""

ENDPOINT_COUNT: Final = "k8s.service.endpoint.count"
"""Gauge (semconv, opt-in): a Service's endpoints with `conditions.ready`."""

RESTART_COUNT: Final = "k8s.container.restart.count"
"""Sum, cumulative, not monotonic (semconv): a container's `restartCount`."""

HEARTBEAT: Final = "watch.heartbeat"
"""Gauge: published only when the publisher read every workload target and stats source."""

ANNOUNCED: Final = "watch.alert.announced"
"""Gauge 0/1: the alerter's last delivered notice for a rule."""

RETENTION_AGE: Final = "streamcast.retention.age"
"""Gauge, double, seconds: source-computed age since retention success or open."""
FILESYSTEM_USAGE: Final = "system.filesystem.usage"
"""Sum, cumulative, not monotonic, integer bytes: used filesystem space."""
FILESYSTEM_LIMIT: Final = "system.filesystem.limit"
"""Sum, cumulative, not monotonic, integer bytes: filesystem capacity."""
FILESYSTEM_UTILIZATION: Final = "system.filesystem.utilization"
"""Gauge, double, fraction: used / (used + available), excluding reserved blocks."""

# -- attributes ---------------------------------------------------------------------

STREAM: Final = "streamcast.stream"
STORAGE_PROFILE: Final = "streamcast.storage.profile"
FILESYSTEM_STATE: Final = "system.filesystem.state"

TARGET: Final = "watch.target"
RULE: Final = "watch.rule"
NAMESPACE: Final = "k8s.namespace.name"
SERVICE_NAME: Final = "k8s.service.name"
ENDPOINT_CONDITION: Final = "k8s.service.endpoint.condition"
POD_NAME: Final = "k8s.pod.name"
POD_UID: Final = "k8s.pod.uid"
CONTAINER_NAME: Final = "k8s.container.name"

IDENTITY: Final = frozenset(
    {
        TARGET,
        STREAM,
        STORAGE_PROFILE,
        RULE,
        NAMESPACE,
        SERVICE_NAME,
        ENDPOINT_CONDITION,
        POD_NAME,
        POD_UID,
        CONTAINER_NAME,
    }
)
"""The attributes a notice or a log line may print for a series: the ones that
say which target, stream, storage profile, Service, pod or container a number belongs to. A series keeps every
attribute it was published with, to tell series apart; any other attribute
belongs to the service that published it and is not this package's to repeat,
so a notice never holds one."""

# -- the services that write them ---------------------------------------------------

PUBLISHER: Final = "streamcast-watch-publisher"
"""The `service` column of the publisher's rows, heartbeat included."""

ALERTER: Final = "streamcast-watch-alerter"
"""The `service` column of the alerter's own rows."""
