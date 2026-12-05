"""The metric names the watch writes, and the attributes it keys them by.

One home for each: the publisher writes these, a rules file names them, and
`config` refuses a rule whose metric is not here, so a typo in a rules file
fails at start rather than leaving a rule that can never see a row. The
`k8s.*` names are OpenTelemetry's Kubernetes semantic conventions, which are
"Development" stability; if they move, they move here.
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
"""Gauge: published only when the publisher read every target."""

ANNOUNCED: Final = "watch.alert.announced"
"""Gauge 0/1: the alerter's last delivered notice for a rule."""

WRITTEN: Final = frozenset(
    {SERVING, ENDPOINT_COUNT, RESTART_COUNT, HEARTBEAT, ANNOUNCED}
)
"""Every metric name the watch writes: what a rule may match on."""

# -- attributes ---------------------------------------------------------------------

TARGET: Final = "watch.target"
RULE: Final = "watch.rule"
NAMESPACE: Final = "k8s.namespace.name"
SERVICE_NAME: Final = "k8s.service.name"
ENDPOINT_CONDITION: Final = "k8s.service.endpoint.condition"
POD_NAME: Final = "k8s.pod.name"
POD_UID: Final = "k8s.pod.uid"
CONTAINER_NAME: Final = "k8s.container.name"

# -- the services that write them ---------------------------------------------------

PUBLISHER: Final = "streamcast-watch-publisher"
"""The `service` column of the publisher's rows, heartbeat included."""

ALERTER: Final = "streamcast-watch-alerter"
"""The `service` column of the alerter's own rows."""
