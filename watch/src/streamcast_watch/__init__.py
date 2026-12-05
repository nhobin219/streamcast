"""Alert on rules over streamcast streams, from a bounded cache in memory.

A real-time subscriber: each `Follower` replays a bounded window of a stream
and follows it live into a `Window`, which keeps each rule's own reduction of
the rows it matches (`Newest`, `Buckets`) and what delivery covers
(`Coverage`). The `Alerter` evaluates every `Rule` against those windows —
BREACH, OK or UNKNOWN — and sends one notice per state change through a
`Notifier`, recording what it delivered on the stream (`StreamAnnouncer`).
The stream is the only store; nothing here is written to disk.

The `WorkloadPublisher` is the other process: it reads the Kubernetes API
(`KubeApi`, GET only) for each target in a `TargetsFile` and publishes OTel
metric rows through a `Sink`. The AWS notifier and liveness are
`streamcast_watch.aws`, behind the `aws` extra, and are not imported here.
"""

from importlib.metadata import PackageNotFoundError, version

from streamcast_watch.alerter import Alerter
from streamcast_watch.announce import Announced, Announcements, StreamAnnouncer
from streamcast_watch.config import (
    RulesError,
    RulesFile,
    Settings,
    build_rules,
    build_windows,
    metric_names,
)
from streamcast_watch.follow import Follower
from streamcast_watch.kube import KubeApi, KubeError
from streamcast_watch.liveness import Liveness, NoLiveness
from streamcast_watch.notify import LogNotifier, Notice, Notifier, NotifyFailed
from streamcast_watch.otel import METRICS_SCHEMA
from streamcast_watch.publisher import (
    PublisherSettings,
    Target,
    TargetsError,
    TargetsFile,
    WorkloadPublisher,
)
from streamcast_watch.rules import (
    KINDS,
    Finding,
    Match,
    Rule,
    Stale,
    Threshold,
    Verdict,
    register,
)
from streamcast_watch.sink import SendFailed, Sink, StreamSink
from streamcast_watch.window import (
    Buckets,
    Coverage,
    Evidence,
    Newest,
    Point,
    Series,
    Watched,
    Window,
)

try:
    __version__ = version("streamcast-watch")
except PackageNotFoundError:  # a source tree that was never installed
    __version__ = "0.0.0"

__all__ = [
    "Alerter",
    "Announced",
    "Announcements",
    "Buckets",
    "Coverage",
    "Evidence",
    "Finding",
    "Follower",
    "KINDS",
    "KubeApi",
    "KubeError",
    "Liveness",
    "LogNotifier",
    "METRICS_SCHEMA",
    "Match",
    "Newest",
    "NoLiveness",
    "Notice",
    "Notifier",
    "NotifyFailed",
    "Point",
    "PublisherSettings",
    "Rule",
    "RulesError",
    "RulesFile",
    "SendFailed",
    "Series",
    "Settings",
    "Sink",
    "Stale",
    "StreamAnnouncer",
    "StreamSink",
    "Target",
    "TargetsError",
    "TargetsFile",
    "Threshold",
    "Verdict",
    "Watched",
    "Window",
    "WorkloadPublisher",
    "build_rules",
    "build_windows",
    "metric_names",
    "register",
    "__version__",
]
