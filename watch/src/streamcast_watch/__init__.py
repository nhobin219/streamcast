"""Alert on rules over streamcast streams, from a bounded cache in memory.

A real-time subscriber: each `Follower` replays a bounded window of a stream
and follows it live into a `Window`, and the `Alerter` evaluates every `Rule`
against those windows and sends one notice per state change through a
`Notifier`. The stream is the only store; nothing here is written to disk.
"""

from importlib.metadata import PackageNotFoundError, version

from streamcast_watch.alerter import Alerter
from streamcast_watch.config import (
    RulesError,
    RulesFile,
    Settings,
    build_rules,
    build_windows,
    metric_names,
)
from streamcast_watch.follow import Follower
from streamcast_watch.liveness import Liveness, NoLiveness
from streamcast_watch.notify import LogNotifier, Notice, Notifier, NotifyFailed
from streamcast_watch.otel import METRICS_SCHEMA
from streamcast_watch.rules import (
    KINDS,
    Finding,
    Match,
    Rule,
    Stale,
    Threshold,
    register,
)
from streamcast_watch.window import Point, Series, Window

try:
    __version__ = version("streamcast-watch")
except PackageNotFoundError:  # a source tree that was never installed
    __version__ = "0.0.0"

__all__ = [
    "Alerter",
    "Finding",
    "Follower",
    "KINDS",
    "Liveness",
    "LogNotifier",
    "METRICS_SCHEMA",
    "Match",
    "NoLiveness",
    "Notice",
    "Notifier",
    "NotifyFailed",
    "Point",
    "Rule",
    "RulesError",
    "RulesFile",
    "Series",
    "Settings",
    "Stale",
    "Threshold",
    "Window",
    "build_rules",
    "build_windows",
    "metric_names",
    "register",
    "__version__",
]
