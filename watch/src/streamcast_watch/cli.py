"""`streamcast-watch`: the alerter, and the spec of the stream it reads.

    streamcast-watch alert --rules rules.yaml --broker ws://broker:8765 --notifier log
    streamcast-watch spec --stream sortie-metrics

`alert` loads and checks the rules file and builds its rules first, and exits
2 naming the rule and field if it cannot (a threshold whose ring needs more
than `Settings.max_buckets` included), before it connects to anything. It then
follows each stream the rules name at `<broker>/<stream>` and evaluates the
rules until SIGTERM or Ctrl-C.

`spec` prints `{"<stream>": {"name": ..., "schema": ...}}` with the OTel
metrics schema from its one home (`streamcast_watch.otel`), the body a
broker's control API declares a stream with.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import signal
import sys
import time
from typing import TYPE_CHECKING

from streamcast_watch import otel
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
from streamcast_watch.liveness import NoLiveness
from streamcast_watch.notify import LogNotifier

if TYPE_CHECKING:
    from collections.abc import Sequence

    from streamcast_watch.rules import Rule

NOTIFIERS = ("log",)
"""The notifiers this build has. Delivery to a person (SNS) is the `aws`
module's, behind its extra."""


def parser() -> argparse.ArgumentParser:
    top = argparse.ArgumentParser(
        prog="streamcast-watch", description="Alert on rules over streamcast streams."
    )
    commands = top.add_subparsers(dest="command", required=True)

    alert = commands.add_parser(
        "alert", help="follow the streams and evaluate the rules"
    )
    alert.add_argument("--rules", required=True, help="the rules file (YAML)")
    alert.add_argument(
        "--broker",
        required=True,
        help="the broker, ws://host:port; streams are under it",
    )
    alert.add_argument("--notifier", choices=NOTIFIERS, default="log")

    spec = commands.add_parser("spec", help="print the metrics stream's declaration")
    spec.add_argument("--stream", required=True)
    return top


def spec(stream: str) -> str:
    return json.dumps(
        {stream: {"name": stream, "schema": otel.METRICS_SCHEMA}}, indent=2
    )


async def alert(rules: list[Rule], broker: str, settings: Settings) -> None:
    started = time.time()
    windows = build_windows(rules, settings, started)
    followers = {
        stream: Follower(
            f"{broker.rstrip('/')}/{stream}",
            window,
            metric_names(rules, stream),
            settings,
        )
        for stream, window in windows.items()
    }
    alerter = Alerter(rules, windows, followers, LogNotifier(), NoLiveness(), settings)
    logging.getLogger(__name__).info(
        "watching %d rule(s) on %s", len(rules), ", ".join(sorted(followers))
    )
    async with asyncio.TaskGroup() as tasks:
        for follower in followers.values():
            tasks.create_task(follower.run())

        tasks.create_task(alerter.run())


def main(argv: Sequence[str] | None = None) -> int:
    args = parser().parse_args(argv)
    if args.command == "spec":
        print(spec(args.stream))
        return 0

    if not args.broker.startswith(("ws://", "wss://")):
        print("--broker is not a ws:// or wss:// URI", file=sys.stderr)
        return 2

    settings = Settings()
    try:
        rules = build_rules(RulesFile.load(args.rules), settings)
    except (RulesError, OSError) as exc:
        print(f"streamcast-watch: {exc}", file=sys.stderr)
        return 2

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        asyncio.run(alert(rules, args.broker, settings))
    except KeyboardInterrupt:
        return 0

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
