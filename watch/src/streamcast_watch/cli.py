"""`streamcast-watch`: the alerter, the Kubernetes publisher, and their tools.

    streamcast-watch alert --rules rules.yaml --broker ws://broker:8765 \\
        [--notifier log|sns] [--topic-arn ARN] [--liveness none|cloudwatch]
    streamcast-watch publish --targets targets.yaml --broker ws://broker:8765 \\
        --stream sortie-metrics
    streamcast-watch notify-test [--notifier log|sns] [--topic-arn ARN]
    streamcast-watch spec --stream sortie-metrics

`alert` loads and checks the rules file, builds its rules and its notifier
and liveness first, and exits 2 naming what is wrong if it cannot, before it
connects to anything. It then follows each stream the rules name at
`<broker>/<stream>`, evaluates the rules, records what it announced on the
stream (`announce`), and serves `/healthz`, until SIGTERM or Ctrl-C.

`publish` loads the targets file and the pod's service account the same way,
then publishes what Kubernetes says of each target to `<broker>/<stream>`
every minute (`publisher`), and serves `/healthz`.

`notify-test` sends one `[TEST]` notice through the notifier the options name,
and exits 0 when it was delivered: the first proof that the role, the topic
and the subscription work.

`--notifier`, `--topic-arn` and `--liveness` default to `STREAMCAST_WATCH_NOTIFIER`,
`STREAMCAST_WATCH_TOPIC_ARN` and `STREAMCAST_WATCH_LIVENESS`, so a pod that sets
them runs `notify-test` through `kubectl exec` with no arguments, on the same
path its alerter uses.

**No error repeats a refused value.** A rules or targets file is refused
naming the entry and the field; a bad `--broker`, `--stream`, `--topic-arn`,
`--notifier`, `--liveness` or `--health-port` with a fixed sentence (each
`type=` is a parser of this module's, never argparse's `int`, whose message
quotes the value); and argparse's own messages, which quote what they
refuse, are replaced (`_Parser`).

`spec` prints `{"<stream>": {"name": ..., "schema": ...}}` with the OTel
metrics schema from its one home (`streamcast_watch.otel`), the body a
broker's control API declares a stream with.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import re
import signal
import sys
import time
from typing import TYPE_CHECKING, Final, NoReturn

from streamcast_watch import aws, health, names, otel
from streamcast_watch.alerter import Alerter
from streamcast_watch.announce import StreamAnnouncer
from streamcast_watch.brokerstats import BrokerStats, StatsSettings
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
from streamcast_watch.liveness import NoLiveness
from streamcast_watch.notify import LogNotifier, Notice, NotifyFailed
from streamcast_watch.publisher import (
    PublisherSettings,
    TargetsError,
    TargetsFile,
    WorkloadPublisher,
)
from streamcast_watch.rules import stamp
from streamcast_watch.sink import StreamSink

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine, Mapping, Sequence
    from typing import Any

    from streamcast_watch.liveness import Liveness
    from streamcast_watch.notify import Notifier
    from streamcast_watch.rules import Rule

NOTIFIERS: Final = ("log", "sns")
"""`log` writes notices to the log; `sns` publishes them to an SNS topic
(`aws.SnsNotifier`, the `aws` extra)."""

LIVENESS: Final = ("none", "cloudwatch")
"""`cloudwatch` beats to CloudWatch (`aws.CloudWatchLiveness`, the `aws` extra)."""

HEALTH_PORT: Final = 8080
"""Where `/healthz` listens by default; 0 serves none."""

ENV_NOTIFIER: Final = "STREAMCAST_WATCH_NOTIFIER"
ENV_TOPIC_ARN: Final = "STREAMCAST_WATCH_TOPIC_ARN"
ENV_LIVENESS: Final = "STREAMCAST_WATCH_LIVENESS"

_STREAM: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")

log = logging.getLogger(__name__)


class _Parser(argparse.ArgumentParser):
    """argparse, with its error messages kept from repeating what was refused.

    argparse writes `invalid choice: 'X'` and `unrecognized arguments: X`,
    quoting argv. Those two are replaced by sentences that name the option
    and not the value; every other message argparse writes names options
    only (a missing argument, an option without its value).
    """

    def error(self, message: str) -> NoReturn:
        if message.startswith("unrecognized arguments"):
            message = "unrecognized arguments; see --help"
        elif ": invalid choice" in message:
            message = (
                message.split(": invalid choice", 1)[0]
                + ": not one of its choices; see --help"
            )

        self.print_usage(sys.stderr)
        self.exit(2, f"{self.prog}: error: {message}\n")


def _one_of(choices: Sequence[str]) -> Callable[[str], str]:
    def check(value: str) -> str:
        if value not in choices:
            # argparse adds the option's name; the value is not repeated.
            msg = f"is not one of {', '.join(choices)}"
            raise argparse.ArgumentTypeError(msg)

        return value

    return check


_PORT: Final = re.compile(r"[0-9]{1,5}")


def _port(value: str) -> int:
    """A TCP port, 0 to 65535, refused with a fixed sentence: argparse's own
    `type=int` message quotes the value."""
    if _PORT.fullmatch(value) is None or int(value) > 65535:
        # argparse adds the option's name; the value is not repeated.
        msg = "is not a port, 0 to 65535"
        raise argparse.ArgumentTypeError(msg)

    return int(value)


def parser(environ: Mapping[str, str] = os.environ) -> argparse.ArgumentParser:
    top = _Parser(
        prog="streamcast-watch", description="Alert on rules over streamcast streams."
    )
    commands = top.add_subparsers(dest="command", required=True, parser_class=_Parser)

    def delivery(command: argparse.ArgumentParser) -> None:
        command.add_argument(
            "--notifier",
            type=_one_of(NOTIFIERS),
            default=environ.get(ENV_NOTIFIER, "log"),
            help=f"one of {', '.join(NOTIFIERS)} (default: ${ENV_NOTIFIER}, else log)",
        )
        command.add_argument(
            "--topic-arn",
            default=environ.get(ENV_TOPIC_ARN),
            help=f"the SNS topic for --notifier sns (default: ${ENV_TOPIC_ARN})",
        )

    alert = commands.add_parser(
        "alert", help="follow the streams and evaluate the rules"
    )
    alert.add_argument("--rules", required=True, help="the rules file (YAML)")
    alert.add_argument(
        "--broker",
        required=True,
        help="the broker, ws://host:port; streams are under it",
    )
    delivery(alert)
    alert.add_argument(
        "--liveness",
        type=_one_of(LIVENESS),
        default=environ.get(ENV_LIVENESS, "none"),
        help=f"one of {', '.join(LIVENESS)} (default: ${ENV_LIVENESS}, else none)",
    )
    alert.add_argument(
        "--health-port",
        type=_port,
        default=HEALTH_PORT,
        help=f"where /healthz listens, 0 for nowhere (default: {HEALTH_PORT})",
    )

    publish = commands.add_parser(
        "publish", help="publish what Kubernetes says of each target"
    )
    publish.add_argument("--targets", required=True, help="the targets file (YAML)")
    publish.add_argument("--broker", required=True, help="the broker, ws://host:port")
    publish.add_argument("--stream", required=True, help="the metrics stream")
    publish.add_argument(
        "--health-port",
        type=_port,
        default=HEALTH_PORT,
        help=f"where /healthz listens, 0 for nowhere (default: {HEALTH_PORT})",
    )

    test = commands.add_parser(
        "notify-test", help="send one [TEST] notice through the notifier"
    )
    delivery(test)

    spec = commands.add_parser("spec", help="print the metrics stream's declaration")
    spec.add_argument("--stream", required=True)
    return top


def spec(stream: str) -> str:
    return json.dumps(
        {stream: {"name": stream, "schema": otel.METRICS_SCHEMA}}, indent=2
    )


class Refused(Exception):
    """A command line or a file the command cannot start with. Its message
    is fixed or names fields only, and is printed as is."""


def notifier(args: argparse.Namespace) -> Notifier:
    if args.notifier == "log":
        return LogNotifier()

    if not args.topic_arn:
        msg = f"--notifier sns needs --topic-arn or ${ENV_TOPIC_ARN}"
        raise Refused(msg)

    try:
        return aws.SnsNotifier.new(args.topic_arn)
    except ValueError:
        msg = "--topic-arn is not an SNS topic ARN"
        raise Refused(msg) from None

    except aws.AwsUnavailable as exc:
        raise Refused(str(exc)) from None


def liveness(args: argparse.Namespace) -> Liveness:
    if args.liveness == "none":
        return NoLiveness()

    # The alarm's region is the topic's: CloudWatch alarm actions reach a
    # topic in their own region. Without a topic, the default chain's.
    try:
        region = aws.region(args.topic_arn) if args.topic_arn else None
    except ValueError:
        msg = "--topic-arn is not an SNS topic ARN"
        raise Refused(msg) from None

    try:
        return aws.CloudWatchLiveness.new(region)
    except aws.AwsUnavailable as exc:
        raise Refused(str(exc)) from None


def _broker(uri: str) -> str:
    if not uri.startswith(("ws://", "wss://")):
        msg = "--broker is not a ws:// or wss:// URI"
        raise Refused(msg)

    return uri.rstrip("/")


async def _healthz(port: int, healthy: Callable[[], bool]) -> asyncio.Server | None:
    if port == 0:
        return None

    return await health.serve(healthy, "0.0.0.0", port)  # noqa: S104 — the kubelet's probe


async def alert(
    rules: list[Rule],
    broker: str,
    settings: Settings,
    deliver: Notifier,
    beat: Liveness,
    health_port: int = 0,
) -> None:
    started = time.time()
    streams = sorted({rule.stream for rule in rules})
    announcer = StreamAnnouncer(
        rules,
        {stream: StreamSink(f"{broker}/{stream}") for stream in streams},
        every=settings.announce_every,
    )
    windows = build_windows(
        rules,
        settings,
        started,
        extra={stream: [announcer.watched(stream)] for stream in streams},
    )
    followers = {
        stream: Follower(
            f"{broker}/{stream}",
            window,
            sorted({*metric_names(rules, stream), names.ANNOUNCED}),
            settings,
        )
        for stream, window in windows.items()
    }
    alerter = Alerter(
        rules, windows, followers, deliver, beat, settings, announcements=announcer
    )

    def healthy() -> bool:
        return (
            alerter.last_tick is not None
            and time.time() - alerter.last_tick <= settings.healthy_within
        )

    server = await _healthz(health_port, healthy)
    log.info("watching %d rule(s) on %s", len(rules), ", ".join(streams))
    try:
        async with asyncio.TaskGroup() as tasks:
            for follower in followers.values():
                tasks.create_task(follower.run())

            tasks.create_task(alerter.run())
            tasks.create_task(announcer.run())
    finally:
        if server is not None:
            server.close()


async def publish(publisher: WorkloadPublisher, health_port: int = 0) -> None:
    server = await _healthz(health_port, publisher.healthy)
    log.info("publishing %d target(s)", len(publisher.targets))
    try:
        await publisher.run()
    finally:
        if server is not None:
            server.close()


async def notify_test(deliver: Notifier) -> None:
    now = time.time()
    await deliver.send(
        Notice(
            rule="streamcast-watch",
            state="TEST",
            at=now,
            body=(
                f"A test notice from streamcast-watch notify-test at {stamp(now)}. "
                "If you are reading it, notices reach you."
            ),
        )
    )


def _run(main: Coroutine[Any, Any, None]) -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        asyncio.run(main)
    except KeyboardInterrupt:
        return 0

    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = parser().parse_args(argv)
    if args.command == "spec":
        print(spec(args.stream))
        return 0

    try:
        if args.command == "notify-test":
            deliver = notifier(args)
            logging.basicConfig(level=logging.INFO, format="%(message)s")
            try:
                asyncio.run(notify_test(deliver))
            except NotifyFailed as exc:
                print(f"streamcast-watch: not delivered: {exc}", file=sys.stderr)
                return 1

            print("streamcast-watch: [TEST] notice delivered")
            return 0

        broker = _broker(args.broker)
        if args.command == "publish":
            if not _STREAM.fullmatch(args.stream):
                msg = "--stream is not a stream name"
                raise Refused(msg)

            try:
                targets = TargetsFile.load(args.targets)
                kube = KubeApi.in_cluster()
            except (TargetsError, KubeError) as exc:
                raise Refused(str(exc)) from None

            except OSError as exc:
                raise Refused(_unreadable(exc, "the targets file")) from None

            publisher = WorkloadPublisher(
                targets,
                kube,
                StreamSink(f"{broker}/{args.stream}"),
                PublisherSettings(),
                stats=BrokerStats(StatsSettings()),
            )
            return _run(publish(publisher, args.health_port))

        settings = Settings()
        try:
            rules = build_rules(RulesFile.load(args.rules), settings)
        except RulesError as exc:
            raise Refused(str(exc)) from None

        except OSError as exc:
            raise Refused(_unreadable(exc, "the rules file")) from None

        deliver = notifier(args)
        beat = liveness(args)
    except Refused as exc:
        print(f"streamcast-watch: {exc}", file=sys.stderr)
        return 2

    return _run(alert(rules, broker, settings, deliver, beat, args.health_port))


def _unreadable(exc: OSError, which: str) -> str:
    """A file that cannot be read, by its kind and which file it is."""
    return f"{which} cannot be read ({type(exc).__name__}: errno {exc.errno})"


if __name__ == "__main__":
    raise SystemExit(main())
