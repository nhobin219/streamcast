"""The AWS seam, faked at the transport with botocore's `Stubber`: real
boto3 clients that build and check every request and send none."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from typing import Any

import boto3
import pytest
from botocore.stub import ANY, Stubber
from streamcast_watch import aws
from streamcast_watch.alerter import Alerter
from streamcast_watch.announce import StreamAnnouncer
from streamcast_watch.config import Settings, build_windows
from streamcast_watch.follow import Follower
from streamcast_watch.notify import Notice, NotifyFailed
from streamcast_watch.rules import Finding, Match, Rule, Verdict
from streamcast_watch.sink import StreamSink
from streamcast_watch.window import Newest
from watch_support import free_port, until

TOPIC = "arn:aws:sns:us-west-1:123456789012:research-alerts"
ACCOUNT = "123456789012"


def client(service: str) -> Any:  # noqa: ANN401
    return boto3.client(
        service,
        region_name="us-west-1",
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
    )


def beat_params(now: float) -> dict[str, Any]:
    return {
        "Namespace": "Watch/Alerter",
        "MetricData": [
            {
                "MetricName": "Alive",
                "Dimensions": [{"Name": "Alerter", "Value": "sortie"}],
                "Timestamp": ANY,
                "Value": 1.0,
                "Unit": "Count",
            }
        ],
    }


class Switch(Rule):
    """A rule whose verdict the test sets."""

    OPTIONS = frozenset()

    def __init__(self, verdict: Verdict = Verdict.BREACH, **shared: Any) -> None:  # noqa: ANN401
        super().__init__(**shared)
        self.verdict = verdict

    def evidence(self, settings):
        return Newest()

    @classmethod
    def options(cls, raw):
        return {}

    def holds(self, window, now):
        return Finding(self.verdict, ("the switch",))


def switch(verdict: Verdict = Verdict.BREACH) -> Switch:
    return Switch(verdict, name="Broken", stream="m", match=Match("watch.heartbeat"))


async def test_sns_subject_and_body():
    """Subject `[ALARM] rule`, the body as the message, to the topic; a
    subject SNS would refuse (non-ASCII, 100 characters or more) is made
    one it takes. Falsified by sending the body as the subject."""
    sns = client("sns")
    with Stubber(sns) as stub:
        stub.add_response(
            "publish",
            {"MessageId": "m-1"},
            {
                "TopicArn": TOPIC,
                "Subject": "[ALARM] Broken",
                "Message": "body\n\nlines",
            },
        )
        stub.add_response(
            "publish",
            {"MessageId": "m-2"},
            {"TopicArn": TOPIC, "Subject": "[OK] r?" + "x" * 91 + "~", "Message": ANY},
        )
        notifier = aws.SnsNotifier(sns, TOPIC)
        await notifier.send(Notice("Broken", "ALARM", 0.0, "body\n\nlines"))
        await notifier.send(Notice("ré" + "x" * 200, "OK", 0.0, "b"))
        stub.assert_no_pending_responses()

    assert len(aws.subject(Notice("r" * 500, "OK", 0.0, ""))) == aws.SUBJECT_MAX
    long = aws.message(Notice("r", "OK", 0.0, "é" * 300_000))
    assert len(long.encode()) < 262_144


async def test_refusal_is_notify_failed_without_body():
    """A refusal whose message quotes the topic (its account) and a sentinel:
    `NotifyFailed` names the error's class and status only, with nothing
    chained. Falsified by putting `str(exc)` in the message."""
    sns = client("sns")
    with Stubber(sns) as stub:
        stub.add_client_error(
            "publish",
            service_error_code="AuthorizationError",
            service_message=f"BODY_SENTINEL not authorized on {TOPIC}",
            http_status_code=403,
        )
        with pytest.raises(NotifyFailed) as failed:
            await aws.SnsNotifier(sns, TOPIC).send(Notice("Broken", "ALARM", 0.0, "b"))

    why = str(failed.value)
    assert why == "SNS AuthorizationErrorException: HTTP 403"
    assert "BODY_SENTINEL" not in why and ACCOUNT not in why
    assert failed.value.__context__ is None and failed.value.__cause__ is None


def test_a_topic_arn_is_refused_without_repeating_it():
    with pytest.raises(ValueError) as refused:
        aws.SnsNotifier(client("sns"), "arn:aws:sqs:us-west-1:123456789012:SENTINEL")

    assert str(refused.value) == "not an SNS topic ARN"
    assert aws.region(TOPIC) == "us-west-1"


async def test_liveness_stops_when_a_notice_is_overdue(caplog):
    """SNS refuses every ALARM: the alerter beats while the notice is young,
    and not once it has waited past `overdue` (120 s), so the outside alarm
    says it cannot deliver. Falsified by beating regardless of `overdue`:
    the stubbed CloudWatch gets an unexpected call, which is logged as a
    failed beat."""
    sns, cloudwatch = client("sns"), client("cloudwatch")
    settings = Settings()
    rule = switch()
    windows = build_windows([rule], settings, 0.0)
    with Stubber(sns) as sns_stub, Stubber(cloudwatch) as cw_stub:
        for _ in range(4):
            sns_stub.add_client_error("publish", "Throttling", http_status_code=400)

        cw_stub.add_response("put_metric_data", {}, beat_params(0.0))
        cw_stub.add_response("put_metric_data", {}, beat_params(60.0))
        alerter = Alerter(
            [rule],
            windows,
            {},
            aws.SnsNotifier(sns, TOPIC),
            aws.CloudWatchLiveness(cloudwatch),
            settings,
        )
        with caplog.at_level(logging.WARNING):
            for now in (0.0, 60.0, 121.0, 181.0, 241.0):
                await alerter.tick(now)

        cw_stub.assert_no_pending_responses()

    assert [n.subject for n in alerter.pending] == ["[ALARM] Broken"]
    assert not any(
        "liveness beat not recorded" in r.getMessage() for r in caplog.records
    )
    assert not any(ACCOUNT in r.getMessage() for r in caplog.records)


async def test_liveness_independent_of_broker():
    """No broker answers: the follower cannot connect, nothing is replayed,
    and still, once `restore_within` has passed, every evaluation of every
    rule is followed by a beat a minute, in fallback: the stream is never
    marked restored, since its replay never ended. Falsified by beating
    only while a follower is connected."""
    cloudwatch = client("cloudwatch")
    settings = Settings(backoff_min=0.01, backoff_max=0.02)
    rule = switch(Verdict.OK)
    uri = f"ws://127.0.0.1:{free_port()}"
    started = time.time()
    announcer = StreamAnnouncer([rule], {"m": StreamSink(f"{uri}/m")})
    windows = build_windows(
        [rule], settings, started, extra={"m": [announcer.watched("m")]}
    )
    follower = Follower(f"{uri}/m", windows["m"], ["watch.heartbeat"], settings)
    task = asyncio.create_task(follower.run())
    try:
        await until(lambda: follower._why is not None)  # it tried, and failed
        with Stubber(cloudwatch) as stub:
            alerter = Alerter(
                [rule],
                windows,
                {"m": follower},
                aws.SnsNotifier(client("sns"), TOPIC),
                aws.CloudWatchLiveness(cloudwatch),
                settings,
                announcements=announcer,
            )
            await alerter.tick(started + 1)  # waiting for a replay: no beat
            for minute in (61.0, 121.0, 181.0):
                stub.add_response("put_metric_data", {}, beat_params(started + minute))
                await alerter.tick(started + minute)
                stub.assert_no_pending_responses()

        assert not follower.connected
        assert not alerter.restored("m")
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def test_a_failed_beat_is_logged_by_status_and_never_raises(caplog):
    cloudwatch = client("cloudwatch")
    liveness = aws.CloudWatchLiveness(cloudwatch)
    with Stubber(cloudwatch) as stub, caplog.at_level(logging.WARNING):
        for _ in range(2):
            stub.add_client_error(
                "put_metric_data",
                "AccessDenied",
                service_message=f"BODY_SENTINEL {ACCOUNT}",
                http_status_code=403,
            )
            await liveness.beat(0.0)

    lines = [r.getMessage() for r in caplog.records]
    assert lines == [
        "liveness beat not recorded (CloudWatch ClientError: HTTP 403); logged "
        "once while it fails this way"
    ]
