"""The AWS seam: `SnsNotifier` and `CloudWatchLiveness`, and nothing else.

**This module is the whole of the watch's AWS surface** and the only one that
imports boto3 (`tests/test_boundary.py` checks it). Moving to another cloud is
one more `Notifier` and one more `Liveness`; nothing else changes. boto3 is the
`aws` extra's: without it this module still imports, and `new` refuses with
what to install.

* **`SnsNotifier`** publishes each notice to an existing SNS topic
  (`sns:Publish`), subject `[ALARM] <rule>` and the notice's body as the
  message. The topic's region is read from its ARN.
* **`CloudWatchLiveness`** puts one data point, `Alive = 1` in namespace
  `Watch/Alerter` with dimension `Alerter = sortie`, at each beat
  (`cloudwatch:PutMetricData`). The alarm `WatchAlerterSilent` watches its
  `SampleCount`: the alerter beats only after an evaluation of every rule and
  while no rule has sustained inability to decide (bounded, advancing seed
  warm-up excepted) and no notice is overdue (`Alerter`). It never beats
  from a timer of its own, so the alarm says "not evaluating, blind, or not
  delivering". Stale-only rules remain definite through a broker outage
  and keep the beat.

**Credentials are the default chain's**: in EKS, Pod Identity (boto3 1.34.41
and later). Nothing here reads or holds a key.

**A failure leaves this module as a type and a status, never a body.** A
refusal's message is AWS's text, which can quote the request (the topic's ARN,
with its account); a connection error's names the endpoint. So `NotifyFailed`
and the liveness log line carry the exception's class (from botocore's service
model, not the response) and the HTTP status, and are raised with nothing
chained. No log line holds the topic's ARN.

**Every call is bounded**: 5 s to connect, 10 s to read, three attempts in
botocore's standard retry mode. A call runs in a worker thread, so the event
loop's followers keep reading while it waits; the evaluation loop waits for
it, which is what makes an SNS outage stop the beat.
"""

from __future__ import annotations

import asyncio
import logging
import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final

from streamcast_watch.notify import Notice, NotifyFailed

try:
    import boto3
    from botocore.config import Config
    from botocore.exceptions import BotoCoreError, ClientError
except ImportError:  # the `aws` extra is not installed; `new` says so
    boto3 = None

    class BotoCoreError(Exception):
        """Stands in for botocore's, which cannot be raised without it."""

    class ClientError(Exception):
        """Stands in for botocore's, which cannot be raised without it."""

    Config = None

if TYPE_CHECKING:
    from collections.abc import Mapping

log = logging.getLogger(__name__)

TOPIC_ARN: Final = re.compile(
    r"arn:aws(?:-[a-z]+)*:sns:(?P<region>[a-z]{2}(?:-[a-z]+)+-\d):\d{12}:"
    r"[A-Za-z0-9_-]{1,256}"
)
"""A standard SNS topic's ARN. Matched whole; never repeated in a message."""

NAMESPACE: Final = "Watch/Alerter"
METRIC: Final = "Alive"
DIMENSION: Final = ("Alerter", "sortie")
"""The CloudWatch metric the alarm `WatchAlerterSilent` reads: fixed, because
hhr-infra's alarm and IAM condition name exactly these."""

SUBJECT_MAX: Final = 99
"""SNS refuses a subject of 100 characters or more."""

MESSAGE_MAX: Final = 200_000
"""Bytes of a message, under SNS's 262,144, with room for its envelope."""

_TIMEOUTS: Final[dict[str, Any]] = {
    "connect_timeout": 5,
    "read_timeout": 10,
    "retries": {"max_attempts": 3, "mode": "standard"},
}

_PRINTABLE: Final = re.compile(r"[^\x20-\x7e]")


class AwsUnavailable(RuntimeError):
    """The seam cannot be built: no boto3, or no region. A fixed message."""


def region(topic_arn: str) -> str:
    """The region in `topic_arn`. Raises `ValueError`, without the value,
    for anything that is not a standard SNS topic's ARN."""
    found = TOPIC_ARN.fullmatch(topic_arn)
    if found is None:
        msg = "not an SNS topic ARN"
        raise ValueError(msg)

    return found["region"]


def _client(service: str, region_name: str | None) -> Any:  # noqa: ANN401
    if boto3 is None or Config is None:
        msg = "the AWS seam needs boto3: install streamcast-watch[aws]"
        raise AwsUnavailable(msg)

    why = f"no {service} client"
    try:
        return boto3.client(
            service, region_name=region_name, config=Config(**_TIMEOUTS)
        )
    except BotoCoreError as exc:  # NoRegionError, chiefly
        why = f"no {service} client ({type(exc).__name__}); set AWS_REGION"

    raise AwsUnavailable(why)


def failure(exc: BaseException) -> str:
    """A botocore error as its class and HTTP status, for a log line."""
    name = type(exc).__name__
    if isinstance(exc, ClientError):
        response: Mapping[str, Any] = getattr(exc, "response", None) or {}
        status = (response.get("ResponseMetadata") or {}).get("HTTPStatusCode")
        if isinstance(status, int):
            return f"{name}: HTTP {status}"

    return name


def subject(notice: Notice) -> str:
    """`[STATE] rule`, printable ASCII and under SNS's limit."""
    text = _PRINTABLE.sub("?", notice.subject)
    return text if len(text) <= SUBJECT_MAX else text[: SUBJECT_MAX - 1] + "~"


def message(notice: Notice) -> str:
    body = notice.body.encode()
    if len(body) <= MESSAGE_MAX:
        return notice.body

    cut = body[:MESSAGE_MAX].decode(errors="ignore")
    return cut + "\n\n[cut: the notice was longer than SNS takes]"


class SnsNotifier:
    """Each notice to one existing SNS topic."""

    def __init__(self, client: Any, topic_arn: str) -> None:  # noqa: ANN401
        region(topic_arn)  # refuses what is not a topic's ARN
        self._client = client
        self._topic = topic_arn

    @classmethod
    def new(cls, topic_arn: str) -> SnsNotifier:
        """A notifier with boto3's default credentials, in the topic's region."""
        return cls(_client("sns", region(topic_arn)), topic_arn)

    async def send(self, notice: Notice) -> None:
        why: str | None = None
        try:
            await asyncio.to_thread(
                self._client.publish,
                TopicArn=self._topic,
                Subject=subject(notice),
                Message=message(notice),
            )
        except (ClientError, BotoCoreError) as exc:
            why = f"SNS {failure(exc)}"

        if why is not None:
            raise NotifyFailed(why)


class CloudWatchLiveness:
    """One `Alive` data point per beat. Never raises: a beat that fails is
    logged once per outage, and the alarm reads the missing point."""

    def __init__(self, client: Any) -> None:  # noqa: ANN401
        self._client = client
        self._failing: str | None = None

    @classmethod
    def new(cls, region_name: str | None) -> CloudWatchLiveness:
        """With boto3's default credentials, in `region_name`, or the default
        chain's region (`AWS_REGION`) when None."""
        return cls(_client("cloudwatch", region_name))

    async def beat(self, now: float) -> None:
        why: str | None = None
        try:
            await asyncio.to_thread(
                self._client.put_metric_data,
                Namespace=NAMESPACE,
                MetricData=[
                    {
                        "MetricName": METRIC,
                        "Dimensions": [{"Name": DIMENSION[0], "Value": DIMENSION[1]}],
                        "Timestamp": datetime.fromtimestamp(now, UTC),
                        "Value": 1.0,
                        "Unit": "Count",
                    }
                ],
            )
        except (ClientError, BotoCoreError) as exc:
            why = failure(exc)

        if why is not None:
            if self._failing != why:
                log.warning(
                    "liveness beat not recorded (CloudWatch %s); logged once "
                    "while it fails this way",
                    why,
                )

            self._failing = why
            return

        if self._failing is not None:
            log.warning("liveness beats are recorded again")

        self._failing = None
