"""The command line: `spec` from the schema's one home, and a bad rules file
refused before anything connects."""

from __future__ import annotations

import json

import boto3
import pytest
from botocore.stub import ANY, Stubber
from streamcast_watch import aws, cli
from streamcast_watch.otel import METRICS_SCHEMA


def test_spec_prints_the_declaration(capsys):
    assert cli.main(["spec", "--stream", "sortie-metrics"]) == 0
    printed = json.loads(capsys.readouterr().out)
    assert printed == {
        "sortie-metrics": {"name": "sortie-metrics", "schema": METRICS_SCHEMA}
    }


def test_an_invalid_rules_file_exits_naming_rule_and_field(
    tmp_path, capsys, monkeypatch
):
    rules = tmp_path / "rules.yaml"
    rules.write_text(
        "rules:\n"
        "  - {name: Flaky, kind: threshold, stream: m, match: {name: watch.target.serving},\n"
        "     reduce: min, below: 1, period: 1m, points: 6, of: 5}\n"
    )

    def connects(*_args, **_kwargs):
        raise AssertionError("a bad rules file must exit before anything connects")

    monkeypatch.setattr(cli, "alert", connects)
    code = cli.main(["alert", "--rules", str(rules), "--broker", "ws://127.0.0.1:1"])
    assert code == 2
    err = capsys.readouterr().err
    assert "rule 'Flaky'" in err
    assert "field 'points'" in err


def test_a_refused_metric_name_is_not_echoed(tmp_path, capsys):
    """The real `main`, with a 10,000-character name that holds a sentinel:
    stderr names the rule and the field and the grammar, and is short."""
    sentinel = "INVALID_METRIC_SENTINEL"
    rules = tmp_path / "rules.yaml"
    rules.write_text(
        "rules:\n"
        "  - {name: Alert, kind: stale, stream: m, after: 3m,\n"
        f"     match: {{name: '{sentinel}:{'x' * 10_000}'}}}}\n"
    )
    code = cli.main(["alert", "--rules", str(rules), "--broker", "ws://127.0.0.1:1"])
    err = capsys.readouterr().err
    assert code == 2
    assert "rule 'Alert': field 'match'" in err
    assert "OpenTelemetry instrument name" in err
    assert sentinel not in err
    assert len(err) < 1_000


def test_a_refused_broker_is_not_echoed(tmp_path, capsys):
    broker = "http://BROKER_SENTINEL" + "x" * 10_000
    code = cli.main(["alert", "--rules", str(tmp_path / "r.yaml"), "--broker", broker])

    err = capsys.readouterr().err
    assert code == 2
    assert "BROKER_SENTINEL" not in err


@pytest.mark.parametrize(
    "argv",
    [
        [
            "alert",
            "--rules",
            "r",
            "--broker",
            "ws://h:1",
            "--notifier",
            "REFUSED_SENTINEL",
        ],
        [
            "alert",
            "--rules",
            "r",
            "--broker",
            "ws://h:1",
            "--liveness",
            "REFUSED_SENTINEL",
        ],
        ["alert", "--rules", "r", "--broker", "ws://h:1", "REFUSED_SENTINEL"],
        ["REFUSED_SENTINEL"],
        ["notify-test", "--notifier", "REFUSED_SENTINEL"],
    ],
    ids=["notifier", "liveness", "unrecognized", "command", "notify-test"],
)
def test_an_invalid_argument_is_not_echoed(argv, capsys):
    """argparse's own messages quote what they refuse; these name the option
    and not the value. Falsified by restoring `choices=` on --notifier (its
    message quotes the value) and by removing `_Parser.error`."""
    with pytest.raises(SystemExit) as exited:
        cli.main(argv)

    err = capsys.readouterr().err
    assert exited.value.code == 2
    assert "REFUSED_SENTINEL" not in err
    assert "error:" in err


def test_sns_is_refused_without_a_topic_and_with_a_bad_one(
    tmp_path, capsys, monkeypatch
):
    for name in (cli.ENV_NOTIFIER, cli.ENV_TOPIC_ARN, cli.ENV_LIVENESS):
        monkeypatch.delenv(name, raising=False)

    rules = tmp_path / "rules.yaml"
    rules.write_text(
        "rules:\n  - {name: A, kind: stale, stream: m, after: 3m, match: {name: x}}\n"
    )
    base = ["alert", "--rules", str(rules), "--broker", "ws://127.0.0.1:1"]
    assert cli.main([*base, "--notifier", "sns"]) == 2
    assert "--notifier sns needs --topic-arn" in capsys.readouterr().err

    bad = "arn:aws:sns:us-west-1:999999999999:SENTINEL/../x"
    assert cli.main([*base, "--notifier", "sns", "--topic-arn", bad]) == 2
    err = capsys.readouterr().err
    assert "--topic-arn is not an SNS topic ARN" in err
    assert "SENTINEL" not in err and "999999999999" not in err


def test_notify_test_sends_one_test_notice_from_the_environment(monkeypatch, capsys):
    """Drill (a) runs `notify-test` through `kubectl exec` with no arguments:
    the notifier and topic come from the pod's environment. Falsified by
    ignoring `STREAMCAST_WATCH_NOTIFIER`: the log notifier was used and the
    stub saw no publish."""
    topic = "arn:aws:sns:us-west-1:123456789012:alerts"
    sns = boto3.client(
        "sns",
        region_name="us-west-1",
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
    )
    monkeypatch.setenv(cli.ENV_NOTIFIER, "sns")
    monkeypatch.setenv(cli.ENV_TOPIC_ARN, topic)
    monkeypatch.setattr(aws.SnsNotifier, "new", classmethod(lambda c, arn: c(sns, arn)))
    with Stubber(sns) as stub:
        stub.add_response(
            "publish",
            {"MessageId": "m"},
            {"TopicArn": topic, "Subject": "[TEST] streamcast-watch", "Message": ANY},
        )
        assert cli.main(["notify-test"]) == 0
        stub.assert_no_pending_responses()

    assert "delivered" in capsys.readouterr().out


def test_publish_refuses_outside_a_pod(tmp_path, capsys, monkeypatch):
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    targets = tmp_path / "targets.yaml"
    targets.write_text(
        "targets:\n  - {name: t, namespace: ns, pods: {app: x}, services: [s]}\n"
    )
    argv = ["publish", "--targets", str(targets), "--broker", "ws://h:1"]
    assert cli.main([*argv, "--stream", "m"]) == 2
    assert "not in a pod" in capsys.readouterr().err

    assert cli.main([*argv, "--stream", "a/SENTINEL"]) == 2
    err = capsys.readouterr().err
    assert "--stream is not a stream name" in err and "SENTINEL" not in err


@pytest.mark.parametrize(
    "port", ["REFUSED_VALUE_SENTINEL", "65536", "-1", "8080SENTINEL", "1e3", " 80"]
)
@pytest.mark.parametrize("command", ["alert", "publish"])
def test_a_refused_health_port_is_not_echoed(command, port, capsys):
    """The review's reproduction (finding 5), through the real `main`:
    `--health-port` is refused with a fixed sentence naming the option
    and its range, never the value. Falsified by `type=int` (argparse's
    `invalid int value: '...'`), and by dropping the range check (65536
    and -1 are accepted)."""
    argv = {
        "alert": ["alert", "--rules", "r", "--broker", "ws://h:1"],
        "publish": ["publish", "--targets", "t", "--broker", "ws://h:1"],
    }[command]
    if command == "publish":
        argv += ["--stream", "m"]

    with pytest.raises(SystemExit) as exited:
        cli.main([*argv, "--health-port", port])

    err = capsys.readouterr().err
    assert exited.value.code == 2
    assert "argument --health-port: is not a port, 0 to 65535" in err
    assert port.strip() not in err


def test_a_health_port_in_range_is_taken():
    args = cli.parser({}).parse_args(
        ["alert", "--rules", "r", "--broker", "ws://h:1", "--health-port", "0"]
    )
    assert args.health_port == 0
    args = cli.parser({}).parse_args(
        [
            "publish",
            "--targets",
            "t",
            "--broker",
            "ws://h:1",
            "--stream",
            "m",
            "--health-port",
            "65535",
        ]
    )
    assert args.health_port == 65535
