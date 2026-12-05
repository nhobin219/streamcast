"""The command line: `spec` from the schema's one home, and a bad rules file
refused before anything connects."""

from __future__ import annotations

import json

from streamcast_watch import cli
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
