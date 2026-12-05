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
