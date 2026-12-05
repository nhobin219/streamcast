"""The rules file: refused at load, naming the rule and the field."""

from __future__ import annotations

import pytest
from streamcast_watch import names
from streamcast_watch.config import (
    RulesError,
    RulesFile,
    Settings,
    build_rules,
    build_windows,
)
from streamcast_watch.rules import Stale, Threshold

D3 = """
rules:
  - {name: SortieWatchSilent, kind: stale, stream: sortie-metrics, after: 3m,
     match: {name: watch.heartbeat, service: streamcast-watch-publisher},
     says: "The watch is blind, or the broker is out."}
  - {name: SortieBrokerNotServing, kind: threshold, stream: sortie-metrics,
     match: {name: watch.target.serving, attributes: {watch.target: sortie-broker}},
     reduce: min, below: 1, period: 1m, points: 3, of: 5}
  - {name: SortieBrokerRestarting, kind: threshold, stream: sortie-metrics,
     match: {name: k8s.container.restart.count, attributes: {watch.target: sortie-broker}},
     reduce: increase, above: 0, period: 5m, points: 2, of: 6, keep_firing_for: 10m}
"""


def load(tmp_path, text: str) -> RulesFile:
    path = tmp_path / "rules.yaml"
    path.write_text(text)
    return RulesFile.load(path)


def test_the_approved_rules_load(tmp_path):
    rules = build_rules(load(tmp_path, D3))
    silent, serving, restarting = rules
    assert isinstance(silent, Stale) and silent.after == 180
    assert silent.match.service == names.PUBLISHER
    assert isinstance(serving, Threshold)
    assert (serving.reduce, serving.op, serving.value) == ("min", "below", 1.0)
    assert (serving.period, serving.points, serving.of) == (60, 3, 5)
    assert isinstance(restarting, Threshold)
    assert (restarting.period, restarting.points, restarting.of) == (300, 2, 6)
    assert restarting.keep_firing_for == 600
    assert serving.keep_firing_for == 300

    # One window for the stream, as long as its longest rule looks back.
    windows = build_windows(rules, Settings(), started=0.0)
    assert set(windows) == {"sortie-metrics"}
    assert windows["sortie-metrics"].horizon == 35 * 60


def test_refuses_points_above_of(tmp_path):
    with pytest.raises(RulesError) as refused:
        load(tmp_path, D3.replace("points: 3, of: 5", "points: 6, of: 5"))

    assert "rule 'SortieBrokerNotServing'" in str(refused.value)
    assert "field 'points'" in str(refused.value)
    assert "rules.yaml" in str(refused.value)

    with pytest.raises(RulesError, match="field 'points': 0 is below 1"):
        load(tmp_path, D3.replace("points: 3, of: 5", "points: 0, of: 5"))


def test_refuses_duplicate_names(tmp_path):
    with pytest.raises(RulesError) as refused:
        load(tmp_path, D3.replace("SortieBrokerRestarting", "SortieWatchSilent"))

    assert "rule 'SortieWatchSilent'" in str(refused.value)
    assert "field 'name'" in str(refused.value)


def test_refuses_unknown_kind(tmp_path):
    with pytest.raises(RulesError) as refused:
        load(tmp_path, D3.replace("kind: stale", "kind: absent"))

    assert "rule 'SortieWatchSilent': field 'kind'" in str(refused.value)


@pytest.mark.parametrize(
    "before, after, field",
    [
        ("after: 3m", "after: 0m", "after"),
        ("period: 1m", "period: 1 minute", "period"),
        ("name: watch.heartbeat", "name: watch.heartbeats", "match"),
        ("reduce: min", "reduce: avg", "reduce"),
        ("points: 3, of: 5", "point: 3, of: 5", "point"),
        ("below: 1", "below: 1, above: 2", "below"),
    ],
)
def test_refuses_each_field_by_name(tmp_path, before, after, field):
    assert before in D3
    with pytest.raises(RulesError, match=f"field '{field}'"):
        load(tmp_path, D3.replace(before, after, 1))
