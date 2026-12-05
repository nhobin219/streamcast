"""The rules file: refused at load, naming the rule and the field."""

from __future__ import annotations

import pytest
from streamcast_watch import cli, names
from streamcast_watch.config import (
    RulesError,
    RulesFile,
    Settings,
    build_rules,
    build_windows,
    metric_names,
)
from streamcast_watch.rules import Stale, Threshold, Verdict
from streamcast_watch.window import Buckets, Newest, Point, Series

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
    rules = build_rules(load(tmp_path, D3), Settings())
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

    # One window for the stream, holding each rule's own evidence: one number
    # for the stale rule, rings of 14 and 11 buckets for the thresholds.
    windows = build_windows(rules, Settings(), started=0.0)
    assert set(windows) == {"sortie-metrics"}
    window = windows["sortie-metrics"]
    assert isinstance(window.evidence("SortieWatchSilent"), Newest)
    rings = [window.evidence(r.name) for r in (serving, restarting)]
    assert all(isinstance(ring, Buckets) for ring in rings)
    assert [ring.ring for ring in rings if isinstance(ring, Buckets)] == [14, 11]


def test_refuses_points_above_of(tmp_path):
    with pytest.raises(RulesError) as refused:
        load(tmp_path, D3.replace("points: 3, of: 5", "points: 6, of: 5"))

    assert "rule 'SortieBrokerNotServing'" in str(refused.value)
    assert "field 'points'" in str(refused.value)
    assert "rules.yaml" in str(refused.value)

    with pytest.raises(RulesError, match="field 'points': is below 1"):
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
        ("name: watch.heartbeat", "name: 9watch.heartbeat", "match"),
        ("reduce: min", "reduce: avg", "reduce"),
        ("points: 3, of: 5", "point: 3, of: 5", "keys"),
        ("below: 1", "below: 1, above: 2", "below"),
    ],
)
def test_refuses_each_field_by_name(tmp_path, before, after, field):
    assert before in D3
    with pytest.raises(RulesError, match=f"field '{field}'"):
        load(tmp_path, D3.replace(before, after, 1))


@pytest.mark.parametrize(
    "metric",
    [
        "''",
        "'9lives'",
        "'_private'",
        "'queue depth'",
        "'queue:depth'",
        "'d\u00e9bit'",
        "'" + "a" * 256 + "'",
        "42",
        "[watch.heartbeat]",
        "null",
    ],
    ids=[
        "empty",
        "digit-first",
        "underscore-first",
        "space",
        "colon",
        "non-ascii",
        "256-chars",
        "number",
        "list",
        "null",
    ],
)
def test_refuses_a_malformed_metric_name(tmp_path, metric):
    """A metric name is checked by OTel's instrument name syntax: a letter,
    then letters, digits, `_`, `.`, `-` or `/`, at most 255 in all."""
    text = D3.replace("name: watch.heartbeat,", f"name: {metric},", 1)
    assert text != D3
    with pytest.raises(RulesError) as refused:
        load(tmp_path, text)

    assert "rule 'SortieWatchSilent': field 'match'" in str(refused.value)


CUSTOM = """
rules:
  - {name: QueueBacklog, kind: threshold, stream: billing-metrics,
     match: {name: billing.queue.depth, service: billing,
             attributes: {queue: invoices}},
     reduce: max, above: 100, period: 1m, points: 2, of: 3}
  - {name: BillingSilent, kind: stale, stream: billing-metrics, after: 2m,
     match: {name: Billing/heartbeat-v2}}
"""


def test_a_service_s_own_metrics_need_only_rule_entries(tmp_path):
    """A service publishing metrics the watch has never heard of is alertable
    from the rules file alone: the names load at their grammar's longest, the
    follower is filtered to them, and the rule fires on their rows.
    Falsified by restoring the allow-list against `names`: the file was
    refused at `match`."""
    rules = build_rules(load(tmp_path, CUSTOM), Settings())
    longest = load(tmp_path, CUSTOM.replace("Billing/heartbeat-v2", "b" * 255))
    assert longest.rules[1].match.name == "b" * 255
    backlog, silent = rules
    assert backlog.match.name == "billing.queue.depth"
    assert silent.match.name == "Billing/heartbeat-v2"
    assert metric_names(rules, "billing-metrics") == [
        "Billing/heartbeat-v2",
        "billing.queue.depth",
    ]

    window = build_windows(rules, Settings(), started=0.0)["billing-metrics"]
    queue = Series("billing.queue.depth", "billing", (("queue", "invoices"),))
    now = 1_000.0
    for observed, depth in ((now - 100, 150.0), (now - 30, 180.0)):
        window.add(
            Point(at=observed, observed=observed, series=queue, value=depth),
            observed,
        )

    found = backlog.holds(window, now)
    assert found.verdict is Verdict.BREACH, found.detail
    assert "2 of the last 3" in found.detail[0]


SENTINEL = "REFUSED_VALUE_SENTINEL"
LONG = SENTINEL + "x" * 10_000


@pytest.mark.parametrize(
    "before, after",
    [
        ("kind: stale", f"kind: {LONG}"),
        ("kind: stale", f"kind: [{LONG}]"),
        ("stream: sortie-metrics, after", f"stream: [{LONG}], after"),
        ("after: 3m", f"after: {LONG}"),
        ("after: 3m", "after: 0m"),
        ("name: watch.heartbeat", f"name: {LONG}"),
        ("name: watch.heartbeat", f"name: [{LONG}]"),
        ("service: streamcast-watch-publisher", f"service: [{LONG}]"),
        ("service: streamcast-watch-publisher", f"service: s, ? {LONG} : 1"),
        (
            "service: streamcast-watch-publisher",
            f"attributes: {{k: [{LONG}]}}",
        ),
        ("service: streamcast-watch-publisher", f"attributes: [{LONG}]"),
        ("kind: stale", f"? {LONG} : 1, kind: stale"),
        ("SortieWatchSilent, kind: stale", f"{LONG}, kind: absent"),
        ("reduce: min", f"reduce: {LONG}"),
        ("reduce: min", f"reduce: [{LONG}]"),
        ("below: 1", f"below: {LONG}"),
        ("points: 3", f"points: {LONG}"),
        ("period: 1m", f"period: {LONG}"),
        ("period: 1m", f"period: {'9' * 4000}"),
        ("points: 3, of: 5", f"points: {'9' * 4000}, of: 5"),
        ("points: 3, of: 5", "points: 0, of: 5"),
        ("points: 3, of: 5", "points: 6, of: 5"),
        ("keep_firing_for: 10m", f"keep_firing_for: {LONG}"),
        ("says:", f"says: [{LONG}], x:"),
    ],
    ids=lambda value: value[:40],
)
def test_no_error_repeats_a_refused_value(tmp_path, before, after):
    """A refused value is the file's own, of any length. An error names the
    rule and the field and the grammar, never what was refused."""
    assert before in D3
    text = D3.replace(before, after, 1)
    assert text != D3
    with pytest.raises(RulesError) as refused:
        load(tmp_path, text)

    assert SENTINEL not in str(refused.value)
    assert len(str(refused.value)) < 1_000
    assert "field '" in str(refused.value)


def test_a_duplicate_long_name_is_not_repeated(tmp_path):
    text = D3.replace("SortieWatchSilent", LONG).replace("SortieBrokerNotServing", LONG)
    with pytest.raises(RulesError) as refused:
        load(tmp_path, text)

    assert SENTINEL not in str(refused.value)
    assert "rule #2: field 'name'" in str(refused.value)


def test_a_file_that_is_not_yaml_is_not_quoted(tmp_path):
    with pytest.raises(RulesError) as refused:
        load(tmp_path, f"rules: [{SENTINEL}: {{\n")

    assert SENTINEL not in str(refused.value)
    assert "not valid YAML" in str(refused.value)


def test_refuses_a_rule_whose_ring_exceeds_max_buckets(tmp_path, capsys, monkeypatch):
    """A threshold whose ring (`of + 3 + ceil(max_lag / period) +
    ceil(2 max_skew / period)`) is past `max_buckets` exits 2 before
    anything connects, naming the rule and `of` and `period`, never their
    values. 250 one-minute buckets need 259. Falsified by building rules
    without the check: `main` went on to connect."""
    rules = tmp_path / "rules.yaml"
    rules.write_text(
        D3.replace("period: 1m, points: 3, of: 5", "period: 1m, points: 3, of: 250")
    )

    def connects(*_args, **_kwargs):
        raise AssertionError("a rule past max_buckets must exit before connecting")

    monkeypatch.setattr(cli, "alert", connects)
    code = cli.main(["alert", "--rules", str(rules), "--broker", "ws://127.0.0.1:1"])
    err = capsys.readouterr().err
    assert code == 2
    assert "rule 'SortieBrokerNotServing'" in err
    assert "fields 'of' and 'period'" in err
    assert "max_buckets (256)" in err
    assert "250" not in err and "259" not in err

    # The approved rules fit, at 14 and 11 buckets.
    assert len(build_rules(load(tmp_path, D3), Settings())) == 3


@pytest.mark.parametrize(
    "field",
    ["max_skew", "max_lag", "unknown_after", "max_series", "max_buckets"],
)
def test_settings_refuse_without_repeating_the_value(field):
    """Each new bound is checked where it is defined, and its error names
    the field, never the value. Falsified by putting the value in each
    message: all five failed."""
    value = -987_654_321
    with pytest.raises(ValueError, match=f"^{field} must be") as refused:
        Settings(**{field: value})

    assert "987654321" not in str(refused.value)


@pytest.mark.parametrize(
    ("before", "after", "field"),
    [
        ("after: 3m", f"after: '{'9' * 400}m'", "after"),
        ("period: 1m", f"period: '{'9' * 400}m'", "period"),
        ("keep_firing_for: 10m", "keep_firing_for: 9000h", "keep_firing_for"),
        ("below: 1", "below: .nan", "below"),
        ("below: 1", "below: .inf", "below"),
        ("below: 1", "below: -.inf", "below"),
        ("below: 1", f"below: {'9' * 400}", "below"),
        ("above: 0", "above: .NaN", "above"),
    ],
    ids=lambda value: value[:24],
)
def test_refuses_non_finite_and_overflowing_numbers(tmp_path, before, after, field):
    """A duration of 400 nines reads as infinity, `.nan` makes every
    comparison false, and a 400-digit integer cannot become a float: each is
    refused at load, naming the field and never the value, rather than
    crashing a notice or silently never breaching. Falsified by dropping the
    finite checks in `rules.duration` and `rules.finite`: the durations and
    `.nan` built, and the 400-digit `below` raised OverflowError."""
    assert before in D3
    with pytest.raises(RulesError) as refused:
        load(tmp_path, D3.replace(before, after, 1))

    assert f"field {field!r}" in str(refused.value)
    assert "999" not in str(refused.value) and "nan" not in str(refused.value).lower()


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf"), 10**400])
@pytest.mark.parametrize(
    "field",
    [
        "max_skew",
        "max_lag",
        "evaluate_every",
        "overdue",
        "restore_within",
        "replay_rows",
    ],
)
def test_settings_refuse_non_finite_numbers(field, value):
    """NaN passes every `<` and `<=` check, so each field is checked finite
    first. Falsified by removing that loop: NaN settings built."""
    with pytest.raises(ValueError, match=f"^{field} must be a finite number$"):
        Settings(**{field: value})


STALE = """
rules:
  - {name: Silent, kind: stale, stream: m, after: AFTER, KEEP
     match: {name: watch.heartbeat}}
"""


@pytest.mark.parametrize(
    ("after", "keep"),
    [("3m", "keep_firing_for: 30s,"), ("10m", "")],
    ids=["shorter", "default"],
)
def test_refuses_a_stale_rule_that_clears_sooner_than_it_fires(tmp_path, after, keep):
    """A `Stale` rule reads OK for `after` past its newest row whether or
    not another arrives, so a `keep_firing_for` shorter than `after` lets
    an outage that never ended send OK. Refused at load, naming the rule
    and both fields and neither value; the default clear delay (5m) is
    refused under an `after` of 10m. Falsified by removing the check."""
    with pytest.raises(RulesError) as refused:
        load(tmp_path, STALE.replace("AFTER", after).replace("KEEP", keep))

    message = str(refused.value)
    assert "rule 'Silent'" in message
    assert "field 'keep_firing_for'" in message
    assert "'after'" in message
    assert after not in message and "30s" not in message and "5m" not in message


def test_a_stale_rule_that_clears_no_sooner_than_it_fires_loads(tmp_path):
    for keep in ("keep_firing_for: 10m,", "keep_firing_for: 1h,"):
        rules = load(tmp_path, STALE.replace("AFTER", "10m").replace("KEEP", keep))
        assert rules.rules[0].name == "Silent"

    assert load(tmp_path, STALE.replace("AFTER", "5m").replace("KEEP", ""))
