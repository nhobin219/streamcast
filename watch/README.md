# streamcast-watch

Alerts on rules over [streamcast](https://github.com/nhobin219/streamcast) streams.
It is a real-time subscriber: it replays a bounded stretch of each stream, follows
it live into a bounded in-memory cache, evaluates its rules every 15 seconds, and
sends one notice when a rule starts to hold and one when it clears.

```bash
pip install streamcast-watch
streamcast-watch alert --rules rules.yaml --broker ws://127.0.0.1:8765 --notifier log
```

**The stream is the only store.** The watch keeps no database and writes nothing to
disk. Its cache is memory only, bounded in time (the longest rule's look-back) and in
points (`cache_max_points`, 20,000), and is rebuilt from the stream on every start.
A cache, never a second copy.

**Absence alerts.** A `stale` rule ages its series from the later of its newest row
and the moment the alerter started. A broker that is down, a follower that cannot
connect, a publisher that stopped, and an alerter restarted with nothing to replay
all read as stale once the rule's period has passed. None of them reads as empty and
fine. The expectation comes from the rules file, not from anything the stream said.

It depends only on `streamcast-client` (the subscriber, with no storage dependencies)
and PyYAML.

## Rules

One YAML file. Adding a watched series is a few lines here, and no code:

```yaml
rules:
  - name: SortieWatchSilent
    kind: stale
    stream: sortie-metrics
    after: 3m
    match: {name: watch.heartbeat, service: streamcast-watch-publisher}
    says: The watch's publisher has not published for 3 minutes, or the broker is out.

  - name: SortieBrokerNotServing
    kind: threshold
    stream: sortie-metrics
    match: {name: watch.target.serving, attributes: {watch.target: sortie-broker}}
    reduce: min
    below: 1
    period: 1m
    points: 3
    of: 5

  - name: SortieBrokerRestarting
    kind: threshold
    stream: sortie-metrics
    match: {name: k8s.container.restart.count, attributes: {watch.target: sortie-broker}}
    reduce: increase
    above: 0
    period: 5m
    points: 2
    of: 6
```

Every rule has `name` (unique), `kind`, `stream`, and `match`. A match takes the metric
`name`, and optionally the row's `service` and `attributes` equalities. A rule may also
have `says`, the notice's text, and `keep_firing_for`, 5m by default.

| Kind | Holds when |
|---|---|
| `stale` (`after`) | no matching row reached the broker in the last `after`, counting from the alerter's start until a row does |
| `threshold` (`reduce`, `below` or `above`, `period`, `points`, `of`) | at least `points` of the last `of` `period`-long intervals breach. Each interval is bucketed by when the value was observed (`time_unix_nano`) and reduced to one number by `min`, `max` or `increase`. `increase` is per series and summed: the last value minus the last value before the interval, a fall counting as 0. A recreated pod is a new series by its `k8s.pod.uid`. An interval with no row does not breach; absence is `stale`'s job |

Durations are `30s`, `3m`, `1h`. The file is checked as a whole at start. A rules file
with an unknown `kind`, a duplicate name, `points` above `of` or below 1, a duration
not above zero, a key no kind reads, or a metric name the watch does not write
(`streamcast_watch.names`) makes `alert` exit with status 2. The message names the rule
and the field.

A new kind is a `Rule` subclass registered under its `kind:` name:

```python
from streamcast_watch import Finding, Rule, register

@register("absent_value")
class AbsentValue(Rule):
    OPTIONS = frozenset({...})   # its own keys in a rules file
    ...                          # horizon, options(raw), holds(window, now)
```

## Notices

OK to FIRING sends one `[ALARM] <rule>`. FIRING to OK sends one `[OK] <rule>`, once
the rule has been false for `keep_firing_for` without a break. Nothing is sent again
while the state holds. A notice carries the rule's `says`, the values that decided it
(which intervals breached, which series rose, the newest row's time), and the
alerter's own view of the stream: connected or not and since when, and the last row's
time and offset. It carries metric names and numbers only, never a row's body.

A notice that cannot be delivered stays pending, in order, and is retried with backoff.
It is never dropped. A rule's notices waiting together collapse to at most two, so an
ALARM, OK, ALARM sequence while delivery is down arrives as one ALARM.

Delivery is the `Notifier` seam: `async send(notice)`, raising `NotifyFailed`.
`LogNotifier` writes notices to the log. An outside liveness check is the `Liveness`
seam: `async beat(now)`, called at most once a minute, and only while no notice has
waited more than two minutes. `NoLiveness` does nothing. Implementations for a cloud
live in a module of their own, so the rest of the code does not change between clouds.

## How it follows a stream

For each stream its rules name, a `Follower`:

1. Reads the stream's frontier from a live-only subscribe (the greeting's
   `end_offset`) and closes it.
2. Subscribes at `max(EARLIEST, end_offset - replay_rows)` (5,000 offsets by default),
   filtered on the broker to the metric names its rules read, with
   `control={"replay_end"}`. The broker's `ReplayEnd` mark says where the replay
   stopped. After it, no row below its `end_offset` is unseen, so a resume never
   rescans what a filtered replay already passed.
3. Follows live. After a drop it reconnects with backoff, 1 s doubling to 30 s, and
   resumes at the next offset, so the cache sees each row once. A refused resume
   (`ahead`: the stream was recreated; `too_old`, `evicted`) starts the bounded replay
   again.

It never uses `catch_up` and needs no object-storage credentials.

## The metrics schema

`streamcast_watch.otel.METRICS_SCHEMA` is OpenTelemetry's metric data point as a row,
one row per data point. It is the schema's one home. `examples/otel/` publishes and
re-exports through it, and `streamcast-watch spec --stream NAME` prints the
declaration a broker's control API takes:

```bash
streamcast-watch spec --stream sortie-metrics
```

## Bounds

| What | Time bound | Size bound |
|---|---|---|
| A stream's window (memory) | its rules' longest look-back: `after` for `stale`, `period × (of + 1)` for `threshold` | `cache_max_points` (20,000), oldest first; an eviction inside the time bound is logged once |
| A replay | — | `replay_rows` (5,000) offsets, and never more than the broker's `max_replay` |
| Pending notices (memory) | until delivered | two per rule |
