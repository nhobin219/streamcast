# streamcast-watch

Alerts on rules over [streamcast](https://github.com/nhobin219/streamcast) streams.
It is a real-time subscriber: it replays a bounded stretch of each stream, follows
it live into a bounded in-memory cache, evaluates its rules every 15 seconds, and
sends one notice when a rule starts to hold and one when it clears. A rule it cannot
evaluate is said to be UNKNOWN, never taken as clear.

```bash
pip install streamcast-watch
streamcast-watch alert --rules rules.yaml --broker ws://127.0.0.1:8765 --notifier log
```

**The stream is the only store.** The watch keeps no database and writes nothing to
disk. Its cache is memory only and holds no rows: each rule keeps its own reduction of
the rows it matches (one number for `stale`; per series, a ring of `period` buckets of
`min`, `max` and `last` for `threshold`), bounded in time by the ring and in size by
`max_series` and `max_buckets`, and rebuilt from the stream on every start. A cache,
never a second copy.

**Absence alerts.** A `stale` rule ages its series from the later of its newest row
and the moment the alerter started. A broker that is down, a follower that cannot
connect, a publisher that stopped, and an alerter restarted with nothing to replay
all read as stale once the rule's period has passed. None of them reads as empty and
fine. The expectation comes from the rules file, not from anything the stream said.

It depends only on `streamcast-client` (the subscriber, with no storage dependencies)
and PyYAML. The `aws` extra (`streamcast-watch[aws]`, boto3 1.34.41 or later) is for
the AWS notifier and liveness seams, which live in a module of their own.

## Rules

One YAML file. Adding a watched series is a few lines here, and no code, whoever
publishes it: a rule may match any metric name, the watch's own or a service's:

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
| `threshold` (`reduce`, `below` or `above`, `period`, `points`, `of`) | at least `points` of `of` `period`-long buckets breach. Buckets are aligned to `period` by when the value was observed (`time_unix_nano`), and each reduces to one number by `min`, `max` or `increase`. `increase` is per series and summed: the bucket's last value minus the series' last value in its newest earlier bucket (going back at most one bucket before the window), a fall counting as 0. A recreated pod is a new series by its `k8s.pod.uid`. A bucket with no row does not breach; absence is `stale`'s job. It reads OK only on complete evidence, and is otherwise UNKNOWN (below) |

Durations are `30s`, `3m`, `1h`. The file is checked as a whole at start. A rules file
with an unknown `kind`, a duplicate name, `points` above `of` or below 1, a duration
not above zero, a key no kind reads, or a metric name that is not one makes `alert`
exit with status 2. The message names the rule and the field.

**A metric name is checked by its grammar, never against a list**: OpenTelemetry's
instrument name syntax (`streamcast_watch.otel.METRIC_NAME`), an ASCII letter followed
by at most 254 letters, digits, `_`, `.`, `-` or `/`. `streamcast_watch.names` holds
the names this package publishes, as constants; it is not an allow-list, so a service
that publishes its own OTel metric rows needs rule entries only. A rule naming a metric
nobody publishes loads, and then its `stale` fires or its `threshold` never does:
which names a deployment publishes is the deployment's to check.

### Three verdicts, and what the cache can know

A `threshold` is BREACH, OK or UNKNOWN at each evaluation. A `stale` rule is BREACH or
OK only: being unable to read is already its alarm.

**Completeness is tracked on the observation clock**, between two edges the window
derives from the broker's `streamcast_ts`, with `max_skew` (S, 15 s) counted twice,
once for a publisher's clock against the broker's and once for a broker clock step:

- `high` is the greatest `streamcast_ts` delivered since the seed, minus 2S. The
  follower delivers every row in offset order without a gap, so a row not yet
  delivered comes after the newest one delivered, so it was taken at most S before
  that greatest stamp (a larger step back is a clock fault) and observed at most S
  before it was taken: every row observed before `high` is here.
- `low` covers the rows below a seeded replay's first offset, which are never asked
  for: until the replay's first row, nothing is complete; then everything observed
  after that row's stamp plus 2S is. A replay from `EARLIEST` has no `low`.

**S is checked on every row, not assumed.** A row whose observation time is more than
S from its broker stamp, whose stamp is more than S ahead of this process's clock, or
whose stamp steps back more than S below the greatest one delivered, is a clock fault:
it is not counted, the rules it matches (every rule on the stream, for a step back)
are UNKNOWN for one ring span, and it is logged once per episode. The one relation S
bounds that cannot be checked is a broker clock step among the rows below a seed,
which are never delivered.

**A bucket is complete** when it starts after `low`, ends by `high`, no series was
refused into it, it is still in the ring, and its rule has no live clock fault. Each
bucket is then:

- *breach*: it holds rows whose number breaches, and either the reduction is
  subset-safe — `min` with `below`, `max` with `above`, where fewer rows can only
  raise a minimum or lower a maximum — or the bucket is complete. `increase` also
  needs every bucket from the baseline it read to this one complete;
- *ok*: it is complete and does not breach;
- *unknown*: otherwise.

The rule reads two windows of `of` buckets: the one ending with the bucket that holds
`now`, so a subset-safe rule fires as soon as its rows arrive, and the one ending
with the last full bucket at or before `min(now, high)`, which is fully settled. It
is **BREACH** when either has `points` breach buckets; **OK** when the settled one has
fewer than `points` breach and unknown buckets together and `now − high` is at most
`max_lag` (300 s); and **UNKNOWN** otherwise. UNKNOWN has four causes, each named in
its notice: the replay's seed, the series cap, a clock fault, and no row for longer
than `max_lag`. No other rule's traffic and no volume can cause one: each rule keeps
its own buckets, and nothing in them is evicted to make room.

What a reader sees: buckets are aligned to `period`, so a 3-of-5 one-minute rule
fires within one period of where a sliding window would; a subset-safe rule is as
fresh as its rows; and every other verdict settles 2S plus the publishing cadence
after its bucket ends.

A new kind is a `Rule` subclass registered under its `kind:` name:

```python
from streamcast_watch import Finding, Rule, register

@register("absent_value")
class AbsentValue(Rule):
    OPTIONS = frozenset({...})   # its own keys in a rules file
    ...                          # evidence(settings), options(raw), holds(window, now)
```

## Notices

OK to FIRING sends one `[ALARM] <rule>`. FIRING to OK sends one `[OK] <rule>`, once
the rule has read OK for `keep_firing_for` without a break. UNKNOWN sends nothing,
keeps a FIRING rule firing, and restarts that clear timer: a rule that cannot be
evaluated is never taken to have cleared. Nothing is sent again while the state holds.

After `unknown_after` (20, five minutes) UNKNOWN evaluations in a row, one
`[UNKNOWN] <rule>` names the causes: the replay's seed and until when, the series
cap, a clock fault and until when, or no row for how long. The next BREACH or OK
sends one `[EVALUABLE] <rule>`. They carry the rule's name, the causes, times and
counts, and series by their identifying attributes only, through the same notifier. A notice carries the rule's `says`, the values that decided it
(which intervals breached, which series rose, the newest row's time), and the
alerter's own view of the stream: connected or not and since when, and the last row's
time and offset. It carries metric names and numbers only, never a row's body. A series is named by its
metric and the attributes that say which target, Service, pod or container it belongs
to (`names.IDENTITY`); any other attribute belongs to the service that published the
metric and is never repeated. A rules file that cannot be built is refused naming the
rule and the field and the grammar it was checked against, never the value it held.

A notice that cannot be delivered stays pending, in order, and is retried with backoff.
It is never dropped. A rule's notices waiting together collapse, each pair on its own,
to at most four, so an ALARM, OK, ALARM sequence while delivery is down arrives as one
ALARM, and UNKNOWN, EVALUABLE, UNKNOWN as one UNKNOWN.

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
   `control={"replay_end"}`. That offset is its resume point from the moment it is
   chosen, before the subscribe is answered. The broker's `ReplayEnd` mark says where
   the replay stopped. It arrives after every replayed row, and after it no row below
   its `end_offset` is unseen, so a resume never rescans what a filtered replay already
   passed. A broker older than the mark is followed the same way: its replay is over
   when a row at or past the greeting's `end_offset` arrives.
3. Follows live. The resume point moves only when a row has been delivered, or when
   the mark arrives. After a drop at any moment — before the greeting, before the
   first row, mid-replay or live — it reconnects with backoff, 1 s doubling to 30 s,
   at that point, so the cache sees each row once and skips none. It never probes the
   frontier again after a drop: a new seed would start above rows the first would
   have delivered. A refused resume (`ahead`: the stream was recreated; `too_old`,
   `evicted`) starts the bounded replay again.

Each subscription accepted at a new seed starts a new epoch of the window's coverage,
so nothing is complete until the new seed's first row and its `low` have passed. A
resume after a drop continues the same gapless delivery and keeps the epoch. A stream
with no log has no offset to resume at, so every live-only subscription to it is a
new, seeded epoch.

A row that is not a metric data point (a broker or proxy not to trust) is dropped,
counted as delivered, and logged once by its offset. **No log line and no notice holds
a row or a frame**: a failure is named by its kind — the exception's type, a close
code, an `errno`, an HTTP status, a refusal's `why` — and never by an exception's text,
a close reason or a frame, any of which can quote what the peer sent.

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
| A `stale` rule's evidence (memory) | — | one number |
| A `threshold` rule's evidence (memory) | one ring per series: `of + 3 + ⌈max_lag / period⌉ + ⌈2 max_skew / period⌉` buckets by `time_unix_nano` (14 and 11 for the approved rules), pruned by bucket index whatever order rows arrive in; a row whose bucket is already below the ring is dropped as it arrives | `max_series` (64) series, each at most `max_buckets` (256) buckets of `min`, `max` and `last`: 4 MiB at most per rule. A new series past the cap is refused, logged once, and its bucket cannot be decided; a series retires when its buckets leave the ring. A rule whose ring needs more than `max_buckets` is refused at load |
| A stream's coverage (memory) | per epoch | four numbers |
| A clock fault | one ring span | — |
| Rows no rule matches, rows without `streamcast_ts`, clock-fault rows (from `threshold` evidence), rows that are not metric data points | dropped as they arrive | — |
| A replay | — | `replay_rows` (5,000) offsets, and never more than the broker's `max_replay` |
| Pending notices (memory) | until delivered | four per rule |
