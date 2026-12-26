# Changelog

All notable changes are recorded here. Versions follow
[Semantic Versioning](https://semver.org); the format is loosely
[Keep a Changelog](https://keepachangelog.com).

The 0.1.0 entry describes what the library is rather than what changed, since
there was nothing to have changed from. Everything above it is ordinary.

## 0.34.4 — 2026-12-26

### Added

- `just bench-load` runs a real broker and its five supervised roles on two
  CPUs under N publishers, and reports acks, losses, CPU by process and lag
  (AGE-61). A development tool: no distribution changes.
  Measured with it, the whole 0.34.2 release against a checkout with 0.34.3's
  `src/`, with role probes on and off. 100 publishers at 1.3 rows/s
  each, 300 s a run, two runs of each in one session on one 8-core Graviton2,
  broker and roles on 2 of the cores:

  | probes | probe CPU, vCPU | broker and roles, vCPU | ack p50, ms | ack p99, ms |
  |---|---|---|---|---|
  | 0.34.2's, on 0.34.2 | 0.89, 0.84 | 0.11, 0.11 | 12, 11 | 75, 84 |
  | 0.34.3's, on 0.34.3's | 0.03, 0.03 | 0.11, 0.12 | 10, 10 | 24, 22 |
  | none, on 0.34.3's | 0, 0 | 0.11, 0.11 | 10, 10 | 21, 21 |

  Every row was acknowledged. The probe CPU is counted by process; the other
  columns compare whole configurations. The log starts empty, there is one
  stream, and the object store is on loopback, so this does not size a
  deployment.

### Changed

- `buffer.db` reuses freed pages. With at least 8 MiB free, the cleaner vacuums
  when the preflight estimates at most 2 MiB of live pages or when the file
  exceeds twice the peak live allocation seen before the last five productive
  clean passes. This returns space from a large publication outage even on an
  active stream.
  An explicit `vacuum_free_ratio` replaces this heuristic and still uses
  the 8 MiB floor. Appends wait during the live-page copy, which can exceed
  the preflight estimate if a writer refills the buffer before the vacuum locks
  it. A restore from a WAL replica downloads any free pages still in the file.
  At 60 rows/s of 64 KiB each on an 8-vCPU ARM64 host, a policy of vacuuming at
  95% free, from an earlier revision of this change, kept a 27.93 MiB allocation
  through eight publish/clean cycles. The rolling policy returned it to 2.99 MiB
  in an 18.8 ms vacuum, with longest append latency of 19.1 ms versus 9.0 ms
  under the 95% policy.

### Fixed

- The `clean` role frees a log's published buffer rows in paced deletes
  targeting 2 MiB of the oldest eligible rows, including per-column record
  overhead for sparse schemas (AGE-61). It raises that target
  as needed to keep up with appends. After 20 seconds of paced cleanup it
  requests a single delete for the rest of the pass's published prefix, so
  write-lock contention can cause a longer stall without leaving a growing
  cleanup backlog. Staging cleanup stops at the prefix the buffer has cleared.
  In a local comparison on a published 30,000-row log with 1,100 nullable
  strings and one one-byte value per row, the largest paced delete freed
  2.45 MiB with the per-column estimate, down from 39.16 MiB.
  In a 310-second paired ARM64 run with 100-row frames, the old cleaner on
  `main` and the paced cleaner both cleared all five published prefixes.
  They acknowledged 17,901 and 18,835 rows/s, with longest gaps of 1.479 s
  and 0.508 s respectively. The paced cleaner reused a 315 MiB buffer after
  the second minute. In paired 100-publisher runs on the same host, an earlier
  revision of this change and the paced cleaner had ack p99s of 68.9 and
  53.6 ms at 1,040 rows/s, and 192.6 and 150.9 ms at 1,556 rows/s. The longest
  gaps were 0.135 and 0.137 s at the lower rate, and 0.165 and 0.104 s at the
  higher rate. That earlier revision had recorded a 107 ms ack p99 in its first
  100-publisher run at 1,556 offered rows/s with the broker on two CPUs.

## 0.34.3 — 2026-12-25

### Changed

- The role supervisor runs its plan and heartbeat check in a subprocess that
  imports only the standard library, keeping the timeout for a stalled read
  (AGE-61). On the same local arm64 host, median CPU per probe fell from
  1,676 ms to 51 ms and median wall time fell from 1,676 ms to 51 ms.
  One idle `clean` role's process tree dropped from 166.3m to 8.3m CPU
  over a minute at the 10-second probe period.

## 0.34.2 — 2026-12-19

Roll forward only. A stream registered under this release from a storage
profile with any `config` records litelink's whole `LogConfig`, including
`compact_max_files` (null when unset). litelink 0.15.3 and earlier refuse
that key, so the outcome of a rollback depends on the litelink it brings.
0.34.1's image and lock pin litelink 0.15.3, and a broker built from them
fails to start on that registry, for every stream, stopped and retired
records not yet deleted included. `pip install streamcast==0.34.1` resolves
`litelink>=0.15.3,<0.16` to 0.15.4, which reads the records and serves every
stream. Rolling back is still wrong: the image puts litelink back on 0.15.3,
which litelink 0.15.4's note (litelink#247, below) forbids. A record from a
profile without `config` records `config: null` and every 0.34.1 install
reads it.
A patch: the change is additive, with no streamcast API, wire or chart template
change; the registry record gains only litelink's new key, above. Consumers'
pins move only to take it.

### Added

- Require litelink 0.15.4, whose `LogConfig.compact_max_files` passes through
  `Storage.config` and the service TOML's `[storage_profiles.NAME.config]` with
  no code here (#297, litelink#250, AGE-61). On a flushing log, every early copy a
  flushed publish pushes stays published until the in-progress file reaches
  `target_compact_size`, so a stream that takes weeks to fill it publishes one
  file per non-empty flush for weeks, and every catch-up, snapshot and `Live`
  view reads each one. With `compact_max_files=M`, the in-progress file grows once
  M published copies follow it and the next publish swaps it in unfinished, so
  the published table holds at most its finished files plus M + 1: here, 12 flush
  boundaries with M=3 leave at most 4 published files, and 12 with None. The cost
  is one upload of the growing file and one more published commit per growth,
  and retention removes whole files, so an unfinished in-progress file's rows can
  outlive a retention floor until it fills; litelink's `docs/API.md` gives both as
  formulas of the configuration. A profile value seeds only logs created later;
  an existing log keeps its persisted value until `set_config` changes it
  ([`docs/API.md`](docs/API.md#host-policy-and-authorization)). An invalid value is
  refused by litelink when the stream starts, as `transition_failed`, not when the
  profile loads, and the other streams keep serving. The record keeps the storage
  it was registered with, so recovery is to `DELETE` the stream, fix the profile
  and register it again.

### Fixed

- litelink 0.15.4 also stops pyiceberg's own commit retry from landing two files
  for one offset range (litelink#247): every table carries
  `commit.retry.num-retries = 0`, which a writer's open adds to the staging table
  and a publish to the published one, so litelink's retry, which re-runs its
  checks, owns every retry. Do not roll back to litelink 0.15.3 or earlier
  afterwards: they keep the property and would then delete without validation
  until it is removed from every table by hand. Finish a rolling restart rather
  than run mixed versions.

## 0.34.1 — 2026-12-16

### Fixed

- Require litelink 0.15.3, so the seal and compact roles keep up with a backlog
  of small staging files (#295, AGE-255). A seal decoded and rewrote one manifest
  naming every live staging file; the seal role was OOM-killed at 512 MiB with
  ~8,300 of them. A writer's open now gives the staging table a 1 MiB manifest
  target (litelink#244): litelink measured a fresh process sealing five times at
  7,400 files at 438.7 MiB with 0.15.2 and 229–231 MiB once the table is in 1 MiB
  manifests. A table written before keeps its large manifest, and a seal still
  decodes it whole (339 MiB in litelink's measurement), until a compaction or
  eviction rewrites it. A compaction merge planned the whole table once per input,
  so a pass over the backlog outlived its own snapshot and never committed; it
  now reads each input from the file its run names, renews its claim by time and
  commits on a fresh read (litelink#245, litelink#246): litelink measured
  1,183.3 s before and 24.0 s after over 4,001 published seals. A merge whose run
  changed under it without a claim commits nothing and logs a warning rather
  than failing the pass. Nonbreaking patch: no streamcast API, wire, chart
  template or persisted format changes.

## 0.34.0 — 2026-12-05

The new `/stats` retention and filesystem fields and `last_pass.boot_s` /
`kernel_boot_id` are additive API. Nothing is required of existing users for
these additions.

Check storage profile settings before upgrading: `upload_concurrency` must be an
integer from 1–32 and `upload_part_size` an integer from 5 MiB–5 GiB, inclusive.
Invalid values in `Storage.config` or service TOML now refuse startup, even when
opening an existing log previously ignored them. Existing logs keep their
persisted upload policy (4 workers / 16 MiB parts if created with defaults); a
differing profile only warns once at open. To change that policy, stop the broker
and maintenance roles, open the current log with litelink 0.15.2, call
`log.set_config(dataclasses.replace(log.config, ...))`, close it and restart;
follow the [API procedure](docs/API.md#host-policy-and-authorization) and keep the
profile in sync.

The published bucket must have an `AbortIncompleteMultipartUpload` lifecycle
rule to abort incomplete multipart uploads; see [deployment guidance](docs/DEPLOY.md#container-stack).

### Added

- `/stats` reports completed retention age for readable streams under external
  maintenance, preserving each last success in the role status file across sidecar
  restarts within the pod. No-op passes count; failures retain the last success and
  expose only their kind. Age uses the boot clock including suspend, so clock
  corrections cannot hide stale retention. Unknown boot identity or missing/corrupt
  status counts age from stream open.
- `/stats` reports filesystem used, available and capacity bytes per storage profile,
  with one threaded `statvfs` per profile and `df` utilization semantics excluding
  root-reserved blocks. A failed sample omits the profile and logs errno once until recovery.
  Measured in one session on this machine, eight durable streams, external roles,
  one profile, HTTPX ASGI transport, 50 warm-up requests then 500 sequential requests:
  median **0.579 → 1.595 ms**, p95 **0.620 → 2.340 ms**. These are local request
  timings, not network or deployment measurements.

- The watch publisher optionally reads broker `/stats` sources and publishes retention
  age and filesystem bytes/utilization through reusable signal classes. Each source
  is accepted whole; failures and older shapes withhold its rows and the heartbeat.
  Reads use GET without credentials, a 10 s deadline and an 8 MiB response bound.
  Outstanding workers are bounded per source URL. Readable sources publish while
  the sequential reads finish within the iteration cut; a cut pass publishes nothing.
  Signal rule helpers accept windows, attribute scopes and notice text, and build
  stale companions with the same scope. Deployment YAML remains the authority for
  active alerts.
  PR 2 `/stats` timings against the PR 1 head, with the same eight-stream setup:
  median **1.681 → 1.722 ms**, p95 **2.512 → 2.414 ms**. These are local request
  timings from one session on this machine, not network or deployment measurements.
- `/stats` `children.roles.*.last_pass` entries include `boot_s` and `kernel_boot_id`,
  null where unknown. Boot timestamps are comparable only within the same known boot.

### Fixed

- Release preparation checks documented watch install/image versions and the chart
  broker image tag against the release tag before building. Publication instructions
  require a public watch image; CI packaging names all three wheels (#288).
- Periodic completion records preserve a subclass's type and fields through successes
  and failures; age rendering names its boot-clock inputs explicitly.
- Require litelink 0.15.2 for filename-backed uploads with bounded memory
  (litelink#241, AGE-61). A 538,954,194-byte file exhausted the publish role
  with 0.15.1’s whole-file read. Upload settings remain available through
  `Storage.config`, with defaults of 4 workers and 16 MiB parts. Storage and
  TOML loading validate upload bounds before startup; existing logs keep their
  persisted policy and warn once at open on a mismatch. Deployment guidance
  documents the upstream measurement of about 618 MiB reserved address space
  at defaults, distinct from RSS and relevant to address-space caps.

## 0.33.0 — 2026-12-05

Nothing is required of existing broker or client users: their code is identical to
0.32.0.

### Added

- **`streamcast-watch`, a subscriber that alerts on stream rules** (`watch/`, a third
  distribution in the workspace, built on `streamcast-client` and PyYAML only). Each
  `Follower` replays a bounded window of a stream (`replay_rows`, 5,000 offsets below
  the greeting's `end_offset`). It is filtered on the broker to the metric names its
  rules read, then follows live. After a drop it resumes at the next offset, and
  never below the replay's `ReplayEnd` mark, so a resume after a filtered replay that
  matched nothing does not scan it again. The seed is the resume point from the moment
  it is chosen, and the point moves only past a delivered row or to the mark, so a drop
  at any moment, before the greeting included, skips and repeats no row. A refused
  resume (`ahead`, `too_old`, `evicted`) replays a bounded window again. The `Window`
  cache is memory only, holds no rows, and is rebuilt from the stream on every start:
  a cache, not a second copy. Each rule keeps its own evidence of the rows it matches:
  `Stale` one number, the newest `min(streamcast_ts, receipt)`; `Threshold`, per
  series, a ring of `period`-aligned buckets of `min`, `max` and `last` by
  `time_unix_nano`, at most `max_series` (64) series and `max_buckets` (256) buckets
  each, so no rule's traffic can touch another's evidence and nothing is evicted.
  Completeness is tracked per stream on the observation clock, between a `low` edge
  (the rows below a seed) and `high = max_at − 2·max_skew` (the rows not yet
  delivered), from broker stamps with `max_skew` (15 s) counted twice; every row is
  checked against it, and a row beyond it is a clock fault, not evidence. A threshold
  is BREACH, OK only on complete evidence within `max_lag` (300 s), or UNKNOWN;
  UNKNOWN keeps a firing rule firing and restarts its clear timer, and after
  `unknown_after` (20) evaluations sends one `[UNKNOWN]` naming the cause, then one
  `[EVALUABLE]` when the rule can be decided again. A rule whose ring needs more than
  `max_buckets` is refused at load. No log line or notice holds a row or a
  frame; a failure is named by its kind. Rules are a `Rule` base class with `Stale`
  and `Threshold` subclasses, loaded from one YAML file that is checked whole at
  start. The check refuses an unknown kind, a duplicate
  name, `points` outside `1..of`, a duration that is not above zero, an unknown key,
  and a metric name outside OpenTelemetry's instrument name syntax. Each refusal names
  the rule and the field and the fixed grammar, and never repeats the refused value. Any well-formed metric name is accepted: `names` holds the
  watch's own names and is not an allow-list, so a service publishing its own metrics
  is alertable with rule entries alone.
  **Absence alerts:** `Stale` ages a series from the later of its newest
  `streamcast_ts` and the alerter's start. A broker that is down, a follower that
  cannot connect and an alerter restarted with nothing to replay therefore all read
  as stale after the rule's period. The `Alerter` evaluates every 15 s and sends one
  ALARM and one OK per state change, the OK after `keep_firing_for` (5m) of unbroken
  OK. A notice that fails is retried with backoff and never dropped. The
  `Notifier` and `Liveness` seams provide `LogNotifier` and `NoLiveness`; the
  `aws` extra (`boto3>=1.34.41`) provides their AWS implementations. The CLI is
  `streamcast-watch alert --rules PATH --broker URI --notifier log`
  and `spec --stream NAME`. Its first publication is 0.33.0.
- **The OTel metrics schema has one home**, `streamcast_watch.otel.METRICS_SCHEMA`,
  with the `AnyValue`, attribute, id and scope pieces it shares with the log and span
  schemas. `examples/otel/metrics.py` and `common.py` import it rather than keeping a
  copy; the schema is unchanged. The dev group installs `streamcast-watch` from the
  workspace, so a release's allowed `[tool.uv.sources]` now includes
  `streamcast-watch = { workspace = true }` beside the client's.
- **Watch publication in 0.33.0:** the tag builds and publishes all three distributions
  with matching versions and exact client pins, through the existing `pypi` approval
  and trusted publishing. Client uploads precede both dependents. The release also
  publishes `ghcr.io/nhobin219/streamcast-watch` from `docker/watch.Dockerfile`, with
  native amd64 and arm64 builds joined by digest, like the broker. The watch manifest
  digest is printed in `Merge release digests` in the versioned watch image job for
  downstream digest pins.
- **`streamcast-watch publish`, the Kubernetes publisher.** From inside a pod, every
  minute, it lists each target's pods by label and its Services' EndpointSlices and
  publishes one batch of OTel metric rows to a metrics stream:
  `watch.target.serving` (1 when a pod matched and every listed Service has a ready
  endpoint), `k8s.service.endpoint.count`, `k8s.container.restart.count` (from
  `initContainerStatuses` too, where native sidecars restart), and `watch.heartbeat`,
  sent only when every target was read, so an unreadable target (an RBAC 403) reads
  as a silent watch. Its targets file is checked whole at start against Kubernetes'
  name and label grammar. `KubeApi` reads the API with the mounted token, re-read per
  request, and the mounted CA, which it requires; it only ever sends `GET`, and its
  Role needs `list` on `pods` and `list` on `endpointslices`, nothing else.
  Nothing is buffered while the broker is away, a drop is logged once by its kind, and
  each iteration is cut at 45 s.
- **The AWS seam, `streamcast_watch.aws`, behind the `aws` extra and the only module
  that imports boto3:** `SnsNotifier` (`alert --notifier sns --topic-arn ARN`, needing
  `sns:Publish` on that topic) and `CloudWatchLiveness` (`--liveness cloudwatch`,
  `Watch/Alerter` `Alive = 1` with `Alerter = sortie`, needing
  `cloudwatch:PutMetricData`). A failure leaves the seam as the error's class and HTTP
  status, never AWS's message, and no log line holds the topic's ARN. The alerter
  beats only after a tick in which every rule was evaluated and while no notice
  has waited longer than `overdue`. It reads no verdict or broker state: a
  rule's blindness is reported by its `[UNKNOWN]` notice. An undelivered notice
  stops the beat through the pending-notice bound.
- **A restart does not notify twice.** After an ALARM or OK is delivered the alerter
  publishes `watch.alert.announced` (1 or 0, per rule) to the rule's stream, and again
  every minute. A stream is restored only when its replay ends: every rule announced
  FIRING becomes FIRING, so it sends no second ALARM and does send the OK once the rule
  clears. Past `restore_within` (60 s) without the replay's end its rules are evaluated
  in fallback, which publishes nothing; a late replay is reconciled when it ends (an
  undelivered ALARM it repeats is withdrawn; one already delivered is the at-least-once
  duplicate), so a recovery notice is never lost and no 0 covers an unread 1. One
  alerter per stream at a time is a prerequisite. A rule may not be named
  `(watch.alert.announced)`.
- **A `stale` rule restored FIRING stays firing through an unchanged outage.** Its OK
  runs the clear timer only once a row taken after the alerter's start arrives, and a
  `stale` rule whose `keep_firing_for` is shorter than its `after` is refused at load,
  naming the rule and both fields; one with `after` above 5m sets `keep_firing_for`.
- **`streamcast-watch notify-test`** sends one `[TEST]` notice through the configured
  notifier. `--notifier`, `--topic-arn` and `--liveness` default to
  `STREAMCAST_WATCH_NOTIFIER`, `STREAMCAST_WATCH_TOPIC_ARN` and
  `STREAMCAST_WATCH_LIVENESS`, and `alert` and `publish` serve `GET /healthz` on 8080.
- **The watch's image, `docker/watch.Dockerfile`:** both commands, the `aws` extra and
  no broker, user `10001:10001`, read-only root friendly, its Python and uv images
  pinned by multi-platform index digest. The container workflow builds
  and checks it on both architectures for every pull request; the release workflow
  publishes it as `ghcr.io/nhobin219/streamcast-watch`.
- **The watch refuses non-finite numbers at load.** A duration that overflows to
  infinity, one above a year, and a NaN, infinite or overflowing threshold are refused
  naming the field; every `Settings` field is checked finite. An invalid `--notifier`,
  `--liveness`, `--health-port` (checked 0 to 65535), command or extra argument is
  refused without echoing the value. During a clock fault, a breach on held
  `min below` or `max above` rows still fires.

## 0.32.0 — 2026-12-05

### Added

- **Control frames, and the end of a replay.** A subscriber can now tell where
  its replay ends and live delivery begins, including a filtered replay that
  matched nothing, without guessing from the clock. `connect(control={"replay_end"})`
  on both clients offers the WebSocket subprotocol `streamcast.control.1`. A broker
  that selects it lists the kinds it sends in the greeting's `"control"`
  (`Subscription.control_kinds`). It sends `{"control":"replay_end","end_offset":N}`
  once, after the last replayed row and before the first live one. The subscription
  yields it as `ReplayEnd(end_offset)`, in order with the rows. `N` is the greeting's
  `end_offset`: the subscription will receive no row below it that it has not
  already received. A control frame is a JSON object naming its kind, where a row is
  an array, so further kinds come under the same token. Readers skip a kind they do
  not know, and the Python client yields only the kinds the caller asked for. Exports
  `ReplayEnd`, `Control` and `ControlKind` from both packages.
- **Non-breaking.** A subscriber that does not offer the token receives the same
  bytes as before, greeting included; `connect` without `control=` yields `Row` as
  before; `VERSION` stays 4. `ReplayEnd` moves neither `Subscription.offset` nor the
  cursor, and a connection that ends before it never sent it.
- **Upgrade order: brokers first, then turn on `control=`.** A Python client that
  asks an older broker opens as before, with `control_kinds` empty and no control
  item. A browser that offers the token to an older broker has the connection fail
  with 1006: `docs/SPEC.md` §2 gives the reader its fallback, one reconnect without
  the subprotocol.
- **Measured per-row cost** of `Subscription.recv`, in one session on
  linux-aarch64, CPython 3.13.18, as medians of three interleaved runs. Over a
  loopback socket the three are within noise of each other: **19.65 µs** a row on
  0.31.0, **19.62 µs** with this change and no `control=`, and **19.48 µs** with
  `control=`. On the client's own work alone, read from an in-memory connection,
  it costs **1,833 ns** on 0.31.0, **1,973 ns** without `control=` and **2,031 ns**
  with it. That is about 140 ns a row, from the check for a control item in `recv`
  and for a skipped frame in `_take`. Rows still go through `decode` unchanged, and
  a control frame is parsed again only after `decode` refuses it.
- **Interop:** the matrix includes 0.31.0, and a client asking for control frames
  opens against every release in it with `control_kinds` empty and every row.

## 0.31.0 — 2026-12-02

### Added

- **New distribution:** `streamcast-client` provides publish,
  subscribe, local file cursors and wire errors as `streamcast_client`, with only
  `websockets`, `msgspec` and `opentelemetry-api`. `streamcast` includes it at an
  exact matching version and re-exports the same objects; its full `connect`
  retains archive catch-up and remote cursors. Public `streamcast` APIs and wire
  frames are unchanged. The socket connector, publisher, local cursor, wire,
  codec, column parser, filters, errors, metrics and task helpers move to
  `streamcast_client`; archive access and the broker stay in `streamcast`.
  Existing users need no changes: `pip install streamcast` still installs the
  broker, both CLI commands and the full public API.
- **Measured install cost:** in one session on linux-aarch64, CPython 3.13.18,
  uv 0.13.1, with fresh venvs and index-resolved dependencies, the client wheel
  is **63,968 bytes**. Its five-distribution installed set occupies **2.20 MB**
  (2,199,359 bytes), versus **474.86 MB** (474,861,378 bytes, 45 distributions)
  for published `streamcast==0.30.3`. Fresh isolated interpreter imports, dropping
  the first cold run and taking the median of six warm runs, take **54.04 ms**
  for `streamcast_client` versus **423.88 ms** for published `streamcast`.
  The full install measured from #277's two wheels occupies **474.88 MB**
  (46 distributions) and imports in **425.74 ms**. Sizes sum file lengths in
  `site-packages` before importing, excluding the venv interpreter; MB is decimal.
- **Interop:** the matrix includes 0.30.1, 0.30.2 and 0.30.3 brokers and clients.
  Client-only socket tests cover binary publishing, acknowledgements, subscription
  offsets, filters, headers, greeting frontiers and replay refusal details.


### Changed

- The release workflow builds both distributions, checks the tag against both
  versions and the exact client pin, and allows only the client workspace source.
  It tests the client wheel alone and publishes a row from that isolated install
  to a broker installed from both wheels. PyPI uploads `streamcast-client` before
  `streamcast`, with existing files skipped on retry, so a partial upload cannot
  leave the full distribution without its matching client.
- The socket connector takes archive recovery and the remote cursor through
  protocols, so publish and subscribe modules reach no heavy dependency.
  `streamcast.connect` keeps every keyword, default and eager validation,
  including catch-up's `page_bytes` and `page_rows`. The shared publish window
  default lives beside the publisher. The light client boundary changes neither
  the full public API nor the wire.
  The database inbox also uses the full connector, preserving catch-up,
  archive page budgets and remote-cursor options on startup and reconnect.

## 0.30.3 — 2026-12-02

### Fixed

- Durable topics require litelink 0.15.1, which preserves null nested values
  through reads and compaction (nhobin219/litelink#237). Replaying a null struct
  with a required child no longer fails, and compaction preserves null lists
  of structs rather than turning them into empty lists. The dependency floor
  prevents a broker from resolving the affected 0.15.0 release. Upgrading does
  not repair data already damaged by compaction with an earlier litelink
  (nhobin219/litelink#238).

## 0.30.2 — 2026-12-01

### Fixed

- A broker's replay reads its range in pages of at most 16 MiB of Arrow
  (`REPLAY_PAGE_BYTES`), or one row wider than that, rather than in one scan,
  so one subscriber resuming `max_replay` wide rows no longer holds its whole
  range at once (#272). Each page is cut by the bytes of the rows in it: a plan
  query reads every row's offset and Arrow width first, so a page holds no more
  when rows get wider. Each page's DuckDB sort, Arrow batch and dicts are
  released before the next is read, and dicts are built 4,096 rows at a time.
  A `where=` equality or membership term on a string, integer or boolean column
  is also pushed into the plan and the scan; the compiled filter still decides
  every row. Measured on one machine, peak RSS above idle and elapsed, for
  100,000-row replays of a 120,000-row log, and for a log of 2,000 rows of
  ~2 KB followed by 1,000 of ~256 KB:

  | rows | replay | before | after |
  |---|---|---|---|
  | ~1 KB | all | 0.40 GiB, 1.3 s | 0.14 GiB, 1.7–1.8 s |
  | ~1 KB | 2,000 matched | 0.40 GiB, 0.9 s | 0.04–0.06 GiB, 0.2 s |
  | ~8 KB | all | 2.1 GiB, 3.3–3.5 s | 0.30–0.40 GiB, 5.8–6.2 s |
  | ~8 KB | 2,000 matched | 2.1 GiB, 2.2 s | 0.32–0.37 GiB, 0.7–0.8 s |
  | narrow then wide | all 3,000 | 1.2–1.3 GiB, 0.8 s | 0.49–0.56 GiB, 2.2 s |

  The page bounds what a replay holds in Arrow and dicts, not the whole
  process. What remains is mostly DuckDB decoding a 64 MiB Parquet row group
  for each page that reaches into it, per DuckDB thread, and caching what it
  read; `Storage(duckdb=DuckDBPolicy(...))` bounds that. A scan that reaches
  the buffer also registers litelink's whole unsealed tail, shared per handle
  rather than per replay, and bounded by the seal threshold only while a
  maintainer keeps sealing (nhobin219/litelink#235 asks litelink for a capped
  reader).

  **A wide replay is slower**, and that moves the backlog arithmetic. DuckDB
  decodes a row group again for each page that reaches into it, and once more
  for the plan, so 100,000 rows of ~8 KB replay at ~17,000 rows/s, nearly
  twice as long as one scan. A feed above ~1,400 messages/s now fills the
  default 8,192-message backlog during such a replay, where it took ~2,400
  before; size `max_backlog` for the widest rows a stream carries (docs/SPEC.md
  §4, "Sizing"). With a capped `Storage(duckdb=DuckDBPolicy(memory_limit_mib=128,
  threads=1, memory_cache=False))` the 8 KB replay holds 0.14 GiB, where DuckDB
  refused the one scan as out of memory; the narrow-then-wide replay needs a
  256 MiB limit, at which it holds 0.19 GiB and the one scan is refused.

  Pages are separate reads, so eviction or retention can raise the log's floor
  between two of them. A replay that finds it above the start of a page or plan
  ends with 4416 `evicted` at the first offset it did not send, before it sends
  any row of that read, rather than serving past the gap: the subscriber holds a
  contiguous prefix, and its next `recv` raises `NotReplayable` naming where it
  stops, as a refused subscribe does. Frames, the greeting and the refusal are
  unchanged.

- A subscriber that leaves mid-replay has its open page's scan closed as its
  connection ends. Closing the replay did not close the generator under the
  row the broker had pulled to check the log's floor, so the scan waited for
  that generator to be finalized, some loop turns later.

- A bounded broker refused a too-distant subscribe by counting the rows it
  would replay with a query whose answer litelink cast to a caller's column
  named `n`. On a stream with a boolean `n`, every count read as 1, so a
  `max_replay` of any size admitted a replay of any length. The count is now
  selected under the offset column's name, which no caller's column has.

### Changed

- The codec and the `where=` filter compile from a pure-Python reading of the
  stream's JSON Schema (`_columns`) rather than from Arrow, at both ends: the
  broker reads its own greeting's `schema`, as a client does. This is the first
  step towards a client install without pyarrow (#270). Frames, the greeting
  and every schema refusal are unchanged. A `where=` on a struct, list or map
  column is still refused, and the reason now names the kind (`which is map`)
  rather than Arrow's full type.

## 0.30.1 — 2026-11-27

### Fixed

- The broker chart supports `scaleOwner: external` for an operator or controller
  that keeps the live scale at 0 or 1. In this mode Helm never renders `replicas`,
  so upgrades preserve a deliberately stopped broker. An existing claim is
  required to prevent a stray ordinal from getting a new empty volume. The
  default `scaleOwner: chart` retains `replicas: 1`; switching back to it sets
  the scale to 1. Configured `replicas` values other than 1 remain invalid.

## 0.30.0 — 2026-11-26

### Added

- A broker Helm chart runs each maintenance role behind the standard-library-only
  `streamcast-supervise` command. Role failures and failed probes restart the
  child with bounded backoff while its container remains running. Nodes require
  kubelet `singleProcessOOMKill: true` to keep role OOMs from changing pod readiness.

- `StreamHandle.snapshot` accepts `tail_columns`, `tail_filters` and
  `max_tail_bytes` to project, filter and byte-bound broker rows before keeping
  them. Offset and stamp survive projection; discarded rows still advance the
  frontier. Published data, gap refusal and defaults are unchanged. Later
  queries see NULL for omitted tail columns, even before anything is published.
  In one Linux arm64 session, fresh readers of 4/40/400 unpublished 64 KiB rows
  held peak RSS above baseline to 18.7/19.1/19.1 MiB with four small fields;
  bypassing pre-append projection gave 18.8/21.4/43.9 MiB. Reader setup is included.
- Service TOML selects external maintenance with `[broker.maintain.external]`,
  an absolute `run_dir` and distinct storage-profile `groups`. Existing
  maintenance fields remain the policy; omitted external settings retain
  embedded maintenance.
- `TokenFileAccess.from_env` grants control authority to matching Bearer tokens
  from a private token file; other requests retain public data and stats access.
  `streamcast token-file create PATH` creates a private, random token exclusively
  and leaves existing files untouched, without printing token values.

### Fixed

- Container images precompile Python bytecode so concurrent health probes do not
  repeatedly compile dependencies in the read-only runtime.
- External maintenance publishes a serving plan for an empty registry after
  the startup fence, so idle role probes become ready before any stream exists.
  Unchanged serving plans retain their generation; shutdown still fences roles.

## 0.29.1 — 2026-11-24

### Fixed

- Refuse a DuckDB spill leaf that is a symbolic link, equals or contains a
  known storage root or stream home, overlaps a known log directory or local
  published prefix, or is on or inside an existing log identified by `buffer.db`.
  Stream startup and offline operations, maintainer startup, the supervisor's
  initial sweep and obsolete-child cleanup validate before creating or clearing
  spill. Comparisons resolve relative paths and symlinked parents, with an
  identity fallback for existing paths. These checks cover the known-path aliases
  above, not arbitrary storage reachable through the reserved spill namespace.
  Spill namespaces remain exclusively owned scratch space: cross-root symlinks
  inside them are outside that contract and are not generally refused. In
  particular, redirecting `.spill/streams` into another storage root can clear
  that root's stream home and delete its data. Bind mounts and native
  case-insensitive volume aliases are also outside the contract and are not
  reliably refused. Scratch bases inside storage roots and named legacy homes
  can be used subject to the same checks. An uninspectable spill path, including
  a symlink loop on Python 3.11/3.12, remains nonfatal: creation errors are logged
  and serving continues. Budget semantics are unchanged; no wire or format change.

## 0.29.0 — 2026-11-24

### Added

- Optional `Storage.duckdb` reader budgets, accepting a `litelink.DuckDBPolicy`
  or its mapping form, forwarded through stream creation, open, restoration,
  migration and offline operations. Spill uses a separate directory per stream;
  owners create all parents and clear leftovers at start. Failed creation is
  logged without preventing serving. A replay over its allocation or spill
  budget closes that subscription with 1011 `stream unavailable`.
- Flat `Maintain.duckdb_default_*`, `duckdb_retention_*` and
  `duckdb_spill_root` fields, validated at declaration and carried through child
  planning to flat command-line flags, including dedicated maintenance groups.
  Policy changes replace the children. Broker and child startup bind the
  configured module default; retention uses short-lived query roots with the
  external file cache disabled. Obsolete spill directories are removed after
  the owning child is reaped.

### Fixed

- Local published-table retention does not resolve S3 credentials, with or
  without a DuckDB policy. Discovery and post-truncate recount both use the
  table URI to decide whether to install an S3 secret.
- Spill cleanup uses reserved, separate stream and maintainer namespaces,
  preserving stream homes when a spill base is also the storage root.
  Startup sweeps only recognized maintainer spill keys; unrelated entries
  remain untouched.

### Changed

- Require litelink `>=0.15,<0.16` for creation-time DuckDB policies, bounded
  module defaults and scoped `query_once`. Applications capping streamcast's
  minor must opt into 0.29; applications pinning litelink must allow 0.15.
  Existing call shapes remain supported, and DuckDB defaults remain unchanged
  without a policy. No wire or durable-format change. DuckDB pool limits do
  not cap Arrow allocations or total process RSS.
- Replay benchmark, 10,000 rows on the same machine: cold/warm 240.4/74.1 ms
  before, 247.0/74.1 ms after with defaults, and 241.7/76.1 ms with a 64 MiB,
  one-thread reader. This measures the small replay fixture, not large-query
  spill throughput.

## 0.28.4 — 2026-11-24

### Changed

- Require litelink `>=0.14.3,<0.15` for published-file summaries bounded to
  active publish work (litelink#228, litelink#229) and otherwise unused
  S3/FileIO clients released on shared-cache eviction without waiting for
  cyclic garbage collection (litelink#227).
  Applications that pin an older litelink must raise their pin. No API, wire
  or durable-format change. These fixes do not establish an RSS plateau or
  cap the retained buffer during publication stalls (#249, #251).

## 0.28.3 — 2026-11-24

### Fixed

- Recover a running transactional outbox after a Postgres restart during an
  instance resize. Transient connection failures in polling, reconciliation,
  reads and acknowledgements retry under the capped backoff; they no longer
  permanently poison later sends. Enqueues raise their current database error
  during an outage, while permanent sender failures still surface.
  `PostgresStore` reconnects broken connections using the original DSN and
  keywords, resolving the hostname again, without replaying caller blocks.
  A final ACK with a lost COMMIT reply reconciles existing waiters even with
  no rows remaining. Idle recovery resets outage notices and backoff.
  SQLSTATE-less libpq failures have a five-minute retry grace, then surface
  the latest cause with connection-diagnostic guidance rather than hiding
  permanent credential, database or connection-policy failures indefinitely.
  No schema or wire change (#250).

## 0.28.2 — 2026-11-19

### Changed

- Require litelink `>=0.14.2,<0.15` for the deletion veto's manifest walk,
  which avoids allocating whole-history Arrow file statistics during published
  cleanup (litelink#225). Applications that pin litelink below 0.14.2 must
  raise their pin. Sealed rows stay buffered until confirmed publication
  (litelink#216); maintenance tests check retention before publication and
  eviction afterward, and the maintenance documentation describes buffer sizing.
  With maintenance keeping up, default scheduling buffers about 85 seconds of
  arrivals, plus work and upload time. This is a sizing estimate, not a hard cap:
  the buffer is unbounded if publication stalls.

## 0.28.1 — 2026-11-19

### Fixed

- Reuse litelink's bounded FileIO pool when reading published manifest statistics,
  avoiding fresh S3 clients on each retention-bearing `clean-published` pass
  (#243, #245). Metadata remains fresh across publishes. On Linux with cyclic GC
  disabled, 50 no-op passes changed RSS by 5,268 KiB and eventfds from 9 to 209
  before the fix; afterward RSS changed by 1,348 KiB and eventfds stayed at 11.
  The regression allows 2 MiB of RSS allocator variation and no new eventfds.
- Check unpublished S3 metadata with a prefix-scoped listing instead of
  `HeadBucket`, so prefix-conditioned grants work without broader bucket access.
  Missing buckets retain their `FileNotFoundError`; denied listings propagate,
  including when stream names resemble missing-bucket error messages (#242).

## 0.28.0 — 2026-11-09

### Added

- **Delete a stream:** `DELETE /control/v1/streams/{name}` removes its definition from
  the broker; it never deletes its data. Only applied retirements and never-bound
  records whose intent is absent, accepted or failed qualify; a running transition
  returns 409 `transition_running`, any other record 409 `not_deletable`. It requires
  the new `control.delete` action and the exact current ETag in `If-Match`;
  `If-Match: *` intentionally returns 412. Public access does not grant this action;
  host policies
  granting all actions grant it too. The revision high-water mark is unchanged, so stale
  ETags stay fenced after re-creation. Shared ownership locks survive until their last
  claimant is gone. Waiting mutations receive 410 `stream_deleted` without an ETag;
  expired waits retain 202 and their Location subsequently returns 404.
- A data purge is deliberately not offered: removing a deleted stream's storage is the
  host's operation.

- Optional `CreationAuthorization.allows_creation` grants the authenticated
  principal access to the requested storage profile before a new managed
  stream changes the registry. It receives omitted selections as `None`;
  updates retain immutable recorded storage. Hosts using the hook require
  literal profile query spelling. Existing authorization implementations
  keep their two-method contract and profile decoding.

### Changed

- **Breaking (0.28):** new and re-created managed records start at a persistent
  revision high-water mark plus one, rather than always at revision 1. Every
  accepted revision advances the mark atomically; delete leaves it unchanged.
  Stale ETags from earlier incarnations cannot mutate a re-created name. Registry
  v4 requires an explicit `upgrade_registry(config)` before startup; its one-time
  migration fences all existing revisions and keeps a `.v3` rollback backup.
  A completed upgrade is idempotent. Upgrade broker readers before opening v4.

- Reconcile immutable maintenance and replication child identities instead of
  replacing every group. Changed groups stop and reap before replacement;
  unchanged groups survive. Passes start children without waiting for readiness.
  Construction, start and supervision failures retry with 0.5–30 second backoff
  rather than reverting accepted stream transitions. Cleanup reaps processes and
  releases locks even after a supervision task fails.
- Gate each generation's writes only on its WAL-replication sidecar group.
  Maintainers affect readiness telemetry alone. A new generation waits for its
  sidecar's first readiness; later failures fence after the timeout since last
  observed readiness, including during passes. Retries and membership churn do
  not renew grace. Readiness markers are unique per boot and start.
- Add aggregate child convergence counts to `/stats`, safe failure summaries
  to control capabilities, and per-stream `children_ready`.
- Export `Maintenance` and apply `StreamSpec.maintenance` to static and managed
  definitions. Maintenance-only PUTs retain serving generations, writers and
  connections; stopped and retired edits change only the record. Dedicated
  groups inherit null cadences from host `Maintain` defaults.
- Remove `Maintain.dedicated` in 0.28; dedication now requires a declarative
  handle. Validate host cadences as finite positive numbers (`flush_every=None`
  disables forced flush). Registry-backed brokers accept `Maintain(...)` and
  still refuse disabled maintenance.
- Add `max_dedicated=0` admission and the current `dedicated` count to control
  capabilities. New dedications fail with `409 dedicated_limit` at the cap;
  existing dedications, replay, retries and retuning survive a lower cap.
  Non-default definitions require 0.28 readers.

## 0.27.1 — 2026-11-04

### Fixed

- Expand the 0.27.1 declaration reader to accept default `maintenance` in
  specs and pending definition targets, normalize it away before replay
  writes, and retain the old serialized shape and shared maintenance.
  The private model validates strict flags, finite positive cadences and
  dedication; non-default declarations are refused as `invalid_declaration`
  with a message that they require streamcast 0.28. There is no new public
  export. 0.27.0 still rejects an explicit default field; a downgrade needs
  old-shaped active specs and pending targets. Interop with the real 0.27.0
  release passes in both directions: publish, subscribe, published snapshots,
  log takeover, and registry/pending-definition handoffs and recovery.

### Added

- Emit `streamcast.publish.lag` through the OpenTelemetry API only: seconds per
  successfully acknowledged row, tagged by stream, with an explicit 30-second
  histogram boundary. Durable outboxes include time since the stored enqueue;
  plain publications use monotonic submit time. Lost-ACK reconciliation and
  failed replies produce no samples; negative intervals clamp to zero.
- Runtime `opentelemetry-api>=1.30.0,<2`; providers and exporters remain the
  application's responsibility. No public call or stored format changes.

## 0.27.0 — 2026-11-03

### Changed — breaking

- For 0.27.0, managed control is declarative: each stream has one bounded
  pending intent. Mutations wait up to `control_apply_wait_s=10.0`, returning
  200 applied, 202 pending with a stream Location, 500 failed, or 503 unknown.
  Per-attempt waits survive other waiters' timeout/cancellation. Mutation
  responses omit definitions, storage and targets. Equal targets at a current
  ETag join or retry; failed retries preserve the revision and increment the
  attempt. `max_streams=1024` and `max_waiters=256` bound records and waits.
- Replace `POST /streams/{name}/migrations` with `PUT /streams/{name}/schema`.
  Operation lookup and idempotency receipts are removed; `Idempotency-Key` is
  ignored. A stale precondition always returns 412. Recover a lost response
  with GET and target comparison, requiring `control.read` (#215).
- For 0.27.0, `Stream` is a frozen `spec: StreamSpec` / `storage: Storage`
  definition; the runtime class is `StreamHandle`, without a compatibility alias.
  Its factory takes `open(stream, *, initialization="open_existing")`; choose
  `create_if_absent` or `restore_published` explicitly (#205).
- `create_app(streams=...)` takes opened handles. Queue limits and `replicate`
  move from `BrokerConfig` to each handle (or its definition); the broker retains
  its transport ceiling. Direct constructors validate limits by `StreamSpec` rules.
- The static factory requires an absolute storage root and applies the portable
  schema whitelist. Existing paths and data are preserved; callers resolve roots
  before constructing `Storage`. Factory-created handles expose their definition.
- For 0.27.0, replace `BrokerConfig(profiles={name: StorageProfile(...)})` with
  `BrokerConfig(storage_profiles={name: Storage(...)})`. Roots must be absolute;
  replication requires a published prefix. `StorageProfile`, profile revisions
  and `profile_revision_changed` are removed. Empty configuration supplies
  `default` under `~/.streamcast/<broker_id>/`; broker ids follow stream names.
- Control PUT takes a flat `StreamSpec` body with `name`; `storage_profile` and
  `initialization` move to query parameters. Replace keeps omitted values,
  rejects a different profile and ignores initialization. GET/listing returns
  `stream: {spec, storage}` with resolved paths visible to `control.read`.
  Credentials remain host-only; profile discovery exposes storage without keys.
- Registry v3 requires explicit `upgrade_registry(config)` while stopped.
  Individually backed-up and fsynced v1 → v2 → v3 transactions preserve active
  definitions and revisions, fold pending operations into streams, and remove
  receipt/operation history. A failed step is retryable; a completed v3 rerun
  refuses before changing backups. Downgrade restores the matching backup and
  loses subsequent changes (#215).
- Managed opens intentionally accept adopted or restored logs whose stored
  `wal_replication` is enabled under a profile with `replicate=False`, matching
  static handles. Serving emits a warning and starts no WAL sidecar; enable
  replication on the profile or run litestream separately for WAL protection.
- Managed streams use the same definition factory, including `max_publishers`
  and `restore_published`. Recorded storage survives profile edits; current
  profile keys are used on restart. A removed profile observes
  `unknown_storage_profile` rather than silently using environment credentials.
- Replace `Outbox.pending()` with `pending_rows()`; no compatibility alias
  (#195). Callers rename their count query. This API change requires a minor
  release.

### Added

- `StreamSpec` validates portable schema, sort and stream policy settings;
  `Storage` validates absolute roots and replication requirements. Both are
  frozen models that reject unknown fields. Storage credentials are omitted
  from serialization, representation, validation errors and equality. Requires
  pydantic >= 2.11.
  These models prepare the stream definition API for 0.27.0 (#205).

- `inbox(..., on_receiver_error=None)` calls a synchronous callback once with
  the exception when its receiver stores a terminal failure. Recoverable
  disconnects keep reconnecting without notification. Callback exceptions are
  logged without escaping the receiver or replacing its original failure.
- `Outbox.pending_bytes()` reports the pending encoded row text's UTF-8 size,
  and `oldest_pending_age()` reports seconds since the oldest enqueue, or
  `None` when empty. Both read through the outbox's transaction interface;
  the stored rows and schema are unchanged.
- `outbox(backlog_after_s=None, on_backlog_change=None)` reports its starting
  backlog state and age-threshold transitions. Observation continues during
  reconnect backoff and stalled acknowledgements. It never limits, pauses,
  throttles or drops rows; observer errors are logged without failing delivery.

## 0.26.0 — 2026-10-25

### Changed — breaking

- **One broker: `streamcast.create_app(config=None, *, streams=())`**, a FastAPI
  application whose lifespan owns every stream it serves — static streams
  handed to it and, with a registry, streams managed over HTTP — with one
  admission, connection, drain and child lifecycle for both (#194).
  `streamcast.serve`, `streamcast.asgi.asgi` and the `streamcast.broker`
  module are removed, with no compatibility shim. Their settings are
  `streamcast.BrokerConfig` fields: `maintain`, `replicate`, `max_backlog`,
  `max_inbound`, `max_in_flight`, `max_message_bytes`, `stats`, and
  `transport_max_bytes` in place of websockets' `max_size`. `BrokerConfig`,
  `StorageProfile`, `Authorization`, `HistoryGuard` and
  `initialize_registry` are exported from `streamcast`.
  Migrating: `async with streamcast.serve(streams, host, port, **bounds)`
  becomes `app = streamcast.create_app(streams=streams,
  config=streamcast.BrokerConfig(**bounds))` run under uvicorn with one
  worker and lifespan on; a mount enters `app.router.lifespan_context(app)`
  in the host's lifespan, as `async with asgi(...)` did. Transport keywords
  (`ssl`, `ping_interval`, `process_request`, `compression`) become the ASGI
  server's settings and the injected `authorization` policy.
- A broker without a registry is public by default, as `serve` was: its
  policy allows reads, publishes and `/stats`. A registry still requires an
  explicit `authorization`.
- Static streams are now fenced like managed ones: the lifespan claims each
  log's ownership lock, refuses writes until the maintainer reports ready,
  and on exit closes connections, drains the writer and closes the stream.
  Startup fails if the maintainer is not ready within `readiness_timeout`
  (30 s), and a managed stream's transition fences static writes too while
  the shared maintainer group is replaced; `stream.send` raises
  `ValueError("stream unavailable")` meanwhile.
- FastAPI and uvicorn are dependencies; the `asgi` and `broker` extras are
  gone. `docs/BROKER.md` is folded into `docs/API.md` and `docs/SPEC.md`.

- **`inbox(..., initially_paused=)` is removed** (#194). The receiver
  decides startup itself from the durable inbox and the existing bounds:
  at or over `inbox_max_bytes` or `inbox_max_rows` it starts paused, closes
  the checking subscription, and resumes strictly below `inbox_resume_at`
  of both; under them it starts active, the band between the bounds
  included. A caller that stored its own pause flag to pass back drops it.

### Fixed

- An inbox exited or cancelled before its receiver's first turn now closes
  the subscription it opened (#191).
- An inbox whose connection ended while it was receiving waited for low
  water before reconnecting, a pause `paused` never showed. Only a full
  window waits now; any other end counts the window again from the store
  (other workers may have filled it) and reconnects at once, with backoff
  reset only by a row received, not by a connect.
- A store transaction cancelled mid-statement — an inbox's receiver at
  `close` — waits for that statement before letting the next transaction
  in. Postgres answered the next BEGIN with "another command is already in
  progress"; SQLite could leave a BEGIN it never rolled back.
- A publisher sending while the broker fences writes — a stream stopping,
  or its maintainer group being replaced — is closed with 1001 instead of
  each frame being answered `rejected`. An `outbox` treated that answer as a
  poison row and deleted it from the caller's database; it now reconnects
  and resends. Managed streams had this before; static streams gained the
  fence in this release.

- **An outbox no longer drops a row when the broker's commit fails** (#200).
  The broker answers a commit its storage could not make with
  `{"error": "commit_failed"}`, and the client raised it as `Rejected`, so the
  outbox sent the batch again row by row and dropped and renumbered away the
  first row whose resend met the failure as well, as if the schema had refused
  it. The client now raises `CommitFailed`, which is not a `Rejected`, and
  the outbox treats it as an outage: the rows stay pending and are sent again
  under `BACKOFF`.

  **A `publish()` caller sees a new exception type** for this reply:
  `CommitFailed` where it saw `Rejected`. One that catches `Rejected` to drop a
  row and carry on now lets a failed commit propagate instead of losing the
  row; one that retries on a connection error should retry on `CommitFailed`
  too. The wire is unchanged, so servers and clients of any version still
  talk to each other.

### Added

- **`inbox(..., on_pause_change=None)`**, a `Callable[[bool], None]` called
  once with the starting state before `inbox()` returns and then on every
  pause and resume, synchronously in the receiver: keep it quick and
  non-blocking. What it raises fails the inbox. `Inbox.paused` stays the
  read-only current value. This is the only way to observe the state.
- `BrokerConfig(subscriber_yield_every=64)`: the data frames a subscriber
  is sent, across replay and live delivery, before it yields to the event
  loop. 64 was the fixed value; the default is provisional until the
  fairness measurement in #194 chooses one.

## 0.25.0 — 2026-10-24

### Added

- `inbox(..., initially_paused=False)` accepts a caller-owned startup pause.
  True validates the stream identity and resume offset before closing the
  initial subscription and entering the existing receiver wait/resume path.
  Durable rows and bytes are recounted before the first low-water decision;
  both bounds must be strictly below their thresholds. The default preserves
  ordinary startup, with no wire, table or durable schema change.

- `streamcast[broker]`: `streamcast.broker.create_app` serves data WebSockets,
  stats and `/control/v1` through one FastAPI application and one lifespan
  owner (#189). Host-injected authorization and storage profiles separate
  data grants from management and migration grants. The durable registry
  records desired state, operations and principal-scoped idempotency receipts;
  local ownership locks, worker draining and child readiness gate transitions.
  See `docs/BROKER.md` for the complete controller and consumer contract.
  On a shared 2-vCPU VM at source `b70f0c9`, fixed B/M/M/B comparisons
  (two runs per adapter, one pipelined publisher, four subscribers, batches/
  window of 16, all five real maintainers) measured the static and managed
  adapters at 1,381/1,372 rows/s (−0.68%), mean per-run ACK p99 at 351/404 ms
  (+15.20%), and mean peak process-group RSS at 930/937 MiB (+0.82%).
  Extended runs measured 1,367/1,337 rows/s (−2.19%), 395/393 ms (−0.46%),
  and RSS +1.15%. These aggregates meet the approved −10%/+25% limits;
  one adjacent short-run p99 comparison is +25.92%, so the small sample
  does not establish a worst-run tail guarantee and needs operator review.
  Every subscriber received 20,800/155,200 dense offsets in short/extended
  runs, with 19,200/153,600 rows measured after warmup. Each pair used the
  same source, machine, dependencies and workload across the same scheduled
  seal/publish boundary. RSS sums the client harness and descendants,
  counting shared pages per process; durability is local SQLite, without S3
  or replication. Earlier pre-final-retry measurements remain failures:
  throughput −16.8%, ACK p99 +134.1%; exact `ecad510` short reproduction
  measured −5.51% and +61.58%. Shared-VM scheduling is uncontrolled and the
  before/after series is sequential; neither the causal size of the fix
  nor production capacity, mixed administrative traffic or large-history
  admission cost is established. Release and adoption remain gated on
  coverage and owner acceptance.
- Host-injected history guards require an original dense replay prefix and
  a captured historical row before data admission, and reject protected
  migrations before intent is accepted. Already migrated or retained history
  requires a separately reviewed history design.

### Fixed

- Subscriber replay and live pumps yield every 64 frames, so a writable
  transport cannot monopolize the event loop through an entire ready burst.
  A deterministic 512-frame probe schedules a competing task on the first
  send: it runs after frame 64 rather than after all 512 frames, on both paths.
- Cancelled replay scans and stream shutdown join actual blocking workers
  before releasing readers or log handles, including repeated cancellation.

## 0.24.0 — 2026-10-22

### Breaking — upgrading to 0.24.0

- **Replace `Stream.new` with `Stream.open(..., create=True)`** for server
  startup. Plain `Stream.open(...)` requires an existing stream. `Stream.new`
  is removed, with no compatibility alias (#146).
- `create=True` creates only when the stream exists neither locally nor at
  its published prefix. A missing local log with a published replica is
  refused unless `restore=True`, which restores it before opening. Both
  flags default to False; store errors propagate rather than permitting
  creation. Stop the old writer before restoring on another machine.
- `Stream.restore` raises `FileNotFoundError` naming an empty published
  prefix. Published tables without stream metadata are restored from their
  actual prefix, including the earlier layout.
- **No writer lease yet.** `restore=True` does not check whether another
  process still writes the stream: it is only for a machine whose old writer
  is known to be stopped. A writer lease, and `break_lease=` for an explicit
  takeover, follow in the next release (#184).

### Added

- **`max_message_bytes=` on `serve` and `asgi`: a frame limit per stream**
  (#170).
  - **Forms and default.** It takes one int or a map naming every stream, as
    `max_backlog`, `max_inbound` and `max_in_flight` do. Unset, it is the
    `max_size` passed to `serve` if there is one, so existing servers
    behave the same, or 1 MiB (`_limits.MAX_MESSAGE_BYTES`). Passing both is
    refused.
  - **Before, one server-wide limit had to fit every stream.** That was
    websockets' `max_size`: a stream of large rows either raised it for every
    stream on the server, or had its 1.1 MB batches closed at 1 MiB.
  - **Now `serve` sets websockets' `max_size` to the largest stream's
    limit.** A frame over its own stream's limit closes the connection with
    1009, as websockets does, with a reason naming both sizes.
  - **Under `asgi` the ASGI server's own limit still applies first.**
  - A subscriber to rows over 1 MiB passes `max_size` to `connect`, as
    before.
  - **An outbox row over its stream's limit is resent for ever.** The
    sender retries on `ConnectionClosed`, as it already did for a frame over
    the transport's `max_size`. A stream whose limit is set below the others
    makes that reachable at the lower size, so size `SEND_BATCH` and rows to
    fit.

- **`connect(catch_up=True, memory_limit=)`** caps the DuckDB database a
  catch-up reads its gap through (`"1GB"`), as `Stream.snapshot`, `scan`,
  `sql` and `live` already take it (#162).
  - Before, the catch-up's database sized itself at DuckDB's default, 80% of
    what the process may use, so two catching-up consumers in one cgroup were
    allowed 160% of it between them.
  - Passing the keyword was refused by the websocket, from inside
    `create_connection`.
  - A limit DuckDB cannot read is refused at `connect` with a `ValueError`.

### Documentation

- Remove feed-parsing and publisher-column recovery recipes from the README.
  Align delivery guarantees, transactional outbox/inbox lifecycle, published-table
  opening, S3 options on reopen, and per-stream queue settings with the current API.


### Fixed

- **A reopened stream reads its published table with its own `s3_options`**
  (released on the 0.22 line as 0.22.2). `litelink.open` was called without
  them on every reopen, so a server whose streams publish to different stores
  could not restart once a stream had published (`ACCESS_DENIED` on its own
  metadata).
- **Opening a published table reads its manifests, not every data file**
  (0.22.1).
- **A reader that passes no `s3_options` opens a published table again**
  (0.22.3): the manifest read resolves them from the environment.
- **A send on a closing or closed publish connection raises
  `ConnectionClosed`**, the exception a publisher reconnects on.
  - Before, websockets' `send_context` aborted the transport first, and on an
    asyncio transport whose `connection_lost` had already run, the abort
    raised `AttributeError` instead (#106). Any other exception from a
    connection that is no longer open is now raised as the connection's end,
    chained from the original, or as the refusal its close code carries.
  - A send that loses the race with the reader no longer leaves its failed
    reply unretrieved, so asyncio logs no "Future exception was never
    retrieved" (#154).
  - The `IndexError('pop from an empty deque')` in that race was fixed in
    0.23.0; a test now covers it.
- **Starting a stream never replaces what its published prefix holds**
  (#144, #146).
  - **A home that lost its metadata while its logs survived adopts the
    published copy.** Before, `serve`, `migrate`, `retire` and `retain`
    minted a new `stream_id` and uploaded it over the copy, which also
    dropped the copy's sealed logs and manifest. The copy, manifest included,
    is now written into the home and kept. A copy whose live log is not the
    one opened is refused after it is adopted, and the next run opens the
    live log.
    - A recovered stream retirement is preserved by `migrate`, including
      after an interrupted adoption. It serves read-only until an explicit
      revival; creating a writable successor at startup reused acknowledged
      offsets when that revival resumed at the recorded retirement frontier.
  - **`Stream.new` refuses to create a stream where its prefix already holds
    it**: its metadata, its first log's table, or that log's WAL replica. It
    raises `FileExistsError` naming `Stream.restore`.
    - Before, a fresh box with the usual `published=` created an empty stream
      there. Its first `serve` then replaced the published metadata with the
      empty stream's, and litestream shipped the empty buffer as the
      replica's next transaction.
    - A prefix whose table held data was already refused by litelink with a
      `ValueError`. That case now gets the `FileExistsError` too.
    - **A deployment that wipes its disk and calls `Stream.new` on the same
      prefix to start afresh is now refused.** It used to be clobbered
      silently. Restore the stream, or give it a prefix that holds nothing
      of it.

## 0.23.0 — 2026-10-19

Exactly-once publishing and consuming (#152), in three parts:
- the broker dedupes each publisher on its seq (#166);
- an outbox and an inbox in the caller's own database, with a bounded
  receive window (#167);
- a runnable example of both through two crashes (#168).

### Upgrading

**Breaking: the publisher cursor is removed** (#166). `publish(cursor=,
cursor_uri=, s3_options=, upload_every=)`, `Publication.resumed_from` and
`Publication.commit` are gone. They existed only to bound the read-back a
publisher made to find which of its rows landed, and exactly-once publishing
(below) replaces that read-back. The consumer's cursor (`connect(cursor=,
cursor_uri=)`, `Subscription.commit`, `streamcast.Cursor`) is unchanged.
Passing a removed keyword raises `TypeError` when the publication opens. To migrate:

- **A publisher that used the cursor to read back what landed** moves to an
  exactly-once publication on a stream served with `exactly_once=True`.
  Either it numbers its own rows:

  ```python
  async with streamcast.publish(uri, publisher="enricher") as out:
      seq = out.info.publisher.last_seq + 1     # where the broker has it
      await out.send(row, seq=seq)
  ```

  or it lets an outbox in its database number and ship them, in the same
  transaction as its state:

  ```python
  async with streamcast.outbox(uri, publisher="enricher", store=store) as out:
      async with store.transaction() as tx:
          await out.send(row, tx=tx)
  ```

- **A publisher that used it to log progress** reads `info.publisher` on an
  exactly-once publication, or the offsets `send` returns.
- **A publisher that wanted neither** drops the keywords.

**Nothing on the wire changed for a connection that does not ask for
exactly-once.** The protocol stays 4. The greeting's `publisher` key and the
reply's `dup` key appear only on a connection opened with `?publisher=`, so
every other greeting and reply is byte for byte what 0.22.0 sends.
`tests/test_interop.py` passes against 0.19.0, 0.20.1, 0.21.1 and 0.22.0 from
PyPI in both directions, so a 0.23 process goes in one at a time, clients and
servers in either order. A 0.22 server serves a log a 0.23 server deduped,
leaves its table of marks alone, and a 0.23 server reading it again resumes
the dedupe where it was (measured against each release). Upgrade the brokers,
then serve streams with `exactly_once=True`, then opt publishers in one at a
time.

**Requires `litelink>=0.14.0,<0.15`** (its buffer transaction,
`log.transaction()`), up from 0.13.1. An application that pins litelink
itself raises that pin with this upgrade.

**`streamcast[postgres]`** is a new extra: psycopg 3 for `PostgresStore`.
Nothing else needs it, and SQLite needs nothing.

### Added

- **Exactly-once end to end, through the caller's own database** (#167,
  `docs/SPEC.md` §6c). A process's state, the rows it publishes and the place
  it has read to now commit in one transaction of its database:
  - `Store` and `Transaction`, public protocols, with `SqliteStore` (the
    stdlib's `sqlite3`) and `PostgresStore` (psycopg 3, the new
    `streamcast[postgres]` extra). The library creates its four tables
    (`store_ddl(dialect)` for a role without DDL rights): `streamcast_outbox`,
    `streamcast_publisher_state`, `streamcast_inbox` and
    `streamcast_subscriber_state`, the stream leading every key.
  - `streamcast.outbox(uri, publisher=, store=)`: `send(row, tx=)` and
    `send_many(rows, tx=)` enqueue in the caller's transaction under gapless
    seqs, and a sender ships them over an exactly-once publication, deleting
    each on acknowledgement. `landed(seq)`, `flush()` and `pending()`.
  - `streamcast.inbox(uri, subscriber=, store=)`: a receiver writes rows into
    the inbox with the received position; `recv()` and iteration yield
    `(offset, ts, row, tx)` with the row's delete already in `tx`, and
    `recv_many()` yields a batch in one `tx`. Resume is from the received
    position; a new subscriber starts at the latest offset or `offset=`.
  - Consume, transform and publish in one transaction: an inbox row's `tx`
    is the `tx` an outbox `send` takes.
  - **The inbox is a bounded receive window.** At `inbox_max_bytes`
    (`INBOX_MAX_BYTES`, 64 MiB) or `inbox_max_rows` (None) the receiver stops
    and closes its subscription, and reconnects from the received position
    below `inbox_resume_at` (`INBOX_RESUME_AT`, half) of each bound.
  - New errors: `StreamMismatch` (a stream recreated under the same name,
    refused at connect on both sides), `AcknowledgedRowsLost` and
    `StoreBehindBroker` (the sender stops rather than renumber over a hole).
  - New constants: `INBOX_MAX_BYTES`, `INBOX_RESUME_AT`, `SEND_BATCH`.
- **Exactly-once publishing: the broker dedupes each publisher on its seq**
  (#166). A stream served with `exactly_once=True` (`Stream.new`, `migrate`,
  `restore`, or `Stream(..., exactly_once=True)`) takes publishers that name
  themselves, `publish(uri, publisher="enricher")`. Such a publisher numbers
  its rows 1, 2, 3, … with no holes (`send(row, seq=n)`, `send_many(rows,
  seq=n)`, and `submit`/`submit_many`). The broker keeps each publisher's last
  seq and the offset that row got in `streamcast_publishers`, a table in the
  log's buffer, written in the same transaction as the rows through
  litelink's buffer transaction, so the two never disagree. A row at or below
  the mark is answered with its original offset (`{"ok": [...], "dup": k}`)
  and not appended; the next seq is appended; a seq past the next raises the
  new `SequenceGap(expected, got)`, which is deliberately not a `Rejected`,
  with nothing appended and the connection open. The greeting reports
  `info.publisher` (`PublisherMark(id, last_seq, last_offset)`). One live
  connection per publisher id: a newer claim ends the older one with 4409
  (`Superseded`), and its greeting counts every row the older one queued.
  The opt-in is the `?publisher=` query parameter, so a server from before
  this release refuses it at the open with nothing appended, which the client
  raises as `ExactlyOnceUnavailable(why="broker")`; a stream not served
  exactly-once refuses it with 4412 (`why="stream"`). Neither falls back to at
  least once.
- **Exactly-once is best effort across a lost buffer, and documented as
  such** (`docs/SPEC.md` §6b). The marks survive a restart and are carried by
  `Stream.migrate`, through a file beside the metadata
  (`<name>.publishers.json`) so a migration that dies after the retire still
  has them. A restore from a WAL replica brings them back consistent with the
  rows it restored; a restore from the published table alone, or a revive,
  starts with none. The path to real HA is a log on Postgres (#165).
- `DEDUPE_WINDOW` (64) and `MAX_PUBLISHERS` (4,096): the broker caches each
  publisher's mark and its last 64 committed ranges in memory, at most 4,096
  publishers per stream (`Stream(..., max_publishers=)`), least recently used
  out first. The ranges answer a duplicate below the mark with its original
  offset; after a restart such a duplicate is answered with `null`.
- `Publication.send` and its siblings raise the server's refusal
  (`Superseded`, `StreamRetired`, …) when the connection was closed with one,
  rather than the bare `ConnectionClosed`.
- **`examples/outbox_inbox/`** (#168): a producer, an enricher and a consumer,
  each with its own SQLite database, around one broker. The producer dies with
  orders committed and unshipped, and the enricher dies inside its
  consume-transform-publish transaction. Every order still reaches the
  enriched stream and the consumer exactly once.
  `tests/test_outbox_inbox_example.py` runs it.

### Fixed

- **A publish write that failed after the connection closed raised
  `IndexError`** in place of the server's refusal (#167). When a publish
  connection closed, the reader failed and removed every pending reply, and a
  write that raised afterwards popped the now-empty queue. The write's own
  reply is now removed by identity, if it is still there.

## 0.22.0 — 2026-10-18

### Upgrading

**Nothing on the wire or on disk changed from 0.21.1.** This release changes
how a reader reads the published tables (`Snapshot.rows`, which a catch-up
reads through) and adds keywords (`memory_limit=`, `page_bytes=`, `page_rows=`); the greeting, the frames, the refusals and
the files beside the logs are as 0.21.1 writes them. Every pair 0.21.1
supports is unchanged: a 0.22.0 process goes in one at a time, clients and
servers in either order, and `tests/test_interop.py` still passes against
0.19.0 and 0.20.1 from PyPI. It is a minor release because those keywords
are new API.

### Fixed

- **A catch-up holds one page of its gap, not the gap** (#160). `Snapshot.rows`,
  which `connect(catch_up=True)` reads the gap through, ran one `ORDER BY`
  query over the whole range and handed its rows back in batches of a million,
  so the first `recv` waited for DuckDB to read and sort the whole gap and
  then held up to a million rows as Python dicts. It now reads a page to a
  query, each at most `page_bytes` of Arrow (see Added), and steps over a run
  of offsets a table does not hold (a restore fence) with one query instead
  of walking it. Measured on one machine in a 1200 MB scope, a gap read from
  a local table by a catch-up from offset 1:
  - 199,899 rows of 0.5 KB from a 300-file table: 0.21.1 peaked at 671 MiB,
    with its first row after 4.60 s; this release peaks at 487 MiB, its first
    row after 0.09 s. Pages of a fixed 65,536 offsets, measured in the same
    session as this release, peaked at 416 MiB: for rows this narrow the
    default byte budget is a larger page (121,354 rows), and `page_bytes=`
    or `page_rows=` makes it smaller.
  - 1,900 rows of 100 KB, the reader in a process of its own: 948 and
    977 MiB in two runs with every row of the gap in one query, which is what
    fixed 65,536-offset pages do with rows this few; 540 and 504 MiB here.

  A 50-row gap is unchanged (0.08 s, +4 MiB). The connect-time extent query
  (`min`/`max`/`count(*)` over the table's offsets) is unchanged.

### Added

- **`page_bytes=` and `page_rows=` on `connect`, `Stream.live` and
  `Snapshot.rows`**: how much of a gap a catch-up reads in one query.
  `page_bytes` defaults to `streamcast.PAGE_BYTES`, litelink's default row
  group (`LogConfig.target_row_group_size`, 64 MiB of Arrow): the unit a
  published file is sorted and written in, and what a log's compaction holds
  at a time. `page_rows` defaults to None, no row ceiling; a page ends at
  whichever budget it reaches first, and with both None a log is read in one
  query. A budget below 1 raises at the call. Each page is sized from the
  Arrow bytes per row of the page before it, and the first is one offset, so
  a page stays within `page_bytes` while rows keep their width and a row
  wider than the budget is read alone. Where rows widen, the page that meets
  them, and the one after it if it was a mix of widths, exceed the budget by
  the ratio of the widths, up to `page_rows`: a gap that goes from 40-byte
  rows to 10,000-byte ones can put 1.68M of them, 15.6 GiB, in one page,
  where fixed 65,536-offset pages held 625 MiB. A stream whose row width
  can grow by orders of magnitude sets `page_rows=` to cap that. Pages are
  within the budget again once the width stops growing. `Stream.snapshot`,
  `scan` and `sql` do not page and do not take them.
- **`memory_limit=` on `Stream.snapshot`, `scan`, `sql` and `live`**: DuckDB's
  `memory_limit` for the database the reader reads through, in DuckDB's
  notation (`"1GB"`). DuckDB's default is 80% of what the process may use:
  its cgroup's cap under one (960 MiB under `MemoryMax=1200M`, measured with
  DuckDB 1.5.5). A query past the limit spills where it can and raises
  `OutOfMemoryException` where it cannot. Like the cache settings, readers
  asking for different limits read through different databases, and a
  `Live` view's rebases keep its limit. A limit DuckDB cannot parse raises
  where the snapshot opens.

## 0.21.1 — 2026-10-17

### Upgrading

**Nothing on the wire changed from 0.20.1, and no box has to step through
0.20.1.** A 0.19.0 or 0.20.1 process can go straight to 0.21.1, one process at
a time, clients and servers in either order. Every 0.19.0 to 0.21.x server
sends the same greeting: protocol 4, with `metadata` naming the plain
`<stream>.metadata.json` and `metadata_hint` naming the hint. Frames,
publish replies and refusals are unchanged. Measured against the releases
from PyPI by `tests/test_interop.py` (publish, subscribe from `EARLIEST`, and
`Stream.snapshot` of the greeting's metadata, alone and through the broker):

- **0.21.1 client → 0.19.0 server: works.** The client reads protocol 4 or
  5 (`_protocol.ACCEPTED`) and opens the server's `metadata_hint`.
- **0.19.0 client → 0.21.1 server: works.** 0.19.0 accepts only protocol 4,
  which this server still sends, and it opens the plain
  `<stream>.metadata.json`, which this server still writes beside each
  version.
- **0.21.1 client → 0.20.1 server: works**, through the hint.
- **0.20.1 client → 0.21.1 server: works**, through the hint.
- **A 0.21.1 server takes over a stream a 0.19.0 or 0.20.1 server wrote**, in
  place, and that release's clients keep reading it: offsets carry on and
  every row reads back.

The one pair that does not work is unchanged: a **0.20.0** client reads only
protocol 5 and refuses this server (`server speaks streamcast 4; this build
speaks 5`), as it refuses 0.19 and 0.20.1. 0.20.0 is yanked; move any such
process to 0.21.1 first.

The litelink requirement does move: an application that pins litelink
itself below 0.13 must raise that pin with this upgrade (see Packaging).
Boxes on litelink 0.12 and 0.13 read each other's logs: the pairs above run
the older release on its own litelink 0.12.6. They serve a `file://` stream;
none of them publishes to S3.

### Added

- **`tests/test_interop.py`**, the `interop` tier: this build against 0.19.0
  and 0.20.1 from PyPI, each in its own virtualenv. It skips when uv's cache
  lacks them; `STREAMCAST_REQUIRE_INTEROP=1`, set by `just check-all` and CI,
  fetches them and fails if it cannot.

### Packaging

- **litelink 0.13.1** (`>=0.13.1,<0.14`). A table's metadata JSON is fsynced
  before the catalog names it, so a power loss can no longer leave a log that
  will not open (litelink#198). 0.13.0 made `litelink.replication` and
  `litelink.column_ddl` private again; nothing here imports either, since
  0.21.0. An application that pins litelink itself below 0.13 must move that
  pin to install this release.

## 0.21.0 — 2026-10-15

### Removed

- **Breaking: `streamcast.Store`, `StoreTable`, `StoreTransaction` and
  `StreamMismatch` are gone** (#142). The consumer store added in 0.20.2 has
  no user: the deployment it was built for keeps its state in a central
  transactional database instead. A consumer that needs its offset committed
  with its work keeps it in its own database, through `connect(cursor=)`'s
  `commit()` hand-back, as before 0.20.2. `connect(cursor=)`, `Cursor` and
  `cursor_uri=` are unchanged.
- **Breaking: `streamcast.Sidecar` and `streamcast.SidecarUnavailable` are
  private again** (#142). They were exported in 0.20.2 for a process that
  replicates databases without `serve`, which no longer exists. `serve`
  runs the same sidecar as in 0.20.2, including that a widening restart
  never leaves two litestreams on one database, and a missing litestream
  still fails `serve` before it binds.
- **Nothing imports `litelink.replication` or `litelink.column_ddl`**,
  which only the store used, so a litelink release can make them private
  without breaking this one. The litelink floor stays at 0.12.5.

## 0.20.2 — 2026-10-14

### Added

- **`streamcast.Store`, a consumer's state committed with its offset.**
  Exactly-once processing for a consumer of a stream: in one
  `transaction()` it applies a message to its own tables and advances its
  offset in that stream (`tx.advance(stream, offset)`), so a write and its
  offset survive `kill -9` together or not at all. After any crash it
  resumes from `store.offset(stream)`, skipping no message, and `advance`
  only moves forward, so none is applied twice. A position is keyed by the
  stream's name, read from a URI as `connect` reads one, so a broker that
  moves host or port keeps it; the stream's `stream_id` is recorded beside
  it, and another stream under the same name is refused with
  `StreamMismatch` rather than resumed, with `tx.forget` as the way out.
  The state is a local SQLite database of tables declared in JSON Schema,
  as a stream's schema is (`StoreTable`), the source of truth, with a
  litelink log's column type checks. `Store.new` is create-or-open, as
  `Stream.new` is, and a store that exists must be declared exactly as it
  was created: every difference is refused and named, additive ones
  included. Changing a declaration will be `Store.migrate` (#147). So that
  it also survives losing the machine, it replicates the way a log does and never runs litestream itself: `write_replication_config()`
  writes the config a `Sidecar` runs, `flush(socket=sidecar.socket)` ships
  through that sidecar and raises when none answers, and `Store.restore`
  brings the database back onto a machine that has none. Ported from
  litelink's `Store` design, which moved here: a position in a stream is a
  consumer's concept, and litelink keeps only the primitives it is built on
  (`litelink.replication`, `litelink.column_ddl`). See SPEC §8c.
- **`streamcast.Sidecar` and `streamcast.SidecarUnavailable` are public.**
  A process with litelink databases to replicate and no `serve` runs the
  same supervised litestream `serve` does: one process for every database,
  a lock per database, standby, restart with backoff, and death with its
  parent.
- **`Sidecar.of(configs, *, binary=None, s3_options=None)`** builds one from
  config files litelink wrote, a log's or anything else's. `Sidecar.new` is
  `of` on each log's config. `of` refuses a config given twice and two
  configs in one directory, which would share one lock so the second would
  never replicate (`ValueError`); and a missing binary or a control socket
  path over 100 bytes (`SidecarUnavailable`), before anything starts.
- **`Sidecar.socket`: one control socket for the merged process**, at
  `control.sock` in its working directory. `litestream sync -wait -socket
  <it> <database>` flushes any database it replicates. A stale socket file
  is removed before each start.

### Fixed

- **A widening restart no longer runs two litestreams on one database.**
  When a freed log is picked up, the running litestream is stopped and a
  wider one started. One that outlived the 10 s grace was left running
  beside its replacement, both replicating every database it had. It is
  now killed and reaped first.

### Packaging

- **litelink 0.12.5.** `Store` is built on `litelink.replication` and
  `litelink.column_ddl`, the public replication primitives and column DDL
  that release added.

### Changed

- **The store's constructors are `Store.new` and `Store.restore`, and
  opening a store no longer changes its declaration.** The store has never
  been released, in streamcast or in litelink (its design reached neither's
  PyPI), so no published version behaves otherwise. This is recorded for
  anyone who built on this change's earlier heads, where `Store.open(root,
  name, ...)` created or opened a store and applied a new table or a new
  nullable column on the way. `Store.new(name, root=..., ...)` takes its
  place: the same create-or-open, the name first, as `Stream.new`, with no
  automatic migration. Any difference from the recorded declaration is
  refused and named. `Store.restore` and `Store.replication_config_for`
  take the name first too.
- **A server's litestream listens on a control socket** in its temporary
  working directory. Before, the merged config dropped every socket.
  Nothing else about `serve(replicate=True)` changes.
- **A sidecar's locks are keyed by config path, not by log name**, so two
  logs named alike under two roots in one sidecar are both claimed.

## 0.20.1 — 2026-10-13

### Fixed

- **Clients and servers upgrade one at a time again** (#135). 0.20.0 moved
  the greeting to protocol 5, so a 0.19 client and a 0.20.0 server, or the
  other way round, refused each other at connect, publishers included, and a
  deployment had to upgrade every process at once. Now:
  - **A client reads protocol 4 or 5**, and `info.metadata` is the best URI
    the server gave: the hint, `metadata_hint` from a 4 server or `metadata`
    from a 5.
  - **A server sends protocol 4 again**, with a plain `metadata` and the
    hint as `metadata_hint`, and writes the plain `<stream>.metadata.json`
    and `<stream>.manifest.parquet` copies again. `serve` puts back any copy
    0.20.0 deleted.

  A 0.20.1 client works with a 0.19, 0.20.0 or 0.20.1 server, and a 0.20.1
  server with a 0.19 or 0.20.1 client. A 0.20.0 client reads only protocol 5,
  so it still refuses a 0.20.1 server, as it does a 0.19 one. **Upgrade
  clients to 0.20.1 first, then servers**, one process at a time. A later
  release moves servers to protocol 5 once clients read it.

## 0.20.0 — 2026-10-12

### Changed

- **Breaking: the greeting's `metadata` names the hint, and the protocol is
  version 5** (#124). `metadata` is now the URI of
  `<stream>.metadata/version-hint.text`, which names the stream's current
  metadata version, and `metadata_hint` is gone. `Stream.metadata_uri` names
  the hint too, and `Stream.metadata_hint` is gone. A client from before
  refuses a version-5 greeting, saying which version each side speaks, rather
  than reading the hint as metadata: upgrade clients with the server.
- **Breaking: no plain `<stream>.metadata.json` or `<stream>.manifest.parquet`
  is written**, locally or under the published prefix. Each version names its
  own manifest beside it. A stream from before 0.18 is read from its plain
  files until its first version is written, at its next `serve`, and that
  commit deletes them, so nothing is left to show a reader the stream as it
  was. Tooling that reads those files reads the hint instead.
  `Stream.snapshot` and `connect(metadata=)` still take a
  `<stream>.metadata.json` URI, and read it through the hint beside it.
- **`serve`'s sync and `Stream.restore` read the published side's current
  version through its hint**, not a plain copy.


### Added

- **Time-based retention, off unless set** (#118).
  `Stream.retain(name, *, root, max_age)` records a window in the stream's
  metadata, and the maintainer drops rows older than it, by `streamcast_ts`,
  from every log of the stream: the live one and every retired one, including
  one that is now only a published table. The floor is the smallest offset
  newer than the cutoff, so a clock that stepped backwards never drops newer
  rows. Each pass has two halves: the floor is published first, in a new
  metadata version that drops retired logs wholly past the window, so readers
  stop seeing those rows at once; an hour later the files are deleted and
  truncated, so a reader that resolved the stream before has finished. The
  pending half is recorded in the metadata and survives a restart. A catch-up
  below the floor is refused with a message naming retention.

### Fixed

- **`offset=EARLIEST` with `catch_up=True` takes everything the published
  tables hold** (#128). It used to ask them for offset 0, find their floor at
  1, and refuse with the stream's first row reported lost, so a consumer
  with no resume point of its own could never catch up once the stream
  outgrew `max_replay`. It now starts at the tables' floor, wherever that is.
- **A stream's `S3Options` reach `serve`'s subprocesses.** The maintainer
  roles and the litestream sidecar open the logs themselves, and resolved
  credentials only from their environment, so explicit options given to
  `Stream.new` reached the server and nothing else. A stream on a MinIO or
  rustfs endpoint, or with keys from a secrets manager, uploaded its metadata
  but was never published, cleaned up or replicated. Each child is now
  started with the stream's options as the `AWS_*` and `LITESTREAM_*`
  variables, laid over the server's environment, and streams with different
  options get processes of their own. A migration's or retirement's
  litestream gets them too.

### Packaging

- **litelink 0.12.4.** A failure inside a claim's commit now raises its real
  error and orphans no claim (litelink#187). Before, a stop signal landing
  there could reach the maintainer as an error it caught and retried, and
  the claim refused every overlapping pass for 30 s.

## 0.18.0 — 2026-10-10

### Added

- **A stream's metadata is versioned behind a hint, so readers can cache it**
  (#123). Each change writes an immutable `<stream>.metadata/<n>-<id>.metadata.json`
  and its manifest, then rewrites `<stream>.metadata/version-hint.text`, keeping
  the last ten versions, locally and under the published prefix. The greeting
  gains `metadata_hint`. A reader opens the hint, and reads each version and
  manifest once per process, per set of credentials, so reopening a stream (a
  `Live` view every few seconds, a loop of snapshots) costs one small GET
  rather than two of 1–17 KB. `metadata` and the plain `<stream>.metadata.json`
  stay for readers from before; #124 removes them. A stream from before gets
  its first version at its next `serve`.

### Changed

- **A new stream lives in a directory of its own**:
  `root/<stream>/<stream>.metadata.json`, its manifest, and one directory per
  log, `root/<stream>/<stream>/` and `root/<stream>/<stream>-v2/`; and under
  `<published>/<stream>/` when it publishes to S3. A root serving many streams
  lists one entry per stream. **A stream never changes layout**: one created
  before keeps the layout it has, through migrations, restores and
  revivals, and a new one stays in its own directory. Which one a stream has
  is read from what is on disk, or from where `restore` finds its metadata.
  To move a stream to the new layout, create a new one and `Stream.ingest`
  the old one's rows into it. Tooling that globs `root/*.metadata.json`
  finds only streams created before.
- **litelink is `>=0.12.3,<0.13`.** 0.12.1 adds `truncate(below=offset)`,
  the way rows leave a log's published table, and 0.12.2 writes seals under
  a log's `data/sealed/`; files sealed earlier stay where they are. Tooling
  that matches published paths by prefix should expect both places. 0.12.3
  truncates and deletes a retired log from its published table alone, and
  reads each immutable Iceberg metadata file from object storage once.

## 0.17.0 — 2026-10-09

### Changed

- **litelink is `>=0.12.0,<0.13`, and with it pyarrow 21 or later.**
  litelink 0.12 writes a small object to S3 in one request rather than three,
  and batches published snapshot expiry into about one commit per quarter of
  `published_snapshot_retention`. For a log flushed every `flush_every`, that
  is about a third of the write requests 0.11 made.
- **streamcast's own small S3 writes are one request too.** A remote cursor
  upload (every 30 s per consumer that has one), `metadata.json` and the
  manifest went up as a three-request multipart upload, as litelink's did;
  they are now one `PutObject`.

### Fixed

- **`catch_up=True` applies `where=` to the rows it reads from the published
  tables** (#114). The server filters what it sends, live and replayed, but a
  catch-up's rows never pass through it, so a `where={"recipient": me}`
  subscriber was handed every row in the gap after an outage longer than
  `max_replay`. The client now applies the same predicate there, compiled as
  the server compiles it — a binary column's value decoded to bytes — and a
  filtered row still moves the catch-up past it. A `Stream.live` view with
  `where=` held those rows in its tail after a reconnect too; its queries
  filtered them out, but they counted against `max_tail`.

## 0.16.0 — 2026-10-07

### Added

- **`Stream.ingest(name, source, *, root)`** loads an Arrow table or batch
  reader into a stopped stream with litelink's `ingest`: straight to Parquet,
  skipping the buffer — 2.1 million rows a second end to end, measured on 50
  million trade-like rows on two vCPUs, at about 1 GB of memory. The
  rows take the next offsets at the end of the current log and are returned
  as `(start, end)`. `streamcast_ts` is stamped with the load time, and a
  source carrying it is refused; a source that does not match the schema is
  refused before any offset is reserved. Run with the server stopped, as
  `migrate` and `retire` are: loaded rows are never fanned out, so a live
  subscriber would see a gap. A retired stream raises `StreamRetired`.
- **`IngestFailed`**, raised by a load that fails. litelink commits a load as
  it goes, so it says what landed — the source's first `rows_loaded` rows, at
  `loaded` — the gap left by files never committed, and, when a value was
  refused, the source `batch` and `row` that was. Located only on failure,
  by checking again the batches litelink had been reading; a load that
  succeeds pays nothing for it.

### Changed

- **litelink is `>=0.11.0,<0.12`.** litelink 0.11 sizes compacted files on
  disk (512 MiB by default) and streams compaction, bounds each log's staging
  table at 4 GiB by default (`staging_max_bytes`), and publishes only finished
  files unless asked to flush. streamcast sets none of its config: a log
  created without `config=` takes litelink's defaults, and an existing log
  is upgraded as litelink's changelog describes — including a one-time re-cut
  of what its staging table holds into 512 MiB files.
- **The maintainer flushes seals and publishes every `flush_every`** (new on
  `Maintain`, 60 s by default). Under litelink 0.11 a plain `publish()`
  pushes only finished 512 MiB files, so without it the published table —
  what catch-up, snapshots and `Live` read — would trail the writer by days
  on a modest stream, with every row in between on one machine only. Once
  per interval the seal role passes `flush=True` and the publish role does
  too a few seconds later; every other pass is unflushed, so files still end
  up at litelink's targets. The flushes fall on wall-clock multiples of the
  interval, so the two processes agree on them across restarts. Without WAL
  replication this interval is the RPO. `flush_every=None` never flushes.
- **A graceful stop flushes what this machine holds.** `close()` stops the
  seal role (which seals with `flush=True` on the way out), then the publish
  role, which now publishes with `flush=True` on the way out too, then the
  rest. The publish role gets 20 s, the others 5 s. `serve` keeps taking writes until they
  are done, and stops listening after; rows written meanwhile miss the flush
  and stay on disk.

## 0.15.0 — 2026-10-06

### Breaking

- **`Snapshot.sql`/`scan` and `Live.sql`/`scan` return a `Reader`** (#108), not a
  `pa.Table`. `await snapshot.sql(query).read_all()` is the table, as before;
  `async for batch in snapshot.sql(query)` streams the result a
  `pa.RecordBatch` at a time (`batch_size=`, 1,000,000 rows by default), so a
  result larger than memory can be read — which offsets cannot page, since a
  `GROUP BY` or a join has no offset order. Each reader runs its query once,
  on a DuckDB cursor of its own, in a worker thread, and is valid while its
  snapshot is open: a batch asked for after it closed raises. A `Live` reader
  keeps the view as of the call, and a rebase keeps the base it reads open
  until it is done. `Stream.sql` and `Stream.scan` return one too, as
  litelink's `scan` and `sql` return a reader, and are no longer `async`: the
  reader opens a snapshot of its own at its first read, where a refusal is
  raised, and closes it once it is done.

### Fixed

- **`Snapshot.rows` no longer stops early when the snapshot is queried
  meanwhile** (#108). Each log's rows streamed on the snapshot's shared DuckDB
  connection, and any other query on that connection ended the stream at its
  next batch boundary, exactly as if the log had ended: a snapshot queried
  while its `rows` were read delivered 1,000,000 of 1,500,000 rows, and
  reported success. Each stream now reads on a cursor of its own. Catch-up was
  not affected: nothing else queries the snapshot it reads. Two `sql` calls at
  once on one snapshot also shared its view `log`, and now do not.

### Changed

- **litelink is `>=0.10.2,<0.11`.** 0.10.2's `retire` no longer walks every
  manifest, which `Stream.retire` runs, and its publish re-applies the
  published table's metadata properties.

## 0.14.1 — 2026-10-04

### Fixed

- **`EARLIEST` on a log that holds nothing yet no longer loses rows.** The
  server refused it as `NotReplayable("empty")`, and a client that then
  subscribed "from now", as the message advised, missed any row committed
  between the refusal and the second subscribe. `EARLIEST` now starts at the
  log's first row: a replay from the frontier read before the subscriber joins,
  which carries any row committed in between. A client still understands
  `empty` from an older server. Found as an intermittent CI failure in the
  keyed-table example, and the same race was in `Stream.live` at open.

- **`recv_many` and `batches` cost less per row than `recv`, as documented.**
  Each row added to a batch started a task and gave the loop a turn to learn
  whether it had arrived: 10.6–13.9 µs of client CPU a row, against `recv`'s
  ~2.5. It now looks at `websockets`' queue of received frames instead, and
  costs 1.3 µs a row against `recv`'s 1.45. Rows from the socket are no longer
  read ahead between batches; a catch-up still reads one ahead.
  - **`websockets` is capped below 18:** that queue is private API.
    `tests/test_batches.py` checks its shape against the installed release, so
    raising the cap is a matter of that test passing.

## 0.14.0 — 2026-10-04

### Added

- **`Stream.retire`** (#96): finish a stream for good.
  - **What it does:** publishes every row (including the trailing run a plain
    `publish` holds back), retires the log in litelink, and records the
    retirement in `metadata.json`, locally and beside the tables.
  - **Read-only from then on:** a retired stream is still served. Subscribers
    replay and catch up from the published table. A local `send` raises
    `StreamRetired`, a publisher is refused with the new close code 4410, and
    it gets no maintainer or sidecar.
  - **Undoing it:** `Stream.restore(..., revive=True)`, on any box, continues
    it on a new log at exactly the retired end, losing nothing.
  - **Older builds refuse it:** a retired stream's `metadata.json` is version
    3, so an older streamcast refuses it instead of quietly starting a new log.
- **`Stream.restore(replica_reserve=, published_reserve=)`**, litelink's offset
  fences, passed through.
- **`Stream.restore(schema=, sort_by=, config=)`.** The restored log's shape
  comes from the stream's metadata by default: its exact schema (binary
  encodings and system columns included, which an Iceberg schema doesn't keep)
  and its `sort_by`. litelink 0.10.1 checks them against the replica or table,
  and needs them for a table no 0.10 publish stamped. `schema=` and `sort_by=`
  override, or cover a stream whose metadata predates recording them.
  `config=` sets the restored log's policy, and the new log's on `revive=True`.
- **`metadata.json` records each log's `sort_by`.** `serve` fills it in for an
  existing stream from its open live log; a log not on the machine stays
  unknown (`null`).

- **litelink's read-cache settings on every reader of the published tables**
  (#77): `memory_cache`, `disk_cache`, `cache_key` and
  `disk_cache_volume_limit` on `Stream.snapshot`, `scan`, `sql` and `live`:
  the reads that repeat. Not on `connect`, whose catch-up reads its gap once.
  - **litelink's defaults:** memory on, disk off.
  - **The key is the caller's:** relative to litelink's cache root, absolute,
    or its `default`. Nothing is keyed automatically.
  - **Separate databases:** readers with different settings read through
    different DuckDB databases.

- **`Subscription.recv_many(limit=500)` and `Subscription.batches(limit=500)`**
  (#86): a subscriber's version of group commit.
  - **What a batch holds:** at least one row, then every row already on the
    connection, up to `limit`. It never waits for more. A consumer that keeps
    up gets small batches at `recv`'s latency; one that falls behind gets
    everything that queued, and catch-up batches come full.
  - **The same guarantees as `recv`:** the same rows in the same order, with
    the same offset check.
  - **The cursor:** it counts a batch as handled when the next is asked for,
    so the automatic save is now right for batching consumers.
  - **A connection that ends mid-batch:** the rows before the end are
    returned, and the refusal is raised next, naming the last row delivered.
  - **No new buffer:** one row at most is read ahead, outside `websockets`'
    own bounded queue.

- **Metrics in the OTel example** (`examples/otel/metrics.py`):
  - **`StreamMetricExporter`**, an OTel metric exporter that publishes each
    collection to a stream, one row per data point. It covers sums, gauges
    and both kinds of histogram, with exemplars kept, so a metric leads to
    the trace it measured.
  - **Delta temporality** for counters and histograms, so a window's total
    is a `sum()` over the stored table.
  - **The services record metrics:** an order count by outcome and
    `http.server.request.duration`.
  - **`otel/export.py` re-exports metrics as OTLP**, and **`just demo otel`
    shows them in otel-gui's Metrics tab.** The dashboard moves to otel-gui
    3.0.0, the first release that accepts metrics.

### Changed

- **BREAKING: `serve` and `asgi` no longer take `publish=`**, and every served
  stream takes publishers. Whether a stream can be written is the stream's to
  say: a retired one refuses publishers with 4410. A call passing `publish=`
  raises `TypeError`. There's no authentication yet, for readers or writers,
  so a reachable port is a readable and writable one, as it was for readers
  already.

- **`Stream.restore` works on a stream that never had WAL replication.**
  litelink rebuilds the log from its published table when there's no replica,
  fenced 2^40 above what the old log last recorded issuing (litelink#144).

- **litelink 0.9** (`>=0.9.0,<0.10`), for `litelink.current_metadata`.
- **A published table's current metadata is resolved outside DuckDB**, with
  `litelink.current_metadata`. Through a disk-cached connection,
  `version-hint.text` pinned a reader to the first snapshot it saw
  (litelink#141, fixed in litelink 0.9 by that function). Every file the hint
  names is written once and caches safely.

- **The one-shot OTel demo runs without a maintainer**, as the migration demo
  does. Its maintainer processes were still opening the logs when the run
  ended, and cost it several seconds: `demo.main` took 3–11 s with them and
  about 1 s without.
- **The OTel exporters reconnect after a dropped connection.** They used to
  hold one publication for the life of the process, so a broker restart
  ended a service's telemetry for good, silently. Each exporter now takes a
  `common.Publisher` with the stream's URI: it connects on the first batch,
  drops a connection that fails, and the next batch connects again. A
  failed batch is still dropped rather than raised, so telemetry never fails
  the application. One line is printed when telemetry starts being dropped
  and one when it is published again.

## 0.13.1 — 2026-10-03

### Changed

- **Python 3.14 support.** `requires-python` is now `>=3.11,<3.15`, and
  litelink `>=0.8.1,<0.9`, the release that opened 3.14. CI tests the floor
  and the top of the range, 3.11 and 3.14.
- **litelink 0.8.1** (`>=0.8.1,<0.9`). Two of its fixes reach streamcast:
  - **One S3 client per process.** A reader that reloads the published
    tables (`Stream.live`, `Stream.snapshot`, catch-up) no longer builds a new
    S3 client per load. On 3.14 those piled up to over a thousand idle
    connections.
  - **Offline credential chains.** S3 reads with credentials from a profile,
    instance metadata or SSO no longer download DuckDB's `aws` extension on
    first use, or fail offline as "no S3 credentials".

## 0.13.0 — 2026-10-03

### Changed

- **litelink 0.8** (`>=0.8.0,<0.9`). Its one change, `ingest()` no longer
  pushing a short tail on a log without `wal_replication`, does not touch
  streamcast, which does not call `ingest()`.
- **The server pipelines a publisher's frames.** Each is checked and queued
  for the writer as it is read, without waiting for the one before it to
  commit, and answered in the order it arrived; a refused or failed frame is
  answered in its place and the rest carry on. `serve(max_in_flight=64)`
  (and `asgi`) bounds the replies one connection may be owed, past which the
  server stops reading it.
- **BREAKING: `max_backlog` moves from `Stream` to `serve` and `asgi`.**
  `Stream(max_backlog=)` and `Stream.new(max_backlog=)` are gone; pass
  `serve(..., max_backlog=)`. A queue bound is the serving process's
  setting, not the stream's, so it now changes with a restart without
  touching the code that builds the streams. `serve` and `asgi` take each of
  their bounds — `max_backlog`, `max_inbound`, `max_in_flight` — as one int
  for every stream, or a map from stream name to int that must name exactly
  the streams served; a missing or unknown name, or a bound below 1, raises
  `ValueError` at the call.

### Added

- **`max_inbound`** on `serve` and `asgi` (65,536 rows by default): rows a durable stream may have
  queued for commit, across all its publishers, before a send waits. The
  broker's memory bound when its disk falls behind — at the bound a local
  `send` waits and a remote publisher's connection stops being read, so TCP
  holds it back; nothing is refused.
- **`max_tail`** on `Stream.snapshot`, `scan`, `sql` and `live`
  (1,000,000 rows): what a reader holds from the broker that the published
  tables do not. A snapshot past it is refused and a live view stops, each
  saying publishing is behind, rather than running out of memory waiting on
  a stalled publisher.
- **`Publication.submit(row)` and `submit_many(rows)`**: publish without
  waiting for the acknowledgement. Each returns once the frame is written,
  with a future of the offsets that resolves once the rows are durable. Up
  to `max_in_flight` (`publish(max_in_flight=64)`) are unanswered at once,
  and the server groups what arrives while a commit is in flight — measured
  8,198 rows/s from one publisher against 998 with `send`, which still waits
  for each. `close()` waits for the acknowledgements still owed.

## 0.12.0 — 2026-10-03

### Changed

- **A durable `send` commits on a writer thread of the stream's own**, not
  on the event loop every stream shares. A SQLite commit and fsync ran on the
  loop, so one busy stream stalled the whole broker — measured, a publisher
  sending in a loop kept the loop from running at all for the 3 s it ran,
  and a burst stalled it for up to 71 ms. Streams now commit in parallel,
  and the loop is free while they do. Offsets, order, durability before
  broadcast and the subscribe partition are unchanged. A single publisher
  sending as fast as it can pays a thread hop each way: about 800 rows/s
  where it was about 1,500, at the cost of everything else on the broker.

### Added

- **Group commit, on by default** (`group_commit` on `Stream`,
  `Stream.new`, `Stream.restore` and `Stream.migrate`): sends from several
  publishers that queue behind a commit share the next transaction —
  measured 4,232 rows/s from 8 publishers against ~1,300. Each send's rows
  stay adjacent and every row is durable before its send returns; a lone
  publisher never waits for a group. `group_commit=False` makes each `send`
  or `send_many` its own commit. The greeting's new `group_commit` field
  says which a stream makes; a greeting without it means each send commits
  alone.

## 0.11.0 — 2026-10-03

### Changed — breaking

- **litelink 0.7** (`>=0.7.0,<0.8`).
- **`s3=` is now `s3_options=`** everywhere streamcast takes credentials,
  matching litelink: `Stream.new`, `Stream.restore`, `Stream.migrate`,
  `Stream(...)`, `Stream.snapshot`, `Stream.scan`, `Stream.sql`, `Stream.live`,
  `connect` and `publish`.
- **`Stream.restore(hydrate=)` is gone**, with litelink's `hydrate()`. A
  restored stream's staging table comes back empty; serve its history from
  the published table with `replay_published=True`.
- **The maintainer is litelink's five-process split.** `serve` (and `asgi`)
  start one subprocess per role — `seal`, `compact`, `publish`, `clean`
  (`evict()`, `reclaim("buffer")`, `reclaim("staging")`, `sweep("staging")`)
  and `clean-published` (`reclaim("published")`, `sweep("published")`) —
  each covering every log, where one process ran everything. A minute-long
  push never delays a seal; the cost is five interpreters (~150 MB each)
  where there was one. `Maintain`'s `maintain_every` is replaced by one
  cadence per role: `seal_every` 0.25 s, `compact_every`, `publish_every`
  and `clean_every` 10 s, `clean_published_every` 60 s. `clean` is what
  deletes buffer rows already in staging, which `seal()` and `publish()` no
  longer do. A pass that fails waits its full interval before the next.
- **litestream is opt-in: `serve(replicate=True)`**, where it ran by default
  for logs with `wal_replication`. Such a log served without it gets a
  `UserWarning` naming it, at every start.

### Changed

- **A migrated stream's retired logs are no longer handed to the
  maintainer.** `retire()` published, evicted and swept them completely, and
  litelink refuses them a writer, so each role only printed "cannot open"
  for them. One exception: the `publish` role retires, through litelink,
  any old log a migration before streamcast 0.10 only sealed. With no
  archive such a log was never published, and snapshots, live views and
  catch-up could not read across its seam.

### Fixed

- **A snapshot or live view whose live log has published nothing has that
  log's columns.** A column a migration added was missing from the table
  until the new log first published, so a query naming it failed.

## 0.10.1 — 2026-10-01

### Added

- **`examples/otel/analytics.py`**, in `just demo otel`: real-time analytics
  with `Stream.live`. Every few seconds one SQL query over the live view of
  `spans` prints each service's recent error rate against its long-term
  rate, and p95 latency, flagging a service running hot.

### Fixed

- **A snapshot or live view with no rows yet answers queries.** Its `log`
  table had only `litelink_offset`, so any query naming one of the stream's
  columns failed to bind. It now has the stream's columns, as the live log
  declares them, and the answer is empty.

## 0.10.0 — 2026-10-01

### Added

- **`Stream.snapshot(metadata_uri)`**: a stream's history as of one point,
  read on any machine from its published tables, with the reader's own
  credentials (#32). Every log a migration left behind reads as one table.
  The point is everything published, `as_of_offset=` (with `broker=` for rows
  not yet published, and `LATEST` for the broker's frontier), or `as_of_ts=`
  on `streamcast_ts`. A `Snapshot` has `scan`, `sql` (over the table `log`)
  and `rows`; `Stream.scan` and `Stream.sql` are the one-shot forms.
  `filters=` terms and `start_offset`/`end_offset`, on `scan` and `sql`,
  prune whole retired logs on the manifest before any is opened. SQL is not
  mined for terms yet (#57). Anything it cannot answer exactly raises `SnapshotUnavailable`.
- **`Stream.live(broker)`**: a stream's history kept current in memory
  (#59), found from the broker's greeting. The published tables plus the
  broker's rows as they arrive, so `scan` and `sql` answer as of the newest
  row received, and
  `wait_for(offset)` or `wait_for(ts=)` waits until that point is visible —
  a time once a row stamped after it arrives, so on a quiet stream it waits
  for the next row. Memory holds only what is
  not yet published: the base is re-pinned every `rebase_every` seconds and
  after every reconnect. Dropped connections reconnect with catch-up; a
  failure that can't be fixed is raised by the next query. `where=` narrows
  the view on the server and the published tables alike, and
  `start_offset=` (or `LATEST`, from now) is the lowest offset it sees.
- **`Stream.metadata_uri`**: where a reader finds the stream's metadata file.
- **`connect(metadata=)`**: the metadata file `catch_up` reads from, in place
  of the greeting's.

- **`examples/keyed_table/`**: orders written as a keyed table log (each row a
  whole record, keyed by id, with a `deleted` flag), and a subscriber that
  keeps the table in SQLite: the last row by id, where not deleted. It writes
  the offset it applied in the same transaction, so it resumes on its own.
  Also branches built on it: each client forks main's view into a private
  database, follows its own `branch_id`, and commits with one `send_many`
  onto main.
- **`just demo book`**: a producer publishing Bitstamp's live BTC/USD order
  book as a keyed table log, and a static browser page that subscribes and
  keeps the table in AG Grid as rows arrive.
- **`examples/migration/`**: a pipeline of streams, A -> B -> C, and a
  schema migration of B tested in a shadow, D -> E, against production's live
  and historical data without production waiting on it. Old and new are
  diffed with one DuckDB join on the source offset each row carries; `--bug`
  shows a wrong migration named order by order.

### Changed — breaking

- **litelink 0.6** (`>=0.6.1,<0.7`), and its vocabulary with it (#42). The
  archive is the published table: `Stream.new` and `Stream.restore` take
  `published=` for `archive=`, and `replay_published=` for
  `replay_archive=`. Every log publishes; without a location, to a table
  under its own directory.
- **The protocol is version 4.**
  - **Every frame is `[offset, ts, msg]`**, where it was `[offset, msg]`.
    `ts` is `streamcast_ts`, when the server took the row, in UTC
    microseconds: the value the log stores, so a replayed or caught-up frame
    carries the same `ts` it did live. A stream with no log sends its send
    time; a log created before the column existed sends `null`.
  - **Subscriptions yield `(offset, ts, msg)`**: `offset, ts, msg = await
    sub.recv()` and `async for offset, ts, msg in sub`. In JavaScript,
    `const [offset, ts, msg] = JSON.parse(frame)`. `Snapshot.rows` yields
    the same triple.
  - **The greeting's `metadata`** (the metadata file's URI) and `stream_id`
    replace `log`, whose `name`, `archive` and `owned` are gone; a log's
    system columns are in its metadata entry's `system_schema`. Refusals no
    longer carry a location.
- **`connect(archive=)` is gone**, replaced by `connect(metadata=)`.
- **The metadata file is version 2**: each log records `published`, and its
  `streamcast_ts` range as `start_ts` and `end_ts`. Version 1 is still read,
  and `serve` rewrites it as version 2.

### Changed

- **`catch_up=True` is built on `Stream.snapshot`**, so it reads every log of
  a migrated stream and crosses the seam a server refuses as `evicted`.
- **`Stream.migrate` retires the old log** with litelink's `retire()`: sealed,
  published in full, and refusing writers from then on. A migration that
  died after the retire finishes on the rerun. A log with
  `wal_replication` gets its sidecar started for the call.
- **The maintainer publishes every log** on each sweep.

- **The examples are rewritten as producer, broker and subscriber**, each its
  own process, because that is the shape to copy. `examples/broker.py` is one
  generic broker (`--stream NAME=SCHEMA`); `examples/trades/` holds the
  Bitstamp producer and the resuming consumer that replace `server.py` and
  `consumer.py`; `fastapi_app.py` is a broker only, with the producer
  publishing to its mount; and the OTel services are a producer of their
  own (`otel/services.py`).
- **`just demo NAME`** replaces the `demo-*` recipes and starts every process
  a demo has, in one terminal with each line labelled by its role, stopping
  them all on Ctrl-C. `just demo` alone (or `--help`) lists every runnable
  demo; `just demo trades` is the one to start with, and `just demo consumer`
  adds one more consumer from a second terminal.

### Fixed

- **Ctrl-C on a server in a terminal could cut the maintainer's last seal
  short.** The terminal signals its whole foreground process group, and the
  maintainer was in it: interrupted at once, then sent SIGTERM by the stopping
  server while already in its final seal pass, it abandoned that pass
  mid-transaction and printed a traceback. The maintainer and the litestream
  sidecar now run in sessions of their own, so only the server hears the
  terminal, and it stops them.
- **`just demo otel`** no longer loses its dashboard on the first export.
  otel-gui loads its trace and logs protobuf definitions lazily into one
  shared root, and the exporter's first traces and logs requests arrive
  together; the interleaved loads crash otel-gui. The demo now sends one
  empty request to each, in turn, before the exporter starts.

## 0.9.0 — 2026-09-30

### Added

- **`examples/otel/`** and **`just demo-otel`**: OpenTelemetry logs and
  traces from two simulated services, published to two streams, and
  re-exported as OTLP by `examples/otel/export.py` (OpenTelemetry's own
  exporters) to otel-gui's local dashboard. The OTel schemas and conversions
  live in the example; OTel is a dev dependency only.

- **`Stream(name, schema=...)`** — a stream without a log can declare a
  schema, and then accepts exactly the rows a stream with a log would: every
  row goes through litelink's `validate_row`, so a wrong type, an unknown or
  missing column, or a non-finite float is refused with the same message and
  sent to no one. The greeting publishes the schema, frames follow its column
  order, and `where=` is checked against it. Without a schema, nothing is
  checked, as before, and a non-finite float reaches subscribers as `null`.

- **Binary and nested columns.** A stream can declare `binary` and
  `fixed_size_binary(N)` columns (`{"type": "string", "contentEncoding":
  "base16" | "base64"}`, with `format: "bytesN"`), and structs, lists and
  maps (`object` + `properties`, `array` + `items`, `object` +
  `additionalProperties`), nested at any depth. Binary is `bytes` in Python
  and text on the wire in the column's encoding, both ways: a remote publisher
  sends text, a `Subscription` hands back `bytes`. Replayed frames stay
  byte-identical to live ones, maps included. `where=` filters binary columns
  by their text and refuses nested ones. Requires litelink 0.5.

- **`<stream>.manifest.parquet`**, the sealed logs' per-column statistics. Each
  `Stream.migrate` adds the retired log's bounds and counts, read from its
  Iceberg manifests through litelink's `column_statistics()`, and writes the
  file before `metadata.json`, which points to it. A reader of the whole
  stream prunes on it (#32). Pruning fails towards including a log in every
  case it cannot decide. Requires a litelink release that provides
  `column_statistics`.

- **`Stream.migrate`** — change a stream's schema. With the server stopped, it
  seals the current log for good and creates the next (`trades-v2`, …) with
  the new schema. The new log starts at exactly the old one's end offset, so
  offsets stay one dense sequence. A metadata file records the logs, locally and
  in the archive, each with its user `schema` and its `system_schema`. It is
  idempotent, so it can sit in a server's startup, and migrating with an
  unchanged schema is the upgrade onto today's system columns — how a log
  from before `streamcast_ts` gains it.
- **`_log.SYSTEM`** — the one definition of the columns streamcast owns, as
  JSON Schema. A system column's type never changes; one that needs a new
  type gets a new name.

  Columns may be added and removed. **A column's type is fixed for the life of
  the stream**, including after removal, because the logs are read together
  with `UNION ALL BY NAME`, where a changed type coerces silently.

### Changed

- `Stream.new` and `Stream.restore` open the log a stream's metadata names as
  live.
- **`serve` writes every durable stream's `metadata.json`** before it listens
  (the ASGI app at lifespan start), uploads it when there is an archive, and
  **refuses to start if it cannot**. It holds `stream_id`, `sealed_logs`,
  `live_log` and a `manifest` pointer for #27. A stream from an earlier
  release gains its file at its first `serve`. A `Stream(log=…)` handed a
  sealed log is refused.
- A migrated stream's server replays only its current log. A subscribe below
  the seam is refused `evicted` with `earliest` at the seam, rather than being
  served an empty replay. Reading across the seam is #32.
- **litelink is capped at `>=0.5.1,<0.6`.** Under 0.x a minor is litelink's
  breaking release, so a streamcast release now resolves only the litelink
  line it was tested against, and each release moves the cap.

### Fixed

- **A SIGKILLed server left its maintainer running** (#45), reparented to
  PID 1: ~207 MB of interpreter still contending for the logs' leases, and
  holding the server's inherited file descriptors. On Linux it now starts
  with `PR_SET_PDEATHSIG`, as the litestream sidecar already did, through one
  shared helper; a test SIGKILLs a real server and checks both children go.

- **`streamcast.publish` sent `bytes` as base64 to every binary column**,
  whatever its declared encoding, so a `base16` column rejected every row
  published from Python. The publisher now applies the column's encoding, as
  the subscriber's `recv` already did. JSON publishers sending hex text were
  unaffected.

## 0.8.0 — 2026-09-29

### Added

- **`streamcast_ts`** — every row a server stores carries the time the server
  took it, in UTC microseconds, so `streamcast_ts - event_ts` is feed latency
  per row over the whole archive. `Stream.new` creates every log with the
  column. It is stored and never sent: no frame carries it, the greeting's
  `schema` leaves it out, and invariant 10 holds. `send_many` stamps its group
  with one value, because the group commits as one transaction.
- **`Greeting.log.owned`** — the table's columns that `schema` leaves out:
  `litelink_offset`, and `streamcast_ts` on a log that has it. Additive, so
  the protocol version is unchanged.

### Changed

- The name `streamcast_ts` is reserved. `Stream.new` refuses a declaration
  that uses it, and `send` refuses a row that supplies it. A log created
  before this release opens unchanged and is not stamped; a handle passed as
  `Stream(log=)` is stamped only if its schema has the column.

## 0.7.0 — 2026-09-26

### Added

- **`connect(uri, where={...})`** — server-side subscription filtering. A
  subscriber names equality or membership over the declared columns and is
  sent only matching rows, carried as `?where=` so `wscat` can use it too.

  The predicate runs against the dict `send` was called with, so the shared
  encode is untouched: a filter decides whether to enqueue the one frame every
  subscriber gets rather than building a second. 162 ns for one term against
  961 ns for the encode already on the path, compiled once at subscribe and
  specialised on arity.

  **The replay is filtered through the same predicate**, because a resume that
  delivered what the live connection would not is the failure worth preventing.
  One consequence: `replay` in the greeting becomes an upper bound rather than
  a count when a filter is set, so §6b's recovery loop wants an unfiltered
  subscription. `Greeting.where` echoes what the server applied.

  A column the schema does not have is a 4400 naming it, not a subscription
  that silently never delivers.

## 0.6.0 — 2026-09-26

### Changed

- **One maintainer and one litestream per serving process**, not one of each
  per served log. A maintainer is a full interpreter with litelink, pyarrow,
  pyiceberg and duckdb loaded — 149 MB RSS measured — so four streams cost
  596 MB one-per-log against 149 MB shared, and litestream added 40-170 MB per
  process on top. The marginal cost was the worse half: a stream taking a row
  a minute cost the same as the busiest one, which made "should this be its
  own stream" a resource question it should not be.

  The maintainer sweeps its logs in one loop with the `try` INSIDE it, so a
  log whose recovery fails costs that log a pass and the others nothing, and
  `maintain()` is staggered across logs so N of them do not come due together.
  `Maintain(dedicated=("trades",))` gives a named log its own process.

  litestream takes a merged `dbs` config. **The flock stays per log**, because
  it protects the database rather than the replicator: the sidecar holds one
  lock per log and replicates exactly the logs it holds, so two servers under
  one root divide the databases between them instead of one replicating
  nothing. A lock that frees up mid-run is taken and the process restarted,
  since litestream reads its `dbs` once at startup.

  **Breaking for the hand-run maintainer.** `python -m streamcast maintain`
  took `--root PATH --name NAME` and now takes `--log PATH NAME`, repeatable.
  Two values rather than one `root:name` string because a root is a path and
  a path may contain a colon. `serve` is unaffected.

### Added

- **`Stream.stats`** and **`serve(stats=True)`** — the numbers needed to tell a
  quiet stream from a dead one, which a subscriber cannot do. `stats` is a
  property over counters already held; `serve` publishes every stream's on
  the port it already has, at `/stats` or a path you name, and a
  `process_request` of your own composes with it rather than being replaced.

  **On by default, unlike `publish=`.** That grants writes; this discloses
  strictly less than the socket beside it — a wrong-path connect already names
  every stream served, the greeting already carries `end_offset`, and anyone
  who can reach the port can subscribe and read every row. `stats=False` turns
  it off.

  It carries **no verdict** — no `status`, no threshold — because freshness is
  domain knowledge: a five-second socket is broken after thirty seconds while
  a daily publisher is healthy after twenty-three hours. Classification is the
  application's, and `examples/fastapi_app.py` shows both halves.

  `last_send_*` is None until the process sends something, which means *not in
  this process* rather than *never*. `uptime_s` is published beside it because
  a restart otherwise reads exactly like a stall: a large `end_offset` and
  nothing sent.

- **`streamcast.asgi`** — the same streams as an ASGI app, mountable in an
  existing FastAPI or Starlette service instead of running `serve()` on a
  second port. `pip install 'streamcast[asgi]'` adds Starlette and nothing
  else. `async with` the returned object from the host app's lifespan, which
  is what owns the maintainers: Starlette does not run a mounted sub-app's
  lifespan, so nothing else would start them.

  Keepalive and compression become the ASGI server's settings, and their
  defaults are not this library's — `docs/API.md` has the table and why
  compression is the one that bites.

  `examples/fastapi_app.py` is a complete service that runs: `just
  demo-fastapi`, then point `just demo-consumer` at
  `ws://127.0.0.1:8000/streams/trades`.

- **`streamcast._transport.Peer`** — the connection surface the stream layer
  uses, named so a second transport can satisfy it. `send`, `close`,
  `wait_closed`, `async for`, and nothing else; `_stream` and `_subscriber`
  are written against it and neither transport knows the other exists.

## 0.5.0 — 2026-09-24

### Added

- **`streamcast.publish(uri)`** — a producer that is not the server's process.
  The server appends with the same `Stream.send` / `send_many` a local
  publisher calls, so `send` returns once the row is durable and `send_many`
  is the same one-transaction lever it is locally. A sibling of
  `Subscription`, not a method on it: a connection is one end or the other.

  **It adds no authority**, which is the argument for it. litelink allows one
  writer per log and neither refuses a second nor detects one, so two
  `WriteHandle`s on one log is a corruption path with no guard. Publishing to
  the process that already holds the handle resolves the concurrency where it
  can be resolved — any number of publishers, one writer. Offsets stay
  contiguous and a batch stays one commit under racing publishers, which I1
  gives for free.

- **`serve(..., publish=True)`**, off by default, so an upgrade cannot make a
  server writable on its own. A publisher meeting a server that does not allow
  it is told which setting to change.

- **`publish(uri, cursor=…, cursor_uri=…)`** records the offset this
  publisher was last acknowledged for and ships it to object storage, the same
  two keywords `connect` takes. One integer is enough: the recovery replay
  scans INCLUSIVE of it, so the first row delivered is this publisher's own
  last one and the sequence it carried comes back out of the log. It does not
  resume by itself — `resumed_from` reports it, `commit()` forces a save, and
  the publisher acts on it, because a producer cursor says where it got to
  and not what to send next.

- **`Rejected`** for a row the schema refuses, carrying litelink's message and
  the column it names. Nothing is committed and the connection stays open, so
  the next row works — what `Stream.send` raising does locally.

  Publishing is **at-least-once under retry**: a dropped connection before the
  reply leaves the publisher unable to say whether the append happened.
  `docs/SPEC.md` §6b has the publisher-key pattern that turns recovery into a
  query against the log.

## 0.4.0 — 2026-09-23

### Changed — breaking

- **`cursor_uri` names the object, not the prefix holding it.** A trailing `/`
  used to mean "append the local file's name", so the remote key depended on
  what the local one happened to be called: renaming a local file moved the
  remote object, and one `cursor_uri` shared by two consumers with different
  local names wrote to two places while reading as one setting. A URI
  identifies one object. A prefix is now refused, naming the key it would have
  built, and the local path and the remote key are independent —
  `cursor=".trades.offset"` with
  `cursor_uri="s3://bucket/consumer1/stream.offset"` is an ordinary pairing.

## 0.3.0 — 2026-09-23

### Added

- **`Stream.restore(name, root=…, archive=…)`** — server-side failover, the
  counterpart to `connect(cursor=)` on the consumer side. Rebuilds the log
  from the archive and the replicated WAL on a box that never held it, and
  returns a stream ready to `serve` and `send` to. `hydrate=` re-registers
  archived files into the local tier; it has no default because it costs
  egress and the window is the caller's.

  Offsets are **fenced, not reissued** — litelink burns 2**20 — so no offset a
  consumer holds is ever handed out again carrying different data. The fence
  is also a million wide, so existing cursors look a million behind: a
  failover meant to be transparent restores with `max_replay=None` and
  `replay_archive=True`. `catch_up` still recovers their data from the archive
  but cannot rejoin the live stream across a range that was never issued.
  Measured, and documented in SPEC §8b.
- `CatchUpUnavailable` names both causes of a gap that will not close — an
  archive falling behind, and a restore fence — because the fixes differ and
  the message asserted the first.

  ⚠️ Stop the old producer first. The fence prevents offset reuse; nothing
  prevents two writers, and litelink cannot detect a live one on another host
  — [litelink#75](https://github.com/nhobin219/litelink/issues/75).

### Changed

- Requires litelink **0.4.1**, where `restore(include_archive=)` reaches the
  handle it builds. In 0.4.0 it was accepted and dropped.

## 0.2.0 — 2026-09-22

### Changed — breaking

- **The greeting publishes the log as an object**: `"log": {"name", "archive"}`,
  replacing the flat `"archive"` field, and the protocol version goes to 2 —
  a 0.1.0 client gets a clear `ProtocolError` rather than a silent
  misreading. `info.log` is what `litelink.snapshot` takes, so a subscriber
  holding a greeting can read the whole history straight from object storage
  instead of through the socket.

### Fixed

- **Catch-up worked only when the log was named after the stream.** They need
  not be equal: `Stream.new` feeds one name through, `Stream(log=handle)`
  takes a log the caller named. `catch_up` asked the archive for a table named
  after the STREAM, found nothing, and reported it as a credentials failure —
  naming an endpoint and a credential chain for a problem that was neither.
  The server knows the log's name, so the greeting carries it.

## 0.1.0 — 2026-09-22

A replayable WebSocket multicaster. One upstream stream in, appended to a
litelink log — an Iceberg table on disk — and broadcast to any number of
downstream subscribers. Each message carries the offset it was written at, so
a subscriber that stops can reconnect and ask for the rest.

### Serving the whole history

- **`max_replay=None` removes the bound**, so no subscribe is refused as
  `too_old`. With **`Stream.new(replay_archive=True)`** the server reads the
  archive on the subscriber's behalf, which together make it a complete
  gateway to the log: a client in any language replays the entire stream over
  a plain WebSocket, with no litelink, no Iceberg reader and no object-storage
  credentials of its own. `catch_up` exists because the default is the
  opposite; this is the setting that makes it unnecessary.

  Not the default, because a replay is served ahead of the live queue and
  `max_backlog` is what drops a subscriber that fell behind while reading it.
  Size the two together.

  `replay_archive` is a handle property rather than a `LogConfig` field —
  litelink persists a config in the log's `meta` table, so a field there would
  be durable policy shared by every process, and one caller's `set_config`
  would change another's read tier. It is litelink's `include_archive` on the
  way in; named for the replay here because `archive=` beside it already means
  "where".

### Construction

- **`Stream.new(root=…, schema=…)`** creates or opens the log; `Stream(log=…)`
  takes one already open and does no I/O. litelink's own rule — *"the
  initialiser takes already built collaborators and does no I/O, so a test can
  substitute any of them"* — applied here, with the same split it uses for
  `litelink.new`. `Sidecar.new` and `connect`'s deferred cursor read are the
  same change: constructing a `connect(...)` no longer reaches S3 before
  anything has awaited it. The split also deletes two hand-written errors —
  the bad argument combinations are now refused by the signature.

### Fixed

- **A log evicted dry is refused as `evicted`, not an error.** litelink 0.4.0
  fixes which tiers a handle reads at assembly, and a server opens its log
  local-only on purpose — serving a replay out of object storage means a long
  network read on a worker thread while the subscriber's socket sits attached,
  which is what `catch_up` exists to avoid. litelink now refuses a local-only
  read of a log whose local table has been evicted dry rather than serving the
  buffer alone, and that refusal arrives as the `evicted` it is.
- **`EARLIEST` reports what the server can actually serve.** It asked
  `coverage()`, which spans the archive, while the scan reads local files —
  so on a partially evicted log it could resolve below what the very next scan
  would return and be refused `evicted` for an offset just called the
  earliest. It asks the tiers the handle reads.

- **A catch-up whose archive does not go back far enough is refused, not
  half-served.** `Catcher.prepare` ruled out an archive that *ended* below the
  request; nothing ruled out one that *started* above it. A consumer asking
  for offset 100 against an archive floored at 500 was handed 500 first and
  told nothing — 400 rows lost, and a cursor advanced past them. It now fails
  at `connect`, naming both ends of the missing range. This is the same hole
  at the join `_replay_from` prevents on the server side.
- **The `evicted` refusal no longer promises what it cannot deliver.** It said
  the rows were "gone from the log" and to read them from the archive, which
  is contradictory: `earliest` there is the first offset the SCAN returned,
  and litelink picks the tier per scan, so the archive may or may not go back
  further. The message now says "if it still holds them", and `catch_up`
  reports the difference.

- **Closing a subscription mid-stream no longer waits out `close_timeout`.**
  `websockets` pauses its reader at `max_queue` (16), so a consumer with more
  than that buffered had already stopped reading the socket — and the server's
  Close echo is just another frame on it. `close()` waited the full 10s and
  then dropped the connection. Measured: 10.01s before, 0.00s after, and the
  close code goes from 1006 to 1000. It hit any consumer killed mid-replay,
  any `break` out of the loop, and any `async with` exited early.

### Recovery

- **`connect(catch_up=True)`** reads the gap from the log's archive when a
  consumer has fallen past the server's `max_replay`, then picks the socket up
  where the archive ended. Nothing is connected while the archive is read: a
  subscriber holding a socket through a long catch-up is dropped for falling
  behind, which would fail exactly the consumers that need it. It loops —
  read, connect, and if the server moved on, read the newly archived rows —
  bounded by `catch_up_retries` (3).
- **`connect(cursor=path)`** keeps the resume point on disk, loaded at connect
  and saved as the loop runs; **`cursor_uri=`** ships it to object storage on a
  daemon thread so a consumer can resume on a different box.
- Failures land at `connect`, not at the first `recv`, and say what to fix: an
  unreadable archive names what was tried, which credential source, and four
  ways out.

### The broadcast

- `Stream` — offsets, subscribers and the subscribe partition, with no socket
  in it. `send` takes a **row** and makes it durable before any subscriber sees
  it, and never awaits a consumer; `send_many` commits a group in one
  transaction.
- `serve` and `connect`, shaped after `websockets` and passing every keyword
  through. Routing is by `Stream.name`: `/trades`, or `/` for an unnamed
  stream. One port serves any number of streams.
- A subscription is read-only — it has no `send`, rather than a `send` that
  raises.

### The schema is the caller's

streamcast declares no columns. The log is an ordinary litelink table with
whatever shape the application gave it, which is what makes it queryable,
prunable and readable by any Iceberg engine.

An earlier design owned a fixed `(recv_ts, kind, payload)` schema and stored
each upstream frame whole. litelink's own websocket example says the opposite
in as many words — *"the reason to declare a schema rather than store the frame
whole"* — and storing it whole threw away pruning, compression, a queryable
archive and a cheap replay. `docs/SPEC.md` §5 records why, because the mistake
defended itself in a docstring and could be made again.

### The wire

- Every frame is JSON text: the greeting, then an **`[offset, msg]` pair** per
  message. `msg` is the publisher's row and nothing else — no offset key, no
  injected metadata.
- `wscat ws://localhost:8765/trades?offset=0` is a working subscriber, and
  `const [offset, msg] = JSON.parse(frame)` is the whole client in another
  language.
- msgspec, not stdlib `json`: serialisation sits on the hot path in both
  directions, and is measured at 0.285 us against 5.815 to encode a six-column
  row (20.4x), 0.386 against 4.989 to decode.
- A replayed frame is byte-identical to the live one it repeats, because both
  resolve to the log's declared column order.
- `offset` is `null` on a stream with no log. Nothing assigned one, and a
  per-process counter would look exactly like a resume cursor until the server
  restarted.

### Resuming

- `?offset=` replays out of the log and switches to live with no gap and no
  duplicate at the join. The server records its frontier at the instant a
  subscriber attaches; everything below it comes from the log, everything from
  it up is already in that subscriber's queue.
- `streamcast.EARLIEST` asks for everything the log still holds.
- Five distinct refusals — `not_durable`, `empty`, `ahead`, `too_old`,
  `evicted` — because the caller's next move differs for each. A refusal
  travels as a code and some numbers and becomes a sentence at the subscriber,
  since a close frame has 123 bytes and that is not a sentence.

### Backpressure

- One queue and one task per subscriber. A consumer that stops reading fills
  its own queue and nobody else's, and is dropped at `max_backlog` rather than
  buffered without bound or served a stream with a hole in it. What it received
  is a contiguous prefix, so on a durable stream a drop costs a reconnect.

### Measured, not asserted

`benchmarks/replay.py` exists because `docs/SPEC.md` §4 was sizing `max_replay`
against ~1M rows/s and an 80,000 msg/s threshold that were guesses stated as
measurements, and both were about 2x optimistic. Real figures: ~390,000 rows/s
warm, ~0.6 s cold for the first scan in a process, ~30,000 msg/s threshold.
