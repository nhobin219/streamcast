# benchmarks

```
just bench                       # fan-out and publish
just bench --subscribers 500 --messages 100000
just bench-replay                # replay, and which layer it is spent in
just bench-replay --rows 200000
just bench-snapshot              # reading a stream's history: 100k rows in 1, 4, 16 logs
just bench-snapshot --rows 1000000 --logs 1 8
just bench-load                  # the office's broker and roles, 100 sorties
just bench-load --publishers 12 50 100 200
just bench-load --rate 5.2 10.4 20.8 --probes on
```

Three numbers, because three different things could be the bottleneck and only one
of them is streamcast's.

**encode** — building one frame. Done once per message however many subscribers
there are. If this scaled with subscriber count, the library's central claim would
be wrong.

**send** — the queue insert per subscriber, with no sockets. Linear in subscribers
by construction; the question is the constant.

**send / send_many, durable** — the same call with a litelink log attached. One
SQLite transaction at `synchronous=FULL`, dominating everything above it by two
orders of magnitude. That gap is the entire argument for `send_many`.

`bench-replay` is separate because a replay has a different shape: real fixed
setup per scan and then a cheap per-row walk, so a single us/row figure taken at
one size is meaningless. It reports cold against warm, fixed against marginal,
and the split across DuckDB, Arrow and the encoder — and then the arithmetic
that sizes `max_replay` against `max_backlog` for your hardware. The numbers in
[`docs/SPEC.md`](../docs/SPEC.md) §4 come from it, after an earlier version of
that section stated two guesses as measurements and had both about 2x wrong.

`bench-snapshot` measures `StreamHandle.snapshot` over a stream written as `--logs` logs, each
a migration adding a column, so the read is the real `UNION ALL BY NAME`. It reports the
cold first query, the floor (opening a snapshot, reading one row), a full count, scan and
aggregate, and the same selective read written as `where=` and as `filters=`, which is
what pruning saves, beside what deciding the prune costs. Each config runs in its own
process, so every cold figure is cold.

Then an end-to-end pass over loopback with real subscribers, reporting p50 and p99
delivery latency. p99 rather than a mean, because the interesting failure is a
tail: a fan-out that is fast on average and occasionally parks is a fan-out that
is awaiting something it should not be.

Numbers move with hardware. Measure before and after **in the same session on the
same machine** — a comparison across two runs on two boxes says nothing. If a
change costs throughput, say so in the commit with the figures rather than leaving
it to be discovered.

## `bench-load`: a broker and its roles under a fleet

The others time one call. `bench-load` watches one deployment under a load: a real
`streamcast serve` with the five maintenance roles under `streamcast-supervise`,
configured as sortie's broker is, on two CPUs, for minutes, while N publishers send
what N sorties send. Each value of `--publishers`, `--rate` and `--probes` is a run of
its own, on a fresh broker and an empty log, and prints one row; `--output` keeps each
run's logs, its `result.json` and a sample a second in `samples.jsonl`.

It measures a load on this machine; it does not size a node. The list at the end is what
a real broker has and this leaves out, and any claim about one has to name them.

It needs Linux, four CPUs and a RustFS binary, the version the replication tier runs. A
container would do for the store but not for this: it has to be pinned to the
publishers' CPUs. Fetching it is setup; a run itself never leaves loopback. The recipe is
one chain, so an archive that did not arrive whole, or is not the pinned one, is never
opened, and the benchmark never runs on a binary an earlier setup left behind.

```sh
version=1.0.0-rc.4 arch=aarch64    # or x86_64
archive="rustfs-linux-$arch-gnu-v$version.zip"
curl -fsSLO "https://github.com/rustfs/rustfs/releases/download/$version/$archive" &&
sha256sum --check --strict --ignore-missing <<EOF &&
f3acebb751620d940c87882afc811210fc2e186f457978b83819a04df6087722  rustfs-linux-aarch64-gnu-v$version.zip
aef6252edbd37b4652362b7c70b766fa5c3a1de1784f12ac7c94e8e92fda05f0  rustfs-linux-x86_64-gnu-v$version.zip
EOF
unzip -o "$archive" -d ~/rustfs && chmod +x ~/rustfs/rustfs &&
just bench-load --rustfs ~/rustfs/rustfs --data /a/real/disk --output load-results
```

**Comparing releases.** `--install` names the virtualenv whose broker and roles run; the
publishers and the measuring are always this checkout's. One session of the three probe
settings, 0.34.2's own probes against 0.34.3's and none:

```sh
session=probes-1
git worktree add ../streamcast-0.34.2 v0.34.2 &&
(cd ../streamcast-0.34.2 && uv sync --frozen --no-dev) &&
just bench-load --session $session --probes on --install ../streamcast-0.34.2/.venv ... &&
just bench-load --session $session --probes on off ...
```

`--install` changes the whole release, not the probes alone. The probes' CPU is counted by
process, so it is theirs; a difference in latency or memory between two installs is between
the two configurations. Only `on` against `off` in one install differs by the probes alone.

Only runs of one `--session` belong in one table. Each `result.json` has its `provenance`:
the session, the command, this checkout's commit, the version and commit the broker ran,
the machine and its boot, both CPU masks, and RustFS's version and sha256.

**CPU, confined.** The broker and the roles get CPUs 0 and 1; the publishers, RustFS and
the sampler get 2 and 3. `load CPUs vCPU, whole cores` includes all activity on the load
CPUs, including other tenants. Read it before treating a throughput ceiling as the
broker's. `--probes off` puts the first probe past the end of the run, which is the only
off switch the supervisor has.

`vCPU of 2, whole cores` is everything the machine ran on those two CPUs, and the five
columns after it add up to it. A role's probes are counted apart from the role: the
supervisor starts each as a process, and the kernel adds its CPU to the supervisor's when
it is waited for. A restarted role's first life goes the same way, so after a restart
`roles` and `probes` are `n/a`. `other` is the remainder, nothing the benchmark
started: the kernel's own threads, other tenants of the machine, and `/proc/stat`
counting in whole ticks. `baseline_vcpu` in `result.json` is the same two CPUs over the 10 s
before the run, which is what of `other` was there already.

`time at full CPU` is the share of sample intervals in which the two broker cores
together are over 95% busy, whatever the cause. CPU figures cover the load window.

`offered rows/s` counts all rows offered per second of load. `acked rows/s` counts only
the rows acknowledged before the load stops, divided by the same duration.

**ack ms** is of acknowledged rows only, and runs from the moment a row was due to its
ack: the publisher's own delay, the wait behind the 64-row window and the drain after the
load stops are all in it. The schedule does not wait for the broker, so a broker that falls
behind shows a growing latency rather than a slower test. A row that was never
acknowledged is in no percentile, so once `attempted` or `never sent` is not 0 the
percentiles are of the rows that did well.

**What became of the rest**, each offered row in one column. The drain is the minute after
the load stops.

| Column | Rows |
|---|---|
| `acked late` | acknowledged during the drain: late, and safe |
| `attempted, unanswered` | a send was begun, and no answer had come when the drain ended: the broker may have them or not |
| `never sent` | no send was ever begun, so the broker never saw them |
| `rejected` | refused by the broker |
| `dropped` | did not fit the publisher's 16 MiB outbox |

`attempted` does not mean written. A connection that closes under a send raises the same
way whether the frame had left or not, so the publisher cannot tell the two apart, and
neither can this column.

A sortie would go on sending the second and third; the benchmark discards them.
`disconnects` counts connections that closed or were refused.

**/livez.** `slowest /livez` is asked every second and waited for up to 30 s. `kubelet
checks failed` asks as the chart's liveness probe does, every 10 s with a 5 s timeout, and
prints the failures and the longest run of them. Anything but a 200 is a failure, and a
timeout's time counts. The chart restarts the broker at three in a row. The benchmark does
not: a run of three or more says a kubelet would have, and the figures after it are of a
broker the office would have lost.

**oldest unpublished** is a sampled estimate of how far the published table trails: once a
second, the age of the first row above the log's published watermark, by the broker's own
stamp. The worst age and the sample counts cover the load window only. A missed read
counts as a missed sample. Up to about 75 s is the design: rows wait for the minute's
flush, five seconds for the seal, and a publish pass every ten.

**Which role is behind** is the second table under each run: the work waiting for that
role, counted as below. `longest without a break` is the figure to read, since a role that
keeps up empties its queue within a pass or two.

| Work due to | Counts |
|---|---|
| `seal` | files the appender has cut and nobody has written |
| `compact` | files litelink's merge rule takes now |
| `publish` | files a pass without a flush would push or swap in now, by litelink's own rule, and unpublished files written before the last flush |
| `clean` | published rows still in the buffer |
| `clean files`, `clean-published` | deletions past their grace period |

What the design holds back is apart, in `result.json`'s `backlog.kept_at_end`: files sealed
since the last flush that compaction may still merge, which wait for the next one, merged
files whose swap waits until they are finished, published files kept in staging, and
deletions in their grace.

**Peak RSS** is the most seen at one sample a second, summed over the container's processes,
or the role's own high-water mark when that is more. It is not a cgroup's charge: shared
pages count once for each process, page cache does not count, and a process that peaked and
exited between two samples is missed. A probe of 0.34.3 lives about 50 ms, so most are.
So a peak near a limit is a reason to measure in a container, and one under it does not
prove the limit is enough. `anon` is the part the kernel cannot reclaim.

In the containers table, the CPU columns are in vCPU. `all of it` is the total for the
container and its subprocesses. The broker's CPU is shown under `role vCPU`. `anon` is
the peak sampled sum of anonymous RSS in MiB, and `limit` is the configured memory limit
in MiB. `worst pass age s` is the maximum sampled time since the role last finished a
pass without an error. The supervisor supplies the role's restart count, and
`distinct errors` counts different pass and retention error messages observed in the
role's status. RSS, pass age and both `/livez` columns also cover the drain.

**Teardown.** One process owns a run, `_load_keep.py`: it starts every service and every
setup command, and kills all of them and deletes the logs when the run ends, when
`load.py` dies in any way, and when a service dies by itself, which fails the run. Killing
`load.py` and its keeper in the same instant is the one thing that leaves a run's processes
behind. Before the first run, `load.py` itself asks git, the install and RustFS for their
versions; those commands are not the keeper's, and end by themselves. The broker's control
token is written to its standard input and is never in a file.

Where the defaults come from:

| Setting | Default | From |
|---|---|---|
| broker, storage profile, limits | the office's | hhr-infra `cluster/sortie-broker/values-sortie.yaml` at 9c151d60 |
| supervisor command, probe 10 s / 6 / 15 s | the chart's | `charts/streamcast` |
| seal 0.25 s, compact, publish and clean 10 s, clean-published 60 s, flush 60 s | `Maintain`'s | the office sets none |
| row's columns | `LOGS_SCHEMA` | sortie `live/_rows.py` at eaf2ac68 |
| window 64, outbox 16 MiB, reconnect 1 to 30 s | sortie's | sortie `live/_publisher.py`, `_settings.py` |
| `--body-median` 1265, `--body-mean` 3079 characters | the live stream's on 2026-12-18 | sortie `docs/INFRA.md`; a lognormal, about 3.9 KB a row encoded |
| `--rate` 1.3 rows/s a publisher | the middle of an estimated 0.7 to 1.9 | an estimate, not measured |
| `--burst` 16 rows, at random times | assumed | sortie gathers lines for up to a second (`streamcast_batch_s`), so a tool's output arrives together |

What it leaves out, each of which a real broker has: published history (the log starts
empty), other streams, subscribers, S3's latency, other pods on the node's CPUs, memory
limits that are enforced, a kubelet that restarts what it finds unhealthy, and the hourly
retention and sweeps. `clean` deletes a superseded file only after 15 minutes and `clean-published`
after an hour, so a run shorter than that times their passes and not their deletes:
`--seconds 1500` reaches the first.

### The reported session

The figures in the CHANGELOG and in
[#303](https://github.com/nhobin219/streamcast/pull/303) are one session: 33 runs of 240 or
300 s, made on 2026-12-26 on an 8-core Graviton2 at 5a6d3cb. The verdict, and what qualifies
it, is [that pull request's summary](https://github.com/nhobin219/streamcast/pull/303):
the runs give no reason to grow the office's node for 100 sorties, and do not prove that it
is big enough. They leave out all that the paragraph above lists, and these limits are the
session's own:

- **The host was shared.** Another tenant ran on the measured CPUs during parts of the 12-
  and 200-publisher runs, up to 0.47 vCPU, and lightly in some at 5.2 rows/s. The `other`
  column has it.
- **They say nothing about slow growth.** No run is long enough for a delete past its grace
  or for memory that climbs over hours. The two longer runs, of 25 and 90 minutes, were made
  before the accounting was right and are withdrawn.
- **Most configurations ran once.** Only 100 publishers at 1.3 and at 5.2 rows/s ran twice,
  and at 5.2 the two p99s differ by up to 19 times.
- **The rig was a sandbox** that refused `/dev/shm` and `oom_score_adj`: the roles' status
  files were on disk, and the supervisor skipped that step.
- **`publish` was counted differently**: files written before the last flush, and every
  file owed a swap. A finished file waiting for a pass between two flushes is not in those
  figures, so a 0 there does not say that the role had nothing to do.

The raw records, `results.json` and `raw.tar.gz` with every log and sample, are in the
artifacts of the sortie that made them, under `bench-load-pr303-rerun/`. They are not in
this repository.
