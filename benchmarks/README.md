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
just bench-load --rate 5.2 10.4 20.8 --probes office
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

The others time one call. `bench-load` asks whether a deployment holds: a real
`streamcast serve` with the five maintenance roles under `streamcast-supervise`,
configured as sortie's broker is, on two CPUs, for minutes, while N publishers send
what N sorties send. Each value of `--publishers`, `--rate` and `--probes` is a run of
its own, on a fresh broker and an empty log, and prints one row; `--output` keeps each
run's logs, its `result.json` and a sample a second in `samples.jsonl`.

It needs Linux, four CPUs and a RustFS binary, the version the replication tier runs. A
container would do for the store but not for this: it has to be pinned to the
publishers' CPUs. Fetching it is setup; a run itself never leaves loopback.

```sh
version=1.0.0-rc.4 arch=aarch64    # or x86_64
curl -sSLO "https://github.com/rustfs/rustfs/releases/download/$version/rustfs-linux-$arch-gnu-v$version.zip"
sha256sum --check --ignore-missing <<EOF
f3acebb751620d940c87882afc811210fc2e186f457978b83819a04df6087722  rustfs-linux-aarch64-gnu-v$version.zip
aef6252edbd37b4652362b7c70b766fa5c3a1de1784f12ac7c94e8e92fda05f0  rustfs-linux-x86_64-gnu-v$version.zip
EOF
unzip "rustfs-linux-$arch-gnu-v$version.zip" -d ~/rustfs
just bench-load --rustfs ~/rustfs/rustfs --data /a/real/disk --output load-results
```

**CPU, confined.** The broker and the roles get CPUs 0 and 1; the publishers, RustFS and
the sampler get 2 and 3, so what they cost is not charged to the broker. A driver
that runs out of its own CPUs bounds the measurement and not the broker: read `driver
vCPU` before believing a ceiling. A role's probes are counted apart from the role, since
the supervisor starts each as a process and the kernel adds its CPU to the supervisor's.
`--probes off` puts the first probe past the end of the run, which is the only off switch
the supervisor has. `vCPU of 2` is everything the machine ran on those two CPUs, so what
it shows beyond the broker, the roles and the probes is the kernel's writeback, or
another tenant of the machine.

**ack ms** runs from the moment a row was due, not from the moment it was sent. The
schedule does not wait for the broker, so a broker that falls behind shows a growing
latency rather than a slower test.

**dropped / unacked / disconnects** are the three ways it can fail a sortie: rows that did
not fit the publisher's 16 MiB outbox, rows still unanswered a minute after the load
stopped, and connections that closed or were refused.

**slowest /livez** is how long the event loop kept the kubelet's question waiting. The
chart restarts a broker that takes over 5 s three times running.

**oldest unpublished** is how far the published table trails. Up to about 75 s is the
design, not a backlog: rows wait for the minute's flush, five seconds for the seal, and a
publish pass every ten. What shows a role falling behind is the figure growing from
one minute to the next, `result.json`'s `backlog_*` at the stop against the worst, and
whether `publish.caught_up` came true once the load stopped.

**Peak RSS** covers every process in the container, so a probe counts against the role's
limit as it does in the office. The limits are compared and not enforced, because an
ordinary process cannot give itself a cgroup: a peak past one is an OOM kill there, and
only a large number here. `peak anon` is the part the kernel cannot reclaim.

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
empty), other streams, subscribers, S3's latency, and the hourly retention and
sweeps. `clean` deletes a superseded file only after 15 minutes and `clean-published`
after an hour, so a run shorter than that times their passes and not their deletes:
`--seconds 1500` reaches the first.
