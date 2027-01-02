# Self-hosted Copy CDC benchmark

How much slower is Tapstate Copy at replaying a CDC backlog into MongoDB than a plain Java client writing the same
operations to the same target? This folder is an A/B test: both sides apply the same seeded backlog (half inserts,
half `$set` updates) to the same target state, and only the replay (for B: server start plus replay) is timed. How the data is generated, how each path is driven and timed, and why: [docs/method.md](docs/method.md).
Problems hit while building it and how each was solved: [docs/lessons.md](docs/lessons.md).

## A and B

**A: direct writer.** One standalone Java process writes the backlog straight to the target. Its write path mirrors
the MongoDB sink that B uses (the `MongodbWriter` of `tapdata-connectors`, which Tapstate runs in upsert mode), so
that A is the same writer minus capture, SRS and the pipeline:

- Every operation, insert or update, becomes `updateOne({_id: k}, {$set: <full document>}, {upsert: true})`. With
  `upsert: true` MongoDB inserts the document when no `_id: k` exists and updates it otherwise. Copy writes this
  way so that a replayed event leaves the same result (its delivery is at-least-once); a side effect is that a
  batch holds a single operation type, so it travels as one `update` command.
- Four workers split the operations by key, so each key's operations stay in order, and each sends ordered bulk
  writes of up to 1024 operations.

The write path is [`Replay.java`](harness/src/main/java/copybench/Replay.java):

```sh
java -jar harness/target/copybench.jar direct --uri "$TARGET_URI" --db copybench --coll items \
  --seed 42 --initial 30000 --backlog 30000 --concurrency 4 --batch 1024 --out direct.json
```

**B: Tapstate Copy.** The backlog is written to the source while the whole Tapstate server is stopped; starting the
server and resuming Copy replays it through SRS to the target. B is defined by [`tapstate/pipeline/copy.tap.yml`](tapstate/pipeline/copy.tap.yml)
(connections in `source.tap.yml` and `target.tap.yml` next to it):

```yaml
version: tapstate/v1
kind: pipeline
id: ${PIPE}
source: { id: ${SRC_ID}, srs: true }
settings: {read_mode: snapshot_and_cdc}
serve:
  from: /.*/
  sync:
    - {id: output, source: ${TGT_ID}, write_mode: upsert, on_full_load: clear}
```

Everything else is harness: data generation, load / prewrite / verify, deployment, reset, sampling and results.

**Aligned between A and B:** write form (`$set` of the full document as an upsert on `_id`, ordered bulk writes);
writer parallelism 4; batch ceiling 1024 ops; `w: majority, j: true`; before both timers the harness waits for the
source, store and target to go quiet (each node first, then all three again as confirmation, each wait up to
300 s, so up to about 30 minutes in all), and a run whose nodes were not quiet at the timer fails before
it starts ([docs/method.md](docs/method.md#quiet-start)). `run-copy.sh` checks Copy's resolved plan: exactly
the source node with parallelism 1 and batch `SOURCE_BATCH` (1024 by default) and the sink `serve.output` with 4 and
1024.
**Deliberately not aligned:** how full Copy's batches actually get. A always sends full 1024-op batches; how many
operations Copy puts into each target command is part of Copy's efficiency and therefore part of the measured gap.

## How a run works

Five hosts take part. The Bench Host only ships scripts, starts them and pulls results; every script runs on the
node it acts on, and every node writes its measurements to a local file.

| Host | Runs |
| --- | --- |
| Bench Host | `rig/run-on-cluster.sh`: ships scripts, triggers each step, pulls results |
| runtime | `rig/run-direct.sh` (A), `rig/run-copy.sh` (B), the Tapstate server, `copybench` |
| source, store, target | one MongoDB each; `rig/reset-db-node.sh`; `rig/wait-quiet.sh` before each timer |
| all four nodes | `rig/host-facts.sh`: hardware and environment, once per pair; `rig/sample-node-start.sh`: CPU and memory once per second into a local file |

### Campaign (Bench Host)

```mermaid
sequenceDiagram
  participant BH as Bench Host
  participant RT as runtime
  participant DB as source / store / target
  BH->>RT: ship self-hosted-copy-cdc/
  BH->>DB: ship self-hosted-copy-cdc/
  BH->>RT: host-facts.sh
  BH->>DB: host-facts.sh
  Note over BH,DB: the four outputs and the image tarball's SHA-256 form env.json
  BH->>DB: reset-db-node.sh (wipe data dir, re-init replica set, drop OS cache)
  BH->>RT: reset-runtime.sh (remove Tapstate, drop OS cache)
  Note over BH,DB: each reset writes a verification, saved as reset-ROLE.json
  BH->>RT: sample-node-start.sh
  BH->>DB: sample-node-start.sh
  BH->>RT: run-direct.sh (A), then poll its exit code every 10 s
  Note over BH,DB: when the run asks at its quiet point: wait-quiet.sh on each DB node, then quiet.json to the runtime
  BH->>DB: reset again
  BH->>RT: reset-runtime.sh install (fresh Tapstate)
  BH->>RT: run-copy.sh (B), then poll its exit code every 10 s
  BH->>RT: sample-node-stop.sh
  BH->>DB: sample-node-stop.sh
  BH->>RT: pull run dirs and samples
  BH->>DB: pull samples
```

### A: direct writer (on runtime)

```mermaid
sequenceDiagram
  participant S as run-direct.sh
  participant C as copybench (JVM)
  participant T as target mongod
  S->>C: load
  C->>T: insert initial documents
  Note over S,T: quiet point: wait until source, store and target are quiet (quiet.json)
  S->>T: read write counters (before)
  S->>C: direct
  C->>C: build every write model; the 4 workers share one client pool and each pings it
  rect rgb(255, 235, 200)
    Note over C,T: timed (monotonic clock inside copybench)
    C->>T: 4 workers: ordered bulk writes of $set upserts, up to 1024 per request
    T-->>C: acknowledged (w: majority, j: true)
    Note over C: timer stops at the last acknowledgement of the last worker
  end
  S->>T: read write counters (after)
  S->>C: verify (count, sum(seq), 1000 sampled documents)
```

### B: Tapstate Copy (on runtime)

```mermaid
sequenceDiagram
  participant S as run-copy.sh
  participant C as copybench (JVM)
  participant TS as Tapstate
  participant SRC as source mongod
  participant ST as store mongod
  participant T as target mongod
  S->>C: load
  C->>SRC: insert initial documents
  S->>TS: apply tapstate/pipeline/*.tap.yml, start
  TS->>T: snapshot initial documents
  S->>T: poll until estimatedDocumentCount = initial
  S->>ST: poll until the pipeline's SRS read position reaches the ring's end (capture overlap with the snapshot read)
  S->>TS: read the resolved plan, assert each node's parallelism and batch
  S->>TS: stop the pipeline, keeping state
  S->>TS: docker stop (whole server, SRS capture included)
  S->>ST: read SRS ring bounds (server down)
  S->>C: prewrite
  C->>SRC: backlog of inserts and partial $set updates
  S->>ST: read SRS ring bounds again, any change fails the run
  Note over S,T: quiet point: wait until source, store and target are quiet (quiet.json)
  S->>T: read write counters (before)
  S->>C: await-writes (background)
  C->>T: top: update count baseline of the target collection
  rect rgb(255, 235, 200)
    Note over S,T: timed (server start to first matching poll)
    Note over S: timer starts just before the server start
    S->>TS: docker start
    S->>TS: poll until login works and the pipeline reads STOPPED (ready)
    S->>TS: start the pipeline (resume)
    SRC->>TS: change stream
    TS->>ST: append to the SRS ring
    TS->>T: ordered bulk writes of $set upserts
    C->>T: top every 100 ms (O(1))
    Note over C: timer stops at the first poll where update statements reached the backlog size
  end
  S->>ST: read SRS ring bounds (after), growth other than the backlog size fails the run
  S->>C: verify (count, sum(seq), 1000 sampled documents), untimed
  S->>T: read write counters (after)
```

Why each timer starts and stops where it does: [docs/method.md](docs/method.md#timing).

## Layout

| Folder | Role |
| --- | --- |
| `harness/` | copybench: the A writer (`direct`) and the shared harness commands (`load`, `prewrite`, `verify`, `await-writes`). |
| `tapstate/` | B: pipeline YAML (`pipeline/`), server image build and on-prem install. |
| `rig/` | Harness scripts: shared parameters (`params.env`), one run per path, node reset, host facts, per-second sampling, the pair and campaign runners on the Bench Host and the results renderer. |
| `docs/` | Method (what is timed and why) and lessons (problems solved while building the benchmark). |
| `profiling/` | Optional diagnostics next to a run (async-profiler, store counters, store profiler, perf) and their analysis; full image builds of other revisions (`s4-2026-12-27/build-full.sh`), the step-by-step stacked campaign (`final.sh`) and its result table (`final_table.py`); see [profiling/README.md](profiling/README.md). |

## Running

Prerequisites:

- Three DB hosts with the roles source, store and target: single-member replica sets `rs-source` / `rs-store` /
  `rs-target`, MongoDB 8.0 or later in a Docker container `mongod` with data in `/var/lib/bench-mongo` (as
  `rig/reset-db-node.sh` expects), sudo.
- One runtime host: JDK 21, Docker, python3, sudo.
- A Bench Host that reaches all four: python3, ssh, a built `harness/target/copybench.jar`.
- The Tapstate image built with `tapstate/build-image.sh` (the Tapstate repository's own Dockerfile) and saved as
  the tarball the runner loads, plus the MongoDB connector jar, both in `~/copybench/artifacts` (names and
  checksums in [`rig/pins.env`](rig/pins.env); `docker save <image> | gzip > <tarball>`).

`rig/run-on-cluster.sh` reaches the nodes through the internal `bench` lease CLI (`bench list` for addresses,
`bench ssh` to run each step). Without it, copy this folder to every node and run the same steps by hand: on each
DB node `sh rig/reset-db-node.sh <role>`; on the runtime `sh rig/reset-runtime.sh`, then `sh rig/run-direct.sh` (A),
`sh rig/reset-runtime.sh install` after resetting the DB nodes again, then `sh rig/run-copy.sh` (B), with the URIs
of `rig/params.env` set; optionally `rig/sample-node-start.sh` / `sample-node-stop.sh` on every node.

On the Bench Host, a whole campaign on a fresh cluster (lease, wait until ready, run each round's pairs in order,
render the tables, release; it stops at the first failed pair and releases the cluster on every exit):

```sh
sh rig/run-campaign.sh 2h 3 small medium
```

or one pair on a cluster that is already ready:

```sh
sh rig/run-on-cluster.sh <env-id> a_small_1 b_small_1
python3 rig/fill_results.py --size small --out-dir <dir> ~/copybench/results/<env-id>-a_small_1-b_small_1/{a_small_1,b_small_1}
```

`SIZE=medium` or `SIZE=large` selects a larger workload; the default is Small. To skip a path, give `-` as its label (`run-on-cluster.sh <env-id> - b_medium_1` runs only B, `<env-id> a_medium_1 -` only A); a campaign takes `PATHS=a`, `PATHS=b` or the default `PATHS=ab`. `fill_results.py` writes the
tables to `<dir>/<size>/README.md`. The steps are the campaign diagram above.
Parameters are in [`rig/params.env`](rig/params.env).

An experiment can run another server image or JVM options: `TAPSTATE_IMAGE` names the image (default in
[`rig/pins.env`](rig/pins.env)) and `TAPSTATE_JAVA_OPTS` sets the server's `JAVA_TOOL_OPTIONS`. The image must keep
the `org.opencontainers.image.revision` label equal to `TAPSTATE_REVISION`, which `run-on-cluster.sh` checks. A
patched image adds the commit it was built from as the label `io.tapstate.benchmark.patched-commit`, for example
when committing a container that holds the patched server:

```sh
docker commit --change 'LABEL io.tapstate.benchmark.patched-commit=<commit>' <container> copybench/tapstate:<tag>
```

`TAPSTATE_JAVA_OPTS` replaces the server's default `-XX:MaxRAMPercentage=65.0` of [`tapstate/install.sh`](tapstate/install.sh)
as a whole, so a run that adds an option repeats the default to keep the same heap, and configurations are compared
only with equal heap settings in `server.json`'s `javaToolOptions`. `install.sh` appends its GC log option
(`-Xlog:gc:file=/var/lib/tapstate/logs/gc-%t.log:time,uptime:filecount=0`) to either. For example, a 1 s Hazelcast heartbeat (default
5 s):

```sh
TAPSTATE_JAVA_OPTS="-XX:MaxRAMPercentage=65.0 -Dtapstate.hz.heartbeat-interval=1s" sh rig/run-on-cluster.sh <env-id> - b_medium_1
```

`SOURCE_TEMPLATE` picks the source document in `tapstate/pipeline/` (default `source.tap.yml`, Tapstate's defaults);
[`source-batch.tap.yml`](tapstate/pipeline/source-batch.tap.yml) is the same source with `execution: {batch:
{max_records: ${SOURCE_BATCH}}}`. The plan check then requires the source node's effective batch to equal
`SOURCE_BATCH`, and `summary.json` records both under `parallelism` (`sourceBatch`, `sourceTemplate`):

```sh
SOURCE_TEMPLATE=source-batch.tap.yml SOURCE_BATCH=8192 sh rig/run-on-cluster.sh <env-id> - b_medium_1
```

An image of another revision (a full build with `tapstate/build-image.sh <commit>`) runs with `TAPSTATE_REVISION` set
to that commit, which `run-on-cluster.sh` then expects as the image's revision label.

Every B run writes `server.json` into its run directory: `imageId`, `imageTag`, `baseRevision` (the revision
label), `patchedCommit` (`null` without the label), `javaToolOptions` (as set in the running container) and
`javaVersion` (the container's `java -version`). It also gets the server's GC logs, one `gc-<JVM start time>.log` per
server JVM start (the install, a restart the install may need, and the timed restart), copied also when the run
fails, and `gc.json`, which [`rig/gc_summary.py`](rig/gc_summary.py) writes and `summary.json` repeats under `gc`: the
number of GC pauses logged inside the timer (server start to the first match) and their total in milliseconds
(`timer.pauses`, `timer.pauseMs`). `server.log.gz` holds the container's full `docker logs`, stdout and stderr of every
server JVM it ran, also kept when the run fails.

After the first match and while the pipeline still runs, `run-copy.sh` reads `GET /api/pipelines/<id>/metrics` until
an observation stamped at least `METRICS_COLLECTION_MS` after the match (an observation carries Hazelcast's last
metrics collection, taken every 5 s) holds the server's SRS store facts (`tapstate.pipeline.srs.store.loads`,
`.load.time`, `.load.round_trips`, `.append.duration`), for at most `METRICS_TIMEOUT_S` (`rig/params.env`), and fails
the run without them. It saves the response as `srs-store-metrics.json`; `srs-store.json`, which
[`rig/srs_store_metrics.py`](rig/srs_store_metrics.py) writes and `summary.json` repeats under `srsStore`, holds per
ring the load count and time, for both histograms count, sum, mean and p50/p95/p99 (the upper bound of the bucket
holding that rank, `null` above the last bound; the round trips also with their buckets), the partition thread's wait
on the store (`partitionWaitMs`: load time plus the summed append durations) and, for a build that reads ahead, the
`.read_ahead.*` facts (`readAhead`, `null` without them: hits, records, served and their fraction, unused payload
bytes, invalidations by cause, the batch reads' histogram, the reads that did not read ahead, and the batch's payload
bytes at the observation), and under `total` the counts summed over the rings. `tests/` holds the parsers' tests:
`python3 -m unittest discover -s tests` from this directory.

A server built with the benchmark-only counter and duplicate patches also prints `SRS_SEQUENCE_GAP` (once a second per
ring: `tail`, `next`, `gap`), `SRS_LOAD_COMMANDS` and `SRS_READ_DURABLE` (every 5 s while they change, the JVM's
cumulative read back commands by name, and the `readBatch` calls of `SrsRingReader.readDurable` with the records they
returned), `SRS_DUPLICATE_APPEND` (one per constructed batch) and `SRS_FORCED_OVERWRITE` (one per attempt of the
forced-overwrite patch: the run's `start`, the ring `head` after the wait, `overwritten`, `waitedMs`) lines to stdout.
`run-copy.sh` keeps them, from `docker logs`, as `bench-lines.txt`, also when the run fails, and
[`rig/bench_lines.py`](rig/bench_lines.py) writes `bench.json`, which `summary.json` repeats under `bench`: the gap
samples inside the timer (p50, p95, max, share above 1024), the timed JVM's last command totals (from its start to the
copy, after the replay) with their average per transaction, its last durable read totals (`readDurable.batches`,
`readDurable.records`, same window), the constructed batches inside the timer (count, summed `appendMs` and
`prewriteMs`, and each batch's append minus its prewrite as `netMs` mean and p50/p95/p99) and the forced-overwrite
attempts inside the timer (`forcedOverwrite`: `attempts`, `overwrites` with `overwritten` > 0, and the summed
`overwritten` records); each part is `null` when none of its lines fall in its window.

Every run directory also gets `env.json`, written by `run-on-cluster.sh` before the first reset: `imageTarball`
(`file` and `sha256` of the `TAPSTATE_TARBALL` in `ARTIFACTS`, `sha256` `null` when the file is absent) and, under
`nodes.<role>`, what [`rig/host-facts.sh`](rig/host-facts.sh) reads on each of the four nodes: `instanceType` and
`availabilityZone` (EC2 IMDSv2, `null` when it does not answer within 2 s), `vcpus`, `memTotalKib`, `os`, `kernel`,
`javaVersion` (the host's, `null` without java), `disks` (`lsblk`: name, model, serial, size in bytes, rotational;
an EBS NVMe device's serial is its volume id without the hyphen, `vol0abc…` for `vol-0abc…`) and `dataFilesystem` (`findmnt` of `/var/lib/bench-mongo` on a DB
node, `/var/lib/docker` on the runtime). EBS IOPS and throughput are not visible from inside an instance; look them
up by volume id. A probe that fails records `null` and does not stop the run.

Every run directory also gets `quiet.json` ([docs/method.md](docs/method.md#quiet-start)), and an A run's
`summary.json` records `direct.preparationSeconds`: from the `copybench direct` launch to its timer start (JVM start,
building the trace and every request, connection warm-up), untimed.

## Status

Harness and run scripts cover Small (30,000 initial documents, 30,000 backlog ops), Medium (1,000,000 /
1,000,000) and Large (10,000,000 / 5,000,000). This folder holds the harness only; result tables, the tested
revision and their analysis are published separately.
