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
writer parallelism 4; batch ceiling 1024 ops; `w: majority, j: true`. `run-copy.sh` asserts Copy's resolved
parallelism and batch equal these values.
**Deliberately not aligned:** how full Copy's batches actually get. A always sends full 1024-op batches; how many
operations Copy puts into each target command is part of Copy's efficiency and therefore part of the measured gap.

## How a run works

Five hosts take part. The Bench Host only ships scripts, starts them and pulls results; every script runs on the
node it acts on, and every node writes its measurements to a local file.

| Host | Runs |
| --- | --- |
| Bench Host | `rig/run-on-cluster.sh`: ships scripts, triggers each step, pulls results |
| runtime | `rig/run-direct.sh` (A), `rig/run-copy.sh` (B), the Tapstate server, `copybench` |
| source, store, target | one MongoDB each; `rig/reset-db-node.sh` |
| all four nodes | `rig/sample-node-start.sh`: CPU and memory once per second into a local file |

### Campaign (Bench Host)

```mermaid
sequenceDiagram
  participant BH as Bench Host
  participant RT as runtime
  participant DB as source / store / target
  BH->>RT: ship self-hosted-copy-cdc/
  BH->>DB: ship self-hosted-copy-cdc/
  BH->>DB: reset-db-node.sh (wipe data dir, re-init replica set, drop OS cache)
  BH->>RT: reset-runtime.sh (remove Tapstate, drop OS cache)
  Note over BH,DB: each reset writes a verification, saved as reset-ROLE.json
  BH->>RT: sample-node-start.sh
  BH->>DB: sample-node-start.sh
  BH->>RT: run-direct.sh (A), then poll its exit code every 10 s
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
  S->>TS: read the resolved plan, assert parallelism and batch
  S->>TS: stop the pipeline, keeping state
  S->>TS: docker stop (whole server, SRS capture included)
  S->>ST: read SRS ring bounds (server down)
  S->>C: prewrite
  C->>SRC: backlog of inserts and partial $set updates
  S->>ST: read SRS ring bounds again, any change fails the run
  S->>T: read write counters (before)
  S->>C: await-writes (background)
  C->>T: serverStatus: update counter baseline
  rect rgb(255, 235, 200)
    Note over S,T: timed (server start to first matching poll)
    Note over S: timer starts just before the server start
    S->>TS: docker start
    S->>TS: poll until login works and the pipeline reads STOPPED (ready)
    S->>TS: start the pipeline (resume)
    SRC->>TS: change stream
    TS->>ST: append to the SRS ring
    TS->>T: ordered bulk writes of $set upserts
    C->>T: serverStatus every 100 ms (O(1))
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
| `rig/` | Harness scripts: shared parameters (`params.env`), one run per path, node reset, per-second sampling, the pair and campaign runners on the Bench Host and the results renderer. |
| `docs/` | Method (what is timed and why) and lessons (problems solved while building the benchmark). |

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

## Status

Harness and run scripts cover Small (30,000 initial documents, 30,000 backlog ops), Medium (1,000,000 /
1,000,000) and Large (10,000,000 / 5,000,000). This folder holds the harness only; result tables, the tested
revision and their analysis are published separately.
