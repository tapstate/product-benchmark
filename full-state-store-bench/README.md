# Live nested views over two CDC sources: Tapstate vs Debezium + Kafka + Flink vs RisingWave

This benchmark keeps one nested MongoDB document per player in sync with two relational sources:

- **PostgreSQL** `crm`: `players` and `contacts`. Contacts are soft-deleted by setting `deleted_at`.
- **MySQL** `wagers`: `bets`.

The target document embeds the player's live contacts as an array and summarizes the bets as a rollup:

```json
{ "id": 1001, "name": "Maya Chen", "tier": "Gold",
  "contacts": [ { "id": 1, "player_id": 1001, "kind": "email", "value": "maya@example.com" } ],
  "bets": 3, "total_wagered": 300, "last_game": "Baccarat" }
```

`last_game` is the game of the bet with the latest `placed_at`, not the bet that arrived last. A soft-deleted contact must
leave the array, and an undeleted one must come back.

Three systems do the same job with the same generator, probes and checker:

| | Tapstate 0.9.0 | Debezium + Kafka + Flink SQL | RisingWave 3.1.2 |
|---|---|---|---|
| Change log / buffer | Tapstate's shared change log, in MongoDB | Kafka topics | inside RisingWave |
| Join and aggregate state | MongoDB | Flink state backend + checkpoints | Hummock (local volume or S3) |
| Result | MongoDB | Flink MongoDB sink | RisingWave MongoDB sink |
| Pipeline definition | [`harness/ts/work/`](harness/ts/work/) (YAML: filter, map, nest with an array and a rollup) | [`harness/flink/`](harness/flink/) (Debezium configs + Flink SQL) | [`harness/rw/job.sql`](harness/rw/job.sql) |

There are two passes:

1. **Single host** (2026-12-04, results below): everything on one 4 vCPU / 15 GB machine, one MongoDB node. Measured.
2. **Production-style state stores, spike only** (2026-12-05, [results below](#production-style-spike-five-ec2-instances)):
   five EC2 instances, a 3-member MongoDB replica set, distributed MinIO, 3 Kafka brokers, and RisingWave with its
   processes split and Hummock on MinIO. The layout is in [`harness/prod/SPEC.md`](harness/prod/SPEC.md). Only short
   spikes with a small data set were run; the planned full run was cancelled.

## Single-host results

### Summary

| | Tapstate 0.9.0 | Debezium + Kafka + Flink | RisingWave |
|---|---|---|---|
| Initial load, 140k rows to a complete target | 745 s (627 s on a second load) | 190 s, including container start | 15 s |
| Highest change rate held (changes/s) | **about 25** | **about 1,000 to 1,800**, depending on the sink setting | **about 2,000 to 2,700** |
| Latency p50 / p99 at that rate, worst path | 0.84 / 1.70 s | 0.71 / 1.46 s at 1,000/s | 0.85 / 1.74 s at 2,000/s |
| 30 s burst (190k to 255k changes) drained at | 86 changes/s | 2,900 to 3,150 changes/s | 4,430 changes/s |
| Scripted correctness cases | 13 of 15 | 15 of 15 | 15 of 15 |
| kill -9 of the processing component under load | no loss, no duplicates; back to normal about 100 s after the kill (at 17/s) | no loss, no duplicates; 34 s (at 460/s) | no loss, no duplicates; 24 s (at 466/s) |
| MongoDB operations per applied change | 50 to 95 | 1 to 3.5 | 0.7 to 1.4 |
| Containers besides the sources and MongoDB | 1 | 4 (Kafka, Kafka Connect, JobManager, TaskManager) | 1 (single-node mode) |

On this host, Tapstate 0.9.0 holds a rate 40 to 100 times lower than the other two. It is not CPU-bound at its limit:
the engine sits at 70 to 150 % and `mongod` at 55 to 110 % of 400 %. Every change goes through a chain of fenced
MongoDB transactions in series, so the limit is round-trip latency to MongoDB. The single host is the least favourable
placement for that design, because MongoDB shares four vCPUs with the engine, both sources and the load generator. The
earlier [`self-hosted-nest-vs-kafka-flink`](../self-hosted-nest-vs-kafka-flink/) benchmark found the same 25/s for an
older `main` with MongoDB on a shared core, and 150/s for release 0.8.0 with MongoDB on its own host.

### Steady load

Each step runs 90 s of paced load, one row change per transaction, plus 10 probes per second. A step **holds** when the
probe p99 is at most 5 s and the probe p50 does not double between the first and second half of the step. "Applied"
counts only statements that changed a row.

| System | offered/s | applied/s | name probe p50 / p99 s | bet probe p50 / p99 s | held | MongoDB ops per change | engine CPU p50 % | mongod CPU p50 % |
|---|---:|---:|---|---|---|---:|---:|---:|
| Tapstate | 10 | 10 | 0.70 / 1.32 | 0.35 / 0.61 | yes | 94.6 | 70 | 82 |
| Tapstate | 20 | 16 | 0.81 / 1.43 | 0.58 / 0.95 | yes | 70.1 | 135 | 84 |
| Tapstate | 30 | 25 | 0.84 / 1.70 | 0.76 / 1.56 | yes | 52.9 | 140 | 110 |
| Tapstate | 40 | 33 | 1.86 / 4.08 | 15.35 / 20.39 | no | 43.9 | 147 | 100 |
| Tapstate | 100 | 63 | 2.06 / 21.80 | 3.99 / 36.95 | no | 25.8 | 85 | 86 |
| Flink, forced upsert materializer | 100 | 100 | 0.58 / 0.91 | 0.36 / 0.54 | yes | 3.5 | 28 | 94 |
| Flink, forced upsert materializer | 1000 | 991 | 0.71 / 1.46 | 0.40 / 1.13 | yes | 1.8 | 42 | 98 |
| Flink, forced upsert materializer | 2000 | 1957 | 6.70 / 10.64 | 3.84 / 6.49 | no | 1.4 | 50 | 119 |
| Flink, default upsert materializer | 2000 | 1828 | 3.61 / 6.41 | 1.46 / 2.72 | borderline, lag falling | | | |
| Flink, forced upsert materializer | 3000 | 2876 | 24.2 / 36.0 | 16.8 / 24.7 | no | 0.8 | 53 | 106 |
| RisingWave | 100 | 100 | 0.67 / 1.18 | 0.70 / 1.30 | yes | 1.4 | 23 | 60 |
| RisingWave | 1000 | 991 | 0.70 / 1.18 | 1.26 / 1.91 | yes | 1.0 | 53 | 34 |
| RisingWave | 2000 | 1956 | 0.85 / 1.41 | 1.07 / 1.74 | yes | 1.0 | 86 | 60 |
| RisingWave | 3000 | 2709 | 1.72 / 5.02 | 1.79 / 5.27 | borderline, lag falling | 0.9 | 132 | 64 |
| RisingWave | 4000 | 3804 | 9.4 / 15.7 | 12.1 / 21.8 | no | 0.7 | 116 | 67 |

Every step, including the ones not shown, is in [`results/sandbox/tables.md`](results/sandbox/tables.md) and the JSON
files next to it.

### Correctness

Fifteen scripted cases run on an idle pipeline, each checked against the source within 120 s
(`bench.py correctness`). Flink and RisingWave pass all fifteen. Tapstate passes thirteen:

- **Passes:** a late bet does not change `last_game` but adds to the totals; a newer bet does change it; deleting the
  latest bet falls back to the previous one; an amount update; soft delete and undelete of a contact; a contact
  primary-key change; a bet primary-key change; children that arrive before their parent; deleting the parent removes
  the document; and a transaction touching two tables.
- **Fails: a child moving to another parent.** `UPDATE contacts SET player_id = 4 WHERE id = 7` adds contact 7 to
  player 4 within 0.02 s, but player 3 still holds it 120 s later. `UPDATE bets SET player_id = 7 ...` adds the bet to
  player 7, but player 6's count and total do not go down.

After each load step every document is compared with the sources. Under the load mix (3 % contact moves and 3 % bet
moves), Tapstate's wrong documents grow with the moves: 26 after the 10/s step, 259 after the 100/s step, and 2,674
(bets) and 5,535 (contacts) of 10,002 after the burst. A kill -9 run with the moves turned off added no wrong documents.
RisingWave was exact after every step.

Flink, with a `LEFT JOIN` chain into the upsert MongoDB sink, **dropped some documents for a while under load**. After
the steps, 4 to 46 player documents were missing from the collection for at least two minutes after the load stopped.
Each came back the next time that player changed. Forcing `table.exec.sink.upsert-materialize=FORCE` did not remove the
effect, and it lowered the held rate from about 1,800/s to about 1,000/s. The cause was not found. Flink passed all
fifteen scripted cases and was exact after the burst, after the kill and after the 3,000/s and 4,000/s steps.

### Recovery

The processing component is killed with `kill -9` 60 s into a 180 s load step and restarted 10 s later: the Tapstate
server; the Flink TaskManager, which restores from the last 10 s checkpoint and replays Kafka; and the whole RisingWave
single-node container. For each system the set of wrong documents was the same before and after the kill, with key
moves turned off in that step, so no change was lost and none was counted twice. Tapstate's first output came 45 s
after the kill, and its probes were back under 2.6 s about 100 s after the kill. At 17/s it was close to its own limit,
so it caught up slowly.

### Idle cost and state size

With no source changes, Tapstate's server used 36 to 45 % CPU, and MongoDB ran 13.6 transactions and about 130
operations per second for it (`results/sandbox/ts/idle/idle.json`). Its NEST state (`tapstate_cache.nest_state`) was
75.7 MB logical (24 MB on disk) for a 3.8 MB result collection, because a rollup keeps every bet row. Flink and
RisingWave keep their state in their own stores (Flink: 120 MB of checkpoints plus Kafka logs) and send MongoDB nothing
while idle.

### Resources under load

| System | Processes | Memory used under load |
|---|---|---|
| Tapstate | 1 server (+ the demo's nginx gateway) | server 2.0 to 2.6 GB; `mongod` up to 2.1 GB |
| Flink | Kafka 1.1 GB, Kafka Connect 0.8 to 1.0 GB, JobManager 0.5 GB, TaskManager 1.0 to 1.1 GB | about 3.5 GB |
| RisingWave single-node | 1 (8 GB limit; it does not start with 4 GB) | up to 2.2 GB |

## Production-style spike (five EC2 instances)

Five m6i.xlarge instances (4 vCPU / 16 GB each; the spec asked for m6i.2xlarge, which the account's vCPU quota did not
allow) in one cluster placement group in ap-southeast-1, each with 200 GB gp3 at 6,000 IOPS and 250 MB/s:

| Host | Role |
|---|---|
| src | PostgreSQL 16 and MySQL 8.0 sources, load generator and checker |
| cmp | the system under test: Tapstate server, Flink JobManager + TaskManager, or RisingWave compute, meta, frontend and compactor |
| n1, n2, n3 | MongoDB 7.0 replica set (sink, and Tapstate's state store); 3 Kafka 3.9.1 brokers and Debezium 2.7.3 Connect (Flink run); MinIO with 6 drives, EC:3 (RisingWave run) |

Memory was halved to fit 16 GB (Flink TaskManager 6 GB, RisingWave compute 8 GB). MinIO is Chainguard's build, since
the usual registries no longer serve MinIO images. Tapstate ran without the demo's nginx gateway, because with host
networking the CLI reaches the server directly.

Each spike seeds 2,000 players (6,000 contacts, 20,000 bets), times the initial load, then runs 60 s steady steps with
a 60 s grace for late probes, and ends with a full comparison against the sources. Tapstate ran at 20, 50 and 100
changes/s; Flink and RisingWave at 1,000 and 3,000. A step **holds** when probe p99 is at most 5 s, nothing is pending,
and the second-half p50 is at most twice the first-half p50.

### Full view (contacts array and bet rollup)

| System | offered/s | applied/s | name p50 / p99 s | bet p50 / p99 s | held | Mongo ops per applied change | initial load s | final check |
|---|---:|---:|---|---|---|---:|---:|---|
| Tapstate 0.9.0 | 20 | 20 | 0.59 / 1.22 | 0.32 / 0.71 | yes | 103 | 191 | contacts wrong for 244 players, bet rollup for 286 |
| Tapstate 0.9.0 | 50 | 50 | 0.79 / 1.48 | 0.50 / 1.15 | yes | 58 | | |
| Tapstate 0.9.0 | 100 | 100 | 3.75 / 6.48 | 13.87 / 17.95 | no | 37 | | |
| Debezium + Kafka + Flink SQL | 1,000 | 985 | 0.60 / 0.92 | 0.32 / 0.64 | yes | 5.1 | 69 | exact |
| Debezium + Kafka + Flink SQL | 3,000 | 2,807 | 1.43 / 1.95 | 0.96 / 1.45 | yes | 3.3 | | |
| RisingWave 3.1.2 | 1,000 | 985 | 0.67 / 1.16 | 1.12 / 1.92 | yes | 1.1 | 22 | exact |
| RisingWave 3.1.2 | 3,000 | 2,809 | 0.67 / 1.07 | 0.85 / 1.46 | yes | 0.9 | | |

### Without the bet rollup (players and contacts array only, PostgreSQL changes only)

| System | offered/s | applied/s | name p50 / p99 s | held | Mongo ops per applied change | initial load s | final check |
|---|---:|---:|---|---|---:|---:|---|
| Tapstate 0.9.0 | 20 | 20 | 0.69 / 1.29 | yes | 82 | 64 | contacts wrong for 561 players (unchanged on a later re-check) |
| Tapstate 0.9.0 | 50 | 50 | 0.97 / 2.30 | yes | 53 | | |
| Tapstate 0.9.0 | 100 | 99 | 14.10 / 24.96 | no | 33 | | |
| Debezium + Kafka + Flink SQL | 1,000 | 954 | 0.41 / 0.58 | yes | 1.7 | 52 | exact |
| Debezium + Kafka + Flink SQL | 3,000 | 2,489 | 0.38 / 0.62 | yes | 1.4 | | |
| RisingWave 3.1.2 | 1,000 | 954 | 0.66 / 1.05 | yes | 1.2 | 18 | exact |
| RisingWave 3.1.2 | 3,000 | 2,491 | 0.55 / 0.85 | yes | 1.2 | | |

At 3,000/s offered, the PostgreSQL-only generator topped out near 2,500 applied changes/s; neither Flink nor RisingWave
was near its own limit there.

### Findings

- Spreading the state store over a replica set and separate hosts did not move Tapstate's limit much: it held 50
  changes/s and failed at 100, with or without the rollup. Neither the Tapstate server nor the MongoDB primary was
  CPU-bound at the limit. Flink and RisingWave held about 2,500 to 2,800 changes/s with p99 under 2 s.
- The "Mongo ops per applied change" column divides all operations counted on the primary by applied changes. That
  includes replication traffic from the secondaries and about 134 ops/s of Tapstate polling while idle, which is why
  the ratio falls as the rate rises. A separate profiler and oplog measurement on the same cluster, with the idle
  baseline subtracted, found about 61 operations per change (about 10 writes, 3.4 transactions) at 1 change/s, and
  about 7 operations (about 6 writes, 1 majority transaction) per change in a burst at about 100/s.
- Tapstate's final mismatches come from changes that move a contact or bet to another player: the row stays under the
  old player. The count did not change on a later re-check, so it is not lag.
- RisingWave with Hummock on MinIO (EC:3): kill -9 of the compute node at 3,000/s gave a worst probe latency of 17 to
  19 s and was back under 2 s about 30 s after the kill. kill -9 of the meta node gave a worst probe of 13.5 s. Both
  checks afterwards were exact, with no lost changes. Barriers averaged 88 ms and state-store syncs 46 ms
  ([`report.out`](results/ec2-spike/spike/rw-durability/report.out)).

Raw step files, logs and checks are under [`results/ec2-spike/`](results/ec2-spike/).

## Setup (single host)

- One host with 4 vCPU and 15 GB RAM running Docker. The sources, MongoDB, the system under test and the load generator
  all share it. Only one system runs at a time, each on a freshly created stack.
- Data: 10,002 players, 30,000 contacts (10 % soft-deleted) and 100,000 bets. MongoDB 7.0 as a one-member replica set;
  PostgreSQL 16 with logical replication and `REPLICA IDENTITY FULL`; MySQL 8.0 with a ROW binlog. The sources run with
  `synchronous_commit=off` and `innodb_flush_log_at_trx_commit=2` so that the generator is not the bottleneck. This
  does not change what CDC sees.
- Load mix per 100 changes: bet insert 45, late bet 5, bet amount update 8, bet delete 4, bet moved to another player 3,
  player update 15, contact insert 8, contact soft delete or undelete 8, contact moved to another player 3, contact
  primary-key change 1.
- Latency probes: half are player name updates on the PostgreSQL path, half are new latest bets on the MySQL path,
  through the rollup. Each probe is timed from the source commit until the target document shows it, through a change
  stream plus a 50 ms poll. A probe also counts as arrived when a later probe appears, so coalescing does not hide it.
- **Tapstate 0.9.0:** the release image and the pipeline YAML of the Show HN demo, unchanged; default settings.
- **Flink:** Debezium 2.7.3 (Kafka Connect, pgoutput and binlog, 50 ms poll) to Kafka 3.9 (KRaft, one broker) to Flink
  1.20.3 SQL (hashmap state, exactly-once checkpoints every 10 s, mini-batch 100 ms, parallelism 2) to
  flink-connector-mongodb 2.0 (upsert, flush every 200 ms or 1,000 rows). Two runs: the default upsert materializer
  ([`job-default-materialize.sql`](harness/flink/job-default-materialize.sql)) and a forced one
  ([`job.sql`](harness/flink/job.sql)).
- **RisingWave 3.1.2** in single-node mode with an 8 GB memory limit, `postgres-cdc` and `mysql-cdc` shared sources, one
  materialized view, a MongoDB upsert sink and the default 1 s barrier.

## Caveats

- One host and one run per configuration. Absolute numbers will move on other hardware; expect the order of magnitude
  to hold.
- MongoDB was a single node on the same host, with no network hop. A deployment where MongoDB is a network round trip
  away should push Tapstate lower, because its cost is round trips per change. Flink and RisingWave pay far fewer.
- Flink and RisingWave were not tuned to their limits (Flink at parallelism 2, RisingWave with the default barrier), and
  Tapstate ran with defaults.
- The NEST revamp measured in [`self-hosted-nest-vs-kafka-flink`](../self-hosted-nest-vs-kafka-flink/) is not in
  release 0.9.0.
- The generator reused the same random sequence in every step of the Tapstate run and of the first Flink run, so some
  rows went back to values they had before. Later runs use a fresh sequence per step. No result above depends on this.
- The 25, 50 and 100/s Tapstate steps ran before a generator fix for primary-key collisions, so their applied rate is
  below the offered rate. The 20, 30 and 40/s steps were rerun after the fix.

## Reproduce it

You need Docker with Compose v2, Python 3 with `pymongo`, `psycopg2-binary` and `pymysql`, plus `jq` and `psql`. Put
`flink-sql-connector-kafka-3.4.0-1.20.jar` and `flink-sql-connector-mongodb-2.0.0-1.20.jar` from Maven Central into
`harness/flink-lib/`, and install the Tapstate 0.9.0 CLI into `harness/tapstate-cli/` with the project's
`install/install.sh` (`TAPSTATE_VERSION=0.9.0`).

```sh
cd harness
./run.sh ts "10 20 30 40 60 100" 20                 # fresh stack, seed, start, initial load, correctness,
./run.sh flink "100 300 1000 2000 3000 4000" 500    # steps, burst, kill -9 under load, final check
./run.sh rw "100 300 1000 2000 3000 4000" 500
./run_extra.sh ts "20 30 40" 20                     # more steps and a kill -9 with key moves off, on a running pipeline
./ts_idle.sh                                        # Tapstate idle cost and state size
python3 analyze.py results > results/tables.md
```

`run.sh SYSTEM "RATES" KILL_RATE` writes to `harness/results/SYSTEM/`. The published runs are under
[`results/sandbox/`](results/sandbox/). There the Flink folders are named after the materializer setting, so rename one
back to `flink` before running `analyze.py` on it.

| File | What it is |
|---|---|
| `bench.py` | seed, paced load, probes, burst, scripted correctness cases, full comparison with the sources, docker and MongoDB sampling |
| `run.sh`, `run_extra.sh`, `ts_idle.sh` | the sequences above |
| `base.yml`, `ts.yml`, `flink.yml`, `rw.yml` | Compose files: sources and MongoDB, then one file per system |
| `sys/*.sh` | per-system start and kill commands |
| `prod/SPEC.md` | the production-style layout for the second pass (the spike harness for it is not included) |
