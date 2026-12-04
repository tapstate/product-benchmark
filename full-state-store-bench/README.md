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
2. **Production-style state stores** (in progress): five EC2 instances, a 3-member MongoDB replica set, distributed MinIO,
   3 Kafka brokers, Flink with RocksDB checkpoints on S3, and RisingWave with its processes split and Hummock on S3.
   The layout is in [`harness/prod/SPEC.md`](harness/prod/SPEC.md). This section will be added when the run is done.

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
| `prod/SPEC.md` | the production-style layout for the second pass |
