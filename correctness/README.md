# CDC correctness under faults: Tapstate vs Debezium + Kafka + Flink vs RisingWave

Throughput benchmarks show how fast a pipeline goes when nothing goes wrong. This one asks what happens when
something does: a bad row, a schema change, a lost replication slot, a source restart, a large transaction, a logic
fix that has to reach history. For each fault it checks the target against the sources and records whether the
product stayed correct, failed loudly, or kept running while the target drifted away from the source.

The workload is the one from [`full-state-store-bench`](../full-state-store-bench/) with a third nesting level added:

- **PostgreSQL** `crm`: `players` (now with a `bio` TEXT column), `contacts` (soft-deleted by `deleted_at`) and
  `verifications` (each belongs to a contact).
- **MySQL** `wagers`: `bets`.
- **MongoDB**: one document per player with `contacts[]`, each contact with its `verifications[]`, and a bet rollup
  (`bets`, `total_wagered`, `last_game` by the latest `placed_at`).

```json
{ "id": 2, "name": "Player 2", "tier": "Silver", "bio": null,
  "contacts": [ { "id": 4, "player_id": 2, "kind": "email", "value": "c4@example.com",
                  "verifications": [ { "id": 4, "method": "call" } ] } ],
  "bets": 5, "total_wagered": 1105, "last_game": "Poker" }
```

Same three systems, same pipeline logic as `full-state-store-bench`, extended by the third level:
Tapstate 0.9.0 (one nest with a nested `embed`), Debezium 2.7.3 + Kafka 3.9 + Flink 1.20.3 SQL (nested `ARRAY_AGG`),
and RisingWave 3.1.2 (nested `array_agg` in one materialized view).

Measured 2026-12-05. Every result below comes from a file under [`results/2026-12-05/`](results/2026-12-05/).

## How a case is judged

Each case injects one fault on a running, fully loaded pipeline, then compares the affected documents (or all
documents) with the sources. After every case a health probe writes one change on each source and waits up to 90 s
for it. If it does not arrive, the runner restarts the processing component; if that does not help, it rebuilds the
pipeline from the sources (fresh state and target, same source data) so the next case starts clean. Each result is
one of:

| Verdict | Meaning |
| --- | --- |
| **pass** | the target matched the sources and changes kept flowing |
| **loud** | the pipeline stopped or reported an error; no wrong data stayed in the target; recovery may have needed a rebuild |
| **silent** | the pipeline kept reporting healthy while the target was wrong or changes were lost |

Silent results are the expensive ones: nothing tells an operator that the target is wrong.

## Results

| Case | Fault | Tapstate 0.9.0 | Debezium + Kafka + Flink | RisingWave 3.1.2 |
| --- | --- | --- | --- | --- |
| C5 | pipeline started while 15 changes/s were already flowing | pass | **silent**: 9 players with a bet counted twice, 2 documents missing | pass |
| B1a | PostgreSQL timestamp `'infinity'` as `deleted_at` | pass | pass | **silent**: the soft-deleted contact stays in the array |
| B1a | MySQL zero date `0000-00-00` in the rollup `by` column | loud: pipeline FAILED with an unrelated type error, rebuild needed | pass | pass |
| B1a | `ALTER TABLE bets MODIFY amount INT NULL`, then a NULL amount | loud: pipeline FAILED ("restore the exact retained model"), rebuild needed | pass | pass |
| B1a | one row whose document exceeds 16 MB | loud: stopped, fixing the row did not resume it, rebuild needed | loud: same | loud: same |
| C1 | 8 KB TOASTed `bio`, then `REPLICA IDENTITY DEFAULT` and an update of another column | pass | loud: Debezium's unavailable-value placeholder broke the job (restart loop), rebuild needed | pass |
| C1c | `contacts` at `REPLICA IDENTITY DEFAULT`: move, soft delete, hard delete | loud: the filter failed on the missing before-image field, rebuild needed | loud: wrong documents, then rebuild needed | pass |
| C2 | MySQL session with `binlog_row_image = MINIMAL`: update, move, delete | loud: reader failed, status kept showing lag instead of FAILED, rebuild needed | loud: rebuild needed | loud: rebuild needed |
| C3 | 20 PostgreSQL transactions that rename a player and edit one of its contacts together | target reached the final state; half-applied states visible (26 distinct) | same (19) | same (20) |
| C6 | `TRUNCATE` of `verifications` (PostgreSQL) and of `bets` (MySQL) | **silent**: both ignored | **silent**: both ignored; afterwards changes stopped converging, rebuild needed | **silent**: both ignored |
| C7 | parent deleted with its children kept, then re-inserted | pass | pass | pass |
| B4 | ten three-level cases: middle row moves to another root, key change with and without the leaf following, leaf moves to another middle row, soft delete and undelete, leaf before middle, hard delete and re-insert, leaf delete | **silent** on 2 of 10: a moved contact and a moved verification stay under the old parent | pass (10 of 10) | pass (10 of 10) |
| A1 | one transaction updating all 23k bets and one updating all 6k contacts, with probes running | pass; other changes waited behind them (probe p50 13 to 15 s, max 162 s) | pass (p50 0.5 s, max 9 s) | pass (p50 0.5 to 0.9 s, max 15 s) |
| C8 | kill -9 of the processing component 3 s after another all-rows transaction | pass | pass | pass |
| B3a | pause 3 min under load, then resume | pass | **silent**: 4 documents missing, then changes stopped while the job and connectors reported RUNNING, rebuild needed | pass |
| B1b | wrong logic (keeps soft-deleted contacts) deployed under load, then corrected | pass: a live change is refused; stop, apply and start reload everything, documents stale for up to 5 min, then exact | pass after the redeploy replays Kafka, except 2 missing documents | pass |
| B2 | `ADD COLUMN vip` with a backfill of 200 rows, then the pipeline extended to carry it | **silent** after a plain apply: 1,289 documents without `vip`; the documented stop, apply and start under load left the pipeline FAILED (TS0480015), only a new installation recovered | plain redeploy: 1,283 stale; a Debezium incremental snapshot fixed them | plain redeploy: 1,476 stale; recreating the CDC table fixed them |
| B3d | PostgreSQL and MySQL restarted under load | pass | **silent**: 81 players with wrong bet totals | pass |
| B3d | replication slot dropped by hand, then 10 updates | **silent**: slot recreated, the 10 updates lost | **silent**: same | loud: the PostgreSQL stream stopped with "trying to read change stream starting at ...", rebuild needed |
| B3b | slot invalidated by `max_slot_wal_keep_size` while paused | loud: the paused changes arrived, then the stream stopped, rebuild needed | **silent**: the 50 paused changes lost, then changes stopped while everything reported RUNNING | loud: like Tapstate |
| B3c | MySQL binlogs purged while paused | pass | pass | pass |

B3c does not separate the products: none of the pause operations stopped the binlog reader, so the purge never
removed a position that a product still needed.

### Silent results per product

| | Tapstate | Flink stack | RisingWave |
| --- | --- | --- | --- |
| Lost changes | slot dropped (10) | slot dropped (10), slot invalidated (50) | none |
| Wrong values kept | child moves at the second and third level, TRUNCATE, new column on untouched rows | duplicate counts at start and after source restarts, missing documents, TRUNCATE | `'infinity'` timestamp, TRUNCATE |
| Stalled while reporting healthy | none | after pause and resume, after slot invalidation | none |

### What the results say about the three boundaries

**Source to processor: who owns the log position.** A replication slot that disappears or is invalidated is a gap in
the change stream. Tapstate's PostgreSQL connector and Debezium 2.7.3 under Kafka Connect both recreated the slot and
streamed on from the new position; the changes in between were gone and the pipelines looked healthy. RisingWave
refused to continue. The Tapstate code paths are in its bundled connector; see
[tapstate/tapstate#1514](https://github.com/tapstate/tapstate/issues/1514).

**Inside the processor: what is remembered and whether it can be rebuilt.** Flink and RisingWave recompute their
state from retained history (Kafka topics, RisingWave tables), so a corrected logic fix or a new column reaches
history once the product is told to recompute. Tapstate holds incremental nest state: a logic change means a full
reload, and the schema-change refresh broke the pipeline lifecycle in this run. Child moves need the old parent,
which only a full before-image carries; with a minimal image every product stopped or went wrong except RisingWave on
PostgreSQL.

**Processor to target: idempotent, ordered, within limits.** All three survived kill -9 without duplicates. Flink's
SQL job counted Debezium's at-least-once duplicates (at a start under load and after source restarts) and
transiently lost documents in its upsert sink. A single row over 16 MB stopped every product.

## Problems filed for Tapstate

| Issue | Case |
| --- | --- |
| [#1514](https://github.com/tapstate/tapstate/issues/1514) a dropped replication slot is silently recreated and the changes in between are lost | B3d |
| [#1515](https://github.com/tapstate/tapstate/issues/1515) refreshing a pipeline after ADD COLUMN under load leaves it permanently FAILED | B2 |
| [#1516](https://github.com/tapstate/tapstate/issues/1516) ADD COLUMN leaves untouched documents without the new column | B2 |
| [#1517](https://github.com/tapstate/tapstate/issues/1517) a row over 16 MB stops the pipeline and fixing the row does not recover it | B1a |
| [#1518](https://github.com/tapstate/tapstate/issues/1518) a MySQL zero date fails the pipeline with a misleading type error | B1a |
| [#1519](https://github.com/tapstate/tapstate/issues/1519) MODIFY to a nullable column on a captured MySQL table stops the pipeline permanently | B1a |
| [#1520](https://github.com/tapstate/tapstate/issues/1520) TRUNCATE is ignored | C6 |
| [#1521](https://github.com/tapstate/tapstate/issues/1521) REPLICA IDENTITY DEFAULT fails the pipeline inside a user filter | C1c |
| [#1522](https://github.com/tapstate/tapstate/issues/1522) a session with `binlog_row_image=MINIMAL` stalls CDC while status reports running | C2 |
| [#1510](https://github.com/tapstate/tapstate/issues/1510) (open before this run) a child whose foreign key changes stays in the old parent by default | B4 |

## Setup

- **Data:** 2,000 players (plus 2 probe players), 6,000 contacts (10 % soft-deleted), 3,000 verifications and
  20,000 bets. MongoDB 7.0 one-member replica set; PostgreSQL 16 with logical replication and
  `REPLICA IDENTITY FULL`; MySQL 8.0 with a ROW binlog and GTIDs. Sources and target run in containers on the same
  host as the system under test.
- **Load:** 15 changes/s (the load mix of `full-state-store-bench` without key moves, which B4 tests directly) plus 10
  latency probes per second, so that all three systems run well inside their limits.
- **Hosts:** Tapstate on an AWS m7i.2xlarge (8 vCPU, 30 GB); Flink and RisingWave on two m6i.xlarge hosts (4 vCPU,
  15 GB), at the same time. The cases test correctness and recovery, not speed, so the host difference does not
  change a verdict; latency numbers across products are only indicative.
- **Products:** as in `full-state-store-bench`, default settings. Tapstate: the release image and the CLI, pipeline in
  [`harness/ts/work/`](harness/ts/work/). Flink: [`harness/flink/job.sql`](harness/flink/job.sql) (forced upsert
  materializer), Debezium configs next to it. RisingWave: [`harness/rw/job.sql`](harness/rw/job.sql).

## Caveats

- **One run per case**, on a small dataset. A pass is evidence for this scenario, not proof for every one.
- **Re-runs.** Tapstate's B1b and B2 were re-run after the harness was corrected to use Tapstate's documented route
  for a pipeline change (`stop -y`, `apply`, `start -y`; the first attempt used pause, apply and resume, which
  Tapstate refuses for a changed pipeline). Flink's B2 was re-run after the Debezium `signal.data.collection` name was
  corrected. The tables use the re-runs ([`ts-rerun/`](results/2026-12-05/ts-rerun/),
  [`flink-rerun/`](results/2026-12-05/flink-rerun/)); the first attempts are kept in the main folders.
- **Leftovers carried between cases.** Tapstate's two wrong documents from B4 (players 141 and 145) stay wrong in
  later full comparisons (A1, B3a, the first B1b). They are not counted against those cases.
- **Flink duplicates are a job setting.** The job (the same as in `full-state-store-bench`) does not set
  `table.exec.source.cdc-events-duplicate`, so duplicate change events from Debezium are counted again. Turning it on
  should remove the C5 and B3d drift at the cost of extra state; it was not re-run with it.
- **Torn transactions (C3)** count distinct target states in which the player name comes from one source
  transaction and the contact value from another, seen by polling the document every 10 ms. None of the three
  applies a multi-table source transaction to the target atomically.
- **Not covered:** Oracle sources, Elasticsearch targets, data volumes beyond the seed above, multi-node deployments,
  and source failover.

## Reproduce it

You need Docker with Compose v2, Python 3 with `psycopg2-binary`, `pymysql` and `pymongo`, plus `psql` and `jq`. As
in `full-state-store-bench`, put `flink-sql-connector-kafka-3.4.0-1.20.jar` and
`flink-sql-connector-mongodb-2.0.0-1.20.jar` into `harness/flink-lib/` and install the Tapstate 0.9.0 CLI into
`harness/tapstate-cli/` (`TAPSTATE_VERSION=0.9.0`).

```sh
cd harness
./fault_run.sh ts          # fresh stack, seed, start under load (C5), then every case in order
./fault_run.sh flink
./fault_run.sh rw
CASES="b1b_wrong_logic b2_add_column" RUN_TAG=-rerun ./fault_run.sh ts   # selected cases into results/ts-rerun/
```

A full run took 1.5 to 3 hours per system here, mostly in rebuilds after the cases that break a pipeline. `PYTHON` selects the Python
interpreter. `BENCH_MONGO_PORT` moves the target's host port off 27017 when the host already runs a MongoDB.

| File | What it is |
| --- | --- |
| `fault.py` | the fault cases, the per-key and full comparisons, the health probe and the restart and rebuild ladder |
| `fault_run.sh` | one system end to end: fresh stack, seed, start under load, wait for a complete target, cases |
| `bench.py` | seed, paced load with latency probes, and the full comparison with the sources (from `full-state-store-bench`, extended by the third level and extra player columns) |
| `base.yml`, `ts.yml`, `flink.yml`, `rw.yml`, `sys/*.sh`, `sql/` | the stack, per-system start commands and source schemas |

Each case writes `results/<system>/<case>.json` with its steps, what the system reported (state and new error lines
in its logs), every check with its residue, and the recovery that followed.
