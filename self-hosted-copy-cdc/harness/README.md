# copybench harness

One deterministic MongoDB workload tool. `direct` is path A of the A/B test (see [../README.md](../README.md));
`load`, `prewrite`, `verify` and `await-writes` are the harness around both paths. It is written in Java, like Tapstate, so both
paths share the same JVM benchmarking and profiling tools.

## Build

```sh
docker run --rm -v "$PWD":/src -v copybench-m2:/root/.m2 -w /src maven:3.9-eclipse-temurin-21 mvn -q -B package
```

Output: `target/copybench.jar` (JDK 21, MongoDB sync driver 5.x).

## Commands

```sh
java -jar target/copybench.jar <command> --uri U [--db copybench] [--coll items] \
  --seed S --initial N --backlog M [options] [--out result.json]
```

| Command | What it does |
| --- | --- |
| `load` | Drops the collection and inserts the `N` initial documents. Untimed setup. |
| `prewrite` | Applies the `M` backlog ops in trace order as ordered client-level bulk writes (`MongoClient.bulkWrite`, MongoDB 8.0+), so mixed inserts and updates travel in one command per `--batch` ops. Untimed. Requires a freshly loaded collection. |
| `direct` | Path A. Builds and BSON-encodes every write model first, then times the replay. Every op is the request Copy's MongoDB sink sends: an upsert on `{_id}` with `$set` of the document's full after-image. Ops are partitioned by key across `--concurrency` workers (each key stays in one worker, in trace order); each worker sends ordered bulk writes of `--batch` ops. The monotonic timer starts just before the first submission and stops at the last acknowledgement. Requires a freshly loaded collection. |
| `verify` | Checks document count, `sum(seq)` and a deterministic sample of 1000 documents field by field. Exit 1 on mismatch. It scans the collection, so it never runs inside a timed phase. |
| `await-writes` | `await-writes --uri U --ns DB.COLL --expect-updates N --ready-file F [--timeout-s 600] [--poll-ms 100] [--out f.json]`. Reads the update count of `DB.COLL` in the `top` command as a baseline (the server-wide `serverStatus` counters also count mongod's own writes), creates `F`, then polls `top` every `--poll-ms` (monotonic schedule) until that count grew by `N`. One poll costs the same at any data size. The caller must not write to the target before `F` exists. Exit 1 on timeout. Takes no workload options. With `--store-uri S --store-db D --timeline T` (all three or none), every poll also reads `largestSequence` of each SRS ring (`D.srs_log_bounds`, `_id` prefix `srs-log-bounds:srs.`, an `_id` index lookup) after taking the match time, and appends one line `{"t": <poll start, epoch ms>, "targetUpdates": <update statements since the baseline>, "rings": {"<_id>": <largestSequence>}}` to `T`. |

Every write is checked against its acknowledgement: inserted, matched and modified counts must equal the batch, so a
duplicate or already-applied write fails the run. Exit codes: 0 pass, 1 failure, 2 usage error.

## Parameters

| Option | Default | Meaning |
| --- | --- | --- |
| `--seed` | required | Same seed, same initial data and trace. |
| `--initial` / `--backlog` | required | Initial document count / backlog op count. |
| `--insert-ratio` | `0.5` | Probability that a backlog op inserts a new document; otherwise it updates a uniformly chosen existing one. |
| `--update-fields` | `small` | `small` sets `seq` and `note`; `full` also replaces `payload`. |
| `--batch` | `1024`, prewrite `10000` | Ops per bulk write (load, prewrite, direct). |
| `--concurrency` | `4` | Direct workers. Only valid for `direct`. |
| `--write-concern` / `--journal` | `majority` / `true` | Applied to every write of load, prewrite and direct. |
| `--expect-updates`, `--ready-file`, `--timeout-s`, `--poll-ms` | required, required, `600`, `100` | `await-writes` only. |
| `--store-uri`, `--store-db`, `--timeline` | none | `await-writes` only: the SRS ring timeline. |

Documents are about 1 KB: `{_id, seq, group: 0..999, note: 32 hex, payload: 920 hex}`; every integer is Int64. Keys are unique
random-looking signed 64-bit values. Initial documents have `seq` 0 and backlog op `i` writes `seq` `i + 1`, so `seq`
only grows per key and the final `sum(seq)` is reached only once every op has landed. Direct keeps all encoded write
models in memory, about 1 KB per op, so size the JVM heap for large backlogs (`COPYBENCH_JAVA_OPTS` in `rig/params.env`); prewrite holds one batch.

## Result JSON (`--out`)

- Parameters: `command`, `db`, `coll`, `hosts`, `seed`, `initial`, `backlog`, `insertRatio`, `updateFields`, `batch`,
  `concurrency`, `writeConcern {w, j}`.
- Trace: `ops {inserts, updates, total}`, `traceSha256` (digest of every op), `expected {count, sumSeq}`.
- Environment: `serverVersion`, `javaVersion`.
- Timing: `startEpochMs`, `endEpochMs`, `elapsedSeconds`; `requests` (bulk calls) for prewrite and direct;
  `opsPerSecond` (logical ops) for direct.
- Verify: `observed {count, sumSeq}`, `sample {checked, bad, examples}`.
- Await-writes (its own shape: `command`, `hosts`, `namespace`, `expectUpdates`, `pollMillis`, `timeoutSeconds`):
  `baseline {updateStatements}`, `atLastPoll` (the same, as a delta from the baseline), `polls`,
  `firstMatchEpochMs` (when the first poll at or above `N` returned, upper bound), `lastBelowEpochMs` (start of the
  last poll below `N`, lower bound; null if the first poll matched) and `timedOut`. Epoch values only place the
  interval; the polling schedule uses a monotonic clock.
- `passed` for every command.

Stdout gets one summary line, for example
`direct PASS ops=30000 opsPerSecond=... elapsed=...s seed=42 ... trace=789d18601483`.
