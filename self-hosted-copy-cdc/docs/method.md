# Method

How the data is generated, what each path does, how it is timed and why. The A/B framing and the folder layout are
in [../README.md](../README.md).

## Workload

`copybench` derives everything from one seed, so A and B replay exactly the same operations. Each run records the
trace's SHA-256 (`traceSha256`) to prove it.

| Choice | Why |
| --- | --- |
| Initial documents, then a backlog of operations | Copy is measured catching up on a fixed backlog, not on a live trickle. |
| Sizes: Small 30k + 30k, Medium 1M + 1M, Large 10M + 5M | Small checks the flow; Medium is the main comparison; Large shows scaling. |
| `_id` is a random-looking signed 64-bit integer (a bijection of the document index) | Writes spread over the whole `_id` index like real keys instead of appending at one end; keys are unique without keeping a key set in memory. |
| Each backlog op is an insert with probability 0.5, otherwise an update; inserts and updates interleave randomly | A realistic mixed change stream rather than separate insert and update phases. |
| An update picks a document uniformly among all that exist at that point, including ones inserted earlier in the backlog | About a third of the documents change, and about 6% change more than once, so the order of changes per key matters and is checked. |
| A document is about 1 KB: `_id`, `seq`, `group`, `note`, a random hex `payload` | The agreed document size. `seq` is the number of the last op that touched the document, which makes the final state checkable. |
| A source update sets only `seq` and `note` (`$set`) | A normal partial update; the change stream carries the full document to Copy (pre/post images enabled). |
| Every integer is Int64 | Tapstate writes integers as Int64, so both paths end with identical BSON and the check can compare types strictly. |
| Only the `_id` index; `w: majority, j: true` | The agreed indexes and durability, identical on both paths. |

## Procedure

Every run starts from a clean cluster: each MongoDB node's data directory is wiped and its replica set re-initialized,
Tapstate is reinstalled, and the OS page cache is dropped. Each node's reset check is saved with the run.

**A, direct write.** Load the initial documents into the target and wait until the database nodes are quiet
([Quiet start](#quiet-start)). `copybench direct` builds every request in memory, has each worker ping the shared
client pool, then replays the backlog to the target. Only the replay is timed.

**B, Copy with SRS.**

1. Load the initial documents into the source.
2. Apply the pipeline ([`../tapstate/pipeline/copy.tap.yml`](../tapstate/pipeline/copy.tap.yml), `srs: true`) and
   start it. Copy snapshots the source into the target and switches to change capture. The capture starts from a
   position taken before the snapshot, which the MongoDB connector rounds down to the whole second, so it can capture
   the last second of the initial load again; Tapstate delivers at least once and the upsert sink absorbs this
   overlap. The pipeline writes some of these repeats and skips others, so the target's counters cannot tell when
   they are done. The pipeline has its state once the target holds every initial document and the pipeline has
   read every event captured so far: its SRS read position (`srs_consumer_offsets` in the store) equals the ring's
   largest sequence, with the ring and the target's update count no longer changing. Then the resolved plan
   (`GET /api/pipelines/<id>/status`, saved as `plan.json`) must hold exactly two nodes, the source `src_<label>` and
   the sink `serve.output`, each with the effective parallelism and batch of `rig/params.env`; anything else fails
   the run. A setting in a pipeline document does not prove what the server runs with, the plan does.
3. Stop the pipeline and keep that state, then stop the whole Tapstate server (`docker stop`). Tapstate is measured
   as one pipeline including SRS, so nothing of it may run while the backlog is written. Stopping the pipeline alone
   is not enough: at revision 1b8c0e08 the source connection keeps its own SRS capture (a `mode: cdc` source with SRS on by
   default captures whether or not a pipeline consumes it), which would take part of the backlog into SRS before the
   timer starts.
4. Write the backlog to the source. This builds the lag that Copy must replay. Writing it while Tapstate is down
   makes the backlog fixed and independent of how fast the source can be written. The SRS ring bounds in the store
   are read before and after the prewrite; any ring that changed makes the run invalid. After the replay, the rings
   must have grown by exactly the backlog size: anything else means a second capture or snapshot-phase events
   replayed inside the timer, and the run is invalid.
5. Wait until the database nodes are quiet ([Quiet start](#quiet-start)). Start the server, wait until it is ready,
   and resume the same pipeline; a server restart alone does not resume
   it, because its stored desired state is still STOPPED. The time from the server start to the last write
   reaching the target is measured, so server startup, the SRS capture of the backlog and the replay all lie
   inside it.

## Quiet start

Both timers wait for the same idle database nodes. Without this, A's timer ran while the target was still writing
back the initial load it had just received (a WiredTiger checkpoint and the OS page cache), which slowed A and
understated the gap.

Right before each timer the run script calls `quiet_point` (`rig/lib.sh`), which leaves a request file on the
runtime. `rig/run-on-cluster.sh` sees it in its poll (every `JOB_POLL_S`, 10 s), runs [`rig/wait-quiet.sh`](../rig/wait-quiet.sh) on the
source, store and target in turn, then once more on all three with `QUIET_S=3` as the confirmation, and hands the
verdicts back as the run's `quiet.json`. A node is quiet after `QUIET_S` (default 5) seconds in a row with no
checkpoint running, WiredTiger dirty cache below 64 MB, disk writes below 5 MB/s at util below 10 %, and the kernel's
`Dirty` + `Writeback` below 64 MB; each reading is O(1) (one `serverStatus`, `/proc/diskstats`, `/proc/meminfo`).
Each of the six waits gives up after `QUIET_TIMEOUT_S` (default 300 s) with `"quiet": false`, so the whole wait takes
at most about six times that (30 minutes); `quiet_point` waits that long plus one poll and 10 s per wait for the ssh
hop, so a slow wait does not time it out. If a confirming verdict is `"quiet": false`, the run fails before its timer
starts: `quiet_point` exits non-zero and `run-on-cluster.sh` logs FAIL NOT QUIET; a node that gives no verdict at all
fails the run as well. `profiling/s4-2026-12-27/final_table.py` also fails a run whose `quiet.json` is missing or not
quiet at the timer, which covers runs recorded before this check. `JOB_TIMEOUT_S` counts the quiet
waits as well. Without `run-on-cluster.sh`, set `QUIET_WAIT=0` to skip the wait.

`quiet.json` holds `waitMs` (from the first node's wait to the confirmation), `first` (each node's first verdict) and
`atTimer` (the confirming verdicts). Each verdict is the last line of `wait-quiet.sh`, for example:

```json
{"role": "target", "quiet": true, "waitMs": 7142, "endEpochMs": 1798465411597, "checkpointProgressState": 0, "wtDirtyMB": 0.6, "diskWriteMBps": 0.0, "diskUtilPct": 0, "osDirtyWritebackMB": 5.5}
```

The wait is untimed on both paths; `final_table.py` prints it per run.

## Timing

**A** times inside the writer with a monotonic clock: from the first request to the last acknowledgement.

**B** has no single writer to time, so `rig/run-copy.sh` takes the wall clock just before `docker start`. The timer
stops at the first 100 ms poll where the benchmark collection's update count (the `top` command's for
`<target db>.<coll>`) has grown by the backlog size, because each backlog op reaches the target as one update
statement. The count is taken when the statement runs,
a few milliseconds before its journaled acknowledgement. The headline is `startToMatchSeconds` and its ops/s. The
summary also splits it into `startToReadyMs` (server start until a login works and the pipeline status reads
STOPPED), `readyToResumeMs` (the resume call) and `resumeToMatchMs` (capture and replay), so the startup share can
be read off. Each poll also reads every SRS ring's `largestSequence` in the store (`srs-timeline.jsonl`, one line per poll:
`t`, `targetUpdates`, `rings`). The results table gives, relative to the server start, when every ring had appended
the backlog size since the first poll (capture and SRS append done; a second ring holds the same changes, so rings are not summed) and when the target had.

**Every poll during a timed phase is O(1).** It reads counters (one `top`) and a few ring documents by `_id`, and never scans data. The full check runs only after
the timer, and it fails the run on any mismatch. That check compares document count, `sum(seq)` and 1,000 sampled
documents field by field.

The count covers the benchmark collection, so nothing else may update it during a run. A replayed op that is
counted twice would end the timer early; only the full check would catch it. The server-wide counters are not used
for this because mongod also writes by itself: every `logicalSessionRefreshMillis` (300 s by default) its logical
session refresh updates and removes about 330 `config.system.sessions` entries. The write counters read right before
and after the replay (`target-writes.json` for B, `opcounters.json` for A) hold both the server-wide counts and
`namespace`, the benchmark collection's; a run's statement count is checked against `namespace`
(`profiling/s4-2026-12-27/final_table.py`).
