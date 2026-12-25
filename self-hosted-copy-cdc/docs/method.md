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

**A, direct write.** Load the initial documents into the target. `copybench direct` builds every request in memory,
has each worker ping the shared client pool, then replays the backlog to the target. Only the replay is timed.

**B, Copy with SRS.**

1. Load the initial documents into the source.
2. Apply the pipeline ([`../tapstate/pipeline/copy.tap.yml`](../tapstate/pipeline/copy.tap.yml), `srs: true`) and
   start it. Copy snapshots the source into the target and switches to change capture. The capture starts from a
   position taken before the snapshot, which the MongoDB connector rounds down to the whole second, so it can capture
   the last second of the initial load again; Tapstate delivers at least once and the upsert sink absorbs this
   overlap. The pipeline writes some of these repeats and skips others, so the target's counters cannot tell when
   they are done. The pipeline has its state once the target holds every initial document and the pipeline has
   read every event captured so far: its SRS read position (`srs_consumer_offsets` in the store) equals the ring's
   largest sequence, with the ring and the target's update count no longer changing.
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
5. Start the server, wait until it is ready, and resume the same pipeline; a server restart alone does not resume
   it, because its stored desired state is still STOPPED. The time from the server start to the last write
   reaching the target is measured, so server startup, the SRS capture of the backlog and the replay all lie
   inside it.

## Timing

**A** times inside the writer with a monotonic clock: from the first request to the last acknowledgement.

**B** has no single writer to time, so `rig/run-copy.sh` takes the wall clock just before `docker start`. The timer
stops at the first 100 ms poll where the target's `serverStatus` `opcounters.update` has grown by the backlog size,
because each backlog op reaches the target as one update statement. The counter is counted when the statement runs,
a few milliseconds before its journaled acknowledgement. The headline is `startToMatchSeconds` and its ops/s. The
summary also splits it into `startToReadyMs` (server start until a login works and the pipeline status reads
STOPPED), `readyToResumeMs` (the resume call) and `resumeToMatchMs` (capture and replay), so the startup share can
be read off. Each poll also reads every SRS ring's `largestSequence` in the store (`srs-timeline.jsonl`, one line per poll:
`t`, `targetUpdates`, `rings`). The results table gives, relative to the server start, when every ring had appended
the backlog size since the first poll (capture and SRS append done; a second ring holds the same changes, so rings are not summed) and when the target had.

**Every poll during a timed phase is O(1).** It reads counters and a few ring documents by `_id`, and never scans data. The full check runs only after
the timer, and it fails the run on any mismatch. That check compares document count, `sum(seq)` and 1,000 sampled
documents field by field.

The counter covers the whole target mongod, so nothing else may update the target during a run. A replayed op that is
counted twice would end the timer early; only the full check would catch it.
