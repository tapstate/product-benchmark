# Profiling a Copy run

Diagnostics run next to a B run (`rig/run-copy.sh`) to find where its replay time goes, the analysis of what they
record, the builds of patched server images and the queues that ran a profile's runs. No collector changes the run;
a profiler adds overhead, so runs with one locate time and are not timed.
Collectors write into an output directory on the host they run on (default `~/probe/<label>`); copy it back
afterwards. The shell scripts need what the harness hosts already have (Docker, sudo on the DB hosts); the Python
scripts need only the standard library.

## Collect

| Script | Host | What it records | Output |
| --- | --- | --- | --- |
| `asprof-replay.sh LABEL wall\|cpu` | runtime | async-profiler on the Tapstate server from its start for the replay to the end of the harness timer, per thread: wall clock every 20 ms or CPU every 10 ms; `/proc` thread snapshots at start and stop; wall only, three thread dumps 5 s apart | `prof.jfr`, `wall*.collapsed` or `cpu*.collapsed`, flame graph HTML, `start.tsv`, `stop.tsv`, `dump1..3.txt`, `times.txt` |
| `thread-snapshot.sh LABEL` | runtime | two snapshots of every server thread's `/proc/<jvm>/task/<tid>/stat` 10 s apart, 40 s into the replay | `t0.tsv`, `t1.tsv`, `times.txt` |
| `rate-probe.sh LABEL [SAMPLES]` | runtime | every 30 s: the pipeline's SRS read position, the SRS ring's tail sequence and the target's update counter | lines on stdout |
| `serverstatus-timeline.sh OUT_DIR ROLE MINUTES` | store or target | `serverStatus` every 500 ms: `opLatencies`, `transactions`, `opcounters`, WiredTiger log and transaction counters | `ss-<role>.jsonl` |
| `mongod-thread-top.sh OUT_FILE [SNAPSHOTS]` | store | `top -H` of mongod every 2 s | `OUT_FILE` |
| `store-profiler-enable.sh OUT_DIR` | store | turns on the store's profiler for write conflicts and every operation on the documents SRS append and trim share (`srs_log_bounds`, `workload_claims`, `srs_cdc_capabilities`, `srs_chains`, deletes of `srs_events`) | `enable.out` |
| `store-profiler-collect.sh OUT_DIR` | store | after the run: turns the profiler off and exports it | `profile.jsonl.gz`, `transactions-end.json` |
| `txn-cost.sh` | runtime, idle store | median time of one transaction of 690 documents of about 2 KB per write method (`$replaceWith` upsert as the SRS append writes, `replaceOne` upsert, insert) | lines on stdout |

`asprof-replay.sh` needs an unpacked async-profiler 4.x (`AP`); it attaches through `asprof` inside the server
container, whose JRE has no `jcmd`. `rate-probe.sh` and `txn-cost.sh` take `STORE_URI` and `TARGET_URI` as in
`rig/params.env` and run mongosh from the image pinned in `rig/pins.env`. Each script's header lists its options.

## Analyse

| Script | Input | Prints |
| --- | --- | --- |
| `wall_stages.py DIR SUMMARY_JSON` | `wall-runnable.collapsed`, `wall-sleeping.collapsed`, the run's `summary.json` | per Copy stage S1–S8 and the consumer checkpoint (threads mapped by name and, for Jet threads, by stack): runnable and sleeping share, top stack signatures, and each thread's busy share: runnable or in a MongoDB socket read or write, 20 ms per sample, as a share of the replay (`startEpochMs` to `matchEpochMs`) |
| `store_write_time.py DIR` | `wall.collapsed` | seconds the SRS append threads (Hazelcast partition threads in `MongoSrsLogStore`) spend per Tapstate frame and MongoDB driver operation, waiting on the socket or on CPU |
| `cpu_stages.py CPU_COLLAPSED SECONDS` | `cpu.collapsed`, profiled seconds | JVM cores used, CPU share per stage, heaviest stacks |
| `serverstatus_delta.py SS_JSONL SUMMARY_JSON` | `ss-store.jsonl`, the run's `summary.json` | differences over the replay (readings nearest `startEpochMs` and `matchEpochMs`): transactions started, committed, aborted; updates, deletes; WiredTiger update conflicts; transaction busy share; aborts per 20 s |
| `mongod_thread_top.py TOP_FILE START END` | `mongod-thread-top.sh` output, replay start and end as `HH:MM:SS` | median and p90 %CPU of the busiest `conn*` thread, and the sum over all of them per snapshot |
| `store_profiler_table.py PROFILE_JSONL_GZ SUMMARY_JSON` | `profile.jsonl.gz`, the run's `summary.json` | write conflicts in the replay; updates by collection, `_id` prefix, update shape and outcome; conflicting claim and chain-root updates by field; append batches (one per committed `$max largestSequence`, sized by the step from the previous one): count, mean size, share at the largest size |
| `cpu_seconds.py RUN_DIR...` | the run's `summary.json` and `sample-*.jsonl` | CPU-seconds per process over the replay: each sample's rate times its interval, summed over the samples from `startEpochMs` to `matchEpochMs` |

From `rate-probe.sh` lines, per window: captured events/s = change of the tail sequence / seconds, read events/s =
change of the read position / seconds, read lag = tail − read. CPU percentiles and memory per process over the
replay come from the harness's own sampler: `python3 rig/sample_summary.py <run dir> <run dir>/phases.jsonl`.

## Patched server images

Both scripts run on a host with Docker and the base image (the runtime host). They take the tapstate sources of one
commit in `SRC_DIR` (for example `git -C <checkout> archive <commit> <paths> | tar x -C <dir>`), compile them with
javac 21 against the image's own classes and jars, replace only classes inside the image's `tapstate.jar`, and
label the new image `io.tapstate.benchmark.patched-commit=<commit>` (see Running in the top-level README); the base
revision label that `rig/run-on-cluster.sh` checks stays.

| Script | Replaces |
| --- | --- |
| `patch-image-classes.sh BASE_IMAGE NEW_TAG COMMIT SOURCE...` | the classes of each source file, compiled together, in its module's jar |
| `patch-image-module.sh BASE_IMAGE NEW_TAG COMMIT MODULE_DIR` | every class of one module, compiled against the image's other jars, in that module's jar |

The 12-25 profile built five images this way from the pinned image and commits of the DaladaLee/tapstate fork, with
the sources sent inline and without the patched-commit label: `-diag1`, `-diag2`, `-diag4`, `-diag5` (diagnostic
switches) and `-split` (the split SRS bounds module). They are earlier builds and are not listed here.

## Run queues

`queues/` holds the Bench Host scripts that ran a profile's runs one after another with `rig/run-on-cluster.sh`;
each header lists its runs, image and JVM options. They append progress to a queue log under
`~/copybench/results` and keep the lease.

| Script | Cluster | Runs |
| --- | --- | --- |
| `trim-page-ab.sh ENV_ID` | a ready one | c1, f2, c2, f3: diag 4, default trim page against 100,000 |
| `trim-publish-last.sh ENV_ID` | the same, after the previous | e5, e6: diag 5, with the store's `serverStatus` timeline |
| `trim-page-profile.sh ENV_ID` | the same, after the previous | p1: diag 4, page 100,000, wall-clock profile and store timeline |
| `write-conflict-profile.sh` | leases one | wc1: unmodified image, store profiler |
| `split-ab.sh` | leases one | builds `-split`; k1, s1, k2, s2, k3, s3 alternating unmodified and split, then wc2 with the store profiler |
| `direct-writer.sh` | `split-ab.sh`'s, after it | d1, d2, d3: path A only |

`trim-publish-last.sh` and `trim-page-profile.sh` start collectors that run detached, so they expect a copy of
`profiling/` on the nodes (`NODE_PROFILING`, default `~/profiling`); `write-conflict-profile.sh` and `split-ab.sh`
send the scripts they need over `bench ssh`.

## Example

A Medium B run with a wall-clock profile, store counters and the store profiler; `<label>` is the run's label and
`<run dir>` its copied-back result directory:

```sh
# runtime, right after the run starts
AP=$HOME/async-profiler-4.6-linux-x64 setsid nohup sh profiling/asprof-replay.sh <label> wall > prof.out 2>&1 < /dev/null &
# store, once the run's node resets are done
setsid nohup sh profiling/serverstatus-timeline.sh ~/probe/<label> store 16 > /dev/null 2>&1 < /dev/null &
sh profiling/store-profiler-enable.sh ~/probe/<label>
# store, after the run
sh profiling/store-profiler-collect.sh ~/probe/<label>
# anywhere, with the probe directories copied back
python3 profiling/wall_stages.py runtime/probe/<label> <run dir>/summary.json
python3 profiling/store_write_time.py runtime/probe/<label>
python3 profiling/serverstatus_delta.py store/probe/<label>/ss-store.jsonl <run dir>/summary.json
python3 profiling/store_profiler_table.py store/probe/<label>/profile.jsonl.gz <run dir>/summary.json
```

## S4 profile and campaigns (`s4-2026-12-27/`)

The scripts of the later Copy profiles (S4, the serial SRS append) and of the stacked campaigns. The Bench Host ones
source `lib.sh`: the lease id in `~/s4/env`, the harness copy in `~/s4/shc` (its commit in `~/s4/shc/COMMIT`, logged
with every run) and progress lines in `~/copybench/results/s4-progress.log`. Each run's results land in
`~/copybench/results/<env>---<label>/`: the run directory of `rig/run-on-cluster.sh` plus `nodes/<role>/probe/<label>/`.

### Collect

| Script | Host | What it records | Output |
| --- | --- | --- | --- |
| `run.sh LABEL IMAGE_TAG` | Bench Host | one fully reset Medium B run of `copybench/tapstate:IMAGE_TAG` with `store-probe.sh` on the store; `PROBE_TARGET=1` on the target too; `PHASE_A=1` adds `rt.sh` (wall), the store profiler (`prof-on.js`, `PROFILE_ALL=1` for every cache-db operation) and `perf.sh` 40 s after the server start; a label starting with `a_` runs path A with the same probes; `TAPSTATE_JAVA_OPTS`, `SOURCE_TEMPLATE` and `SOURCE_BATCH` pass through | the run directory, the pulled probes, `mongod-slow.log.gz` (commit and bounds log lines, `PHASE_A`) |
| `rt.sh LABEL wall\|cpu` | runtime | async-profiler 4.6 on the server from its start to the timer end (wall 20 ms or CPU 10 ms, per thread); `/proc` thread CPU every 2 s; wall only, a thread dump every 10 s | `prof.jfr`, `wall*.collapsed` or `cpu.collapsed`, flame graph HTML, `win/<s>/wall-{runnable,sleeping}.collapsed` (20 s windows), `threads.tsv.gz`, `dump<n>.txt`, `times.txt` |
| `store-probe.sh LABEL MINUTES` | store or target | every 500 ms `serverStatus` (opLatencies, transactions, opcounters, WiredTiger checkpoint, log, transaction, cache, block-manager, connection) and the cache db's per-collection `top`; `top -H` of mongod and `/proc/diskstats` every 1 s | `ss.jsonl`, `top.txt`, `disk.txt`, `top-pid.txt` |
| `prof-on.js`, `prof-off.js` | store, in the mongod container | every 100th SRS event upsert, every event insert and delete, every `srs_log_bounds` operation, every write conflict and every `commitTransaction`; `prof-off.js` exports with event documents replaced by their BSON size | `profile.jsonl.gz` |
| `perf.sh LABEL SECONDS` | store | Linux perf of mongod at 999 Hz with call graphs | `perf-threads.txt`, `perf-busy.txt`, `perf-all.txt`, `perf-script.txt.gz` |
| `target-top.sh TAG` | Bench Host | one read-only snapshot of the target: opcounters, logical session cache, `logicalSessionRefreshMillis`, `config.system.sessions` count, per-namespace `top` counts | `~/s4/target-top-TAG.json` |
| `mongod-alloc.sh` | store | transparent huge pages, the container's `GLIBC_TUNABLES`, mongod's allocator log lines, tcmalloc's per-CPU cache flag | stdout |
| `refcheck.js` | any mongod (`mongosh --quiet refcheck.js`) | whether nested `$ref` / `$id` / `$db` fields are accepted and stored the same by an insert and by a `$replaceWith` upsert; uses and drops the database `refcheck_tmp` | stdout |
| `docsize.js` | store, after a run and before the next reset | `srs_events` collection stats and the BSON size of each top-level field of the three newest events | stdout |

### Images

| Script | Builds |
| --- | --- |
| `build.sh TAG COMMIT SRC_TGZ` | `copybench/tapstate:TAG` on the runtime node: `BASE` (default the pinned base image) with `MODULE` (default `adapters/adapter-mongo-store`) recompiled from `SRC_TGZ` by `../patch-image-module.sh`, or only the classes in `SOURCES` by `../patch-image-classes.sh`; `LOAD=1` loads the base tarball first |
| `build-full.sh COMMIT...` | `copybench/tapstate:<first 8 hex of COMMIT>` by `../../tapstate/build-image.sh` from a clone of the fork on the runtime node, checks the revision label and records COMMIT in `~/s4/revs/<tag>`, which `run.sh` passes as `TAPSTATE_REVISION` |

### Campaigns

`queue.sh LABEL:IMAGE_TAG...` runs `run.sh` per argument in turn. `final.sh ROUNDS` runs, per round, one B run per
step of `STEPS` (`label-prefix:image[:hb][:o8] ...`) and one A run after them (`A_FIRST=1` before them, `A_RUNS=0`
none), A through `run.sh` with an `a_` label so that both paths have the store and target probed; `FIRST` is the
first round. It stops at the first failed run or when `~/s4/stop`
exists. The step flags set the server and source configuration:

| Flag | Server JVM options | Source document, batch |
| --- | --- | --- |
| none | `tapstate/install.sh`'s default (`-XX:MaxRAMPercentage=65.0`) | `source.tap.yml`, 1024 |
| `hb` | `-XX:MaxRAMPercentage=65.0 -Dtapstate.hz.heartbeat-interval=1s` (1 s Hazelcast heartbeat, same heap) | as without it |
| `o8` | as without it | `source-batch.tap.yml`, 8192 |

`queues/` holds the Bench Host wrappers that ran these one after another. They are records: each is kept as it ran
(process ids and paths of that day included, header comments aside), so they are read, not rerun. Wrappers that were
cancelled before they started a run are not kept, except `abc-campaign2.sh`.

| Script | Runs |
| --- | --- |
| `arun.sh LABEL...` | path A runs (fd1–fd3 of the first stacked campaign) |
| `q2.sh LABEL:IMAGE_TAG...` | `queue.sh` with the arguments once the running `queue.sh` has ended |
| `after.sh "COMMANDS"` | the commands once no S4 run, queue or wrapper is running |
| `w2.sh`, `w4.sh` | profiled runs w2 and w4 |
| `stack-round1.sh`, `stack-round1-o3.sh`, `stack-rounds23.sh` | the stacked campaign on main: round 1 after fm1, the O3 image build and its round-1 run f31, rounds 2–3 |
| `w5b.sh` | profiled run w5, then A run wa5 with the store and target probed |
| `q1.sh` | quiet-aligned A fdq1 and B fq31 |
| `o6a.sh`, `o6b.sh`, `w6.sh` | builds and runs o6a1 (stopped during its load) and o6b1, both changes dropped; profiled run w6 |
| `abc-round1.sh` | A fd1, B fb1 (main), C fc1 (O3 with `hb` and `o8`) |
| `abc-campaign.sh` | the full A / B / C campaign after `abc-round1.sh`: builds the four missing step images, round 1's other steps (fs1 to f31), then rounds 2–3 of all nine groups with A first |
| `abc-campaign2.sh` | nothing: cancelled before it started a run; it would have taken over rounds 2–3 with probed A runs |
| `abc-profile.sh` | `target-top.sh` after fc1, profiled run p1, two idle target snapshots 360 s apart |

### Change codes

The scripts' comments and steps name the changes O1–O6 and O8 (no change was ever coded O7). The measured chain is
the branch `stack-2026-12-28-v3` of the fork `DaladaLee/tapstate`, one commit per step; an image tagged with 8 hex
digits is a full build of a step's commit (`build-full.sh`).

| Code | Change | Commit on `stack-2026-12-28-v3` |
| --- | --- | --- |
| main | Tapstate `main` the chain starts from | `2d9555ecdd57c112c6e680d2280a653c00d40529` |
| split | SRS log bounds split into a head and a tail document (tapstate/tapstate#2018) | `d79bdb09cca99e8e37913031136bb1e06c954cc4` |
| O1 | new SRS events inserted directly instead of upserted | `781e565f3e71ed922dd0f7de3f8009f785e2c4bd` |
| O2 | the hot ring read a run at a time instead of one record at a time | `0e55ffe823ba726d6b65fa42eb76ba50bcca63fb` |
| O4 | a shared source whose capture permit is refused before the member is admitted retried soon | `382d816da7bc21c26bc6ce1ae62fd7ed1d51f044` |
| O3 | the source reads the next CDC batch while the SRS writes the last one | `6ea6ccbe75552f88fd2899ed674d52d78b3bbc4e` |
| O5 | 1 s Hazelcast heartbeat, a server option | step flag `hb` |
| O8 | source execution batch 8192, a pipeline setting | step flag `o8` |

The profiles of 12-25 to 12-27 ran earlier builds of these changes and two dropped attempts (O6a: larger deliveries
and rings; O6b: a hand-off depth of 2). The image tags in their scripts and queue records name those builds, which
are not listed here.

### Analyse

`RUN_DIR` is a result directory `<env>---<label>`.

| Script | Input | Prints |
| --- | --- | --- |
| `s4_profile.py RUN_DIR` | `profile.jsonl.gz`, `summary.json` | per namespace and op over the replay: count, median and p90 of micros, cpuNanos and planning time, keys and documents examined, upserts, write conflicts, plan summaries, document size; commit micros |
| `s4_split.py RUN_DIR` | `rt.sh` windows, `ss.jsonl` | per 20 s window, S4's milliseconds per append batch by what the append thread does (idle, existence query, insert, bounds, daily count, capabilities, commit, session, model checks, encode, other), each as wait and CPU |
| `wt_timeline.py RUN_DIR [STEP_S] [ROLE]` | `ss.jsonl`, `disk.txt`, `mongod-slow.log.gz` if present | per window over the replay (path A: over the direct writer's timer): checkpoints, MB reconciled, journal MB and syncs, disk writes, MB/s, ms per write and util, mean commit ms, `srs_events` update time; `ROLE` `target` reads the target's probe |
| `perf_frames.py PERF_SCRIPT_GZ [ROOT_FRAME]` | `perf-script.txt.gz` | samples per command kind of the conn threads, then for stacks holding `ROOT_FRAME` (default the update command) the share per bucket (allocator, WiredTiger, oplog, index keys, pipeline parse, ...) and the top leaf frames |
| `ab_table.py RUN_DIR...` | `summary.json`, `server.json`, `ss.jsonl` | per run: image, patched commit, B seconds, verify, srsOk, `srs_events` update and insert counts and store ms per 1,000 events, aborted transactions; median and min–max per image |
| `final_table.py --order STEP,... RUN_DIR...` | the run directories, `quiet.json`, `plan.json`, `srs-evidence.json`, `phases.jsonl`, `sample-<role>.jsonl` | per B run: B split into startup (to the first SRS append) and replay, quiet wait; per A run: elapsed and preparation; per step of `--order` (label prefixes, base step first; a label matching no step, a step without runs, or a step whose runs differ in image, JVM options or source batch stops it): medians and min–max over the accepted runs, B / A and replay / A, Copy's share of the direct rate on the replay and the total rate, the rate change over the previous and the first step, the server's CPU-seconds; per run the checks (quiet at the timer among them), and the excluded runs, which no aggregate uses; per run and process (copybench, the server, the three mongod) over the timed phase: CPU p50 / mean / p95, CPU-seconds, peak RSS, VmHWM |

`../s4-2026-12-26/commit_join.py` and `../s4-2026-12-26/q_timeline.py` read these runs as well.

### Example

```sh
# Bench Host: a full build, one profiled run with the target probed, then a campaign round
sh profiling/s4-2026-12-27/build-full.sh <commit>
TAPSTATE_JAVA_OPTS="-XX:MaxRAMPercentage=65.0 -Dtapstate.hz.heartbeat-interval=1s" PHASE_A=1 PROFILE_ALL=1 PROBE_TARGET=1 \
  sh profiling/s4-2026-12-27/run.sh b_medium_w1 <first 8 hex of commit>
A_FIRST=1 STEPS="fb:<base tag> fc:<candidate tag>:hb:o8" sh profiling/s4-2026-12-27/final.sh 1
# anywhere, with the result directories copied back
python3 -I profiling/s4-2026-12-27/s4_split.py <env>---b_medium_w1
python3 -I profiling/wall_stages.py <env>---b_medium_w1/nodes/runtime/probe/b_medium_w1 <env>---b_medium_w1/b_medium_w1/summary.json
python3 -I profiling/s4-2026-12-26/q_timeline.py <env>---b_medium_w1
python3 -I profiling/s4-2026-12-27/wt_timeline.py <env>---b_medium_w1 5
python3 -I profiling/s4-2026-12-27/wt_timeline.py <env>---b_medium_w1 5 target
python3 -I profiling/s4-2026-12-26/commit_join.py <env>---b_medium_w1
python3 -I profiling/s4-2026-12-27/final_table.py --order fb,fc <env>---a_medium_fd1 <env>---b_medium_fb1 <env>---b_medium_fc1
```

## #2156 campaign (`c2156-2027-01-01/`)

The checks, result tables and profile analyses of the campaign on tapstate/tapstate#2156, as they ran on the Bench
Host. Each script's header lists its inputs and checks; `tests/test_c2156_*.py` hold their tests.

| Script | Input | Prints |
| --- | --- | --- |
| `c2156_record.py GROUP SPEC ROUND RESULTS LABEL CAMPAIGN_DIR HARNESS ENV` | one run's directory, the group's image and the netem readings | one JSON record of the run, or exits 1 when the run does not belong to its group (image, patches, store metrics, counting-patch lines, GC pauses) |
| `c2156_table.py --rig RIG_DIR [--results ROOT] RECORD...` | the records, each run's `srs-timeline.jsonl` and samples | Markdown tables: per group medians (min–max), load commands per reload transaction, one row per run |
| `c2156_probe_lines.py SUMMARY SRS_LINES` | a V4 profiling run's `summary.json` and its server's `SRS_` lines | the probe lines' totals for the timed JVM, or exits 1 when a probe metric cannot be read |
| `c2156_profile_files.py RUNTIME_DIR STORE_DIR` | a profiling run's pulled runtime profiles and store profiler export | the thread dump and profiled operation counts, or exits 1 naming the missing profile |
| `wall_stage_samples.py DIR` | `wall-runnable.collapsed`, `wall-sleeping.collapsed` | per Copy stage S1–S8: threads, runnable and sleeping samples, top stack signatures; unlike `../wall_stages.py` no `summary.json`, no busy share, the consumer checkpoint counted in S5 |
| `futwait.py DIR` | `wall-runnable.collapsed`, `wall-sleeping.collapsed` | for S3 and S5: share of samples per wait (Hazelcast future, MongoDB socket read, runnable, sleeping) and the two deepest `io.tapstate` frames |
| `s4ops.py DIR SECONDS APPENDS` | the same two files; profile seconds and SRS appends in them | the busiest partition thread (S4): ms per append and share by idle, CPU or wait kind, MongoDB driver operation and deepest `io.tapstate` frame |
| `s4split.py DIR TID SECONDS APPENDS` | the same two files; the S4 thread id from `s4ops.py` | that thread's ms per append by ring-store entry (`storeAll`, `load`, idle, other) and socket, CPU or other wait, then by driver operation and deepest frame |
| `dumps.py DIR` | `dump*.txt` (`jcmd Thread.print`) | for S3, S5 and each S4 partition thread: how many dumps show each state, wait and top `io.tapstate` frames |
| `mcmd.py MPROF_JSONL` | a level-2 mongod profile export: a window line, then one JSON line per `system.profile` entry | operations and summed millis; per command and per collection x command: count, mean, p99, max millis |
| `mprof.py MPROF_JSONL` | the same export | transactions by kind (append, load: a reload, other): count per append and profiled commands per transaction; update statements and commands outside transactions per append |
| `loadbins.py BENCH_LINES [BIN_S]` or `loadbins.py BENCH_LINES FROM_MS TO_MS` | a run's `bench-lines.txt` | per 300 s (or `BIN_S`) bin from the first ring tail move: appends, reloads, reloads per append; with a window: its `SRS_LOAD_COMMANDS` and `SRS_READ_DURABLE` deltas and the sequence gap percentiles |
| `c2156_ring_stays.py BENCH_LINES [SPLIT_S]` | a run's `bench-lines.txt` | appends while the reader is inside the ring (gap <= 1024) before and after `SPLIT_S` (default 130 s) and outside it, reloads per outside batch; batched reads (the gap drops by more than 1500 within a second), their landing gap percentiles, and for each landing inside the ring how long the reader stays there |
| `c2156_submit_times.py SERVER_LOG_GZ` | a run's `server.log.gz` | the timed JVM's Jet job submits (after its last "Tapstate application is ready" line): per job its name, submit and execution times and its submit relative to the first job's, or exits 1 when no job was submitted |

The runs themselves come from the shell scripts next to them, deployed on the Bench Host as `~/s4/c2156/` with the
harness commit in `~/s4/shc` (each header gives its usage):

| Script | Does |
| --- | --- |
| `c2156-lib.sh` | sourced by the others: the groups, their images and conditions, the record spec |
| `c2156-setup.sh HARNESS` | puts one harness commit into `~/s4/shc` and builds its jar on the runtime node |
| `c2156-images.sh GROUP=BRANCH...` | builds each group's image on the runtime node from the fork branch and checks what it contains |
| `c2156-netem.sh up\|set\|verify\|down DELAY_MS` | the runtime -> store netem delay |
| `c2156-round.sh PHASE ROUND [GROUP...]` | one round: a run per group, then its record (`c2156_record.py`); `extra-groups.tsv` adds the forced-overwrite groups |
| `c2156-profile.sh GROUP` | a profiling run: `p-rt.sh` on the runtime, `p-mprof.sh` on the store, then the probe and profile checks |
| `c2156-diag.sh` | the na-stall diagnostic: one run of the NA image with thread dumps (`p-diag-rt.sh`) from the timer start to the first target update; writes no record |
| `c2156-reload-commands.sh LABEL SECONDS` | during a replay, every SRS and cache-identity read of the store in a window with its filter, plus the ring's context and chain rows; `c2156_reload_txns.py` groups them into transactions |

`l2-chain.sh`, `p4n-slot.sh` and `l2-tail.sh` are the sequence the second lease ran; `l3-na.sh` and `l3-na3.sh` the
third lease's two na diagnostics (the pipeline-diagnostics logger at DEBUG, then a control with the default options);
`l4-ow3.sh` the fourth lease's OW3 run whose reload transactions `c2156-reload-commands.sh` captured.

## 12-28 profile of the final stack (`s4-2026-12-28/`)

The analyses of the profiled run p1 (the final stack with a 1 s heartbeat and source batch 8192), as they ran; they
read a `run.sh` result directory with `PHASE_A=1 PROFILE_ALL=1 PROBE_TARGET=1`. `grid.py` replaces an earlier
one-off of the same 20 ms grid that was not kept.

| Script | Input | Prints |
| --- | --- | --- |
| `grid.py JFR_TEXT RUN_DIR S4_THREAD WINDOWS` | `jfr print --stack-depth 64 --events profiler.WallClockSample` of `rt.sh`'s `prof.jfr`; the S4 thread's name (the busiest partition thread in `wall_stages.py`); 5 s window starts relative to the server start | per 20 ms slot in which S1, S3, the append thread and S4 all have samples: S4's state counts and busy share, what the other three do while S4 is busy or idle, and S4 idle by (append thread, S1); a name that matches no thread ends in a division by zero |
| `batches.py RUN_DIR WINDOWS` | `profile.jsonl.gz` | SRS append batches (`srs_events` inserts) and events in the windows: events per batch, ms per batch, events/s |
| `cap5.py RUN_DIR WT_STORE WT_TARGET` | `srs-timeline.jsonl`, the outputs of `wt_timeline.py RUN_DIR 5` and `wt_timeline.py RUN_DIR 5 target` | capture and target rate per 5 s with each node's disk MB/s and util, and the steady capture rate (store util < 30 %) |
| `tail.py RUN_DIR` | `srs-timeline.jsonl` | start -> first append, replay, capture first -> end, tail (capture end -> target match), rates per 5 s |
| `s5_reads.py RUN_DIR` | `profile.jsonl.gz` | `srs_events` read passes by query shape (limit 1: the append's existence check; limit 512 with an `_id` projection: trim; no limit: the replay reader S5): passes, documents per pass |
| `offsets.py RUN_DIR` | `ss.jsonl` `top` | over the replay: consumer offset updates, `srs_events` queries and getmores |
| `append_txns.py RUN_DIR` | `profile.jsonl.gz`, `mongod-slow.log.gz` | append transactions (with an `srs_events` insert): whether one starts before the previous commit ends, the gap and span, clients, sessions, write conflicts, the bounds documents they update |
| `bounds.py RUN_DIR` | `profile.jsonl.gz` | `srs_log_bounds` updates in the replay per document (`_id` with the ring shortened), modified count |
| `wt_sources.py RUN_DIR` | `ss.jsonl` | per 5 s: WiredTiger block, checkpoint, journal and cache bytes written, dirty bytes, eviction attempts, bytes reconciled |

```sh
R=<env>---b_medium_p1
python3 -I profiling/s4-2026-12-27/wt_timeline.py $R 5 > wt.txt
python3 -I profiling/s4-2026-12-27/wt_timeline.py $R 5 target > wtt.txt
python3 -I profiling/s4-2026-12-28/cap5.py $R wt.txt wtt.txt
python3 -I profiling/s4-2026-12-28/batches.py $R 15,20,25,30,35,55,60
python3 -I profiling/s4-2026-12-28/append_txns.py $R
jfr print --stack-depth 64 --events profiler.WallClockSample $R/nodes/runtime/probe/b_medium_p1/prof.jfr > p1.txt
python3 -I profiling/s4-2026-12-28/grid.py p1.txt $R <S4 thread name> 15,20,25,30,35,55,60
```

## 12-26 profile (`s4-2026-12-26/`)

The scripts of the 12-26 profile (Medium B on the `-split` image, runs q1–q3), kept as they ran: read, not rerun
(they hard-code their paths, and `prep.sh` and `run.sh` do not stop at the first failing command). On the
Bench Host they expected `~/r4` to hold `rt.sh` (the same script as `../s4-2026-12-27/rt.sh`), `st.sh`, `prof-on.js` and `prof-off.js`,
the lease id in `~/r4/env` and the harness copy in `~/copybench/shc-v2`; `prep.sh` leased the cluster and built the
`-split` image with `~/wc/build.sh`. That build is not kept here: it carried the split module's sources
inline as base64 and did the steps of `../patch-image-module.sh` (compile the module against the image's other jars,
replace its classes in the module jar); see Patched server images.

| Script | Host | Does | Output |
| --- | --- | --- | --- |
| `prep.sh` | Bench Host | leases a Copy cluster, loads the base image, builds the split-bounds image | `~/r4/env`, progress lines |
| `run.sh LABEL wall\|cpu` | Bench Host | one Medium B run with `rt.sh` on the runtime and `st.sh` on the store and target, pulls the probes; `PROFILE_COMMITS=1` adds the commit profiler | the run directory with `nodes/<role>/probe/<label>/` |
| `st.sh LABEL MINUTES` | store or target | as `../s4-2026-12-27/store-probe.sh`, but of WiredTiger only the log, transaction and cache size sections, plus every SRS ring's bounds and the pipeline's SRS read offsets every 500 ms, and the mongod command line once | `ss.jsonl`, `top.txt`, `disk.txt`, `store-config.json` |
| `prof-on.js`, `prof-off.js` | store, in the mongod container | `commitTransaction` and the `srs_log_bounds` updates; the filter also sends them to the slow-query log | `profile.jsonl.gz`, `mongod-slow.log.gz` |

| Script | Input | Prints |
| --- | --- | --- |
| `commit_join.py RUN_DIR` | `mongod-slow.log.gz` | SRS append commits (the next `commitTransaction` on the connection of a `largestSequence` bounds update) against all other commits: duration, write concern wait, CPU; per 20 s window |
| `commits.py RUN_DIR` | `profile.jsonl.gz` | the same from the profile, joined by session and transaction number (the export held no commit entries, so it matched none) |
| `q_timeline.py RUN_DIR` | `srs-timeline.jsonl` | first capture, capture complete, target done, 5 s rates and the stretches over 2 s in which the target's update count did not move |
| `threads.py DIR [THREAD_REGEX]` | `wall-{runnable,sleeping}.collapsed` | per thread: runnable share and the top (state, deepest Tapstate frame, leaf kind) buckets |
| `win.py PROBE_DIR` | `win/<s>/` (reads `threads.py` next to it) | per 20 s window, the share of CPU, own IO, waiting on another thread, blocked on a full queue and idle for S1, S3, S4, S5 and S8 |
| `s4win.py RUN_DIR` | `win/<s>/`, `ss.jsonl` | per 20 s window, S4's milliseconds per append transaction: bulk write, commit, other IO, CPU, idle |
| `ss_win.py RUN_DIR [WINDOW_S]` | store and target `ss.jsonl` | per window: capture and read rates, read lag, target updates, store commits, aborts, write and transaction latency, journal syncs |
| `tcpu.py PROBE_DIR [WINDOW_S] [TOP_N]` | `threads.tsv.gz`, collapsed profiles for names | JVM cores and the busiest threads' CPU, per window |
| `mtop.py RUN_DIR ROLE` | `top.txt` | mongod total and conn-thread CPU over the replay, the busiest threads |
| `disk.py RUN_DIR ROLE` | `disk.txt` | per 20 s window: writes/s, MB/s, ms per write, util |
| `topns.py RUN_DIR [FROM_S] [TO_S]` | `ss.jsonl` `top` | store time per cache collection and op per append transaction |

The runs were started on the Bench Host with `sh ~/r4/prep.sh`, then `sh ~/r4/run.sh b_medium_q1 wall` and
`PROFILE_COMMITS=1 sh ~/r4/run.sh b_medium_q3 wall`. The analyses run anywhere, over the recorded run directories:

```sh
python3 -I profiling/s4-2026-12-26/win.py <env>---b_medium_q1/nodes/runtime/probe/b_medium_q1
python3 -I profiling/s4-2026-12-26/s4win.py <env>---b_medium_q1
python3 -I profiling/s4-2026-12-26/commit_join.py <env>---b_medium_q3
python3 -I profiling/s4-2026-12-26/topns.py <env>---b_medium_q3
```
