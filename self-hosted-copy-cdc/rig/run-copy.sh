#!/bin/sh
# Usage: rig/run-copy.sh LABEL        (LABEL: [a-z0-9_], new for every run)
# One Copy CDC run against a running Tapstate server. All parameters come from rig/params.env.
# The pipeline is copy_LABEL, the source db src_LABEL and the target db tgt_LABEL, so reruns need no reinstall.
# Steps: load source -> connections + Copy pipeline (tapstate/pipeline/*.tap.yml) -> start -> target count == INITIAL
#   -> the pipeline has read every event the SRS ring captured during the snapshot -> stop the pipeline retaining state -> stop the whole Tapstate server (container copybench-ts) -> prewrite
#   BACKLOG -> start the server -> server ready -> resume the pipeline -> await-writes -> full verify (untimed).
# Nothing of Tapstate runs during the prewrite, including the source connection's own SRS capture, which a pipeline
# stop leaves running at 1b8c0e08; any SRS ring that advances during the prewrite makes the run invalid.
# Timer: server start -> first await-writes poll with BACKLOG more update statements on the target collection (docs/method.md#timing);
# the startup (start -> ready -> resume accepted) is reported separately inside it.
# Evidence: the store's SRS ring bounds with the server down before and after the prewrite, on every await-writes poll
# (srs-timeline.jsonl) and after the replay,
# the target mongod's write counters around the replay, the resolved plan parallelism and, with PROFILE=1, a
# profile of the target db.
# Writes OUT/LABEL/{summary.json,server.json (image, JVM options, JDK),gc-*.log (the server's GC logs),gc.json,server.log.gz (the server's full stdout and stderr),srs-store-metrics.json,srs-store.json,bench-lines.txt,bench.json,srs-evidence.json,srs-timeline.jsonl,plan.json,quiet.json,target-writes.json,await-writes.json,
# verify.json,phases.jsonl,...}; exits 1 when the resolved plan's parallelism and batch are not verified equal to params.env,
# an SRS ring advanced during the prewrite or by other than BACKLOG during the replay, the server is not ready in time, await-writes times out, verify fails,
# the store holds no SRS ring or the pipeline has other than one SRS consumer reading COLL only, or the server's SRS
# store metrics are missing or unreadable after the replay, the pipeline is not RUNNING when they are read, or the GC
# logs, the server's full output or its benchmark-only lines cannot be copied or read.
# Environment: SOURCE_URI, STORE_URI, TARGET_URI, TAPSTATE_API, TAPSTATE_CREDS, OUT, MONGOSH
#   (see rig/params.env); COPYBENCH (default: java $COPYBENCH_JAVA_OPTS -jar <this repo>/harness/target/copybench.jar);
#   PROFILE=1; TAPSTATE_CONTAINER (default copybench-ts, the name rig/reset-runtime.sh installs).
set -eu
LABEL=${1:?usage: run-copy.sh LABEL}
case $LABEL in *[!a-z0-9_]*) echo "run-copy: LABEL must match [a-z0-9_]+" >&2; exit 2 ;; esac
HERE=$(cd "$(dirname "$0")" && pwd)
. "$HERE/pins.env"
. "$HERE/params.env"
. "$HERE/lib.sh"
PROFILE=${PROFILE:-0}
TS_CONTAINER=${TAPSTATE_CONTAINER:-copybench-ts}
PIPE=copy_$LABEL SRC_ID=src_$LABEL TGT_ID=tgt_$LABEL SRC_DB=src_$LABEL TGT_DB=tgt_$LABEL
RUN=$OUT/$LABEL
[ ! -e "$RUN" ] || { echo "run-copy: $RUN already exists" >&2; exit 2; }
mkdir -p "$RUN"
# copy_server_output: into RUN, once, the GC logs of every server JVM this container ran (tapstate/install.sh), the
# container's full stdout and stderr across those JVMs (server.log.gz) and the benchmark-only lines a patched server
# prints to stdout (bench-lines.txt, rig/bench_lines.py; empty for an unpatched server). docker cp and docker logs also
# read a stopped container, so the EXIT trap keeps all three for a run that fails at any step.
# Each step runs and reports on its own, because errexit does not hold inside a function called from the trap's ||.
SERVER_OUTPUT_COPIED=
copy_server_output() {
  [ -z "$SERVER_OUTPUT_COPIED" ] || return 0
  SERVER_OUTPUT_COPIED=1
  rc=0
  docker cp "$TS_CONTAINER:/var/lib/tapstate/logs" - | tar -x -C "$RUN" --strip-components=1 --wildcards 'logs/gc-*' \
    || { echo "run-copy: could not copy the GC logs into $RUN" >&2; rc=1; }
  docker logs "$TS_CONTAINER" > "$RUN/server.log" 2>&1 && gzip "$RUN/server.log" \
    || { echo "run-copy: could not write the server's full output into $RUN/server.log.gz" >&2; rc=1; }
  # The patches print to the server's stdout; its stderr is left out.
  if ! docker logs "$TS_CONTAINER" > "$RUN/server-stdout.tmp" 2> /dev/null \
      || ! { grep -E '^SRS_(SEQUENCE_GAP|LOAD_COMMANDS|READ_DURABLE|DUPLICATE_APPEND|FORCED_OVERWRITE) ' "$RUN/server-stdout.tmp" \
          || [ $? = 1 ]; } > "$RUN/bench-lines.txt"; then
    echo "run-copy: could not read the server's stdout into $RUN/bench-lines.txt" >&2; rc=1
  fi
  rm -f "$RUN/server-stdout.tmp"
  return "$rc"
}
trap 'copy_server_output || true' EXIT
WORKLOAD="--seed $SEED --initial $INITIAL --backlog $BACKLOG --insert-ratio $INSERT_RATIO --update-fields $UPDATE_FIELDS"
WORKLOAD="$WORKLOAD --write-concern $WRITE_CONCERN --journal $JOURNAL"

with_db() { # URI DB: put DB into a mongodb://host:port/?opts URI
  case $1 in */\?*) printf '%s' "$1" | sed "s#/?#/$2?#" ;; *) echo "run-copy: URI must look like mongodb://h:p/?opts: $1" >&2; exit 2 ;; esac
}
SRC_URI=$(with_db "$SOURCE_URI" "$SRC_DB")
TGT_URI=$(with_db "$TARGET_URI" "$TGT_DB")

copybench() { # COMMAND URI DB OUTFILE [EXTRA...]
  c=$1 u=$2 d=$3 o=$4; shift 4
  # shellcheck disable=SC2086
  $COPYBENCH "$c" --uri "$u" --db "$d" --coll "$COLL" $WORKLOAD --out "$RUN/$o" "$@"
}
api() { # METHOD PATH [BODY]
  if [ $# -eq 3 ]; then
    curl -sSf -X "$1" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' --data-binary "$3" "$TAPSTATE_API$2"
  else
    curl -sSf -X "$1" -H "Authorization: Bearer $TOKEN" "$TAPSTATE_API$2"
  fi
}
wait_for() { # DESCRIPTION SHELL-CONDITION
  i=0
  until eval "$2"; do
    i=$((i + 1)); [ "$i" -le "$TIMEOUT_S" ] || { echo "run-copy: timed out waiting for $1" >&2; exit 1; }
    sleep 1
  done
}
now_ms() { date +%s%3N; }
# Collection metadata count, O(1); exact here because the target only receives the snapshot inserts.
target_count() { mongo "$TARGET_URI" "return db.getSiblingDB('$TGT_DB').$COLL.estimatedDocumentCount();"; }
# largestSequence of every SRS ring in the store's cache database(s); ring ids are srs-log-bounds:srs.<chain>.<table>.
SRS_BOUNDS='const r = {};
  for (const x of db.adminCommand({listDatabases: 1, nameOnly: true}).databases) {
    if (!x.name.startsWith("tapstate_cache")) continue;
    db.getSiblingDB(x.name).srs_log_bounds.find({_id: /^srs-log-bounds:srs\./}).forEach(d => r[x.name + "/" + d._id] = Number(d.largestSequence));
  }
  return r;'
srs_bounds() { mongo "$STORE_URI" "$SRS_BOUNDS"; }
# Events in all rings (largestSequence + 1 each; an empty ring is -1) and the target mongod's update statements.
ring_events() { srs_bounds | python3 -c 'import json, sys; print(sum(v + 1 for v in json.load(sys.stdin).values()))'; }
target_updates() { mongo "$TARGET_URI" 'return Number(db.adminCommand({serverStatus: 1}).opcounters.update);'; }

login() { # prints a bearer token; fails while the server does not answer
  curl -sSf -H 'Content-Type: application/json' --data-binary @"$TAPSTATE_CREDS" "$TAPSTATE_API/auth/login" 2>/dev/null \
    | sed -n 's/.*"token" *: *"\([^"]*\)".*/\1/p' | grep .
}
TOKEN=$(login) || { echo "run-copy: login returned no token" >&2; exit 1; }

# RUN/server.json: the server image, the JVM options the running container was started with and its JDK. The base
# revision is the image's org.opencontainers.image.revision label; a patched image also carries the commit it was built
# from in io.tapstate.benchmark.patched-commit (README, Running), null when absent. javaVersion is the container's
# `java -version` output without the JVM's "Picked up ..." lines, run with JAVA_TOOL_OPTIONS empty so that it writes no
# GC log of its own.
SERVER_CONTAINER=$(docker container inspect "$TS_CONTAINER")
SERVER_IMAGE=$(docker image inspect "$(docker container inspect -f '{{.Image}}' "$TS_CONTAINER")")
SERVER_JAVA=$(docker exec -e JAVA_TOOL_OPTIONS= "$TS_CONTAINER" java -version 2>&1)
SERVER_CONTAINER=$SERVER_CONTAINER SERVER_IMAGE=$SERVER_IMAGE SERVER_JAVA=$SERVER_JAVA python3 - "$RUN" <<'EOF'
import json, os, sys
c, i = (json.loads(os.environ[k])[0] for k in ("SERVER_CONTAINER", "SERVER_IMAGE"))
env = dict(v.split("=", 1) for v in c["Config"]["Env"] or [])
labels = i["Config"]["Labels"] or {}
java = "\n".join(l for l in os.environ["SERVER_JAVA"].splitlines() if not l.startswith("Picked up "))
json.dump({"imageId": i["Id"], "imageTag": c["Config"]["Image"],
           "baseRevision": labels.get("org.opencontainers.image.revision"),
           "patchedCommit": labels.get("io.tapstate.benchmark.patched-commit"),
           "javaToolOptions": env.get("JAVA_TOOL_OPTIONS"), "javaVersion": java}, open(f"{sys.argv[1]}/server.json", "w"), indent=2)
EOF

echo "== load $INITIAL docs into $SRC_DB"
copybench load "$SRC_URI" "$SRC_DB" load.json

echo "== connections + pipeline $PIPE"
# The connection and pipeline documents live in tapstate/pipeline/; ${VAR} placeholders are filled from this
# script's variables and newlines become \n so each document fits into the JSON drafts below.
export PIPE SRC_ID TGT_ID SRC_URI TGT_URI COLL WRITE_CONCERN JOURNAL SOURCE_BATCH
render() {
  python3 -c 'import os, string, sys; print(string.Template(open(sys.argv[1]).read()).substitute(os.environ).replace("\n", "\\n"), end="")' \
    "$HERE/../tapstate/pipeline/$1"
}
SRC_YML=$(render "$SOURCE_TEMPLATE")
TGT_YML=$(render target.tap.yml)
PIPE_YML=$(render copy.tap.yml)
api POST /api/artifacts:apply "{\"drafts\":[{\"source\":\"source.tap.yml\",\"content\":\"$SRC_YML\"},{\"source\":\"target.tap.yml\",\"content\":\"$TGT_YML\"}]}"; echo
api POST /api/connections:discover-schema "{\"id\":\"$SRC_ID\",\"connectorId\":\"mongodb\",\"settings\":{\"uri\":\"$SRC_URI\"}}" > /dev/null
api POST /api/artifacts:apply "{\"drafts\":[{\"source\":\"source.tap.yml\",\"content\":\"$SRC_YML\"},{\"source\":\"target.tap.yml\",\"content\":\"$TGT_YML\"},{\"source\":\"pipeline.tap.yml\",\"content\":\"$PIPE_YML\"}]}"; echo
api GET "/api/pipelines/$PIPE" | grep -q '"srs":true' || { echo "run-copy: pipeline $PIPE lacks srs: true" >&2; exit 1; }

echo "== snapshot"
UPDATES_AT_START=$(target_updates)
api POST "/api/pipelines/$PIPE:start" > /dev/null
wait_for "target count $INITIAL" '[ "$(target_count)" = "$INITIAL" ]'

# The change capture starts from a position sampled before the snapshot's first row, which the MongoDB connector
# truncates to the whole second, so it can capture the initial load's last second again (SnapshotPhase at 1b8c0e08).
# The pipeline writes some of these repeats to the target and skips others, so the target's update count cannot
# tell when they are done. Wait until the pipeline has read the whole ring instead: the read sequence of COLL in its
# SRS consumer's offset (srs_consumer_offsets) equals largestSequence of that consumer's ring of COLL, with all rings
# and the target's update count unchanged since the previous poll. Otherwise they would be replayed after the restart
# and counted towards the backlog. A missing offset record or table entry is not drained; a ring without bounds
# has captured nothing (largestSequence -1). The harness expects exactly one SRS consumer for the pipeline, reading
# COLL only; anything else fails the run. A second ring fails the SRS evidence below anyway.
# srs_read prints true (drained), false, or {"error": ...} for an unexpected topology.
SRS_READ="const found = [];
  for (const x of db.adminCommand({listDatabases: 1, nameOnly: true}).databases) {
    if (!x.name.startsWith('tapstate_cache')) continue;
    const d = db.getSiblingDB(x.name);
    d.srs_consumers.find({pipelineId: '$PIPE'}).forEach(c => found.push([d, c]));
  }
  if (found.length > 1) return {error: 'want one SRS consumer for $PIPE, found ' + found.length};
  if (!found.length) return false;
  const [d, c] = found[0];
  if (c.tables.length !== 1 || c.tables[0] !== '$COLL') return {error: 'want the SRS consumer of $PIPE to read only $COLL, it reads [' + c.tables + ']'};
  const o = d.srs_consumer_offsets.findOne({_id: c._id});
  if (!o) return false;
  const read = o.progress.perTableSeq;
  if (read.some(t => t.table !== '$COLL')) return {error: 'want an offset of $COLL only, found [' + read.map(t => t.table) + ']'};
  const t = read.find(t => t.table === '$COLL');
  const b = d.srs_log_bounds.findOne({_id: 'srs-log-bounds:srs.' + c._id.chain + '.$COLL'});
  return Boolean(t) && Number(t.sequence) === (b ? Number(b.largestSequence) : -1);"
srs_read() { mongo "$STORE_URI" "$SRS_READ"; }
DRAIN_EVENTS=-1 DRAIN_UPDATES=-1
drained() {
  e=$(ring_events) r=$(srs_read) u=$(target_updates)
  case $r in *'"error"'*) echo "run-copy: unexpected SRS topology: $r" >&2; exit 1 ;; esac
  if [ "$e" = "$DRAIN_EVENTS" ] && [ "$u" = "$DRAIN_UPDATES" ] && [ "$r" = true ]; then
    return 0
  fi
  DRAIN_EVENTS=$e DRAIN_UPDATES=$u; return 1
}
wait_for "the pipeline to read the snapshot-phase SRS events" drained
echo "run-copy: snapshot phase drained, the pipeline read the $DRAIN_EVENTS SRS events captured during the snapshot; $((DRAIN_UPDATES - UPDATES_AT_START - INITIAL)) of them were written to the target"

# Parallelism assertion, before the timer: GET /api/pipelines/<id>/status carries plan.nodes[] with each node's
# effective parallelism and batch.maxRecords (PipelineObservationApiTest at 1b8c0e08). The run's plan is fixed
# by the same pipeline config the resume runs on. The plan must hold exactly the source node src_<label> and the
# sink node serve.output, each with the effective parallelism and batch of params.env; anything else fails the run.
# An access token expires 15 minutes after its login (accessExpiresAt), so each API use after a long wait (here the
# snapshot and its drain, below the replay) logs in again.
TOKEN=$(login) || { echo "run-copy: login after the snapshot returned no token" >&2; exit 1; }
api GET "/api/pipelines/$PIPE/status" > "$RUN/plan.json"
python3 - "$RUN/plan.json" "$SRC_ID" "$SOURCE_PARALLELISM" "$SOURCE_BATCH" "$SINK_PARALLELISM" "$SINK_BATCH" <<'EOF' || {
import json, sys
plan = json.load(open(sys.argv[1])).get("plan")
src_id, src, srcb, sp, sb = sys.argv[2], *(int(v) for v in sys.argv[3:7])
if not plan or not plan.get("nodes"):
    sys.exit("status carries no plan.nodes")
got = {n["node"]: [n.get("effective"), (n.get("batch") or {}).get("maxRecords")] for n in plan["nodes"]}
want = {src_id: [src, srcb], "serve.output": [sp, sb]}
if got != want: sys.exit(f"mismatch: node -> [effective, batch] {got}, want {want}")
EOF
  echo "run-copy: parallelism not verified, see $RUN/plan.json" >&2; exit 1; }
echo "run-copy: parallelism verified (see $RUN/plan.json)"

echo "== stop the pipeline retaining state, stop the Tapstate server, prewrite $BACKLOG ops"
api POST "/api/pipelines/$PIPE:stop" '{"purgeState":false}' > /dev/null
wait_for "pipeline STOPPED" 'api GET "/api/pipelines/$PIPE/status" | grep -q "\"state\":\"STOPPED\""'
# The source connection keeps capturing after a pipeline stop, so the whole server goes down for the prewrite.
docker stop -t 60 "$TS_CONTAINER" > /dev/null
[ "$(docker inspect -f '{{.State.Running}}' "$TS_CONTAINER")" = false ] || { echo "run-copy: $TS_CONTAINER still running" >&2; exit 1; }
SRS_SERVER_DOWN=$(srs_bounds)
copybench prewrite "$SRC_URI" "$SRC_DB" prewrite.json
SRS_AFTER_PREWRITE=$(srs_bounds)

# srs_evidence [AFTER_REPLAY-JSON]: RUN/srs-evidence.json; advancedDuringPrewrite lists every ring that differs
# between the server stop and the end of the prewrite (a ring appearing or vanishing counts too).
srs_evidence() {
  SRS_SERVER_DOWN=$SRS_SERVER_DOWN SRS_AFTER_PREWRITE=$SRS_AFTER_PREWRITE SRS_AFTER_REPLAY=${1:-null} \
    DRAIN_EVENTS=$DRAIN_EVENTS BACKLOG=$BACKLOG python3 - "$RUN" <<'EOF'
import json, os, sys
e = os.environ
down, pre, after = (json.loads(e[k]) for k in ("SRS_SERVER_DOWN", "SRS_AFTER_PREWRITE", "SRS_AFTER_REPLAY"))
advanced = sorted(k for k in set(down) | set(pre) if down.get(k) != pre.get(k))
replay = sum(after.values()) - sum(pre.values()) if after else None
json.dump({"snapshotPhaseEvents": int(e["DRAIN_EVENTS"]), "serverDown": down, "afterPrewrite": pre,
           "afterReplay": after, "rings": len(after or {}), "advancedDuringPrewrite": advanced,
           "advancedDuringReplay": replay, "ok": bool(after) and not advanced and replay == int(e["BACKLOG"])},
          open(f"{sys.argv[1]}/srs-evidence.json", "w"), indent=2)
print("ADVANCED" if advanced else "UNCHANGED")
EOF
}
[ "$(srs_evidence)" = UNCHANGED ] || { echo "run-copy: invalid run, an SRS ring advanced during the prewrite, see $RUN/srs-evidence.json" >&2; exit 1; }
[ "$SRS_SERVER_DOWN" != '{}' ] || { echo "run-copy: the store holds no SRS ring, see $RUN/srs-evidence.json" >&2; exit 1; }

# The server starts once every database node is as idle as before path A's timer (rig/wait-quiet.sh).
quiet_point "$RUN"
# Target-side write counters (rig/lib.sh); PROFILE=1 also profiles the target db.
BEFORE=$(mongo "$TARGET_URI" "$(counters "$TGT_DB.$COLL")")
[ "$PROFILE" != 1 ] || mongo "$TARGET_URI" "const d = db.getSiblingDB('$TGT_DB'); d.setProfilingLevel(0); d.system.profile.drop();
  d.createCollection('system.profile', {capped: true, size: 1024 * 1024 * 1024}); return d.setProfilingLevel(2).ok;" > /dev/null

echo "== start the Tapstate server, resume"
# await-writes reads its baseline of the target collection's update count, then creates READY; nothing writes to the target until the server
# is started below, so the baseline holds. On path B every backlog op reaches the target as one update statement
# (an upsert with $set), so BACKLOG statements mark the end of the replay.
# Every poll also appends the SRS ring bounds to srs-timeline.jsonl; the rings all live in one cache database.
CACHE_DB=$(printf '%s' "$SRS_SERVER_DOWN" | python3 -c 'import json, sys
dbs = {k.split("/", 1)[0] for k in json.load(sys.stdin)}
if len(dbs) != 1: sys.exit(f"want SRS rings in exactly one cache db, found {sorted(dbs)}")
print(dbs.pop())') || { echo "run-copy: no single SRS cache db, see $RUN/srs-evidence.json" >&2; exit 1; }
READY=$RUN/await-writes.ready
# shellcheck disable=SC2086
$COPYBENCH await-writes --uri "$TARGET_URI" --ns "$TGT_DB.$COLL" --expect-updates "$BACKLOG" --ready-file "$READY" \
  --timeout-s "$TIMEOUT_S" --poll-ms "$POLL_MS" --store-uri "$STORE_URI" --store-db "$CACHE_DB" \
  --timeline "$RUN/srs-timeline.jsonl" --out "$RUN/await-writes.json" &
AWAIT_PID=$!
wait_for "await-writes baseline" '[ -e "$READY" ] || ! kill -0 "$AWAIT_PID" 2>/dev/null'
[ -e "$READY" ] || { wait "$AWAIT_PID" || true; echo "run-copy: await-writes exited before its baseline" >&2; exit 1; }
START_MS=$(now_ms)
docker start "$TS_CONTAINER" > /dev/null
# Ready: a login succeeds and the pipeline's status reads STOPPED again. A restart does not resume the pipeline:
# its stored desired intent is STOPPED and the converger drives the actual state toward it.
DEADLINE=$(( START_MS + TIMEOUT_S * 1000 ))
until TOKEN=$(login) && api GET "/api/pipelines/$PIPE/status" 2>/dev/null | grep -q '"state":"STOPPED"'; do
  [ "$(now_ms)" -le "$DEADLINE" ] || { echo "run-copy: Tapstate server not ready after $TIMEOUT_S s" >&2; exit 1; }
  sleep 0.2
done
READY_MS=$(now_ms)
api POST "/api/pipelines/$PIPE:start" > /dev/null
RESUME_MS=$(now_ms)
AWAIT_RC=0
wait "$AWAIT_PID" || AWAIT_RC=$?
[ "$AWAIT_RC" = 0 ] || { echo "run-copy: await-writes failed (exit $AWAIT_RC), see $RUN/await-writes.json" >&2; exit 1; }
MATCH_MS=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["firstMatchEpochMs"])' "$RUN/await-writes.json")
AFTER=$(mongo "$TARGET_URI" "$(counters "$TGT_DB.$COLL")")
SRS_AFTER_REPLAY=$(srs_bounds)
# The server's SRS store metrics (rig/srs_store_metrics.py), read while the pipeline still runs from an observation
# stamped METRICS_COLLECTION_MS after the replay ended, so that its metrics collection followed the replay (rig/params.env):
# the raw response in srs-store-metrics.json, the summary in srs-store.json. Missing facts fail the run once
# METRICS_TIMEOUT_S has passed.
TOKEN=$(login) || { echo "run-copy: login after the replay returned no token" >&2; exit 1; }
METRICS_DEADLINE=$(( $(now_ms) + METRICS_TIMEOUT_S * 1000 ))
while :; do
  api GET "/api/pipelines/$PIPE/metrics" > "$RUN/srs-store-metrics.json"
  MRC=0
  python3 "$HERE/srs_store_metrics.py" "$((MATCH_MS + METRICS_COLLECTION_MS))" "$RUN/srs-store-metrics.json" \
    > "$RUN/srs-store.json" || MRC=$?
  [ "$MRC" = 3 ] || break
  [ "$(now_ms)" -le "$METRICS_DEADLINE" ] \
    || { echo "run-copy: no SRS store metrics observed after the replay in $METRICS_TIMEOUT_S s: $(cat "$RUN/srs-store.json")" >&2; exit 1; }
  sleep 1
done
[ "$MRC" = 0 ] || { echo "run-copy: unreadable SRS store metrics, see $RUN/srs-store-metrics.json" >&2; exit 1; }
api GET "/api/pipelines/$PIPE/status" | grep -q '"state":"RUNNING"' \
  || { echo "run-copy: pipeline $PIPE was not RUNNING when its SRS store metrics were read" >&2; exit 1; }
RC=0
copybench verify "$TGT_URI" "$TGT_DB" verify.json || RC=$?

mongo "$TARGET_URI" "const b = $BEFORE; const a = $AFTER; const delta = {};
  for (const g of Object.keys(a)) { delta[g] = {}; for (const k of Object.keys(a[g])) delta[g][k] = a[g][k] - (b[g][k] || 0); }
  delta.opsPerUpdateCommand = delta.commands.update ? delta.opcounters.update / delta.commands.update : null;
  return delta;" > "$RUN/target-writes.json"
[ "$PROFILE" != 1 ] || mongo "$TARGET_URI" "const d = db.getSiblingDB('$TGT_DB'); d.setProfilingLevel(0); const p = d.system.profile;
  const byOp = {}; p.aggregate([{\$group: {_id: '\$op', n: {\$sum: 1}}}]).forEach(x => byOp[x._id] = x.n);
  const u = {setDoc: 0, otherOperatorDoc: 0, replacement: 0, pipeline: 0, upsertTrue: 0, upsertFalse: 0};
  p.find({op: 'update'}).forEach(x => { const c = x.command || {}; const v = c.u;
    if (Array.isArray(v)) u.pipeline++;
    else if (v && Object.keys(v).length && Object.keys(v).every(k => k[0] === '\$')) { if ('\$set' in v) u.setDoc++; else u.otherOperatorDoc++; }
    else u.replacement++;
    if (c.upsert) u.upsertTrue++; else u.upsertFalse++; });
  const examples = [];
  for (const op of ['update', 'insert', 'delete']) { const x = p.findOne({op: op}); if (x && examples.length < 3) examples.push(EJSON.stringify({op: x.op, command: x.command}).slice(0, 400)); }
  return {byOp: byOp, updates: u, examples: examples};" > "$RUN/target-profile.json"

srs_evidence "$SRS_AFTER_REPLAY" > /dev/null

# The GC pauses (gc.json) and the benchmark-only lines (bench.json) inside the timer.
copy_server_output || exit 1
(cd "$RUN" && python3 "$HERE/gc_summary.py" "$START_MS" "$MATCH_MS" gc-*.log) > "$RUN/gc.json"
python3 "$HERE/bench_lines.py" "$START_MS" "$MATCH_MS" "$RUN/bench-lines.txt" > "$RUN/bench.json"

# Phase bounds: the load, the untimed prewrite and the timed start + replay (server start -> await-writes first match).
write_phases "$RUN" load prewrite
printf '{"phase": "replay", "start": %s, "end": %s}\n' "$START_MS" "$MATCH_MS" >> "$RUN/phases.jsonl"
SRS_OK=$(python3 -c 'import json,sys; print(str(json.load(open(sys.argv[1]))["ok"]).lower())' "$RUN/srs-evidence.json")

SECONDS_X=$(awk -v a="$START_MS" -v b="$MATCH_MS" 'BEGIN { printf "%.3f", (b - a) / 1000 }')
OPS=$(awk -v n="$BACKLOG" -v s="$SECONDS_X" 'BEGIN { printf "%.1f", n / s }')
VERIFY=$([ "$RC" = 0 ] && echo PASS || echo FAIL)
# The counter reached BACKLOG (await-writes passed) but the final state is wrong, e.g. replayed ops counted twice:
# the timer end is then not the end of a correct replay, and the run fails.
COUNTER_NOTE=$([ "$RC" = 0 ] && echo null || echo '"update counter reached the backlog size but verify failed; the timer end does not mark a correct replay"')
cat > "$RUN/summary.json" <<EOF
{"label": "$LABEL", "pipeline": "$PIPE", "sourceDb": "$SRC_DB", "targetDb": "$TGT_DB",
 "params": {"seed": $SEED, "initial": $INITIAL, "backlog": $BACKLOG, "insertRatio": $INSERT_RATIO,
   "updateFields": "$UPDATE_FIELDS", "writeConcern": "$WRITE_CONCERN", "journal": $JOURNAL},
 "startEpochMs": $START_MS, "readyEpochMs": $READY_MS, "resumeEpochMs": $RESUME_MS, "matchEpochMs": $MATCH_MS,
 "startToMatchSeconds": $SECONDS_X, "opsPerSecond": $OPS, "startToReadyMs": $((READY_MS - START_MS)),
 "readyToResumeMs": $((RESUME_MS - READY_MS)), "resumeToMatchMs": $((MATCH_MS - RESUME_MS)),
 "timerEnd": "await-writes.json firstMatchEpochMs", "awaitWrites": $(cat "$RUN/await-writes.json"),
 "verify": "$VERIFY", "verifyNote": $COUNTER_NOTE, "srsOk": $SRS_OK, "srsEvidence": "srs-evidence.json",
 "gc": $(cat "$RUN/gc.json"), "srsStore": $(cat "$RUN/srs-store.json"), "bench": $(cat "$RUN/bench.json"),
 "parallelism": {"status": "verified", "sink": $SINK_PARALLELISM, "sinkBatch": $SINK_BATCH, "source": $SOURCE_PARALLELISM,
   "sourceBatch": $SOURCE_BATCH, "sourceTemplate": "$SOURCE_TEMPLATE"},
 "targetWrites": $(cat "$RUN/target-writes.json")}
EOF
cat "$RUN/summary.json"
[ "$VERIFY" = PASS ] || exit 1
[ "$SRS_OK" = true ] || { echo "run-copy: SRS evidence failed, see $RUN/srs-evidence.json" >&2; exit 1; }
