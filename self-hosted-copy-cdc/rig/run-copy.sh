#!/bin/sh
# Usage: rig/run-copy.sh LABEL        (LABEL: [a-z0-9_], new for every run)
# One Copy CDC run against a running Tapstate server. All parameters come from rig/params.env.
# The pipeline is copy_LABEL, the source db src_LABEL and the target db tgt_LABEL, so reruns need no reinstall.
# Steps: load source -> connections + Copy pipeline (tapstate/pipeline/*.tap.yml) -> start -> target count == INITIAL
#   -> every event the SRS ring captured during the snapshot has reached the target -> stop the pipeline retaining state -> stop the whole Tapstate server (container copybench-ts) -> prewrite
#   BACKLOG -> start the server -> server ready -> resume the pipeline -> await-writes -> full verify (untimed).
# Nothing of Tapstate runs during the prewrite, including the source connection's own SRS capture, which a pipeline
# stop leaves running at 1b8c0e08; any SRS ring that advances during the prewrite makes the run invalid.
# Timer: server start -> first await-writes poll with BACKLOG more update statements (docs/method.md#timing);
# the startup (start -> ready -> resume accepted) is reported separately inside it.
# Evidence: the store's SRS ring bounds with the server down before and after the prewrite, on every await-writes poll
# (srs-timeline.jsonl) and after the replay,
# the target mongod's write counters around the replay, the resolved plan parallelism and, with PROFILE=1, a
# profile of the target db.
# Writes OUT/LABEL/{summary.json,srs-evidence.json,srs-timeline.jsonl,plan.json,target-writes.json,await-writes.json,
# verify.json,phases.jsonl,...}; exits 1 when the resolved plan's parallelism and batch are not verified equal to params.env,
# an SRS ring advanced during the prewrite or by other than BACKLOG during the replay, the server is not ready in time, await-writes times out, verify fails
# or the store holds no SRS ring.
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

echo "== load $INITIAL docs into $SRC_DB"
copybench load "$SRC_URI" "$SRC_DB" load.json

echo "== connections + pipeline $PIPE"
# The connection and pipeline documents live in tapstate/pipeline/; ${VAR} placeholders are filled from this
# script's variables and newlines become \n so each document fits into the JSON drafts below.
export PIPE SRC_ID TGT_ID SRC_URI TGT_URI COLL WRITE_CONCERN JOURNAL
render() {
  python3 -c 'import os, string, sys; print(string.Template(open(sys.argv[1]).read()).substitute(os.environ).replace("\n", "\\n"), end="")' \
    "$HERE/../tapstate/pipeline/$1"
}
SRC_YML=$(render source.tap.yml)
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
# tell when they are done. Wait until the pipeline has read the whole ring instead: its read sequence
# (srs_consumer_offsets) equals the ring's largestSequence, with the ring and the target's update count unchanged
# since the previous poll. Otherwise they would be replayed after the restart and counted towards the backlog.
# A pipeline reads one ring; a second ring fails the SRS evidence below anyway.
SRS_READ="let s = 0;
  for (const x of db.adminCommand({listDatabases: 1, nameOnly: true}).databases) {
    if (!x.name.startsWith('tapstate_cache')) continue;
    const d = db.getSiblingDB(x.name);
    const ids = d.srs_consumers.find({pipelineId: '$PIPE'}, {_id: 1}).toArray().map(c => c._id);
    d.srs_consumer_offsets.find({_id: {\$in: ids}}).forEach(o => o.progress.perTableSeq.forEach(t => s += Number(t.sequence)));
  }
  return s;"
srs_read() { mongo "$STORE_URI" "$SRS_READ"; }
DRAIN_EVENTS=-1 DRAIN_UPDATES=-1
drained() {
  e=$(ring_events) r=$(srs_read) u=$(target_updates)
  if [ "$e" = "$DRAIN_EVENTS" ] && [ "$u" = "$DRAIN_UPDATES" ] && { [ "$e" = 0 ] || [ "$r" = $((e - 1)) ]; }; then
    return 0
  fi
  DRAIN_EVENTS=$e DRAIN_UPDATES=$u; return 1
}
wait_for "the pipeline to read the snapshot-phase SRS events" drained
echo "run-copy: snapshot phase drained, the pipeline read the $DRAIN_EVENTS SRS events captured during the snapshot; $((DRAIN_UPDATES - UPDATES_AT_START - INITIAL)) of them were written to the target"

# Parallelism assertion, before the timer: GET /api/pipelines/<id>/status carries plan.nodes[] with each node's
# effective parallelism and batch.maxRecords (PipelineObservationApiTest at 1b8c0e08). The run's plan is fixed
# by the same pipeline config the resume runs on. Sink nodes are named serve.<...>; the other node is the source.
# Anything but a plan whose every node matches params.env fails the run.
api GET "/api/pipelines/$PIPE/status" > "$RUN/plan.json"
python3 - "$RUN/plan.json" "$SINK_PARALLELISM" "$SINK_BATCH" "$SOURCE_PARALLELISM" <<'EOF' || {
import json, sys
plan = json.load(open(sys.argv[1])).get("plan")
sp, sb, src = (int(v) for v in sys.argv[2:5])
if not plan or not plan.get("nodes"):
    sys.exit("status carries no plan.nodes")
bad = []
for n in plan["nodes"]:
    eff, batch = n.get("effective"), (n.get("batch") or {}).get("maxRecords")
    if n["node"].startswith("serve."):
        if eff != sp or batch != sb: bad.append(f"{n['node']}: effective={eff} batch={batch}, want {sp}/{sb}")
    elif eff != src: bad.append(f"{n['node']}: effective={eff}, want {src}")
if bad: sys.exit("mismatch: " + "; ".join(bad))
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

# Target-side write counters (rig/lib.sh); PROFILE=1 also profiles the target db.
BEFORE=$(mongo "$TARGET_URI" "$COUNTERS")
[ "$PROFILE" != 1 ] || mongo "$TARGET_URI" "const d = db.getSiblingDB('$TGT_DB'); d.setProfilingLevel(0); d.system.profile.drop();
  d.createCollection('system.profile', {capped: true, size: 1024 * 1024 * 1024}); return d.setProfilingLevel(2).ok;" > /dev/null

echo "== start the Tapstate server, resume"
# await-writes reads its update-counter baseline, then creates READY; nothing writes to the target until the server
# is started below, so the baseline holds. On path B every backlog op reaches the target as one update statement
# (an upsert with $set), so BACKLOG statements mark the end of the replay.
# Every poll also appends the SRS ring bounds to srs-timeline.jsonl; the rings all live in one cache database.
CACHE_DB=$(printf '%s' "$SRS_SERVER_DOWN" | python3 -c 'import json, sys
dbs = {k.split("/", 1)[0] for k in json.load(sys.stdin)}
if len(dbs) != 1: sys.exit(f"want SRS rings in exactly one cache db, found {sorted(dbs)}")
print(dbs.pop())') || { echo "run-copy: no single SRS cache db, see $RUN/srs-evidence.json" >&2; exit 1; }
READY=$RUN/await-writes.ready
# shellcheck disable=SC2086
$COPYBENCH await-writes --uri "$TARGET_URI" --expect-updates "$BACKLOG" --ready-file "$READY" \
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
AFTER=$(mongo "$TARGET_URI" "$COUNTERS")
SRS_AFTER_REPLAY=$(srs_bounds)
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
 "parallelism": {"status": "verified", "sink": $SINK_PARALLELISM, "sinkBatch": $SINK_BATCH, "source": $SOURCE_PARALLELISM},
 "targetWrites": $(cat "$RUN/target-writes.json")}
EOF
cat "$RUN/summary.json"
[ "$VERIFY" = PASS ] || exit 1
[ "$SRS_OK" = true ] || { echo "run-copy: SRS evidence failed, see $RUN/srs-evidence.json" >&2; exit 1; }
