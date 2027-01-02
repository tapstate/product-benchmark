#!/bin/sh
# run-direct.sh LABEL
# One direct-write run (path A) on the runtime host: load INITIAL docs into the target (untimed, this also
# resets it) -> direct replay of the BACKLOG ops with DIRECT_CONCURRENCY workers and DIRECT_BATCH ops per bulk
# write (timed by copybench) -> verify. Workload, writer shape, durability and endpoints come from
# rig/params.env, shared with the Copy path; override a value with an environment variable.
#   SOURCE_URI=... STORE_URI=... TARGET_URI='mongodb://<ip>:27017/?replicaSet=rs-target' \
#     sh rig/run-direct.sh direct-small-1
# Writes OUT/LABEL/: load.json quiet.json direct.json verify.json phases.jsonl opcounters.json summary.json. Exits non-zero when
# the target is unreachable, a step fails or verify fails. Per-second samples are taken node-locally by
# rig/run-on-cluster.sh.
# Environment:
#   TARGET_URI, OUT, MONGOSH  see rig/params.env
#   COPYBENCH        copybench command (default: java $COPYBENCH_JAVA_OPTS -jar <this repo>/harness/target/copybench.jar)
set -eu
[ $# -eq 1 ] || { echo "usage: run-direct.sh LABEL" >&2; exit 2; }
LABEL=$1
HERE=$(cd "$(dirname "$0")" && pwd)
set -a; . "$HERE/pins.env"; . "$HERE/params.env"; set +a
. "$HERE/lib.sh"
URI=$TARGET_URI
RUN=$OUT/$LABEL
[ ! -e "$RUN" ] || { echo "run-direct: $RUN already exists" >&2; exit 2; }

echo "run-direct: label=$LABEL out=$RUN"
echo "run-direct: SEED=$SEED INITIAL=$INITIAL BACKLOG=$BACKLOG INSERT_RATIO=$INSERT_RATIO UPDATE_FIELDS=$UPDATE_FIELDS"
echo "run-direct: concurrency=DIRECT_CONCURRENCY=$DIRECT_CONCURRENCY batch=DIRECT_BATCH=$DIRECT_BATCH WRITE_CONCERN=$WRITE_CONCERN JOURNAL=$JOURNAL DB=$DB COLL=$COLL"

# Options identical for load, direct and verify, so all three describe the same trace.
WORKLOAD="--uri $URI --db $DB --coll $COLL --seed $SEED --initial $INITIAL --backlog $BACKLOG
  --insert-ratio $INSERT_RATIO --update-fields $UPDATE_FIELDS --write-concern $WRITE_CONCERN --journal $JOURNAL"

# Fail fast on a wrong URI: the drivers would otherwise wait 30 s for server selection.
case "${URI#*://}" in *\?*) sep='&' ;; */*) sep='?' ;; *) sep='/?' ;; esac
mongo "${URI}${sep}serverSelectionTimeoutMS=10000" 'return db.adminCommand({ping: 1}).ok;' > /dev/null || {
  echo "run-direct: target not reachable at the given URI; nothing was written to it" >&2; exit 1; }
mkdir -p "$RUN"

# shellcheck disable=SC2086
$COPYBENCH load $WORKLOAD --out "$RUN/load.json"
# The direct writer starts once every database node is idle again after the load (rig/wait-quiet.sh), so the load's
# write-back stays out of the timed replay.
quiet_point "$RUN"
COUNTERS_BEFORE=$(mongo "$URI" "$(counters "$DB.$COLL")")
# The untimed preparation (JVM start, trace and plan build, connection warm-up) runs from here to the timer start.
LAUNCH_MS=$(date +%s%3N)
# shellcheck disable=SC2086
$COPYBENCH direct $WORKLOAD --concurrency "$DIRECT_CONCURRENCY" --batch "$DIRECT_BATCH" --out "$RUN/direct.json"
COUNTERS_AFTER=$(mongo "$URI" "$(counters "$DB.$COLL")")

VERIFY_RC=0
# shellcheck disable=SC2086
$COPYBENCH verify $WORKLOAD --out "$RUN/verify.json" || VERIFY_RC=$?

# Phase bounds are the copybench intervals: the load inserts and the timed direct replay.
write_phases "$RUN" load direct

if REV=$(git -C "$HERE/../harness" rev-parse --short HEAD 2>/dev/null); then
  DIRTY=$(git -C "$HERE/../harness" status --porcelain -- . | head -n 1)
else
  REV=""; DIRTY=""
fi
JAR_SHA=$(sha256sum "$JAR" | cut -d' ' -f1)

COUNTERS_BEFORE=$COUNTERS_BEFORE COUNTERS_AFTER=$COUNTERS_AFTER LAUNCH_MS=$LAUNCH_MS REV=$REV DIRTY=$DIRTY JAR_SHA=$JAR_SHA \
  LABEL=$LABEL VERIFY_RC=$VERIFY_RC python3 - "$RUN" <<'EOF'
import json, os, sys
run, e = sys.argv[1], os.environ
before, after = json.loads(e["COUNTERS_BEFORE"]), json.loads(e["COUNTERS_AFTER"])
delta = {g: {k: after[g][k] - before[g].get(k, 0) for k in after[g]} for g in after}
with open(f"{run}/opcounters.json", "w") as f:
    json.dump({"before": before, "after": after, "delta": delta}, f, indent=2)
direct = json.load(open(f"{run}/direct.json"))
verify = json.load(open(f"{run}/verify.json")) if os.path.exists(f"{run}/verify.json") else None
keys = ("SEED", "INITIAL", "BACKLOG", "INSERT_RATIO", "UPDATE_FIELDS", "SINK_PARALLELISM", "SINK_BATCH",
        "SOURCE_PARALLELISM", "DIRECT_CONCURRENCY", "DIRECT_BATCH", "WRITE_CONCERN", "JOURNAL", "DB", "COLL")
summary = {
    "label": e["LABEL"],
    "path": "direct",
    "params": {k: e[k] for k in keys},
    "harness": {"gitRevision": e["REV"] or None, "gitDirty": bool(e["DIRTY"]) if e["REV"] else None,
                "jarSha256": e["JAR_SHA"]},
    "serverVersion": direct["serverVersion"],
    "traceSha256": direct["traceSha256"],
    "direct": {"ops": direct["ops"]["total"], "requests": direct["requests"], "concurrency": direct["concurrency"],
               "batch": direct["batch"], "elapsedSeconds": direct["elapsedSeconds"],
               "opsPerSecond": direct["opsPerSecond"], "launchEpochMs": int(e["LAUNCH_MS"]),
               "preparationSeconds": (direct["startEpochMs"] - int(e["LAUNCH_MS"])) / 1000},
    "verify": {"passed": e["VERIFY_RC"] == "0" and bool(verify and verify["passed"]), "exitCode": int(e["VERIFY_RC"]),
               "observed": verify and verify["observed"], "expected": verify and verify["expected"]},
    "targetCountersDelta": {"opcounters": {k: delta["opcounters"][k] for k in ("insert", "update", "command")},
                            "commands": delta["commands"], "file": "opcounters.json"},
}
with open(f"{run}/summary.json", "w") as f:
    json.dump(summary, f, indent=2)
    f.write("\n")
EOF

[ "$VERIFY_RC" = 0 ] || { echo "run-direct: verify FAILED (exit $VERIFY_RC), see $RUN/verify.json" >&2; exit 1; }
echo "run-direct: PASS $RUN/summary.json"
