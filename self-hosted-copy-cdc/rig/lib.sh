# Shared by rig/run-direct.sh and rig/run-copy.sh. Source after rig/pins.env and rig/params.env, with HERE set to rig/.
JAR=$HERE/../harness/target/copybench.jar
COPYBENCH=${COPYBENCH:-java $COPYBENCH_JAVA_OPTS -jar $JAR}

# mongo URI JS-FUNCTION-BODY: evaluate the body with mongosh and print its return value as one relaxed EJSON line.
mongo() {
  out=$($MONGOSH --quiet "$1" --eval "print('@@' + EJSON.stringify((() => { $2 })(), {relaxed: true}))") || {
    echo "${0##*/}: mongosh failed against $1" >&2; return 1; }
  printf '%s\n' "$out" | sed -n 's/^@@//p' | grep . || { echo "${0##*/}: mongosh printed no result" >&2; return 1; }
}

# counters NS: the target-side write counters, read right before and right after the replay on both paths: statements
# (opcounters), commands (metrics.commands) and documents (metrics.document), all server-wide, and the statements on
# the benchmark collection NS (db.coll) alone (namespace, from the top command). The server-wide counters also count
# mongod's own writes, e.g. the logical session refresh of config.system.sessions every logicalSessionRefreshMillis
# (300 s by default), so only namespace tells how many statements the replay itself sent.
counters() {
  printf '%s' "const ns = '$1';"'
  const s = db.adminCommand({serverStatus: 1});
  const c = {};
  for (const n of ["insert", "update", "delete", "bulkWrite", "aggregate", "count", "find"]) {
    const m = s.metrics.commands[n]; c[n] = m ? Number(m.total) : 0;
  }
  const o = {}; for (const k of Object.keys(s.opcounters)) o[k] = Number(s.opcounters[k]);
  const d = {}; for (const k of Object.keys(s.metrics.document)) d[k] = Number(s.metrics.document[k]);
  const t = db.adminCommand({top: 1}).totals[ns] || {};
  const n = {}; for (const k of ["insert", "update", "remove", "queries"]) n[k] = t[k] ? Number(t[k].count) : 0;
  return {opcounters: o, commands: c, documents: d, namespace: n};'
}

# quiet_point RUN: right before a run's timer, ask rig/run-on-cluster.sh (which polls the runtime) to wait until the
# source, store and target are quiet (rig/wait-quiet.sh on each node), and wait for its answer: RUN/quiet.json, one
# verdict per node as read right before the timer, and fails when a node was not quiet then, so the timer never starts
# on a busy node. Without run-on-cluster (QUIET_WAIT=0) nothing waits. It gives up
# only after the longest answer run-on-cluster.sh can take: one poll interval plus six wait-quiet.sh calls of up to
# QUIET_TIMEOUT_S each, with 10 s per call for the ssh hop and the last reading (rig/params.env).
quiet_point() {
  [ "${QUIET_WAIT:-1}" = 1 ] || return 0
  rm -f "$1.quiet-ok"; : > "$1.quiet-request"
  limit=$((6 * (QUIET_TIMEOUT_S + 10) + JOB_POLL_S)) i=0
  until [ -e "$1.quiet-ok" ]; do
    i=$((i + 1)); [ "$i" -le "$limit" ] || { echo "${0##*/}: no quiet verdict after $limit s" >&2; return 1; }
    sleep 1
  done
  mv "$1.quiet-ok" "$1/quiet.json"; rm -f "$1.quiet-request"
  echo "${0##*/}: quiet $(tr -d '\n' < "$1/quiet.json")"
  python3 -c 'import json, sys; t = json.load(open(sys.argv[1]))["atTimer"]; sys.exit(not t or not all(x["quiet"] for x in t))' "$1/quiet.json" \
    || { echo "${0##*/}: a database node was not quiet at the timer, the run stops before it (see $1/quiet.json)" >&2; return 1; }
}

# write_phases RUN PHASE...: RUN/phases.jsonl with each PHASE's interval from copybench's RUN/PHASE.json.
write_phases() {
  python3 - "$@" <<'PYEOF'
import json, sys
run = sys.argv[1]
with open(f"{run}/phases.jsonl", "w") as f:
    for phase in sys.argv[2:]:
        r = json.load(open(f"{run}/{phase}.json"))
        f.write(json.dumps({"phase": phase, "start": r["startEpochMs"], "end": r["endEpochMs"]}) + "\n")
PYEOF
}
