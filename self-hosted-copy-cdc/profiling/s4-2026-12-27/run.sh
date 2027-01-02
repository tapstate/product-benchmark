#!/bin/sh
# run.sh LABEL IMAGE_TAG: on the Bench Host. One Medium B run (full reset by rig/run-on-cluster.sh) of
# copybench/tapstate:IMAGE_TAG on the lease in ~/s4/env, with store-probe.sh on the store for the whole run.
# PHASE_A=1 adds: the runtime wall-clock profile (rt.sh), the store profiler (prof-on.js / prof-off.js, plus the
# mongod log lines of commitTransaction and srs_log_bounds) and a 60 s perf profile of mongod 40 s after the
# server start (perf.sh). Results: ~/copybench/results/<env>---LABEL/ (run-on-cluster's, plus nodes/*/probe/LABEL).
# The harness is the copy of self-hosted-copy-cdc in ~/s4/shc (its commit in ~/s4/shc/COMMIT).
#   sh run.sh b_medium_base1 <image tag>
#   PHASE_A=1 sh run.sh b_medium_l1 <image tag>
#   PHASE_A=1 PROFILE_ALL=1 sh run.sh b_medium_w1 <image tag>   # store profiler records every cache-db operation
#   PROBE_TARGET=1 adds store-probe.sh on the target too (results under nodes/target/probe/LABEL)
#   PROBE_TARGET=1 sh run.sh a_medium_wa1 <image tag>   # a label starting with a_ runs path A with the same probes
#   PROBE_MIN (default 14) is how many minutes the store / target probes run; the run kills them once it is done, so
#   set it above the whole run (reset to target caught up) when the replay is long.
# An image built by build-full.sh (its commit recorded in ~/s4/revs/IMAGE_TAG) runs with TAPSTATE_REVISION set to it.
set -eu
D=$(cd "$(dirname "$0")" && pwd)
. "$D/lib.sh"
L=$1 IMG=copybench/tapstate:$2
# An image built by build-full.sh runs with the revision it was built from, which run-on-cluster.sh checks.
[ ! -f ~/s4/revs/"$2" ] || export TAPSTATE_REVISION="$(cat ~/s4/revs/"$2")"
RES=$HOME/copybench/results/$ENV---$L
ship() { echo "mkdir -p ~/probe/$L; cat > ~/probe/$2 <<'SHIPEOF'"; cat "$D/$1"; echo SHIPEOF; }
if [ "${PHASE_A:-}" = 1 ]; then
  { ship rt.sh rt.sh; echo "rm -rf ~/probe/$L; mkdir -p ~/probe/$L; setsid nohup sh ~/probe/rt.sh $L wall > ~/probe/rt-$L.out 2>&1 < /dev/null &"; } | on runtime
fi
log "start $L image=$IMG harness=$(cat ~/s4/shc/COMMIT) phaseA=${PHASE_A:-0}"
cd ~/s4/shc || exit 1
# A label starting with a_ runs path A (the direct writer) instead, with the same probes.
case $L in a_*) AB="$L -" ;; *) AB="- $L" ;; esac
# shellcheck disable=SC2086
RESULTS=$RES TAPSTATE_IMAGE=$IMG SIZE=medium sh rig/run-on-cluster.sh "$ENV" $AB > "$RES.out" 2>&1 &
PID=$!
until grep -q "$L started" "$RES/steps.log" 2>/dev/null; do kill -0 $PID 2>/dev/null || break; sleep 3; done
{ echo "rm -rf ~/probe/$L"; ship store-probe.sh store-probe.sh; echo "setsid nohup sh ~/probe/store-probe.sh $L ${PROBE_MIN:-14} > ~/probe/sp-$L.out 2>&1 < /dev/null &"; } | on store
log "$L store probe launched"
if [ "${PROBE_TARGET:-}" = 1 ]; then
  { echo "rm -rf ~/probe/$L"; ship store-probe.sh store-probe.sh; echo "setsid nohup sh ~/probe/store-probe.sh $L ${PROBE_MIN:-14} > ~/probe/sp-$L.out 2>&1 < /dev/null &"; } | on target
  log "$L target probe launched"
fi
if [ "${PHASE_A:-}" = 1 ]; then
  { echo "mkdir -p ~/probe/$L; echo 'const PROFILE_ALL = ${PROFILE_ALL:-0};' > ~/probe/$L/prof-on.js; cat >> ~/probe/$L/prof-on.js <<'SHIPEOF'"
    cat "$D/prof-on.js"; echo SHIPEOF; ship prof-off.js $L/prof-off.js; ship perf.sh perf.sh
    echo "sudo docker cp ~/probe/$L/prof-on.js mongod:/tmp/prof-on.js; sudo docker cp ~/probe/$L/prof-off.js mongod:/tmp/prof-off.js"
    echo "setsid nohup sh -c 'sudo docker exec mongod mongosh --quiet /tmp/prof-on.js > ~/probe/$L/prof-on.out 2>&1' > /dev/null 2>&1 < /dev/null &"; } | on store
  log "$L store profiler launched"
  until [ "$(echo "grep -c '^== start the Tapstate server' ~/copybench/runs/$L.log 2>/dev/null || true" | on runtime)" = 1 ]; do
    kill -0 $PID 2>/dev/null || break; sleep 5; done
  sleep 40
  echo "setsid nohup sh ~/probe/perf.sh $L 60 > ~/probe/perf-$L.out 2>&1 < /dev/null &" | on store
  log "$L perf launched"
fi
RC=0; wait $PID || RC=$?
B=$(python3 -c 'import json,sys; s=json.load(open(sys.argv[1])); print(s["startToMatchSeconds"], "verify", s["verify"], "srsOk", s["srsOk"])' "$RES/$L/summary.json" 2>/dev/null) \
  || B="(no summary)"
[ "$RC" = 0 ] && log "end $L rc=0 B=$B" || log "FAIL $L rc=$RC B=$B (see $RES.out)"
if [ "${PHASE_A:-}" = 1 ]; then
  { echo "sudo docker exec mongod mongosh --quiet /tmp/prof-off.js > ~/probe/$L/profile.jsonl 2> ~/probe/$L/prof-off.err"
    echo "sudo docker logs --since 20m mongod 2>&1 | grep -E 'commitTransaction|srs_log_bounds' > ~/probe/$L/mongod-slow.log || true"
    echo "gzip -f ~/probe/$L/profile.jsonl ~/probe/$L/mongod-slow.log"; } | on store
  log "$L store profile collected"
fi
# The probe only needs to cover the run: stop it (and its in-container mongosh loop) once the run is done.
echo "sudo pkill -f 'const end = Date.now' || true; pkill -f 'top -H -b -d 1' || true" | on store
echo "pkill -f 'probe/store-probe.sh $L' || true" | on store
if [ "${PROBE_TARGET:-}" = 1 ]; then
  echo "sudo pkill -f 'const end = Date.now' || true; pkill -f 'top -H -b -d 1' || true; pkill -f 'probe/store-probe.sh $L' || true" | on target
fi
for r in runtime store $([ "${PROBE_TARGET:-}" = 1 ] && echo target); do
  until [ "$(echo "pgrep -f 'probe/(rt|store-probe|perf).sh $L' > /dev/null && echo busy || echo idle" | on $r)" = idle ]; do sleep 5; done
  mkdir -p "$RES/nodes/$r/probe"
  echo "cd ~/probe && tar cz --exclude=perf.data $L \$(ls rt-$L.out sp-$L.out perf-$L.out 2>/dev/null) | base64" | on $r | base64 -d | tar xz -C "$RES/nodes/$r/probe" \
    && log "$L $r probe pulled ($(find "$RES/nodes/$r/probe" -type f | wc -l) files)" || log "FAIL $L $r probe pull"
done
