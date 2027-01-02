#!/bin/sh
# run.sh LABEL MODE: on the Bench Host. One Medium B run on the split image (env id in ~/r4/env) with the runtime
# profiler (MODE wall|cpu, rt.sh) and the store and target samplers (st.sh); pulls the probe dirs into the run's results dir.
# Progress lines go to ~/copybench/results/r3-progress.log.
#   sh ~/r4/run.sh b_medium_q1 wall
set -u
L=$1 MODE=$2
ENV=$(cat ~/r4/env)
P=$HOME/copybench/results/r3-progress.log
RES=$HOME/copybench/results/$ENV---$L
log() { echo "$(date '+%m-%d %H:%M:%S %Z') $*" >> "$P"; }
on() { { echo 'set -e'; echo 'echo @@BEGIN'; cat; } | bench ssh "$1" --env "$ENV" 2>/dev/null | sed '1,/^@@BEGIN$/d'; }
{ echo "mkdir -p ~/probe; cat > ~/probe/rt.sh <<'RTEOF'"; cat ~/r4/rt.sh; echo RTEOF
  echo "rm -rf ~/probe/$L; setsid nohup sh ~/probe/rt.sh $L $MODE > ~/probe/rt-$L.out 2>&1 < /dev/null &"; } | on runtime
cd ~/copybench/shc-v2 || exit 1
log "start $L ($MODE profile) image=copybench/tapstate:1b8c0e08-split"
TAPSTATE_IMAGE=copybench/tapstate:1b8c0e08-split SIZE=medium sh rig/run-on-cluster.sh "$ENV" - "$L" > "$RES.out" 2>&1 &
PID=$!
until grep -q "$L started" "$RES/steps.log" 2>/dev/null; do kill -0 $PID 2>/dev/null || break; sleep 3; done
for r in store target; do
  { echo "mkdir -p ~/probe; cat > ~/probe/st.sh <<'STEOF'"; cat ~/r4/st.sh; echo STEOF
    echo "rm -rf ~/probe/$L; setsid nohup sh ~/probe/st.sh $L 13 > ~/probe/st-$L.out 2>&1 < /dev/null &"; } | on $r
done
log "$L store and target samplers launched"
# PROFILE_COMMITS=1: the store profiles commitTransaction and the srs_log_bounds updates (prof-on.js / prof-off.js).
if [ "${PROFILE_COMMITS:-}" = 1 ]; then
  { echo "cat > ~/probe/$L/prof-on.js <<'JSEOF'"; cat ~/r4/prof-on.js; echo JSEOF
    echo "sudo docker cp ~/probe/$L/prof-on.js mongod:/tmp/prof-on.js"
    echo "setsid nohup sh -c 'sudo docker exec mongod mongosh --quiet /tmp/prof-on.js > ~/probe/$L/prof-on.out 2>&1' > /dev/null 2>&1 < /dev/null &"; } | on store
  log "$L store commit profiler launched"
fi
wait $PID; RC=$?
B=$(python3 -c 'import json,sys; s=json.load(open(sys.argv[1])); print(s["startToMatchSeconds"], "verify", s["verify"], "srsOk", s["srsOk"])' "$RES/$L/summary.json" 2>/dev/null)
[ "$RC" = 0 ] && log "end $L rc=0 B=$B" || log "FAIL $L rc=$RC B=$B (see $RES.out)"
if [ "${PROFILE_COMMITS:-}" = 1 ]; then
  { echo "cat > ~/probe/$L/prof-off.js <<'JSEOF'"; cat ~/r4/prof-off.js; echo JSEOF
    echo "sudo docker cp ~/probe/$L/prof-off.js mongod:/tmp/prof-off.js"
    echo "sudo docker exec mongod mongosh --quiet /tmp/prof-off.js > ~/probe/$L/profile.jsonl 2> ~/probe/$L/prof-off.err"
    echo "sudo docker logs --since 20m mongod 2>&1 | grep -E 'commitTransaction|srs_log_bounds' > ~/probe/$L/mongod-slow.log || true"
    echo "gzip -f ~/probe/$L/profile.jsonl ~/probe/$L/mongod-slow.log"; } | on store
  log "$L store commit profile collected"
fi
# The samplers only need to cover the replay: stop them (and their in-container mongosh loop) once the run is done.
for r in store target; do
  echo "sudo pkill -f 'const end = Date.now' || true; pkill -f 'top -H -b -d 1' || true; pkill -f 'probe/st.sh $L' || true" | on $r
done
for r in runtime store target; do
  until [ "$(echo "pgrep -f 'probe/(rt|st).sh $L' > /dev/null && echo busy || echo idle" | on $r)" = idle ]; do sleep 5; done
  mkdir -p "$RES/nodes/$r/probe"
  echo "cd ~/probe && tar cz $L rt-$L.out st-$L.out 2>/dev/null | base64" | on $r | base64 -d | tar xz -C "$RES/nodes/$r/probe" \
    && log "$L $r probe pulled ($(find "$RES/nodes/$r/probe" -type f | wc -l) files)" || log "FAIL $L $r probe pull"
done
