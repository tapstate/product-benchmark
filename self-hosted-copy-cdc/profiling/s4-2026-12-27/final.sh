#!/bin/sh
# final.sh ROUNDS: on the Bench Host. The final stacked campaign on the lease in ~/s4/env: each round runs one Medium B
# run per step of STEPS in order, each with the target probed as well (PROBE_TARGET=1), then one direct-writer A run
# with the same probes (run.sh with an a_ label; skipped with A_RUNS=0, run before the B steps with A_FIRST=1); every
# run is fully reset by rig/run-on-cluster.sh. STEPS (required) is label-prefix:image[:hb][:o8] ...: hb runs the server with a 1 s Hazelcast heartbeat, keeping the default heap
# setting of tapstate/install.sh because TAPSTATE_JAVA_OPTS replaces it; o8 applies the source template
# tapstate/pipeline/source-batch.tap.yml with a source batch of 8192, which the plan check of rig/run-copy.sh requires.
# Stops at the first failed run, or when ~/s4/stop exists. FIRST (default 1) is the first round, so later rounds can
# follow a checked first one.
#   A_FIRST=1 STEPS="fb:<main tag> f1:<O1 tag> fc:<O3 tag>:hb:o8" setsid nohup sh final.sh 3 > ~/s4/final.out 2>&1 < /dev/null &
set -eu
D=$(cd "$(dirname "$0")" && pwd)
. "$D/lib.sh"
STEP_LIST=${STEPS:?set STEPS, e.g. STEPS="fb:<main tag> fc:<O3 tag>:hb:o8"}
# run.sh needs an image tag; path A does not run the server, so the first step's image serves.
A_IMG=$(echo "$STEP_LIST" | awk '{print $1}' | cut -d: -f2)
run_a() {
  L=a_medium_fd$1
  unset TAPSTATE_JAVA_OPTS
  SOURCE_TEMPLATE=source.tap.yml SOURCE_BATCH=1024 PROBE_TARGET=1 sh "$D/run.sh" "$L" "$A_IMG" || true  # the progress log below decides
  tail -n 30 "$P" | grep -q "end $L rc=0" || { log "final FAIL at $L"; exit 1; }
}
for r in $(seq "${FIRST:-1}" "$1"); do
  if [ "${A_RUNS:-1}" = 1 ] && [ "${A_FIRST:-0}" = 1 ]; then
    [ ! -e ~/s4/stop ] || { log "final stopped"; exit 0; }
    run_a "$r"
  fi
  for x in $STEP_LIST; do
    [ ! -e ~/s4/stop ] || { log "final stopped"; exit 0; }
    L=b_medium_${x%%:*}$r; rest=${x#*:}; IMG=${rest%%:*}; FLAGS=${rest#"$IMG"}:
    case $FLAGS in *:hb:*) OPTS="-XX:MaxRAMPercentage=65.0 -Dtapstate.hz.heartbeat-interval=1s" ;; *) OPTS= ;; esac
    case $FLAGS in *:o8:*) TPL=source-batch.tap.yml SB=8192 ;; *) TPL=source.tap.yml SB=1024 ;; esac
    log "$L template=$TPL sourceBatch=$SB javaOpts=${OPTS:-default}"
    if [ -n "$OPTS" ]; then export TAPSTATE_JAVA_OPTS="$OPTS"; else unset TAPSTATE_JAVA_OPTS; fi
    SOURCE_TEMPLATE=$TPL SOURCE_BATCH=$SB PROBE_TARGET=1 sh "$D/run.sh" "$L" "$IMG" || true  # the progress log below decides
    tail -n 30 "$P" | grep -q "end $L rc=0" || { log "final FAIL at $L"; exit 1; }
  done
  [ ! -e ~/s4/stop ] || { log "final stopped"; exit 0; }
  if [ "${A_RUNS:-1}" = 1 ] && [ "${A_FIRST:-0}" != 1 ]; then run_a "$r"; fi
done
log "final done"
