#!/bin/bash
# Follow-up on a running pipeline: finer rate steps and a kill -9 test without key moves, with the
# mismatched players recorded before and after so the kill's own effect can be separated.
set -u
cd "$(dirname "$0")"
SYS=$1; RATES=$2; KILL_RATE=$3; STEP_SECS=${STEP_SECS:-90}
export COMPOSE_PROJECT_NAME=bench
. ./sys/$SYS.sh
R=results/$SYS/extra; mkdir -p $R
B="python3 bench.py --system $SYS --coll $COLL"
log() { echo "[$(date -u +%T)] $*" | tee -a $R/run.log; }
for r in $RATES; do
  log "step $r/s"
  $B step --rate $r --secs $STEP_SECS --grace 180 --out $R/step-$r.json | tail -1 | cut -c1-900 | tee -a $R/run.log
done
$B check --wait 900 --stable 120 --out $R/check-before-kill.json | tail -1 | cut -c1-400 | tee -a $R/run.log
log "kill -9 at $KILL_RATE/s, no key moves"
BENCH_NO_MOVES=1 $B step --rate $KILL_RATE --secs 180 --grace 600 --kill-at 60 --kill-down 10 --kill-cmd "$KILL_CMD" --start-cmd "$START_CMD" --out $R/kill.json | tail -1 | cut -c1-900 | tee -a $R/run.log
$B check --wait 1800 --stable 180 --out $R/check-after-kill.json | tail -1 | cut -c1-400 | tee -a $R/run.log
log "done"
