#!/bin/bash
# Full sequence for one system: fresh stack, seed, start, initial load, scripted correctness, rate steps,
# burst, kill -9 under load, final check. Usage: run.sh SYSTEM "RATES" KILL_RATE
set -u
cd "$(dirname "$0")"
SYS=$1; RATES=$2; KILL_RATE=$3; STEP_SECS=${STEP_SECS:-90}
export COMPOSE_PROJECT_NAME=bench
. ./sys/$SYS.sh        # defines: FILES, COLL, start_pipeline, KILL_CMD, START_CMD
R=results/$SYS; mkdir -p $R
B="python3 bench.py --system $SYS --coll $COLL"
log() { echo "[$(date -u +%T)] $*" | tee -a $R/run.log; }
log "fresh stack"
docker compose $FILES down -v --remove-orphans >/dev/null 2>&1
docker compose -f base.yml up -d --wait >/dev/null 2>&1
$B seed | tee -a $R/run.log
T0=$(date +%s.%N)
start_pipeline >> $R/run.log 2>&1
log "pipeline started; waiting for initial load"
$B check --wait 3600 --stable 300 --out $R/initial-load.json | tee -a $R/run.log
echo "{\"initial_load_s\": $(python3 -c "import time;print(round(time.time()-$T0,1))")}" > $R/initial-load-wall.json
log "initial load wall: $(cat $R/initial-load-wall.json)"
docker stats --no-stream --format '{{json .}}' > $R/idle-stats.jsonl
log "scripted correctness"
$B correctness --timeout 120 --out $R/correctness.json | tee -a $R/run.log
for r in $RATES; do
  log "step $r/s"
  $B step --rate $r --secs $STEP_SECS --grace 120 --out $R/step-$r.json | tail -1 | tee -a $R/run.log
  $B check --wait 900 --stable 120 --out $R/check-after-$r.json | tail -1 | cut -c1-600 | tee -a $R/run.log
done
log "burst"
$B burst --secs 30 --workers 8 --max-drain 2400 --out $R/burst.json | tail -1 | tee -a $R/run.log
$B check --wait 900 --stable 120 --out $R/check-after-burst.json | tail -1 | cut -c1-600 | tee -a $R/run.log
log "kill -9 under load at $KILL_RATE/s"
BENCH_NO_MOVES=1 $B step --rate $KILL_RATE --secs 180 --grace 600 --kill-at 60 --kill-down 10 --kill-cmd "$KILL_CMD" --start-cmd "$START_CMD" --out $R/kill.json | tail -1 | tee -a $R/run.log
$B check --wait 1800 --stable 180 --out $R/check-after-kill.json | tail -1 | cut -c1-600 | tee -a $R/run.log
docker ps --format '{{.Names}} {{.Image}}' > $R/containers.txt
log "done"
