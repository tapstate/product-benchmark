#!/bin/bash
# Quick CDC fault set for one system: fresh stack, small seed, start the pipeline under load (C5), wait for a
# complete target, then every fault case in order. Usage: fault_run.sh SYSTEM [RATE]
set -u
cd "$(dirname "$0")"
SYS=$1; RATE=${2:-15}
export COMPOSE_PROJECT_NAME=bench
[ -n "${BENCH_MONGO_PORT:-}" ] && export BENCH_MONGO="mongodb://127.0.0.1:$BENCH_MONGO_PORT/?directConnection=true"
PY=${PYTHON:-python3}
. ./sys/$SYS.sh
R=results/$SYS${RUN_TAG:-}; rm -rf $R; mkdir -p $R
B="$PY bench.py --system $SYS --coll $COLL"
log() { echo "[$(date -u +%T)] $*" | tee -a $R/run.log; }
log "fresh stack"
docker compose -f base.yml -f ts.yml -f flink.yml -f rw.yml down -v --remove-orphans >/dev/null 2>&1
docker compose -f base.yml up -d --wait >/dev/null 2>&1
$B seed --players 2000 --bets 20000 | tee -a $R/run.log
log "C5: load at $RATE/s starts, then the pipeline starts under it"
BENCH_NO_MOVES=1 $B step --rate $RATE --secs 240 --grace 60 --out $R/c5-load.json > $R/c5-load.log 2>&1 &
LOADPID=$!
sleep 15
T0=$(date +%s.%N)
start_pipeline >> $R/run.log 2>&1
log "pipeline started"
wait $LOADPID
log "C5 load done; waiting for a complete target"
$B check --wait 2400 --stable 300 --out $R/c5-initial.json | cut -c1-600 | tee -a $R/run.log
echo "{\"start_to_clean_s\": $($PY -c "import time;print(round(time.time()-$T0,1))")}" > $R/c5-wall.json
log "fault cases"
$PY fault.py --system $SYS --coll $COLL --out $R --rate $RATE ${CASES:-all} 2>&1 | tee -a $R/cases.log
docker ps --format '{{.Names}} {{.Image}}' > $R/containers.txt
log "done"
