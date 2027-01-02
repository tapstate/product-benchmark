#!/bin/sh
# Lease 3 of the #2156 campaign: one na-diagnostic rerun to find what sends each replay-submit attempt back between the
# capture job's start and the replay job's submit. Harness setup, the NA image on the new runtime, netem +2 ms, then
# c2156-diag.sh with the pipeline-diagnostics logger at DEBUG, a thread dump every 5 s and the store mongod log kept.
# Usage (Bench Host, lease id in ~/s4/env): setsid nohup sh ~/s4/c2156/l3-na.sh > ~/s4/c2156/l3-na.out 2>&1 < /dev/null &
set -e
. ~/s4/shc/profiling/s4-2026-12-27/lib.sh
H=64d5e6ffc9eb3eeeddea332c61d5ccde1db639eb
C=~/s4/c2156
log "l3 setup"; sh $C/c2156-setup.sh $H > $C/setup-l3.out 2>&1 || { log "l3 FAIL setup"; exit 1; }
log "l3 image NA"; sh $C/c2156-images.sh NA=bench-2156-na-diag-2027-01-01 > $C/images-l3.out 2>&1 || { log "l3 FAIL images"; exit 1; }
log "l3 netem up 2"; sh $C/c2156-netem.sh up 2 > $C/netem-l3.out 2>&1 || { log "l3 FAIL netem"; exit 1; }
log "l3 na diagnostic 2"
SUFFIX=2 DUMP_EVERY_S=5 STORE_LOG=1 \
  DIAG_JAVA_OPTS="-XX:MaxRAMPercentage=65.0 -Dlogging.level.io.tapstate.diagnostics.pipeline=DEBUG" \
  HARNESS=$H sh $C/c2156-diag.sh > $C/diag2.out 2>&1 || { log "l3 FAIL na diagnostic 2"; exit 1; }
log "l3 done"
