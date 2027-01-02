#!/bin/sh
# Lease 4 of the #2156 campaign: which commands one OW3 reload transaction sends. Harness setup, the OW3 image on the
# new runtime, netem +2 ms, then one OW3 run (b_medium_ow3d, the round's run.sh settings) started in its own process
# group. Once its replay runs (the srs-timeline's targetUpdates rise), capture by hand and stop the run (no record):
#   sh ~/s4/c2156/c2156-reload-commands.sh b_medium_ow3d 30 && kill -- -<the run.sh pid this script logs>
# Usage (Bench Host, lease id in ~/s4/env): sh ~/s4/c2156/l4-ow3.sh > ~/s4/c2156/l4-ow3.out 2>&1
set -e
D=~/s4/shc/profiling/s4-2026-12-27
. "$D/lib.sh"
. ~/s4/c2156/c2156-lib.sh
H=64d5e6ffc9eb3eeeddea332c61d5ccde1db639eb
C=~/s4/c2156
L=b_medium_ow3d
log "l4 setup"; sh $C/c2156-setup.sh $H > $C/setup-l4.out 2>&1 || { log "l4 FAIL setup"; exit 1; }
log "l4 image OW3"; sh $C/c2156-images.sh OW3=bench-2156-ow-v3-2027-01-01 > $C/images-l4.out 2>&1 || { log "l4 FAIL images"; exit 1; }
log "l4 netem up 2"; sh $C/c2156-netem.sh up 2 > $C/netem-l4.out 2>&1 || { log "l4 FAIL netem"; exit 1; }
IMG=$(image_of OW3)
unset TAPSTATE_JAVA_OPTS
SOURCE_TEMPLATE=source.tap.yml SOURCE_BATCH=1024 PROBE_MIN=120 setsid sh "$D/run.sh" "$L" "$IMG" > $C/run-l4.out 2>&1 < /dev/null &
log "l4 run $L (image $IMG) started, run.sh pid $!"
