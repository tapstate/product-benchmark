#!/bin/sh
# prep.sh: on the Bench Host. Lease one Copy cluster (4h), wait ready, load the 1b8c0e08 image and build the
# split-bounds image on the runtime node. Progress lines go to ~/copybench/results/r3-progress.log; env id to ~/r4/env.
set -u
P=$HOME/copybench/results/r3-progress.log
W=$HOME/wc
A=$HOME/copybench/artifacts
. ~/copybench/shc-v2/rig/pins.env
log() { echo "$(date '+%m-%d %H:%M:%S %Z') $*" >> "$P"; }
lease() { bench list --json | python3 -c 'import json,sys
d=json.load(sys.stdin); l=next((l for l in d["data"]["leases"] if l["id"]==sys.argv[1]),None); print(eval(sys.argv[2]))' "$1" "$2"; }
on() { { echo 'set -e'; echo 'echo @@BEGIN'; cat; } | bench ssh "$1" --env "$ENV" 2>/dev/null | sed '1,/^@@BEGIN$/d'; }
ENV=$(bench up copy --ttl 4h --json | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["data"]["lease"]["id"] if d.get("ok") else sys.exit("bench up failed"))') \
  || { log "FAIL lease"; exit 1; }
echo "$ENV" > ~/r4/env
log "leased $ENV ttl=4h"
t=0
until [ "$(lease "$ENV" 'l and l["state"]')" = ready ]; do
  sleep 20; t=$((t + 20)); [ "$t" -lt 1200 ] || { log "FAIL ready after $t s"; exit 1; }
done
log "ready $ENV after $t s"
{ echo "base64 -d <<'IMGEOF' | gunzip | docker load > /dev/null"; base64 "$A/$TAPSTATE_TARBALL"; echo IMGEOF; } | on runtime >> ~/r4/prep.out 2>&1
log "base image loaded"
on runtime < "$W/build.sh" >> ~/r4/prep.out 2>&1
on runtime <<'X' | grep -q 1b8c0e08 || { log "FAIL build: no split image"; exit 1; }
docker image inspect -f '{{index .Config.Labels "org.opencontainers.image.revision"}}' copybench/tapstate:1b8c0e08-split
X
log "build done: copybench/tapstate:1b8c0e08-split"
