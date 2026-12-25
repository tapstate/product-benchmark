#!/bin/sh
# run-on-cluster.sh ENV_ID A_LABEL B_LABEL: run ON the Bench Host, from a copy of self-hosted-copy-cdc.
# One clean A/B pair on a ready bench Copy cluster; a label of - skips that path (not both). Every script runs on the node it acts on; this host only
# connects with `bench ssh`, ships scripts and collects results.
#   SIZE=medium sh rig/run-on-cluster.sh <env-id> a_medium_1 b_medium_1
#   SIZE=medium sh rig/run-on-cluster.sh <env-id> - b_medium_1    # B only
#   SIZE=medium sh rig/run-on-cluster.sh <env-id> a_medium_1 -    # A only
# Steps: ship this directory to all four nodes -> check the runtime's images and connector (load or pull missing
#   ones) -> reset source/store/target (rig/reset-db-node.sh) and remove Tapstate (rig/reset-runtime.sh) ->
#   start a node-local sampler on every node (rig/sample-node-start.sh) -> path A (rig/run-direct.sh) on the
#   runtime -> reset again and reinstall Tapstate (rig/reset-runtime.sh install) -> path B (rig/run-copy.sh) ->
#   stop the samplers -> pull run dirs, samples and reset verifications -> per-run sample summaries.
# Writes RESULTS (default ~/copybench/results/ENV_ID-A_LABEL-B_LABEL): steps.log, <label>/ run dirs with reset.log,
# reset-<role>.json, sample-<role>.jsonl and sample-summary.txt, nodes/<role>/ (everything pulled from each node). Exits non-zero on the
# first failed step; a run whose reset verification failed is never started.
# Environment: SIZE (small, medium or large, default small; rig/params.env maps it to INITIAL / BACKLOG on the runtime);
#   COPYBENCH_JAVA_OPTS (passed to the runtime when set); RESULTS; ARTIFACTS (default ~/copybench/artifacts, holds TAPSTATE_TARBALL of rig/pins.env and
#   mongodb-connector.jar for a runtime that lacks them); JOB_TIMEOUT_S per run (default per SIZE, rig/params.env);
#   TAPSTATE_IMAGE (default in rig/pins.env) and TAPSTATE_JAVA_OPTS (the server's JAVA_TOOL_OPTIONS) for experiments.
set -eu
ENV_ID=${1:?usage: run-on-cluster.sh ENV_ID A_LABEL B_LABEL}
A=${2:?usage: run-on-cluster.sh ENV_ID A_LABEL B_LABEL}
B=${3:?usage: run-on-cluster.sh ENV_ID A_LABEL B_LABEL}
[ "$A" != - ] || [ "$B" != - ] || { echo "run-on-cluster: A_LABEL and B_LABEL cannot both be -" >&2; exit 2; }
ROOT=$(cd "$(dirname "$0")/.." && pwd)
RES=${RESULTS:-$HOME/copybench/results/$ENV_ID-$A-$B}
ARTIFACTS=${ARTIFACTS:-$HOME/copybench/artifacts}
. "$ROOT/rig/pins.env"
SID=$ENV_ID-$A-$B
[ ! -e "$RES" ] || { echo "run-on-cluster: $RES already exists" >&2; exit 2; }
mkdir -p "$RES"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

log() { echo "$(date +%T) $*" | tee -a "$RES/steps.log"; }

# on ROLE: run the shell script read from stdin on ROLE's node (errexit on) and print its output. The login
# banner is dropped by printing a marker first. Returns the remote exit status.
on() {
  rc=0
  { echo 'set -e'; echo 'echo @@BEGIN'; cat; } | bench ssh "$1" --env "$ENV_ID" > "$TMP/out" 2>> "$RES/ssh.err" || rc=$?
  sed '1,/^@@BEGIN$/d' "$TMP/out"
  return "$rc"
}

# Private addresses of the four roles.
bench list --hosts --json > "$TMP/hosts.json"
eval "$(python3 - "$TMP/hosts.json" "$ENV_ID" <<'EOF'
import json, sys
d = json.load(open(sys.argv[1]))
if not d.get("ok"): sys.exit("bench list failed")
lease = [l for l in d["data"]["leases"] if l["id"] == sys.argv[2]]
if not lease or lease[0]["state"] != "ready": sys.exit(f"{sys.argv[2]} is not a ready lease")
for n in lease[0]["nodes"]:
    print(f'{n["role"].upper()}_IP={n["address"]}')
EOF
)"
SOURCE_URI="mongodb://$SOURCE_IP:27017/?replicaSet=rs-source"
STORE_URI="mongodb://$STORE_IP:27017/?replicaSet=rs-store"
TARGET_URI="mongodb://$TARGET_IP:27017/?replicaSet=rs-target"
. "$ROOT/rig/params.env"   # SIZE (validated) and JOB_TIMEOUT_S
log "start env=$ENV_ID size=$SIZE A=$A B=$B runtime=$RUNTIME_IP source=$SOURCE_IP store=$STORE_IP target=$TARGET_IP"

# Ship the scripts and the harness jar (replaces ~/self-hosted-copy-cdc on each node).
(cd "$ROOT" && tar cz docs harness/README.md harness/pom.xml harness/src harness/target/copybench.jar rig tapstate/*.sh tapstate/pipeline) \
  > "$TMP/tree.tgz"
for r in runtime source store target; do
  { echo "rm -rf ~/self-hosted-copy-cdc; mkdir -p ~/self-hosted-copy-cdc"
    echo "base64 -d <<'TAREOF' | tar xz -C ~/self-hosted-copy-cdc"; base64 "$TMP/tree.tgz"; echo TAREOF
    echo "sha256sum ~/self-hosted-copy-cdc/rig/*.sh | sha256sum | cut -c1-12"; } | on "$r" > "$TMP/ship"
  log "ship $r OK rig digest $(cat "$TMP/ship")"
done

# Runtime prerequisites: Tapstate image, MongoDB image (for mongosh), connector jar, run environment.
MISSING=$(on runtime <<EOF
docker image inspect $TAPSTATE_IMAGE > /dev/null 2>&1 || echo image
echo "$CONNECTOR_SHA256  \$HOME/copybench/artifacts/mongodb-connector.jar" | sha256sum -c --quiet - > /dev/null 2>&1 || echo connector
EOF
)
case $MISSING in *image*)
  { echo "base64 -d <<'IMGEOF' | gunzip | docker load"; base64 "$ARTIFACTS/$TAPSTATE_TARBALL"; echo IMGEOF; } | on runtime
  log "runtime image loaded" ;; esac
case $MISSING in *connector*)
  { echo "mkdir -p ~/copybench/artifacts; base64 -d > ~/copybench/artifacts/mongodb-connector.jar <<'JAREOF'"
    base64 "$ARTIFACTS/mongodb-connector.jar"; echo JAREOF; } | on runtime
  log "runtime connector copied" ;; esac
on runtime <<EOF
docker image inspect $MONGO_IMAGE > /dev/null 2>&1 || docker pull -q $MONGO_IMAGE > /dev/null
[ "\$(docker image inspect $TAPSTATE_IMAGE --format '{{index .Config.Labels "org.opencontainers.image.revision"}}')" = $TAPSTATE_REVISION ] \
  || { echo "$TAPSTATE_IMAGE is not built from $TAPSTATE_REVISION" >&2; exit 1; }
echo "$CONNECTOR_SHA256  \$HOME/copybench/artifacts/mongodb-connector.jar" | sha256sum -c --quiet -
mkdir -p ~/copybench/runs
cat > ~/copybench/env.sh <<'ENVEOF'
export SOURCE_URI='$SOURCE_URI'
export STORE_URI='$STORE_URI'
export TARGET_URI='$TARGET_URI'
export TAPSTATE_API=http://127.0.0.1:8080
export TAPSTATE_CREDS=\$HOME/copybench/creds.json
export OUT=\$HOME/copybench/runs
export SIZE=$SIZE
${COPYBENCH_JAVA_OPTS:+export COPYBENCH_JAVA_OPTS='$COPYBENCH_JAVA_OPTS'}
ENVEOF
EOF
log "runtime prerequisites OK"

# reset_all LABEL [install]: reset the three DB nodes and Tapstate. The verification (last output line, JSON with
# "ok") of each is saved as RES/LABEL/reset-<role>.json; the runtime's only with install (Tapstate reinstall check).
reset_all() {
  mkdir -p "$RES/$1"
  for r in source store target; do
    echo "sh ~/self-hosted-copy-cdc/rig/reset-db-node.sh $r" | on "$r" > "$TMP/reset"
    cat "$TMP/reset" >> "$RES/$1/reset.log"
    tail -n 1 "$TMP/reset" > "$RES/$1/reset-$r.json"
    log "reset $r for $1 OK $(cat "$RES/$1/reset-$r.json")"
  done
  echo "STORE_URI='$STORE_URI' TAPSTATE_IMAGE='$TAPSTATE_IMAGE' ${TAPSTATE_JAVA_OPTS:+JAVA_OPTS='$TAPSTATE_JAVA_OPTS'} sh ~/self-hosted-copy-cdc/rig/reset-runtime.sh ${2:-}" \
    | on runtime > "$TMP/reset"
  cat "$TMP/reset" >> "$RES/$1/reset.log"
  [ -z "${2:-}" ] || tail -n 1 "$TMP/reset" > "$RES/$1/reset-runtime.json"
  log "reset runtime ${2:-} for $1 OK $(tail -n 1 "$TMP/reset")"
}

# run_job LABEL SCRIPT: start rig/SCRIPT LABEL detached on the runtime, then poll its exit code.
run_job() {
  on runtime <<EOF
cd ~/self-hosted-copy-cdc; . ~/copybench/env.sh; rm -f ~/copybench/runs/$1.rc
setsid nohup sh -c 'sh rig/$2 $1; echo \$? > ~/copybench/runs/$1.rc' > ~/copybench/runs/$1.log 2>&1 < /dev/null &
EOF
  log "$1 started ($2)"
  t=0
  while :; do
    sleep 10; t=$((t + 10))
    rc=$(echo "cat ~/copybench/runs/$1.rc 2>/dev/null || true" | on runtime)
    [ -z "$rc" ] || break
    [ "$t" -lt "$JOB_TIMEOUT_S" ] || { log "$1 FAIL timed out after $t s"; return 1; }
  done
  echo "tail -n 40 ~/copybench/runs/$1.log" | on runtime > "$RES/$1.tail"
  [ "$rc" = 0 ] || { log "$1 FAIL exit $rc"; return 1; }
  log "$1 OK"
}

# LABELS: the runs of this pair, without a skipped path.
LABELS=""
[ "$A" = - ] || { LABELS=$A; reset_all "$A"; }
[ "$B" = - ] || LABELS="$LABELS $B"
for r in runtime source store target; do
  echo "sh ~/self-hosted-copy-cdc/rig/sample-node-start.sh $r ~/samples/$SID" | on "$r" > /dev/null
done
log "samplers started -> ~/samples/$SID on each node"

FAILED=""
[ "$A" = - ] || run_job "$A" run-direct.sh || FAILED="$FAILED $A"
[ "$B" = - ] || { reset_all "$B" install; run_job "$B" run-copy.sh || FAILED="$FAILED $B"; }

for r in runtime source store target; do
  echo "sh ~/self-hosted-copy-cdc/rig/sample-node-stop.sh ~/samples/$SID" | on "$r" > /dev/null
done
log "samplers stopped"

# Pull everything each node holds for this campaign.
for r in runtime source store target; do
  mkdir -p "$RES/nodes/$r"
  echo 'cd ~ && tar cz $(ls -d samples copybench/runs 2>/dev/null) | base64' | on "$r" \
    | base64 -d | tar xz -C "$RES/nodes/$r"
done
for l in $LABELS; do cp -R "$RES/nodes/runtime/copybench/runs/$l/." "$RES/$l/"; done
# Each run dir gets the campaign's samples; the summaries cut them to that run's phases.
for l in $LABELS; do
  for r in runtime source store target; do cp "$RES/nodes/$r/samples/$SID/sample-$r.jsonl" "$RES/$l/"; done
  python3 "$ROOT/rig/sample_summary.py" "$RES/$l" "$RES/$l/phases.jsonl" > "$RES/$l/sample-summary.txt"
done
log "pulled into $RES"
[ -z "$FAILED" ] || { log "DONE with failed runs:$FAILED"; exit 1; }
log "DONE"
