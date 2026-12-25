#!/bin/sh
# run-campaign.sh TTL ROUNDS SIZE...: run ON the Bench Host, from a copy of self-hosted-copy-cdc.
# A whole campaign on a fresh bench Copy cluster, unattended: lease it, wait until every node is ready, run ROUNDS
# rounds of one A/B pair per SIZE (rig/run-on-cluster.sh), render the tables, then release the cluster and wait
# until it is gone. The cluster is released on every exit, including a failed pair or an interrupt.
#   sh rig/run-campaign.sh 2h 3 small medium    # small, medium, small, medium, small, medium
# Pair labels: a_<size>_r<round> / b_<size>_r<round>; each pair's results are where rig/run-on-cluster.sh puts them
# (~/copybench/results/<env-id>-<A>-<B>). Writes ~/copybench/results/<env-id>-campaign.log and the tables
# ~/copybench/results/<env-id>-tables/<size>/README.md. Stops at the first pair that fails; exits non-zero then.
# Environment: READY_TIMEOUT_S (default 900) for the nodes to become ready; PATHS selects the paths of every round:
#   ab (default, both), a (direct only) or b (Copy only); everything else as rig/run-on-cluster.sh.
set -eu
TTL=${1:?usage: run-campaign.sh TTL ROUNDS SIZE...}
ROUNDS=${2:?usage: run-campaign.sh TTL ROUNDS SIZE...}
shift 2
[ $# -gt 0 ] || { echo "usage: run-campaign.sh TTL ROUNDS SIZE..." >&2; exit 2; }
ROOT=$(cd "$(dirname "$0")/.." && pwd)
RESULTS_ROOT=$HOME/copybench/results
READY_TIMEOUT_S=${READY_TIMEOUT_S:-900}
PATHS=${PATHS:-ab}
case $PATHS in a|b|ab) ;; *) echo "run-campaign: PATHS must be a, b or ab" >&2; exit 2 ;; esac

# lease_field ENV_ID EXPR: evaluate EXPR on ENV_ID's entry in `bench list` (l = the lease, None when it is gone).
lease_field() {
  bench list --json | python3 -c '
import json, sys
d = json.load(sys.stdin)
if not d.get("ok"): sys.exit("bench list failed")
l = next((l for l in d["data"]["leases"] if l["id"] == sys.argv[1]), None)
print(eval(sys.argv[2]))' "$1" "$2"
}

# `bench up` returns an existing Copy cluster instead of a new one, so refuse to start while one exists.
[ "$(bench list --json | python3 -c 'import json, sys; print(any(l["profile"] == "copy" for l in json.load(sys.stdin)["data"]["leases"]))')" = False ] \
  || { echo "run-campaign: a Copy cluster already exists; release it first" >&2; exit 1; }
ENV_ID=$(bench up copy --ttl "$TTL" --json | python3 -c 'import json, sys; d = json.load(sys.stdin); print(d["data"]["lease"]["id"] if d.get("ok") else sys.exit("bench up failed"))')
LOG=$RESULTS_ROOT/$ENV_ID-campaign.log
mkdir -p "$RESULTS_ROOT"
log() { echo "$(date +%T) $*" | tee -a "$LOG"; }

release() {
  rc=$?
  trap - EXIT INT TERM
  bench down --env "$ENV_ID" --yes --json > /dev/null || log "release FAIL bench down returned non-zero"
  t=0
  until [ "$(lease_field "$ENV_ID" 'l is None')" = True ]; do
    sleep 20; t=$((t + 20))
    [ "$t" -lt 900 ] || { log "release FAIL $ENV_ID still listed after $t s"; exit 1; }
  done
  log "released $ENV_ID, gone from bench list"
  exit "$rc"
}
trap release EXIT
trap 'exit 130' INT TERM
log "leased $ENV_ID ttl=$TTL"

t=0
until [ "$(lease_field "$ENV_ID" 'l and l["state"]')" = ready ]; do
  FAILURE=$(lease_field "$ENV_ID" 'l["failure"] if l else "lease is gone"')
  [ "$FAILURE" = None ] || { log "ready FAIL $FAILURE"; exit 1; }
  sleep 20; t=$((t + 20))
  [ "$t" -lt "$READY_TIMEOUT_S" ] || { log "ready FAIL not ready after $t s"; exit 1; }
done
log "ready $ENV_ID after $t s"

r=1
while [ "$r" -le "$ROUNDS" ]; do
  for size in "$@"; do
    A=a_${size}_r$r B=b_${size}_r$r
    case $PATHS in a) B=- ;; b) A=- ;; esac
    log "start r$r-$size"
    SIZE=$size sh "$ROOT/rig/run-on-cluster.sh" "$ENV_ID" "$A" "$B" > "$RESULTS_ROOT/$ENV_ID-$A-$B.out" 2>&1 \
      || { log "r$r-$size FAIL, see $RESULTS_ROOT/$ENV_ID-$A-$B/steps.log"; exit 1; }
    log "r$r-$size OK"
  done
  r=$((r + 1))
done

for size in "$@"; do
  python3 "$ROOT/rig/fill_results.py" --size "$size" --out-dir "$RESULTS_ROOT/$ENV_ID-tables" \
    "$RESULTS_ROOT/$ENV_ID"-*/[ab]_"$size"_r*/ > /dev/null
done
log "DONE tables in $RESULTS_ROOT/$ENV_ID-tables"
