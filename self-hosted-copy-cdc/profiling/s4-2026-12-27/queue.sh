#!/bin/sh
# queue.sh LABEL:IMAGE_TAG...: on the Bench Host. Runs each Medium B run (run.sh, store probe only) in turn and keeps
# the lease. Stops at the first run whose log line is not "end ... rc=0", or when ~/s4/stop exists.
#   setsid nohup sh queue.sh b_medium_k1:<base tag> b_medium_i1:<candidate tag> > ~/s4/queue.out 2>&1 < /dev/null &
set -e
D=$(cd "$(dirname "$0")" && pwd)
. "$D/lib.sh"
for x in "$@"; do
  [ ! -e ~/s4/stop ] || { log "queue stopped before ${x%%:*}"; exit 0; }
  sh "$D/run.sh" "${x%%:*}" "${x##*:}" || true  # the progress log below decides
  tail -n 20 "$P" | grep -q "end ${x%%:*} rc=0" || { log "queue FAIL at ${x%%:*}"; exit 1; }
done
log "queue done: $*"
