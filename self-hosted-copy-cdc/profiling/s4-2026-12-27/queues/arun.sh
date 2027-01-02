#!/bin/sh
# arun.sh LABEL...: on the Bench Host, one direct-writer (path A) Medium run per label on the lease in ~/s4/env, in turn,
# each fully reset by rig/run-on-cluster.sh; logs start/end lines to the S4 progress log.
. ~/s4/shc/profiling/s4-2026-12-27/lib.sh
for L in "$@"; do
  log "start $L (path A)"
  if (cd ~/s4/shc && RESULTS="$HOME/copybench/results/$ENV---$L" SIZE=medium sh rig/run-on-cluster.sh "$ENV" "$L" - \
      > "$HOME/copybench/results/$ENV---$L.out" 2>&1); then log "end $L rc=0"; else log "FAIL $L"; exit 1; fi
done
