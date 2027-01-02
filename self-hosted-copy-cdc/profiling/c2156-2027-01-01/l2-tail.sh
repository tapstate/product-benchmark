#!/bin/sh
# After l2-chain.sh on lease 2: the screening groups' rounds 2 and 3 (B2 B3), the P4n rerun with a profile window
# inside its normal-condition replay, then the na diagnostic last. Each step starts only if its estimated length
# still ends before the pull-and-release point (PULL_AT, 20 minutes before the lease's deadline).
# Usage (Bench Host): setsid nohup sh ~/s4/c2156/l2-tail.sh > ~/s4/c2156/l2-tail.out 2>&1 < /dev/null &
set -e
. ~/s4/shc/profiling/s4-2026-12-27/lib.sh
H=64d5e6ffc9eb3eeeddea332c61d5ccde1db639eb
C=~/s4/c2156
PL=~/copybench/results/s4-progress.log
PULL_AT=$(date -u -d "2027-01-02 09:16:00" +%s)
N=$(($(wc -l < "$PL") + 1))
until tail -n +$N "$PL" | grep -q "l2 chain done\|l2 FAIL"; do sleep 30; done
tail -n +$N "$PL" | grep -q "l2 chain done" || { log "l2-tail: chain failed, nothing more started"; exit 1; }
fits() { [ $(( $(date -u +%s) + $1 )) -le "$PULL_AT" ] || { log "l2-tail: $2 skipped, would end after the pull point"; return 1; }; }
# Estimates from round 1 on this lease: a normal run about 12 min wall, P4n about 15 min, the na run about 60 min.
for r in 2 3; do
  fits 1500 "round B $r B2 B3" || exit 0
  log "l2-tail: round B $r B2 B3"
  HARNESS=$H sh $C/c2156-round.sh B $r B2 B3 > $C/b-r$r-b2b3.out 2>&1 || { log "l2-tail FAIL: round B $r B2 B3"; exit 1; }
done
if fits 1000 "P4n rerun"; then
  log "l2-tail: P4n rerun"
  SUFFIX=2 PROF_DELAY_S=5 PROF_DUR_S=80 MPROF_AFTER_S=20 HARNESS=$H sh $C/c2156-profile.sh P4n > $C/prof-P4n2.out 2>&1 \
    || { log "l2-tail FAIL: P4n rerun"; exit 1; }
fi
fits 3600 "na diagnostic" || exit 0
log "l2-tail: na diagnostic"
HARNESS=$H sh $C/c2156-diag.sh > $C/diag.out 2>&1 || { log "l2-tail FAIL: na diagnostic"; exit 1; }
log "l2-tail done"
