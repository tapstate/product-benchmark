#!/bin/sh
# Lease 2 of the #2156 campaign, on the Bench Host after the lease id is in ~/s4/env and the runner folder is in
# ~/s4/c2156: harness setup, all lease-2 images, netem +2 ms, the V3 (B7) and V4 (P4) profiling runs, phase B round 1
# (B1-B8, then the extra groups OW3 OW4), A1 and A2 once each on these machines (round 4, so the stress chain V0-V4 is
# also compared on one machine set and B6 against A4, the same image, measures the machine-set offset), and rounds 2
# and 3 of the groups that always get three runs (B4 B5 B7 B8). Stops at the first failing step. p4n-slot.sh slotted
# P4n in after round 1; l2-tail.sh ran the screening groups' extra rounds and the na diagnostic afterwards.
# FROM (optional) is a step's name, e.g. FROM="round B 1": earlier steps are skipped, to resume after a failed step
# was handled by hand.
# Usage (Bench Host): [FROM=<step>] setsid nohup sh ~/s4/c2156/l2-chain.sh > ~/s4/c2156/l2-chain.out 2>&1 < /dev/null &
set -e
. ~/s4/shc/profiling/s4-2026-12-27/lib.sh
H=64d5e6ffc9eb3eeeddea332c61d5ccde1db639eb
C=~/s4/c2156
B=bench-2156
SKIP=${FROM:+1}
step() {
  [ "$1" = "${FROM:-}" ] && SKIP=
  [ -z "$SKIP" ] || { log "l2 skip $1"; return 0; }
  log "l2 $1"; shift; "$@" || { log "l2 FAIL: $*"; exit 1; }
}
step "setup" sh -c "sh $C/c2156-setup.sh $H > $C/setup-l2.out 2>&1"
step "images" sh -c "sh $C/c2156-images.sh B1=$B-b1-2027-01-01 B2=$B-b2-2027-01-01 B3=$B-b3-2027-01-01 \
  B4=$B-b4-2027-01-01 B5=$B-b5-2027-01-01 B6=$B-a4-b6-2027-01-01 B7=$B-b7-2027-01-01 B8=$B-b8-2027-01-01 \
  A1=$B-a1-2027-01-01 A2=$B-a2-2027-01-01 P4=$B-v4-prof-2027-01-01 OW3=$B-ow-v3-2027-01-01 OW4=$B-ow-v4-2027-01-01 NA=$B-na-diag-2027-01-01 > $C/images-l2.out 2>&1"
step "netem up 2" sh -c "sh $C/c2156-netem.sh up 2 > $C/netem-l2.out 2>&1"
for g in B7 P4; do step "profile $g" sh -c "HARNESS=$H sh $C/c2156-profile.sh $g > $C/prof-$g.out 2>&1"; done
step "round B 1" sh -c "HARNESS=$H sh $C/c2156-round.sh B 1 > $C/b-r1.out 2>&1"
step "round A 4" sh -c "HARNESS=$H sh $C/c2156-round.sh A 4 A1 A2 > $C/a-r4.out 2>&1"
for r in 2 3; do step "round B $r" sh -c "HARNESS=$H sh $C/c2156-round.sh B $r B4 B5 B7 B8 > $C/b-r$r.out 2>&1"; done
log "l2 chain done"
