#!/bin/sh
# Slots the P4n probe run in right after phase B round 1 on lease 2: once OW4 (round 1's last group) has started it
# touches ~/s4/stop, so l2-chain.sh's later rounds stop before their first group; once the chain is done it builds the
# P4n image (no timed run uses the runtime node then), runs the P4n profiling run, removes the stop file and resumes
# the chain at round A 4.
# Usage (Bench Host): setsid nohup sh ~/s4/c2156/p4n-slot.sh > ~/s4/c2156/p4n-slot.out 2>&1 < /dev/null &
set -e
. ~/s4/shc/profiling/s4-2026-12-27/lib.sh
H=64d5e6ffc9eb3eeeddea332c61d5ccde1db639eb
C=~/s4/c2156
PL=~/copybench/results/s4-progress.log
# The progress log keeps earlier chains' lines (an "l2 FAIL" from before this resume), so only lines written after
# this script started count.
N=$(($(wc -l < "$PL") + 1))
new() { tail -n +$N "$PL" | grep -q "$1"; }
until new "c2156 b_medium_ow4r1 group="; do
  new "l2 FAIL\|l2 chain done" && { log "p4n-slot: chain ended before OW4 started, nothing slotted"; exit 1; }
  sleep 30
done
touch ~/s4/stop
log "p4n-slot: stop file set during OW4"
until new "l2 chain done\|l2 FAIL"; do sleep 30; done
grep -q "c2156 phase B round 1 done" "$PL" || { log "p4n-slot: round B 1 did not finish, stop file left in place"; exit 1; }
rm -f ~/s4/stop
log "p4n-slot: images P4n"
sh $C/c2156-images.sh P4n=bench-2156-v4-prof-normal-2027-01-01 > $C/images-p4n.out 2>&1 || { log "p4n-slot FAIL: images"; exit 1; }
log "p4n-slot: profile P4n"
HARNESS=$H sh $C/c2156-profile.sh P4n > $C/prof-P4n.out 2>&1 || { log "p4n-slot FAIL: profile P4n"; exit 1; }
log "p4n-slot: resume chain at round A 4"
FROM="round A 4" sh ~/s4/c2156/l2-chain.sh > ~/s4/c2156/l2-chain-3.out 2>&1
