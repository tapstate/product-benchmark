#!/bin/sh
# w2.sh: on the Bench Host, wait until no queue runs, then the profiled run b_medium_w2 of O1+O2+O3 (image wip-s2).
sleep 30
while pgrep -f "s4-2026-12-27/queue.sh" > /dev/null || pgrep -f "q2.sh" > /dev/null; do sleep 10; done
PHASE_A=1 PROFILE_ALL=1 exec sh ~/s4/shc/profiling/s4-2026-12-27/run.sh b_medium_w2 wip-s2
