#!/bin/sh
# w4.sh: on the Bench Host, wait until final.sh has stopped, then the profiled run b_medium_w4 of the current best
# (image wip-final-o4 with a 1 s Hazelcast heartbeat), target probed too.
while pgrep -f "s4-2026-12-27/final.sh" > /dev/null; do sleep 10; done
rm -f ~/s4/stop
TAPSTATE_JAVA_OPTS=-Dtapstate.hz.heartbeat-interval=1s PHASE_A=1 PROFILE_ALL=1 PROBE_TARGET=1 \
  exec sh ~/s4/shc/profiling/s4-2026-12-27/run.sh b_medium_w4 wip-final-o4
