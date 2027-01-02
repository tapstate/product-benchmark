# abc-round1.sh: on the Bench Host, strictly serial on the lease in ~/s4/env. Waits for the full builds (build-full.sh, PID 278519)
# and checks both images were built, then one round A -> B (main 2d9555ec, source 1 x 1024) -> C (O3 + 1 s
# heartbeat + source batch 8192), all with the server heap at 65%, then one profiled C run b_medium_p1 (not a result run);
# it stopped on ~/s4/stop after C, and abc-profile.sh ran p1.
S=~/s4/shc/profiling/s4-2026-12-27
P=~/copybench/results/s4-progress.log
while kill -0 278519 2>/dev/null; do sleep 5; done
grep -q "built copybench/tapstate:2d9555ec from 2d9555ecdd57c112c6e680d2280a653c00d40529" $P && grep -q "built copybench/tapstate:9a0e9e78 from 9a0e9e787ce37ae2d3375fce5b48c76f5b871dee" $P || { echo "$(date "+%m-%d %H:%M:%S %Z") queue FAIL images not built" >> $P; exit 1; }
A_FIRST=1 STEPS="fb:2d9555ec fc:9a0e9e78:hb:o8" sh $S/final.sh 1
tail -n 5 $P | grep -q "final done" || exit 1
[ ! -e ~/s4/stop ] || exit 0
TAPSTATE_JAVA_OPTS="-XX:MaxRAMPercentage=65.0 -Dtapstate.hz.heartbeat-interval=1s" SOURCE_TEMPLATE=source-batch.tap.yml SOURCE_BATCH=8192 PHASE_A=1 PROFILE_ALL=1 PROBE_TARGET=1 sh $S/run.sh b_medium_p1 9a0e9e78
echo "$(date "+%m-%d %H:%M:%S %Z") queue done" >> $P
