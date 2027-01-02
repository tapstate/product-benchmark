# w5b.sh: on the Bench Host, the untimed profiled run b_medium_w5 of the final stack (O3 image 9a0e9e78, 1 s Hazelcast
# heartbeat: runtime wall profile, store profiler of every cache-db operation, perf on the store, store and target
# probes), then one untimed path-A run a_medium_wa5 with the store and target probed for comparison.
S=~/s4/shc/profiling/s4-2026-12-27
TAPSTATE_JAVA_OPTS=-Dtapstate.hz.heartbeat-interval=1s PHASE_A=1 PROFILE_ALL=1 PROBE_TARGET=1 sh $S/run.sh b_medium_w5 9a0e9e78
tail -n 8 ~/copybench/results/s4-progress.log | grep -q "end b_medium_w5 rc=0" || exit 1
PROBE_TARGET=1 sh $S/run.sh a_medium_wa5 9a0e9e78
