# q1.sh: on the Bench Host, one quiet-aligned A run and one quiet-aligned B run of the final stack (O3 + 1 s heartbeat),
# store and target probed, to measure the gap once both timers start from idle database nodes.
S=~/s4/shc/profiling/s4-2026-12-27
PROBE_TARGET=1 sh $S/run.sh a_medium_fdq1 9a0e9e78
TAPSTATE_JAVA_OPTS=-Dtapstate.hz.heartbeat-interval=1s PROBE_TARGET=1 sh $S/run.sh b_medium_fq31 9a0e9e78
