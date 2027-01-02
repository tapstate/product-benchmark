# w6.sh: on the Bench Host, the untimed profiled run b_medium_w6 of O6b (image 48673c79, 1 s heartbeat), same
# observations as w5: runtime wall profile, store profiler of every cache-db operation, perf, store and target probes.
TAPSTATE_JAVA_OPTS=-Dtapstate.hz.heartbeat-interval=1s PHASE_A=1 PROFILE_ALL=1 PROBE_TARGET=1 \
  exec sh ~/s4/shc/profiling/s4-2026-12-27/run.sh b_medium_w6 48673c79
