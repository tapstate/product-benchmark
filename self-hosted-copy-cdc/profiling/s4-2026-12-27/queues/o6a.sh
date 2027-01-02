# o6a.sh: on the Bench Host, build the O6 candidate (batches of 2000, rings of 4096) on top of O3 and run it once
# with the 1 s heartbeat and the target probed, for comparison with f31 (O3 + 1 s heartbeat). o6a1 was stopped during
# its load and the change was dropped.
S=~/s4/shc/profiling/s4-2026-12-27
sh $S/build-full.sh 34c8aad0f657d4e6851569fa296833f6c9652ea2 >> ~/s4/xr-build.out 2>&1 || exit 1
TAPSTATE_JAVA_OPTS=-Dtapstate.hz.heartbeat-interval=1s PROBE_TARGET=1 sh $S/run.sh b_medium_o6a1 34c8aad0
