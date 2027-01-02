# o6b.sh: on the Bench Host, build O6b (a hand-off depth of 2 with its fixes, on O3; dropped later) and run it once,
# quiet-aligned,
# with the 1 s heartbeat and store and target probed, against fq31 (O3 + 1 s heartbeat, quiet-aligned).
S=~/s4/shc/profiling/s4-2026-12-27
sh $S/build-full.sh 48673c7921a71d4e3ffffc28acb18c4279b1b0b7 >> ~/s4/xr-build.out 2>&1 || exit 1
TAPSTATE_JAVA_OPTS=-Dtapstate.hz.heartbeat-interval=1s PROBE_TARGET=1 sh $S/run.sh b_medium_o6b1 48673c79
