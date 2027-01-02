# After round 1 (stack-round1.sh, PID 246172): build the final O3 image, then its round-1 run with the O5 heartbeat.
while kill -0 246172 2>/dev/null; do sleep 5; done
tail -n 3 ~/copybench/results/s4-progress.log | grep -q "final done" || exit 1
cd ~/s4/shc/profiling/s4-2026-12-27
sh build-full.sh 9a0e9e787ce37ae2d3375fce5b48c76f5b871dee >> ~/s4/xr-build.out 2>&1 || exit 1
FIRST=1 A_RUNS=0 STEPS="f3:9a0e9e78:hb" sh final.sh 1
