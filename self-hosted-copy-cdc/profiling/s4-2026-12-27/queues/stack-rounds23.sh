# Rounds 2-3 of the stacked campaign (all groups, then A), right after the O3 round-1 run (stack-round1-o3.sh, PID 247617).
while kill -0 247617 2>/dev/null; do sleep 5; done
tail -n 3 ~/copybench/results/s4-progress.log | grep -q "final done" || exit 1
cd ~/s4/shc/profiling/s4-2026-12-27
FIRST=2 STEPS="fm:2d9555ec fs:6ed63bd6 f1:a649628a f2:f3ed0fb6 f4:930cafaa f5:930cafaa:hb f3:9a0e9e78:hb" sh final.sh 3
