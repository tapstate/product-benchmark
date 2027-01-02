# abc-profile.sh: on the Bench Host, replaces a cancelled B rerun queue that ran nothing. After abc-round1.sh (PID 278592) has finished
# C and stopped on ~/s4/stop: a read-only target snapshot (target-top.sh postc), then the profiled C run b_medium_p1
# (not a result run), then two target snapshots 360 s apart with no benchmark traffic (idle0, idle1).
S=~/s4/shc/profiling/s4-2026-12-27
P=~/copybench/results/s4-progress.log
while kill -0 278592 2>/dev/null; do sleep 5; done
grep -q "end b_medium_fc1 rc=0" $P || { echo "$(date "+%m-%d %H:%M:%S %Z") queue3 FAIL no end of b_medium_fc1" >> $P; exit 1; }
sh ~/s4/target-top.sh postc
rm -f ~/s4/stop
TAPSTATE_JAVA_OPTS="-XX:MaxRAMPercentage=65.0 -Dtapstate.hz.heartbeat-interval=1s" SOURCE_TEMPLATE=source-batch.tap.yml SOURCE_BATCH=8192 PHASE_A=1 PROFILE_ALL=1 PROBE_TARGET=1 sh $S/run.sh b_medium_p1 9a0e9e78
sh ~/s4/target-top.sh idle0
sleep 360
sh ~/s4/target-top.sh idle1
echo "$(date "+%m-%d %H:%M:%S %Z") queue3 done" >> $P
