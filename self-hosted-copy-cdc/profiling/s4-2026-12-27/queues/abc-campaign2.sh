# abc-campaign2.sh: on the Bench Host, takes over rounds 2-3 from abc-campaign.sh (PID 285588) without editing a running
# script. Once round 1's last run b_medium_f31 has started, ~/s4/stop makes final.sh end after it ("final stopped"), so
# abc-campaign.sh skips its rounds 2-3. Then rounds 2-3 run with path A through run.sh with PROBE_TARGET=1, i.e. the same
# store and target probes as the B runs (final.sh's run_a had none then), then one more probed A run a_medium_fdp1, which
# replaces round 1's unprobed a_medium_fd1 in the table.
S=~/s4/shc/profiling/s4-2026-12-27
P=~/copybench/results/s4-progress.log
B="fb:2d9555ec fs:6ed63bd6 f1:a649628a f2:f3ed0fb6 f4:930cafaa f5:930cafaa:hb f3:9a0e9e78:hb fc:9a0e9e78:hb:o8"
until grep -q "start b_medium_f31 " $P; do kill -0 285588 2>/dev/null || { echo "$(date "+%m-%d %H:%M:%S %Z") campaign2 FAIL campaign ended before f31" >> $P; exit 1; }; sleep 5; done
touch ~/s4/stop
while kill -0 285588 2>/dev/null; do sleep 5; done
grep -q "end b_medium_f31 rc=0" $P || { echo "$(date "+%m-%d %H:%M:%S %Z") campaign2 FAIL no end of b_medium_f31" >> $P; exit 1; }
rm -f ~/s4/stop
for r in 2 3; do
  PROBE_TARGET=1 sh $S/run.sh a_medium_fd$r 9a0e9e78
  tail -n 30 $P | grep -q "end a_medium_fd$r rc=0" || { echo "$(date "+%m-%d %H:%M:%S %Z") campaign2 FAIL at a_medium_fd$r" >> $P; exit 1; }
  FIRST=$r A_RUNS=0 STEPS="$B" sh $S/final.sh $r
  tail -n 5 $P | grep -q "final done" || exit 1
done
[ ! -e ~/s4/stop ] || exit 0
PROBE_TARGET=1 sh $S/run.sh a_medium_fdp1 9a0e9e78
echo "$(date "+%m-%d %H:%M:%S %Z") campaign2 done" >> $P
