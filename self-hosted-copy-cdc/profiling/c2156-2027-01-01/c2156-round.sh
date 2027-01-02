#!/bin/sh
# c2156-round.sh PHASE ROUND [GROUP...]: on the Bench Host, one round of the #2156 campaign (plan section 2) on the
# lease in ~/s4/env: every group of PHASE (A: A1-A7, B: B1-B8, then that phase's extra groups; c2156-lib.sh
# phase_groups) once, in that order, or only the GROUPs given (kept in that order), e.g. A1 and A2 in rounds 2 and 3,
# which always run to explain main's variance, or a screening-round group completed to 3 runs. Per group:
#   1. netem to the group's condition (stress +2 ms, normal 0 ms; c2156-netem.sh set, skipped when verify already
#      passes), verified again after the run;
#   2. one Medium Copy run b_medium_<group>r<ROUND> of the image c2156-images.sh recorded (harness run.sh: full reset
#      and reinstall by rig/run-on-cluster.sh, store probe for PROBE_MIN=120 minutes, source.tap.yml, source batch
#      1024, default JVM options); the reinstall's reset-runtime.json must show exactly one member, or the reset fails
#      before the timer (harness 652bea8) and this script stops;
#   3. checks (c2156_record.py): the run ended rc=0, the store probe covered the replay, the server's image revision
#      is the group's commit, members is 1, read-ahead facts are present exactly for V4, the counting patch lines are
#      present, the duplicate lines exactly for a group with a duplicate patch, and the forced-overwrite lines, with
#      overwritten records, exactly for a group with the overwrite patch;
#   4. one record ~/s4/c2156/records/<label>.json (c2156_record.py): group, image, harness, netem, timings, GC, SRS
#      store metrics and benchmark-only lines.
# Stops at the first failure, or before the next group when ~/s4/stop exists. HARNESS (required) is the full harness
# commit; ~/s4/shc/COMMIT must equal it, so every run of the campaign uses one harness commit.
#   HARNESS=<commit> setsid nohup sh ~/s4/c2156/c2156-round.sh A 1 > ~/s4/c2156/a-r1.out 2>&1 < /dev/null &
#   HARNESS=<commit> setsid nohup sh ~/s4/c2156/c2156-round.sh A 2 A1 A2 > ~/s4/c2156/a-r2.out 2>&1 < /dev/null &
#   (and A 3 A1 A2; add the other groups that screening selects)
set -eu
D=~/s4/shc/profiling/s4-2026-12-27
. "$D/lib.sh"
. ~/s4/c2156/c2156-lib.sh
PH=${1:?usage: c2156-round.sh A|B ROUND [GROUP...]}
R=${2:?usage: c2156-round.sh A|B ROUND [GROUP...]}
shift 2
: "${HARNESS:?set HARNESS to the full harness commit}"
[ "$(cat ~/s4/shc/COMMIT)" = "$HARNESS" ] || { echo "~/s4/shc is $(cat ~/s4/shc/COMMIT), not HARNESS $HARNESS" >&2; exit 1; }
grep -q 'store-probe.sh $L ${PROBE_MIN:-14}' "$D/run.sh" || { echo "run.sh has no PROBE_MIN" >&2; exit 1; }
ALL=$(phase_groups "$PH" | tr '\n' ' ')
[ -n "$(echo $ALL)" ] || { echo "PHASE must be A or B" >&2; exit 2; }
case $R in ''|*[!0-9]*) echo "ROUND must be a number" >&2; exit 2 ;; esac
RUN_GROUPS=$ALL
if [ $# -gt 0 ]; then
  for g in "$@"; do case " $ALL " in *" $g "*) ;; *) echo "$g is not a group of phase $PH" >&2; exit 2 ;; esac; done
  RUN_GROUPS=$(for g in $ALL; do case " $* " in *" $g "*) echo "$g" ;; esac; done)
fi
mkdir -p "$C2156/records"
unset TAPSTATE_JAVA_OPTS
log "c2156 phase $PH round $R start: $(echo $RUN_GROUPS) harness $HARNESS"
for G in $RUN_GROUPS; do
  [ ! -e ~/s4/stop ] || { log "c2156 stopped before $G"; exit 0; }
  SPEC=$(group_spec "$G"); set -- $SPEC; COND=$2
  DELAY=$(delay_of "$COND") IMG=$(image_of "$G")
  L=b_medium_$(echo "$G" | tr A-Z a-z)r$R
  RES=$HOME/copybench/results/$ENV---$L
  [ ! -e "$RES" ] && [ ! -e "$C2156/records/$L.json" ] || { log "c2156 FAIL $L already exists"; exit 1; }
  sh ~/s4/c2156/c2156-netem.sh verify "$DELAY" > "$C2156/$L.netem-before.json" 2>/dev/null \
    || sh ~/s4/c2156/c2156-netem.sh set "$DELAY" > "$C2156/$L.netem-before.json" \
    || { log "c2156 FAIL netem +$DELAY ms not in place before $L"; exit 1; }
  log "c2156 $L group=$G image=$IMG condition=$COND netem=$(cat "$C2156/$L.netem-before.json")"
  SOURCE_TEMPLATE=source.tap.yml SOURCE_BATCH=1024 PROBE_MIN=120 sh "$D/run.sh" "$L" "$IMG" || true  # the progress log decides
  tail -n 30 "$P" | grep -q "end $L rc=0" || { log "c2156 FAIL at $L (see $RES.out)"; exit 1; }
  sh ~/s4/c2156/c2156-netem.sh verify "$DELAY" > "$C2156/$L.netem-after.json" \
    || { log "c2156 FAIL netem +$DELAY ms no longer in place after $L"; exit 1; }
  python3 -I ~/s4/c2156/c2156_record.py "$G" "$SPEC" "$R" "$RES" "$L" "$C2156" "$HARNESS" "$ENV" > "$C2156/records/$L.json.tmp" \
    || { log "c2156 FAIL record of $L: $(tail -n 1 "$C2156/records/$L.json.tmp")"; exit 1; }
  mv "$C2156/records/$L.json.tmp" "$C2156/records/$L.json"
  log "c2156 $L recorded: $(python3 -c 'import json,sys; r=json.load(open(sys.argv[1])); print("total", r["timing"]["totalS"], "replay", r["timing"]["replayS"])' "$C2156/records/$L.json")"
done
log "c2156 phase $PH round $R done: $(echo $RUN_GROUPS)"
