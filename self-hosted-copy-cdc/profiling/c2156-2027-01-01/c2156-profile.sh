#!/bin/sh
# c2156-profile.sh GROUP: on the Bench Host, the profiling run of GROUP's image (plan section 4; not a result): V0-V2
# as A1, A2, A4 before phase A round 1, V3 and V4 as B7 and P4 before phase B round 1, all under stress on the same
# lease; conditionally P4n, V4 under normal condition, right after phase B round 1. V4 is profiled only as P4 or P4n,
# the instrumented images of bench-2156-v4-prof-2027-01-01 and bench-2156-v4-prof-normal-2027-01-01, never B5's or
# B8's timed image. One Medium run b_medium_<group>p like c2156-round.sh (netem set to the group's condition, stress
# +2 ms, normal 0 ms, and verified; same run.sh settings), plus on the runtime
# p-rt.sh: 60 s after the replay's SRS timeline appears, a 300 s async-profiler wall profile of the server JVM (with
# per-thread CPU and thread dumps), and on the store p-mprof.sh: a 30 s level-2 profile of every user db, started
# 135 s after the wall profile attached, so inside its window. Results: ~/copybench/results/<env>---<label>/ plus
# ~/s4/c2156/prof/{runtime,store}/<label>/. For P4 and P4n it then, before any later reinstall replaces the container,
# saves every SRS_ line of the server container's docker logs (rig/run-copy.sh keeps only some kinds and drops the
# rest) to prof/runtime/<label>-srs-lines.txt and summarizes the probe lines (c2156_probe_lines.py) in prof/<label>-probe.json,
# which also checks that they answer the five V4 profiling metrics. Last it checks that the wall profile, per-thread
# CPU, thread dumps and level-2 store profile were pulled (c2156_profile_files.py). Exits 1 when either check fails.
# HARNESS as for c2156-round.sh.
#   HARNESS=<commit> setsid nohup sh ~/s4/c2156/c2156-profile.sh A1 > ~/s4/c2156/prof-a1.out 2>&1 < /dev/null &
#   P4n's rerun with a window inside its replay: SUFFIX=2 PROF_DELAY_S=5 PROF_DUR_S=80 MPROF_AFTER_S=20 HARNESS=<commit> sh ~/s4/c2156/c2156-profile.sh P4n
set -eu
D=~/s4/shc/profiling/s4-2026-12-27
. "$D/lib.sh"
. ~/s4/c2156/c2156-lib.sh
G=${1:?usage: c2156-profile.sh GROUP}
: "${HARNESS:?set HARNESS to the full harness commit}"
[ "$(cat ~/s4/shc/COMMIT)" = "$HARNESS" ] || { echo "~/s4/shc is not HARNESS $HARNESS" >&2; exit 1; }
SPEC=$(group_spec "$G"); set -- $SPEC; BUILD=$1 COND=$2 PROBE=$5
[ "$BUILD" != V4 ] || [ "$PROBE" = 1 ] || { echo "V4 is profiled as P4 or P4n (the v4-prof images)" >&2; exit 2; }
DELAY=$(delay_of "$COND")
# The plan's window (wall profile 60-360 s after the replay's timeline appears, store level-2 profile for 30 s from
# 135 s after the wall profile attached) outlasts a normal-condition replay of about 95 s, so a normal group's rerun
# sets a shorter window; SUFFIX gives that rerun its own label, since run-copy.sh refuses a label already used.
PROF_DELAY_S=${PROF_DELAY_S:-60} PROF_DUR_S=${PROF_DUR_S:-300} MPROF_AFTER_S=${MPROF_AFTER_S:-135} MPROF_S=${MPROF_S:-30}
IMG=$(image_of "$G") L=b_medium_$(echo "$G" | tr A-Z a-z)p${SUFFIX:-}
ship() { echo "mkdir -p ~/o1rprof; cat > ~/o1rprof/$1 <<'SHIPEOF'"; cat ~/s4/c2156/"$1"; echo SHIPEOF; }
sh ~/s4/c2156/c2156-netem.sh verify "$DELAY" > "$C2156/$L.netem-before.json" 2>/dev/null \
  || sh ~/s4/c2156/c2156-netem.sh set "$DELAY" > "$C2156/$L.netem-before.json" \
  || { log "c2156 FAIL netem +$DELAY ms not in place before $L"; exit 1; }
{ ship p-rt.sh; echo "rm -rf ~/o1rprof/$L; setsid nohup sh ~/o1rprof/p-rt.sh $L $PROF_DELAY_S $PROF_DUR_S > ~/o1rprof/rt-$L.out 2>&1 < /dev/null &"; } | on runtime
{ ship p-mprof.sh; echo "rm -rf ~/o1rprof/$L"; } | on store
log "c2156 $L profile armed (image $IMG)"
( i=0  # gives up after 90 min, e.g. when the run failed before the replay
  until [ "$(echo "grep -c ^attached ~/o1rprof/$L/times.txt 2>/dev/null || true" | on runtime)" = 1 ]; do
    i=$((i + 1)); [ "$i" -le 1080 ] || { log "c2156 FAIL $L wall profile never attached"; exit 1; }; sleep 5; done
  sleep "$MPROF_AFTER_S"
  echo "sh ~/o1rprof/p-mprof.sh $L $MPROF_S > ~/o1rprof/mprof-$L.out 2>&1" | on store
  log "c2156 $L store level-2 profile done" ) &
MP=$!
unset TAPSTATE_JAVA_OPTS
SOURCE_TEMPLATE=source.tap.yml SOURCE_BATCH=1024 PROBE_MIN=120 sh "$D/run.sh" "$L" "$IMG" || true
tail -n 30 "$P" | grep -q "end $L rc=0" || log "c2156 FAIL profiled run $L did not end rc=0 (profiles are still pulled)"
wait "$MP" && until [ "$(echo "grep -c ^done ~/o1rprof/$L/times.txt 2>/dev/null || true" | on runtime)" = 1 ]; do sleep 5; done || true
for r in runtime store; do
  mkdir -p "$C2156/prof/$r"
  echo "cd ~/o1rprof && tar cz $L \$(ls rt-$L.out mprof-$L.out 2>/dev/null) | base64" | on "$r" | base64 -d | tar xz -C "$C2156/prof/$r"
done
log "c2156 $L profiles pulled into $C2156/prof"
OK=1
if [ "$PROBE" = 1 ]; then
  echo "docker logs copybench-ts 2>/dev/null | grep -E '^SRS_[A-Z_]+ atMs=' || true" | on runtime > "$C2156/prof/runtime/$L-srs-lines.txt"
  if python3 -I ~/s4/c2156/c2156_probe_lines.py "$HOME/copybench/results/$ENV---$L/$L/summary.json" \
      "$C2156/prof/runtime/$L-srs-lines.txt" > "$C2156/prof/$L-probe.json" 2> "$C2156/prof/$L-probe.err"; then
    log "c2156 $L probe lines saved and summarized in $C2156/prof/$L-probe.json"
  else
    OK=; log "c2156 FAIL probe lines of $L: $(tail -n 1 "$C2156/prof/$L-probe.err"), see $C2156/prof/runtime/$L-srs-lines.txt"
  fi
fi
# The profiles cannot be taken again without another run, so a missing one fails the profiling run here.
if F=$(python3 -I ~/s4/c2156/c2156_profile_files.py "$C2156/prof/runtime/$L" "$C2156/prof/store/$L" 2>&1); then
  log "c2156 $L profiles complete: $F"
else
  OK=; log "c2156 FAIL profiles of $L: $F"
fi
[ -n "$OK" ] || exit 1
