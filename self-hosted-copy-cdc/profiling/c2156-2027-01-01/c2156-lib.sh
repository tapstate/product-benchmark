#!/bin/sh
# c2156-lib.sh: sourced by the other c2156-*.sh scripts on the Bench Host (after the harness's profiling lib.sh).
#   . ~/s4/c2156/c2156-lib.sh
# The #2156 campaign's groups, in plan order per phase, and what each image must contain: the 14 groups of plan
# section 2, A7 (the #2073 range check without insert-first, 584891490a + counting + 32-event patches, compared with
# A2), P4 (V4 profiling only, bench-2156-v4-prof-2027-01-01, which also prints the SRS_READ_AHEAD_PROBE lines), P4n
# (the same profiling image under normal condition, bench-2156-v4-prof-normal-2027-01-01 = P4 without the 32-event
# commit; run only if the reader leaves the ring under normal condition) and NA (c2156-diag.sh only: the 12-30 main
# image, bench-2156-na-diag-2027-01-01, without the counting patches). P4, P4n and NA are in no phase, so
# c2156-round.sh never runs them.
# Further groups, e.g. the overwrite comparison, are added without editing the scripts: one line
# "GROUP PHASE build condition ring dupEvery probe overwrite" in ~/s4/c2156/extra-groups.tsv; they run after the
# phase's own groups.
# group_spec GROUP prints: build condition ring dupEvery probe overwrite  (condition stress = 32 events per append +
# 2 ms to the store; normal = product default 1000 per read, no delay; dupEvery - = no duplicate patch; probe 1 = the
# image has the profiling probe classes; overwrite 1 = the image has the forced-overwrite patch, SrsForcedOverwrite).
set -e
C2156=$HOME/s4/c2156
PHASE_A="A1 A2 A3 A4 A5 A6 A7"
PHASE_B="B1 B2 B3 B4 B5 B6 B7 B8"
# phase_groups A|B: the phase's groups in run order, extra groups of that phase last.
phase_groups() {
  case $1 in A) echo "$PHASE_A" ;; B) echo "$PHASE_B" ;; *) echo "c2156: PHASE must be A or B" >&2; return 1 ;; esac
  [ ! -f "$C2156/extra-groups.tsv" ] || awk -v p="$1" '$2 == p { print $1 }' "$C2156/extra-groups.tsv"
}
group_spec() {
  case $1 in
    A1) echo "V0 stress 1024 - 0 0" ;;
    A2) echo "V1 stress 1024 - 0 0" ;;
    A3) echo "V1 stress 1024 100 0 0" ;;
    A4) echo "V2 stress 1024 - 0 0" ;;
    A5) echo "V1 stress 8192 - 0 0" ;;
    A6) echo "V1 stress 32768 - 0 0" ;;
    B1) echo "V0 normal 1024 - 0 0" ;;
    B2) echo "V1 normal 1024 - 0 0" ;;
    B3) echo "V2 normal 1024 - 0 0" ;;
    B4) echo "V3 normal 1024 - 0 0" ;;
    B5) echo "V4 normal 1024 - 0 0" ;;
    B6) echo "V2 stress 1024 - 0 0" ;;
    B7) echo "V3 stress 1024 - 0 0" ;;
    B8) echo "V4 stress 1024 - 0 0" ;;
    A7) echo "V1range stress 1024 - 0 0" ;;
    P4) echo "V4 stress 1024 - 1 0" ;;
    P4n) echo "V4 normal 1024 - 1 0" ;;
    NA) echo "na stress 1024 - 0 0" ;;
    *) x=$(awk -v g="$1" '$1 == g { print $3, $4, $5, $6, $7, $8 }' "$C2156/extra-groups.tsv" 2>/dev/null)
       [ -n "$x" ] || { echo "c2156: unknown group $1" >&2; return 1; }
       echo "$x" ;;
  esac
}
# delay_of CONDITION: the runtime -> store netem delay in ms.
delay_of() { case $1 in stress) echo 2 ;; normal) echo 0 ;; *) echo "c2156: unknown condition $1" >&2; return 1 ;; esac; }
# image_of GROUP: the image tag c2156-images.sh recorded for GROUP in ~/s4/c2156/images.tsv (group branch commit tag).
image_of() {
  t=$(awk -v g="$1" '$1 == g { print $4 }' "$C2156/images.tsv" 2>/dev/null)
  [ -n "$t" ] || { echo "c2156: no image recorded for $1, run c2156-images.sh" >&2; return 1; }
  echo "$t"
}
