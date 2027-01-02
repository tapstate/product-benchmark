#!/bin/sh
# c2156-images.sh GROUP=BRANCH...: on the Bench Host, after c2156-setup.sh. For each group, resolves BRANCH on the fork
# (FORK, default https://github.com/DaladaLee/tapstate) to its head commit, builds copybench/tapstate:<first 8 hex> on
# the runtime node with the harness's build-full.sh unless an image with that revision label is already there, then
# checks inside the image what the group needs (c2156-lib.sh group_spec): PdkCapturePort.BATCH_SIZE (32 stress, 1000
# normal), HazelcastConfiguration.SRS_RING_CAPACITY, SrsLogRingbufferStore.DUPLICATE_EVERY (A3 only), the counting
# patches' classes (SrsLoadCommands, SrsSequenceGap, SrsReadDurable; all three, none for build na), the profiling probe class SrsReadAheadProbe
# (present exactly for a group with probe 1) and the forced-overwrite class SrsForcedOverwrite (present exactly for a
# group with overwrite 1). Records "group branch commit tag" in
# ~/s4/c2156/images.tsv (a group listed again replaces its line). Fails on the first group that does not check out.
#   sh ~/s4/c2156/c2156-images.sh A1=bench-2156-a1-2027-01-01 A2=bench-2156-a2-2027-01-01 ...
#   (A4 and B6 share one image: A4=bench-2156-a4-b6-2027-01-01 B6=bench-2156-a4-b6-2027-01-01;
#    A7=bench-2156-a7-2027-01-01; V4 profiling: P4=bench-2156-v4-prof-2027-01-01,
#    P4n=bench-2156-v4-prof-normal-2027-01-01 (batch=1000 probe=1);
#    the c2156-diag.sh run: NA=bench-2156-na-diag-2027-01-01)
set -e
. ~/s4/shc/profiling/s4-2026-12-27/lib.sh
. ~/s4/c2156/c2156-lib.sh
FORK=${FORK:-https://github.com/DaladaLee/tapstate}
S=~/s4/shc/profiling/s4-2026-12-27
[ $# -gt 0 ] || { echo "usage: c2156-images.sh GROUP=BRANCH..." >&2; exit 2; }
mkdir -p ~/s4/revs "$C2156"; touch "$C2156/images.tsv"
label() { echo "docker image inspect -f '{{index .Config.Labels \"org.opencontainers.image.revision\"}}' copybench/tapstate:$1 2>/dev/null || true" | on runtime; }
for x in "$@"; do
  G=${x%%=*} BR=${x#*=}
  SPEC=$(group_spec "$G"); set -- $SPEC; BUILD=$1 COND=$2 RING=$3 DUP=$4 PROBE=$5 OW=$6
  C=$(git ls-remote "$FORK" "refs/heads/$BR" | cut -f1)
  [ -n "$C" ] || { echo "FAIL $G: no branch $BR on $FORK" >&2; exit 1; }
  T=$(printf '%s' "$C" | cut -c1-8)
  if [ "$(label "$T")" = "$C" ]; then echo "$C" > ~/s4/revs/"$T"; else sh "$S/build-full.sh" "$C"; fi
  [ "$(label "$T")" = "$C" ] || { echo "FAIL $G: copybench/tapstate:$T is not built from $C" >&2; exit 1; }
  [ "$COND" = stress ] && B=32 || B=1000
  [ "$BUILD" = na ] && N=0 || N=3
  want="batch=$B ring=$RING dupEvery=$DUP counting=$N probe=$PROBE overwrite=$OW"
  got=$({ echo "T=$T"; cat <<'EOF'
docker run --rm --entrypoint cat copybench/tapstate:$T /opt/tapstate/tapstate.jar | docker run --rm -i maven:3.9-eclipse-temurin-21 sh -c '
cd /tmp && cat > t.jar
for m in adapter-pdk srs spi-store; do jar xf t.jar "$(jar tf t.jar | grep "^BOOT-INF/lib/$m-[0-9][^/]*\.jar$")"; done
jar xf t.jar BOOT-INF/classes/io/tapstate/app/HazelcastConfiguration.class
L=BOOT-INF/lib
b=$(javap -p -constants -cp $L/adapter-pdk-*.jar io.tapstate.adapters.pdk.PdkCapturePort | sed -n "s/.*BATCH_SIZE = \([0-9]*\);/\1/p")
r=$(javap -p -constants -cp BOOT-INF/classes io.tapstate.app.HazelcastConfiguration | sed -n "s/.*SRS_RING_CAPACITY = \([0-9]*\);/\1/p")
d=$(javap -p -constants -cp $L/srs-*.jar io.tapstate.runtime.srs.SrsLogRingbufferStore | sed -n "s/.*DUPLICATE_EVERY = \([0-9]*\)l;/\1/p")
n=$(( $(jar tf $L/spi-store-*.jar | grep -c "io/tapstate/spi/store/SrsLoadCommands.class") + $(jar tf $L/srs-*.jar | grep -c -E "io/tapstate/runtime/srs/Srs(SequenceGap|ReadDurable).class") ))
p=$(jar tf $L/srs-*.jar | grep -c "io/tapstate/runtime/srs/SrsReadAheadProbe.class")
o=$(jar tf $L/srs-*.jar | grep -c "io/tapstate/runtime/srs/SrsForcedOverwrite.class")
echo "batch=$b ring=$r dupEvery=${d:--} counting=$n probe=$p overwrite=$o"'
EOF
  } | on runtime)
  [ "$got" = "$want" ] || { echo "FAIL $G copybench/tapstate:$T has '$got', want '$want'" >&2; exit 1; }
  awk -v g="$G" '$1 != g' "$C2156/images.tsv" > "$C2156/images.tsv.new"
  echo "$G $BR $C $T" >> "$C2156/images.tsv.new"; mv "$C2156/images.tsv.new" "$C2156/images.tsv"
  log "c2156 image $G $BR $C OK ($got)"
  echo "$G $BR $C copybench/tapstate:$T OK $got"
done
