#!/bin/sh
# p-diag-rt.sh LABEL MAX_S [EVERY_S]: runtime node, detached. From the timer start (the server start marker of LABEL's run and
# the first SRS timeline line) until the timeline's targetUpdates first rises above its value at that point, a thread
# dump of the server JVM every EVERY_S s (default 30) (jcmd Thread.print through async-profiler 4.6 inside the container, as p-rt.sh),
# each with the timeline line it was taken at; stops after MAX_S seconds at most. Writes ~/o1rprof/LABEL/:
# dump<n>.txt, times.txt (marker, timeline, jvm_pid, dump<n> with the timeline line, then first_target_update or cap,
# then done).
#   setsid nohup sh ~/o1rprof/p-diag-rt.sh b_medium_nadiag 1200 > ~/o1rprof/diag-b_medium_nadiag.out 2>&1 < /dev/null &
set -e
LABEL=$1 MAX_S=$2 EVERY_S=${3:-30}
AP=$HOME/ap/async-profiler-4.6-linux-x64
[ -x "$AP/bin/asprof" ] || { mkdir -p ~/ap; curl -fsSL -o ~/ap/ap.tgz https://github.com/async-profiler/async-profiler/releases/download/v4.6/async-profiler-4.6-linux-x64.tar.gz; tar xzf ~/ap/ap.tgz -C ~/ap; }
LOG=$HOME/copybench/runs/$LABEL.log
TL=$HOME/copybench/runs/$LABEL/srs-timeline.jsonl
C=copybench-ts
D=$HOME/o1rprof/$LABEL
mkdir -p "$D"; cd "$D"
ts() { echo "$1 $(date +%s.%N)" >> times.txt; }
# The last complete timeline line: await-writes may be writing the next one.
line() { tail -n2 "$TL" | grep '}}$' | tail -n1; }
updates() { line | sed -n 's/.*"targetUpdates": *\([0-9]*\).*/\1/p'; }
until grep -q '^== start the Tapstate server' "$LOG" 2>/dev/null; do sleep 1; done
ts marker
until [ -s "$TL" ]; do sleep 1; done
ts timeline
END=$(( $(date +%s) + MAX_S ))
BASE=$(updates)
[ -n "$BASE" ] || { ts "FAIL no targetUpdates in $(tail -n2 "$TL")"; exit 1; }
# The container was just started at the timer start; its JVM may not be up yet.
PID=
until [ -n "$PID" ]; do
  [ "$(date +%s)" -lt "$END" ] || { ts "FAIL no java process in $C"; exit 1; }
  CPID=$(docker inspect -f '{{.State.Pid}}' $C)
  for p in $CPID $(pgrep -P "$CPID"); do [ "$(cat /proc/$p/comm 2>/dev/null)" = java ] && PID=$p && break; done
  [ -n "$PID" ] || sleep 1
done
U=$(stat -c %u:%g /proc/$PID)
ts "jvm_pid $PID uid $U base_target_updates $BASE"
docker exec $C test -x /tmp/ap/bin/asprof || docker cp "$AP" $C:/tmp/ap
n=0
while :; do
  N=$(updates)
  if [ "${N:-0}" -gt "$BASE" ]; then ts "first_target_update $(line)"; break; fi
  if [ "$(date +%s)" -ge "$END" ]; then ts "cap ${MAX_S}s reached without a target update"; break; fi
  n=$((n + 1)); ts "dump$n $(line)"
  docker exec -u "$U" $C /tmp/ap/bin/asprof jcmd 1 Thread.print > dump$n.txt 2>&1 || true
  sleep "$EVERY_S"
done
ts done
