#!/bin/sh
# p-rt.sh LABEL DELAY DUR: runtime node, detached. Waits for LABEL's timed replay (server start marker + SRS timeline),
# sleeps DELAY s, then a DUR s per-thread wall profile of the server JVM (async-profiler 4.6 inside the container),
# /proc per-thread CPU every 2 s, a thread dump every 10 s, and the SRS timeline line at both ends. Writes ~/o1rprof/LABEL/.
set -e
LABEL=$1 DELAY=$2 DUR=$3
AP=$HOME/ap/async-profiler-4.6-linux-x64
[ -x "$AP/bin/asprof" ] || { mkdir -p ~/ap; curl -fsSL -o ~/ap/ap.tgz https://github.com/async-profiler/async-profiler/releases/download/v4.6/async-profiler-4.6-linux-x64.tar.gz; tar xzf ~/ap/ap.tgz -C ~/ap; }
LOG=$HOME/copybench/runs/$LABEL.log
RUN=$HOME/copybench/runs/$LABEL
C=copybench-ts
D=$HOME/o1rprof/$LABEL
mkdir -p "$D"; cd "$D"
ts() { echo "$1 $(date +%s.%N)" >> times.txt; }
until grep -q '^== start the Tapstate server' "$LOG" 2>/dev/null; do sleep 1; done
ts marker
until [ -s "$RUN/srs-timeline.jsonl" ]; do sleep 1; done
ts timeline
sleep "$DELAY"
CPID=$(docker inspect -f '{{.State.Pid}}' $C)
PID=
for p in $CPID $(pgrep -P "$CPID"); do [ "$(cat /proc/$p/comm 2>/dev/null)" = java ] && PID=$p && break; done
U=$(stat -c %u:%g /proc/$PID)
ts "jvm_pid $PID uid $U clk_tck $(getconf CLK_TCK) image $(docker inspect -f '{{.Config.Image}}' $C)"
docker exec $C test -x /tmp/ap/bin/asprof || docker cp "$AP" $C:/tmp/ap
ts copied
tail -n1 "$RUN/srs-timeline.jsonl" > tl-start.json
docker exec -u "$U" $C /tmp/ap/bin/asprof start -e wall -i 20ms -t -o jfr -f /tmp/prof.jfr 1 >> asprof.out 2>&1
ts attached
END=$(( $(date +%s) + DUR ))
snap() {
  for t in /proc/$PID/task/*; do
    printf '%s\t%s\t%s\t%s\n' "$1" "${t##*/}" "$(cat $t/comm 2>/dev/null)" "$(cut -d' ' -f14,15 $t/stat 2>/dev/null)"
  done >> threads.tsv
}
( while [ "$(date +%s)" -lt "$END" ]; do snap "$(date +%s%3N)"; sleep 2; done ) &
( n=0; sleep 5; while [ "$(date +%s)" -lt "$END" ]; do n=$((n + 1)); ts "dump$n"
    docker exec -u "$U" $C /tmp/ap/bin/asprof jcmd 1 Thread.print > dump$n.txt 2>&1; sleep 10; done ) &
while [ "$(date +%s)" -lt "$END" ]; do sleep 0.5; done
docker exec -u "$U" $C /tmp/ap/bin/asprof stop 1 >> asprof.out 2>&1
ts stopped
tail -n1 "$RUN/srs-timeline.jsonl" > tl-end.json
wait
docker cp $C:/tmp/prof.jfr prof.jfr
J=$AP/bin/jfrconv
$J --wall -t -o collapsed prof.jfr wall.collapsed >> asprof.out 2>&1
$J --wall -t --state runnable -o collapsed prof.jfr wall-runnable.collapsed >> asprof.out 2>&1
$J --wall -t --state sleeping -o collapsed prof.jfr wall-sleeping.collapsed >> asprof.out 2>&1
gzip -f threads.tsv
ts done
