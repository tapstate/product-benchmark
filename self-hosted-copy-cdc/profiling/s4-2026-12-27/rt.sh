#!/bin/sh
# rt.sh LABEL MODE: runtime node, launched detached before LABEL's run starts. MODE wall|cpu.
# Installs async-profiler 4.6 into ~/ap if missing, copies it into the server container while the server is down for
# the prewrite, attaches after the server start marker, stops when await-writes.json (timer end) appears.
# During the profile: a /proc per-thread CPU snapshot every 2 s and (wall) a thread dump every 10 s. Writes ~/probe/LABEL/.
set -e
LABEL=$1 MODE=$2
AP=$HOME/ap/async-profiler-4.6-linux-x64
LOG=$HOME/copybench/runs/$LABEL.log
RUN=$HOME/copybench/runs/$LABEL
C=copybench-ts
D=$HOME/probe/$LABEL
mkdir -p "$D" "$HOME/ap"; cd "$D"
ts() { echo "$1 $(date +%s.%N)" >> times.txt; }
if [ ! -x "$AP/bin/asprof" ]; then
  curl -sSL -o "$HOME/ap/ap.tgz" https://github.com/async-profiler/async-profiler/releases/download/v4.6/async-profiler-4.6-linux-x64.tar.gz
  tar xzf "$HOME/ap/ap.tgz" -C "$HOME/ap"
fi
ts installed
snap() {
  for t in /proc/$PID/task/*; do
    printf '%s\t%s\t%s\t%s\n' "$1" "${t##*/}" "$(cat $t/comm 2>/dev/null)" "$(cut -d' ' -f14,15 $t/stat 2>/dev/null)"
  done >> threads.tsv
}
until grep -q '^== stop the pipeline' "$LOG" 2>/dev/null; do sleep 1; done
until [ "$(docker inspect -f '{{.State.Running}}' $C)" = false ]; do sleep 0.5; done
docker cp "$AP" $C:/tmp/ap && ts copied
until grep -q '^== start the Tapstate server' "$LOG" 2>/dev/null; do sleep 0.5; done
ts marker
PID=
until [ -n "$PID" ]; do
  CPID=$(docker inspect -f '{{.State.Pid}}' $C 2>/dev/null)
  if [ -n "$CPID" ] && [ "$CPID" != 0 ]; then
    for p in $CPID $(pgrep -P $CPID); do [ "$(cat /proc/$p/comm 2>/dev/null)" = java ] && PID=$p && break; done
  fi
  [ -n "$PID" ] || sleep 0.2
done
U=$(stat -c %u:%g /proc/$PID)
ts "jvm_pid $PID uid $U clk_tck $(getconf CLK_TCK)"
case $MODE in
  wall) EVENTS="wall" INT=20ms ;;
  cpu) EVENTS="cpu itimer" INT=10ms ;;
esac
OK=
i=0
while [ -z "$OK" ] && [ $i -lt 100 ]; do
  for e in $EVENTS; do
    if docker exec -u "$U" $C /tmp/ap/bin/asprof start -e $e -i $INT -t -o jfr -f /tmp/prof.jfr 1 >> asprof.out 2>&1; then
      OK=$e; break
    fi
  done
  [ -n "$OK" ] || { i=$((i + 1)); sleep 0.3; }
done
ts "attached event=$OK tries=$i"
[ -n "$OK" ] || exit 1
( while [ ! -e "$RUN/await-writes.json" ]; do snap "$(date +%s%3N)"; sleep 2; done ) &
if [ "$MODE" = wall ]; then
  ( n=0; sleep 5; while [ ! -e "$RUN/await-writes.json" ]; do n=$((n + 1)); ts "dump$n"
      docker exec -u "$U" $C /tmp/ap/bin/asprof jcmd 1 Thread.print > dump$n.txt 2>&1; sleep 10; done ) &
fi
until [ -e "$RUN/await-writes.json" ]; do sleep 0.5; done
docker exec -u "$U" $C /tmp/ap/bin/asprof stop 1 >> asprof.out 2>&1
ts stopped
docker cp $C:/tmp/prof.jfr prof.jfr && ts copied_jfr
wait
J=$AP/bin/jfrconv
if [ "$MODE" = wall ]; then
  $J --wall -t -o collapsed prof.jfr wall.collapsed
  $J --wall -t --state runnable -o collapsed prof.jfr wall-runnable.collapsed
  $J --wall -t --state sleeping -o collapsed prof.jfr wall-sleeping.collapsed
  $J --wall -t -o html prof.jfr wall.html
  # 20 s windows from the attach, for rates per time window (stops when a window holds no samples).
  w=0
  while [ $w -lt 600 ]; do
    mkdir -p win/$w
    $J --wall -t --state runnable --from $((w * 1000)) --to $(((w + 20) * 1000)) -o collapsed prof.jfr win/$w/wall-runnable.collapsed
    $J --wall -t --state sleeping --from $((w * 1000)) --to $(((w + 20) * 1000)) -o collapsed prof.jfr win/$w/wall-sleeping.collapsed
    [ -s win/$w/wall-sleeping.collapsed ] || break
    w=$((w + 20))
  done
else
  $J --cpu -t -o collapsed prof.jfr cpu.collapsed
  $J --cpu -t -o html prof.jfr cpu.html
fi >> asprof.out 2>&1
gzip -f threads.tsv
ts done
