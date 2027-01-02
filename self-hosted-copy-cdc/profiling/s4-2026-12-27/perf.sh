#!/bin/sh
# perf.sh LABEL SECONDS: store node, launched detached during LABEL's replay. CPU profile of mongod with Linux perf
# (999 Hz, frame-pointer call graphs) for SECONDS, then per-thread and per-symbol reports.
# Writes ~/probe/LABEL/: perf.data, perf-threads.txt (samples per thread), perf-busy.txt (symbols of the busiest
# conn thread), perf-all.txt (symbols of all threads), perf-script.txt.gz (every stack).
#   setsid nohup sh perf.sh b_medium_l1 60 > /dev/null 2>&1 < /dev/null &
set -e
LABEL=$1 SEC=$2
D=$HOME/probe/$LABEL
mkdir -p "$D"; cd "$D"
P=$(pgrep -x mongod | head -1)
echo "perf start $(date +%s%3N) pid $P" >> perf-times.txt
sudo perf record -F 999 -g -p "$P" -o perf.data -- sleep "$SEC" > perf-record.out 2>&1
echo "perf stop $(date +%s%3N)" >> perf-times.txt
# Reports run as root: perf resolves mongod's symbols through the container's /proc/<pid>/root only then.
R="sudo perf report -f -i perf.data --stdio"
$R --no-children --sort pid -g none 2> /dev/null | grep -v '^#' | grep -v '^$' | head -40 > perf-threads.txt
T=$(awk '$2 ~ /conn/ {print $2; exit}' perf-threads.txt | cut -d: -f1)
echo "busiest conn tid $T" > perf-busy.txt
$R --no-children --tid "$T" --sort sym -g none --percent-limit 0.3 2> /dev/null | grep -v '^$' >> perf-busy.txt
$R --no-children --sort comm,sym -g none --percent-limit 0.3 2> /dev/null | grep -v '^$' > perf-all.txt
# Every sample's stack, leaf first, for perf_frames.py.
sudo perf script -f -i perf.data -F comm,tid,time,ip,sym 2> /dev/null | sed -E 's/^ +[0-9a-f]+ / /' | gzip > perf-script.txt.gz
echo "perf reports done $(date +%s%3N)" >> perf-times.txt
