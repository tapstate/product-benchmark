#!/bin/sh
# Lease 3, second step: after l3-na.sh has finished, a control rerun of the na diagnostic with the installed default
# JVM options (no DEBUG logger), a thread dump every 5 s. Only the stretch up to the first target update matters, so
# 60 s after it (or the dumper's cap) the run is stopped, and the server's full output, the store mongod log and the
# dumps are taken by hand, as c2156-diag.sh would have after a complete run.
# Usage (Bench Host): setsid nohup sh ~/s4/c2156/l3-na3.sh > ~/s4/c2156/l3-na3.out 2>&1 < /dev/null &
set -e
. ~/s4/shc/profiling/s4-2026-12-27/lib.sh
. ~/s4/c2156/c2156-lib.sh
H=64d5e6ffc9eb3eeeddea332c61d5ccde1db639eb
L=b_medium_nadiag3 OUT=$C2156/diag/b_medium_nadiag3
until grep -q "l3 done\|l3 FAIL" "$P"; do sleep 20; done
log "l3 na diagnostic 3 (control, default JVM options, stopped 60 s after the first target update)"
SUFFIX=3 DUMP_EVERY_S=5 HARNESS=$H setsid sh ~/s4/c2156/c2156-diag.sh > ~/s4/c2156/diag3.out 2>&1 < /dev/null &
DIAG=$!
i=0
until [ "$(echo "grep -cE '^(first_target_update|cap) ' ~/o1rprof/$L/times.txt 2>/dev/null || true" | on runtime)" = 1 ]; do
  i=$((i + 1)); [ "$i" -le 360 ] || { log "l3 FAIL $L: no first target update or cap in 60 min"; break; }; sleep 10
done
sleep 60
kill -- -"$DIAG" 2>/dev/null || true
mkdir -p "$OUT"
echo "docker logs copybench-ts 2>&1 | gzip | base64" | on runtime | base64 -d > "$OUT/server.log.gz"
echo "cd ~/o1rprof && tar cz $L | base64" | on runtime | base64 -d | tar xz -C "$OUT"
echo "sudo docker logs mongod 2>&1 | gzip | base64" | on store | base64 -d > "$OUT/store-mongod.log.gz"
echo "cat ~/copybench/runs/$L/srs-timeline.jsonl | gzip | base64" | on runtime | base64 -d > "$OUT/srs-timeline.jsonl.gz"
log "l3 control stopped; $OUT: $(grep -E '^(first_target_update|cap)' "$OUT/$L/times.txt" | cut -c1-100)"
