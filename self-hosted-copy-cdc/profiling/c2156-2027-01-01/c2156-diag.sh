#!/bin/sh
# c2156-diag.sh: on the Bench Host, the low-priority diagnostic run of the 12-30 main image (group NA in c2156-lib.sh:
# bench-2156-na-diag-2027-01-01 = 1dc97c77, tapstate main 2d9555ec + 32 events per read, no counting patch), once,
# under stress (+2 ms), last on lease 2. It asks whether the 12-30 stall (no target update for 429 s / 755 s after the
# timer while capture ran) comes back and what the source thread is blocked on. Not a result: it writes no record, so
# c2156_table.py never sees it. One Medium run b_medium_nadiag with c2156-round.sh's run.sh settings, plus on the
# runtime p-diag-rt.sh: a thread dump of the server JVM every 30 s (DUMP_EVERY_S) from the timer start until the first target update,
# at most 20 min. Then it pulls the dumps into ~/s4/c2156/diag/<label>/ and checks that the run dir kept the server's
# full docker logs (server.log.gz, harness 64d5e6f or later) and that at least one dump is a full thread dump. Exits 1 when a
# check fails. HARNESS as for c2156-round.sh; images.tsv must have NA (c2156-images.sh NA=bench-2156-na-diag-2027-01-01).
#   HARNESS=<commit> setsid nohup sh ~/s4/c2156/c2156-diag.sh > ~/s4/c2156/diag.out 2>&1 < /dev/null &
set -eu
D=~/s4/shc/profiling/s4-2026-12-27
. "$D/lib.sh"
. ~/s4/c2156/c2156-lib.sh
: "${HARNESS:?set HARNESS to the full harness commit}"
[ "$(cat ~/s4/shc/COMMIT)" = "$HARNESS" ] || { echo "~/s4/shc is not HARNESS $HARNESS" >&2; exit 1; }
# A rerun sets SUFFIX (its own label, since run-copy.sh refuses a label already used), DUMP_EVERY_S (default 30),
# DIAG_JAVA_OPTS (the server's JAVA_TOOL_OPTIONS, e.g. the installed default plus a DEBUG logger; unset = the default)
# and STORE_LOG=1 (after the run, the store mongod's full log, gzipped, and its serverStatus write-conflict counters).
IMG=$(image_of NA) L=b_medium_nadiag${SUFFIX:-} EVERY=${DUMP_EVERY_S:-30}
RES=$HOME/copybench/results/$ENV---$L
OUT=$C2156/diag/$L
[ ! -e "$RES" ] && [ ! -e "$OUT" ] || { log "c2156 FAIL $L already exists"; exit 1; }
mkdir -p "$OUT"
sh ~/s4/c2156/c2156-netem.sh verify 2 > "$OUT/netem-before.json" 2>/dev/null \
  || sh ~/s4/c2156/c2156-netem.sh set 2 > "$OUT/netem-before.json" \
  || { log "c2156 FAIL netem +2 ms not in place before $L"; exit 1; }
{ echo "mkdir -p ~/o1rprof; cat > ~/o1rprof/p-diag-rt.sh <<'SHIPEOF'"; cat ~/s4/c2156/p-diag-rt.sh; echo SHIPEOF
  echo "rm -rf ~/o1rprof/$L; setsid nohup sh ~/o1rprof/p-diag-rt.sh $L 1200 $EVERY > ~/o1rprof/diag-$L.out 2>&1 < /dev/null &"; } | on runtime
log "c2156 $L diag armed (image $IMG)"
if [ -n "${DIAG_JAVA_OPTS:-}" ]; then export TAPSTATE_JAVA_OPTS="$DIAG_JAVA_OPTS"; else unset TAPSTATE_JAVA_OPTS; fi
SOURCE_TEMPLATE=source.tap.yml SOURCE_BATCH=1024 PROBE_MIN=120 sh "$D/run.sh" "$L" "$IMG" || true
tail -n 30 "$P" | grep -q "end $L rc=0" || log "c2156 $L did not end rc=0 (the dumps are still pulled)"
if [ "${STORE_LOG:-}" = 1 ]; then
  # The next run's reset removes the mongod container and with it this log, so it is taken right after the run.
  echo "sudo docker logs mongod 2>&1 | gzip | base64" | on store | base64 -d > "$OUT/store-mongod.log.gz"
  echo "sudo docker exec mongod mongosh --quiet --eval 'JSON.stringify({writeConflicts: db.serverStatus().metrics.operation.writeConflicts, transactions: db.serverStatus().transactions})'" \
    | on store | tail -n 1 > "$OUT/store-write-conflicts.json"
  log "c2156 $L store mongod log $(stat -c %s "$OUT/store-mongod.log.gz") B, counters $(cut -c1-120 "$OUT/store-write-conflicts.json")"
fi
sh ~/s4/c2156/c2156-netem.sh verify 2 > "$OUT/netem-after.json" || log "c2156 $L netem +2 ms no longer in place after the run"
# The dumper has stopped by now unless the run never reached the timer; then there is nothing to wait for.
echo "grep -q '^done' ~/o1rprof/$L/times.txt 2>/dev/null || pkill -f 'p-diag-rt.sh $L' || true" | on runtime
echo "cd ~/o1rprof && tar cz \$(ls -d $L diag-$L.out 2>/dev/null) | base64" | on runtime | base64 -d | tar xz -C "$OUT"
log "c2156 $L dumps pulled into $OUT: $(grep -E '^(first_target_update|cap|FAIL)' "$OUT/$L/times.txt" 2>/dev/null | cut -c1-120)"
OK=1
[ -s "$RES/$L/server.log.gz" ] || { OK=; log "c2156 FAIL $L has no server.log.gz (the harness must keep the full server logs)"; }
n=$(ls "$OUT/$L"/dump*.txt 2>/dev/null | wc -l)
full=$(grep -l 'Full thread dump' "$OUT/$L"/dump*.txt 2>/dev/null | wc -l)
# A dump taken while the JVM is still starting can fail to attach; only a run without any full dump fails here.
[ "$full" -gt 0 ] || { OK=; log "c2156 FAIL $L: none of $n dumps is a full thread dump"; }
grep -qE '^(first_target_update|cap) ' "$OUT/$L/times.txt" 2>/dev/null || { OK=; log "c2156 FAIL $L: the dumper did not reach the first target update or its cap"; }
[ -n "$OK" ] || exit 1
log "c2156 $L diag done: $full of $n thread dumps full"
