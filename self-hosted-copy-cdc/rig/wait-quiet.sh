#!/bin/sh
# wait-quiet.sh ROLE: on a database node (source, store or target), wait until its mongod and disk are quiet, so the
# timer of a run starts from the same idle state on both paths. Every second, O(1): serverStatus (WiredTiger checkpoint
# progress state and tracked dirty cache bytes), /proc/diskstats of the data disk (MB written and util over the second)
# and /proc/meminfo (Dirty + Writeback: page-cache data the kernel has yet to write back). Quiet means, for QUIET_S
# (default 5) seconds in a row: no checkpoint running, WiredTiger dirty below WT_DIRTY_MB (default 64), disk writes
# below DISK_MBPS (default 5) at util below DISK_UTIL (default 10 %), and Dirty + Writeback below OS_DIRTY_MB (default 64).
# Gives up after TIMEOUT_S (default 300) and reports quiet false. The last line is the JSON verdict with the wait and
# the readings of the last second.
#   sh wait-quiet.sh target
set -e
ROLE=$1
QUIET_S=${QUIET_S:-5} WT_DIRTY_MB=${WT_DIRTY_MB:-64} DISK_MBPS=${DISK_MBPS:-5} DISK_UTIL=${DISK_UTIL:-10}
OS_DIRTY_MB=${OS_DIRTY_MB:-64} TIMEOUT_S=${TIMEOUT_S:-300}
# The data disk: a partition's parent disk, or the device itself for a filesystem on a whole disk.
SRC=$(findmnt -no SOURCE -T /var/lib/bench-mongo)
DEV=$(lsblk -no PKNAME "$SRC" | head -n 1)
[ -n "$DEV" ] || DEV=$(lsblk -dno KNAME "$SRC")
awk -v d="$DEV" '$3 == d { f = 1 } END { exit !f }' /proc/diskstats \
  || { echo "wait-quiet.sh: no /proc/diskstats line for the data disk '$DEV' of $SRC" >&2; exit 1; }
disk() { awk -v d="$DEV" '$3 == d { print $10, $13 }' /proc/diskstats; }
osdirty() { awk '/^(Dirty|Writeback):/ { s += $2 } END { printf "%.1f", s / 1024 }' /proc/meminfo; }
wt() {
  sudo docker exec mongod mongosh --quiet --eval "const w = db.adminCommand({serverStatus: 1, repl: 0, metrics: 0,
    locks: 0, network: 0, tcmalloc: 0}).wiredTiger; print(w.checkpoint['progress state'], w.cache['tracked dirty bytes in the cache'])"
}
START=$(date +%s%3N); run=0
set -- $(disk); W0=$1 T0=$2; P0=$(date +%s%3N)
while :; do
  sleep 1
  set -- $(wt)
  [ $# -eq 2 ] || { echo "wait-quiet.sh: no WiredTiger reading from the mongod container" >&2; exit 1; }
  CKPT=$1 DIRTY=$(awk -v b="$2" 'BEGIN { printf "%.1f", b / 1048576 }')
  set -- $(disk); NOW=$(date +%s%3N)
  MBPS=$(awk -v a="$W0" -v b="$1" -v t="$((NOW - P0))" 'BEGIN { printf "%.1f", (b - a) * 512 / 1048576 / (t / 1000) }')
  UTIL=$(awk -v a="$T0" -v b="$2" -v t="$((NOW - P0))" 'BEGIN { printf "%.0f", (b - a) * 100 / t }')
  W0=$1 T0=$2 P0=$NOW; OSD=$(osdirty)
  if [ "$CKPT" = 0 ] && awk -v d="$DIRTY" -v m="$MBPS" -v u="$UTIL" -v o="$OSD" \
      'BEGIN { exit !(d < '"$WT_DIRTY_MB"' && m < '"$DISK_MBPS"' && u < '"$DISK_UTIL"' && o < '"$OS_DIRTY_MB"') }'; then
    run=$((run + 1))
  else
    run=0
  fi
  QUIET=false; [ "$run" -lt "$QUIET_S" ] || QUIET=true
  if [ "$QUIET" = true ] || [ $((NOW - START)) -ge $((TIMEOUT_S * 1000)) ]; then
    printf '{"role": "%s", "quiet": %s, "waitMs": %s, "endEpochMs": %s, "checkpointProgressState": %s, "wtDirtyMB": %s, "diskWriteMBps": %s, "diskUtilPct": %s, "osDirtyWritebackMB": %s}\n' \
      "$ROLE" "$QUIET" "$((NOW - START))" "$NOW" "$CKPT" "$DIRTY" "$MBPS" "$UTIL" "$OSD"
    exit 0
  fi
done
