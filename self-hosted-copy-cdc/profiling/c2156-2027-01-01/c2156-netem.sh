#!/bin/sh
# c2156-netem.sh up|set|verify|down DELAY_MS: on the Bench Host, for the lease in ~/s4/env. The runtime node's packets to
# the store node get DELAY_MS of netem delay, so the runtime -> store RTT grows by DELAY_MS; source and target traffic
# is not delayed. Setup: a prio root qdisc (4 bands, priomap all 0, unmatched traffic takes band 1 undelayed), netem on
# band 4 (limit 10000) and a u32 filter on the store's private IP. Normal groups keep this setup with DELAY_MS=0
# instead of removing it: removing rebuilds fq_codel with another quantum, so every group runs on the same qdiscs.
#   sh c2156-netem.sh up 2       # once, after the lease is ready, before the first run
#   sh c2156-netem.sh set 0      # change the delay in place (tc qdisc change), then verify
#   sh c2156-netem.sh verify 2   # prints one JSON line; exits 1 unless the netem line shows DELAY_MS and the
#                                # 50-ping average RTT to the store exceeds the target's by DELAY_MS +- 0.5 ms
#   sh c2156-netem.sh down 0     # after the last run (or just bench down)
set -e
. ~/s4/shc/profiling/s4-2026-12-27/lib.sh
CMD=${1:?usage: c2156-netem.sh up|set|verify|down DELAY_MS}
DELAY_MS=${2:?usage: c2156-netem.sh up|set|verify|down DELAY_MS}
case $DELAY_MS in *[!0-9]*) echo "DELAY_MS must be whole milliseconds" >&2; exit 2 ;; esac
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
bench list --hosts --json > "$TMP/hosts.json"
eval "$(python3 - "$TMP/hosts.json" "$ENV" <<'PYEOF'
import json, sys
d = json.load(open(sys.argv[1]))
if not d.get("ok"): sys.exit("bench list failed")
lease = [l for l in d["data"]["leases"] if l["id"] == sys.argv[2]]
if not lease or lease[0]["state"] != "ready": sys.exit(f"{sys.argv[2]} is not a ready lease")
for n in lease[0]["nodes"]:
    print(f'{n["role"].upper()}_IP={n["address"]}')
PYEOF
)"
[ -n "$STORE_IP" ] && [ -n "$TARGET_IP" ] || { echo "no store/target address for $ENV" >&2; exit 1; }
# printf, not echo, for DEV_CMD: dash's echo turns the \1 of the sed replacement into the byte 001.
DEV_CMD="DEV=\$(ip -o route get $STORE_IP | sed -n 's/.* dev \([^ ]*\).*/\1/p'); [ -n \"\$DEV\" ]"
# tc prints no delay field for a 0 ms netem ("... limit 10000" ends the line), so anchor the line's end.
[ "$DELAY_MS" = 0 ] && LINE="netem 40: parent 1:4 limit 10000 *\$" || LINE="netem 40: parent 1:4 limit 10000 delay ${DELAY_MS}ms *\$"
verify() {
  { printf '%s\n' "$DEV_CMD"
    echo "sudo tc qdisc show dev \$DEV | grep -c -E '$LINE' || true"
    echo "sudo tc filter show dev \$DEV | grep -c 'flowid 1:4' || true"
    # printf, not echo: dash's echo turns \1 into the byte 001 (same as DEV_CMD).
    printf '%s\n' "for h in $STORE_IP $TARGET_IP; do ping -q -c 50 -i 0.2 \$h | sed -n 's#.* = [0-9.]*/\([0-9.]*\)/.*#\1#p'; done"; } \
    | on runtime > "$TMP/v"
  python3 - "$TMP/v" "$DELAY_MS" "$ENV" <<'PYEOF'
import json, sys, time
lines = open(sys.argv[1]).read().split()
netem, filters, store, target = int(lines[0]), int(lines[1]), float(lines[2]), float(lines[3])
delay = int(sys.argv[2])
ok = netem == 1 and filters == 1 and abs(store - target - delay) <= 0.5
print(json.dumps({"env": sys.argv[3], "atMs": int(time.time() * 1000), "delayMs": delay, "netemLines": netem,
                  "filters": filters, "storeRttMs": store, "targetRttMs": target, "ok": ok}))
sys.exit(0 if ok else 1)
PYEOF
}
case $CMD in
  up)
    { printf '%s\n' "$DEV_CMD"
      echo "if sudo tc qdisc show dev \$DEV root | grep -q prio; then echo 'prio root already set' >&2; exit 1; fi"
      echo "sudo tc qdisc add dev \$DEV root handle 1: prio bands 4 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0"
      echo "sudo tc qdisc add dev \$DEV parent 1:4 handle 40: netem delay ${DELAY_MS}ms limit 10000"
      echo "sudo tc filter add dev \$DEV parent 1: protocol ip prio 1 u32 match ip dst $STORE_IP/32 flowid 1:4"; } | on runtime
    log "c2156 netem up: runtime -> store $STORE_IP +${DELAY_MS} ms"
    verify ;;
  set)
    { printf '%s\n' "$DEV_CMD"
      echo "sudo tc qdisc change dev \$DEV parent 1:4 handle 40: netem delay ${DELAY_MS}ms limit 10000"; } | on runtime
    log "c2156 netem set: runtime -> store +${DELAY_MS} ms"
    verify ;;
  verify) verify ;;
  down)
    { printf '%s\n' "$DEV_CMD"; echo "sudo tc qdisc del dev \$DEV root"; } | on runtime
    log "c2156 netem down" ;;
  *) echo "usage: c2156-netem.sh up|set|verify|down DELAY_MS" >&2; exit 2 ;;
esac
