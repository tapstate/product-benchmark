#!/bin/sh
# store-probe.sh LABEL MINUTES: store (or target) node, launched detached right after LABEL's run starts (after the
# node reset). For MINUTES, node-local and O(1) per reading:
#   ss.jsonl  every 500 ms: serverStatus opLatencies, transactions, opcounters and the WiredTiger checkpoint, log
#             (journal), transaction, cache, block-manager and connection sections, plus the per-collection `top`
#             totals of the Tapstate cache db
#   top.txt   mongod per-thread CPU every 1 s (top -H)
#   disk.txt  /proc/diskstats every 1 s
# Writes ~/probe/LABEL/.
#   setsid nohup sh store-probe.sh b_medium_l1 13 > /dev/null 2>&1 < /dev/null &
set -e
LABEL=$1 MIN=$2
D=$HOME/probe/$LABEL
mkdir -p "$D"; cd "$D"
P=$(pgrep -x mongod | head -1)
echo "mongod pid $P nproc $(nproc)" > top-pid.txt
top -H -b -d 1 -n $((MIN * 60)) -p "$P" > top.txt 2>&1 &
( end=$(( $(date +%s) + MIN * 60 )); while [ "$(date +%s)" -lt "$end" ]; do echo "t $(date +%s%3N)"; cat /proc/diskstats; sleep 1; done > disk.txt ) &
sudo docker exec mongod mongosh --quiet --eval "
const end = Date.now() + $MIN * 60000;
while (Date.now() < end) {
  const s = db.adminCommand({serverStatus: 1, repl: 0, metrics: 0, locks: 0, network: 0, tcmalloc: 0});
  const top = {};
  const tt = db.adminCommand({top: 1}).totals || {};
  for (const ns of Object.keys(tt)) if (ns.startsWith('tapstate_cache')) {
    const v = tt[ns]; top[ns.split('.').slice(1).join('.')] = {total: v.total, update: v.update, insert: v.insert, remove: v.remove, queries: v.queries, commands: v.commands};
  }
  const w = s.wiredTiger;
  print(EJSON.stringify({t: Date.now(), opLatencies: s.opLatencies, transactions: s.transactions, opcounters: s.opcounters,
    wtCheckpoint: w.checkpoint, wtLog: w.log, wtTransaction: w.transaction, wtCache: w.cache, wtBlock: w['block-manager'],
    wtConn: w.connection, top: top}, {relaxed: true}));
  sleep(500);
}" > ss.jsonl 2> ss.err
wait
