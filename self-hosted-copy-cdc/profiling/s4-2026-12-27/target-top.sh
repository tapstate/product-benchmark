#!/bin/sh
# target-top.sh TAG: on the Bench Host. One read-only O(1) snapshot of the target mongod into ~/s4/target-top-TAG.json:
# serverStatus opcounters and logicalSessionRecordCache, getParameter logicalSessionRefreshMillis, the
# config.system.sessions metadata count and the top command totals (update/remove/insert/queries counts) per namespace.
#   sh target-top.sh postc
set -e
. ~/s4/shc/profiling/s4-2026-12-27/lib.sh
echo "sudo docker exec mongod mongosh --quiet --eval 'const s = db.serverStatus(); const t = db.adminCommand({top: 1}).totals; const top = {};
for (const ns of Object.keys(t)) if (ns !== \"note\") top[ns] = {update: t[ns].update.count, remove: t[ns].remove.count, insert: t[ns].insert.count, queries: t[ns].queries.count};
print(EJSON.stringify({t: Date.now(), opcounters: s.opcounters, logicalSessionRecordCache: s.logicalSessionRecordCache,
  logicalSessionRefreshMillis: db.adminCommand({getParameter: 1, logicalSessionRefreshMillis: 1}).logicalSessionRefreshMillis,
  sessions: db.getSiblingDB(\"config\").system.sessions.estimatedDocumentCount(), top: top}, {relaxed: true}));'" | on target > ~/s4/target-top-$1.json
log "target-top $1 -> ~/s4/target-top-$1.json ($(wc -c < ~/s4/target-top-$1.json) bytes)"
