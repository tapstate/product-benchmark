#!/bin/sh
# c2156-reload-commands.sh LABEL SECONDS: on the Bench Host, while LABEL's run is replaying on the lease in ~/s4/env.
# Profiles every operation (level 2) of the store's tapstate_cache* databases for SECONDS, then exports, one relaxed
# EJSON line each, the finds and aggregates on srs_* and cache_identity collections in that window (namespace, command
# name, lsid, txnNumber, filter, pipeline, sort, limit, projection; commits run on admin and are not profiled there), and
# afterwards every srs_model_contexts and srs_chains document. Writes ~/s4/c2156/reload/LABEL/{commands.jsonl,
# model_contexts.jsonl,chains.jsonl}; c2156_reload_txns.py groups the commands into transactions.
#   sh ~/s4/c2156/c2156-reload-commands.sh b_medium_ow3d 30
set -e
. ~/s4/shc/profiling/s4-2026-12-27/lib.sh
L=${1:?usage: c2156-reload-commands.sh LABEL SECONDS} SEC=${2:?usage: c2156-reload-commands.sh LABEL SECONDS}
OUT=~/s4/c2156/reload/$L
mkdir -p "$OUT"
js() { printf '%s\n' "$1" | base64 -w0; }
# The script goes to the store as base64, so its quotes and dollar signs reach mongosh unchanged.
run_js() { echo "echo $(js "$1") | base64 -d > /tmp/c2156-reload.js && sudo docker cp /tmp/c2156-reload.js mongod:/tmp/c2156-reload.js && sudo docker exec mongod mongosh --quiet /tmp/c2156-reload.js" | on store; }
DBS='db.adminCommand({listDatabases: 1, nameOnly: true}).databases.map(x => x.name).filter(n => n.startsWith("tapstate_cache"))'
run_js "
const names = $DBS;
if (names.length === 0) throw new Error('no tapstate_cache database');
for (const n of names) { const d = db.getSiblingDB(n); if (d.getProfilingStatus().was !== 0) throw new Error('profiling already on in ' + n);
  d.system.profile.drop(); d.createCollection('system.profile', {capped: true, size: 1024 * 1024 * 1024}); }
const t0 = new Date();
for (const n of names) db.getSiblingDB(n).setProfilingLevel(2);
sleep($SEC * 1000);
for (const n of names) db.getSiblingDB(n).setProfilingLevel(0);
const t1 = new Date();
print(EJSON.stringify({window: {from: t0, to: t1}, dbs: names}, {relaxed: true}));
for (const n of names) {
  db.getSiblingDB(n).system.profile.find({ts: {\$gte: t0, \$lte: t1}}).sort({ts: 1}).forEach(p => {
    const c = p.command || {}; const name = Object.keys(c)[0]; const coll = p.ns.split('.').slice(1).join('.');
    const read = (name === 'find' || name === 'aggregate') && (coll.startsWith('srs_') || coll.startsWith('cache_identity'));
    if (!read) return;
    print(EJSON.stringify({ts: p.ts, ns: p.ns, cmd: name, lsid: c.lsid ? c.lsid.id : null, txn: c.txnNumber === undefined ? null : c.txnNumber,
      start: c.startTransaction || false, filter: c.filter, pipeline: c.pipeline, sort: c.sort, limit: c.limit, projection: c.projection,
      nreturned: p.nreturned, ms: p.millis}, {relaxed: true}));
  });
  db.getSiblingDB(n).system.profile.drop();
}" > "$OUT/commands.jsonl"
for c in srs_model_contexts srs_chains; do
  run_js "for (const n of $DBS) db.getSiblingDB(n).getCollection('$c').find().limit(200).forEach(x => print(EJSON.stringify({db: n, doc: x}, {relaxed: true})));" > "$OUT/${c#srs_}.jsonl"
done
log "c2156 $L reload commands: $(wc -l < "$OUT/commands.jsonl") lines, $(wc -l < "$OUT/model_contexts.jsonl") contexts, $(wc -l < "$OUT/chains.jsonl") chains in $OUT"
