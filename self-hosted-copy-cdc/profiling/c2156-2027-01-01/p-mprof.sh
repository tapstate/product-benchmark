#!/bin/sh
# p-mprof.sh LABEL SECONDS: store node. Profiles every operation (level 2) of every user db for SECONDS, then restores
# each db's previous profiling level and slowms, exports one line per op to ~/o1rprof/LABEL/mprof.jsonl and drops the
# system.profile collections it created.
set -e
LABEL=$1 SEC=$2
D=$HOME/o1rprof/$LABEL
mkdir -p "$D"; cd "$D"
sudo docker exec mongod mongosh --quiet --eval "
const dbs = db.adminCommand({listDatabases: 1, nameOnly: true}).databases.map(x => x.name).filter(n => !['admin', 'local', 'config'].includes(n));
const prev = {};
for (const n of dbs) {
  const d = db.getSiblingDB(n); prev[n] = d.getProfilingStatus();
  if (prev[n].was !== 0) throw new Error('profiling already on in ' + n);
  const had = d.getCollectionNames().includes('system.profile');
  prev[n].had = had;
  if (!had) d.createCollection('system.profile', {capped: true, size: 512 * 1024 * 1024});
}
const t0 = new Date();
for (const n of dbs) db.getSiblingDB(n).setProfilingLevel(2);
sleep($SEC * 1000);
for (const n of dbs) db.getSiblingDB(n).setProfilingLevel(0, {slowms: prev[n].slowms, sampleRate: prev[n].sampleRate});
const t1 = new Date();
print(EJSON.stringify({window: {from: t0, to: t1}, dbs: dbs, prev: prev}, {relaxed: true}));
const seen = {};
for (const n of dbs) {
  db.getSiblingDB(n).system.profile.find({ts: {\$gte: t0, \$lte: t1}}).forEach(p => {
    const c = p.command || {}; const name = Object.keys(c)[0];
    if (!seen[p.op]) { seen[p.op] = 1; print(EJSON.stringify({keysOf: p.op, top: Object.keys(p), cmd: Object.keys(c)})); }
    print(EJSON.stringify({ts: p.ts, op: p.op, ns: p.ns, cmd: name, lsid: (c.lsid && c.lsid.id) || (p.lsid && p.lsid.id) || null, txn: c.txnNumber !== undefined ? c.txnNumber : (p.txnNumber !== undefined ? p.txnNumber : null),
      auto: c.autocommit, start: c.startTransaction, client: p.client, app: p.appName, ms: p.millis,
      n: p.ninserted !== undefined ? p.ninserted : (p.nMatched !== undefined ? p.nMatched : p.nreturned),
      stmts: Array.isArray(c.updates) ? c.updates.length : (Array.isArray(c.documents) ? c.documents.length : (Array.isArray(c.deletes) ? c.deletes.length : null)),
      filterKeys: c.filter ? Object.keys(c.filter) : (c.q ? Object.keys(c.q) : null)}, {relaxed: true}));
  });
  if (!prev[n].had) db.getSiblingDB(n).system.profile.drop();
}
" > mprof-$SEC-$(date +%H%M).jsonl 2> mprof-$SEC.err
wc -l mprof-*.jsonl; cat mprof-$SEC.err
