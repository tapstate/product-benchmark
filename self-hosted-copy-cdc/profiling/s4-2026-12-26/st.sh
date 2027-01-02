# st.sh LABEL MINUTES: store or target node, launched detached right after LABEL's run starts (after the store reset).
# For MINUTES, node-local and O(1) per reading: serverStatus counters plus the SRS ring bounds and LABEL's SRS
# consumer read offsets and the per-collection top totals of the cache db every 500 ms (ss.jsonl; bounds and offsets only on the store), mongod per-thread CPU every 1 s (top.txt) and /proc/diskstats
# every 1 s (disk.txt). Writes ~/probe/LABEL/.
set -e
LABEL=$1 MIN=$2 PIPE=copy_$1
D=$HOME/probe/$LABEL
mkdir -p "$D"; cd "$D"
sudo docker exec mongod mongosh --quiet --eval 'print(EJSON.stringify({cmdLineOpts: db.adminCommand({getCmdLineOpts: 1}), rwConcernDefaults: db.adminCommand({getDefaultRWConcern: 1})}, {relaxed: true}))' > store-config.json
P=$(pgrep -x mongod | head -1)
echo "mongod pid $P nproc $(nproc)" > top-pid.txt
top -H -b -d 1 -n $((MIN * 60)) -p "$P" > top.txt 2>&1 &
( end=$(( $(date +%s) + MIN * 60 )); while [ "$(date +%s)" -lt "$end" ]; do echo "t $(date +%s%3N)"; cat /proc/diskstats; sleep 1; done > disk.txt ) &
sudo docker exec mongod mongosh --quiet --eval "
const end = Date.now() + $MIN * 60000;
while (Date.now() < end) {
  const s = db.adminCommand({serverStatus: 1, repl: 0, metrics: 0, locks: 0, network: 0, tcmalloc: 0});
  const bounds = {}, read = {}, top = {};
  const tt = db.adminCommand({top: 1}).totals || {};
  for (const ns of Object.keys(tt)) if (ns.startsWith('tapstate_cache')) {
    const v = tt[ns]; top[ns.split('.').slice(1).join('.')] = {total: v.total, update: v.update, insert: v.insert, remove: v.remove, queries: v.queries, commands: v.commands, writeLock: v.writeLock};
  }
  for (const x of db.adminCommand({listDatabases: 1, nameOnly: true}).databases) {
    if (!x.name.startsWith('tapstate_cache')) continue;
    const d = db.getSiblingDB(x.name);
    d.srs_log_bounds.find().forEach(b => bounds[b._id] = b);
    const ids = d.srs_consumers.find({pipelineId: '$PIPE'}, {_id: 1}).toArray().map(c => c._id);
    d.srs_consumer_offsets.find({_id: {\$in: ids}}).forEach(o => { let n = 0; o.progress.perTableSeq.forEach(t => n += Number(t.sequence)); read[o._id] = n; });
  }
  print(EJSON.stringify({t: Date.now(), opLatencies: s.opLatencies, transactions: s.transactions, opcounters: s.opcounters,
    wtLog: s.wiredTiger.log, wtTransaction: s.wiredTiger.transaction, wtCache: {bytes: s.wiredTiger.cache['bytes currently in the cache']},
    bounds: bounds, read: read, top: top}, {relaxed: true}));
  sleep(500);
}" > ss.jsonl 2> ss.err
wait
