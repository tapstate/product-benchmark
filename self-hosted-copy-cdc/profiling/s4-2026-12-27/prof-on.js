// prof-on.js: store, inside the mongod container (`mongosh --quiet prof-on.js`), right after the run starts.
// Once Tapstate's cache db exists, profiles: every 100th SRS event upsert (seq divisible by 100) and every SRS event
// insert, every srs_log_bounds operation, every srs_events delete (trim) and every operation with a write conflict;
// in admin, every commitTransaction. Each entry carries micros, cpuNanos, planningTimeMicros, keysExamined,
// docsExamined, nMatched / nModified / nUpserted, keysInserted, writeConflicts, planSummary and storage.
let names = [];
for (let i = 0; i < 900 && names.length === 0; i++) {
  names = db.adminCommand({listDatabases: 1, nameOnly: true}).databases.map(x => x.name).filter(n => n.startsWith("tapstate_cache"));
  if (names.length === 0) sleep(1000);
}
for (const n of names) {
  const d = db.getSiblingDB(n);
  d.setProfilingLevel(0); d.system.profile.drop();
  d.createCollection("system.profile", {capped: true, size: 512 * 1024 * 1024});
  const ev = n + ".srs_events";
  // PROFILE_ALL (set by run.sh as a first line) records every operation of the cache db instead: each statement of an
  // append transaction then has its own entry (the existence query, the event insert, bounds, daily, capabilities).
  const f = (typeof PROFILE_ALL !== "undefined" && PROFILE_ALL) ? {ns: {$exists: true}} : {$or: [
    {ns: ev, op: "update", "command.q._id.seq": {$mod: [100, 0]}},
    {ns: ev, op: "insert"},
    {ns: ev, op: "remove"},
    {ns: n + ".srs_log_bounds"},
    {writeConflicts: {$gt: 0}}]};
  print(EJSON.stringify({t: Date.now(), db: n, set: d.setProfilingLevel(1, {filter: f}), now: d.getProfilingStatus()}));
}
const a = db.getSiblingDB("admin");
a.setProfilingLevel(0); a.system.profile.drop(); a.createCollection("system.profile", {capped: true, size: 64 * 1024 * 1024});
print(EJSON.stringify({t: Date.now(), db: "admin", set: a.setProfilingLevel(1, {filter: {"command.commitTransaction": {$exists: true}}})}));
if (names.length === 0) print("NO CACHE DB");
