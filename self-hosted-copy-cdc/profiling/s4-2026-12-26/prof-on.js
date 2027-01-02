// Store: once Tapstate's cache db exists, profile only commitTransaction commands and the updates of srs_log_bounds
// (one per SRS append transaction, carrying its lsid and txnNumber). The filter also selects what is logged.
let names = [];
for (let i = 0; i < 600 && names.length === 0; i++) {
  names = db.adminCommand({listDatabases: 1, nameOnly: true}).databases.map(x => x.name).filter(n => n.startsWith("tapstate_cache"));
  if (names.length === 0) sleep(1000);
}
for (const n of names) {
  const d = db.getSiblingDB(n);
  d.setProfilingLevel(0); d.system.profile.drop();
  d.createCollection("system.profile", {capped: true, size: 256 * 1024 * 1024});
  const f = {$or: [{"command.commitTransaction": {$exists: true}}, {ns: n + ".srs_log_bounds", op: "update"}]};
  print(EJSON.stringify({t: Date.now(), db: n, set: d.setProfilingLevel(1, {filter: f}), now: d.getProfilingStatus()}));
}
// commitTransaction runs against admin: profile it there too.
const a = db.getSiblingDB("admin");
a.setProfilingLevel(0); a.system.profile.drop(); a.createCollection("system.profile", {capped: true, size: 256 * 1024 * 1024});
print(EJSON.stringify({t: Date.now(), db: "admin", set: a.setProfilingLevel(1, {filter: {"command.commitTransaction": {$exists: true}}})}));
if (names.length === 0) print("NO CACHE DB");
