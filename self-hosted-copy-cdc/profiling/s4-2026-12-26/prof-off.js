// Store: stop profiling and print every profiled entry (admin and the cache db), one EJSON line each.
for (const n of ["admin"].concat(db.adminCommand({listDatabases: 1, nameOnly: true}).databases.map(x => x.name).filter(n => n.startsWith("tapstate_cache")))) {
  const d = db.getSiblingDB(n); d.setProfilingLevel(0);
  d.system.profile.find().forEach(x => print(EJSON.stringify(x, {relaxed: true})));
}
