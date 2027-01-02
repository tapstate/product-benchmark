// prof-off.js: store, inside the mongod container, after the run. Stops profiling and prints every profiled entry
// (admin and the cache db) as one EJSON line, with the event documents themselves (command.u, command.documents)
// replaced by their BSON size.
for (const n of ["admin"].concat(db.adminCommand({listDatabases: 1, nameOnly: true}).databases.map(x => x.name).filter(n => n.startsWith("tapstate_cache")))) {
  const d = db.getSiblingDB(n); d.setProfilingLevel(0);
  d.system.profile.find().forEach(x => {
    if (x.command && x.command.u) x.command.u = {bsonSize: bsonsize({u: x.command.u})};
    if (x.command && x.command.documents) x.command.documents = {n: x.command.documents.length, bsonSize: bsonsize({d: x.command.documents})};
    print(EJSON.stringify(x, {relaxed: true}));
  });
}
