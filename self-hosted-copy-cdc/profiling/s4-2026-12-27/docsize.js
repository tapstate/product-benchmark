// docsize.js: field sizes of a few SRS event documents (bsonsize per top-level field, and the count and bytes of
// __tapstate_ marker fields), plus collection stats.
const d = db.getSiblingDB("tapstate_cache");
const c = d.srs_events;
print("count", c.estimatedDocumentCount(), "stats", JSON.stringify((({size, count, avgObjSize, storageSize, totalIndexSize}) => ({size, count, avgObjSize, storageSize, totalIndexSize}))(d.runCommand({collStats: "srs_events"}))));
c.find().sort({_id: -1}).limit(3).forEach(x => {
  const out = {total: bsonsize(x)};
  for (const k of Object.keys(x)) out[k] = bsonsize({v: x[k]});
  let markers = 0, markerBytes = 0;
  const walk = (o) => { if (o && typeof o === "object") for (const k of Object.keys(o)) { if (k.startsWith("__tapstate_")) { markers++; markerBytes += k.length; } walk(o[k]); } };
  walk(x);
  out.markerFields = markers; out.markerNameBytes = markerBytes;
  if (x.after) { const a = {}; for (const k of Object.keys(x.after).slice(0, 4)) a[k] = x.after[k]; out.afterSample = a; }
  print(EJSON.stringify(out, {relaxed: true}).slice(0, 1500));
});
