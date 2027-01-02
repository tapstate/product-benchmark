// refcheck.js: does a nested $ref/$id/$db field validate the same under insert and under a $replaceWith/$literal upsert?
const d = db.getSiblingDB("refcheck_tmp"); d.dropDatabase();
const cases = {dbref: {$ref: "x", $id: 1}, dbrefdb: {$ref: "x", $id: 1, $db: "y"}, idonly: {$id: 5}, refonly: {$ref: "x"}, dbonly: {$db: "y"}, mixed: {$ref: "x", $id: 1, other: 2}};
let n = 0;
for (const [name, v] of Object.entries(cases)) {
  const doc = {_id: ++n, v: v};
  let ins, upd;
  try { d.c1.insertOne(doc); ins = "ok"; } catch (e) { ins = "ERR " + e.code + " " + e.message.slice(0, 80); }
  try { d.c2.updateOne({_id: n}, [{$replaceWith: {$literal: doc}}], {upsert: true}); upd = "ok"; } catch (e) { upd = "ERR " + e.code + " " + e.message.slice(0, 80); }
  print(name, "| insert:", ins, "| $replaceWith upsert:", upd, "| stored equal:", JSON.stringify(d.c1.findOne({_id: n})) === JSON.stringify(d.c2.findOne({_id: n})));
}
print("version", db.version());
d.dropDatabase();
