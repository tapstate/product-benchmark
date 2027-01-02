"""Group a level-2 mongod profile export (MPROF_JSONL as in mcmd.py, with lsid, txn and filterKeys per line) into
transactions (command.lsid.id, txnNumber) and count profiled commands per transaction kind. Kinds: append (inserts
srs_events), load (finds srs_events by _id and has no workload_claims command), other. Update
and remove statements carry no lsid in the profile and are counted separately.
usage: python3 mprof.py MPROF_JSONL"""
import collections, json, sys
L = [json.loads(l) for l in open(sys.argv[1]) if l.startswith("{") and "keysOf" not in l]
win, ops = L[0]["window"], L[1:]
print("window", win["from"]["$date"], "->", win["to"]["$date"], "ops", len(ops))
tx, upd, non = collections.defaultdict(list), collections.Counter(), collections.Counter()
for o in ops:
    nsc = (o["ns"].split(".", 1)[-1], o["cmd"] if o["op"] not in ("update", "remove") else o["op"])
    if o["op"] in ("update", "remove"): upd[nsc] += 1
    elif o.get("txn") is not None and o.get("lsid"): tx[(json.dumps(o["lsid"]), o["txn"])].append(o)
    else: non[nsc] += 1
def kind(t):
    if any(o["ns"].endswith(".srs_events") and o["cmd"] == "insert" for o in t): return "append"
    # A reload (MongoSrsLogStore.load) proves no claim; checkpoint writes, consumer progress and retention trims also
    # find srs_events by _id inside their transactions, but each of them proves a workload claim.
    if any(o["ns"].endswith(".srs_events") and o["cmd"] == "find" and o.get("filterKeys") == ["_id"] for o in t) \
            and not any(o["ns"].endswith(".workload_claims") for o in t): return "load"
    return "other"
K = collections.defaultdict(list)
for t in tx.values(): K[kind(t)].append(t)
na = len(K["append"]) or 1
for k in ("append", "load", "other"):
    ts = K[k]; n = len(ts) or 1; c = collections.Counter()
    for t in ts:
        for o in t: c[(o["ns"].split(".", 1)[-1], o["cmd"])] += 1
    print(f"\n== {k}: {len(ts)} txns ({len(ts) / na:.2f} per append), {sum(len(t) for t in ts) / n:.2f} profiled cmds per txn"
          " (+ its update statements, + 1 commitTransaction on admin, not profiled)")
    for (ns, cmd), v in c.most_common(14): print(f"   {v / n:6.2f} per txn  {cmd:10} {ns}")
print(f"\n== update/remove statements (no lsid in the profile), per append ({na} appends):")
for k, v in upd.most_common(8): print(f"   {v / na:6.2f}  {k}")
print(f"\n== outside transactions, per append:")
for k, v in non.most_common(12): print(f"   {v / na:6.2f}  {k}")
