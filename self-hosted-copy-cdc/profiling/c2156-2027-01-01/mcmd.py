"""Per command type counts and server-side latency (system.profile millis) of a level-2 mongod profile export.
MPROF_JSONL: a first line with the profiling window, then one JSON line per system.profile entry (ns, op, cmd, ms);
lines with keysOf describe an op's fields and are skipped. usage: python3 mcmd.py MPROF_JSONL"""
import collections, json, sys
L = [json.loads(l) for l in open(sys.argv[1]) if l.startswith("{") and "keysOf" not in l]
ops = L[1:]
by = collections.defaultdict(list); cmdtot = collections.defaultdict(list)
for o in ops:
    c = o["op"] if o["op"] in ("update", "remove") else o["cmd"]
    by[(o["ns"].split(".", 1)[-1], c)].append(o["ms"] or 0); cmdtot[c].append(o["ms"] or 0)
def q(v, p): v = sorted(v); return v[min(len(v) - 1, int(len(v) * p))]
print(f"ops {len(ops)}, sum millis {sum(o['ms'] or 0 for o in ops)}")
print("by command:")
for c, v in sorted(cmdtot.items(), key=lambda x: -len(x[1])): print(f"  {c:16} n={len(v):6} mean={sum(v)/len(v):5.2f} p99={q(v,.99):3} max={max(v):4} sum={sum(v)}")
print("top collection x command:")
for k, v in sorted(by.items(), key=lambda x: -len(x[1]))[:14]: print(f"  {k[0]:24} {k[1]:14} n={len(v):6} mean={sum(v)/len(v):5.2f} p99={q(v,.99):3} max={max(v):4}")
