"""Per-20 s window share of each chain thread's wall time: runnable CPU, own store/target IO, waiting on another
thread, idle (empty queue / idle partition). usage: python3 win.py PROBE_DIR (has win/<s>/wall-*.collapsed)"""
import collections, os, re, sys
sys.argv, D = [sys.argv[0], "/dev/null"], sys.argv[1]
src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "threads.py")).read().split("T = collections")[0]
ns = {}; exec(src.replace('D = sys.argv[1]', 'D = None').replace("pat = re.compile(sys.argv[2]) if len(sys.argv) > 2 else None", "pat = None"), ns)
leaf_kind = ns["leaf_kind"]
CLS = {"cpu": "cpu", "mongo-socket-read": "io", "mongo-socket-write": "io", "hz-future-park": "wait-other",
       "cf-get": "wait-other", "queue-put": "blocked-full", "lock": "lock", "queue-take": "idle", "hz-partition-idle": "idle",
       "sleep": "idle", "park": "idle", "other": "other"}
def role(name, stack):
    if name == "tapstate-cdc-mongodb": return "S1"
    if name == "MongodbV4StreamReader-Consumer": return "S3"
    if ".partition-operation.thread-" in name: return "S4:" + name.rsplit("-", 1)[1]
    if ".jet.blocking.thread-" in name and re.search(r"SrsRing|SrsSource|MongoSrsConsumerStore|readBatch", stack): return "S5"
    if name.startswith("tapstate-sink-write-"): return "S8"
    return None
wins = sorted(int(w) for w in os.listdir(f"{D}/win"))
rows = []
for w in wins:
    agg = collections.defaultdict(collections.Counter); thr = collections.defaultdict(set)
    for st, fn in (("run", "wall-runnable.collapsed"), ("sleep", "wall-sleeping.collapsed")):
        p = f"{D}/win/{w}/{fn}"
        if not os.path.exists(p): continue
        for line in open(p):
            m = re.match(r"\[(.*?) tid=(\d+)\];(.*) (\d+)$", line.rstrip("\n"))
            if not m: continue
            name, tid, stack, n = m.group(1), m.group(2), m.group(3), int(m.group(4))
            r = role(name, stack)
            if not r: continue
            agg[r][CLS["cpu" if st == "run" else leaf_kind(stack.split(";"))]] += n; thr[r].add(tid)
    rows.append((w, agg, thr))
keys = ["cpu", "io", "wait-other", "blocked-full", "lock", "idle", "other"]
roles = sorted({r for _, a, _ in rows for r in a if not r.startswith("S4") or sum(a[r][k] for k in ("cpu", "io")) > 0})
for r in roles:
    print(f"\n{r}  (% of thread wall time per window; threads per window)")
    print("win  " + " ".join(f"{k:>12}" for k in keys))
    for w, a, thr in rows:
        c = a.get(r); tot = sum(c.values()) if c else 0
        if not tot: continue
        print(f"{w:4d} " + " ".join(f"{100 * c[k] / tot:12.1f}" for k in keys) + f"   n={len(thr[r])}")
