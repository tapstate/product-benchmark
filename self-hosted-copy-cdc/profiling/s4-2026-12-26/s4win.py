"""S4 (busiest hz partition thread) wall time per 20 s window, split into bulk-write wait, commit wait, other store IO,
CPU and idle; plus append txns per window from the store sampler. usage: python3 s4win.py RUN_DIR"""
import collections, json, os, re, sys
R = sys.argv[1]; L = os.path.basename(R.rstrip("/")).split("---")[1]; P = f"{R}/nodes/runtime/probe/{L}"
def cls(st, fr):
    s = ";".join(fr)
    if "MPSCQueue" in s: return "idle"
    if st == "run": return "cpu"
    if "SocketStream.read" in s:
        if "CommitTransactionOperation" in s: return "commit"
        if "appendSplit$" in s and "MixedBulkWriteOperation" in s: return "bulk"
        return "io-other"
    return "wait-other"
busy = collections.Counter()
for st, fn in (("run", "wall-runnable.collapsed"), ("sleep", "wall-sleeping.collapsed")):
    for line in open(f"{P}/{fn}"):
        m = re.match(r"\[(.*?) tid=(\d+)\];(.*) (\d+)$", line.rstrip("\n"))
        if m and ".partition-operation." in m.group(1) and "MPSCQueue" not in m.group(3): busy[m.group(2)] += int(m.group(4))
tid = busy.most_common(1)[0][0]
s = json.load(open(f"{R}/{L}/summary.json")); A = s["startEpochMs"]
att = float([l.split()[-1] for l in open(f"{P}/times.txt") if l.startswith("attached")][0]) * 1000
X = [json.loads(l) for l in open(f"{R}/nodes/store/probe/{L}/ss.jsonl") if l.startswith("{")]
at = lambda t: min(X, key=lambda x: abs(x["t"] - t))
def hb(x):
    v = next((v for k, v in x["bounds"].items() if k.startswith("srs-log-bounds")), {})
    return {"localAppend": {"writes": v.get("localAppend", {}).get("writes", 0)}, "largestSequence": v.get("largestSequence", 0)}
keys = ["bulk", "commit", "io-other", "cpu", "wait-other", "idle"]
print(f"S4 tid {tid}; attach at +{(att - A) / 1000:.1f} s of the replay; ms per append txn by category")
print("win(+s)  txn/s ev/txn ms/txn | " + " ".join(f"{k:>10}" for k in keys))
for w in sorted(int(x) for x in os.listdir(f"{P}/win")):
    c = collections.Counter()
    for st, fn in (("run", "wall-runnable.collapsed"), ("sleep", "wall-sleeping.collapsed")):
        for line in open(f"{P}/win/{w}/{fn}"):
            m = re.match(r"\[(.*?) tid=(\d+)\];(.*) (\d+)$", line.rstrip("\n"))
            if m and m.group(2) == tid: c[cls(st, m.group(3).split(";"))] += int(m.group(4))
    tot = sum(c.values())
    if not tot: continue
    a, b = at(att + w * 1000), at(att + (w + 20) * 1000); d = (b["t"] - a["t"]) / 1000
    n = hb(b)["localAppend"]["writes"] - hb(a)["localAppend"]["writes"]; e = hb(b)["largestSequence"] - hb(a)["largestSequence"]
    per = lambda k: c[k] / tot * d * 1000 / n if n else 0
    print(f"{(att - A) / 1000 + w:6.0f} {n / d:7.1f} {e / max(n, 1):6.0f} {d * 1000 / max(n, 1):6.1f} | " + " ".join(f"{per(k):10.1f}" for k in keys))
