"""Store-side time per cache collection (the top command, sampled by st.sh) over the capture window (replay +20 s to
the last append), per SRS append transaction. usage: python3 topns.py RUN_DIR [FROM_S] [TO_S]"""
import json, os, sys
R = sys.argv[1]; L = os.path.basename(R.rstrip("/")).split("---")[1]
s = json.load(open(f"{R}/{L}/summary.json")); A = s["startEpochMs"]
X = [json.loads(l) for l in open(f"{R}/nodes/store/probe/{L}/ss.jsonl") if l.startswith("{")]
at = lambda t: min(X, key=lambda x: abs(x["t"] - t))
f0 = float(sys.argv[2]) if len(sys.argv) > 2 else 20; f1 = float(sys.argv[3]) if len(sys.argv) > 3 else 120
a, b = at(A + f0 * 1000), at(A + f1 * 1000); d = (b["t"] - a["t"]) / 1000
hb = lambda x: next((v for k, v in x["bounds"].items() if k.startswith("srs-log-bounds")), {}).get("localAppend", {}).get("writes", 0)
n = hb(b) - hb(a)
print(f"window +{f0:.0f}..+{f1:.0f} s ({d:.1f} s), append txns {n}; store time per collection and op (ms per append txn; % of wall)")
rows = []
for ns, v in b["top"].items():
    for op in ("update", "insert", "remove", "queries", "commands"):
        if op not in v or ns not in a["top"]: continue
        dt = v[op]["time"] - a["top"][ns][op]["time"]; dc = v[op]["count"] - a["top"][ns][op]["count"]
        if dc: rows.append((dt, ns, op, dc))
for dt, ns, op, dc in sorted(rows, reverse=True)[:14]:
    print(f"  {ns:34} {op:8} count {dc:8d} ({dc / max(n, 1):7.1f}/txn) total {dt / 1e6:6.1f}s = {dt / 1e3 / max(n, 1):6.2f} ms/txn, {dt / 1e4 / d:5.1f}% of wall, {dt / max(dc, 1):7.1f} us each")
