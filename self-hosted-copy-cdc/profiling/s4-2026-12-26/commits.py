"""Store-side commit latency of the SRS append transactions vs all others, from the store profile (prof-on.js) and
the slow-op log lines. usage: python3 commits.py RUN_DIR"""
import collections, gzip, json, os, re, statistics, sys
R = sys.argv[1]; L = os.path.basename(R.rstrip("/")).split("---")[1]; P = f"{R}/nodes/store/probe/{L}"
s = json.load(open(f"{R}/{L}/summary.json")); A, Z = s["startEpochMs"], s["matchEpochMs"]
E = [json.loads(l) for l in gzip.open(f"{P}/profile.jsonl.gz", "rt") if l.startswith("{")]
ts = lambda e: e["ts"]["$date"] if isinstance(e["ts"], dict) else e["ts"]
import datetime
def ms(e):
    t = ts(e)
    return datetime.datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp() * 1000 if isinstance(t, str) else t
E = [e for e in E if A <= ms(e) <= Z]
key = lambda e: (json.dumps(e.get("command", {}).get("lsid", e.get("lsid", {})), sort_keys=True), str(e.get("command", {}).get("txnNumber", e.get("txnNumber"))))
srs = {key(e) for e in E if e.get("ns", "").endswith(".srs_log_bounds") and e.get("op") == "update"}
com = [e for e in E if "commitTransaction" in e.get("command", {})]
print(f"profile entries in replay {len(E)}; bounds updates (append txns) {len(srs)}; commits {len(com)}")
if com: print("commit entry keys:", sorted(com[0].keys()))
g = collections.defaultdict(list)
for e in com: g["srs-append" if key(e) in srs else "other"].append(e)
for k, v in g.items():
    m = [e.get("millis", 0) for e in v]
    print(f"{k}: n={len(v)} server millis median {statistics.median(m)} mean {statistics.mean(m):.1f} p90 {sorted(m)[int(.9 * len(m))]} max {max(m)}")
    for f in ("waitForWriteConcernDurationMillis", "workingMillis", "cpuNanos"):
        x = [e[f] for e in v if f in e]
        if x: print(f"   {f}: median {statistics.median(x)} mean {statistics.mean(x):.1f} p90 {sorted(x)[int(.9 * len(x))]}")
# commits per second split, and which namespaces the other transactions touched is not in the commit entry.
try:
    lines = [l for l in gzip.open(f"{P}/mongod-slow.log.gz", "rt") if "commitTransaction" in l]
    w = [int(m.group(1)) for l in lines for m in [re.search(r'"waitForWriteConcernDurationMillis":(\d+)', l)] if m]
    d = [int(m.group(1)) for l in lines for m in [re.search(r'"durationMillis":(\d+)', l)] if m]
    print(f"log lines with commitTransaction {len(lines)}; durationMillis median {statistics.median(d) if d else None}; waitForWriteConcern lines {len(w)} median {statistics.median(w) if w else None}")
except FileNotFoundError:
    pass
