"""Store-side latency of the SRS append commits vs all other commits, from the mongod slow-query log lines that the
prof-on.js filter selects (every filtered op is logged). An append transaction is the srs_log_bounds update carrying
largestSequence; its commit is the next commitTransaction on the same connection within 2 s.
usage: python3 commit_join.py RUN_DIR   (RUN_DIR = <env>---<label>; reads nodes/store/probe/<label>/mongod-slow.log.gz)"""
import collections, datetime, gzip, json, os, statistics, sys
R = sys.argv[1]; L = os.path.basename(R.rstrip("/")).split("---")[1]; P = f"{R}/nodes/store/probe/{L}"
s = json.load(open(f"{R}/{L}/summary.json")); A, Z = s["startEpochMs"], s["matchEpochMs"]
ms = lambda d: datetime.datetime.fromisoformat(d.replace("Z", "+00:00")).timestamp() * 1000
heads = collections.defaultdict(list); commits = []
for l in gzip.open(P + "/mongod-slow.log.gz", "rt"):
    if '"Slow query"' not in l: continue
    x = json.loads(l); a = x["attr"]; t = ms(x["t"]["$date"])
    if not (A <= t <= Z): continue
    c = a.get("command", {})
    if a.get("ns", "").endswith("srs_log_bounds") and "largestSequence" in json.dumps(c.get("u", {})):
        heads[x["ctx"]].append(t)
    elif "commitTransaction" in c:
        commits.append((t, x["ctx"], a.get("durationMillis", 0), a.get("waitForWriteConcernDurationMillis", 0), a.get("cpuNanos", 0), json.dumps(c["lsid"]), c.get("txnNumber")))
print("head bound updates (append txns) in replay", sum(len(v) for v in heads.values()), "commits", len(commits), "on conns", len(heads))
commits.sort()
srs = set()
for ctx, ts in heads.items():
    cs = [c for c in commits if c[1] == ctx]
    j = 0
    for t in sorted(ts):
        while j < len(cs) and cs[j][0] < t: j += 1
        if j < len(cs) and cs[j][0] - t < 2000: srs.add(cs[j])
print("matched", len(srs))
def st(name, v):
    d = [c[2] for c in v]; w = [c[3] for c in v]; cpu = [c[4] / 1e6 for c in v]
    print(f"{name}: n={len(v)} durationMillis median {statistics.median(d)} mean {statistics.mean(d):.1f} p90 {sorted(d)[int(.9 * len(d))]} max {max(d)} | waitForWC median {statistics.median(w)} mean {statistics.mean(w):.1f} | cpu ms mean {statistics.mean(cpu):.2f}")
st("srs append commits", list(srs)); st("other commits", [c for c in commits if c not in srs])
for w in range(0, int((Z - A) / 1000), 20):
    v = [c for c in srs if A + w * 1000 <= c[0] < A + (w + 20) * 1000]
    if v: print(f"  +{w:3d}s n={len(v):4d} commit dur mean {statistics.mean([c[2] for c in v]):5.1f} ms  waitWC mean {statistics.mean([c[3] for c in v]):5.1f} ms  other commits/s {len([c for c in commits if A + w * 1000 <= c[0] < A + (w + 20) * 1000 and c not in srs]) / 20:.1f}")
