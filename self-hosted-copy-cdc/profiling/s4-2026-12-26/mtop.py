"""mongod per-thread CPU from st.sh top.txt over the replay window. usage: python3 mtop.py RUN_DIR ROLE"""
import collections, datetime, json, os, re, statistics, sys
R, role = sys.argv[1], sys.argv[2]
L = os.path.basename(R.rstrip("/")).split("---")[1]
s = json.load(open(f"{R}/{L}/summary.json"))
hms = lambda ms: datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).strftime("%H:%M:%S")
A, Z = hms(s["startEpochMs"]), hms(s["matchEpochMs"])
frames = []
for f in open(f"{R}/nodes/{role}/probe/{L}/top.txt").read().split("top - ")[2:]:
    t = f.split()[0]
    if not (A <= t <= Z): continue
    th = {}
    for l in f.splitlines():
        m = re.match(r"\s*(\d+)\s+\S+\s+\S+\s+\S+\s+\S+\s+\S+\s+\S+\s+\S\s+([\d.]+)\s+[\d.]+\s+\S+\s+(.+)$", l)
        if m: th[m.group(1)] = (float(m.group(2)), m.group(3).strip())
    frames.append((t, th))
per = collections.defaultdict(list); name = {}
for t, th in frames:
    for tid, (v, n) in th.items(): name[tid] = n
    for tid in name: per[tid].append(th.get(tid, (0.0, ""))[0])
tot = [sum(v for v, _ in th.values()) for _, th in frames]
conn = [sum(v for v, n in th.values() if n.startswith("conn")) for _, th in frames]
print(f"{role}: {len(frames)} frames {A}-{Z} UTC; mongod total %CPU median {statistics.median(tot):.0f} p90 {sorted(tot)[int(.9 * len(tot))]:.0f}; conn threads sum median {statistics.median(conn):.0f}")
for tid in sorted(per, key=lambda k: -statistics.mean(per[k]))[:10]:
    v = per[tid]
    print(f"  {name[tid]:18} tid {tid}: mean {statistics.mean(v):5.1f}% median {statistics.median(v):5.1f}% p90 {sorted(v)[int(.9 * len(v))]:5.1f}%  frames>=90%: {sum(x >= 90 for x in v)}")
