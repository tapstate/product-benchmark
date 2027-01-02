"""Per-thread CPU (utime+stime from /proc, rt.sh threads.tsv.gz) per window, threads named via the wall profile tids.
usage: python3 tcpu.py PROBE_DIR [WINDOW_S] [TOP_N]"""
import collections, gzip, re, sys
D = sys.argv[1]; W = float(sys.argv[2]) if len(sys.argv) > 2 else 20; N = int(sys.argv[3]) if len(sys.argv) > 3 else 12
names = {}
for fn in ("wall-sleeping.collapsed", "wall-runnable.collapsed", "cpu.collapsed"):
    try:
        for line in open(f"{D}/{fn}"):
            m = re.match(r"\[(.*?) tid=(\d+)\];", line)
            if m: names[m.group(2)] = m.group(1)
    except FileNotFoundError: pass
snaps = collections.defaultdict(dict)
for line in gzip.open(f"{D}/threads.tsv.gz", "rt"):
    p = line.rstrip("\n").split("\t")
    if len(p) < 4 or not p[3].strip(): continue
    u, s = p[3].split()
    snaps[int(p[0])][p[1]] = (int(u) + int(s), p[2])
ts = sorted(snaps); t0 = ts[0]
tot = collections.Counter()
for a, b in zip(ts, ts[1:]):
    for tid, (v, c) in snaps[b].items():
        if tid in snaps[a]: tot[tid] += v - snaps[a][tid][0]
dur = (ts[-1] - t0) / 1000
print(f"{len(ts)} snapshots over {dur:.0f} s; whole JVM {sum(tot.values()) / 100 / dur:.2f} cores")
top = [t for t, _ in tot.most_common(N)]
for t in top: print(f"  {100 * tot[t] / 100 / dur:5.1f}% of a core  tid={t} {names.get(t, snaps[ts[-1]].get(t, (0, '?'))[1])}")
print("\nper window (% of one core):  win " + " ".join(f"{t:>6}" for t in top))
w0 = t0
while w0 < ts[-1]:
    inw = [t for t in ts if w0 <= t <= w0 + W * 1000]
    if len(inw) > 1:
        a, b = snaps[inw[0]], snaps[inw[-1]]; d = (inw[-1] - inw[0]) / 1000
        print(f"{(w0 - t0) / 1000:33.0f} " + " ".join(f"{(b[t][0] - a[t][0]) / d if t in a and t in b else 0:6.0f}" for t in top))
    w0 += W * 1000
