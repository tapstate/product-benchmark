"""wt_timeline.py RUN_DIR [STEP_S] [ROLE]: the store's (or ROLE's: target) WiredTiger checkpoints, journal, disk and SRS
append commits over the replay, per STEP_S (default 5) seconds from the server start; for a path-A run (run.sh label
a_...) over the direct writer's timed replay, from its start.

RUN_DIR is a run.sh result dir (<env>---LABEL). Reads LABEL/summary.json, nodes/store/probe/LABEL/ss.jsonl
(store-probe.sh), disk.txt and, when present, mongod-slow.log.gz (the commitTransaction log lines, PHASE_A runs).
Columns: window start (s); checkpoints completed; checkpoint running (any reading with progress state != 0, or a
completed one); MB reconciled by checkpoints; journal MB written; journal syncs and mean sync ms; disk writes/s, MB/s,
mean ms per write and util %; mean commitTransaction ms of all commits in the window; srs_events top update ms per s.
    python3 -I wt_timeline.py ~/copybench/results/<env>---b_medium_l1 5
    python3 -I wt_timeline.py ~/copybench/results/<env>---a_medium_wa5 5 target
"""
import datetime, gzip, json, os, statistics, sys

run = sys.argv[1]
step = int(sys.argv[2]) if len(sys.argv) > 2 else 5
label = os.path.basename(run.rstrip("/")).split("---")[-1]
probe = os.path.join(run, "nodes", sys.argv[3] if len(sys.argv) > 3 else "store", "probe", label)
s = json.load(open(os.path.join(run, label, "summary.json")))
if s.get("path") == "direct":
    d = json.load(open(os.path.join(run, label, "direct.json")))
    A, Z = d["startEpochMs"], d["endEpochMs"]
else:
    A, Z = s["startEpochMs"], s["matchEpochMs"]

ss = [json.loads(l) for l in open(os.path.join(probe, "ss.jsonl")) if l.startswith("{")]
ss = [x for x in ss if A - 1000 <= x["t"] <= Z + 1000]

disk = []
for l in open(os.path.join(probe, "disk.txt")):
    p = l.split()
    if p[0] == "t":
        disk.append((int(p[1]), {}))
    elif len(p) >= 14 and p[2] == "nvme0n1":
        disk[-1][1][p[2]] = [int(x) for x in p[3:14]]
disk = [x for x in disk if A - 1000 <= x[0] <= Z + 1000 and x[1]]

commits = []
slow = os.path.join(probe, "mongod-slow.log.gz")
if os.path.exists(slow):
    for l in gzip.open(slow, "rt"):
        if '"Slow query"' not in l or "commitTransaction" not in l:
            continue
        x = json.loads(l)
        t = datetime.datetime.fromisoformat(x["t"]["$date"].replace("Z", "+00:00")).timestamp() * 1000
        if "commitTransaction" in x["attr"].get("command", {}):
            commits.append((t, x["attr"].get("durationMillis", 0)))


def g(x, *path):
    for k in path:
        x = x.get(k, {}) if isinstance(x, dict) else {}
    return x if isinstance(x, (int, float)) else 0


print("win  ckpt run MBrec | jMB syncs syncms | w/s  MBw/s ms/w util | commit_ms n | ev_upd_ms/s")
for w in range(0, int((Z - A) / 1000) + 1, step):
    a, b = A + w * 1000, A + (w + step) * 1000
    xs = [x for x in ss if a <= x["t"] < b]
    if len(xs) < 2:
        continue
    x0, x1 = xs[0], xs[-1]
    dt = (x1["t"] - x0["t"]) / 1000
    done = g(x1, "wtCheckpoint", "total succeed number of checkpoints") - g(x0, "wtCheckpoint", "total succeed number of checkpoints")
    running = done > 0 or any(g(x, "wtCheckpoint", "progress state") != 0 for x in xs)
    rec = (g(x1, "wtCheckpoint", "number of bytes reconciled") - g(x0, "wtCheckpoint", "number of bytes reconciled")) / 1e6
    jmb = (g(x1, "wtLog", "log bytes written") - g(x0, "wtLog", "log bytes written")) / 1e6
    syncs = g(x1, "wtLog", "log sync operations") - g(x0, "wtLog", "log sync operations")
    syncus = g(x1, "wtLog", "log sync time duration (usecs)") - g(x0, "wtLog", "log sync time duration (usecs)")
    ev = (g(x1, "top", "srs_events", "update", "time") - g(x0, "top", "srs_events", "update", "time")) / 1000 / max(dt, 1e-9)
    ds = [d for d in disk if a <= d[0] < b]
    if len(ds) >= 2:
        d0, d1 = ds[0][1]["nvme0n1"], ds[-1][1]["nvme0n1"]
        ddt = (ds[-1][0] - ds[0][0]) / 1000
        dw = d1[4] - d0[4]
        dstr = f"{dw / ddt:5.0f} {(d1[6] - d0[6]) * 512 / 1e6 / ddt:5.1f} {(d1[7] - d0[7]) / max(dw, 1):5.2f} {(d1[9] - d0[9]) / 10 / ddt:4.0f}"
    else:
        dstr = "  -"
    cs = [c[1] for c in commits if a <= c[0] < b]
    cstr = f"{statistics.mean(cs):6.1f} {len(cs):4d}" if cs else "     -    0"
    print(f"{w:4d} {done:3d} {'Y' if running else '.':>3} {rec:5.1f} | {jmb:4.1f} {syncs:5d} {syncus / max(syncs, 1) / 1000:6.2f} | {dstr} | {cstr} | {ev:6.1f}")
