"""Per-window rates from st.sh samples of one run.
usage: python3 ss_win.py RUN_DIR [WINDOW_S]   (RUN_DIR = results/<env>---<label>; reads <label>/summary.json,
nodes/store/probe/<label>/ss.jsonl, nodes/target/probe/<label>/ss.jsonl)"""
import json, os, sys

R = sys.argv[1]; W = float(sys.argv[2]) if len(sys.argv) > 2 else 10
L = os.path.basename(R.rstrip("/")).split("---")[1]
s = json.load(open(f"{R}/{L}/summary.json"))
A, Z = s["startEpochMs"], s["matchEpochMs"]
def load(role):
    return [json.loads(l) for l in open(f"{R}/nodes/{role}/probe/{L}/ss.jsonl") if l.startswith("{")]
st, tg = load("store"), load("target")
at = lambda X, t: min(X, key=lambda x: abs(x["t"] - t))
def cap(x):
    return sum(float(b.get("largestSequence", 0) or 0) for k, b in x["bounds"].items())
rd = lambda x: sum(x["read"].values())
def lat(x, k): return x["opLatencies"][k]["latency"], x["opLatencies"][k]["ops"]
def wl(x, k): return float(x["wtLog"].get(k, 0))
print(f"replay {A}..{Z} = {(Z - A) / 1000:.1f} s; bounds ids: {list(at(st, Z)['bounds'].keys())}")
print("win_s  cap/s  read/s  lag_end  tgtupd/s  st_txn_commit/s abort  st_wr_ops/s avg_ms  st_txn_cmd avg_ms  st_busy%(wr+txn+cmd)  logsync/s avg_ms  tgt_wr avg_ms busy%")
t = A
while t < Z + W * 1000:
    a, b = at(st, t), at(st, t + W * 1000); ta, tb = at(tg, t), at(tg, t + W * 1000)
    d = (b["t"] - a["t"]) / 1000 or 1
    tr = lambda k: b["transactions"][k] - a["transactions"][k]
    wlat, wops = (lat(b, "writes")[0] - lat(a, "writes")[0], lat(b, "writes")[1] - lat(a, "writes")[1])
    xlat, xops = (lat(b, "transactions")[0] - lat(a, "transactions")[0], lat(b, "transactions")[1] - lat(a, "transactions")[1])
    clat = lat(b, "commands")[0] - lat(a, "commands")[0]
    ls_n = wl(b, "log sync operations") - wl(a, "log sync operations"); ls_t = wl(b, "log sync time duration (usecs)") - wl(a, "log sync time duration (usecs)")
    tw, two = lat(tb, "writes")[0] - lat(ta, "writes")[0], lat(tb, "writes")[1] - lat(ta, "writes")[1]
    td = (tb["t"] - ta["t"]) / 1000 or 1
    print(f"{(t - A) / 1000:5.0f} {(cap(b) - cap(a)) / d:7.0f} {(rd(b) - rd(a)) / d:7.0f} {cap(b) - rd(b):8.0f} "
          f"{(tb['opcounters']['update'] - ta['opcounters']['update']) / td:8.0f} {tr('totalCommitted') / d:8.1f} {tr('totalAborted'):5d} "
          f"{wops / d:9.0f} {wlat / max(wops, 1) / 1000:6.2f} {xops / d:7.1f} {xlat / max(xops, 1) / 1000:6.2f} "
          f"{(wlat + xlat + clat) / 1e4 / d:8.0f} {ls_n / d:8.1f} {ls_t / max(ls_n, 1) / 1000:6.2f} "
          f"{two / td:7.1f} {tw / max(two, 1) / 1000:6.2f} {tw / 1e4 / td:5.0f}")
    t += W * 1000
