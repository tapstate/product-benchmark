"""Capture and target progress of one run from the harness's srs-timeline.jsonl: first capture, capture complete,
5 s window rates and the periods (> 2 s) in which the target's update count did not move.
usage: python3 q_timeline.py RUN_DIR   (RUN_DIR = <env>---<label>)"""
import json, os, sys
R = sys.argv[1]; L = os.path.basename(R.rstrip("/")).split("---")[1]
s = json.load(open(f"{R}/{L}/summary.json")); A, Z = s["startEpochMs"], s["matchEpochMs"]
print("startToReady", s["startToReadyMs"], "readyToResume", s["readyToResumeMs"])
T = [json.loads(l) for l in open(f"{R}/{L}/srs-timeline.jsonl")]
T = [x for x in T if A - 2000 <= x["t"] <= Z + 500]
cap = lambda x: sum(x["rings"].values())
c0 = cap(T[0]); print("timeline n", len(T), "cap at start", c0)
first = next(x for x in T if cap(x) > c0); print("first capture at +%.1f s" % ((first["t"] - A) / 1000))
done = next((x for x in T if cap(x) - c0 >= 1000000), None)
print("capture complete at +%.1f s" % ((done["t"] - A) / 1000) if done else "capture incomplete", "target done +%.1f" % ((Z - A) / 1000))
firstt = next(x for x in T if x["targetUpdates"] > 0); print("first target update +%.1f" % ((firstt["t"] - A) / 1000))
print("win cap/s tgt/s lag")
for w in range(0, int((Z - A) / 1000) + 5, 5):
    a = min(T, key=lambda x: abs(x["t"] - (A + w * 1000))); b = min(T, key=lambda x: abs(x["t"] - (A + (w + 5) * 1000)))
    d = (b["t"] - a["t"]) / 1000 or 1
    print(f"{w:4d} {(cap(b) - cap(a)) / d:7.0f} {(b['targetUpdates'] - a['targetUpdates']) / d:7.0f} {cap(b) - c0 - b['targetUpdates']:7.0f}")
prev = None; st = None
for x in T:
    if prev and x["targetUpdates"] == prev["targetUpdates"] and x["targetUpdates"] > 0:
        st = st or prev["t"]
    else:
        if st and x["t"] - st > 2000: print("target flat %.1f..%.1f s (%.1f s)" % ((st - A) / 1000, (x["t"] - A) / 1000, (x["t"] - st) / 1000))
        st = None
    prev = x
