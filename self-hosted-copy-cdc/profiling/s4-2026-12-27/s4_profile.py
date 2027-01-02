"""s4_profile.py RUN_DIR: the store profiler entries of one run (prof-on.js / prof-off.js) over the replay.

RUN_DIR is a run.sh result dir (<env>---LABEL): reads LABEL/summary.json (startEpochMs, matchEpochMs) and
nodes/store/probe/LABEL/profile.jsonl.gz. Prints, for the replay window, per namespace and op: count, median and p90
of micros, cpuNanos and planningTimeMicros, sums of keysExamined, docsExamined, nMatched, nModified, nUpserted,
keysInserted and writeConflicts, the plan summaries and median document size; and commitTransaction micros.
    python3 -I s4_profile.py ~/copybench/results/<env>---b_medium_l1
"""
import collections, glob, gzip, json, os, statistics, sys

run = sys.argv[1]
label = os.path.basename(run.rstrip("/")).split("---")[-1]
s = json.load(open(os.path.join(run, label, "summary.json")))
t0, t1 = s["startEpochMs"], s["matchEpochMs"]


def ms(x):
    v = x["ts"]
    return v["$date"] if isinstance(v, dict) else v


def epoch(v):
    import datetime
    if isinstance(v, (int, float)):
        return v
    return datetime.datetime.fromisoformat(v.replace("Z", "+00:00")).timestamp() * 1000


groups = collections.defaultdict(list)
for line in gzip.open(glob.glob(os.path.join(run, "nodes/store/probe", label, "profile.jsonl.gz"))[0], "rt"):
    if not line.startswith("{"):
        continue
    x = json.loads(line)
    t = epoch(ms(x))
    if not t0 <= t <= t1:
        continue
    ns = x.get("ns", "").split(".", 1)[-1]
    op = x.get("op")
    if "commitTransaction" in (x.get("command") or {}):
        op = "commitTransaction"
    groups[(ns, op)].append(x)


def q(v, p):
    v = sorted(v)
    return v[min(len(v) - 1, int(p * len(v)))] if v else None


print(f"replay {t0}..{t1} ({(t1 - t0) / 1000:.1f} s)")
for (ns, op), xs in sorted(groups.items(), key=lambda kv: -len(kv[1])):
    mic = [x.get("micros", x.get("millis", 0) * 1000) for x in xs]
    cpu = [x["cpuNanos"] / 1000 for x in xs if "cpuNanos" in x]
    plan = [x["planningTimeMicros"] for x in xs if "planningTimeMicros" in x]
    sums = {k: sum(x.get(k, 0) for x in xs) for k in
            ("keysExamined", "docsExamined", "nMatched", "nModified", "nUpserted", "ninserted", "keysInserted", "writeConflicts")}
    plans = collections.Counter(x.get("planSummary") for x in xs)
    sizes = [((x.get("command") or {}).get("u") or (x.get("command") or {}).get("documents") or {}).get("bsonSize") for x in xs]
    sizes = [v for v in sizes if v]
    dirty = [x["storage"]["data"].get("txnBytesDirty") for x in xs if (x.get("storage") or {}).get("data", {}).get("txnBytesDirty")]
    wait = [sum((x.get("storage") or {}).get("timeWaitingMicros", {}).values()) for x in xs]
    print(f"\n{ns} {op}: n={len(xs)}")
    print(f"  micros p50 {q(mic, .5)} p90 {q(mic, .9)} mean {statistics.mean(mic):.1f}")
    if cpu:
        print(f"  cpuMicros p50 {q(cpu, .5):.1f} p90 {q(cpu, .9):.1f} mean {statistics.mean(cpu):.1f}")
    if plan:
        print(f"  planningMicros p50 {q(plan, .5)} p90 {q(plan, .9)} mean {statistics.mean(plan):.1f}")
    print(f"  storage wait micros mean {statistics.mean(wait):.1f}; txnBytesDirty p50 {q(dirty, .5)}")
    print(f"  sums {sums}")
    print(f"  plans {dict(plans)}" + (f"; doc bsonSize p50 {q(sizes, .5)}" if sizes else ""))
