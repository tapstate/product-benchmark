"""Per-stage breakdown of an async-profiler wall profile split by thread (jfrconv --wall -t collapsed).
usage: python3 wall_stage_samples.py DIR   (DIR has wall-runnable.collapsed and wall-sleeping.collapsed)
Unlike ../wall_stages.py it needs no summary.json, prints no per-thread busy share and keeps the consumer checkpoint's
samples in S5."""
import collections
import re
import sys

D = sys.argv[1]
JDK = ("java/", "jdk/", "sun/", "javax/")


def stage(name, stack):
    if name == "tapstate-cdc-mongodb":
        return "S1 tapstate-cdc-mongodb"
    if name.startswith("SimpleConcurrentProcessorImpl-consumer-thread-MongodbV4StreamReader-Processor"):
        return "S2 StreamReader-Processor"
    if name == "MongodbV4StreamReader-Consumer":
        return "S3 StreamReader-Consumer"
    if ".partition-operation.thread-" in name:
        return "S4 hz partition-operation"
    if ".jet.blocking.thread-" in name:
        if re.search(r"SrsSourceProcessor|SrsRingReader|MongoSrsConsumerStore", stack):
            return "S5 jet.blocking (SRS ring reader)"
        if "SinkProcessor" in stack:
            return "S7 jet.blocking (SinkProcessor)"
        return "jet.blocking (other/idle)"
    if ".jet.cooperative.thread-" in name:
        return "S6 jet.cooperative (SinkLaneRouter)" if "SinkLaneRouter" in stack else "jet.cooperative (other/idle)"
    if name.startswith("tapstate-sink-write-"):
        return "S8 tapstate-sink-write"
    for side in ("checkpoint-progress-write", "tapstate-srs-flush-", "tapstate-srs-checkpoints"):
        if name.startswith(side):
            return "side " + side.rstrip("-")
    return None


def short(f):
    return re.sub(r"_\[[a-z0-9]\]$", "", f)


def signature(frames):
    """Deepest non-JDK frame, the JDK frame it calls into, and the leaf."""
    fr = [short(f) for f in frames]
    app = None
    for i in range(len(fr) - 1, -1, -1):
        f = fr[i]
        if ("/" in f or "." in f) and not f.startswith(JDK) and "::" not in f and not f.startswith("/"):
            app = i
            break
    if app is None:
        return " <- ".join(fr[-1:-4:-1])
    parts = [fr[app]]
    if app + 1 < len(fr):
        parts.append(fr[app + 1])
    if fr[-1] not in parts:
        parts.append(fr[-1])
    return " -> ".join(p.replace("/", ".") for p in parts)


agg = collections.defaultdict(lambda: {"run": 0, "sleep": 0, "threads": set(),
                                       "sig_sleep": collections.Counter(), "sig_run": collections.Counter()})
for state in ("run", "sleep"):
    path = f"{D}/wall-{'runnable' if state == 'run' else 'sleeping'}.collapsed"
    for line in open(path):
        m = re.match(r"\[(.*?) tid=(\d+)\];(.*) (\d+)$", line.rstrip("\n"))
        if not m:
            continue
        name, tid, stack, n = m.group(1), m.group(2), m.group(3), int(m.group(4))
        s = stage(name, stack)
        if not s:
            continue
        a = agg[s]
        a[state] += n
        a["threads"].add(tid)
        a["sig_" + state][signature(stack.split(";"))] += n

for s in sorted(agg):
    a = agg[s]
    tot = a["run"] + a["sleep"]
    nt = len(a["threads"])
    print(f"\n## {s}: threads={nt} samples={tot} runnable={a['run']} ({100 * a['run'] / tot:.1f}%) "
          f"sleeping={a['sleep']} ({100 * a['sleep'] / tot:.1f}%)")
    for k in ("sig_run", "sig_sleep"):
        tk = sum(a[k].values()) or 1
        for sig, n in a[k].most_common(4):
            print(f"  {k[4:]:5} {100 * n / tot:5.1f}%  {sig[:260]}")
