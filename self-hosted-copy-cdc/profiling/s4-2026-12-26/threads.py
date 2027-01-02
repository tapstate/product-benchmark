"""Per-thread wall breakdown: busy share and what each busy thread waits on.
usage: python3 threads.py DIR [THREAD_REGEX] (DIR has wall-runnable.collapsed, wall-sleeping.collapsed)
Prints, per thread with samples, runnable %, and the top (state, deepest io.tapstate frame, leaf kind) buckets."""
import collections, re, sys

D = sys.argv[1]
pat = re.compile(sys.argv[2]) if len(sys.argv) > 2 else None


def leaf_kind(fr):
    s = ";".join(fr[-12:])
    for k, r in [("mongo-socket-read", r"SocketStream\.read|SocketInputStream\.read"),
                 ("mongo-socket-write", r"SocketStream\.write"),
                 ("hz-future-park", r"AbstractInvocationFuture\.(manageParking|get|join)"),
                 ("cf-get", r"CompletableFuture\.(get|join|waitingGet|timedGet)"),
                 ("queue-put", r"ArrayBlockingQueue\.put|LinkedBlockingQueue\.put"),
                 ("queue-take", r"ArrayBlockingQueue\.(take|poll)|LinkedBlockingQueue\.(take|poll)"),
                 ("hz-partition-idle", r"MPSCQueue\.takeAll"),
                 ("lock", r"ReentrantLock|_complete_monitor_locking|monitorenter|AbstractQueuedSynchronizer\.acquire"),
                 ("sleep", r"Thread\.sleep|LockSupport\.parkNanos"),
                 ("park", r"LockSupport\.park|Parker::park|pthread_cond_wait")]:
        if re.search(k and r, s):
            return k
    return "other"


def app(fr):
    for f in reversed(fr):
        if f.startswith("io/tapstate/") or f.startswith("io/tapdata/") or f.startswith("io.tapstate") or f.startswith("io.tapdata"):
            return re.sub(r"_\[[a-z0-9]\]$", "", f).replace("/", ".").replace("io.tapstate.", "")
    return "-"


T = collections.defaultdict(lambda: {"run": 0, "sleep": 0, "b": collections.Counter()})
for st, fn in (("run", "wall-runnable.collapsed"), ("sleep", "wall-sleeping.collapsed")):
    for line in open(f"{D}/{fn}"):
        m = re.match(r"\[(.*?) tid=(\d+)\];(.*) (\d+)$", line.rstrip("\n"))
        if not m:
            continue
        name, tid, stack, n = m.group(1), m.group(2), m.group(3), int(m.group(4))
        if pat and not pat.search(name):
            continue
        fr = stack.split(";")
        t = T[(name, tid)]
        t[st] += n
        t["b"][(st, app(fr), "cpu" if st == "run" else leaf_kind(fr))] += n

for (name, tid), t in sorted(T.items(), key=lambda x: -(x[1]["run"] + x[1]["sleep"])):
    tot = t["run"] + t["sleep"]
    if tot < 50:
        continue
    print(f"\n## {name} tid={tid} samples={tot} runnable={100 * t['run'] / tot:.1f}%")
    for (st, a, k), n in t["b"].most_common(8):
        if 100 * n / tot >= 0.5:
            print(f"  {100 * n / tot:5.1f}%  {st:5} {k:18} {a[:150]}")
