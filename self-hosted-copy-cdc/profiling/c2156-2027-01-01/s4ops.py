"""S4 append thread breakdown from a per-thread wall profile (jfrconv --wall -t collapsed, runnable + sleeping).
usage: python3 s4ops.py DIR SECONDS APPENDS
Picks the busiest Hazelcast partition-operation thread, splits its samples into idle / CPU / wait kind (socket read or
write, pool wait, lock, sleep, park, other), each with its MongoDB driver operation, then by (wait kind, driver
operation, deepest io.tapstate frame), and prints ms per append (SECONDS of profile over APPENDS)."""
import collections, re, sys
D, SEC, N = sys.argv[1], float(sys.argv[2]), float(sys.argv[3])
OPS = re.compile(r"com/mongodb/internal/operation/([A-Za-z]+Operation)")
def tapframes(fr):
    return [re.sub(r"_\[[a-z0-9]\]$", "", f).replace("/", ".").replace("io.tapstate.", "") for f in fr
            if f.startswith(("io/tapstate/", "io.tapstate"))]
def leaf(s):
    for k, r in [("socket-read", r"SocketStream\.read|SocketInputStream\.read|NioSocketImpl\.read"),
                 ("socket-write", r"SocketStream\.write|NioSocketImpl\.write"),
                 ("pool-wait", r"ConcurrentPool\.get|DefaultConnectionPool.*get"),
                 ("lock", r"ReentrantLock|AbstractQueuedSynchronizer\.acquire|monitorenter|_complete_monitor"),
                 ("sleep", r"Thread\.sleep|parkNanos"), ("park", r"LockSupport\.park")]:
        if re.search(r, s): return k
    return "other"
rows = []
for st, fn in (("run", "wall-runnable.collapsed"), ("sleep", "wall-sleeping.collapsed")):
    for line in open(f"{D}/{fn}"):
        m = re.match(r"\[(.*?) tid=(\d+)\];(.*) (\d+)$", line.rstrip("\n"))
        if m and ".partition-operation." in m.group(1): rows.append((m.group(2), st, m.group(3), int(m.group(4))))
busy = collections.Counter()
for t, st, s, n in rows:
    if "MPSCQueue" not in s: busy[t] += n
tid = busy.most_common(1)[0][0]
tot = sum(n for t, st, s, n in rows if t == tid)
per = lambda n: n / tot * SEC * 1000 / N
print(f"S4 tid {tid}: {tot} samples over {SEC:.0f} s; appends {N:.0f} -> {SEC * 1000 / N:.1f} ms per append")
print("other partition threads non-idle samples:", {t: c for t, c in busy.most_common(4) if t != tid})
cat, det = collections.Counter(), collections.Counter()
for t, st, s, n in rows:
    if t != tid: continue
    fr = s.split(";")
    if "MPSCQueue" in s: k = "idle (partition queue empty)"
    else:
        ops = OPS.findall(s); op = ops[0] if ops else "-"
        tf = tapframes(fr); meth = next((f for f in tf if "Srs" in f or "Ringbuffer" in f), tf[-1] if tf else "-")
        deepest = tf[-1] if tf else "-"
        lk = "cpu" if st == "run" else leaf(";".join(fr[-15:]))
        k = f"{lk:11} op={op}"
        det[(lk, op, deepest)] += n
    cat[k] += n
print("\n== categories (ms per append, % of thread wall)")
for k, n in cat.most_common(25): print(f"  {per(n):7.2f} ms {100 * n / tot:5.1f}%  {k}")
print("\n== top (leaf, driver op, deepest io.tapstate frame)")
for (lk, op, f), n in det.most_common(30): print(f"  {per(n):7.2f} ms {100 * n / tot:5.1f}%  {lk:11} {op:32} {f[:140]}")
