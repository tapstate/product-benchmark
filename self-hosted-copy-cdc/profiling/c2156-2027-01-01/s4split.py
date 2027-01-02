"""S4 thread time split by ring-store entry point (storeAll vs load) and, below it, by driver operation and the
deepest io.tapstate frame. usage: python3 s4split.py DIR TID SECONDS APPENDS"""
import collections, re, sys
D, TID, SEC, N = sys.argv[1], sys.argv[2], float(sys.argv[3]), float(sys.argv[4])
top, det, tot = collections.Counter(), collections.Counter(), 0
for st, fn in (("cpu", "wall-runnable.collapsed"), ("wait", "wall-sleeping.collapsed")):
    for line in open(f"{D}/{fn}"):
        m = re.match(r"\[(.*?) tid=(\d+)\];(.*) (\d+)$", line.rstrip("\n"))
        if not m or m.group(2) != TID: continue
        s, n = m.group(3), int(m.group(4)); tot += n
        e = "storeAll" if "SrsLogRingbufferStore.storeAll" in s else ("load" if "SrsLogRingbufferStore.load" in s else ("idle" if "MPSCQueue" in s else "other"))
        io = "socket" if re.search(r"SocketStream\.read|NioSocketImpl\.read", s) else st
        op = (re.findall(r"com/mongodb/internal/operation/([A-Za-z]+Operation)", s) or ["-"])[0]
        tf = [re.sub(r"_\[[a-z0-9]\]$", "", f).split("/")[-1] for f in s.split(";") if f.startswith("io/tapstate/") and "$$Lambda" not in f and "lambda$" not in f]
        top[(e, io)] += n; det[(e, op, tf[-1] if tf else "-")] += n
ms = lambda n: n / tot * SEC * 1000 / N
print(f"tid {TID}: {SEC * 1000 / N:.1f} ms per append")
for k, n in sorted(top.items(), key=lambda x: -x[1]): print(f"  {ms(n):6.2f} ms {100 * n / tot:5.1f}%  {k}")
print("by entry, driver op, deepest io.tapstate frame:")
for k, n in det.most_common(24): print(f"  {ms(n):6.2f} ms {100 * n / tot:5.1f}%  {k}")
