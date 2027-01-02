"""Classify the S3/S4/S5 threads across jcmd Thread.print dumps. usage: python3 dumps.py DIR"""
import collections, glob, re, sys
D = sys.argv[1]
c = collections.defaultdict(collections.Counter); nd = 0
for f in sorted(glob.glob(f"{D}/dump*.txt")):
    nd += 1
    for blk in open(f).read().split("\n\n"):
        m = re.match(r'"([^"]+)"', blk.strip())
        if not m: continue
        name = m.group(1); fr = re.findall(r"\tat ([^\(]+)\(", blk)
        st = (re.search(r"java.lang.Thread.State: (\w+)", blk) or [None, "?"])[1]
        s = ";".join(fr)
        if ".partition-operation.thread-" in name:
            if "MPSCQueue.take" in s: k = "idle (queue empty)"
            else:
                e = "load" if "SrsLogRingbufferStore.load" in s else ("storeAll" if "SrsLogRingbufferStore.storeAll" in s else "other")
                tf = [x.split(".")[-2] + "." + x.split(".")[-1] for x in fr if x.startswith("io.tapstate") and "lambda" not in x]
                k = f"{e} {'mongo-socket' if 'SocketStream.read' in s else st} @{tf[0] if tf else fr[0]}"
            g = "S4 " + name.split(".")[-1]
        elif name == "MongodbV4StreamReader-Consumer":
            g = "S3"; tf = [x.split(".")[-2] + "." + x.split(".")[-1] for x in fr if x.startswith("io.tapstate")]
            k = f"{st} {'hzfuture' if 'AbstractInvocationFuture' in s else ''} @{' < '.join(tf[:2])}"
        elif ".jet.blocking.thread-" in name and "SrsRingReader" in s:
            g = "S5"; tf = [x.split(".")[-2] + "." + x.split(".")[-1] for x in fr if x.startswith("io.tapstate")]
            k = f"{st} {'hzfuture' if 'AbstractInvocationFuture' in s else ('mongo-socket' if 'SocketStream.read' in s else '')} @{' < '.join(tf[:2])}"
        else: continue
        c[g][k] += 1
print("dumps", nd)
for g in sorted(c):
    if g.startswith("S4") and set(c[g]) == {"idle (queue empty)"}: print(f"== {g}: idle in all {c[g]['idle (queue empty)']}"); continue
    print("==", g)
    for k, n in c[g].most_common(8): print(f"  {n:3}  {k[:200]}")
