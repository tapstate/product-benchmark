"""For S3 (StreamReader-Consumer) and S5 (jet.blocking running SRS reader): split samples by wait (Hazelcast future,
MongoDB socket read, runnable, sleeping) and the two deepest io.tapstate frames. usage: python3 futwait.py DIR"""
import collections, re, sys
D = sys.argv[1]
c = collections.defaultdict(collections.Counter); tot = collections.Counter()
for st, fn in (("run", "wall-runnable.collapsed"), ("sleep", "wall-sleeping.collapsed")):
    for line in open(f"{D}/{fn}"):
        m = re.match(r"\[(.*?) tid=(\d+)\];(.*) (\d+)$", line.rstrip("\n"))
        if not m: continue
        name, s, n = m.group(1), m.group(3), int(m.group(4))
        if name == "MongodbV4StreamReader-Consumer": g = "S3"
        elif ".jet.blocking.thread-" in name and re.search(r"SrsSourceProcessor|SrsRingReader|MongoSrsConsumerStore", s): g = "S5"
        else: continue
        fr = [re.sub(r"_\[[a-z0-9]\]$", "", f) for f in s.split(";")]
        tf = [f.split("/")[-1] for f in fr if f.startswith("io/tapstate/") and "$$Lambda" not in f and "lambda$" not in f]
        w = "hzfuture" if "AbstractInvocationFuture" in s else ("mongo-socket" if "SocketStream.read" in s else st)
        c[g][(w, " > ".join(tf[-2:]))] += n; tot[g] += n
for g in sorted(c):
    print(f"== {g} total {tot[g]}")
    for k, n in c[g].most_common(8): print(f"  {100 * n / tot[g]:5.1f}%  {k[0]:12} {k[1][:170]}")
