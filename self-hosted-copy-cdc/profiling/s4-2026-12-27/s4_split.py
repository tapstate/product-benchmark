"""S4's time per append batch, split by what the append thread is doing, per 20 s window of a wall profile.
usage: python3 s4_split.py RUN_DIR
RUN_DIR is a run.sh result (<env>---<label>) with the runtime probe (rt.sh wall: win/<s>/wall-{runnable,sleeping}
.collapsed, times.txt) and the store probe (store-probe.sh: ss.jsonl). S4 is the busiest Hazelcast partition thread.
Batches per window = srs_events insert commands (one per append batch when every batch is inserted directly) plus
srs_log_bounds head updates as a cross-check, both from the store's `top` totals. Categories (stack, then state):
  idle      parked in the partition queue (waiting for the next batch)
  exists    the existence query of writeEvents      insert   the event bulk insert (or upsert) of writeEvents
  bounds    appendSplitBounds (tail find, head update) daily  appendDailyCount     caps  capabilities.append
  commit    commitTransaction                      session  startSession / withTransaction bookkeeping
  models    model and lease checks                 encode   BSON encoding of the batch in the driver (CPU)
  other     the rest of MongoSrsLogStore and the ring buffer around it
Each category is split into wait (blocked in a socket read) and cpu (any other sample) and printed as ms per batch."""
import collections, json, os, re, sys

R = sys.argv[1].rstrip("/")
L = os.path.basename(R).split("---")[1]
P = f"{R}/nodes/runtime/probe/{L}"
LINE = re.compile(r"\[(.*?) tid=(\d+)\];(.*) (\d+)$")
SOCK = re.compile(r"SocketStream\.read|SocketInputStream|Net\.poll|NioSocketImpl\.(read|park)|SocketDispatcher\.read")


def cat(fr):
    s = ";".join(fr)
    if "MPSCQueue" in s or "OperationQueueImpl.take" in s: return "idle"
    if "CommitTransactionOperation" in s or "commitTransaction" in s: return "commit"
    if "writeEvents" in s:
        if "FindOperation" in s or "MongoIterableImpl.first" in s or "FindIterableImpl" in s: return "exists"
        return "insert"
    if "appendSplitBounds" in s: return "bounds"
    if "appendDailyCount" in s: return "daily"
    if "MongoSrsCdcCapabilities" in s: return "caps"
    if re.search(r"MongoSrsModelStore|MongoSrsLease|checkActive|beforeAttempt|checkDomain", s): return "models"
    if re.search(r"startSession|ClientSessionImpl\.close|startTransaction|ServerSessionPool", s): return "session"
    if re.search(r"[Ee]ncode|BsonBinaryWriter|BsonWriter|Codec\.encode|toDocument", s): return "encode"
    return "other"


busy = collections.Counter()
for fn in ("wall-runnable.collapsed", "wall-sleeping.collapsed"):
    for line in open(f"{P}/{fn}"):
        m = LINE.match(line.rstrip("\n"))
        if m and ".partition-operation." in m.group(1) and "MongoSrsLogStore" in m.group(3): busy[m.group(2)] += int(m.group(4))
tid = busy.most_common(1)[0][0]
s = json.load(open(f"{R}/{L}/summary.json"))
A, M = s["startEpochMs"], s["matchEpochMs"]
att = float([l.split()[-1] for l in open(f"{P}/times.txt") if l.startswith("attached")][0]) * 1000
X = [json.loads(l) for l in open(f"{R}/nodes/store/probe/{L}/ss.jsonl") if l.startswith("{")]
at = lambda t: min(X, key=lambda x: abs(x["t"] - t))
top = lambda x, c, k: (x.get("top", {}).get(c, {}).get(k) or {}).get("count", 0)
keys = ["idle", "exists", "insert", "bounds", "daily", "caps", "commit", "session", "models", "encode", "other"]
print(f"S4 tid {tid}; profile attached at +{(att - A) / 1000:.1f} s of the replay ({(M - A) / 1000:.1f} s); ms per batch, wait/cpu")
print("win(+s) batch/s bnd/s ms/batch | " + " ".join(f"{k:>11}" for k in keys))
tot_c, tot_n, tot_ms = collections.Counter(), 0, 0.0
for w in sorted(int(x) for x in os.listdir(f"{P}/win")):
    c = collections.Counter()
    for st, fn in (("run", "wall-runnable.collapsed"), ("sleep", "wall-sleeping.collapsed")):
        for line in open(f"{P}/win/{w}/{fn}"):
            m = LINE.match(line.rstrip("\n"))
            if not m or m.group(2) != tid: continue
            fr = m.group(3).split(";")
            k = cat(fr)
            mode = "wait" if SOCK.search(";".join(fr[-15:])) else "cpu"
            c[(k, "wait" if k == "idle" else mode)] += int(m.group(4))
    tot = sum(c.values())
    if not tot: continue
    a, b = at(att + w * 1000), at(att + (w + 20) * 1000)
    d = (b["t"] - a["t"]) / 1000
    n = top(b, "srs_events", "insert") - top(a, "srs_events", "insert")
    nb = top(b, "srs_log_bounds", "update") - top(a, "srs_log_bounds", "update")
    if n <= 0: n = nb  # upsert builds: no insert commands; head and tail updates together, an overestimate
    if d <= 0 or n <= 0:
        print(f"{(att - A) / 1000 + w:6.0f}  no batches"); continue
    per = lambda k, md: c[(k, md)] / tot * d * 1000 / n
    print(f"{(att - A) / 1000 + w:6.0f} {n / d:7.1f} {nb / d:5.1f} {d * 1000 / n:8.1f} | "
          + " ".join(f"{per(k, 'wait'):5.1f}/{per(k, 'cpu'):<5.1f}" for k in keys))
    full = att + w * 1000 >= A + 20000 and att + (w + 20) * 1000 <= M
    if full:
        for k in c: tot_c[k] += c[k] / tot * d * 1000
        tot_n += n; tot_ms += d * 1000
if tot_n:
    print(f"windows fully inside the replay after its first 20 s: {tot_n} batches, {tot_ms / tot_n:.1f} ms per batch")
    for k in keys:
        wv, cv = tot_c[(k, "wait")] / tot_n, tot_c[(k, "cpu")] / tot_n
        if wv + cv >= 0.05: print(f"  {k:8} {wv + cv:6.1f} ms  (wait {wv:5.1f}, cpu {cv:5.1f})")
