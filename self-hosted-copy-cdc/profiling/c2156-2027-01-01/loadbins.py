"""Single-event reloads per append over time, from a run's bench-lines.txt (cumulative SRS_LOAD_COMMANDS loads, and
the ring tail in SRS_SEQUENCE_GAP sampled every second; appends = tail delta / 32). Bins start at the first tail move.
With FROM_MS TO_MS it instead prints the deltas of SRS_LOAD_COMMANDS and SRS_READ_DURABLE and the gap percentiles
inside that window. usage: python3 loadbins.py BENCH_LINES [BIN_S=300] | python3 loadbins.py BENCH_LINES FROM_MS TO_MS"""
import sys
def kv(l): return dict(x.split("=", 1) for x in l.split()[1:])
tails, cum = [], {}
for l in open(sys.argv[1]):
    k, d = l.split()[0], kv(l); t = int(d["atMs"])
    if k == "SRS_SEQUENCE_GAP": tails.append((t, int(d["tail"]), int(d["gap"])))
    else: cum.setdefault(k, []).append((t, {x: int(v) for x, v in d.items() if x != "atMs"}))
def at(k, t, f):
    v = 0
    for s, d in cum.get(k, []):
        if s > t: break
        v = d.get(f, 0)
    return v
if len(sys.argv) == 4:
    a, b = int(sys.argv[2]), int(sys.argv[3])
    for k, f in (("SRS_LOAD_COMMANDS", "loads"), ("SRS_LOAD_COMMANDS", "started.find"), ("SRS_LOAD_COMMANDS", "started.aggregate"),
                 ("SRS_LOAD_COMMANDS", "started.commitTransaction"), ("SRS_READ_DURABLE", "batches"), ("SRS_READ_DURABLE", "records")):
        print(f"{k} {f} {at(k, b, f) - at(k, a, f)}")
    g = sorted(x for t, _, x in tails if a <= t <= b); n = len(g)
    print(f"gap n={n} p50={g[n // 2]} p95={g[int(n * .95)]} max={g[-1]} over1024={100 * sum(x > 1024 for x in g) / n:.1f}%")
    sys.exit()
W = int(sys.argv[2]) * 1000 if len(sys.argv) > 2 else 300000
t0 = next(t for t, tl, _ in tails if tl > tails[0][1]); end = tails[-1][0]
tail = lambda t: max([tl for s, tl, _ in tails if s <= t] or [0])
b = t0
while b < end:
    e = min(b + W, end); ap = (tail(e) - tail(b)) / 32; ld = at("SRS_LOAD_COMMANDS", e, "loads") - at("SRS_LOAD_COMMANDS", b, "loads")
    print(f"+{(b - t0) / 1000:5.0f}s appends {ap:6.0f} loads {ld:5} loads/append {ld / ap if ap else 0:4.2f}")
    b = e
print("total loads", at("SRS_LOAD_COMMANDS", end, "loads"))
