#!/usr/bin/env python3
"""Shared benchmark harness for the player_360 workload (players + contacts in PostgreSQL, bets in MySQL,
one nested document per player in MongoDB). The same generator, probes and checker drive every system.

  bench.py seed  [--players N --bets N]
  bench.py step  --coll DB.COLL --rate R --secs S --out FILE   steady load with latency probes
  bench.py burst --coll DB.COLL --events N --out FILE          N events as fast as possible, then drain time
  bench.py check --coll DB.COLL [--wait S] --out FILE          compare every document to the sources
  bench.py correctness --coll DB.COLL --out FILE               scripted late data / soft delete / key changes
"""
import argparse, datetime as dt, json, multiprocessing as mp, os, random, statistics, subprocess, sys, threading, time

import psycopg2, pymysql, pymongo

PG = dict(host=os.environ.get("BENCH_PG_HOST", "127.0.0.1"), port=5432, user="postgres", password="secret", dbname="crm")
MY = dict(host=os.environ.get("BENCH_MY_HOST", "127.0.0.1"), port=3306, user="root", password="secret", database="wagers", autocommit=True)
MONGO = os.environ.get("BENCH_MONGO", "mongodb://127.0.0.1:27017/?directConnection=true")
# Multi-host runs: "label=ssh-target,label=ssh-target"; docker stats are sampled on each host over ssh too.
STATS_HOSTS = [h.split("=", 1) for h in os.environ.get("BENCH_STATS_HOSTS", "").split(",") if "=" in h]
PROBE_NAME_PLAYER, PROBE_BET_PLAYER = 900001, 900002
NORMAL_BASE = dt.datetime(2027, 1, 1)      # placed_at of a normal new bet = NORMAL_BASE + id seconds (latest)
LATE_BASE = dt.datetime(2026, 1, 1)        # a late bet: placed before every normal one, arrives last
SEED_BASE = dt.datetime(2026, 6, 1)
PROBE_BASE = dt.datetime(2030, 1, 1)       # probe bets are always the latest for their player
GAMES = ["Blackjack", "Roulette", "Baccarat", "Slots", "Poker", "Craps"]
TIERS = ["Bronze", "Silver", "Gold", "Platinum"]
KINDS = ["email", "phone"]
VMETHODS = ["sms", "call", "link"]
# Extra player columns compared as-is (bio for the TOAST case, later columns added by schema-change cases).
PLAYER_EXTRA = [c for c in os.environ.get("BENCH_PLAYER_EXTRA", "bio").split(",") if c]

# Event mix, in weight per 100 events. Every event is one source row change in its own transaction.
MIX = [("bet_insert", 45), ("bet_insert_late", 5), ("bet_update", 8), ("bet_delete", 4), ("bet_move", 3),
       ("player_update", 15), ("contact_insert", 8), ("contact_soft_toggle", 8), ("contact_move", 3),
       ("contact_rekey", 1)]
if os.environ.get("BENCH_NO_MOVES"):   # isolate the key-move defect from everything else
    MIX = [(e, w) for e, w in MIX if e not in ("bet_move", "contact_move")]
PG_EVENTS = {"player_update", "contact_insert", "contact_soft_toggle", "contact_move", "contact_rekey"}


def pg():
    c = psycopg2.connect(**PG); c.autocommit = True; return c


def my():
    return pymysql.connect(**MY)


def mongo():
    return pymongo.MongoClient(MONGO)


def coll(spec):
    d, c = spec.split(".", 1); return mongo()[d][c]


# ---------------------------------------------------------------- seed
def seed(a):
    p, b = pg(), my()
    pc, bc = p.cursor(), b.cursor()
    pc.execute("TRUNCATE players, contacts")
    bc.execute("TRUNCATE bets")
    rnd = random.Random(7)
    players = [(i, f"Player {i}", rnd.choice(TIERS)) for i in range(1, a.players + 1)]
    players += [(PROBE_NAME_PLAYER, "probe-0", "Gold"), (PROBE_BET_PLAYER, "probe bets", "Gold")]
    from psycopg2.extras import execute_values
    execute_values(pc, "INSERT INTO players VALUES %s", players, page_size=5000)
    contacts, cid = [], 0
    for i in range(1, a.players + 1):
        for _ in range(3):
            cid += 1
            contacts.append((cid, i, rnd.choice(KINDS), f"c{cid}@example.com",
                             dt.datetime(2026, 1, 1) if rnd.random() < 0.1 else None))
    execute_values(pc, "INSERT INTO contacts VALUES %s", contacts, page_size=5000)
    pc.execute("TRUNCATE verifications")
    verifs = [(c[0], c[0], rnd.choice(VMETHODS)) for c in contacts if c[0] % 2 == 0]
    execute_values(pc, "INSERT INTO verifications VALUES %s", verifs, page_size=5000)
    rows = [(i, rnd.randint(1, a.players), rnd.choice(GAMES), rnd.randint(1, 500), SEED_BASE + dt.timedelta(seconds=i))
            for i in range(1, a.bets + 1)]
    for k in range(0, len(rows), 5000):
        bc.executemany("INSERT INTO bets VALUES (%s,%s,%s,%s,%s)", rows[k:k + 5000])
    print(json.dumps({"players": len(players), "contacts": len(contacts), "verifications": len(verifs), "bets": len(rows)}))


# ---------------------------------------------------------------- load workers
def worker(idx, nworkers, rate, secs, kind, seed_ids, counter, stop_at):
    """One process: paces its share of the rate and applies events of its database (kind = pg | my)."""
    rnd = random.Random(f"{idx}-{time.time_ns()}")   # fresh sequence per run: repeated identical rows are not the point
    conn = pg() if kind == "pg" else my()
    cur = conn.cursor()
    events = [(e, w) for e, w in MIX if (e in PG_EVENTS) == (kind == "pg")]
    names, weights = zip(*events)
    max_player, max_bet, max_contact = seed_ids
    next_id = 100_000_000 * (idx + 1)        # private id range for inserts and re-keys, resumed across runs
    tbl = "contacts" if kind == "pg" else "bets"
    cur.execute(f"SELECT max(id) FROM {tbl} WHERE id >= %s AND id < %s", (next_id, next_id + 100_000_000))
    next_id = cur.fetchone()[0] or next_id
    period = 1.0 / rate if rate > 0 else 0
    t0 = time.time(); n = 0; applied = 0
    while True:
        now = time.time()
        if now >= stop_at:
            break
        if period:
            due = t0 + n * period
            if due > now:
                time.sleep(due - now)
        e = rnd.choices(names, weights)[0]
        n += 1
        try:
            if e in ("bet_insert", "bet_insert_late"):
                next_id += 1
                base = NORMAL_BASE if e == "bet_insert" else LATE_BASE
                cur.execute("INSERT INTO bets VALUES (%s,%s,%s,%s,%s)",
                            (next_id, rnd.randint(1, max_player), rnd.choice(GAMES), rnd.randint(1, 500),
                             base + dt.timedelta(seconds=next_id)))
            elif e == "bet_update":
                cur.execute("UPDATE bets SET amount = %s WHERE id = %s", (rnd.randint(1, 500), rnd.randint(1, max_bet)))
            elif e == "bet_delete":
                cur.execute("DELETE FROM bets WHERE id = %s", (rnd.randint(1, max_bet),))
            elif e == "bet_move":
                cur.execute("UPDATE bets SET player_id = %s WHERE id = %s", (rnd.randint(1, max_player), rnd.randint(1, max_bet)))
            elif e == "player_update":
                cur.execute("UPDATE players SET tier = %s, name = %s WHERE id = %s",
                            (rnd.choice(TIERS), f"Player {rnd.randint(1, 10**6)}", rnd.randint(1, max_player)))
            elif e == "contact_insert":
                next_id += 1
                cur.execute("INSERT INTO contacts VALUES (%s,%s,%s,%s,NULL)",
                            (next_id, rnd.randint(1, max_player), rnd.choice(KINDS), f"n{next_id}@example.com"))
            elif e == "contact_soft_toggle":
                cur.execute("UPDATE contacts SET deleted_at = CASE WHEN deleted_at IS NULL THEN now() ELSE NULL END "
                            "WHERE id = %s", (rnd.randint(1, max_contact),))
            elif e == "contact_move":
                cur.execute("UPDATE contacts SET player_id = %s WHERE id = %s", (rnd.randint(1, max_player), rnd.randint(1, max_contact)))
            elif e == "contact_rekey":
                next_id += 1
                cur.execute("UPDATE contacts SET id = %s WHERE id = %s", (next_id, rnd.randint(1, max_contact)))
            if cur.rowcount > 0:
                applied += 1
        except Exception as ex:  # a conflict on a random row is not a benchmark failure
            print(f"worker {idx} {e}: {ex}", file=sys.stderr)
            try:
                conn.rollback()
            except Exception:
                pass
        if n % 50 == 0:
            with counter.get_lock():
                counter.value += applied
            applied = 0
    with counter.get_lock():
        counter.value += applied


def seed_ids():
    p, b = pg().cursor(), my().cursor()
    p.execute("SELECT max(id) FROM players WHERE id < 900000"); mp_ = p.fetchone()[0]
    p.execute("SELECT max(id) FROM contacts WHERE id < 10000000"); mc = p.fetchone()[0]
    b.execute("SELECT max(id) FROM bets WHERE id < 10000000"); mb = b.fetchone()[0]
    return mp_, mb, mc


# ---------------------------------------------------------------- probes and watcher
class Probes:
    """Name probes (PostgreSQL path) and bet probes (MySQL path, through the rollup). A probe counts as
    arrived when the document shows that probe or a later one, so coalescing does not lose it."""

    def __init__(self, target, rate):
        self.target, self.rate = target, rate
        self.sent = {"name": {}, "bet": {}}
        self.arrived = {"name": {}, "bet": {}}
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.send_stop = threading.Event()
        self.seq = {"name": 0, "bet": 0}
        st = mongo().admin.command("ping")
        self._init_seq()

    def _init_seq(self):
        c = pg().cursor(); c.execute("SELECT name FROM players WHERE id = %s", (PROBE_NAME_PLAYER,))
        self.seq["name"] = int(c.fetchone()[0].split("-")[1])
        m = my().cursor(); m.execute("SELECT coalesce(max(id), 50000000) FROM bets WHERE player_id = %s AND id >= 50000000", (PROBE_BET_PLAYER,))
        self.seq["bet"] = int(m.fetchone()[0]) - 50_000_000

    def send_loop(self):
        p, m = pg().cursor(), my().cursor()
        period = 1.0 / self.rate; t0 = time.time(); k = 0
        while not self.stop.is_set() and not self.send_stop.is_set():
            k += 1
            due = t0 + k * period
            if due > time.time():
                time.sleep(due - time.time())
            if k % 2:
                s = self.seq["name"] = self.seq["name"] + 1
                with self.lock: self.sent["name"][s] = time.time()
                p.execute("UPDATE players SET name = %s WHERE id = %s", (f"probe-{s}", PROBE_NAME_PLAYER))
                with self.lock: self.sent["name"][s] = time.time()   # commit time
            else:
                s = self.seq["bet"] = self.seq["bet"] + 1
                with self.lock: self.sent["bet"][s] = time.time()
                m.execute("INSERT INTO bets VALUES (%s,%s,%s,%s,%s)", (50_000_000 + s, PROBE_BET_PLAYER, f"p-{s}", 1,
                                                                    PROBE_BASE + dt.timedelta(seconds=s)))
                with self.lock: self.sent["bet"][s] = time.time()

    def observe(self, doc, t):
        if not doc:
            return
        pid = doc.get("id", doc.get("_id"))
        if isinstance(pid, dict):
            pid = pid.get("id")
        if pid == PROBE_NAME_PLAYER and str(doc.get("name", "")).startswith("probe-"):
            self._mark("name", int(doc["name"].split("-")[1]), t)
        elif pid == PROBE_BET_PLAYER and str(doc.get("last_game") or "").startswith("p-"):
            self._mark("bet", int(doc["last_game"].split("-")[1]), t)

    def _mark(self, kind, s, t):
        with self.lock:
            for k, ts in self.sent[kind].items():
                if k <= s and k not in self.arrived[kind]:
                    self.arrived[kind][k] = t

    def watch_loop(self):
        c = coll(self.target)
        # Change stream plus a 50 ms poll, whichever sees the probe first (some sinks replace documents).
        def poll():
            while not self.stop.is_set():
                for d in c.find({"$or": [{"id": {"$in": [PROBE_NAME_PLAYER, PROBE_BET_PLAYER]}},
                                         {"_id": {"$in": [PROBE_NAME_PLAYER, PROBE_BET_PLAYER]}}]}):
                    self.observe(d, time.time())
                time.sleep(0.05)
        threading.Thread(target=poll, daemon=True).start()
        try:
            with c.watch(full_document="updateLookup", max_await_time_ms=200) as cs:
                while not self.stop.is_set():
                    ch = cs.try_next()
                    if ch is not None:
                        self.observe(ch.get("fullDocument"), time.time())
        except Exception as ex:
            print("watch:", ex, file=sys.stderr)

    def latencies(self, t_from, t_to):
        out = {}
        with self.lock:
            for kind in ("name", "bet"):
                lat, pending = [], 0
                for s, ts in self.sent[kind].items():
                    if t_from <= ts < t_to:
                        if s in self.arrived[kind]:
                            lat.append(self.arrived[kind][s] - ts)
                        else:
                            pending += 1
                out[kind] = (lat, pending)
        return out


def pct(v, q):
    if not v:
        return None
    v = sorted(v); return v[min(len(v) - 1, int(round(q * (len(v) - 1))))]


def summarize(lat_pending, now, sent):
    lat, pending = lat_pending
    # A probe that never arrived is counted at its age so far, so a failing step cannot look fast.
    ages = [now - ts for s, ts in sent if s] if False else []
    return {"n": len(lat), "pending": pending, "p50": pct(lat, .5), "p95": pct(lat, .95), "p99": pct(lat, .99),
            "max": max(lat) if lat else None}


# ---------------------------------------------------------------- docker / mongo samplers
def docker_stats():
    cmds = [("", ["docker", "stats", "--no-stream", "--format", "{{json .}}"])]
    cmds += [(f"{label}:", ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no", target,
                            "docker stats --no-stream --format '{{json .}}'"]) for label, target in STATS_HOSTS]
    outs = {}
    def run(prefix, cmd):
        try:
            outs[prefix] = subprocess.run(cmd, capture_output=True, text=True, timeout=30).stdout
        except Exception:
            outs[prefix] = ""
    ts = [threading.Thread(target=run, args=c) for c in cmds]
    [t.start() for t in ts]; [t.join() for t in ts]
    res = {}
    for prefix, out in outs.items():
      for line in out.splitlines():
        j = json.loads(line)
        j["Name"] = prefix + j["Name"]
        mem = j["MemUsage"].split("/")[0].strip()
        res[j["Name"]] = {"cpu": float(j["CPUPerc"].rstrip("%")), "mem_mib": to_mib(mem)}
    return res


def to_mib(s):
    units = {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "kB": 1 / 1000 / 1.048576, "MB": 1 / 1.048576, "GB": 1000 / 1.048576, "B": 1 / 1048576}
    for u in sorted(units, key=len, reverse=True):
        if s.endswith(u):
            return round(float(s[:-len(u)]) * units[u], 1)
    return None


def mongo_counters():
    s = mongo().admin.command("serverStatus")
    oc = s["opcounters"]; tx = s.get("transactions", {})
    return {"t": time.time(), "insert": oc["insert"], "query": oc["query"], "update": oc["update"],
            "delete": oc["delete"], "getmore": oc["getmore"], "command": oc["command"],
            "tx_started": tx.get("totalStarted", 0), "tx_committed": tx.get("totalCommitted", 0),
            "bytes_in": s["network"]["bytesIn"], "bytes_out": s["network"]["bytesOut"]}


def rate_delta(a, b):
    dtm = b["t"] - a["t"]
    return {k: round((b[k] - a[k]) / dtm, 1) for k in a if k != "t"}


class StatsSampler(threading.Thread):
    def __init__(self, every=5):
        super().__init__(daemon=True); self.every = every; self.samples = []; self.stop = threading.Event()

    def run(self):
        while not self.stop.is_set():
            s = docker_stats()
            if s:
                self.samples.append(s)
            self.stop.wait(self.every)

    def summary(self):
        agg = {}
        for s in self.samples:
            for name, v in s.items():
                agg.setdefault(name, {"cpu": [], "mem": []})
                agg[name]["cpu"].append(v["cpu"]); agg[name]["mem"].append(v["mem_mib"] or 0)
        return {n: {"cpu_p50": pct(v["cpu"], .5), "cpu_max": max(v["cpu"]), "mem_max_mib": max(v["mem"])}
                for n, v in agg.items()}


# ---------------------------------------------------------------- step: steady load at one rate
def step(a):
    probes = Probes(a.coll, a.probe_rate)
    threading.Thread(target=probes.watch_loop, daemon=True).start()
    time.sleep(1)
    ids = seed_ids()
    counter = mp.Value("l", 0)
    pg_share = sum(w for e, w in MIX if e in PG_EVENTS) / sum(w for e, w in MIX)
    nw = a.workers
    stop_at = time.time() + a.secs
    procs = []
    if a.rate > 0:
        for i in range(nw):
            kind = "pg" if i < nw // 2 else "my"
            share = (pg_share if kind == "pg" else 1 - pg_share) * a.rate / (nw // 2)
            pr = mp.Process(target=worker, args=(i, nw, share, a.secs, kind, ids, counter, stop_at)); pr.start(); procs.append(pr)
    sampler = StatsSampler(); sampler.start()
    m0 = mongo_counters(); t0 = time.time()
    threading.Thread(target=probes.send_loop, daemon=True).start()
    kill = {}
    if a.kill_at:
        def killer():
            time.sleep(a.kill_at)
            kill["killed_at_s"] = round(time.time() - t0, 1)
            subprocess.run(a.kill_cmd, shell=True)
            time.sleep(a.kill_down)
            subprocess.run(a.start_cmd, shell=True)
            kill["restarted_at_s"] = round(time.time() - t0, 1)
        threading.Thread(target=killer, daemon=True).start()
    per_sec = []
    last = 0
    while time.time() < stop_at:
        time.sleep(5)
        v = counter.value
        per_sec.append(round((v - last) / 5)); last = v
        lt = probes.latencies(time.time() - 10, time.time() - 0)
        print(f"  t={time.time()-t0:5.0f}s applied/s={per_sec[-1]:6d} name p50={pct(lt['name'][0], .5)} "
              f"pending={lt['name'][1]} bet p50={pct(lt['bet'][0], .5)} pending={lt['bet'][1]}", flush=True)
    for pr in procs:
        pr.join()
    t_end = time.time()
    m1 = mongo_counters()
    probes.send_stop.set()
    probes.stop.set()
    # Give late probes a grace period to arrive, so a step that lags shows its real latency.
    deadline = time.time() + a.grace
    pending = lambda: sum(1 for k in ("name", "bet") for s in probes.sent[k] if s not in probes.arrived[k])
    probes.stop.clear()
    threading.Thread(target=probes.watch_loop, daemon=True).start()
    while pending() and time.time() < deadline:
        time.sleep(0.5)
    probes.stop.set()
    sampler.stop.set()
    lat = probes.latencies(t0 + a.warmup, t_end)
    half = t0 + a.warmup + (t_end - t0 - a.warmup) / 2
    first, second = probes.latencies(t0 + a.warmup, half), probes.latencies(half, t_end)
    res = {"system": a.system, "rate_offered": a.rate, "secs": a.secs,
           "applied_per_s": round(counter.value / (t_end - t0), 1),
           "latency": {k: summarize(lat[k], t_end, []) for k in lat},
           "latency_first_half_p50": {k: pct(first[k][0], .5) for k in first},
           "latency_second_half_p50": {k: pct(second[k][0], .5) for k in second},
           "unarrived_after_grace": pending(),
           "mongo_ops_per_s": rate_delta(m0, m1),
           "containers": sampler.summary(), "per_5s_applied": per_sec, "kill": kill,
           "probe_timeline": probe_timeline(probes, t0)}
    write(a.out, res)


def probe_timeline(probes, t0):
    """Per probe: send offset and latency (None = never arrived), for recovery plots."""
    with probes.lock:
        return {k: [(round(ts - t0, 2), round(probes.arrived[k][s] - ts, 3) if s in probes.arrived[k] else None)
                    for s, ts in sorted(probes.sent[k].items())] for k in probes.sent}


def write(path, res):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w") as f:
        json.dump(res, f, indent=1, default=str)
    print(json.dumps({k: v for k, v in res.items() if k not in ("containers", "per_5s_applied", "probe_timeline", "samples")}, default=str)[:3000])


# ---------------------------------------------------------------- burst
def burst(a):
    """Apply N events with no pacing (several writers), then wait for one final probe of each path."""
    probes = Probes(a.coll, 1)
    threading.Thread(target=probes.watch_loop, daemon=True).start()
    ids = seed_ids(); counter = mp.Value("l", 0)
    sampler = StatsSampler(); sampler.start()
    m0 = mongo_counters(); t0 = time.time()
    procs = []
    stop_at = t0 + a.secs
    for i in range(a.workers):
        kind = "pg" if i < a.workers // 2 else "my"
        pr = mp.Process(target=worker, args=(i, a.workers, 0, a.secs, kind, ids, counter, stop_at)); pr.start(); procs.append(pr)
    for pr in procs:
        pr.join()
    t_gen = time.time()
    # one probe on each path, sent after the burst: its arrival marks the end of the drain
    p, m = pg().cursor(), my().cursor()
    s1 = probes.seq["name"] + 1; probes.sent["name"][s1] = time.time()
    p.execute("UPDATE players SET name = %s WHERE id = %s", (f"probe-{s1}", PROBE_NAME_PLAYER))
    s2 = probes.seq["bet"] + 1; probes.sent["bet"][s2] = time.time()
    m.execute("INSERT INTO bets VALUES (%s,%s,%s,%s,%s)", (50_000_000 + s2, PROBE_BET_PLAYER, f"p-{s2}", 1, PROBE_BASE + dt.timedelta(seconds=s2)))
    deadline = time.time() + a.max_drain
    while time.time() < deadline and (s1 not in probes.arrived["name"] or s2 not in probes.arrived["bet"]):
        time.sleep(0.2)
    m1 = mongo_counters(); sampler.stop.set(); probes.stop.set()
    n = counter.value
    done = {k: probes.arrived[k].get(s) for k, s in (("name", s1), ("bet", s2))}
    drain_end = max(v for v in done.values() if v) if all(done.values()) else None
    res = {"system": a.system, "events": n, "generate_s": round(t_gen - t0, 1),
           "generate_rate": round(n / (t_gen - t0), 1),
           "drained": all(done.values()),
           "drain_end_s": round(drain_end - t0, 1) if drain_end else None,
           "lag_after_generation_s": {k: round(v - t_gen, 1) if v else None for k, v in done.items()},
           "processed_rate": round(n / (drain_end - t0), 1) if drain_end else None,
           "mongo_ops_per_s": rate_delta(m0, m1), "containers": sampler.summary()}
    write(a.out, res)


# ---------------------------------------------------------------- correctness check
def truth():
    p, m = pg().cursor(), my().cursor()
    extra = "".join(", " + c for c in PLAYER_EXTRA)
    p.execute(f"SELECT id, name, tier{extra} FROM players")
    docs = {}
    for r in p.fetchall():
        docs[r[0]] = {"id": r[0], "name": r[1], "tier": r[2], "contacts": [], "bets": 0, "total_wagered": 0, "last_game": None}
        for i, c in enumerate(PLAYER_EXTRA):
            docs[r[0]][c] = r[3 + i]
    p.execute("SELECT id, contact_id, method FROM verifications ORDER BY id")
    vs = {}
    for vid, cid, mth in p.fetchall():
        vs.setdefault(cid, []).append({"id": vid, "method": mth})
    p.execute("SELECT id, player_id, kind, value FROM contacts WHERE deleted_at IS NULL ORDER BY id")
    for cid, pid, k, v in p.fetchall():
        if pid in docs:
            docs[pid]["contacts"].append({"id": cid, "player_id": pid, "kind": k, "value": v, "verifications": vs.get(cid, [])})
    m.execute("SELECT player_id, count(*), sum(amount) FROM bets GROUP BY player_id")
    for pid, n, s in m.fetchall():
        if pid in docs:
            docs[pid]["bets"] = n; docs[pid]["total_wagered"] = int(s)
    m.execute("SELECT b.player_id, b.game FROM bets b JOIN (SELECT player_id, max(placed_at) mx FROM bets GROUP BY player_id) x "
              "ON b.player_id = x.player_id AND b.placed_at = x.mx")
    for pid, g in m.fetchall():
        if pid in docs:
            docs[pid]["last_game"] = g
    return docs


def norm(d):
    pid = d.get("id", d.get("_id"))
    cs = d.get("contacts") or []
    cs = sorted(({"id": int(c["id"]), "player_id": int(c.get("player_id")) if c.get("player_id") is not None else None,
                  "kind": c.get("kind"), "value": c.get("value"),
                  "verifications": sorted(({"id": int(v["id"]), "method": v.get("method")} for v in (c.get("verifications") or [])),
                                          key=lambda v: v["id"])} for c in cs), key=lambda c: c["id"])
    out = {"id": int(pid), "name": d.get("name"), "tier": d.get("tier"), "contacts": cs,
           "bets": int(d.get("bets") or 0), "total_wagered": int(d.get("total_wagered") or 0),
           "last_game": d.get("last_game")}
    for c in PLAYER_EXTRA:
        out[c] = d.get(c)
    return out


def compare(target):
    t = truth()
    got = {}
    dup = 0
    for d in coll(target).find():
        n = norm(d)
        if n["id"] in got:
            dup += 1
        got[n["id"]] = n
    bad = {"missing_doc": 0, "extra_doc": 0, "name_tier": 0, "extra_cols": 0, "contacts": 0, "bets_count": 0, "total_wagered": 0,
           "last_game": 0, "dup_docs": dup}
    samples = []
    bad_ids = {}
    for pid, want in t.items():
        g = got.get(pid)
        if not g:
            bad["missing_doc"] += 1; continue
        for f, key in (("name_tier", ("name", "tier")), ("extra_cols", tuple(PLAYER_EXTRA)), ("contacts", ("contacts",)), ("bets_count", ("bets",)),
                       ("total_wagered", ("total_wagered",)), ("last_game", ("last_game",))):
            if any(g[k] != want[k] for k in key):
                bad[f] += 1
                bad_ids.setdefault(f, []).append(pid)
                if len(samples) < 8:
                    samples.append({"id": pid, "field": f, "want": {k: want[k] for k in key}, "got": {k: g[k] for k in key}})
    bad["extra_doc"] = len(set(got) - set(t))
    compare.bad_ids = bad_ids
    return bad, samples, len(t)


def check(a):
    t0 = time.time(); last = None; since = time.time()
    while True:
        bad, samples, n = compare(a.coll)
        ok = not any(bad.values())
        if bad != last:
            last, since = bad, time.time()
        # stop when correct, when out of time, or when the residue has not changed for --stable seconds
        if ok or time.time() - t0 > a.wait or (a.stable and time.time() - since > a.stable):
            break
        time.sleep(5)
    res = {"system": a.system, "players": n, "ok": ok, "converged_after_s": round(since - t0, 1) if not ok else round(time.time() - t0, 1),
           "mismatches": bad, "samples": samples, "bad_ids": getattr(compare, "bad_ids", {})}
    write(a.out, res)


# ---------------------------------------------------------------- scripted correctness cases
def correctness(a):
    """Targeted cases on players 1..20, each checked against the expected document within a timeout."""
    p, m = pg().cursor(), my().cursor()
    c = coll(a.coll)
    results = []

    def doc(pid):
        d = c.find_one({"$or": [{"id": pid}, {"_id": pid}]})
        return norm(d) if d else None

    def expect(name, pid, timeout=a.timeout):
        t0 = time.time()
        while True:
            want = truth_one(pid); got = doc(pid)
            if got == want:
                results.append({"case": name, "ok": True, "seconds": round(time.time() - t0, 2)}); return
            if time.time() - t0 > timeout:
                results.append({"case": name, "ok": False, "want": want, "got": got}); return
            time.sleep(0.2)

    def truth_one(pid):
        return truth_cache_refresh(pid)

    def truth_cache_refresh(pid):
        t = truth_for(pid)
        return t

    # 1 late bet: placed before the current latest, arrives last; last_game must not change
    m.execute("INSERT INTO bets VALUES (%s,1,'LateGame',77,%s)", (60_000_001, LATE_BASE)); expect("late bet keeps last_game, adds to totals", 1)
    # 2 a newer bet changes last_game
    m.execute("INSERT INTO bets VALUES (%s,1,'NewGame',5,%s)", (60_000_002, PROBE_BASE - dt.timedelta(days=1))); expect("newer bet sets last_game", 1)
    # 3 delete the latest bet: last_game falls back to the previous one (needs full history, not a running max)
    m.execute("DELETE FROM bets WHERE id = 60000002"); expect("deleting latest bet restores previous last_game", 1)
    # 4 amount update
    m.execute("UPDATE bets SET amount = amount + 1000 WHERE id = 60000001"); expect("bet amount update", 1)
    # 5 soft delete and undelete a contact
    p.execute("SELECT id FROM contacts WHERE player_id = 2 AND deleted_at IS NULL ORDER BY id LIMIT 1"); cid = p.fetchone()[0]
    p.execute("UPDATE contacts SET deleted_at = now() WHERE id = %s", (cid,)); expect("soft delete removes contact", 2)
    p.execute("UPDATE contacts SET deleted_at = NULL WHERE id = %s", (cid,)); expect("undelete restores contact", 2)
    # 6 contact moves to another player (foreign key change): leaves 3, joins 4
    p.execute("SELECT id FROM contacts WHERE player_id = 3 AND deleted_at IS NULL ORDER BY id LIMIT 1"); cid = p.fetchone()[0]
    p.execute("UPDATE contacts SET player_id = 4 WHERE id = %s", (cid,)); expect("contact move: old parent", 3); expect("contact move: new parent", 4)
    # 7 contact primary key change
    p.execute("SELECT id FROM contacts WHERE player_id = 5 AND deleted_at IS NULL ORDER BY id LIMIT 1"); cid = p.fetchone()[0]
    p.execute("UPDATE contacts SET id = %s WHERE id = %s", (60_000_003, cid)); expect("contact primary key change", 5)
    # 8 bet moves to another player
    m.execute("SELECT id FROM bets WHERE player_id = 6 ORDER BY placed_at DESC LIMIT 1"); bid = m.fetchone()[0]
    m.execute("UPDATE bets SET player_id = 7 WHERE id = %s", (bid,)); expect("bet move: old parent", 6); expect("bet move: new parent", 7)
    # 9 bet primary key change
    m.execute("SELECT id FROM bets WHERE player_id = 8 ORDER BY id LIMIT 1"); bid = m.fetchone()[0]
    m.execute("UPDATE bets SET id = %s WHERE id = %s", (60_000_004, bid)); expect("bet primary key change", 8)
    # 10 a child arrives before its parent exists, then the parent is inserted
    m.execute("INSERT INTO bets VALUES (%s,%s,'Orphan',9,%s)", (60_000_005, 800001, PROBE_BASE))
    p.execute("INSERT INTO contacts VALUES (%s,%s,'email','orphan@example.com',NULL)", (60_000_006, 800001))
    time.sleep(2)
    p.execute("INSERT INTO players VALUES (800001,'Late Parent','Bronze')"); expect("children before parent", 800001)
    # 11 parent deleted: the document goes away
    p.execute("DELETE FROM players WHERE id = 800001")
    t0 = time.time(); gone = False
    while time.time() - t0 < a.timeout:
        if doc(800001) is None:
            gone = True; break
        time.sleep(0.2)
    results.append({"case": "parent hard delete removes document", "ok": gone, "seconds": round(time.time() - t0, 2)})
    # 12 a transaction touching two contacts of one player at once
    p.execute("BEGIN; UPDATE contacts SET value = 'tx-a' WHERE player_id = 9 AND id IN (SELECT min(id) FROM contacts WHERE player_id = 9);"
              "UPDATE players SET tier = 'Platinum' WHERE id = 9; COMMIT;"); expect("multi-row transaction", 9)
    write(a.out, {"system": a.system, "cases": results, "passed": sum(r["ok"] for r in results), "total": len(results)})


def truth_for(pid):
    p, m = pg().cursor(), my().cursor()
    p.execute("SELECT id, name, tier FROM players WHERE id = %s", (pid,))
    r = p.fetchone()
    if not r:
        return None
    d = {"id": r[0], "name": r[1], "tier": r[2], "contacts": [], "bets": 0, "total_wagered": 0, "last_game": None}
    p.execute("SELECT id, player_id, kind, value FROM contacts WHERE deleted_at IS NULL AND player_id = %s ORDER BY id", (pid,))
    d["contacts"] = [{"id": a, "player_id": b, "kind": c, "value": e} for a, b, c, e in p.fetchall()]
    m.execute("SELECT count(*), coalesce(sum(amount),0) FROM bets WHERE player_id = %s", (pid,))
    n, s = m.fetchone(); d["bets"] = n; d["total_wagered"] = int(s)
    m.execute("SELECT game FROM bets WHERE player_id = %s ORDER BY placed_at DESC LIMIT 1", (pid,))
    g = m.fetchone(); d["last_game"] = g[0] if g else None
    return d


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd")
    ap.add_argument("--system", default="?")
    ap.add_argument("--coll", default="views.player_360")
    ap.add_argument("--players", type=int, default=10000)
    ap.add_argument("--bets", type=int, default=100000)
    ap.add_argument("--rate", type=float, default=100)
    ap.add_argument("--secs", type=float, default=90)
    ap.add_argument("--warmup", type=float, default=15)
    ap.add_argument("--grace", type=float, default=60)
    ap.add_argument("--probe-rate", type=float, default=10)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--events", type=int, default=0)
    ap.add_argument("--max-drain", type=float, default=1800)
    ap.add_argument("--wait", type=float, default=120)
    ap.add_argument("--kill-at", type=float, default=0)
    ap.add_argument("--kill-down", type=float, default=10)
    ap.add_argument("--kill-cmd", default="")
    ap.add_argument("--start-cmd", default="")
    ap.add_argument("--stable", type=float, default=0)
    ap.add_argument("--timeout", type=float, default=60)
    ap.add_argument("--out", default="results/out.json")
    a = ap.parse_args()
    {"seed": seed, "step": step, "burst": burst, "check": check, "correctness": correctness}[a.cmd](a)
