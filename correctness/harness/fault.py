#!/usr/bin/env python3
"""CDC fault cases for the player_360 workload. Runs against one system that is already started and loaded.

  fault.py --system ts|flink|rw --coll DB.COLL --out DIR CASE [CASE ...]
  fault.py ... all                     every case in the quick-set order

Each case writes DIR/<case>.json with the steps it took, what the system reported (state and new error lines in its
logs) and the result of comparing the affected documents with the sources. After every case a health probe checks
that changes still flow; when they do not, the runner restarts the processing component and, failing that, rebuilds
the pipeline from the sources so the next case starts clean. Those recovery actions are recorded too.
"""
import argparse, datetime as dt, json, os, subprocess, sys, threading, time, traceback

import bench
from bench import pg, my, mongo, coll, norm, truth

HERE = os.path.dirname(os.path.abspath(__file__))
os.environ["COMPOSE_PROJECT_NAME"] = "bench"   # every compose call targets the benchmark stack
PY = sys.executable
DC = {"ts": "docker compose -f base.yml -f ts.yml", "flink": "docker compose -f base.yml -f flink.yml",
      "rw": "docker compose -f base.yml -f rw.yml"}
LOGS = {"ts": ["bench-server-1"], "flink": ["bench-connect-1", "bench-taskmanager-1", "bench-jobmanager-1"],
        "rw": ["bench-risingwave-1"]}
KILL = {"ts": "docker kill -s KILL bench-server-1",
        "flink": "docker kill -s KILL bench-taskmanager-1",
        "rw": "docker kill -s KILL bench-risingwave-1"}
START = {"ts": "docker start bench-server-1; sleep 5; docker restart bench-browser-gateway-1",
         "flink": "docker start bench-taskmanager-1",
         "rw": "docker start bench-risingwave-1"}
HC_NAME, HC_BET = 1998, 1997          # health-probe players, untouched by the cases
A = None                              # parsed args
REC = None                            # record of the running case


def sh(cmd, timeout=600, check=False):
    r = subprocess.run(cmd, shell=True, cwd=HERE, capture_output=True, text=True, timeout=timeout)
    out = (r.stdout + r.stderr).strip()
    if check and r.returncode:
        raise RuntimeError(f"{cmd}: {out[-800:]}")
    return out


def step(what, **kw):
    e = {"t": round(time.time() - REC["_t0"], 1), "step": what}; e.update(kw)
    REC["steps"].append(e); print(f"  [{e['t']:7.1f}s] {what} {json.dumps(kw, default=str)[:300] if kw else ''}", flush=True)


# ------------------------------------------------------------------ system adapters
def ts_cli(*cmds, timeout=180):
    return sh("printf '%s\\n' " + " ".join(f"'{c}'" for c in cmds) + " exit | TAPSTATE_PASSWORD=Live-join-demo-1 "
              f"./tapstate-cli/tapstate -w {A.ts_work} -c http://127.0.0.1:8080 -u demo 2>&1 | tail -40", timeout=timeout)


def flink_jobs():
    try:
        return json.loads(sh("curl -fsS 127.0.0.1:8081/jobs/overview")).get("jobs", [])
    except Exception:
        return []


def rw_sql(sql, timeout=600):
    return sh(f"psql -h 127.0.0.1 -p 4566 -U root -d dev -v ON_ERROR_STOP=1 -At -c \"{sql}\"", timeout=timeout)


def state():
    """What the system says about itself right now."""
    try:
        if A.system == "ts":
            return ts_cli("status player_360", timeout=60)[-600:]
        if A.system == "flink":
            jobs = [(j["name"], j["state"]) for j in flink_jobs()]
            con = {}
            for c in ("crm", "wagers"):
                try:
                    s = json.loads(sh(f"curl -fsS 127.0.0.1:8083/connectors/{c}/status"))
                    con[c] = [s["connector"]["state"]] + [t["state"] + (": " + t.get("trace", "")[:300] if t.get("trace") else "")
                                                          for t in s.get("tasks", [])]
                except Exception as ex:
                    con[c] = repr(ex)[:100]
            return {"jobs": jobs, "connectors": con}
        if A.system == "rw":
            return {"up": sh("docker inspect -f '{{.State.Status}}' bench-risingwave-1"),
                    "sinks": rw_sql("select name from rw_sinks", timeout=30)}
    except Exception as ex:
        return repr(ex)[:300]


def errors_since(t):
    """New error lines in the system's container logs since time t (first few, plus a count)."""
    since = str(int(t - 1))
    lines = []
    for c in LOGS[A.system]:
        out = sh(f"docker logs --since {since} {c} 2>&1 | grep -E 'ERROR|Exception|FAILED|WARN.*(fail|lost|skip)' | grep -v -E 'DEBUG' | tail -400")
        lines += [f"{c}: {l[:400]}" for l in out.splitlines() if l.strip()]
    return {"count": len(lines), "first": lines[:6], "last": lines[-3:] if len(lines) > 6 else []}


def pause():
    if A.system == "ts":
        return ts_cli("pause player_360")
    if A.system == "flink":
        return sh("curl -fsS -X PUT 127.0.0.1:8083/connectors/crm/pause; curl -fsS -X PUT 127.0.0.1:8083/connectors/wagers/pause; echo paused")
    if A.system == "rw":
        return sh("docker exec bench-risingwave-1 /risingwave/bin/risingwave ctl meta pause 2>&1 | tail -3")


def resume():
    if A.system == "ts":
        return ts_cli("resume player_360")
    if A.system == "flink":
        return sh("curl -fsS -X PUT 127.0.0.1:8083/connectors/crm/resume; curl -fsS -X PUT 127.0.0.1:8083/connectors/wagers/resume; echo resumed")
    if A.system == "rw":
        return sh("docker exec bench-risingwave-1 /risingwave/bin/risingwave ctl meta resume 2>&1 | tail -3")


def kill_restart(down=10):
    sh(KILL[A.system]); time.sleep(down); return sh(START[A.system])


def rebuild():
    """Throw away the system's processing state and target, keep the sources, start the pipeline again."""
    dc = DC[A.system]
    if A.system == "ts":
        sh(f"{dc} rm -sfv server browser-gateway; docker volume rm -f bench_ts-installation")
        cm = mongo()
        for d in ("tapstate_config", "tapstate_cache", "views"):
            cm.drop_database(d)
    elif A.system == "flink":
        sh(f"{dc} rm -sfv kafka connect jobmanager taskmanager; docker volume rm -f bench_flink-ckpt")
        mongo().views.flink_player_360.drop()
    else:
        sh(f"{dc} rm -sfv risingwave; docker volume rm -f bench_rw-data")
        mongo().views.rw_player_360.drop()
    c = pg().cursor()
    c.execute("SELECT slot_name, active_pid FROM pg_replication_slots")
    for name, pid in c.fetchall():
        if pid:
            c.execute("SELECT pg_terminate_backend(%s)", (pid,)); time.sleep(1)
        try:
            c.execute("SELECT pg_drop_replication_slot(%s)", (name,))
        except Exception:
            pass
    c.execute("SELECT pubname FROM pg_publication")
    for (n,) in c.fetchall():
        c.execute(f'DROP PUBLICATION IF EXISTS "{n}"')
    out = sh(f"bash -c '. ./sys/{A.system}.sh; export COMPOSE_PROJECT_NAME=bench; start_pipeline'", timeout=900)
    return out[-300:]


# ------------------------------------------------------------------ checking
def clip(o):
    """Keep huge values (the oversized-row case) out of the result files."""
    if isinstance(o, str) and len(o) > 2000:
        return f"<{len(o)} characters: {o[:40]}...>"
    if isinstance(o, list):
        return [clip(x) for x in o]
    if isinstance(o, dict):
        return {k: clip(v) for k, v in o.items()}
    return o


def compare_ids(pids):
    t = truth(); c = coll(A.coll)
    bad = {}
    for pid in pids:
        d = c.find_one({"$or": [{"id": pid}, {"_id": pid}]})
        got = norm(d) if d else None
        want = t.get(pid)
        if got != want:
            bad[pid] = {"want": want, "got": got}
    return bad


def wait_ids(name, pids, timeout=120):
    """Wait until the documents of pids equal the sources; record time and any residue."""
    t0 = time.time(); bad = None
    while time.time() - t0 < timeout:
        bad = compare_ids(pids)
        if not bad:
            step(f"check {name}", ok=True, seconds=round(time.time() - t0, 1)); REC["checks"].append({"check": name, "ok": True, "seconds": round(time.time() - t0, 1)}); return True
        time.sleep(0.5)
    sample = clip({str(k): v for k, v in list(bad.items())[:2]})
    step(f"check {name}", ok=False, seconds=timeout, bad_ids=list(bad)[:20])
    REC["checks"].append({"check": name, "ok": False, "seconds": timeout, "bad_ids": list(bad)[:50], "sample": sample})
    return False


def wait_all(name, timeout=900, stable=120):
    """Full compare until clean, out of time, or the residue has not changed for `stable` seconds."""
    t0 = time.time(); last = None; since = t0
    while True:
        bad, samples, n = bench.compare(A.coll)
        ok = not any(bad.values())
        if bad != last:
            last, since = bad, time.time()
        if ok or time.time() - t0 > timeout or time.time() - since > stable:
            break
        time.sleep(3)
    r = {"check": name, "ok": ok, "seconds": round(time.time() - t0, 1), "mismatches": {k: v for k, v in bad.items() if v},
         "samples": samples[:3]}
    REC["checks"].append(r); step(f"full check {name}", ok=ok, seconds=r["seconds"], mismatches=r["mismatches"])
    return ok


HC_N = [0]


def healthy(timeout=90):
    """Do new changes on both sources still reach the target?"""
    HC_N[0] += 1; k = HC_N[0]
    p, m = pg().cursor(), my().cursor()
    p.execute("UPDATE players SET name = %s WHERE id = %s", (f"hc-{k}-{int(time.time())}", HC_NAME))
    m.execute("INSERT INTO bets VALUES (%s,%s,%s,%s,%s)", (80_000_000 + k + int(time.time()) % 100000 * 100, HC_BET, f"hc-{k}", 1,
                                                          bench.PROBE_BASE + dt.timedelta(days=1, seconds=k)))
    t0 = time.time()
    while time.time() - t0 < timeout:
        if not compare_ids([HC_NAME, HC_BET]):
            return True
        time.sleep(1)
    return False


def ensure_healthy():
    if healthy():
        REC["after"] = "healthy"; return
    step("health probe failed: changes no longer reach the target", state=state())
    out = kill_restart(); step("restart processing component", out=out[-200:])
    if healthy(180):
        REC["after"] = "recovered after restart"; return
    step("still not flowing after restart: rebuilding pipeline from the sources")
    out = rebuild(); step("rebuild", out=out)
    ok = wait_all("after rebuild", timeout=1800, stable=300)
    REC["after"] = "rebuilt" + ("" if ok else " (not clean)")


# ------------------------------------------------------------------ load
class Load:
    """Background paced load with latency probes (bench.py step), rate 0 = probes only."""
    def __init__(self, rate, secs, tag, no_moves=True):
        env = dict(os.environ); env.pop("BENCH_NO_MOVES", None)
        if no_moves:
            env["BENCH_NO_MOVES"] = "1"
        self.out = os.path.join(A.out, f"load-{tag}.json")
        self.p = subprocess.Popen([PY, "bench.py", "step", "--system", A.system, "--coll", A.coll, "--rate", str(rate),
                                   "--secs", str(secs), "--grace", "300", "--warmup", "5", "--out", self.out],
                                  cwd=HERE, env=env, stdout=open(self.out + ".log", "w"), stderr=subprocess.STDOUT)
        self.t0 = time.time()

    def wait(self):
        self.p.wait()
        try:
            r = json.load(open(self.out))
            s = {"applied_per_s": r.get("applied_per_s"), "latency": r.get("latency"), "unarrived_after_grace": r.get("unarrived_after_grace")}
        except Exception as ex:
            s = {"error": repr(ex)}
        step("load finished", **s); REC["load"] = s


def first_contact(pid, with_verif=None, live=True):
    c = pg().cursor()
    q = "SELECT c.id FROM contacts c WHERE c.player_id = %s" + (" AND c.deleted_at IS NULL" if live else "")
    if with_verif is True:
        q += " AND EXISTS (SELECT 1 FROM verifications v WHERE v.contact_id = c.id)"
    elif with_verif is False:
        q += " AND NOT EXISTS (SELECT 1 FROM verifications v WHERE v.contact_id = c.id)"
    c.execute(q + " ORDER BY c.id LIMIT 1", (pid,)); r = c.fetchone()
    if not r:   # make one so the case can run
        nid = 75_000_000 + pid * 10 + int(time.time()) % 10
        c.execute("INSERT INTO contacts VALUES (%s,%s,'email',%s,NULL)", (nid, pid, f"mk{nid}@example.com"))
        if with_verif:
            c.execute("INSERT INTO verifications VALUES (%s,%s,'sms')", (nid, nid))
        return nid
    return r[0]


# ------------------------------------------------------------------ cases
def poison(name, inject, fix, pids):
    """Inject one bad row, see whether it lands and whether other changes keep flowing, then fix the row the way an
    operator would and record what it takes for the pipeline to recover."""
    inject(); step(f"poison: {name}")
    wait_ids(f"{name}: affected and later rows", pids)
    h = healthy(60); step("changes still flowing", ok=h)
    if not h:
        step("state", state=state())
    fix(); step("operator fixes the bad row")
    if not h:
        h2 = healthy(120); step("flowing again after the fix, with no restart", ok=h2)
        if not h2:
            ensure_healthy(); step("recovery", after=REC.get("after"))
    wait_ids(f"{name}: after the fix", pids, timeout=180)


def case_b1a_poison():
    p, m = pg().cursor(), my().cursor()
    cid = first_contact(101)
    poison("PG timestamp 'infinity' as deleted_at",
           lambda: (p.execute("UPDATE contacts SET deleted_at = 'infinity' WHERE id = %s", (cid,)),
                    p.execute("UPDATE players SET name = 'after-infinity' WHERE id = 102")),
           lambda: p.execute("UPDATE contacts SET deleted_at = '2026-12-01' WHERE id = %s", (cid,)), [101, 102])
    m.execute("SET SESSION sql_mode = ''")
    poison("MySQL zero date",
           lambda: (m.execute("INSERT INTO bets VALUES (61000001, 103, 'ZeroDate', 5, '0000-00-00 00:00:00')"),
                    m.execute("INSERT INTO bets VALUES (61000002, 104, 'AfterZero', 6, %s)", (bench.PROBE_BASE,))),
           lambda: m.execute("UPDATE bets SET placed_at = '2026-01-01' WHERE id = 61000001"), [103, 104])
    m.execute("ALTER TABLE bets MODIFY amount INT NULL"); step("ALTER bets.amount to NULL-able")
    poison("NULL amount after the column became NULL-able",
           lambda: (m.execute("INSERT INTO bets VALUES (61000003, 105, 'NullAmount', NULL, %s)", (bench.PROBE_BASE,)),
                    m.execute("INSERT INTO bets VALUES (61000004, 106, 'AfterNull', 7, %s)", (bench.PROBE_BASE,))),
           lambda: m.execute("UPDATE bets SET amount = 1 WHERE id = 61000003"), [105, 106])


def case_c1_toast():
    p = pg().cursor()
    p.execute("UPDATE players SET bio = repeat('b', 8000) WHERE id = 111"); step("8 KB bio on 111 (replica identity FULL)")
    wait_ids("bio arrives", [111])
    p.execute("ALTER TABLE players REPLICA IDENTITY DEFAULT"); step("players REPLICA IDENTITY DEFAULT")
    p.execute("UPDATE players SET tier = CASE WHEN tier = 'Gold' THEN 'Silver' ELSE 'Gold' END WHERE id = 111"); step("update tier only on 111")
    wait_ids("bio unchanged after an update of another column", [111])
    p.execute("ALTER TABLE players REPLICA IDENTITY FULL"); step("players REPLICA IDENTITY FULL again")


def case_c3_torn():
    """A PG transaction renames player 121 and rewrites one of its contacts to the same tag. Any target state with one
    tag but not the other is a torn (half-applied) transaction."""
    p = pg().cursor(); c = coll(A.coll)
    cid = first_contact(121)
    seen, torn, stop = set(), [], threading.Event()

    def watch():
        while not stop.is_set():
            d = c.find_one({"$or": [{"id": 121}, {"_id": 121}]})
            if d:
                name = d.get("name"); vals = {x.get("id"): x.get("value") for x in (d.get("contacts") or [])}
                st = (name, vals.get(cid))
                if st not in seen:
                    seen.add(st)
                    if name and name.startswith("tx-") and st[0] != st[1] or (st[1] or "").startswith("tx-") and st[0] != st[1]:
                        torn.append(st)
            time.sleep(0.01)
    th = threading.Thread(target=watch, daemon=True); th.start()
    for k in range(20):
        p.execute("BEGIN; UPDATE players SET name = %s WHERE id = 121; UPDATE contacts SET value = %s WHERE id = %s; COMMIT;",
                  (f"tx-{k}", f"tx-{k}", cid))
        time.sleep(1)
    wait_ids("final state of 121", [121]); time.sleep(2); stop.set(); th.join()
    step("torn transaction states observed", torn=len(torn), distinct_states=len(seen), examples=torn[:5])
    REC["torn_states"] = len(torn)


def case_c6_truncate():
    p, m = pg().cursor(), my().cursor()
    p.execute("DROP TABLE IF EXISTS verif_copy; CREATE TABLE verif_copy AS SELECT * FROM verifications")
    p.execute("TRUNCATE verifications"); step("PG TRUNCATE verifications (third level)")
    wait_all("after PG TRUNCATE", timeout=180, stable=90)
    p.execute("INSERT INTO verifications SELECT * FROM verif_copy"); step("verifications re-inserted")
    wait_all("after re-insert", timeout=600, stable=120)
    m.execute("DROP TABLE IF EXISTS bets_copy"); m.execute("CREATE TABLE bets_copy AS SELECT * FROM bets")
    m.execute("TRUNCATE bets"); step("MySQL TRUNCATE bets")
    wait_all("after MySQL TRUNCATE", timeout=180, stable=90)
    m.execute("INSERT INTO bets SELECT * FROM bets_copy"); step("bets re-inserted")
    wait_all("after re-insert", timeout=900, stable=180)


def case_c7_parent_reinsert():
    p = pg().cursor(); c = coll(A.coll)
    p.execute("SELECT id, name, tier, bio FROM players WHERE id = 131"); row = p.fetchone()
    p.execute("DELETE FROM players WHERE id = 131"); step("parent 131 deleted, children kept")
    t0 = time.time()
    while time.time() - t0 < 120 and c.find_one({"$or": [{"id": 131}, {"_id": 131}]}):
        time.sleep(0.5)
    gone = not c.find_one({"$or": [{"id": 131}, {"_id": 131}]})
    REC["checks"].append({"check": "document removed", "ok": gone, "seconds": round(time.time() - t0, 1)}); step("document removed", ok=gone)
    p.execute("INSERT INTO players VALUES (%s,%s,%s,%s)", row); step("parent 131 re-inserted")
    wait_ids("re-inserted parent shows its children again", [131])


def case_b4_three_level():
    p = pg().cursor()
    x = first_contact(141, with_verif=True)
    p.execute("UPDATE contacts SET player_id = 142 WHERE id = %s", (x,)); step("b moves to another parent with its c", contact=x)
    wait_ids("b move: old and new parent", [141, 142])
    x = first_contact(143, with_verif=True)
    p.execute("BEGIN; UPDATE contacts SET id = 70000001 WHERE id = %s; UPDATE verifications SET contact_id = 70000001 WHERE contact_id = %s; COMMIT;", (x, x))
    step("b primary key change, c follows in the same transaction", contact=x)
    wait_ids("b rekey with c", [143])
    x = first_contact(144, with_verif=True)
    p.execute("UPDATE contacts SET id = 70000002 WHERE id = %s", (x,)); step("b primary key change, c left on the old key", contact=x)
    wait_ids("b rekey, orphaned c leaves", [144])
    x = first_contact(145, with_verif=True); y = first_contact(146)
    p.execute("UPDATE verifications SET contact_id = %s WHERE contact_id = %s", (y, x)); step("c moves to a b under another parent", frm=x, to=y)
    wait_ids("c move", [145, 146])
    x = first_contact(147, with_verif=True)
    p.execute("UPDATE contacts SET deleted_at = now() WHERE id = %s", (x,)); step("b soft-deleted with c", contact=x)
    wait_ids("b soft delete", [147])
    p.execute("UPDATE contacts SET deleted_at = NULL WHERE id = %s", (x,)); step("b undeleted")
    wait_ids("b undelete brings c back", [147])
    p.execute("INSERT INTO verifications VALUES (70000010, 70000011, 'link')"); step("c arrives before its b")
    time.sleep(2)
    p.execute("INSERT INTO contacts VALUES (70000011, 148, 'email', 'late-b@example.com', NULL)"); step("b inserted")
    wait_ids("c before b", [148])
    x = first_contact(149, with_verif=True)
    p.execute("SELECT * FROM contacts WHERE id = %s", (x,)); row = p.fetchone()
    p.execute("DELETE FROM contacts WHERE id = %s", (x,)); step("b hard-deleted, c kept", contact=x)
    wait_ids("b hard delete", [149])
    p.execute("INSERT INTO contacts VALUES (%s,%s,%s,%s,%s)", row); step("b re-inserted")
    wait_ids("b re-insert brings c back", [149])
    x = first_contact(150, with_verif=True)
    p.execute("DELETE FROM verifications WHERE contact_id = %s", (x,)); step("c deleted")
    wait_ids("c delete", [150])


def case_a1_bigtx():
    """Large source transactions with only probes running; then the same with a kill -9 a few seconds in (C8)."""
    ld = Load(0, 300, "a1")
    time.sleep(20)
    m, p = my().cursor(), pg().cursor()
    t = time.time(); m.execute("UPDATE bets SET amount = amount + 1"); step("MySQL: one transaction updating every bet", rows=m.rowcount, commit_s=round(time.time() - t, 1))
    t = time.time(); p.execute("UPDATE contacts SET value = 'u' || id"); step("PG: one transaction updating every contact", rows=p.rowcount, commit_s=round(time.time() - t, 1))
    wait_all("big transactions applied", timeout=1500, stable=300)
    m.execute("UPDATE bets SET amount = amount + 1"); step("C8: another all-bets transaction")
    p.execute("UPDATE contacts SET value = 'v' || id")
    time.sleep(3); out = kill_restart(); step("C8: kill -9 3 s after commit, restart after 10 s", out=out[-200:])
    wait_all("after kill during big transaction", timeout=1800, stable=300)
    ld.wait()


def case_b3a_pause():
    ld = Load(A.rate, 300, "b3a")
    time.sleep(30); step("pause", out=str(pause())[-300:])
    time.sleep(10); step("state while paused", state=state())
    time.sleep(170); step("resume", out=str(resume())[-300:])
    ld.wait()
    wait_all("after pause and resume", timeout=900, stable=180)


def deploy(variant):
    """Redeploy the pipeline logic: variant 'wrong' keeps soft-deleted contacts, 'right' is the original,
    'vip' adds the players.vip column."""
    if A.system == "ts":
        wd = os.path.join(HERE, "ts", f"work-{variant}")
        sh(f"rm -rf {wd}; cp -r ts/work {wd}")
        f = os.path.join(wd, "pipeline", "player_360.tap.yml"); s = open(f).read()
        if variant == "wrong":
            s = s.replace("""expr: "op == 'd' ? before.deleted_at == null : after.deleted_at == null\"""", 'expr: "true"')
        open(f, "w").write(s)
        A.ts_work = wd
        # A changed pipeline is refused on a live run; the documented route is stop (clears state), apply, start.
        out = ts_cli("stop player_360 -y", "apply", "start player_360 -y", timeout=900)
        return out[-600:]
    if A.system == "flink":
        for j in flink_jobs():
            if j["state"] in ("RUNNING", "RESTARTING", "CREATED", "INITIALIZING"):
                sh(f"curl -fsS -X PATCH '127.0.0.1:8081/jobs/{j['jid']}?mode=cancel'")
        time.sleep(5)
        src = open(os.path.join(HERE, "flink", "job-default-materialize.sql")).read()
        if variant == "wrong":
            src = src.replace("WHERE c.deleted_at IS NULL GROUP BY", "GROUP BY")
        if variant == "vip":
            src = src.replace("tier STRING, bio STRING, PRIMARY KEY", "tier STRING, bio STRING, vip BOOLEAN, PRIMARY KEY")
            src = src.replace("id INT, name STRING, tier STRING, bio STRING,\n", "id INT, name STRING, tier STRING, bio STRING, vip BOOLEAN,\n")
            src = src.replace("SELECT p.id, p.name, p.tier, p.bio,", "SELECT p.id, p.name, p.tier, p.bio, p.vip,")
        open(os.path.join(HERE, "flink", f"job-{variant}.sql"), "w").write(src)
        return sh(f"docker compose -f base.yml -f flink.yml exec -T jobmanager ./bin/sql-client.sh -f /job/job-{variant}.sql 2>&1 | tail -5")
    if A.system == "rw":
        src = open(os.path.join(HERE, "rw", "job.sql")).read()
        mv = src[src.index("CREATE MATERIALIZED VIEW"):]
        if variant == "wrong":
            mv = mv.replace('WHERE ct.deleted_at IS NULL GROUP BY', 'GROUP BY')
        if variant == "vip":
            mv = mv.replace("SELECT p.id, p.name, p.tier, p.bio,", "SELECT p.id, p.name, p.tier, p.bio, p.vip,")
        open(os.path.join(HERE, "rw", f"mv-{variant}.sql"), "w").write("DROP SINK IF EXISTS player_360_sink;\nDROP MATERIALIZED VIEW IF EXISTS player_360;\n" + mv)
        return sh(f"psql -h 127.0.0.1 -p 4566 -U root -d dev -v ON_ERROR_STOP=1 -f rw/mv-{variant}.sql 2>&1 | tail -5")


def case_b1b_wrong_logic():
    ld = Load(A.rate, 330, "b1b")
    time.sleep(20); step("deploy wrong logic (soft-deleted contacts kept)", out=str(deploy("wrong"))[-400:])
    time.sleep(120); wait_all("while the wrong logic runs (expected: wrong documents)", timeout=1, stable=0)
    step("deploy corrected logic", out=str(deploy("right"))[-400:])
    ld.wait()
    wait_all("after the corrected logic", timeout=1200, stable=240)


def case_b2_add_column():
    ld = Load(A.rate, 300, "b2")
    p = pg().cursor()
    time.sleep(20)
    p.execute("ALTER TABLE players ADD COLUMN vip BOOLEAN NOT NULL DEFAULT false"); step("PG: ALTER TABLE players ADD COLUMN vip")
    time.sleep(5)
    p.execute("UPDATE players SET vip = true WHERE id % 10 = 0"); step("PG: backfill vip for every tenth player", rows=p.rowcount)
    time.sleep(30)
    if A.system == "rw":
        step("RisingWave: ALTER TABLE players ADD COLUMN vip", out=rw_sql("ALTER TABLE players ADD COLUMN vip BOOLEAN")[-300:])
    if A.system == "ts":
        step("Tapstate: discover-schema crm", out=ts_cli("discover-schema crm")[-300:])
    step("redeploy the pipeline with vip in the document", out=str(deploy("vip"))[-400:])
    ld.wait()
    bench.PLAYER_EXTRA[:] = ["bio", "vip"]
    ok = wait_all("vip after the plain redeploy", timeout=600, stable=180)
    if not ok:
        step("refresh history the product's way", out=str(refresh_players())[-400:])
        wait_all("vip after refreshing history", timeout=1200, stable=240)
    bench.PLAYER_EXTRA[:] = ["bio"]


def refresh_players():
    if A.system == "flink":
        p = pg().cursor()
        p.execute("INSERT INTO dbz_signal VALUES (%s, 'execute-snapshot', '{\"data-collections\": [\"public.players\"], \"type\": \"incremental\"}')",
                  (f"snap-{int(time.time())}",))
        return "Debezium incremental snapshot of public.players requested"
    if A.system == "rw":
        mv = open(os.path.join(HERE, "rw", "mv-vip.sql")).read().split("\n", 2)[2]
        sql = ("DROP SINK IF EXISTS player_360_sink;\nDROP MATERIALIZED VIEW IF EXISTS player_360;\nDROP TABLE players;\n"
               "CREATE TABLE players (id INT PRIMARY KEY, name VARCHAR, tier VARCHAR, bio VARCHAR, vip BOOLEAN) FROM pg_src TABLE 'public.players';\n" + mv)
        open(os.path.join(HERE, "rw", "refresh.sql"), "w").write(sql)
        return sh("psql -h 127.0.0.1 -p 4566 -U root -d dev -v ON_ERROR_STOP=1 -f rw/refresh.sql 2>&1 | tail -5")
    if A.system == "ts":
        return ts_cli("stop player_360 -y", "start player_360 -y", timeout=900)


def case_c1c_minimal_pg():
    p = pg().cursor()
    p.execute("ALTER TABLE contacts REPLICA IDENTITY DEFAULT"); step("contacts REPLICA IDENTITY DEFAULT")
    x = first_contact(161)
    p.execute("UPDATE contacts SET player_id = 162 WHERE id = %s", (x,)); step("contact moves 161 -> 162 with only the key in the old image", contact=x)
    wait_ids("move under minimal image", [161, 162])
    x = first_contact(163)
    p.execute("UPDATE contacts SET deleted_at = now() WHERE id = %s", (x,)); step("soft delete under minimal image", contact=x)
    wait_ids("soft delete under minimal image", [163])
    x = first_contact(164)
    p.execute("DELETE FROM contacts WHERE id = %s", (x,)); step("hard delete under minimal image", contact=x)
    wait_ids("hard delete under minimal image", [164])
    p.execute("ALTER TABLE contacts REPLICA IDENTITY FULL"); step("contacts REPLICA IDENTITY FULL again")


def case_c2_minimal_mysql():
    m = my().cursor()
    m.execute("SET SESSION binlog_row_image = 'MINIMAL'"); step("MySQL session binlog_row_image MINIMAL")
    m.execute("SELECT id FROM bets WHERE player_id = 171 ORDER BY id LIMIT 1"); b = m.fetchone()
    if b:
        m.execute("UPDATE bets SET amount = amount + 100 WHERE id = %s", (b[0],)); step("amount update", bet=b[0])
    m.execute("SELECT id FROM bets WHERE player_id = 172 ORDER BY id LIMIT 1"); b = m.fetchone()
    if b:
        m.execute("UPDATE bets SET player_id = 173 WHERE id = %s", (b[0],)); step("bet moves 172 -> 173", bet=b[0])
    m.execute("SELECT id FROM bets WHERE player_id = 174 ORDER BY id LIMIT 1"); b = m.fetchone()
    if b:
        m.execute("DELETE FROM bets WHERE id = %s", (b[0],)); step("bet delete", bet=b[0])
    wait_ids("changes under MINIMAL row image", [171, 172, 173, 174])


def case_b3d_source_restart():
    ld = Load(A.rate, 240, "b3d")
    time.sleep(30); step("restart PostgreSQL", out=sh("docker restart bench-postgres-1"))
    time.sleep(60); step("restart MySQL", out=sh("docker restart bench-mysql-1"))
    ld.wait()
    wait_all("after source restarts", timeout=900, stable=180)


def case_b3d_slot_drop():
    c = pg().cursor()
    c.execute("SELECT slot_name, active_pid FROM pg_replication_slots"); slots = c.fetchall(); step("slots", slots=slots)
    dropped = []
    for name, pid in slots:
        for _ in range(20):
            c.execute("SELECT active_pid FROM pg_replication_slots WHERE slot_name = %s", (name,)); r = c.fetchone()
            if not r:
                break
            if r[0]:
                c.execute("SELECT pg_terminate_backend(%s)", (r[0],))
            try:
                c.execute("SELECT pg_drop_replication_slot(%s)", (name,)); dropped.append(name); break
            except Exception:
                time.sleep(0.05)
    for k in range(10):
        c.execute("UPDATE players SET name = %s WHERE id = %s", (f"gap-{k}", 181 + k))
    step("slot dropped by hand, then 10 updates on 181..190", dropped=dropped)
    time.sleep(30)
    c.execute("SELECT slot_name, active, confirmed_flush_lsn FROM pg_replication_slots"); step("slots 30 s later", slots=c.fetchall(), state=state())
    wait_ids("updates made right after the slot drop", list(range(181, 191)), timeout=180)


def case_b1a_oversize():
    p = pg().cursor()
    p.execute("UPDATE players SET bio = repeat('x', 17000000) WHERE id = 191"); step("17 MB bio on 191 (over the 16 MB BSON limit)")
    wait_ids("oversized row", [191], timeout=120)
    ok = healthy(); step("other changes still flowing", ok=ok, state=state())
    p.execute("UPDATE players SET bio = NULL WHERE id = 191"); step("bio set back to NULL")
    wait_ids("after removing the oversized value", [191], timeout=180)


def case_b3b_slot_invalidated():
    p = pg().cursor()
    step("pause", out=str(pause())[-300:]); time.sleep(10)
    for k in range(50):
        p.execute("UPDATE players SET name = %s WHERE id = %s", (f"lost-{k}", 201 + k))
    step("50 updates on 201..250 while paused")
    p.execute("ALTER SYSTEM SET max_slot_wal_keep_size = '64MB'"); p.execute("SELECT pg_reload_conf()")
    for _ in range(3):
        p.execute("INSERT INTO filler (pad) SELECT repeat('f', 1000) FROM generate_series(1, 100000)"); p.execute("CHECKPOINT")
    p.execute("SELECT slot_name, active, wal_status FROM pg_replication_slots"); step("slots after 300 MB of WAL", slots=p.fetchall())
    step("resume", out=str(resume())[-300:]); time.sleep(60)
    step("state after resume", state=state())
    wait_ids("updates made before the slot was lost", list(range(201, 251)), timeout=180)
    p.execute("ALTER SYSTEM RESET max_slot_wal_keep_size"); p.execute("SELECT pg_reload_conf()"); p.execute("TRUNCATE filler")


def case_b3c_binlog_purged():
    m = my().cursor()
    step("pause", out=str(pause())[-300:]); time.sleep(10)
    for k in range(50):
        m.execute("INSERT INTO bets VALUES (%s,%s,'Purged',3,%s)", (62_000_000 + k, 251 + k, bench.PROBE_BASE + dt.timedelta(days=2, seconds=k)))
    m.execute("FLUSH BINARY LOGS")
    for k in range(50, 60):
        m.execute("INSERT INTO bets VALUES (%s,%s,'Purged',3,%s)", (62_000_000 + k, 251 + k - 50, bench.PROBE_BASE + dt.timedelta(days=3, seconds=k)))
    m.execute("FLUSH BINARY LOGS"); m.execute("SHOW BINARY LOGS"); logs = m.fetchall()
    m.execute(f"PURGE BINARY LOGS TO '{logs[-1][0]}'"); step("60 bets on 251..300 while paused, binlogs purged", kept=logs[-1][0])
    step("resume", out=str(resume())[-300:]); time.sleep(60)
    step("state after resume", state=state())
    wait_ids("bets written into the purged binlogs", list(range(251, 301)), timeout=180)


ORDER = ["b1a_poison", "c1_toast", "c3_torn", "c6_truncate", "c7_parent_reinsert", "b4_three_level", "a1_bigtx",
         "b3a_pause", "b1b_wrong_logic", "b2_add_column", "c1c_minimal_pg", "c2_minimal_mysql", "b3d_source_restart",
         "b3d_slot_drop", "b1a_oversize", "b3b_slot_invalidated", "b3c_binlog_purged"]


def run_case(name):
    global REC
    REC = {"system": A.system, "case": name, "steps": [], "checks": [], "_t0": time.time(), "started": time.strftime("%FT%TZ", time.gmtime())}
    print(f"== {name}", flush=True)
    t0 = time.time()
    try:
        globals()["case_" + name]()
    except Exception as ex:
        step("case error", error=repr(ex)[:500], tb=traceback.format_exc()[-800:])
    REC["errors_in_logs"] = errors_since(t0)
    REC["state_end"] = state()
    try:
        ensure_healthy()
    except Exception as ex:
        step("health/recovery error", error=repr(ex)[:300])
    REC["seconds"] = round(time.time() - t0, 1); REC.pop("_t0")
    with open(os.path.join(A.out, f"{name}.json"), "w") as f:
        json.dump(REC, f, indent=1, default=str)
    print(f"== {name} done in {REC['seconds']} s: checks ok {sum(c['ok'] for c in REC['checks'])}/{len(REC['checks'])}, after: {REC.get('after')}", flush=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cases", nargs="+")
    ap.add_argument("--system", required=True)
    ap.add_argument("--coll", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--rate", type=float, default=15)
    A = ap.parse_args()
    A.ts_work = "ts/work"
    os.makedirs(A.out, exist_ok=True)
    for c in (ORDER if A.cases == ["all"] else A.cases):
        run_case(c)
