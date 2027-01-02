"""final_table.py --order STEP,STEP... RUN_DIR...: the final stacked campaign's tables from run result dirs
(<env>---LABEL).

A B run's step is the prefix of its label (b_<size>_<STEP><round>, the label prefixes of final.sh's STEPS); --order
lists every step in stack order, the base step (e.g. main) first, and a B run whose label matches no step stops the
script. All B runs of a step must share one configuration: image tag, server.json's javaToolOptions (the heap setting
included) and the source node's effective batch in plan.json; a step whose runs differ stops the script. A runs (path
A) are labelled a_*.

Each run gets checks; a run that fails any of them is listed under "Excluded runs" with the failed checks and left out
of every median, ratio and change. Both paths need a quiet.json whose verdicts right before the timer are all quiet
(rig/wait-quiet.sh; a run without one fails). A needs verify.json passed and direct.json concurrency 4 x batch 1024.
B needs verify PASS, srsOk, no ring advance during the prewrite, the ring advanced by the backlog, plan.json holding
exactly the source node src_* with [1, the source batch of summary.json (1024 without it)] and serve.output with
[4, 1024], and exactly backlog update statements on the target collection (targetWrites.namespace, the top command's
count; the server-wide opcounters also count mongod's own writes such as the 300 s logical session refresh). A run
recorded before targetWrites.namespace existed shows that check as SKIPPED.

Tables, in order:
- B runs: step, the image's commit (patched commit, or the revision label of a full build), B seconds
  (startToMatchSeconds), verify, srsOk, start -> ready -> resume -> first SRS append (the first srs-timeline.jsonl
  sample whose ring sequences grew), startup (server start -> first append), replay (first append -> target caught
  up), quiet wait (the whole wait, first node to confirmation; NOT quiet when a node gave up).
- A runs: elapsedSeconds, verify, untimed preparation (direct launch -> timer start), quiet wait; then the median of
  the accepted A runs and their rate, ops / elapsedSeconds.
- Steps: per step of --order, its configuration and, over its accepted runs: median and min-max of B, startup and
  replay; B / A and replay / A (B median / A median); Copy's share of the direct rate, 100 x median B rate / median A
  rate, on the replay rate (backlog / replay) and on the total rate (backlog / B seconds); the change of the median
  replay and total rates over the previous step and over the base step, 100 x (rate / earlier rate - 1) in %
  (positive = faster; a step without accepted runs is skipped as previous); and the median and min-max CPU-seconds
  of the Tapstate server over the timed phase.
- Checks: per run the timed total, startup, replay, ops/s, quiet wait and each check.
- Excluded runs.
- Resources: per run and process (copybench, the Tapstate server, the source, store and target mongod) over the timed
  phase of phases.jsonl (A: direct; B: replay, server start to target caught up, so startup included): CPU p50, mean
  and p95 in vCPUs, CPU-seconds (each sample's rate times the time since that pid's previous sample), peak RSS and the
  last VmHWM (the process's lifetime peak) in MiB, samples, from sample-<role>.jsonl. A process without samples in
  the phase is left out (the server during A); on B's runtime, copybench is the harness's await-writes poller. A
  process with more than one pid in the phase stops the script.
Exits 1, after the tables, when a step of --order has no accepted run.
    python3 -I final_table.py --order fb,fs,f1,f2,f4,f5,f3,fc ~/copybench/results/<env>---{a_medium_fd,b_medium_f{b,s,1,2,4,5,3,c}}{1,2,3}
"""
import collections, json, math, os, re, statistics, sys

PROCS = (("runtime", "java:copybench.jar"), ("runtime", "java:tapstate.jar"), ("source", "mongod"), ("store", "mongod"),
         ("target", "mongod"))
med = statistics.median
f1 = lambda v: "-" if v is None else f"{v:.1f}"


def quiet(run, label):
    """(text, all quiet right before the timer) of the run's quiet.json; ("-", False) without one."""
    path = os.path.join(run, label, "quiet.json")
    if not os.path.exists(path): return "-", False
    q = json.load(open(path))
    if isinstance(q, list):  # the first version kept only the confirming readings
        ok = all(x["quiet"] for x in q)
        return f"≥{max(x['waitMs'] for x in q) / 1000:.1f}{'' if ok else ' NOT quiet'}", ok
    ok = all(x["quiet"] for x in q["atTimer"])
    return f"{q['waitMs'] / 1000:.1f}{'' if ok else ' NOT quiet'}", ok

def pct(values, p):
    """Nearest-rank percentile, as rig/sample_summary.py."""
    v = sorted(values)
    return v[max(0, math.ceil(p / 100 * len(v)) - 1)]

def resources(run, label, phase, timed):
    """{(role, name): (p50, mean, p95 vCPUs, CPU-seconds, peak RSS MiB, last HWM MiB, samples)} over the phase for each
    process of PROCS with samples in it; the timed process (role, name) must be among them."""
    ph = next(json.loads(l) for l in open(os.path.join(run, label, "phases.jsonl")) if json.loads(l)["phase"] == phase)
    out = {}
    for role, name in PROCS:
        last, inside = {}, collections.defaultdict(list)
        for line in open(os.path.join(run, label, f"sample-{role}.jsonl")):
            x = json.loads(line)
            for p in x.get("procs", []):
                if p["name"] != name: continue
                before, last[p["pid"]] = last.get(p["pid"]), x["t"]
                if not ph["start"] <= x["t"] <= ph["end"] or p["cpu_pct"] is None: continue
                # cpu_pct is the rate since this pid's previous sample.
                if before is None: raise SystemExit(f"{run}: {role} {name} pid {p['pid']} has a rate but no previous sample")
                inside[p["pid"]].append((p, (x["t"] - before) / 1000))
        if len(inside) > 1: raise SystemExit(f"{run}: {role} {name} has pids {sorted(inside)} in phase {phase}")
        for ps in inside.values():
            cpu = [p["cpu_pct"] / 100 for p, _ in ps]
            out[(role, name)] = (pct(cpu, 50), statistics.mean(cpu), pct(cpu, 95), sum(c * dt for c, (_, dt) in zip(cpu, ps)),
                                 max(p["rss_mib"] for p, _ in ps), ps[-1][0]["hwm_mib"], len(ps))
    if timed not in out: raise SystemExit(f"{run}: no {timed[1]} samples in phase {phase}")
    return out


if len(sys.argv) < 4 or sys.argv[1] != "--order":
    raise SystemExit(__doc__)
ORDER = sys.argv[2].split(",")
if len(set(ORDER)) != len(ORDER) or "" in ORDER: raise SystemExit(f"--order {sys.argv[2]}: empty or repeated step")


def step_of(label):
    """The --order step whose label prefix b_<size>_<step><round> matches, the longest if several do."""
    rest = label.split("_", 2)[2]
    hits = [p for p in ORDER if re.fullmatch(re.escape(p) + r"\d+", rest)]
    if not hits: raise SystemExit(f"{label}: matches no step of --order {','.join(ORDER)}")
    return max(hits, key=len)


b_rows, a_rows, checks, res, config = [], [], [], [], {}
for run in sys.argv[3:]:
    label = os.path.basename(run.rstrip("/")).split("---")[-1]
    s = json.load(open(os.path.join(run, label, "summary.json")))
    qtext, qok = quiet(run, label)
    if s.get("path") == "direct":
        d = json.load(open(os.path.join(run, label, "direct.json")))
        v = json.load(open(os.path.join(run, label, "verify.json")))
        c = {"quiet": (qok, qtext), "verify": (v["passed"] is True, v["passed"]),
             "concurrency x batch": ([d["concurrency"], d["batch"]] == [4, 1024], f"{d['concurrency']} x {d['batch']}")}
        ok = all(x[0] for x in c.values())
        a_rows.append(dict(label=label, s=d["elapsedSeconds"], verify=v["passed"], prep=s["direct"].get("preparationSeconds"),
                           quiet=qtext, rate=s["direct"]["ops"] / d["elapsedSeconds"], ok=ok))
        checks.append((label, "A", d["elapsedSeconds"], None, None, d["opsPerSecond"], qtext, c, ok))
        res.append((label, "A", resources(run, label, "direct", ("runtime", "java:copybench.jar"))))
        continue
    srv = json.load(open(os.path.join(run, label, "server.json")))
    A, Z = s["startEpochMs"], s["matchEpochMs"]
    T = [json.loads(l) for l in open(os.path.join(run, label, "srs-timeline.jsonl"))]
    T = [x for x in T if A - 2000 <= x["t"] <= Z + 500]
    cap = lambda x: sum(x["rings"].values())
    first = next(x for x in T if cap(x) > cap(T[0]))["t"]
    step, n, sb = step_of(label), s["params"]["backlog"], s["parallelism"].get("sourceBatch", 1024)
    nodes = json.load(open(os.path.join(run, label, "plan.json")))["plan"]["nodes"]
    src_batch = [x["batch"]["maxRecords"] for x in nodes if x["node"].startswith("src_")]
    key = (srv["imageTag"].split(":")[-1], srv.get("javaToolOptions") or "default", src_batch)
    if config.setdefault(step, (key, label))[0] != key:
        raise SystemExit(f"step {step}: {label} runs {key}, but {config[step][1]} ran {config[step][0]}")
    got = sorted([x["node"].startswith("src_"), x["effective"], x["batch"]["maxRecords"]] for x in nodes)
    plan_ok = got == [[False, 4, 1024], [True, 1, sb]] and any(x["node"] == "serve.output" for x in nodes)
    ev = json.load(open(os.path.join(run, label, "srs-evidence.json")))
    ns = s["targetWrites"].get("namespace")
    c = {"quiet": (qok, qtext), "verify": (s["verify"] == "PASS", s["verify"]), "srsOk": (s["srsOk"] is True, s["srsOk"]),
         "prewrite advance": (ev["advancedDuringPrewrite"] == [], ev["advancedDuringPrewrite"]),
         "replay advance": (ev["advancedDuringReplay"] == n, ev["advancedDuringReplay"]),
         "plan": (plan_ok, f"{[x['node'] for x in nodes]} -> {got}"),
         "target collection updates": (True, f"SKIPPED, not recorded (server-wide {s['targetWrites']['opcounters']['update']})")
         if ns is None else (ns["update"] == n, f"{ns['update']} (server-wide {s['targetWrites']['opcounters']['update']})")}
    ok = all(x[0] for x in c.values())
    r = resources(run, label, "replay", ("runtime", "java:tapstate.jar"))
    replay = (Z - first) / 1000
    b_rows.append(dict(label=label, step=step, commit=(srv.get("patchedCommit") or srv.get("baseRevision") or "")[:9],
                       s=s["startToMatchSeconds"], verify=s["verify"], srs=s["srsOk"], ready=s["startToReadyMs"] / 1000,
                       resume=s["readyToResumeMs"] / 1000, append=(first - s["resumeEpochMs"]) / 1000,
                       startup=(first - A) / 1000, replay=replay, quiet=qtext, rrate=n / replay,
                       trate=n / s["startToMatchSeconds"], cpus=r[("runtime", "java:tapstate.jar")][3], ok=ok))
    checks.append((label, step, s["startToMatchSeconds"], (first - A) / 1000, replay, s["opsPerSecond"], qtext, c, ok))
    res.append((label, step, r))

print("| run | step | commit | B s | verify | srsOk | start→ready | ready→resume | resume→first append | startup | replay "
      "| quiet wait s |")
print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
for x in b_rows:
    print(f"| {x['label']} | {x['step']} | {x['commit']} | {x['s']:.1f} | {x['verify']} | {x['srs']} | {x['ready']:.1f} "
          f"| {x['resume']:.1f} | {x['append']:.1f} | {x['startup']:.1f} | {x['replay']:.1f} | {x['quiet']} |")
a_ok = [x for x in a_rows if x["ok"]]
if a_rows:
    print("\n| A run | elapsed s | verify | preparation s | quiet wait s |\n| --- | --- | --- | --- | --- |")
    for x in a_rows:
        print(f"| {x['label']} | {x['s']:.1f} | {x['verify']} | {f1(x['prep'])} | {x['quiet']} |")
if a_ok:
    am, ar = med(x["s"] for x in a_ok), med(x["rate"] for x in a_ok)
    print(f"\nA median of {len(a_ok)} accepted runs {am:.1f} s (min–max {min(x['s'] for x in a_ok):.1f}–"
          f"{max(x['s'] for x in a_ok):.1f}), rate median {ar:.0f} ops/s")
else:
    print("\nNo accepted A run: no ratio or share to A.")
print("\n| step | image | JVM options | source batch | accepted / runs | B median (min–max) | startup median (min–max) "
      "| replay median (min–max) | B / A | replay / A | Copy share, replay rate | Copy share, total rate "
      "| replay rate vs previous | total rate vs previous | replay rate vs base | total rate vs base "
      "| server CPU-s median (min–max) |")
print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
mm = lambda v: f"{med(v):.1f} ({min(v):.1f}–{max(v):.1f})"
prev = base = None
missing = []
for step in ORDER:
    runs = [x for x in b_rows if x["step"] == step]
    if not runs: raise SystemExit(f"step {step} of --order has no run among the given dirs")
    (img, opts, batch), _ = config[step]
    v = [x for x in runs if x["ok"]]
    head = f"| {step} | {img} | {opts} | {batch} | {len(v)} / {len(runs)} |"
    if not v:
        missing.append(step)
        print(head + " - |" * 12)
        continue
    cur = (med(x["rrate"] for x in v), med(x["trate"] for x in v))
    ratio = (f"{med(x['s'] for x in v) / am:.2f}", f"{med(x['replay'] for x in v) / am:.2f}", f"{100 * cur[0] / ar:.1f}%",
             f"{100 * cur[1] / ar:.1f}%") if a_ok else ("-",) * 4
    change = lambda now, before: f"{100 * (now / before - 1):+.1f}%"
    changes = (change(cur[0], prev[0]), change(cur[1], prev[1])) if prev else ("-", "-")
    changes += (change(cur[0], base[0]), change(cur[1], base[1])) if base and step != ORDER[0] else ("-", "-")
    print(f"{head} {mm([x['s'] for x in v])} | {mm([x['startup'] for x in v])} | {mm([x['replay'] for x in v])} | "
          f"{' | '.join(ratio)} | {' | '.join(changes)} | {mm([x['cpus'] for x in v])} |")
    prev = cur
    if step == ORDER[0]: base = cur
print("\n| run | step | total s | startup s | replay s | ops/s | quiet wait s | checks |")
print("| --- | --- | --- | --- | --- | --- | --- | --- |")
for label, step, total, st, rp, ops, qt, c, ok in checks:
    detail = ", ".join(f"{k} {'' if good else 'FAIL '}{shown}" for k, (good, shown) in c.items())
    print(f"| {label} | {step} | {total:.1f} | {f1(st)} | {f1(rp)} | {ops:.0f} | {qt} | {'PASS' if ok else 'FAIL'} ({detail}) |")
bad = [(label, step, [k for k, (good, _) in c.items() if not good]) for label, step, *_, c, ok in checks if not ok]
print("\nExcluded runs (left out of every median, ratio and change):" + ("" if bad else " none"))
for label, step, failed in bad:
    print(f"- {label} ({step}): failed {', '.join(failed)}")
print("\n| run | step | process | CPU p50 / mean / p95 vCPU | CPU-s | peak RSS MiB | HWM MiB | samples |")
print("| --- | --- | --- | --- | --- | --- | --- | --- |")
for label, step, r in res:
    for (role, name), x in r.items():
        print(f"| {label} | {step} | {role} {name} | {x[0]:.2f} / {x[1]:.2f} / {x[2]:.2f} | {x[3]:.1f} | {x[4]:.0f} | {x[5]:.0f} | {x[6]} |")
if missing:
    print(f"\nsteps without an accepted run: {', '.join(missing)}", file=sys.stderr)
    sys.exit(1)
