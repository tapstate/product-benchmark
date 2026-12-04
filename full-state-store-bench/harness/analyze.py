#!/usr/bin/env python3
"""Turn results/<system>/*.json into the markdown tables of the report."""
import glob, json, os, sys

ROOT = sys.argv[1] if len(sys.argv) > 1 else "results"
SYSTEMS = [("ts", "Tapstate 0.9.0"), ("flink", "Debezium + Kafka + Flink SQL"), ("rw", "RisingWave 3.1.2")]


def load(p):
    try:
        return json.load(open(p))
    except Exception:
        return None


def f(x, n=2):
    return "–" if x is None else (f"{x:.{n}f}" if isinstance(x, float) else str(x))


def steps(sysdir):
    out = []
    for p in glob.glob(f"{sysdir}/step-*.json") + glob.glob(f"{sysdir}/extra/step-*.json"):
        d = load(p)
        if d and not d.get("kill"):
            out.append(d)
    return sorted(out, key=lambda d: (d["rate_offered"], d["applied_per_s"]))


def held(d):
    l = d["latency"]
    p99 = max(l["name"]["p99"] or 1e9, l["bet"]["p99"] or 1e9)
    a, b = d["latency_first_half_p50"], d["latency_second_half_p50"]
    growing = any((b[k] or 0) > 2 * max(a[k] or 0, 0.5) for k in a)
    return p99 <= 5 and not growing


def recovery(d):
    k = d.get("kill") or {}
    if not k:
        return None
    t_kill, t_up = k["killed_at_s"], k["restarted_at_s"]
    tl = d["probe_timeline"]
    pre = [lat for kind in tl for t, lat in tl[kind] if t < t_kill - 1 and lat is not None]
    base = sorted(pre)[int(0.99 * (len(pre) - 1))] if pre else 1
    thr = max(2.0, 2 * base)
    worst = max((lat or 0) for kind in tl for t, lat in tl[kind] if t >= t_kill - 5)
    # first moment after the kill from which every probe on both paths is back under the threshold
    events = sorted((t, lat) for kind in tl for t, lat in tl[kind] if t >= t_kill)
    back = None
    for i, (t, lat) in enumerate(events):
        if all(l is not None and l < thr for _, l in events[i:]):
            back = t + (lat or 0); break
    return {"killed_at_s": t_kill, "restarted_at_s": t_up, "worst_probe_latency_s": round(worst, 1),
            "back_to_normal_after_kill_s": round(back - t_kill, 1) if back else None, "threshold_s": round(thr, 2)}


def main():
    rows = {}
    for key, name in SYSTEMS:
        sd = f"{ROOT}/{key}"
        if not os.path.isdir(sd):
            continue
        r = rows[key] = {"name": name}
        r["initial"] = load(f"{sd}/initial-load-wall.json")
        r["corr"] = load(f"{sd}/correctness.json")
        r["steps"] = steps(sd)
        r["burst"] = load(f"{sd}/burst.json")
        r["kill"] = load(f"{sd}/extra/kill.json") or load(f"{sd}/kill.json")
        r["kill_before"] = load(f"{sd}/extra/check-before-kill.json") or load(f"{sd}/check-after-burst.json")
        r["kill_after"] = load(f"{sd}/extra/check-after-kill.json") or load(f"{sd}/check-after-kill.json")
        r["idle"] = [json.loads(l) for l in open(f"{sd}/idle-stats.jsonl")] if os.path.exists(f"{sd}/idle-stats.jsonl") else []
        r["checks"] = {os.path.basename(p): load(p) for p in sorted(glob.glob(f"{sd}/check-*.json"))}

    print("## Steady load steps\n")
    print("| System | offered/s | applied/s | name p50 / p99 s | bet p50 / p99 s | held | Mongo ops per applied event | engine CPU p50 % | mongod CPU p50 % |")
    print("|---|---:|---:|---|---|---|---:|---:|---:|")
    for key, r in rows.items():
        for d in r["steps"]:
            l = d["latency"]; m = d["mongo_ops_per_s"]
            ops = sum(m[k] for k in ("insert", "query", "update", "delete", "getmore", "command"))
            per = ops / d["applied_per_s"] if d["applied_per_s"] else None
            c = d["containers"]
            eng = sum((v["cpu_p50"] or 0) for n, v in c.items() if not any(s in n for s in ("mongo", "mysql", "postgres", "gateway")))
            print(f"| {r['name']} | {f(d['rate_offered'],0)} | {f(d['applied_per_s'],0)} | {f(l['name']['p50'])} / {f(l['name']['p99'])} | "
                  f"{f(l['bet']['p50'])} / {f(l['bet']['p99'])} | {'yes' if held(d) else 'no'} | {f(per,1)} | {f(eng,0)} | "
                  f"{f((c.get('bench-mongo-1') or {}).get('cpu_p50'),0)} |")
    print("\n## Initial load, burst, kill -9\n")
    print("| System | initial load (140k rows) s | correctness cases | burst events | burst drained at /s | kill: worst probe latency s | kill: back to normal after s | kill: new mismatches |")
    print("|---|---:|---|---:|---:|---:|---:|---|")
    for key, r in rows.items():
        b = r["burst"] or {}; rc = recovery(r["kill"]) if r["kill"] else None
        before, after = r["kill_before"], r["kill_after"]
        new = None
        if before and after:
            nb = set(x for v in before.get("bad_ids", {}).values() for x in v)
            na = set(x for v in after.get("bad_ids", {}).values() for x in v)
            new = f"{len(na - nb)} new players wrong ({after['mismatches']})" if (na - nb) else "none"
        print(f"| {r['name']} | {f((r['initial'] or {}).get('initial_load_s'),0)} | {(r['corr'] or {}).get('passed')}/{(r['corr'] or {}).get('total')} | "
              f"{b.get('events')} | {f(b.get('processed_rate'),0)} | {f((rc or {}).get('worst_probe_latency_s'))} | "
              f"{f((rc or {}).get('back_to_normal_after_kill_s'))} | {new} |")
    print("\n## Failed correctness cases\n")
    for key, r in rows.items():
        for c in (r["corr"] or {}).get("cases", []):
            if not c["ok"]:
                print(f"- {r['name']}: {c['case']}")
    print("\n## Residual mismatches after each check\n")
    for key, r in rows.items():
        for n, d in r["checks"].items():
            if d:
                bad = {k: v for k, v in d["mismatches"].items() if v}
                print(f"- {r['name']} {n}: {'exact' if d['ok'] else bad}")
    print("\n## Idle footprint (after initial load)\n")
    print("| System | container | CPU % | memory MiB |")
    print("|---|---|---:|---:|")
    for key, r in rows.items():
        for j in r["idle"]:
            print(f"| {r['name']} | {j['Name']} | {j['CPUPerc']} | {j['MemUsage'].split('/')[0].strip()} |")


if __name__ == "__main__":
    main()
