"""ab_table.py RUN_DIR...: one row per run.sh result dir (<env>---LABEL) and the median and min–max per image.

Per run: image tag and patched commit (LABEL/server.json), B seconds (startToMatchSeconds), verify, srsOk, and, from
the store probe's `top` totals over the replay, srs_events update and insert statements and their store milliseconds
per 1,000 events, and the store's aborted transactions.
    python3 -I ab_table.py ~/copybench/results/<env>---b_medium_{k,i,r}{1,2,3}
"""
import collections, json, os, statistics, sys

rows, by = [], collections.defaultdict(list)
for run in sys.argv[1:]:
    label = os.path.basename(run.rstrip("/")).split("---")[-1]
    s = json.load(open(os.path.join(run, label, "summary.json")))
    srv = json.load(open(os.path.join(run, label, "server.json")))
    A, Z = s["startEpochMs"], s["matchEpochMs"]
    ss = [json.loads(l) for l in open(os.path.join(run, "nodes/store/probe", label, "ss.jsonl")) if l.startswith("{")]
    a = min(ss, key=lambda x: abs(x["t"] - A))
    z = min(ss, key=lambda x: abs(x["t"] - Z))

    def d(op, f):
        return (((z["top"].get("srs_events") or {}).get(op) or {}).get(f, 0)) - (((a["top"].get("srs_events") or {}).get(op) or {}).get(f, 0))

    upd, ins = d("update", "count"), d("insert", "count")
    # top's insert count is per command; its time and the event count give the cost per event
    ms_per_k = (d("update", "time") + d("insert", "time")) / 1000 / (s["params"]["backlog"] / 1000)
    aborted = z["transactions"]["totalAborted"] - a["transactions"]["totalAborted"]
    tag = srv["imageTag"].split(":")[-1]
    rows.append((label, tag, (srv.get("patchedCommit") or "")[:10], s["startToMatchSeconds"], s["verify"], s["srsOk"], upd, ins, ms_per_k, aborted))
    by[tag].append(s["startToMatchSeconds"])

print("| run | image | patched commit | B s | verify | srsOk | srs_events update stmts | insert cmds | store ms / 1k events | aborted txns |")
print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
for r in rows:
    print(f"| {r[0]} | {r[1]} | {r[2]} | {r[3]:.1f} | {r[4]} | {r[5]} | {r[6]:,} | {r[7]:,} | {r[8]:.1f} | {r[9]:,} |")
print()
for tag, v in by.items():
    print(f"{tag}: n={len(v)} median {statistics.median(v):.1f} s, min–max {min(v):.1f}–{max(v):.1f} s")
