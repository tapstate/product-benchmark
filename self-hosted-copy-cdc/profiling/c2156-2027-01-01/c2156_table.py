#!/usr/bin/env python3
"""Results tables of the #2156 campaign from c2156_record.py records.

Usage: python3 -I c2156_table.py --rig RIG_DIR [--results ROOT] RECORD...
  RIG_DIR   the harness's rig/ (its fill_results.py gives each run's per-process CPU and peak RSS over the replay)
  ROOT      where the run dirs are now (ROOT/<results dir name>/<label>), e.g. after pulling them; default: the
            record's resultsDir as written on the Bench Host
Prints Markdown: one row per group in ORDER, each cell the median (min-max) over the group's runs, or the single
value of a group run once; then the load commands per reload transaction by command name, and one row per run with
its image, harness, netem, process table and when the replay's first target write came (srs-timeline.jsonl in the run
dir, which must exist). A record missing a field fails: the records are checked when written.
Percentiles are histogram bucket upper bounds (ms), null above the last bound, shown as ">last".
"""
import argparse
import json
import os
import statistics
import sys

ORDER = ["A1", "A2", "A3", "A4", "A5", "A6", "A7", "B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8"]


def order(records):
    """The campaign's groups first, in ORDER, then any other group by name."""
    return ORDER + sorted({r["group"] for r in records} - set(ORDER))


def partitions(records, groups):
    """(label, runs) per group and env, in group order, then env in the order the env's first run started.

    A group run on two leases (different machine sets) must not mix them in one median, so each env gets its own row;
    the label names the env only then, so a group on one env keeps its plain name."""
    out = []
    for g in groups:
        by_env = {}
        for r in sorted((r for r in records if r["group"] == g), key=lambda r: r["timing"]["startEpochMs"]):
            by_env.setdefault(r["env"], []).append(r)
        out += [(g if len(by_env) == 1 else f"{g} @{e}", runs) for e, runs in by_env.items()]
    return out


FORK = "https://github.com/DaladaLee/tapstate"
HARNESS = "https://github.com/DaladaLee/product-benchmark"


def cell(values, fmt="{:.1f}"):
    """median (min-max) of the runs' values; '-' when every run has none."""
    vs = [v for v in values if v is not None]
    if not vs:
        return "-"
    if len(vs) == 1:
        return fmt.format(vs[0])
    return f"{fmt.format(statistics.median(vs))} ({fmt.format(min(vs))}–{fmt.format(max(vs))})"


# A run whose target stayed flat longer than this after the timer start is a late start: capture ran alone that long.
# The first target update came at +23.8 to +24.5 s in A1-A5 r1 (2027-01-01) and at +35.2 / +38.3 s in the 12-30 nb1 /
# nc1 runs, while the two 12-30 na1 runs wrote nothing until +429.3 s and +754.8 s. 120 s is three times the slowest
# overlapped start and under a third of the earliest late one.
LATE_START_S = 120


def run_dir(r, results):
    return os.path.join(results, os.path.basename(r["resultsDir"]), r["label"]) if results else \
        os.path.join(r["resultsDir"], r["label"])


def first_target_update_s(run, start_ms):
    """Seconds from the timer start to the replay's first target write.

    The baseline is targetUpdates in the last sample at or before the timer start, so writes before the timer (the
    initial snapshot) do not count; the first later sample above it is the replay's first write."""
    path = os.path.join(run, "srs-timeline.jsonl")
    base = None
    with open(path) as f:
        for line in f:
            x = json.loads(line)
            if x["t"] <= start_ms:
                base = x["targetUpdates"]
            elif base is None:
                raise SystemExit(f"{path}: the timeline starts after the timer start")
            elif x["targetUpdates"] > base:
                return (x["t"] - start_ms) / 1000
    raise SystemExit(f"{path}: targetUpdates never rises after the timer start")


def replay_start(first_s):
    return "late-start" if first_s > LATE_START_S else "overlapped"


def classes(firsts):
    """The runs' replay start classes with counts, e.g. 'overlapped ×2, late-start ×1'."""
    got = [replay_start(f) for f in firsts]
    return ", ".join(f"{k} ×{got.count(k)}" for k in ("overlapped", "late-start") if k in got)


def one_ring(r):
    rings = r["srsStore"]["rings"]
    if len(rings) != 1:
        raise SystemExit(f"{r['label']}: {len(rings)} SRS rings; the percentile columns assume one")
    return next(iter(rings.values()))


def ms(bound):
    return None if bound is None else bound * 1000


def pcts(runs, get):
    """p50/p95/p99 of a histogram in ms, each the median over the runs; an overflow bucket shows as '>'.

    A histogram without samples (V4's read-ahead batch reads when the ring store loaded nothing) also has null
    percentiles; those runs are left out, so a group where every run has none shows '-' instead of '>last'."""
    out = []
    for q in ("p50", "p95", "p99"):
        vals = [get(r)[q] for r in runs if get(r)["count"]]
        out.append(">last" if any(v is None for v in vals) else cell([ms(v) for v in vals], "{:g}"))
    return " / ".join(out)


def normal_append_mean_ms(r):
    """A3: the mean append of the batches that were not constructed (the histogram holds both kinds)."""
    a, d = r["srsStore"]["total"]["appendDuration"], r["bench"]["duplicateAppends"]
    return (a["sum"] * 1000 - d["appendMs"]) / (a["count"] - d["batches"])


def group_rows(parts, first):
    head = ["Group", "Build", "Condition", "Runs", "Replay start", "Total s", "Startup s", "Replay s", "ops/s", "GC pauses",
            "GC pause ms", "Reloads", "Reload ms", "Cmds per reload (mean)", "Append p50 / p95 / p99 ms",
            "Partition wait s", "readDurable batches", "Gap p50 / p95 / max", "Gap > 1024",
            "RA hits", "RA batch reads", "RA exact reads", "RA served / records", "RA invalidations (write/unreadable)",
            "RA unused payload B", "RA payload B (all rings)", "RA batch read p95 ms", "Dup: net append mean ms / normal batch mean ms"]
    rows = ["| " + " | ".join(head) + " |", "|" + " --- |" * len(head)]
    for g, runs in parts:
        r0, t = runs[0], lambda k: [r["timing"][k] for r in runs]
        tot = lambda k: [r["srsStore"]["total"][k] for r in runs]
        ra = [r["srsStore"]["total"]["readAhead"] for r in runs]
        gap = [r["bench"]["sequenceGap"] for r in runs]
        has_ra = r0["build"] == "V4"
        rag = lambda k: cell([x[k] for x in ra], "{:.0f}") if has_ra else "-"
        dup = "-"
        if r0["dupEvery"] is not None:
            dup = (cell([r["bench"]["duplicateAppends"]["netMs"]["mean"] for r in runs], "{:.2f}") + " / "
                   + cell([normal_append_mean_ms(r) for r in runs], "{:.2f}"))
        rows.append("| " + " | ".join([
            g, r0["build"], r0["condition"] + ("" if r0["ring"] == 1024 else f", ring {r0['ring']}"), str(len(runs)),
            classes(first[r["label"]] for r in runs), cell(t("totalS")), cell(t("startupS")), cell(t("replayS")), cell(t("opsPerSecond"), "{:.0f}"),
            cell([r["gc"]["pauses"] for r in runs], "{:.0f}"), cell([r["gc"]["pauseMs"] for r in runs]),
            cell(tot("loads"), "{:.0f}"), cell(tot("loadTimeMs"), "{:.0f}"),
            cell([x["loadRoundTrips"]["sum"] / x["loadRoundTrips"]["count"] if x["loadRoundTrips"]["count"] else None
                  for x in (r["srsStore"]["total"] for r in runs)], "{:.2f}"),
            pcts(runs, lambda r: one_ring(r)["appendDuration"]),
            cell([w / 1000 for w in tot("partitionWaitMs")]),
            cell([(r["bench"]["readDurable"] or NO_DURABLE_READS)["batches"] for r in runs], "{:.0f}"),
            " / ".join(cell([x[k] for x in gap], "{:.0f}") for k in ("p50", "p95", "max")),
            cell([x["over1024"] for x in gap], "{:.4f}"),
            rag("hits"), rag("batchReads"), rag("exactReads"),
            cell([x["served"] / x["records"] if x["records"] else None for x in ra], "{:.3f}") if has_ra else "-",
            (cell([x["invalidations"].get("write", 0) for x in ra], "{:.0f}") + " / "
             + cell([x["invalidations"].get("unreadable", 0) for x in ra], "{:.0f}")) if has_ra else "-",
            rag("unusedPayloadBytes"), rag("payloadBytes"),
            pcts(runs, lambda r: one_ring(r)["readAhead"]["duration"]).split(" / ")[1] if has_ra else "-",
            dup]) + " |")
    return rows


# A run without SRS_LOAD_COMMANDS or SRS_READ_DURABLE lines had no load or no durable read at all
# (c2156_record.py checks that against the store's load count and the reader gap).
NO_LOADS = {"transactions": 0, "retriedLoads": 0, "perTransaction": {}}
NO_DURABLE_READS = {"batches": 0, "records": 0}


def load_commands(r):
    return r["bench"]["loadCommands"] or NO_LOADS


def command_rows(parts):
    names = sorted({k for _, runs in parts for r in runs for k in load_commands(r)["perTransaction"]})
    head = ["Group", "Reload transactions", "Retried loads", *[f"{n} / txn" for n in names], "Failed commands"]
    rows = ["| " + " | ".join(head) + " |", "|" + " --- |" * len(head)]
    for g, runs in parts:
        lc = [load_commands(r) for r in runs]
        failed = [sum(v for k, v in x.items() if k.startswith("failed.")) for x in lc]
        rows.append("| " + " | ".join([g, cell([x["transactions"] for x in lc], "{:.0f}"),
                                       cell([x["retriedLoads"] for x in lc], "{:.0f}"),
                                       *[cell([x["perTransaction"].get(n) for x in lc], "{:.2f}") for n in names],
                                       cell(failed, "{:.0f}")]) + " |")
    return rows


def run_rows(records, results, cpu, groups, first):
    head = ["Run", "Group", "Image (branch, commit)", "Harness", "Total s", "Replay s", "First target update s",
            "Replay start", "verify / SRS",
            "Members", "Store / target RTT ms before", "Per process CPU p50/p95 vCPU (peak RSS)"]
    rows = ["| " + " | ".join(head) + " |", "|" + " --- |" * len(head)]
    for r in sorted(records, key=lambda r: (groups.index(r["group"]), r["round"])):
        run = run_dir(r, results)
        i, n = r["image"], r["netem"]["before"]
        rows.append("| " + " | ".join([
            r["label"], r["group"], f"[{i['branch']}]({FORK}/tree/{i['branch']}) [`{i['commit'][:10]}`]({FORK}/commit/{i['commit']})",
            f"[`{r['harness'][:10]}`]({HARNESS}/commit/{r['harness']})", f"{r['timing']['totalS']:.1f}",
            f"{r['timing']['replayS']:.1f}", f"{first[r['label']]:.1f}", replay_start(first[r["label"]]),
            f"{r['verify']} / {r['srsOk']}", str(r["members"]),
            f"{n['storeRttMs']:.3f} / {n['targetRttMs']:.3f}", cpu(run, "replay") or "not sampled"]) + " |")
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rig", required=True)
    ap.add_argument("--results")
    ap.add_argument("records", nargs="+")
    a = ap.parse_args()
    sys.path.insert(0, a.rig)
    from fill_results import cpu  # noqa: E402
    records = [json.load(open(p)) for p in a.records]
    harnesses = {r["harness"] for r in records}
    if len(harnesses) != 1:
        raise SystemExit(f"records from more than one harness commit: {sorted(harnesses)}")
    groups = order(records)
    parts = partitions(records, groups)
    first = {r["label"]: first_target_update_s(run_dir(r, a.results), r["timing"]["startEpochMs"]) for r in records}
    if len(first) != len(records):
        raise SystemExit("two records with the same label")
    print("\n".join(["## Groups", "", *group_rows(parts, first), "", "## Reload commands per transaction", "",
                     *command_rows(parts), "", "## Runs", "", *run_rows(records, a.results, cpu, groups, first)]))


if __name__ == "__main__":
    main()
