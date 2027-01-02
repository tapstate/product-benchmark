"""c2156_record.py's absence rules and c2156_table.py's empty histograms, on small synthetic run directories.

Each rule has a case where the field may be absent (or zero) and one where the record must fail.
"""
import copy
import json
import os
import subprocess
import sys
import tempfile
import unittest

TOOLS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "profiling", "c2156-2027-01-01")
SCRIPT = os.path.join(TOOLS, "c2156_record.py")
sys.path.insert(0, TOOLS)
import c2156_table  # noqa: E402

COMMIT = "58cee7e360092d2db8679b735c50f116272e2232"
MATCH = 2_000_000


def hist(count, p):
    return {"count": count, "sum": 0.02 * count, "unit": "s", "mean": 0.02 if count else None,
            "p50": p, "p95": p, "p99": p}


READ_AHEAD = {"hits": 0, "records": 0, "served": 0, "unusedPayloadBytes": 0,
              "invalidations": {"unreadable": 0, "write": 0}, "batchReads": 0, "batchReadSeconds": 0,
              "exactReads": 0, "payloadBytes": 0}
# Shaped like b_medium_a2r1 (V1, stress, ring 1024), with small counts.
SUMMARY = {
    "verify": "PASS", "srsOk": True, "startEpochMs": 1_000_000, "matchEpochMs": MATCH, "startToMatchSeconds": 1000.0,
    "opsPerSecond": 1000.0, "startToReadyMs": 8000, "readyToResumeMs": 200, "resumeToMatchMs": 991_800,
    "gc": {"files": ["gc-1.log"], "timer": {"startEpochMs": 1_000_000, "endEpochMs": MATCH, "pauses": 700,
                                             "pauseMs": 2800.0}},
    "srsStore": {"observedAt": "2027-01-01T00:00:00Z",
                 "rings": {"srs.c.items": {"appendDuration": hist(100, 0.025), "readAhead": None}},
                 "total": {"rings": 1, "loads": 50, "loadTimeMs": 100, "loadRoundTrips": {"count": 50, "sum": 650.0},
                           "appendDuration": {"count": 100, "sum": 2.0}, "partitionWaitMs": 2100.0,
                           "readAhead": None}},
    "bench": {"sequenceGap": {"samples": 900, "p50": 6000, "p95": 13000, "max": 16000, "over1024": 1.0},
              "loadCommands": {"loads": 50, "transactions": 50, "retriedLoads": 0, "started.find": 500,
                               "perTransaction": {"find": 10.0}},
              "readDurable": {"batches": 9, "records": 9000}, "duplicateAppends": None},
}


def spec(build="V1", ring=1024, dup="-", overwrite=0):
    return f"{build} stress {ring} {dup} 0 {overwrite}"


def run(summary, spec_=None, java="-Xlog:gc:file=/x", probe_ts=(MATCH + 1,)):
    with tempfile.TemporaryDirectory() as d:
        res, label = os.path.join(d, "res"), "b_medium_a2r1"
        os.makedirs(os.path.join(res, label))
        os.makedirs(os.path.join(res, "nodes/store/probe", label))
        files = {os.path.join(res, label, "summary.json"): summary,
                 os.path.join(res, label, "server.json"): {"imageId": "sha256:x", "baseRevision": COMMIT,
                                                           "javaToolOptions": java},
                 os.path.join(res, label, "reset-runtime.json"): {"members": 1, "ok": True},
                 os.path.join(d, f"{label}.netem-before.json"): {"storeRttMs": 2.3, "targetRttMs": 0.3},
                 os.path.join(d, f"{label}.netem-after.json"): {"storeRttMs": 2.3, "targetRttMs": 0.3}}
        for path, value in files.items():
            with open(path, "w") as f:
                json.dump(value, f)
        with open(os.path.join(res, "nodes/store/probe", label, "ss.jsonl"), "w") as f:
            f.write("".join(json.dumps({"t": t}) + "\n" for t in probe_ts))
        with open(os.path.join(d, "images.tsv"), "w") as f:
            f.write(f"A2 bench-2156-a2-2027-01-01 {COMMIT} 58cee7e3\n")
        r = subprocess.run([sys.executable, "-I", SCRIPT, "A2", spec_ or spec(), "1", res, label, d, "h", "env"],
                           capture_output=True, text=True)
    last = r.stdout.strip().splitlines()[-1] if r.stdout.strip() else r.stderr
    return r.returncode, last


def with_(**changes):
    """SUMMARY with dotted-path keys replaced, e.g. with_(**{"bench.readDurable": None})."""
    s = copy.deepcopy(SUMMARY)
    for path, value in changes.items():
        *parents, key = path.split(".")
        node = s
        for p in parents:
            node = node[p]
        node[key] = value
    return s


class RecordAbsenceRules(unittest.TestCase):
    def ok(self, *args, **kw):
        rc, out = run(*args, **kw)
        self.assertEqual(rc, 0, out)

    def fails(self, expected, *args, **kw):
        rc, out = run(*args, **kw)
        self.assertEqual(rc, 1, out)
        self.assertIn(expected, json.loads(out)["error"])

    def test_load_commands_absent_only_without_loads(self):
        self.ok(with_(**{"bench.loadCommands": None, "srsStore.total.loads": 0}))
        self.fails("bench.loadCommands is null", with_(**{"bench.loadCommands": None}))

    def test_load_commands_must_count_the_store_loads(self):
        self.fails("counting patch saw 50 loads", with_(**{"srsStore.total.loads": 0}))

    def test_read_durable_absent_only_below_ring_capacity(self):
        low_gap = {"samples": 700, "p50": 700, "p95": 1400, "max": 3813, "over1024": 0.2}
        self.ok(with_(**{"bench.readDurable": None, "bench.sequenceGap": low_gap}), spec(ring=8192))
        self.fails("bench.readDurable is null", with_(**{"bench.readDurable": None}))

    def test_sequence_gap_always_required(self):
        self.fails("bench.sequenceGap is null", with_(**{"bench.sequenceGap": None, "bench.readDurable": None}))

    def test_read_ahead_exactly_on_v4_even_without_hits(self):
        v4 = with_(**{"srsStore.total.readAhead": READ_AHEAD})
        self.ok(v4, spec(build="V4"))
        self.fails("read-ahead facts missing on V4", SUMMARY, spec(build="V4"))
        self.fails("read-ahead facts present on V1", v4)

    def test_duplicate_lines_exactly_with_the_duplicate_patch(self):
        dup = {"batches": 3, "appendMs": 300.0, "prewriteMs": 60.0, "netMs": {"mean": 80.0}}
        self.ok(with_(**{"bench.duplicateAppends": dup}), spec(dup="100"))
        self.fails("duplicate lines missing", SUMMARY, spec(dup="100"))
        self.fails("duplicate lines present", with_(**{"bench.duplicateAppends": dup}))

    def test_forced_overwrite_exactly_with_the_overwrite_patch(self):
        forced = {"attempts": 3, "overwrites": 2, "overwritten": 42}
        self.ok(with_(**{"bench.forcedOverwrite": forced}), spec(overwrite=1))
        self.ok(with_(**{"bench.forcedOverwrite": None}))
        self.ok(SUMMARY)  # a harness without the forcedOverwrite part, on a group without the patch
        self.fails("no overwritten record", SUMMARY, spec(overwrite=1))
        self.fails("no overwritten record", with_(**{"bench.forcedOverwrite": None}), spec(overwrite=1))
        timed_out = {"attempts": 3, "overwrites": 0, "overwritten": 0}
        self.fails("no overwritten record", with_(**{"bench.forcedOverwrite": timed_out}), spec(overwrite=1))
        self.fails("forced-overwrite lines present", with_(**{"bench.forcedOverwrite": forced}))

    def test_gc_pauses_required(self):
        self.fails("no GC pause", with_(**{"gc.timer.pauses": 0, "gc.timer.pauseMs": 0.0}))

    def test_one_ring_with_appends(self):
        self.fails("2 rings", with_(**{"srsStore.total.rings": 2}))
        self.fails("0 appends", with_(**{"srsStore.total.appendDuration": {"count": 0, "sum": 0.0}}))

    def test_java_tool_options_required(self):
        self.fails("without JAVA_TOOL_OPTIONS", SUMMARY, java=None)

    def test_store_probe_must_cover_the_replay(self):
        self.fails("holds no sample", SUMMARY, probe_ts=())
        self.fails("before the replay's end", SUMMARY, probe_ts=(MATCH - 1,))


class TablePercentiles(unittest.TestCase):
    def test_empty_histogram_is_not_an_overflow(self):
        runs = [{"h": hist(0, None)}, {"h": hist(0, None)}]
        self.assertEqual(c2156_table.pcts(runs, lambda r: r["h"]), "- / - / -")

    def test_overflow_still_shows(self):
        runs = [{"h": hist(5, None)}, {"h": hist(0, None)}]
        self.assertEqual(c2156_table.pcts(runs, lambda r: r["h"]), ">last / >last / >last")

    def test_runs_without_samples_are_left_out(self):
        runs = [{"h": hist(5, 0.025)}, {"h": hist(0, None)}]
        self.assertEqual(c2156_table.pcts(runs, lambda r: r["h"]), "25 / 25 / 25")


if __name__ == "__main__":
    unittest.main()
