"""c2156_probe_lines.py against lines in the format of bench-2156-v4-prof-2027-01-01."""
import json
import os
import subprocess
import sys
import tempfile
import unittest

SCRIPT = os.path.join(os.path.dirname(__file__), "..", "profiling", "c2156-2027-01-01", "c2156_probe_lines.py")
BEFORE = ["SRS_SEQUENCE_GAP atMs=900 ring=srs.c.items tail=5 next=1 gap=5",
          "SRS_READ_AHEAD_PROBE atMs=950 hits=7 hitRoundTrips=0 hitsWithRoundTrips=0 hitNanos=70 writeChecks=1 "
          "writeCheckNanos=10 heldBytes=1 peakHeldBytes=1 peakAtMs=950"]
TIMED = [
    "SRS_LOAD_COMMANDS atMs=1500 loads=10 transactions=10 retriedLoads=0 started.find=30",
    "SRS_LOAD_COMMANDS_KIND atMs=1500 kind=exact loads=2 transactions=2 started.find=10 started.commitTransaction=2",
    "SRS_LOAD_COMMANDS_KIND atMs=1500 kind=readAhead loads=8 transactions=8 started.find=16",
    "SRS_READ_AHEAD_PROBE atMs=1500 hits=400 hitRoundTrips=0 hitsWithRoundTrips=0 hitNanos=800000 writeChecks=50 "
    "writeCheckNanos=100000 heldBytes=2048 peakHeldBytes=9000 peakAtMs=1400",
    "SRS_APPEND_BY_READ atMs=1500 dropped=false since=none count=40 sumNanos=400000000 p50Le=0.01 p95Le=0.025 "
    "p99Le=0.025 buckets=0,0,0,0,30,10,0,0,0,0,0,0,0,0,0",
    "SRS_APPEND_BY_READ atMs=1500 dropped=true since=readAhead count=2 sumNanos=60000000 p50Le=0.05 p95Le=inf "
    "p99Le=inf buckets=0,0,0,0,0,0,1,0,0,0,0,0,0,0,1",
    "SRS_READ_AHEAD_PROBE atMs=2000 hits=500 hitRoundTrips=5 hitsWithRoundTrips=5 hitNanos=1000000 writeChecks=50 "
    "writeCheckNanos=100000 heldBytes=2048 peakHeldBytes=9000 peakAtMs=1400",
]


def run(lines, start=1000, exact_reads=2, batch_reads=8):
    with tempfile.TemporaryDirectory() as d:
        summary, srs = os.path.join(d, "summary.json"), os.path.join(d, "srs-lines.txt")
        with open(summary, "w") as f:
            json.dump({"startEpochMs": start, "srsStore": {"total": {"readAhead": {"exactReads": exact_reads,
                                                                              "batchReads": batch_reads}}}}, f)
        with open(srs, "w") as f:
            f.write("".join(l + "\n" for l in lines))
        r = subprocess.run([sys.executable, "-I", SCRIPT, summary, srs], capture_output=True, text=True)
    return r.returncode, (json.loads(r.stdout) if r.returncode == 0 else r.stderr)


def without(lines, prefix):
    return [l for l in lines if not l.startswith(prefix)]


class ProbeLinesTest(unittest.TestCase):
    def test_timed_jvm_totals(self):
        rc, out = run(BEFORE + TIMED)
        self.assertEqual(rc, 0, out)
        self.assertEqual(out["linesBeforeTimer"], 2)  # the stopped JVM's output is still in docker logs
        self.assertEqual(out["readAheadProbe"]["hits"], 500)  # the last line, not the pre-stop JVM's
        self.assertEqual(out["readAheadProbe"]["hitRoundTripsPerHit"], 0.01)
        self.assertEqual(out["readAheadProbe"]["hitMeanNs"], 2000)
        self.assertEqual(out["loadCommandsByKind"]["exact"]["perTransaction"], {"find": 5.0, "commitTransaction": 1.0})
        self.assertEqual(out["appendByRead"]["dropped=false since=none"]["meanMs"], 10.0)
        self.assertEqual(out["appendByRead"]["dropped=true since=readAhead"]["p95"], "inf")

    def test_timed_image_without_probe_lines_fails(self):
        rc, err = run(BEFORE + TIMED[:1])
        self.assertEqual(rc, 1)
        self.assertIn("SRS_READ_AHEAD_PROBE", err)

    def test_only_pre_stop_lines_fail(self):
        rc, _ = run(BEFORE + TIMED, start=3000)
        self.assertEqual(rc, 1)

    def test_unreadable_line_fails(self):
        rc, _ = run(BEFORE + TIMED + ["SRS_APPEND_BY_READ count=3"])
        self.assertEqual(rc, 1)

    def test_no_line_of_the_stopped_jvm_fails(self):
        rc, err = run(TIMED)
        self.assertEqual(rc, 1)
        self.assertIn("no line before", err)

    def test_exact_kind_exactly_with_the_products_exact_reads(self):
        no_exact = without(BEFORE + TIMED, "SRS_LOAD_COMMANDS_KIND atMs=1500 kind=exact")
        rc, out = run(no_exact, exact_reads=0)
        self.assertEqual(rc, 0, out)
        self.assertNotIn("exact", out["loadCommandsByKind"])
        rc, err = run(no_exact)
        self.assertEqual(rc, 1)
        self.assertIn("kind=exact line missing", err)
        rc, err = run(BEFORE + TIMED, exact_reads=0)
        self.assertEqual(rc, 1)
        self.assertIn("kind=exact line present", err)

    def test_read_ahead_kind_exactly_with_the_products_batch_reads(self):
        rc, err = run(without(BEFORE + TIMED, "SRS_LOAD_COMMANDS_KIND atMs=1500 kind=readAhead"))
        self.assertEqual(rc, 1)
        self.assertIn("kind=readAhead line missing", err)
        rc, err = run(BEFORE + TIMED, batch_reads=0)
        self.assertEqual(rc, 1)
        self.assertIn("kind=readAhead line present", err)

    def test_no_load_command_line_when_nothing_was_read_from_the_store(self):
        # V4 under stress: the reader stays inside the ring, so neither kind is ever printed.
        rc, out = run(without(BEFORE + TIMED, "SRS_LOAD_COMMANDS_KIND"), exact_reads=0, batch_reads=0)
        self.assertEqual(rc, 0, out)
        self.assertEqual(out["loadCommandsByKind"], {})

    def test_probe_line_without_a_metric_field_fails(self):
        lines = [l.replace(" writeCheckNanos=100000", "") for l in BEFORE + TIMED]
        rc, err = run(lines)
        self.assertEqual(rc, 1)
        self.assertIn("writeCheckNanos", err)

    def test_append_line_without_p99_fails(self):
        lines = [l.replace(" p99Le=inf", "") for l in BEFORE + TIMED]
        rc, err = run(lines)
        self.assertEqual(rc, 1)
        self.assertIn("dropped=true since=readAhead p99Le", err)


if __name__ == "__main__":
    unittest.main()
