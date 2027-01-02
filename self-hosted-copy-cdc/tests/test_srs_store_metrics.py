"""rig/srs_store_metrics.py against metrics responses shaped like PipelineMetricsResponse."""
import json
import os
import subprocess
import sys
import tempfile
import unittest

SCRIPT = os.path.join(os.path.dirname(__file__), "..", "rig", "srs_store_metrics.py")
P = "tapstate.pipeline.srs.store."
AT, START = "2027-01-01T10:00:10.5Z", "2027-01-01T09:00:00Z"
AFTER = 1798797600000  # 2027-01-01T10:00:00Z


def point(ring, at=AT, **extra):
    return {"attributes": {"pipelineId": "copy_x", "tapstate.srs.ring": ring}, "observedAt": at, **extra}


def counter(ring, value, at=AT):
    return point(ring, at, startTime=START, value=value)


def hist(ring, bounds, buckets, total):
    return point(ring, startTime=START, count=sum(buckets), sum=total, bounds=bounds, bucketCounts=buckets)


def store_facts(ring="srs.c1.items", at=AT):
    return [
        {"name": P + "loads", "type": "counter", "unit": "{load}", "points": [counter(ring, 10, at)]},
        {"name": P + "load.time", "type": "counter", "unit": "ms", "points": [counter(ring, 250)]},
        {"name": P + "load.round_trips", "type": "histogram", "unit": "{round_trip}",
         "points": [hist(ring, [4.0, 8.0], [2, 7, 1], 75.0)]},
        {"name": P + "append.duration", "type": "histogram", "unit": "s",
         "points": [hist(ring, [0.01, 0.1], [90, 9, 1], 1.5)]},
    ]


def read_ahead_facts(ring="srs.c1.items"):
    inv = [dict(counter(ring, n), attributes={"pipelineId": "copy_x", "tapstate.srs.ring": ring, "cause": c})
           for c, n in (("unreadable", 0), ("write", 3))]
    return [
        {"name": P + "read_ahead.hits", "type": "counter", "unit": "{read}", "points": [counter(ring, 400)]},
        {"name": P + "read_ahead.records", "type": "counter", "unit": "{record}", "points": [counter(ring, 500)]},
        {"name": P + "read_ahead.served", "type": "counter", "unit": "{record}", "points": [counter(ring, 400)]},
        {"name": P + "read_ahead.unused.payload.bytes", "type": "counter", "unit": "By", "points": [counter(ring, 9000)]},
        {"name": P + "read_ahead.invalidations", "type": "counter", "unit": "{batch}", "points": inv},
        {"name": P + "read_ahead.duration", "type": "histogram", "unit": "s",
         "points": [hist(ring, [0.005, 0.05], [1, 5, 0], 0.12)]},
        {"name": P + "read_ahead.payload.bytes", "type": "gauge", "unit": "By", "points": [point(ring, value=2048)]},
    ]


def run(facts):
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
        json.dump({"pipelineId": "copy_x", "metrics": {}, "facts": facts}, f)
    try:
        r = subprocess.run([sys.executable, "-I", SCRIPT, str(AFTER), f.name], capture_output=True, text=True)
    finally:
        os.unlink(f.name)
    return r.returncode, (json.loads(r.stdout) if r.returncode in (0, 3) else r.stderr)


class StoreFactsTest(unittest.TestCase):
    def test_build_without_read_ahead(self):
        rc, out = run(store_facts())
        self.assertEqual(rc, 0, out)
        ring = out["rings"]["srs.c1.items"]
        self.assertIsNone(ring["readAhead"])
        self.assertEqual(ring["loadRoundTrips"]["mean"], 7.5)
        self.assertEqual(ring["loadRoundTrips"]["p50"], 8.0)
        self.assertEqual(ring["loadRoundTrips"]["p99"], None)  # above the last bound
        self.assertEqual(ring["loadRoundTrips"]["bucketCounts"], [2, 7, 1])
        self.assertEqual(ring["appendDuration"]["p95"], 0.1)
        self.assertEqual(ring["partitionWaitMs"], 1750.0)
        self.assertEqual(out["total"]["loads"], 10)
        self.assertIsNone(out["total"]["readAhead"])

    def test_build_with_read_ahead(self):
        rc, out = run(store_facts() + read_ahead_facts())
        self.assertEqual(rc, 0, out)
        ra = out["rings"]["srs.c1.items"]["readAhead"]
        self.assertEqual(ra["hits"], 400)
        self.assertEqual(ra["servedFraction"], 0.8)
        self.assertEqual(ra["invalidations"], {"unreadable": 0, "write": 3})
        self.assertEqual(ra["duration"]["count"], 6)
        self.assertEqual(ra["exactReads"], 4)  # 10 loads, 6 of them batch reads
        self.assertEqual(ra["payloadBytes"], 2048)
        self.assertEqual(out["total"]["readAhead"]["batchReads"], 6)

    def test_rings_are_summed(self):
        a, b = store_facts("srs.c1.a"), store_facts("srs.c1.b")
        for fa, fb in zip(a, b):
            fa["points"] += fb["points"]
        rc, out = run(a)
        self.assertEqual(rc, 0, out)
        self.assertEqual(out["total"]["rings"], 2)
        self.assertEqual(out["total"]["loads"], 20)
        self.assertEqual(out["total"]["partitionWaitMs"], 3500.0)

    def test_some_read_ahead_facts_missing_fails(self):
        rc, _ = run(store_facts() + read_ahead_facts()[:-1])
        self.assertEqual(rc, 1)

    def test_observation_before_the_cutoff_waits(self):
        rc, out = run(store_facts(at="2027-01-01T09:59:59Z"))
        self.assertEqual(rc, 3)
        self.assertIn("waiting", out)

    def test_missing_store_fact_waits(self):
        rc, out = run(store_facts()[1:])
        self.assertEqual(rc, 3)


if __name__ == "__main__":
    unittest.main()
