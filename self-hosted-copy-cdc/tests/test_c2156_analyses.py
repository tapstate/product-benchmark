"""The #2156 analysis scripts against small inputs in the formats they read."""
import json
import os
import subprocess
import sys
import tempfile
import unittest

DIR = os.path.join(os.path.dirname(__file__), "..", "profiling", "c2156-2027-01-01")
S4 = "[hz.x.partition-operation.thread-0 tid=7]"
S3 = "[MongodbV4StreamReader-Consumer tid=9]"
RUNNABLE = [f"{S4};io/tapstate/srs/SrsLogRingbufferStore.load_[j] 2"]
SLEEPING = [
    f"{S4};io/tapstate/srs/SrsLogRingbufferStore.storeAll_[j];"
    "com/mongodb/internal/operation/MixedBulkWriteOperation.execute_[j];"
    "com/mongodb/internal/connection/SocketStream.read_[j] 6",
    f"{S4};com/hazelcast/internal/util/concurrent/MPSCQueue.take_[j] 2",
    f"{S3};io/tapstate/srs/SrsWriteGate.appendAll_[j];io/tapstate/srs/SrsRingbuffer.appendAll_[j];"
    "com/hazelcast/spi/impl/AbstractInvocationFuture.manageParking_[j] 10",
]
DUMP = """"MongodbV4StreamReader-Consumer" #1 daemon prio=5
   java.lang.Thread.State: WAITING (parking)
\tat com.hazelcast.spi.impl.AbstractInvocationFuture.manageParking(AbstractInvocationFuture.java:1)
\tat io.tapstate.srs.SrsRingbuffer.appendAll(SrsRingbuffer.java:1)
\tat io.tapstate.srs.SrsWriteGate.appendAll(SrsWriteGate.java:1)

"hz.x.partition-operation.thread-0" #2 prio=5
   java.lang.Thread.State: WAITING (parking)
\tat com.hazelcast.internal.util.concurrent.MPSCQueue.take(MPSCQueue.java:1)
"""


def op(ns, cmd, lsid, ms=1, **extra):
    return {"op": "command", "ns": "db." + ns, "cmd": cmd, "lsid": lsid, "txn": 1, "ms": ms, **extra}


# One append, one reload and one checkpoint transaction, which also reads srs_events by _id but proves a claim.
PROFILE = [
    {"window": {"from": {"$date": "2027-01-01T00:00:00Z"}, "to": {"$date": "2027-01-01T00:00:30Z"}}},
    {"keysOf": "command", "top": [], "cmd": []},
    op("srs_events", "insert", "a"),
    op("srs_events", "find", "l", filterKeys=["_id"]),
    op("srs_events", "find", "c", filterKeys=["_id"]),
    op("workload_claims", "find", "c"),
    {"op": "update", "ns": "db.srs_log_bounds", "cmd": "q", "lsid": None, "txn": None, "ms": 0},
]
BENCH_LINES = [
    "SRS_SEQUENCE_GAP atMs=1000 ring=r tail=0 next=0 gap=0",
    "SRS_SEQUENCE_GAP atMs=2000 ring=r tail=32 next=30 gap=2",
    "SRS_LOAD_COMMANDS atMs=2500 loads=3 transactions=3 started.find=9",
    "SRS_READ_DURABLE atMs=2600 batches=2 records=40",
    "SRS_SEQUENCE_GAP atMs=3000 ring=r tail=64 next=1 gap=2000",
]


class AnalysesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        d = cls.tmp.name
        for name, lines in (("wall-runnable.collapsed", RUNNABLE), ("wall-sleeping.collapsed", SLEEPING),
                            ("mprof.jsonl", [json.dumps(x) for x in PROFILE]), ("bench-lines.txt", BENCH_LINES)):
            with open(os.path.join(d, name), "w") as f:
                f.write("\n".join(lines) + "\n")
        with open(os.path.join(d, "dump1.txt"), "w") as f:
            f.write(DUMP)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def run_script(self, script, *args):
        return subprocess.run([sys.executable, "-I", os.path.join(DIR, script), *args], capture_output=True,
                              text=True, check=True).stdout

    def test_wall_profile_scripts(self):
        d = self.tmp.name
        self.assertIn("1200.00 ms  60.0%  socket-read op=MixedBulkWriteOperation",
                      self.run_script("s4ops.py", d, "10", "5"))
        self.assertIn("60.0%  ('storeAll', 'socket')", self.run_script("s4split.py", d, "7", "10", "5"))
        self.assertIn("100.0%  hzfuture     SrsWriteGate.appendAll > SrsRingbuffer.appendAll",
                      self.run_script("futwait.py", d))
        self.assertIn("## S3 StreamReader-Consumer: threads=1 samples=10", self.run_script("wall_stage_samples.py", d))

    def test_dumps(self):
        out = self.run_script("dumps.py", self.tmp.name)
        self.assertIn("1  WAITING hzfuture @SrsRingbuffer.appendAll < SrsWriteGate.appendAll", out)
        self.assertIn("== S4 thread-0: idle in all 1", out)

    def test_mongod_profile_scripts(self):
        path = os.path.join(self.tmp.name, "mprof.jsonl")
        self.assertIn("ops 5, sum millis 4", self.run_script("mcmd.py", path))
        out = self.run_script("mprof.py", path)
        for kind in ("append", "load", "other"):
            self.assertIn(f"== {kind}: 1 txns", out)

    def test_loadbins(self):
        path = os.path.join(self.tmp.name, "bench-lines.txt")
        self.assertIn("loads/append 3.00", self.run_script("loadbins.py", path))
        out = self.run_script("loadbins.py", path, "1000", "3000")
        self.assertIn("SRS_READ_DURABLE records 40", out)
        self.assertIn("gap n=3 p50=2 p95=2000 max=2000 over1024=33.3%", out)


if __name__ == "__main__":
    unittest.main()
