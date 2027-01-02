"""c2156_profile_files.py on directories shaped like the runtime host's profiles and the store's profiler export."""
import gzip
import json
import os
import subprocess
import sys
import tempfile
import unittest

SCRIPT = os.path.join(os.path.dirname(__file__), "..", "profiling", "c2156-2027-01-01", "c2156_profile_files.py")
DUMP = "Connected to remote JVM\nJVM response code = 0\n2027-01-01 10:00:00\nFull thread dump OpenJDK 64-Bit\n"
MPROF = [{"window": {"from": "a", "to": "b"}, "dbs": ["srs"], "prev": {}},
         {"keysOf": "command", "top": ["op"], "cmd": ["find"]},
         {"ts": "2027-01-01T10:00:00Z", "op": "command", "ns": "srs.x", "cmd": "find", "ms": 1}]


def run(skip=(), dumps=(DUMP, DUMP), mprof=MPROF):
    with tempfile.TemporaryDirectory() as d:
        rt, store = os.path.join(d, "runtime"), os.path.join(d, "store")
        os.makedirs(rt)
        os.makedirs(store)
        files = {"wall.collapsed": b"main;run 12\n", "threads.tsv.gz": gzip.compress(b"1\t2\tjava\t3 4\n")}
        for name, data in files.items():
            if name not in skip:
                with open(os.path.join(rt, name), "wb") as f:
                    f.write(data)
        for i, text in enumerate(dumps, 1):
            with open(os.path.join(rt, f"dump{i}.txt"), "w") as f:
                f.write(text)
        with open(os.path.join(store, "mprof-30-1031.jsonl"), "w") as f:
            f.write("".join(json.dumps(x) + "\n" for x in mprof))
        r = subprocess.run([sys.executable, "-I", SCRIPT, rt, store], capture_output=True, text=True)
    return r.returncode, (json.loads(r.stdout) if r.returncode == 0 else r.stderr)


class ProfileFilesTest(unittest.TestCase):
    def test_complete_profiles(self):
        rc, out = run()
        self.assertEqual(rc, 0, out)
        self.assertEqual(out, {"threadDumps": 2, "storeOps": 1})

    def test_missing_wall_profile_fails(self):
        rc, err = run(skip=("wall.collapsed",))
        self.assertEqual(rc, 1)
        self.assertIn("wall.collapsed", err)

    def test_missing_thread_cpu_fails(self):
        rc, err = run(skip=("threads.tsv.gz",))
        self.assertEqual(rc, 1)
        self.assertIn("threads.tsv.gz", err)

    def test_no_thread_dump_fails(self):
        rc, err = run(dumps=())
        self.assertEqual(rc, 1)
        self.assertIn("no thread dump", err)

    def test_failed_attach_dump_fails(self):
        rc, err = run(dumps=(DUMP, "Could not start attach mechanism\n"))
        self.assertEqual(rc, 1)
        self.assertIn("dump2.txt: not a full thread dump", err)

    def test_store_profile_with_only_headers_fails(self):
        rc, err = run(mprof=MPROF[:2])
        self.assertEqual(rc, 1)
        self.assertIn("no profiled operation", err)


if __name__ == "__main__":
    unittest.main()
