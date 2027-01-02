"""c2156_submit_times.py on a server log holding two JVMs' output, as rig/run-copy.sh keeps it."""
import gzip
import json
import os
import subprocess
import sys
import tempfile
import unittest

SCRIPT = os.path.join(os.path.dirname(__file__), "..", "profiling", "c2156-2027-01-01", "c2156_submit_times.py")
EARLY = ["2027-01-02T07:16:00.000Z  INFO 1 --- x : Tapstate application is ready",
         "2027-01-02T07:16:12.000Z  INFO 1 --- x : [1] Starting job 0001 based on submit request",
         "2027-01-02T07:16:12.010Z  INFO 1 --- x : [1] Start executing job 'copy_a', execution 0002, execution graph"]
TIMED = ["2027-01-02T07:24:19.390Z  INFO 1 --- x : Tapstate application is ready",
         "2027-01-02T07:24:30.831Z  INFO 1 --- x : [1] Starting job 1089-b140 based on submit request",
         "2027-01-02T07:24:30.842Z  INFO 1 --- x : [1] Start executing job 'tapstate.srs.log.c', execution 1089-b141, graph",
         "digraph DAG {",
         "2027-01-02T07:36:51.681Z  INFO 1 --- x : [1] Starting job 1089-3140 based on submit request",
         "2027-01-02T07:36:51.685Z  INFO 1 --- x : [1] Start executing job 'copy_a', execution 1089-3141, graph"]


def run(lines):
    with tempfile.TemporaryDirectory() as d:
        log = os.path.join(d, "server.log.gz")
        with gzip.open(log, "wt") as f:
            f.write("\n".join(lines) + "\n")
        return subprocess.run([sys.executable, "-I", SCRIPT, log], capture_output=True, text=True)


class SubmitTimes(unittest.TestCase):
    def test_only_the_jobs_of_the_last_jvm_in_submit_order(self):
        p = run(EARLY + TIMED)
        self.assertEqual(p.returncode, 0, p.stderr)
        jobs = json.loads(p.stdout)["jobs"]
        self.assertEqual([(j["name"], j["afterFirstSubmitS"]) for j in jobs],
                         [("tapstate.srs.log.c", 0.0), ("copy_a", 740.85)])

    def test_fails_without_a_job_after_the_last_ready_line(self):
        p = run(TIMED + ["2027-01-02T07:40:00.000Z  INFO 1 --- x : Tapstate application is ready"])
        self.assertEqual(p.returncode, 1)
        self.assertIn("no job was submitted", p.stderr)


if __name__ == "__main__":
    unittest.main()
