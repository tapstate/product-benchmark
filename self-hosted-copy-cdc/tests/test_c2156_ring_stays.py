"""c2156_ring_stays.py against a short bench-lines.txt with batched reads landing outside, at and below the ring."""
import os
import subprocess
import sys
import tempfile
import unittest

SCRIPT = os.path.join(os.path.dirname(__file__), "..", "profiling", "c2156-2027-01-01", "c2156_ring_stays.py")
# Gaps once a second from the first tail move at 2000: a read at 4000 lands outside the ring, one at 6000 lands on
# its capacity; four samples above it from 7000 are not a leave, five from 12000 are; a read at 17000 catches up at
# the end, when the tail no longer moves.
GAPS = [2000, 3300, 1700, 3000, 1024, 1200, 1200, 1200, 1200, 200, 1600, 1600, 1600, 1600, 1600, 0, 0]
SAMPLES = [(1000, 0, 0)] + [(2000 + 1000 * k, 32 * (min(k, 14) + 1), gap) for k, gap in enumerate(GAPS)]


class RingStaysTest(unittest.TestCase):
    def run_script(self, *args):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "bench-lines.txt")
            with open(path, "w") as f:
                for t, tail, gap in SAMPLES:
                    f.write(f"SRS_SEQUENCE_GAP atMs={t} ring=r tail={tail} next=0 gap={gap}\n")
                f.write("SRS_LOAD_COMMANDS atMs=18500 loads=24 transactions=24\n")
            return subprocess.run([sys.executable, "-I", SCRIPT, path, *args], capture_output=True, text=True,
                                  check=True).stdout

    def test_splits_appends_by_ring_and_reports_stays(self):
        out = self.run_script()
        self.assertIn("appends inside the ring: before 130 s 2, after 0; outside 12", out)
        self.assertIn("reloads 24; reloads per outside batch 2.000", out)
        self.assertIn("batched reads 3; landing gap p25/p50/p75 0/1024/1700; landing inside the ring 2", out)
        self.assertIn("at 4 s: gap 3000 -> 1024, inside 6 s, 6 appends", out)
        self.assertIn("at 15 s: gap 1600 -> 0, inside 1 s to the end of the samples, 0 appends", out)

    def test_split_seconds(self):
        self.assertIn("before 9 s 1, after 1; outside 12", self.run_script("9"))


if __name__ == "__main__":
    unittest.main()
