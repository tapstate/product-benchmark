"""c2156_table.py's first target update and replay start class, on small synthetic srs-timeline.jsonl files."""
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "profiling", "c2156-2027-01-01"))
import c2156_table  # noqa: E402

START = 1_000_000


def timeline(test, samples):
    """A run dir whose timeline has one sample per (seconds after the timer start, targetUpdates)."""
    d = empty_dir(test)
    with open(os.path.join(d, "srs-timeline.jsonl"), "w") as f:
        for s, n in samples:
            f.write(json.dumps({"t": START + int(s * 1000), "targetUpdates": n, "rings": {"srs.c.items": 5}}) + "\n")
    return d


def empty_dir(test):
    t = tempfile.TemporaryDirectory()
    test.addCleanup(t.cleanup)
    return t.name


class ReplayStart(unittest.TestCase):
    def test_overlapped(self):
        # The snapshot's writes before the timer are the baseline, not the replay's first write.
        s = c2156_table.first_target_update_s(timeline(self, [(-0.7, 900), (0.1, 900), (24.0, 900), (24.1, 950)]), START)
        self.assertAlmostEqual(s, 24.1)
        self.assertEqual(c2156_table.replay_start(s), "overlapped")

    def test_late_start(self):
        s = c2156_table.first_target_update_s(timeline(self, [(-0.7, 0), (0.1, 0), (429.0, 0), (429.3, 109)]), START)
        self.assertAlmostEqual(s, 429.3)
        self.assertEqual(c2156_table.replay_start(s), "late-start")

    def test_group_shows_each_class(self):
        self.assertEqual(c2156_table.classes([24.1, 429.3, 38.3]), "overlapped ×2, late-start ×1")
        self.assertEqual(c2156_table.classes([24.1]), "overlapped ×1")

    def test_missing_timeline_fails(self):
        with self.assertRaises(FileNotFoundError):
            c2156_table.first_target_update_s(empty_dir(self), START)

    def test_timeline_after_the_timer_fails(self):
        with self.assertRaises(SystemExit):
            c2156_table.first_target_update_s(timeline(self, [(0.5, 0), (24.0, 10)]), START)

    def test_target_never_rising_fails(self):
        with self.assertRaises(SystemExit):
            c2156_table.first_target_update_s(timeline(self, [(-0.7, 0), (1.0, 0), (900.0, 0)]), START)


if __name__ == "__main__":
    unittest.main()
