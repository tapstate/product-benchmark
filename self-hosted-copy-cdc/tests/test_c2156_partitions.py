"""c2156_table.py's rows per group and env, on synthetic records carrying only the fields the split reads."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "profiling", "c2156-2027-01-01"))
import c2156_table  # noqa: E402


def record(group, env, start_ms):
    return {"group": group, "env": env, "timing": {"startEpochMs": start_ms}}


class Partitions(unittest.TestCase):
    def test_one_env_group_keeps_its_label(self):
        parts = c2156_table.partitions([record("A3", "env-1", 2), record("A3", "env-1", 1)], ["A1", "A3"])
        self.assertEqual([(label, len(runs)) for label, runs in parts], [("A3", 2)])

    def test_two_env_group_splits_by_env_in_start_order(self):
        # env-2's run comes first in the arguments but started later, so env-1's row leads.
        records = [record("A1", "env-2", 50), record("A1", "env-1", 30), record("A2", "env-1", 5),
                   record("A1", "env-1", 10), record("A1", "env-1", 20)]
        parts = c2156_table.partitions(records, ["A1", "A2"])
        self.assertEqual([(label, len(runs)) for label, runs in parts],
                         [("A1 @env-1", 3), ("A1 @env-2", 1), ("A2", 1)])
        self.assertEqual({r["env"] for r in parts[0][1]}, {"env-1"})


if __name__ == "__main__":
    unittest.main()
