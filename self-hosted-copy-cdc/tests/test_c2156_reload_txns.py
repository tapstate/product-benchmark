"""c2156_reload_txns.py on an export in c2156-reload-commands.sh's format."""
import json
import os
import subprocess
import sys
import tempfile
import unittest

SCRIPT = os.path.join(os.path.dirname(__file__), "..", "profiling", "c2156-2027-01-01", "c2156_reload_txns.py")


def cmd(lsid, txn, name, coll, **kw):
    return json.dumps({"ts": "t", "ns": f"tapstate_cache.{coll}", "cmd": name,
                       "lsid": {"$uuid": lsid}, "txn": txn, **kw})


def run(lines):
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, "commands.jsonl")
        with open(p, "w") as f:
            f.write("\n".join(lines) + "\n")
        return subprocess.run([sys.executable, "-I", SCRIPT, p], capture_output=True, text=True)


class ReloadTxns(unittest.TestCase):
    def test_groups_by_session_and_transaction_and_picks_the_reloads(self):
        reload = [cmd("a", 1, "aggregate", "cache_identity"), cmd("a", 1, "find", "srs_model_contexts", filter={"r": 1}),
                  cmd("a", 1, "find", "srs_events")]
        other = [cmd("b", 1, "find", "srs_log_bounds")]
        # The same txnNumber on another session is another transaction.
        p = run([json.dumps({"window": {}})] + reload[:2] + other + reload[2:])
        self.assertEqual(p.returncode, 0, p.stderr)
        out = json.loads(p.stdout)
        self.assertEqual((out["transactions"], out["reloads"], out["reloadCommandCounts"]), (2, 1, {"3": 1}))
        self.assertEqual(out["sampleReloads"][0][1], {"ts": "t", "command": "find:srs_model_contexts", "filter": {"r": 1},
                                                      "pipeline": None, "sort": None, "limit": None, "nreturned": None})

    def test_fails_without_a_transaction(self):
        p = run([json.dumps({"window": {}}), cmd("a", None, "find", "srs_events")])
        self.assertEqual(p.returncode, 1)


if __name__ == "__main__":
    unittest.main()
