#!/usr/bin/env python3
"""Check that a #2156 profiling run pulled every profile its analysis reads.

Usage: python3 -I c2156_profile_files.py RUNTIME_DIR STORE_DIR
  RUNTIME_DIR  the runtime host's profiles: wall.collapsed (the wall profile, non-empty), threads.tsv.gz (the
               per-thread CPU samples, non-empty) and dump<n>.txt thread dumps, at least one and each a full dump
  STORE_DIR    the store's profiler export: mprof-<seconds>-<HHMM>.jsonl with at least one profiled operation (a line
               with "op" next to its header lines)
Prints the counts as JSON; exits 1 naming what is missing, since a profile can only be taken again with another run.
Standard library only.
"""
import glob
import json
import os
import sys


def main():
    if len(sys.argv) != 3:
        sys.exit("usage: c2156_profile_files.py RUNTIME_DIR STORE_DIR")
    rt, store = sys.argv[1:]
    missing = [f"{rt}/{n} empty or absent" for n in ("wall.collapsed", "threads.tsv.gz")
               if not os.path.isfile(os.path.join(rt, n)) or os.path.getsize(os.path.join(rt, n)) == 0]
    dumps = sorted(glob.glob(os.path.join(rt, "dump*.txt")))
    # asprof jcmd writes its error instead of the dump into the file when the attach fails.
    broken = [d for d in dumps if "Full thread dump" not in open(d, errors="replace").read()]
    if not dumps:
        missing.append(f"{rt}/dump*.txt: no thread dump")
    missing += [f"{d}: not a full thread dump" for d in broken]
    ops = 0
    for p in glob.glob(os.path.join(store, "mprof-*.jsonl")):
        ops += sum(1 for line in open(p) if line.startswith("{") and "op" in json.loads(line))
    if ops == 0:
        missing.append(f"{store}/mprof-*.jsonl: no profiled operation")
    if missing:
        sys.exit(f"c2156_profile_files: {missing}")
    print(json.dumps({"threadDumps": len(dumps), "storeOps": ops}))


if __name__ == "__main__":
    main()
