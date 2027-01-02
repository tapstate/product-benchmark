#!/usr/bin/env python3
"""Count the GC pauses inside a run's timer from the server's GC logs.

Usage: python3 gc_summary.py START_MS END_MS GC_LOG...

The logs are written with -Xlog:gc:file=...:time,uptime:filecount=0 (tapstate/install.sh), so every line starts
with [<ISO-8601 time>][<uptime>]. A pause is a line "GC(<id>) Pause ... <duration>ms", which G1, Parallel, Serial and
Shenandoah log under the gc tag; its time is when it was logged, at its end. ZGC logs its pauses under gc,phases
only, so a log of a ZGC JVM is refused rather than read as one without pauses. Prints JSON: the log files, and the
number and total milliseconds of the pauses logged between START_MS and END_MS (epoch milliseconds, both included).
Exits non-zero on a line whose decorations it cannot read, so a changed log format fails instead of counting nothing;
only a last line without its newline, which the running server may still be writing, is skipped. Standard library
only.
"""
import datetime
import json
import os
import re
import sys

LINE = re.compile(r"^\[([^\]]+)\]\[[^\]]+\] (.*)$")
PAUSE = re.compile(r"^GC\(\d+\) Pause .* (\d+(?:\.\d+)?)ms$")


def main():
    if len(sys.argv) < 4:
        sys.exit("usage: gc_summary.py START_MS END_MS GC_LOG...")
    start, end = int(sys.argv[1]), int(sys.argv[2])
    pauses, pause_ms = 0, 0.0
    for path in sys.argv[3:]:
        with open(path) as f:
            for number, line in enumerate(f, 1):
                if not line.endswith("\n"):
                    break
                line = line[:-1]
                m = LINE.match(line)
                if not m:
                    sys.exit(f"gc_summary: {path}:{number} has no [time][uptime] decorations: {line[:200]}")
                if m.group(2).startswith("Using The Z Garbage Collector"):
                    sys.exit(f"gc_summary: {path} is a ZGC log, whose pauses the gc tag does not carry")
                p = PAUSE.match(m.group(2))
                if not p:
                    continue
                at = datetime.datetime.strptime(m.group(1).rstrip(), "%Y-%m-%dT%H:%M:%S.%f%z").timestamp() * 1000
                if start <= at <= end:
                    pauses += 1
                    pause_ms += float(p.group(1))
    json.dump({"files": [os.path.basename(p) for p in sys.argv[3:]],
               "timer": {"startEpochMs": start, "endEpochMs": end, "pauses": pauses, "pauseMs": round(pause_ms, 3)}},
              sys.stdout)
    print()


if __name__ == "__main__":
    main()
