#!/usr/bin/env python3
"""Summarize the benchmark-only lines a patched server prints to stdout, inside a run's timer.

Usage: python3 bench_lines.py START_MS END_MS BENCH_LINES

BENCH_LINES holds the server's SRS_SEQUENCE_GAP, SRS_LOAD_COMMANDS, SRS_READ_DURABLE, SRS_DUPLICATE_APPEND and
SRS_FORCED_OVERWRITE lines (rig/run-copy.sh takes them from docker logs); each is "<KIND> atMs=<epoch ms> key=value
...". Prints JSON, each part null when none of its lines fall in its window:
  sequenceGap       the per-ring, once-a-second samples between START_MS and END_MS pooled: samples, p50, p95
                    (nearest rank), max and over1024, the share of samples with gap > 1024
  loadCommands      the last cumulative line at or after START_MS: the timed JVM's totals from its start to when the
                    lines were copied (no read back follows the replay): loads, transactions, retriedLoads,
                    started.<command> and failed.<command> counts, and perTransaction, each started count divided by
                    transactions
  readDurable       the last cumulative SRS_READ_DURABLE line at or after START_MS, same window: batches, the
                    readBatch calls of SrsRingReader.readDurable, and records, what they returned
  duplicateAppends  the constructed batches between START_MS and END_MS: batches, appendMs and prewriteMs summed,
                    and netMs, each batch's appendMs minus its prewriteMs (the append histogram's sample includes the
                    prewrite): mean and p50, p95, p99 (nearest rank)
  forcedOverwrite   the forced-overwrite patch's attempts between START_MS and END_MS, one line each: attempts,
                    overwrites (the attempts with overwritten > 0) and overwritten, the records summed over them that
                    the ring read had to load back from the store (an attempt whose wait timed out has overwritten=0)
Exits non-zero on a line it cannot read. Standard library only.
"""
import json
import math
import sys

KINDS = ("SRS_SEQUENCE_GAP", "SRS_LOAD_COMMANDS", "SRS_READ_DURABLE", "SRS_DUPLICATE_APPEND", "SRS_FORCED_OVERWRITE")


def parse(line):
    kind, *pairs = line.split(" ")
    if kind not in KINDS or not pairs or not pairs[0].startswith("atMs=") or not all("=" in p for p in pairs):
        sys.exit(f"bench_lines: unreadable line {line[:200]!r}")
    fields = dict(p.split("=", 1) for p in pairs)
    return kind, int(fields.pop("atMs")), fields


def rank(values, quantile):
    return values[max(0, math.ceil(quantile * len(values)) - 1)]


def main():
    if len(sys.argv) != 4:
        sys.exit("usage: bench_lines.py START_MS END_MS BENCH_LINES")
    start, end = int(sys.argv[1]), int(sys.argv[2])
    gaps, last_load, last_durable, duplicates, overwritten = [], None, None, [], []
    with open(sys.argv[3]) as f:
        for line in f.read().splitlines():
            try:
                kind, at, fields = parse(line)
            except ValueError:
                sys.exit(f"bench_lines: unreadable line {line[:200]!r}")
            if kind == "SRS_LOAD_COMMANDS" and at >= start:
                last_load = fields
            elif kind == "SRS_READ_DURABLE" and at >= start:
                last_durable = {k: int(v) for k, v in fields.items()}
            elif start <= at <= end and kind == "SRS_SEQUENCE_GAP":
                gaps.append(int(fields["gap"]))  # a missing field fails the run with a KeyError naming it
            elif start <= at <= end and kind == "SRS_DUPLICATE_APPEND":
                duplicates.append(fields)
            elif start <= at <= end and kind == "SRS_FORCED_OVERWRITE":
                overwritten.append(int(fields["overwritten"]))
    gap = None
    if gaps:
        gaps.sort()
        gap = {"samples": len(gaps), "p50": rank(gaps, 0.50), "p95": rank(gaps, 0.95), "max": gaps[-1],
               "over1024": round(sum(1 for g in gaps if g > 1024) / len(gaps), 4)}
    load = None
    if last_load is not None:
        load = {k: int(v) for k, v in last_load.items()}
        transactions = load["transactions"]
        load["perTransaction"] = {k[len("started."):]: round(v / transactions, 3) if transactions else None
                                  for k, v in load.items() if k.startswith("started.")}
    duplicate = None
    if duplicates:
        net = sorted(float(d["appendMs"]) - float(d["prewriteMs"]) for d in duplicates)
        duplicate = {"batches": len(duplicates),
                     "appendMs": round(sum(float(d["appendMs"]) for d in duplicates), 3),
                     "prewriteMs": round(sum(float(d["prewriteMs"]) for d in duplicates), 3),
                     "netMs": {"mean": round(sum(net) / len(net), 3),
                               **{f"p{round(q * 100)}": round(rank(net, q), 3) for q in (0.50, 0.95, 0.99)}}}
    forced = None
    if overwritten:
        forced = {"attempts": len(overwritten), "overwrites": sum(1 for n in overwritten if n > 0),
                  "overwritten": sum(overwritten)}
    print(json.dumps({"sequenceGap": gap, "loadCommands": load, "readDurable": last_durable,
                      "duplicateAppends": duplicate, "forcedOverwrite": forced}))


if __name__ == "__main__":
    main()
