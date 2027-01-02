#!/usr/bin/env python3
"""Summarize the server's SRS store metrics from a GET /api/pipelines/<id>/metrics response.

Usage: python3 srs_store_metrics.py AFTER_MS METRICS_JSON

Reads, one point per ring (attribute tapstate.srs.ring), the store facts every build carries:
tapstate.pipeline.srs.store.loads and .load.time (counters), .load.round_trips and .append.duration (histograms), and
the read-ahead facts a build with read-ahead adds: .read_ahead.hits, .records, .served, .unused.payload.bytes
(counters), .invalidations (counter, one point per ring and cause), .duration (histogram) and .payload.bytes (gauge).
A response holds either all read-ahead facts or none; readAhead is null for a build without them.
Exit 0 prints, per ring:
  loads, loadTime          counter value and unit
  loadRoundTrips           count, sum, mean, p50/p95/p99 and the distribution (bounds, bucketCounts)
  appendDuration           count, sum, mean, p50/p95/p99
  partitionWaitMs          load.time plus the sum of append.duration, how long the partition thread waited on the store
  readAhead                hits, records, served, servedFraction (served / records), unusedPayloadBytes,
                           invalidations by cause, duration (histogram as above; its count is the batch reads),
                           exactReads (loads minus batch reads, the records read on their own) and payloadBytes (the
                           batch's row payload at the observation, not its peak and not heap)
and under total the same counts summed over the rings (histogram counts and sums, not percentiles).
A percentile is the upper bound of the bucket holding that rank, null when it falls above the last bound.
Exit 3 prints {"waiting": reason} while a store fact is missing or a point was observed at or before AFTER_MS (epoch
milliseconds), so a caller polls until an observation taken after it. Exit 1 on a response that is not that shape.
Standard library only.
"""
import datetime
import json
import math
import re
import sys

PREFIX = "tapstate.pipeline.srs.store."
COUNTERS = {"loads": PREFIX + "loads", "loadTime": PREFIX + "load.time"}
HISTOGRAMS = {"loadRoundTrips": PREFIX + "load.round_trips", "appendDuration": PREFIX + "append.duration"}
RA = PREFIX + "read_ahead."
RA_COUNTERS = {"hits": RA + "hits", "records": RA + "records", "served": RA + "served",
               "unusedPayloadBytes": RA + "unused.payload.bytes"}
RA_INVALIDATIONS = RA + "invalidations"
RA_DURATION = RA + "duration"
RA_GAUGE = RA + "payload.bytes"
RA_FACTS = [*RA_COUNTERS.values(), RA_INVALIDATIONS, RA_DURATION, RA_GAUGE]
RING = "tapstate.srs.ring"
CAUSE = "cause"
# java.time.Instant.toString(): 0, 3, 6 or 9 fraction digits, always UTC.
INSTANT = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?Z$")


def epoch_ms(text):
    m = INSTANT.match(text)
    if not m:
        sys.exit(f"srs_store_metrics: unreadable instant {text!r}")
    whole = datetime.datetime.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S").replace(tzinfo=datetime.timezone.utc)
    return whole.timestamp() * 1000 + int((m.group(2) or "0").ljust(9, "0")) / 1e6


def rank_bound(point, quantile):
    count, bounds, buckets = point["count"], point["bounds"], point["bucketCounts"]
    if count == 0:
        return None
    rank, seen = max(1, math.ceil(quantile * count)), 0
    for i, n in enumerate(buckets):
        seen += n
        if seen >= rank:
            return bounds[i] if i < len(bounds) else None


def histogram(point, unit, distribution=False):
    if len(point["bucketCounts"]) != len(point["bounds"]) + 1 or sum(point["bucketCounts"]) != point["count"]:
        sys.exit(f"srs_store_metrics: inconsistent histogram point {point}")
    h = {"count": point["count"], "sum": point["sum"], "unit": unit,
         "mean": point["sum"] / point["count"] if point["count"] else None,
         **{f"p{round(q * 100)}": rank_bound(point, q) for q in (0.50, 0.95, 0.99)}}
    if distribution:
        h["bounds"], h["bucketCounts"] = point["bounds"], point["bucketCounts"]
    return h


def ring_of(point):
    return point["attributes"][RING]


def main():
    if len(sys.argv) != 3:
        sys.exit("usage: srs_store_metrics.py AFTER_MS METRICS_JSON")
    after = int(sys.argv[1])
    facts = {f["name"]: f for f in json.load(open(sys.argv[2]))["facts"]}
    store = [*COUNTERS.values(), *HISTOGRAMS.values()]
    missing = [n for n in store if n not in facts or not facts[n]["points"]]
    if missing:
        print(json.dumps({"waiting": f"no points for {missing}"}))
        sys.exit(3)
    present = [n for n in RA_FACTS if n in facts]
    if present and len(present) != len(RA_FACTS):
        sys.exit(f"srs_store_metrics: only some read-ahead facts present: {present}")
    names = store + present
    stale = [f"{n} at {p['observedAt']}" for n in names for p in facts[n]["points"] if epoch_ms(p["observedAt"]) <= after]
    if stale:
        print(json.dumps({"waiting": f"observed at or before {after}: {stale}"}))
        sys.exit(3)

    rings = {}
    for key, name in COUNTERS.items():
        for p in facts[name]["points"]:
            rings.setdefault(ring_of(p), {})[key] = {"value": p["value"], "unit": facts[name]["unit"]}
    for key, name in HISTOGRAMS.items():
        for p in facts[name]["points"]:
            rings.setdefault(ring_of(p), {})[key] = histogram(p, facts[name]["unit"], key == "loadRoundTrips")
    if present:
        for key, name in RA_COUNTERS.items():
            for p in facts[name]["points"]:
                rings.setdefault(ring_of(p), {}).setdefault("readAhead", {})[key] = p["value"]
        for p in facts[RA_INVALIDATIONS]["points"]:
            ra = rings.setdefault(ring_of(p), {}).setdefault("readAhead", {})
            ra.setdefault("invalidations", {})[p["attributes"][CAUSE]] = p["value"]
        for p in facts[RA_DURATION]["points"]:
            rings.setdefault(ring_of(p), {}).setdefault("readAhead", {})["duration"] = histogram(
                p, facts[RA_DURATION]["unit"])
        for p in facts[RA_GAUGE]["points"]:
            rings.setdefault(ring_of(p), {}).setdefault("readAhead", {})["payloadBytes"] = p["value"]

    want = {"loads", "loadTime", "loadRoundTrips", "appendDuration"} | ({"readAhead"} if present else set())
    ra_keys = {*RA_COUNTERS, "invalidations", "duration", "payloadBytes"}
    for ring, r in rings.items():
        if set(r) != want or (present and set(r["readAhead"]) != ra_keys):
            sys.exit(f"srs_store_metrics: ring {ring} lacks some facts: {sorted(r)}")
        if r["loadTime"]["unit"] != "ms" or r["appendDuration"]["unit"] != "s":
            sys.exit(f"srs_store_metrics: unexpected units for ring {ring}")
        r["partitionWaitMs"] = r["loadTime"]["value"] + r["appendDuration"]["sum"] * 1000
        if present:
            ra = r["readAhead"]
            ra["servedFraction"] = ra["served"] / ra["records"] if ra["records"] else None
            ra["exactReads"] = r["loads"]["value"] - ra["duration"]["count"]
        else:
            r["readAhead"] = None

    def total(get):
        return sum(get(r) for r in rings.values())
    summed = {"rings": len(rings), "loads": total(lambda r: r["loads"]["value"]),
              "loadTimeMs": total(lambda r: r["loadTime"]["value"]),
              "loadRoundTrips": {"count": total(lambda r: r["loadRoundTrips"]["count"]),
                                 "sum": total(lambda r: r["loadRoundTrips"]["sum"])},
              "appendDuration": {"count": total(lambda r: r["appendDuration"]["count"]),
                                 "sum": total(lambda r: r["appendDuration"]["sum"])},
              "partitionWaitMs": total(lambda r: r["partitionWaitMs"]), "readAhead": None}
    if present:
        summed["readAhead"] = {
            **{k: total(lambda r, k=k: r["readAhead"][k]) for k in RA_COUNTERS},
            "invalidations": {c: total(lambda r, c=c: r["readAhead"]["invalidations"].get(c, 0))
                              for c in sorted({c for r in rings.values() for c in r["readAhead"]["invalidations"]})},
            "batchReads": total(lambda r: r["readAhead"]["duration"]["count"]),
            "batchReadSeconds": total(lambda r: r["readAhead"]["duration"]["sum"]),
            "exactReads": total(lambda r: r["readAhead"]["exactReads"]),
            "payloadBytes": total(lambda r: r["readAhead"]["payloadBytes"])}
    observed = max((p["observedAt"] for n in names for p in facts[n]["points"]), key=epoch_ms)
    print(json.dumps({"observedAt": observed, "rings": rings, "total": summed}))


if __name__ == "__main__":
    main()
