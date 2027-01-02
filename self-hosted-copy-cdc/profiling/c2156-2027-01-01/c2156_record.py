#!/usr/bin/env python3
"""One record of a #2156 campaign run, from its run directory; checks the run belongs to its group.

Usage: python3 -I c2156_record.py GROUP SPEC ROUND RESULTS LABEL CAMPAIGN_DIR HARNESS ENV
  SPEC          the group's settings, space separated: "build condition ring dupEvery probe overwrite"; dupEvery is
                "-" on a group without the duplicate patch, overwrite is 1 on a group with the forced-overwrite patch
  RESULTS       the run's results dir (~/copybench/results/<env>---<label>), holding LABEL/ from
                rig/run-on-cluster.sh
  CAMPAIGN_DIR  images.tsv (one line per group: group, image branch, commit, image tag) and
                <label>.netem-{before,after}.json (storeRttMs and targetRttMs measured before and after the run)
  HARNESS       the harness commit the run used
Prints the record as JSON. Exits 1 with {"error": ...} as the last line when a check fails: verify or SRS evidence
failed, the store probe has no sample or ended before the replay did, the server image is not the group's commit or
was started without JAVA_TOOL_OPTIONS, the reinstall saw other than one member, the store metrics hold other than one
ring or no append, the read-ahead facts are present on a build other than V4 or missing on V4, no GC pause fell inside
the timer, a counting-patch part of bench.json is null (loadCommands only when the store counted loads, readDurable
only when the reader gap reached the ring's capacity), the counting patch's load count is not the store's, the
duplicate part is null on a group with a duplicate patch or present elsewhere, or the forced-overwrite part is missing
or has no overwritten record on a group with the overwrite patch, or is present elsewhere.
Standard library only.
"""
import json
import os
import sys



def fail(msg):
    print(json.dumps({"error": msg}))
    sys.exit(1)


def load(path):
    with open(path) as f:
        return json.load(f)


def main():
    if len(sys.argv) != 9:
        sys.exit("usage: c2156_record.py GROUP SPEC ROUND RESULTS LABEL CAMPAIGN_DIR HARNESS ENV")
    group, spec, rnd, res, label, cdir, harness, env = sys.argv[1:]
    build, condition, ring, dup, _probe, overwrite = spec.split()
    ring, dup_every = int(ring), None if dup == "-" else int(dup)
    run = os.path.join(res, label)
    s = load(os.path.join(run, "summary.json"))
    server = load(os.path.join(run, "server.json"))
    reset = load(os.path.join(run, "reset-runtime.json"))
    images = {l.split()[0]: l.split() for l in open(os.path.join(cdir, "images.tsv")) if l.strip()}
    if group not in images:
        fail(f"no image recorded for {group}")
    _, branch, commit, tag = images[group]

    if s["verify"] != "PASS" or s["srsOk"] is not True:
        fail(f"verify {s['verify']}, srsOk {s['srsOk']}")
    probe = os.path.join(res, "nodes/store/probe", label, "ss.jsonl")
    last = max((json.loads(l)["t"] for l in open(probe) if l.startswith("{")), default=None)
    if last is None:
        fail(f"store probe {probe} holds no sample")
    if last < s["matchEpochMs"]:
        fail(f"store probe ended at {last}, before the replay's end {s['matchEpochMs']}")
    if server["baseRevision"] != commit:
        fail(f"server image revision {server['baseRevision']}, want {commit}")
    # run-copy.sh writes null when the container has no JAVA_TOOL_OPTIONS; every group runs with the installed default,
    # which carries the -Xlog:gc option the GC counts come from.
    if server["javaToolOptions"] is None:
        fail("server started without JAVA_TOOL_OPTIONS")
    if reset.get("members") != 1 or reset.get("ok") is not True:
        fail(f"reinstall verification {reset}, want exactly one member")
    total = s["srsStore"]["total"]
    # Every group replays BACKLOG events through one ring (c2156_table.py's percentile columns assume one); a
    # ring without appends means the metrics were not collected from the replay.
    if total["rings"] != 1 or total["appendDuration"]["count"] == 0:
        fail(f"store metrics of {total['rings']} rings with {total['appendDuration']['count']} appends, want one ring "
             "with appends")
    read_ahead = total["readAhead"]
    if (read_ahead is not None) != (build == "V4"):
        fail(f"read-ahead facts {'present' if read_ahead is not None else 'missing'} on {build}")
    bench = s["bench"]
    loads = total["loads"]
    # The counting patch prints SRS_LOAD_COMMANDS and SRS_READ_DURABLE only once a load or a durable read happened, so
    # a run without any has no such line: no load when the store counted none (from V2 on durable reads bypass the
    # ring store; a reader that never falls behind the ring's head, as at ring 8192, loads nothing), no durable read
    # when the sampled reader gap stayed below the ring's capacity (SrsRingReader.drain reads durably only below the
    # head). Otherwise a missing part is a collection failure.
    gap = bench["sequenceGap"]
    none_expected = {"loadCommands": loads == 0, "readDurable": gap is not None and gap["max"] < ring}
    for part in ("sequenceGap", "loadCommands", "readDurable"):
        if bench[part] is None and not none_expected.get(part, False):
            fail(f"bench.{part} is null: no counting-patch lines inside the timer")
    if bench["loadCommands"] is not None and bench["loadCommands"]["loads"] != loads:
        fail(f"counting patch saw {bench['loadCommands']['loads']} loads, the store metrics {loads}")
    if (bench["duplicateAppends"] is not None) != (dup_every is not None):
        fail(f"duplicate lines {'present' if bench['duplicateAppends'] is not None else 'missing'} on {group}")
    # An overwrite group answers its question only if some ring read really had to load overwritten records back;
    # attempts whose wait timed out have overwritten=0. A harness before the commit that keeps SRS_FORCED_OVERWRITE
    # lines writes no forcedOverwrite key, which for an image without the patch means the same as null.
    forced = bench.get("forcedOverwrite")
    if overwrite == "1" and (forced is None or forced["overwritten"] == 0):
        fail(f"no overwritten record in the forced-overwrite lines on {group}: {forced}")
    if overwrite != "1" and forced is not None:
        fail(f"forced-overwrite lines present on {group}")

    # A timed replay of minutes always has young-GC pauses; none inside the timer means the timed JVM's GC log was
    # not read (gc_summary.py counts only what falls inside the timer).
    if s["gc"]["timer"]["pauses"] == 0:
        fail("no GC pause inside the timer")

    netem = {k: load(os.path.join(cdir, f"{label}.netem-{k}.json")) for k in ("before", "after")}
    startup_ms = s["startToReadyMs"] + s["readyToResumeMs"]
    print(json.dumps({
        "group": group, "round": int(rnd), "label": label, "env": env, "build": build, "condition": condition,
        "ring": ring, "dupEvery": dup_every,
        "image": {"branch": branch, "commit": commit, "tag": f"copybench/tapstate:{tag}", "imageId": server["imageId"],
                  "javaToolOptions": server["javaToolOptions"]},
        "harness": harness, "resultsDir": res, "members": reset["members"], "netem": netem,
        "timing": {"totalS": s["startToMatchSeconds"], "startupS": round(startup_ms / 1000, 3),
                   "replayS": round(s["resumeToMatchMs"] / 1000, 3), "opsPerSecond": s["opsPerSecond"],
                   "startEpochMs": s["startEpochMs"], "matchEpochMs": s["matchEpochMs"]},
        "verify": s["verify"], "srsOk": s["srsOk"], "gc": s["gc"]["timer"], "srsStore": s["srsStore"],
        "bench": bench}, indent=1))


if __name__ == "__main__":
    main()
