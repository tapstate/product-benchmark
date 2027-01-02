"""Groups the commands c2156-reload-commands.sh exported into transactions (lsid + txnNumber, in profile order) and
prints JSON: how many transactions have each command sequence (command:collection), and for the reload
transactions (those that read srs_events and start with the cache_identity aggregate) up to SAMPLES of them in full,
each command with its filter or pipeline. Exits 1 when the export holds no transaction.
  python3 -I c2156_reload_txns.py commands.jsonl [SAMPLES]
"""
import collections
import json
import sys


def transactions(lines):
    groups = collections.OrderedDict()
    for line in lines:
        e = json.loads(line)
        if "window" in e or e.get("txn") is None:
            continue
        groups.setdefault((json.dumps(e["lsid"], sort_keys=True), json.dumps(e["txn"], sort_keys=True)), []).append(e)
    return list(groups.values())


def step(e):
    return f'{e["cmd"]}:{e["ns"].split(".", 1)[1]}'


def is_reload(t):
    return step(t[0]).startswith("aggregate:cache_identity") and any(step(e) == "find:srs_events" for e in t)


def main():
    if len(sys.argv) not in (2, 3):
        sys.exit("usage: c2156_reload_txns.py commands.jsonl [SAMPLES]")
    samples = int(sys.argv[2]) if len(sys.argv) == 3 else 3
    with open(sys.argv[1]) as f:
        txns = transactions(f)
    if not txns:
        sys.exit("c2156_reload_txns: no transaction in the export")
    shapes = collections.Counter(" ".join(step(e) for e in t) for t in txns)
    reloads = [t for t in txns if is_reload(t)]
    print(json.dumps({
        "transactions": len(txns), "reloads": len(reloads),
        "reloadCommandCounts": dict(collections.Counter(len(t) for t in reloads)),
        "shapes": [{"count": n, "commands": s} for s, n in shapes.most_common()],
        "sampleReloads": [[{"ts": e["ts"], "command": step(e), "filter": e.get("filter"), "pipeline": e.get("pipeline"),
                            "sort": e.get("sort"), "limit": e.get("limit"), "nreturned": e.get("nreturned")} for e in t]
                          for t in reloads[:samples]]}, indent=1))


if __name__ == "__main__":
    main()
