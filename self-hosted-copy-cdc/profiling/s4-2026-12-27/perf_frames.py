"""perf_frames.py PERF_SCRIPT_GZ [ROOT_FRAME]: where mongod's CPU goes inside one kind of command.

PERF_SCRIPT_GZ is `perf script -F comm,tid,time,ip,sym` of perf.sh's perf.data, gzipped (one sample per block, leaf
frame first). Keeps the samples of conn* threads whose stack holds ROOT_FRAME (default `CmdUpdate::Invocation::typedRun`,
the update command) and prints: samples per command kind over all conn threads, then, for the kept samples, the share
of the first matching bucket walking from the leaf up (buckets are substrings of frame names), and the top 25 leaf frames.
    python3 -I perf_frames.py perf-script.txt.gz
"""
import collections, gzip, sys

path = sys.argv[1]
root = sys.argv[2] if len(sys.argv) > 2 else "CmdUpdate::Invocation::typedRun"
# Walked leaf to root; the first bucket whose substring appears in a frame takes the sample.
BUCKETS = [
    ("tcmalloc (allocator)", ("tcmalloc", "operator new", "operator delete", "__libc_malloc", "free(")),
    ("WiredTiger insert / cursor", ("__wt_", "WiredTigerRecordStore", "WiredTigerIndex", "WiredTigerRecoveryUnit")),
    ("oplog / op observer", ("OpObserver", "repl::logOp", "TransactionParticipant")),
    ("index keys", ("IndexAccessMethod", "KeyString", "key_string")),
    ("pipeline update parse (Expression / DocumentSource / Pipeline)", ("Expression", "DocumentSource", "Pipeline::", "LiteParsed")),
    ("update driver / canonical update / modifiers", ("UpdateDriver", "CanonicalUpdate", "parseUpdate", "write_ops::UpdateModification",
                                                       "PipelineExecutor", "ObjectReplaceExecutor", "UpdateNode", "update_oplog")),
    ("query planning / canonical query", ("CanonicalQuery", "QueryPlanner", "getExecutor", "MatchExpression", "parsed_find", "ParsedUpdate")),
    ("mutable BSON / Value / Document", ("mutablebson", "mongo::Value", "mongo::Document", "MutableDocument", "DocumentStorage")),
    ("BSON build / validate", ("BSONObjBuilder", "BSONObj", "BSONElement", "validateBSON", "BSONArrayBuilder")),
    ("upsert stage", ("UpsertStage", "UpdateStage")),
    ("curop / profiling / logging", ("CurOp", "OpDebug", "logv2", "profile")),
]

kinds = collections.Counter()
buckets = collections.Counter()
leaves = collections.Counter()
kept = 0
with gzip.open(path, "rt") as f:
    block = []
    for line in list(f) + [""]:
        if line.strip():
            block.append(line.rstrip("\n"))
            continue
        if not block:
            continue
        head, frames = block[0], [b.strip().split(" ", 1)[-1] for b in block[1:]]
        block = []
        if not head.split()[0].startswith("conn"):
            continue
        kind = next((fr.split("::Invocation")[0].split("<")[-1] for fr in frames if "::Invocation::run" in fr or "typedRun" in fr), "other")
        kinds[kind] += 1
        if not any(root in fr for fr in frames):
            continue
        kept += 1
        leaves[frames[0][:140] if frames else "?"] += 1
        for fr in frames:
            b = next((name for name, subs in BUCKETS if any(s in fr for s in subs)), None)
            if b:
                buckets[b] += 1
                break
        else:
            buckets["other"] += 1

total = sum(kinds.values())
print(f"conn samples {total}; by command:")
for k, n in kinds.most_common(12):
    print(f"  {n / total * 100:5.1f}%  {k}")
print(f"\nsamples with {root}: {kept} ({kept / total * 100:.1f}% of conn samples); first bucket from the leaf:")
for b, n in buckets.most_common():
    print(f"  {n / kept * 100:5.1f}%  {b}")
print("\ntop leaf frames:")
for fr, n in leaves.most_common(25):
    print(f"  {n / kept * 100:5.1f}%  {fr}")
