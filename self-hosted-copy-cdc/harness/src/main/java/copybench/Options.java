package copybench;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Parsed command line. Unknown or malformed options are errors, never ignored. */
final class Options {
    static final String USAGE = """
            usage: java -jar copybench.jar <load|prewrite|direct|verify> --uri <mongodb-uri>
                     [--db copybench] [--coll items] --seed S --initial N --backlog M
                     [--insert-ratio 0.5] [--update-fields small|full]
                     [--batch 1024 (prewrite 10000)] [--concurrency 4 (direct only)] [--write-concern majority] [--journal true]
                     [--out result.json]
                   java -jar copybench.jar await-writes --uri <mongodb-uri> --ns DB.COLL --expect-updates N --ready-file F
                     [--timeout-s 600] [--poll-ms 100] [--store-uri <mongodb-uri> --store-db D --timeline f.jsonl]
                     [--out result.json]""";

    private static final Set<String> VALUED = Set.of("uri", "db", "coll", "seed", "initial", "backlog",
            "insert-ratio", "update-fields", "batch", "concurrency", "write-concern", "journal", "timeout-s",
            "poll-ms", "out", "ns", "expect-updates", "ready-file", "store-uri", "store-db", "timeline");
    private static final Set<String> AWAIT_ONLY = Set.of("ns", "expect-updates", "ready-file", "timeout-s", "poll-ms",
            "store-uri", "store-db", "timeline");
    private static final Set<String> TIMELINE = Set.of("store-uri", "store-db", "timeline");
    static final String AWAIT_WRITES = "await-writes";
    static final Set<String> COMMANDS = Set.of("load", "prewrite", "direct", "verify", AWAIT_WRITES);
    // Equal to Tapstate's Copy sink defaults at revision 1b8c0e08 (BatchSpec.DEFAULT_MAX_RECORDS = 1024 and
    // ParallelismRequest.Kind.SINK(4)), so the default direct run is the configuration matched to Copy CDC.
    static final int DEFAULT_BATCH = 1024;
    static final int DEFAULT_DIRECT_CONCURRENCY = 4;
    // Prewrite is untimed setup, so it is not matched to the sink; large client-level bulk writes keep it fast.
    static final int DEFAULT_PREWRITE_BATCH = 10_000;

    final String command;
    final String uri;
    final String db;
    final String coll;
    final Workload workload;
    final int batch;
    final int concurrency;
    final String writeConcern;
    final boolean journal;
    /** await-writes: the namespace (db.coll) whose update statements it counts. */
    final String ns;
    final long expectUpdates;
    final String readyFile;
    final int timeoutSeconds;
    final int pollMillis;
    /** SRS ring timeline of await-writes: all three set or all null. */
    final String storeUri;
    final String storeDb;
    final String timeline;
    final String out;

    Options(String[] args) {
        if (args.length == 0 || !COMMANDS.contains(args[0])) {
            throw new UsageException("first argument must be one of " + COMMANDS);
        }
        command = args[0];
        Map<String, String> v = new HashMap<>();
        for (int i = 1; i < args.length; i++) {
            if (!args[i].startsWith("--")) {
                throw new UsageException("unexpected argument: " + args[i]);
            }
            String name = args[i].substring(2);
            if (!VALUED.contains(name)) {
                throw new UsageException("unknown option: --" + name);
            }
            if (i + 1 >= args.length) {
                throw new UsageException("missing value for --" + name);
            }
            String value = args[++i];
            if (v.put(name, value) != null) {
                throw new UsageException("duplicate option: --" + name);
            }
        }
        uri = required(v, "uri");
        out = v.get("out");
        if (command.equals(AWAIT_WRITES)) {
            for (String name : v.keySet()) {
                if (!name.equals("uri") && !name.equals("out") && !AWAIT_ONLY.contains(name)) {
                    throw new UsageException("--" + name + " does not apply to " + AWAIT_WRITES);
                }
            }
            ns = required(v, "ns");
            if (ns.indexOf('.') <= 0 || ns.endsWith(".")) {
                throw new UsageException("--ns must be db.coll: " + ns);
            }
            expectUpdates = parseLong(required(v, "expect-updates"), "expect-updates");
            if (expectUpdates <= 0) {
                throw new UsageException("--expect-updates must be positive: " + expectUpdates);
            }
            readyFile = required(v, "ready-file");
            timeoutSeconds = positive(v.getOrDefault("timeout-s", "600"), "timeout-s");
            pollMillis = positive(v.getOrDefault("poll-ms", "100"), "poll-ms");
            long given = TIMELINE.stream().filter(v::containsKey).count();
            if (given != 0 && given != TIMELINE.size()) {
                throw new UsageException("--store-uri, --store-db and --timeline go together");
            }
            storeUri = v.get("store-uri");
            storeDb = v.get("store-db");
            timeline = v.get("timeline");
            db = "admin";
            coll = "unused"; // Target opens a collection handle; await-writes only runs top
            workload = null;
            batch = 0;
            concurrency = 0;
            writeConcern = "majority";
            journal = true;
            return;
        }
        for (String name : AWAIT_ONLY) {
            if (v.containsKey(name)) {
                throw new UsageException("--" + name + " only applies to " + AWAIT_WRITES);
            }
        }
        ns = null;
        expectUpdates = 0;
        readyFile = null;
        timeoutSeconds = 0;
        pollMillis = 0;
        storeUri = null;
        storeDb = null;
        timeline = null;
        db = v.getOrDefault("db", "copybench");
        coll = v.getOrDefault("coll", "items");
        String fields = v.getOrDefault("update-fields", "small");
        if (!fields.equals("small") && !fields.equals("full")) {
            throw new UsageException("--update-fields must be small or full: " + fields);
        }
        workload = new Workload(
                parseLong(required(v, "seed"), "seed"),
                parseInt(required(v, "initial"), "initial"),
                parseInt(required(v, "backlog"), "backlog"),
                parseDouble(v.getOrDefault("insert-ratio", "0.5"), "insert-ratio"),
                Workload.UpdateFields.valueOf(fields.toUpperCase(Locale.ROOT)));
        int defaultBatch = command.equals("prewrite") ? DEFAULT_PREWRITE_BATCH : DEFAULT_BATCH;
        batch = positive(v.getOrDefault("batch", String.valueOf(defaultBatch)), "batch");
        if (v.containsKey("concurrency") && !command.equals("direct")) {
            throw new UsageException("--concurrency only applies to direct; load and prewrite keep trace order");
        }
        concurrency = command.equals("direct")
                ? positive(v.getOrDefault("concurrency", String.valueOf(DEFAULT_DIRECT_CONCURRENCY)), "concurrency")
                : 1;
        writeConcern = v.getOrDefault("write-concern", "majority");
        String j = v.getOrDefault("journal", "true");
        if (!j.equals("true") && !j.equals("false")) {
            throw new UsageException("--journal must be true or false: " + j);
        }
        journal = Boolean.parseBoolean(j);
    }

    private static String required(Map<String, String> v, String name) {
        String value = v.get(name);
        if (value == null) {
            throw new UsageException("missing required option --" + name);
        }
        return value;
    }

    private static long parseLong(String s, String name) {
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            throw new UsageException("--" + name + " must be an integer: " + s);
        }
    }

    private static int parseInt(String s, String name) {
        try {
            return Integer.parseInt(s);
        } catch (NumberFormatException e) {
            throw new UsageException("--" + name + " must be an integer: " + s);
        }
    }

    private static double parseDouble(String s, String name) {
        try {
            return Double.parseDouble(s);
        } catch (NumberFormatException e) {
            throw new UsageException("--" + name + " must be a number: " + s);
        }
    }

    private static int positive(String s, String name) {
        int n = parseInt(s, name);
        if (n <= 0) {
            throw new UsageException("--" + name + " must be positive: " + s);
        }
        return n;
    }

    static final class UsageException extends RuntimeException {
        UsageException(String message) {
            super(message);
        }
    }
}
