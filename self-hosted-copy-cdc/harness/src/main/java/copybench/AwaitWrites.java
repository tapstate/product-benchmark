package copybench;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.regex.Pattern;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.Document;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;

/**
 * Waits until the target mongod has executed a given number of update statements on one collection: the update count
 * of that namespace in the top command, not serverStatus, whose server-wide counters also count mongod's own writes
 * (the logical session refresh of config.system.sessions). Each poll is one top command, so its cost does not grow
 * with the data. The baseline is read before the ready file is written, so the caller
 * must not let anything write to the target until that file exists. With a store, every poll also appends the SRS ring
 * bounds to a timeline file.
 */
final class AwaitWrites {
    private AwaitWrites() {
    }

    /**
     * Appends one JSON line per poll: {t, targetUpdates, rings: {id: largestSequence}}. The rings are the store cache
     * db's srs_log_bounds documents, one per ring; the anchored _id prefix makes each read an _id index lookup of a
     * few tiny documents, so a poll costs the same at any data size.
     */
    private static final class Timeline implements AutoCloseable {
        private static final Pattern RING_ID = Pattern.compile("^srs-log-bounds:srs\\.");
        private static final JsonWriterSettings JSON = JsonWriterSettings.builder().outputMode(JsonMode.RELAXED).build();
        private final MongoClient store;
        private final MongoCollection<BsonDocument> bounds;
        private final BufferedWriter out;

        Timeline(Options o) throws IOException {
            store = MongoClients.create(o.storeUri);
            bounds = store.getDatabase(o.storeDb).getCollection("srs_log_bounds", BsonDocument.class);
            out = Files.newBufferedWriter(Path.of(o.timeline), StandardCharsets.UTF_8);
        }

        void append(long epochMs, long targetUpdates) throws IOException {
            Document rings = new Document();
            for (BsonDocument d : bounds.find(Filters.regex("_id", RING_ID))
                    .projection(Projections.include("largestSequence"))) {
                if (!d.isNumber("largestSequence")) {
                    throw new IllegalStateException("SRS ring without a numeric largestSequence: " + d.toJson());
                }
                rings.append(d.getString("_id").getValue(), d.getNumber("largestSequence").longValue());
            }
            Document line = new Document("t", epochMs).append("targetUpdates", targetUpdates).append("rings", rings);
            out.write(line.toJson(JSON));
            out.newLine();
            out.flush();
        }

        @Override
        public void close() throws IOException {
            try {
                out.close();
            } finally {
                store.close();
            }
        }
    }

    /** Update statements on the namespace so far; 0 while top has no entry for it. */
    static long read(Target target, String ns) {
        BsonDocument totals = target.client.getDatabase("admin")
                .runCommand(new BsonDocument("top", new BsonInt32(1)), BsonDocument.class).getDocument("totals");
        return totals.isDocument(ns) ? totals.getDocument(ns).getDocument("update").getNumber("count").longValue() : 0;
    }

    /**
     * Polls every pollMillis on a monotonic schedule. firstMatchEpochMs is taken when the first poll at or above the
     * threshold returns (upper bound); lastBelowEpochMs is the start of the last poll below it (lower bound). Epoch
     * values only place the interval on the timeline; the waiting itself uses System.nanoTime. A timeline line's t is
     * the start of its poll.
     */
    static boolean run(Options o, Target target, Document result) throws Exception {
        try (Timeline timeline = o.timeline == null ? null : new Timeline(o)) {
            return run(o, target, timeline, result);
        }
    }

    private static boolean run(Options o, Target target, Timeline timeline, Document result) throws Exception {
        long base = read(target, o.ns);
        Files.writeString(Path.of(o.readyFile), System.currentTimeMillis() + "\n", StandardCharsets.UTF_8);
        long period = o.pollMillis * 1_000_000L;
        long deadline = System.nanoTime() + o.timeoutSeconds * 1_000_000_000L;
        long next = System.nanoTime();
        int polls = 0;
        Long lastBelowEpochMs = null;
        Long firstMatchEpochMs = null;
        long at;
        while (true) {
            long pollStartEpochMs = System.currentTimeMillis();
            at = read(target, o.ns);
            polls++;
            long updates = at - base;
            boolean matched = updates >= o.expectUpdates;
            if (matched) {
                firstMatchEpochMs = System.currentTimeMillis();
            }
            // After the match time, so the store read never delays the timer end.
            if (timeline != null) {
                timeline.append(pollStartEpochMs, updates);
            }
            if (matched) {
                break;
            }
            lastBelowEpochMs = pollStartEpochMs;
            if (System.nanoTime() > deadline) {
                break;
            }
            next += period;
            long sleep = next - System.nanoTime();
            if (sleep > 0) {
                Thread.sleep(sleep / 1_000_000, (int) (sleep % 1_000_000));
            }
        }
        result.append("namespace", o.ns).append("expectUpdates", o.expectUpdates).append("pollMillis", o.pollMillis)
                .append("timeoutSeconds", o.timeoutSeconds)
                .append("baseline", new Document("updateStatements", base))
                .append("atLastPoll", new Document("updateStatements", at - base))
                .append("polls", polls).append("lastBelowEpochMs", lastBelowEpochMs)
                .append("firstMatchEpochMs", firstMatchEpochMs).append("timedOut", firstMatchEpochMs == null);
        if (firstMatchEpochMs == null) {
            System.err.println(Options.AWAIT_WRITES + " TIMED OUT after " + o.timeoutSeconds + "s: "
                    + (at - base) + " of " + o.expectUpdates + " update statements on " + o.ns);
        }
        return firstMatchEpochMs != null;
    }
}
