package io.github.hisardb.program;

import io.github.hisardb.client.Bytes;
import io.github.hisardb.client.HisarDbClient;
import io.github.hisardb.client.HisarDbCollection;
import io.github.hisardb.client.HisarDbException;
import io.github.hisardb.client.Key;
import io.github.hisardb.client.NodeTls;
import io.github.hisardb.client.ScanRange;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Writes and reads without a break while nodes stop, die and move (M3-01), and looks for acknowledged writes that are gone.
 * Each key has one writer, so what a read must find is known: the last acknowledged value. After a write with an unknown
 * outcome, its key is left alone, and the old or the new value is right.
 *
 * <p>Arguments: the directory with tls.crt, tls.key and ca.crt, the incarnation of the cluster in hexadecimal digits, a file
 * whose appearance ends the run, and {@code node=host:port} for each node. It prints every call that took longer than half a
 * second with its end, and last {@code VERIFIED} or {@code WRONG}.
 */
public final class Traffic {
    private static final Duration LIMIT = Duration.ofSeconds(90);
    private static final int WRITERS = 4;
    private static final int KEYS = 50;

    private static final AtomicLong WRITES = new AtomicLong();
    private static final AtomicLong UNKNOWN = new AtomicLong();
    private static final AtomicLong FAILED = new AtomicLong();
    private static final AtomicLong LONGEST = new AtomicLong();
    private static final List<String> WRONG = java.util.Collections.synchronizedList(new ArrayList<>());

    private Traffic() {}

    public static void main(String[] arguments) throws Exception {
        var places = new TreeMap<String, String>();
        for (String each : List.of(arguments).subList(3, arguments.length)) {
            places.put(each.substring(0, each.indexOf('=')), each.substring(each.indexOf('=') + 1));
        }
        var files = Path.of(arguments[0]);
        var end = Path.of(arguments[2]);
        var tls = NodeTls.read(files.resolve("tls.crt"), files.resolve("tls.key"), files.resolve("ca.crt"));
        try (var cluster = HisarDbClient.open(places, tls, Bytes.of(HexFormat.of().parseHex(arguments[1])))) {
            String run = Long.toHexString(System.currentTimeMillis());
            var bounds = List.of(Bytes.utf8("k-1"), Bytes.utf8("k-2"), Bytes.utf8("k-3"));
            var collections = List.of(cluster.createOrdered("traffic-ordered-" + run, bounds, LIMIT),
                    cluster.createHashed("traffic-hashed-" + run, LIMIT));
            say("writes");
            Map<HisarDbCollection, Map<Key, Set<Bytes>>> right = new java.util.HashMap<>();
            var writers = new ArrayList<Thread>();
            for (var collection : collections) {
                var allowed = new ConcurrentHashMap<Key, Set<Bytes>>();
                right.put(collection, allowed);
                for (int w = 0; w < WRITERS; w++) {
                    String name = "k-" + w;
                    writers.add(new Thread(() -> write(collection, name, allowed, end)));
                }
            }
            writers.forEach(Thread::start);
            for (int second = 1; writers.stream().anyMatch(Thread::isAlive); second++) {
                Thread.sleep(1_000);
                if (second % 10 == 0) {
                    say("wrote " + WRITES);
                }
            }
            long keys = 0;
            for (var collection : collections) {
                keys += verify(collection, right.get(collection));
            }
            WRONG.stream().limit(20).forEach(Traffic::say);
            say((WRONG.isEmpty() && WRITES.get() > 0 ? "VERIFIED" : "WRONG") + " writes=" + WRITES + " keys=" + keys
                    + " wrong=" + WRONG.size() + " unknown=" + UNKNOWN + " failed=" + FAILED + " longestMillis=" + LONGEST);
        }
        System.exit(WRONG.isEmpty() && WRITES.get() > 0 ? 0 : 1);
    }

    private static void say(String line) {
        System.out.println(Instant.now() + " " + line);
    }

    private static void write(HisarDbCollection collection, String name, Map<Key, Set<Bytes>> allowed, Path end) {
        var keys = new ArrayList<Key>();
        for (int i = 0; i < KEYS; i++) {
            keys.add(key(collection, name + "-" + i));
        }
        int next = KEYS;
        for (long n = 0; !Files.exists(end); n++) {
            int at = (int) (n % KEYS);
            var key = keys.get(at);
            var value = Bytes.utf8("v" + n);
            try {
                timed("write", collection, () -> collection.put(key, value, LIMIT));
                allowed.put(key, Set.of(value));
                WRITES.incrementAndGet();
            } catch (HisarDbException failed) {
                say("write failed: " + failed);
                if (failed.outcomeUnknown()) {
                    UNKNOWN.incrementAndGet();
                    // Nothing is an answer too if the key was never written.
                    var before = allowed.getOrDefault(key, Set.of(Bytes.EMPTY));
                    allowed.put(key, Set.of(before.iterator().next(), value));
                    keys.set(at, key(collection, name + "-" + next++));
                } else {
                    FAILED.incrementAndGet();
                }
                continue;
            }
            try {
                timed("read", collection, () -> {
                    var found = collection.get(key, LIMIT);
                    if (!found.equals(java.util.Optional.of(value))) {
                        WRONG.add(collection.name() + " " + key + ": wrote " + value.toUtf8() + " and read " + found);
                    }
                });
            } catch (HisarDbException failed) {
                FAILED.incrementAndGet();
                say("read failed: " + failed);
            }
        }
    }

    private static Key key(HisarDbCollection collection, String name) {
        return collection.isHashed() ? Key.of(Bytes.utf8(name), Bytes.EMPTY) : Key.of(Bytes.utf8(name));
    }

    private static void timed(String what, HisarDbCollection collection, Runnable call) {
        long began = System.nanoTime();
        try {
            call.run();
        } finally {
            long millis = (System.nanoTime() - began) / 1_000_000;
            LONGEST.accumulateAndGet(millis, Math::max);
            if (millis > 500) {
                say("slow " + what + " " + millis + " ms in " + collection.name());
            }
        }
    }

    /** What a scan finds has to be what was written, no more and no less. */
    private static long verify(HisarDbCollection collection, Map<Key, Set<Bytes>> allowed) {
        var found = new java.util.HashMap<Key, Bytes>();
        if (collection.isHashed()) {
            allowed.keySet().forEach(key -> collection.get(key, LIMIT).ifPresent(value -> found.put(key, value)));
        } else {
            // The keys of a writer lie in one group. Scans over several groups are off by default.
            for (int w = 0; w < WRITERS; w++) {
                try (var rows = collection.scan(ScanRange.all().prefix(Bytes.utf8("k-" + w)), LIMIT)) {
                    while (rows.hasNext()) {
                        var row = rows.next();
                        found.put(row.key(), row.value());
                    }
                }
            }
        }
        allowed.forEach((key, values) -> {
            if (!values.contains(found.getOrDefault(key, Bytes.EMPTY))) {
                WRONG.add(collection.name() + " " + key + ": has " + found.get(key) + " and not one of " + values);
            }
        });
        found.keySet().stream().filter(key -> !allowed.containsKey(key))
                .forEach(key -> WRONG.add(collection.name() + " " + key + " was never written"));
        return allowed.size();
    }
}
