package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.client.Bytes;
import io.github.hisardb.client.HisarDbClient;
import io.github.hisardb.client.HisarDbCollection;
import io.github.hisardb.client.Key;
import io.github.hisardb.placement.CollectionDefinition;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;

/**
 * M3-16: what 1, 100 and 1,000 collections cost a cluster of three nodes, each in a process of its own with a voter of all
 * four groups and the settings of a server. It prints how long a creation, the first request to a group and later ones
 * take, the live heap of a node, and the time from the start of all three killed nodes to an answer from every group.
 * 8,000 rows are the same for each number of collections, and each collection adds four rows and eight writes. All nodes and the client share this
 * machine and its disk, so compare the lines with each other and do not take them for the speed of a real cluster.
 *
 * <p>Run: {@code zsh scripts/research/collection_count.sh <empty directory> <collections> <small|large>}. With
 * {@code large} the bounds of each collection take 3 KB, so that 1,000 come near the limit of 4 MiB for all definitions.
 * The result is in docs/research/2026-12-31-many-collections.md.
 */
public final class CollectionCountProbe {
    private static final Duration LONG = Duration.ofSeconds(60);
    private static final int ROWS = 8_000;
    private static final int THREADS = 4;
    private static final int SECONDS = 8;

    private record Used(HisarDbCollection collection, Key[] keys) {}

    private CollectionCountProbe() {
    }

    public static void main(String[] arguments) throws Exception {
        int count = Integer.parseInt(arguments[1]);
        boolean large = arguments[2].equals("large");
        String label = "RESULT collections=" + count + " " + arguments[2] + " ";
        var options = new ArrayList<>(List.of("-D" + PlacementNodeProcess.AS_SERVED + "=true"));
        System.getProperties().stringPropertyNames().stream().filter(name -> name.startsWith("hisardb.point."))
                .forEach(name -> options.add("-D" + name + "=" + System.getProperty(name)));
        try (var cluster = new PlacementProcesses(Files.createDirectories(Path.of(arguments[0])), 600, 0, true) {
            @Override
            List<String> options(int node) {
                return options;
            }
        }) {
            cluster.startAll();
            cluster.bootstrap();
            System.out.println(label + "live heap of the nodes when empty, MiB: " + heaps(cluster));
            var used = new ArrayList<Used>();
            try (var client = open(cluster)) {
                var creations = new ArrayList<Long>();
                for (int i = 0; i < count; i++) {
                    String name = "collection-" + i;
                    // In turn, as an application with both kinds. With large bounds all are ordered.
                    boolean hashed = !large && i % 2 == 1;
                    long start = System.nanoTime();
                    var made = hashed ? client.createHashed(name, LONG) : client.createOrdered(name, bounds(large), LONG);
                    creations.add(System.nanoTime() - start);
                    used.add(new Used(made, keys(made, large)));
                }
                print(label + "creation", creations);
                var first = new ArrayList<Long>();
                var second = new ArrayList<Long>();
                for (var one : used) {
                    for (var key : one.keys()) {
                        first.add(put(one, key));
                    }
                    for (var key : one.keys()) {
                        second.add(put(one, key));
                    }
                }
                print(label + "first Put in a group", first);
                print(label + "second Put in a group", second);
                together(thread -> {
                    var random = new Random(thread);
                    for (int i = 0; i < ROWS / THREADS; i++) {
                        var one = used.get(random.nextInt(count));
                        one.collection().put(other(one.keys()[random.nextInt(4)], thread + "-" + i), value(), LONG);
                    }
                    return List.<Long>of();
                });
                System.out.println(label + "live heap of the nodes when all are used, MiB: " + heaps(cluster));
                load(label, used, "put", true);
                load(label, used, "get", false);
                var lists = new ArrayList<Long>();
                for (int i = 0; i < 20; i++) {
                    long start = System.nanoTime();
                    if (client.collections(LONG).size() != count) {
                        throw new AssertionError("Not all are listed");
                    }
                    lists.add(System.nanoTime() - start);
                }
                print(label + "list of all", lists);
            }
            var ready = new ArrayList<Long>();
            var answered = new ArrayList<Long>();
            for (int round = 0; round < 3; round++) {
                for (int node = 0; node < cluster.count; node++) {
                    cluster.kill(node);
                }
                long start = System.nanoTime();
                cluster.restart(0, 0, 1, 2);
                ready.add(System.nanoTime() - start);
                try (var client = open(cluster)) {
                    var last = used.getLast();
                    var collection = client.collection(last.collection().name(), LONG);
                    for (var key : last.keys()) {
                        if (collection.get(key, LONG).isEmpty()) {
                            throw new AssertionError("An acknowledged row is gone");
                        }
                    }
                    answered.add(System.nanoTime() - start);
                }
            }
            print(label + "restart until every node serves", ready);
            print(label + "restart until all groups answered", answered);
            System.out.println(label + "live heap of the nodes after a restart, MiB: " + heaps(cluster));
        }
        // Idle threads of shared pools must not hold the process.
        System.exit(0);
    }

    private static HisarDbClient open(PlacementProcesses cluster) {
        Map<String, String> places = new HashMap<>();
        for (int node = 0; node < cluster.count; node++) {
            places.put(cluster.peers.get(node).getId().toString(), cluster.nodes.get(node).stub().getChannel().authority());
        }
        return HisarDbClient.open(places, null, Bytes.of(cluster.map.incarnation().toByteArray()));
    }

    private static List<Bytes> bounds(boolean large) {
        return List.of("b", "c", "d").stream().map(letter -> Bytes.utf8(large ? letter.repeat(1_000) : letter)).toList();
    }

    /** One key in each group. */
    private static Key[] keys(HisarDbCollection collection, boolean large) {
        if (!collection.isHashed()) {
            // Behind the bound, which can be long.
            return List.of("a", "b", "c", "d").stream().map(letter -> Key.of(Bytes.utf8(
                    (large ? letter.repeat(1_000) : letter) + "-"))).toArray(Key[]::new);
        }
        var definition = CollectionDefinition.hashed(1, ByteString.copyFrom(collection.id().toByteArray()),
                collection.name(), 4);
        var found = new Key[4];
        for (int i = 0; Arrays.asList(found).contains(null); i++) {
            var partition = ByteString.copyFromUtf8("partition-" + i);
            int group = CollectionDefinition.group(definition.stored(partition, ByteString.EMPTY));
            if (found[group] == null) {
                found[group] = Key.of(Bytes.utf8("partition-" + i), Bytes.utf8("row"));
            }
        }
        return found;
    }

    /** In the same group. */
    private static Key other(Key key, String more) {
        byte[] start = key.key().toByteArray();
        byte[] end = more.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] all = Arrays.copyOf(start, start.length + end.length);
        System.arraycopy(end, 0, all, start.length, end.length);
        return new Key(key.partition(), Bytes.of(all));
    }

    private static Bytes value() {
        return Bytes.of(new byte[100]);
    }

    private static long put(Used one, Key key) {
        long start = System.nanoTime();
        one.collection().put(key, value(), LONG);
        return System.nanoTime() - start;
    }

    private static void load(String label, List<Used> used, String name, boolean writes) throws Exception {
        var all = together(thread -> {
            var random = new Random(100 + thread);
            var own = new ArrayList<Long>();
            long warm = System.nanoTime() + 2_000_000_000L;
            long until = warm + SECONDS * 1_000_000_000L;
            for (long start = System.nanoTime(); start < until; start = System.nanoTime()) {
                var one = used.get(random.nextInt(used.size()));
                var key = one.keys()[random.nextInt(4)];
                if (writes) {
                    put(one, key);
                } else if (one.collection().get(key, LONG).isEmpty()) {
                    throw new AssertionError("An acknowledged row is gone");
                }
                if (start >= warm) {
                    own.add(System.nanoTime() - start);
                }
            }
            return own;
        });
        print(label + name + " with " + THREADS + " callers, " + all.size() / SECONDS + "/s", all);
    }

    private interface Part {
        List<Long> run(int thread) throws Exception;
    }

    private static List<Long> together(Part part) throws Exception {
        try (var threads = Executors.newFixedThreadPool(THREADS)) {
            var calls = new ArrayList<Callable<List<Long>>>();
            for (int i = 0; i < THREADS; i++) {
                int thread = i;
                calls.add(() -> part.run(thread));
            }
            var all = new ArrayList<Long>();
            for (var done : threads.invokeAll(calls)) {
                all.addAll(done.get());
            }
            return all;
        }
    }

    private static void print(String what, List<Long> nanos) {
        var sorted = nanos.stream().mapToLong(Long::longValue).sorted().toArray();
        System.out.printf("%s: n=%d first %.1f ms, p50 %.2f ms, p99 %.2f ms, max %.1f ms%n", what, sorted.length,
                nanos.getFirst() / 1e6, sorted[sorted.length / 2] / 1e6, sorted[(int) (sorted.length * 0.99)] / 1e6,
                sorted[sorted.length - 1] / 1e6);
    }

    /** What a full collection leaves, for each node process. */
    private static List<String> heaps(PlacementProcesses cluster) throws Exception {
        var found = new ArrayList<String>();
        for (var child : ProcessHandle.current().children().filter(ProcessHandle::isAlive).toList()) {
            var jcmd = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "jcmd").toString(),
                    Long.toString(child.pid()), "GC.class_histogram").redirectErrorStream(true).start();
            String total = null;
            for (String line : new String(jcmd.getInputStream().readAllBytes()).split("\n")) {
                if (line.startsWith("Total")) {
                    total = line;
                }
            }
            if (total != null) {
                found.add("%.1f".formatted(Long.parseLong(total.strip().split("\\s+")[2]) / 1048576.0));
            }
        }
        if (found.size() != cluster.count) {
            throw new IllegalStateException("Heaps of " + found.size() + " nodes");
        }
        return found;
    }
}
