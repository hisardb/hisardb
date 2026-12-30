package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** A replacement reads the images of the voters that stay before the group ends (ADR 0009, amendment M2B-07). */
@Timeout(300)
class ReplaceDamagedImageIT {
    private static final int A = 0;
    private static final int SPARE = HostCluster.SPARE;
    private static final Duration LIMIT = Duration.ofSeconds(40);
    private static final Duration AGE = Duration.ofSeconds(3);

    @TempDir
    Path directory;

    private final TreeMap<String, String> written = new TreeMap<>();
    /** How much longer every sync of a Raft log takes, in milliseconds. */
    private volatile long slowSync;
    /** The steps of all voters, as "host step". */
    private final ConcurrentLinkedQueue<String> steps = new ConcurrentLinkedQueue<>();

    /** Three voters whose images have a table that holds most of the state, read longer ago than {@link #AGE}. */
    private HostCluster started(String rebuild) throws Exception {
        var cluster = new HostCluster(directory, 2, properties -> {
            HostCluster.installing(properties);
            properties.setLong(RatisPointNode.IMAGE_READ_AGE_KEY, AGE.toMillis());
            properties.set(RatisPointNode.REBUILD_KEY, rebuild);
            properties.setLong(RatisPointNode.REBUILD_DEADLINE_KEY, 10_000);
        }, "m");
        try {
            cluster.steps = (host, step) -> steps.add(host + " " + step);
            cluster.onLogFlush(A, index -> {
                try {
                    Thread.sleep(slowSync);
                } catch (InterruptedException closing) {
                    Thread.currentThread().interrupt();
                }
            });
            cluster.startAll();
            // Values that no compression makes smaller, so that the largest table is the one that holds them.
            var random = new java.util.Random(1);
            for (int i = 1; i <= 200; i++) {
                byte[] noise = new byte[1_500];
                random.nextBytes(noise);
                String value = java.util.Base64.getEncoder().encodeToString(noise);
                cluster.put(A, "a-noise-" + i, value, i);
                written.put("a-noise-" + i, value);
            }
            cluster.awaitQuiet();
            for (int host = 0; host < 3; host++) {
                cluster.node(host, A).takeCheckpoint(30).orElseThrow();
            }
            cluster.openSpare();
            Thread.sleep(AGE.toMillis() + 500);
            return cluster;
        } catch (Throwable failed) {
            cluster.close();
            throw failed;
        }
    }

    private static Succession replace(HostCluster cluster, int gone, Duration limit) throws Exception {
        UUID first = cluster.groupId(A).getUuid();
        return cluster.hosts[SPARE].replace(cluster.voter(SPARE, A), first, cluster.id(gone).toString(), limit);
    }

    /** Changes a byte of the largest table of the voter's image, so that no stamp shows it. */
    private static void damage(HostCluster cluster, int host) throws java.io.IOException {
        try (var files = Files.walk(cluster.voterRoot(host, A).resolve("checkpoints"))) {
            var table = files.filter(file -> file.toString().endsWith(".sst"))
                    .max(java.util.Comparator.comparingLong(file -> file.toFile().length())).orElseThrow();
            var modified = Files.getLastModifiedTime(table);
            byte[] bytes = Files.readAllBytes(table);
            bytes[bytes.length / 4] ^= 1;
            Files.write(table, bytes);
            Files.setLastModifiedTime(table, modified);
        }
    }

    private static void away(HostCluster cluster, int host) throws Exception {
        cluster.hosts[host].close();
        cluster.hosts[host] = null;
    }

    private void requireRepairedBeforeTheEnd(int... hosts) {
        var order = List.copyOf(steps);
        System.out.println("M2B-07 steps: " + order);
        int ended = order.stream().filter(step -> step.endsWith(" ENDED")).mapToInt(order::indexOf).min().orElseThrow();
        for (int host : hosts) {
            int recovered = order.indexOf(host + " " + RatisPointHost.Step.RECOVERED);
            assertTrue(recovered >= 0 && recovered < ended, "the voter on " + host + " got a whole image first: " + order);
            assertEquals(1, order.stream().filter((host + " " + RatisPointHost.Step.RECOVERED)::equals).count(),
                    "it restarted once: " + order);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void aDamagedVoterGetsAWholeImageBeforeTheGroupEnds(boolean leads, boolean replacedIsAway) throws Exception {
        try (var cluster = started("automatic")) {
            int leader = cluster.awaitLeader(A, -1);
            int damaged = leads ? leader : (leader + 1) % 3;
            int gone = (leader + 2) % 3;
            if (replacedIsAway) {
                away(cluster, gone);
            }
            damage(cluster, damaged);
            var step = replace(cluster, gone, LIMIT);
            assertEquals(2, step.number());
            requireRepairedBeforeTheEnd(damaged);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /**
     * A leader that is new may not know yet that the last entries of the one before it are committed. If that one restarts
     * then, and the replaced voter is gone, nobody could give it an image that holds what it has applied.
     */
    @ParameterizedTest
    @CsvSource({"0", "1", "2"})
    void aDamagedLeaderComesBackWhileClientsWriteToSlowDisks(int leader) throws Exception {
        try (var cluster = started("automatic")) {
            cluster.lead(A, leader);
            leader = cluster.awaitLeader(A, -1);
            int other = (leader + 1) % 3;
            int gone = (leader + 2) % 3;
            away(cluster, gone);
            damage(cluster, leader);
            slowSync = 50;
            var stop = new java.util.concurrent.atomic.AtomicBoolean();
            var writers = new java.util.ArrayList<Thread>();
            var acknowledged = new java.util.concurrent.ConcurrentHashMap<String, String>();
            for (int w = 0; w < 6; w++) {
                int writer = w;
                writers.add(Thread.ofVirtual().start(() -> {
                    for (int i = 1; !stop.get(); i++) {
                        String key = "a-writer-" + writer + "-" + i % 20;
                        try {
                            cluster.put(A, key, "v" + i, 10_000 * (writer + 1) + i);
                            acknowledged.put(key, "v" + i);
                        } catch (Exception | AssertionError ended) {
                            return;
                        }
                    }
                }));
            }
            try {
                replace(cluster, gone, LIMIT);
            } finally {
                stop.set(true);
                for (var writer : writers) {
                    writer.join();
                }
            }
            requireRepairedBeforeTheEnd(leader);
            slowSync = 0;
            var all = new TreeMap<>(written);
            all.putAll(acknowledged);
            assertTrue(acknowledged.size() > 20, "clients wrote: " + acknowledged.size());
            cluster.requireAll(A, all);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    @Test
    void twoDamagedVotersAreRepairedFromTheReplacedOneThatStillRuns() throws Exception {
        try (var cluster = started("automatic")) {
            int leader = cluster.awaitLeader(A, -1);
            int other = (leader + 1) % 3;
            damage(cluster, leader);
            damage(cluster, other);
            replace(cluster, (leader + 2) % 3, LIMIT);
            requireRepairedBeforeTheEnd(leader, other);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    @Test
    void withoutAWholeImageTheGroupDoesNotEndAndTheFirstDamagedReadStopsTheRange() throws Exception {
        try (var cluster = started("automatic")) {
            int leader = cluster.awaitLeader(A, -1);
            int other = (leader + 1) % 3;
            int gone = (leader + 2) % 3;
            away(cluster, gone);
            damage(cluster, leader);
            damage(cluster, other);
            String said = assertThrows(Replacement.Refused.class, () -> replace(cluster, gone, LIMIT)).getMessage();
            System.out.println("M2B-07 refusal: " + said);
            assertTrue(said.contains("no voter is known to have a whole image") && said.contains(cluster.id(leader) + "=")
                    && said.contains(cluster.id(other) + "=") && said.contains(".sst"), said);
            assertTrue(said.contains("cannot come back by itself") && said.contains("the whole range stops"), said);
            assertFalse(steps.stream().anyMatch(step -> step.endsWith("ENDED") || step.endsWith("RECOVERED")),
                    "nothing changed: " + steps);
            cluster.put(A, "after", "x", 1_000);
            assertEquals(List.of(), cluster.processStops);

            // What the refusal says: a read that meets the damage stops the voters.
            var node = cluster.node(cluster.awaitLeader(A, -1), A);
            for (var key : written.keySet()) {
                try {
                    node.submit(new PointCommand.Get(ByteString.copyFromUtf8(key))).get(5, TimeUnit.SECONDS);
                } catch (ExecutionException | java.util.concurrent.TimeoutException stopped) {
                    break;
                }
            }
            cluster.await(() -> cluster.processStops.stream().anyMatch(stop -> stop.contains("Point storage failed")),
                    "a damaged block stops a voter");
            int stopped = Integer.parseInt(cluster.processStops.getFirst().split(":")[0]);
            cluster.hosts[stopped].close();
            var left = cluster.node(stopped == leader ? other : leader, A);
            assertThrows(Exception.class, () -> left.submit(new PointCommand.Put(ByteString.copyFromUtf8("a-late"),
                    ByteString.copyFromUtf8("x"), cluster.incarnation, PointFaultCluster.uuidV7(PointFaultCluster.NOW, 9_999),
                    PointFaultCluster.NOW)).get(8, TimeUnit.SECONDS), "the whole range stops with the first voter");
            // Their processes end and start again. Neither finds a peer that gives it a whole image.
            var starts = new java.util.ArrayList<java.util.concurrent.CompletableFuture<String>>();
            for (int host : new int[] {leader, other}) {
                cluster.hosts[host].close();
                starts.add(java.util.concurrent.CompletableFuture.supplyAsync(() ->
                        assertThrows(java.io.IOException.class, () -> cluster.recover(host)).getMessage()));
            }
            for (var start : starts) {
                String why = start.get(60, TimeUnit.SECONDS);
                assertTrue(why.contains("No peer offered a usable base"), why);
            }
            for (int host : new int[] {leader, other}) {
                try (var files = Files.walk(cluster.voterRoot(host, A))) {
                    System.out.println("M2B-07 files of a voter that is down: " + files.filter(Files::isRegularFile)
                            .filter(file -> file.toString().endsWith(".sst"))
                            .map(file -> cluster.voterRoot(host, A).relativize(file).toString()).sorted().toList());
                }
            }
        }
    }

    /** The file of the voter's image that has most of the state. */
    private static Path largestTable(HostCluster cluster, int host) throws java.io.IOException {
        try (var files = Files.walk(cluster.voterRoot(host, A).resolve("checkpoints"))) {
            return files.filter(file -> file.toString().endsWith(".sst"))
                    .max(java.util.Comparator.comparingLong(file -> file.toFile().length())).orElseThrow();
        }
    }

    /** An I/O error of the read does not stop the voter, and nobody copies from it (exception of ADR 0007). */
    @ParameterizedTest
    @CsvSource({"false", "true"})
    void aVoterWithAnIoErrorInItsImageKeepsServingAndTheGroupDoesNotEnd(boolean leads) throws Exception {
        try (var cluster = started("automatic")) {
            // In the order in which the voters are asked for a copy.
            var order = cluster.groups.get(A).getPeers().stream().map(cluster.peers::indexOf).toList();
            int unreadable = order.get(0);
            int leader = order.get(leads ? 0 : 1);
            int gone = order.get(2);
            cluster.lead(A, leader);
            assertEquals(leader, cluster.awaitLeader(A, -1));
            away(cluster, gone);
            var table = largestTable(cluster, unreadable);
            Files.setPosixFilePermissions(table, java.util.Set.of());
            // It ends before its time is over, because the operator is next.
            String said = assertThrows(Replacement.Refused.class, () -> replace(cluster, gone, Duration.ofSeconds(60)))
                    .getMessage();
            System.out.println("M2B-07 I/O error: " + said);
            assertTrue(said.contains("I/O error") && said.contains(table.getFileName().toString())
                    && said.contains(cluster.id(unreadable).toString()) && said.contains("It stays"), said);
            assertTrue(said.contains("Its node can be stopped now"), said);
            assertFalse(steps.stream().anyMatch(step -> step.endsWith("ENDED") || step.endsWith("RECOVERED")),
                    "nothing changed: " + steps);
            assertEquals(order.get(1), cluster.awaitLeader(A, -1), "the one with a whole image leads");
            assertEquals(RatisPointHost.State.SERVING, cluster.status(unreadable, A).state());
            cluster.put(A, "after", "x", 1_000);
            written.put("after", "x");
            assertEquals(List.of(), cluster.processStops);

            // The operator repairs the disk and starts the node again.
            Files.setPosixFilePermissions(table, java.nio.file.attribute.PosixFilePermissions.fromString("rw-------"));
            away(cluster, unreadable);
            cluster.recover(unreadable);
            cluster.awaitLeader(A, -1);
            replace(cluster, gone, LIMIT);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The replaced voter can give an image, and the one with the I/O error comes before it in the group. */
    @Test
    void theRepairOfAVoterDoesNotStopTheOneWithAnIoError() throws Exception {
        try (var cluster = started("automatic")) {
            var order = cluster.groups.get(A).getPeers().stream().map(cluster.peers::indexOf).toList();
            int unreadable = order.get(0);
            int damaged = order.get(1);
            cluster.lead(A, unreadable);
            damage(cluster, damaged);
            Files.setPosixFilePermissions(largestTable(cluster, unreadable), java.util.Set.of());
            String said = assertThrows(java.io.IOException.class,
                    () -> replace(cluster, order.get(2), Duration.ofSeconds(25))).getMessage();
            assertTrue(said.contains("I/O error"), said);
            assertTrue(steps.contains(damaged + " " + RatisPointHost.Step.RECOVERED), "it got a whole image: " + steps);
            assertFalse(steps.stream().anyMatch(step -> step.endsWith("ENDED")), "the group goes on: " + steps);
            cluster.put(A, "after", "x", 1_000);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** It gives its image to nobody, so it must not lead while a follower needs one, whether or not a command runs. */
    @Test
    void aFollowerThatLagsGetsAnImageWhenTheLeaderCannotReadItsOwn() throws Exception {
        try (var cluster = started("automatic")) {
            var order = cluster.groups.get(A).getPeers().stream().map(cluster.peers::indexOf).toList();
            int unreadable = order.get(0);
            int lagging = order.get(1);
            int third = order.get(2);
            cluster.lead(A, unreadable);
            away(cluster, lagging);
            for (int round = 0; round < 3; round++) {
                for (int i = 1; i <= 60; i++) {
                    cluster.put(A, "a-more-" + i, "v" + round, 5_000 + round * 100 + i);
                    written.put("a-more-" + i, "v" + round);
                }
                cluster.node(unreadable, A).takeCheckpoint(30).orElseThrow();
                cluster.node(third, A).takeCheckpoint(30).orElseThrow();
            }
            long applied = cluster.node(unreadable, A).machine().getLastAppliedTermIndex().getIndex();
            assertTrue(cluster.node(unreadable, A).division().getRaftLog().getStartIndex() > 0, "the log was purged");
            // Its last read is too old by then, so the command lets it read again.
            Thread.sleep(AGE.toMillis() + 500);
            Files.setPosixFilePermissions(largestTable(cluster, unreadable), java.util.Set.of());
            assertThrows(java.io.IOException.class, () -> replace(cluster, third, Duration.ofSeconds(8)));
            assertTrue(cluster.node(unreadable, A).imageUnreadable(), "the command found it");
            assertEquals(third, cluster.awaitLeader(A, -1), "the only other one that can lead");
            cluster.recover(lagging);
            cluster.await(() -> cluster.node(lagging, A).machine().getLastAppliedTermIndex().getIndex() >= applied,
                    "the follower caught up");
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** A copy may be made while a voter that stays is silent, but not from an image with an I/O error. */
    @Test
    void anIoErrorIsReportedWhileTheOtherVoterIsSilent() throws Exception {
        try (var cluster = started("automatic")) {
            var order = cluster.groups.get(A).getPeers().stream().map(cluster.peers::indexOf).toList();
            int unreadable = order.get(0);
            cluster.lead(A, unreadable);
            away(cluster, order.get(1));
            var table = largestTable(cluster, unreadable);
            Files.setPosixFilePermissions(table, java.util.Set.of());
            String said = assertThrows(java.io.IOException.class,
                    () -> replace(cluster, order.get(2), Duration.ofSeconds(15))).getMessage();
            assertTrue(said.contains("I/O error") && said.contains(table.getFileName().toString())
                    && said.contains("The voter on " + cluster.id(order.get(1)) + " cannot be asked"), said);
            assertEquals(order.get(2), cluster.awaitLeader(A, -1), "the only other one that can lead");
            cluster.put(A, "after", "x", 1_000);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /**
     * After the repair the bad place has other content, so the voter needs an image from the only other one. That one can
     * give it only if it knows all to be committed that this voter has applied.
     */
    @Test
    void aLeaderWithAnIoErrorComesBackAfterARepairThatLostData() throws Exception {
        try (var cluster = started("automatic")) {
            var order = cluster.groups.get(A).getPeers().stream().map(cluster.peers::indexOf).toList();
            int unreadable = order.get(0);
            int gone = order.get(2);
            cluster.lead(A, unreadable);
            away(cluster, gone);
            var table = largestTable(cluster, unreadable);
            Files.setPosixFilePermissions(table, java.util.Set.of());
            slowSync = 50;
            var stop = new java.util.concurrent.atomic.AtomicBoolean();
            var acknowledged = new java.util.concurrent.ConcurrentHashMap<String, String>();
            var writers = new java.util.ArrayList<Thread>();
            for (int w = 0; w < 6; w++) {
                int writer = w;
                writers.add(Thread.ofVirtual().start(() -> {
                    for (int i = 1; !stop.get(); i++) {
                        String key = "a-writer-" + writer + "-" + i % 20;
                        long until = System.nanoTime() + java.util.concurrent.TimeUnit.MINUTES.toNanos(3);
                        boolean done = false;
                        while (!done && System.nanoTime() < until) {
                            try {
                                // It repeats the same write while the leadership moves and while the voter is away.
                                cluster.put(A, key, "v" + i, 10_000 * (writer + 1) + i);
                                done = true;
                            } catch (Exception | AssertionError again) {
                                java.util.concurrent.locks.LockSupport.parkNanos(50_000_000);
                            }
                        }
                        acknowledged.put(key, done ? "v" + i : "no answer to v" + i);
                    }
                }));
            }
            String said = "";
            try {
                // It may also end with "the voters read their images". Then an operator repeats it.
                for (int i = 0; i < 8 && !said.contains("Its node can be stopped now"); i++) {
                    said = assertThrows(java.io.IOException.class, () -> replace(cluster, gone, Duration.ofSeconds(5)))
                            .getMessage();
                }
            } finally {
                // Clients still write, so the last entries may be committed without anybody else knowing it.
                away(cluster, unreadable);
                stop.set(true);
                slowSync = 0;
            }
            assertTrue(said.contains("Its node can be stopped now"), said);
            assertEquals(List.of(), cluster.processStops);
            Files.setPosixFilePermissions(table, java.nio.file.attribute.PosixFilePermissions.fromString("rw-------"));
            byte[] bytes = Files.readAllBytes(table);
            bytes[bytes.length / 4] ^= 1;
            Files.write(table, bytes);
            cluster.recover(unreadable);
            for (var writer : writers) {
                writer.join();
            }
            replace(cluster, gone, LIMIT);
            written.putAll(acknowledged);
            assertTrue(acknowledged.size() > 20, "clients wrote: " + acknowledged.size());
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The leader may be unable to hand its role over. The operator has to learn all the same that no image is whole. */
    @ParameterizedTest
    @CsvSource({"true", "false"})
    void aVoterWithAnIoErrorIsNoSourceForADamagedOne(boolean otherCanLead) throws Exception {
        var applies = new java.util.concurrent.CountDownLatch(otherCanLead ? 0 : 1);
        try (var cluster = started("automatic")) {
            int leader = cluster.awaitLeader(A, -1);
            int damaged = (leader + 1) % 3;
            int gone = (leader + 2) % 3;
            away(cluster, gone);
            damage(cluster, damaged);
            holdBack(cluster, damaged, applies);
            Files.setPosixFilePermissions(largestTable(cluster, leader), java.util.Set.of());
            String said = assertThrows(Replacement.Refused.class, () -> replace(cluster, gone, LIMIT)).getMessage();
            assertTrue(said.contains("no voter is known to have a whole image") && said.contains("I/O error")
                    && said.contains("differ from their digests"), said);
            assertFalse(steps.stream().anyMatch(step -> step.endsWith("ENDED") || step.endsWith("RECOVERED")),
                    "nothing changed: " + steps);
            applies.countDown();
            cluster.put(A, "after", "x", 1_000);
            assertEquals(List.of(), cluster.processStops);
        } finally {
            applies.countDown();
        }
    }

    /** Lets the voter apply nothing until {@code applies}, and makes the others commit something that it lacks. */
    private void holdBack(HostCluster cluster, int host, java.util.concurrent.CountDownLatch applies) throws Exception {
        if (applies.getCount() == 0) {
            return;
        }
        cluster.node(host, A).machine().beforeApply(() -> {
            try {
                applies.await();
            } catch (InterruptedException closing) {
                Thread.currentThread().interrupt();
            }
        });
        cluster.put(A, "held-back", "x", 900);
        written.put("held-back", "x");
    }

    /**
     * Repeats the command until its last word has {@code phrase}, as an operator does: it may also end with "the voters
     * read their images". No answer may say {@code never}.
     */
    private static String untilSaid(HostCluster cluster, int gone, String phrase, String never) {
        String said = "";
        for (int i = 0; i < 8 && !said.contains(phrase); i++) {
            said = assertThrows(java.io.IOException.class, () -> replace(cluster, gone, Duration.ofSeconds(6)))
                    .getMessage();
            assertTrue(never == null || !said.contains(never), said);
        }
        assertTrue(said.contains(phrase), said);
        return said;
    }

    /**
     * The leader can be repaired once the replaced voter leads. Until then nobody may stop the node of the other one: the
     * leader's question to that one, for which it holds the writes, must not keep it from handing its role over.
     */
    @Test
    void theLeaderIsRepairedBeforeTheNodeOfTheOtherVoterCanBeStopped() throws Exception {
        try (var cluster = started("automatic")) {
            var order = cluster.groups.get(A).getPeers().stream().map(cluster.peers::indexOf).toList();
            int damaged = order.get(0);
            int unreadable = order.get(1);
            int gone = order.get(2);
            cluster.lead(A, damaged);
            damage(cluster, damaged);
            Files.setPosixFilePermissions(largestTable(cluster, unreadable), java.util.Set.of());
            var writes = new java.util.concurrent.atomic.AtomicLong();
            try (var writing = new Writing(cluster, writes)) {
                String said = assertThrows(Replacement.Refused.class, () -> replace(cluster, gone, LIMIT)).getMessage();
                assertTrue(said.contains("Its node can be stopped now") && said.contains("I/O error"), said);
                assertTrue(steps.contains(damaged + " " + RatisPointHost.Step.RECOVERED), "repaired first: " + steps);
            }
            assertTrue(writes.get() > 100, "clients wrote: " + writes.get());
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** Six clients that write without a pause until the close. */
    private static final class Writing implements AutoCloseable {
        private final java.util.concurrent.atomic.AtomicBoolean stop = new java.util.concurrent.atomic.AtomicBoolean();
        private final List<Thread> writers = new java.util.ArrayList<>();

        Writing(HostCluster cluster, java.util.concurrent.atomic.AtomicLong writes) {
            for (int w = 0; w < 6; w++) {
                int writer = w;
                writers.add(Thread.ofVirtual().start(() -> {
                    for (int i = 1; !stop.get(); i++) {
                        try {
                            cluster.put(A, "a-writer-" + writer + "-" + i % 20, "v" + i, 10_000 * (writer + 1) + i);
                            writes.incrementAndGet();
                        } catch (Exception | AssertionError again) {
                            java.util.concurrent.locks.LockSupport.parkNanos(50_000_000);
                        }
                    }
                }));
            }
        }

        @Override
        public void close() throws InterruptedException {
            stop.set(true);
            for (var writer : writers) {
                writer.join();
            }
        }
    }

    /**
     * The replaced voter leads and is not the source, and the damaged one has always applied more than the leader knew a
     * moment ago. Without a rest of the group the repair could wait as long as clients write.
     */
    @ParameterizedTest
    @CsvSource({"false", "true"})
    void aDamagedVoterIsRepairedWhileClientsWriteWithoutAPause(boolean ioError) throws Exception {
        try (var cluster = started("automatic")) {
            var order = cluster.groups.get(A).getPeers().stream().map(cluster.peers::indexOf).toList();
            int damaged = order.get(0);
            int gone = order.get(2);
            cluster.lead(A, gone);
            if (ioError) {
                Files.setPosixFilePermissions(largestTable(cluster, damaged), java.util.Set.of());
            } else {
                damage(cluster, damaged);
            }
            var writes = new java.util.concurrent.atomic.AtomicLong();
            long began = System.nanoTime();
            var repaired = new java.util.concurrent.atomic.AtomicLong();
            cluster.steps = (host, step) -> {
                steps.add(host + " " + step);
                if (host == damaged && repaired.compareAndSet(0, System.nanoTime() - began)) {
                    System.out.println("M2B-07 under writes: " + step + " after " + repaired.get() / 1_000_000 + " ms and "
                            + writes.get() + " writes");
                }
            };
            try (var writing = new Writing(cluster, writes)) {
                if (ioError) {
                    untilSaid(cluster, gone, "can be stopped now", null);
                } else {
                    replace(cluster, gone, LIMIT);
                    requireRepairedBeforeTheEnd(damaged);
                }
            }
            assertTrue(writes.get() > 100, "clients wrote: " + writes.get());
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** If the operator stopped both, the range would have one voter left. */
    @Test
    void onlyOneOfTwoVotersWithAnIoErrorCanBeStopped() throws Exception {
        try (var cluster = started("automatic")) {
            var order = cluster.groups.get(A).getPeers().stream().map(cluster.peers::indexOf).toList();
            int gone = order.get(2);
            cluster.lead(A, gone);
            for (int host : order.subList(0, 2)) {
                Files.setPosixFilePermissions(largestTable(cluster, host), java.util.Set.of());
            }
            String said = untilSaid(cluster, gone, "can be stopped now", null);
            assertEquals(2, said.split("can be stopped now", -1).length, "exactly one: " + said);
            assertTrue(said.contains("Do not stop its node yet: first the one on ")
                    && said.contains("keep the voter on [" + cluster.id(gone) + "] running"), said);
            assertFalse(steps.stream().anyMatch(step -> step.endsWith("ENDED") || step.endsWith("RECOVERED")),
                    "nothing changed: " + steps);
            cluster.put(A, "after", "x", 1_000);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /**
     * The replaced voter leads and may be lost at any time. If a damaged one restarts while the other one that stays lacks
     * committed entries, nobody could give it an image that holds what it has applied.
     */
    @ParameterizedTest
    @CsvSource({"false", "true"})
    void aDamagedVoterWaitsUntilTheOtherOneThatStaysHasCaughtUp(boolean ioError) throws Exception {
        var applies = new java.util.concurrent.CountDownLatch(1);
        try (var cluster = started("automatic")) {
            var order = cluster.groups.get(A).getPeers().stream().map(cluster.peers::indexOf).toList();
            int damaged = order.get(0);
            int gone = order.get(2);
            cluster.lead(A, gone);
            if (ioError) {
                Files.setPosixFilePermissions(largestTable(cluster, damaged), java.util.Set.of());
            } else {
                damage(cluster, damaged);
            }
            holdBack(cluster, order.get(1), applies);
            untilSaid(cluster, gone, "has not applied yet what is committed", "can be stopped now");
            assertFalse(steps.stream().anyMatch(step -> step.endsWith("ENDED") || step.endsWith("RECOVERED")),
                    "nothing changed: " + steps);
            applies.countDown();
            if (ioError) {
                untilSaid(cluster, gone, "can be stopped now", null);
            } else {
                replace(cluster, gone, LIMIT);
                requireRepairedBeforeTheEnd(damaged);
            }
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        } finally {
            applies.countDown();
        }
    }

    /** A leader hands its role over first: its node cannot be stopped before that. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aVoterThatCouldNotBeRepairedKeepsServing(boolean leads) throws Exception {
        try (var cluster = started("never")) {
            int leader = cluster.awaitLeader(A, -1);
            int damaged = leads ? leader : (leader + 1) % 3;
            int gone = (leader + 2) % 3;
            away(cluster, gone);
            damage(cluster, damaged);
            String said = assertThrows(Replacement.Refused.class, () -> replace(cluster, gone, Duration.ofSeconds(60)))
                    .getMessage();
            assertTrue(said.contains("rebuilds are off") && said.contains(cluster.id(damaged).toString()), said);
            // The setting counts from the next start on, so the operator needs one.
            assertTrue(said.contains("Its node can be stopped now"), said);
            assertFalse(cluster.node(damaged, A).leads(), "another voter leads");
            assertFalse(steps.stream().anyMatch(step -> step.endsWith("ENDED")), "the group goes on: " + steps);
            assertEquals(RatisPointHost.State.SERVING, cluster.status(damaged, A).state());
            cluster.put(A, "after", "x", 1_000);
            assertEquals(List.of(), cluster.processStops);
        }
    }
}
