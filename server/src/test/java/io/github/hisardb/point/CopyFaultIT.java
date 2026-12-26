package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** What a copy in advance must not do to its node, and one that takes long (M2B-04a). */
@Timeout(240)
class CopyFaultIT {
    private static final int A = 0;
    private static final int SPARE = HostCluster.SPARE;

    @TempDir
    Path directory;

    private final Map<String, String> written = new TreeMap<>();

    private void load(HostCluster cluster, int count) throws Exception {
        var random = new java.util.Random(7);
        for (int i = 0; i < count; i++) {
            var value = new StringBuilder();
            while (value.length() < 20_000) {
                value.append(Long.toString(random.nextLong() & Long.MAX_VALUE, 36));
            }
            cluster.put(A, "big-" + i, value.toString(), 100_000 + i);
            written.put("big-" + i, value.toString());
        }
        cluster.awaitQuiet();
    }

    private static boolean servesIn(HostCluster cluster, int host, long number) throws Exception {
        var node = cluster.node(host, A);
        return node != null && node.machine().membership().number() == number
                && cluster.status(host, A).state() == RatisPointHost.State.SERVING;
    }

    private static RatisPointHost.CopyStatus copied(HostCluster cluster, int host) throws Exception {
        cluster.await(() -> !cluster.hosts[host].copyOf(cluster.groupId(A)).running(), "the copy ends");
        return cluster.hosts[host].copyOf(cluster.groupId(A));
    }

    private static List<String> copies(HostCluster cluster, int host) throws IOException {
        try (var names = Files.list(cluster.rangeRoot(host, A))) {
            return names.map(file -> file.getFileName().toString()).filter(name -> name.startsWith("cop")).toList();
        }
    }

    private static void end(HostCluster cluster, Succession step) throws Exception {
        assertEquals(PointResult.Ack.OK, cluster.node(cluster.awaitLeader(A, -1), A)
                .submit(new PointCommand.Succeed(step)).get(20, TimeUnit.SECONDS));
    }

    /** The voter's old instance fails while it copies, and the voter joins from its recovery, past the copier. */
    @Test
    void aVoterThatRecoversGivesItsCopyUp() throws Exception {
        var hangs = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var breaks = new AtomicInteger(-1);
        try (var cluster = new HostCluster(directory, 2,
                properties -> properties.set(RatisPointNode.REBUILD_KEY, "never"), "m")) {
            cluster.steps = (host, step) -> {
                if (host == breaks.get() && step == RatisPointHost.Step.RELEASED) {
                    // Its base is damaged, so it cannot start in the group that ended.
                    Path pointer = cluster.voterRoot(host, A).resolve(BaseRebuild.ROOT)
                            .resolve(CheckpointPublisher.POINTER);
                    byte[] bytes = Files.readAllBytes(pointer);
                    bytes[bytes.length / 2] ^= 1;
                    Files.write(pointer, bytes);
                }
            };
            cluster.startAll();
            load(cluster, 10);
            cluster.openSpare();
            var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            int leader = cluster.awaitLeader(A, -1);
            int back = (leader + 1) % 3;
            int left = (leader + 2) % 3;
            cluster.node(back, A).takeCheckpoint(30).orElseThrow();
            var first = cluster.node(leader, A).machine().membership();
            var second = cluster.replacing(first, back, SPARE, id);
            end(cluster, second);
            cluster.await(() -> servesIn(cluster, leader, 2) && servesIn(cluster, left, 2) && servesIn(cluster, SPARE, 2)
                    && cluster.status(back, A).state() == RatisPointHost.State.ENDED, "the second group");
            cluster.fill(A, 100, 5, 500, written);
            for (int host : List.of(leader, left, SPARE)) {
                cluster.node(host, A).takeCheckpoint(30).orElseThrow();
            }
            cluster.node(SPARE, A).onTransferChunk((file, offset) -> {
                throw new StorageErrors.CheckFailed("not from this one");
            });
            cluster.node(left, A).onTransferChunk((file, offset) -> {
                hangs.countDown();
                try {
                    release.await(100, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    throw new IOException(interrupted);
                }
            });
            cluster.hosts[back].copyInAdvance(cluster.groupId(A), cluster.id(leader).toString());
            assertTrue(hangs.await(30, TimeUnit.SECONDS));
            breaks.set(back);
            cluster.node(back, A).machine().failStopDivision("test", null);
            cluster.await(() -> cluster.status(back, A).failedRecoveries() > 0, "it cannot start");
            assertNotNull(copied(cluster, back).failure(), "the copy was given up although its source still hangs");

            end(cluster, cluster.replacing(second.membership(), left, back,
                    first.voters().get(cluster.id(back).toString())));
            cluster.await(() -> servesIn(cluster, back, 3), "it joins the third group");
            release.countDown();
            assertEquals(List.of(), copies(cluster, back));
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** An I/O error stops the process (ADR 0007). With the copy gone, it does so once and not at every start. */
    @Test
    void aCopyThatCannotBeReadStopsTheNodeOnce() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.startAll();
            load(cluster, 10);
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            for (int host = 0; host < 3; host++) {
                cluster.node(host, A).takeCheckpoint(30).orElseThrow();
            }
            cluster.openSpare();
            var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            cluster.hosts[SPARE].copyInAdvance(cluster.groupId(A), cluster.id(gone).toString());
            var copy = copied(cluster, SPARE).copied();
            var largest = copy.manifest().files().stream()
                    .max(Comparator.comparingLong(CheckpointManifest.FileEntry::length)).orElseThrow();
            Path file = copy.directory().resolve(CheckpointStage.DATA).resolve(largest.name());
            Files.setPosixFilePermissions(file, Set.of());
            assumeFalse(Files.isReadable(file), "root reads it anyway");
            end(cluster, cluster.replacing(cluster.node(leader, A).machine().membership(), gone, SPARE, id));
            cluster.await(() -> !cluster.processStops.isEmpty(), "the error stops the process");
            assertEquals(List.of(), copies(cluster, SPARE));
            try {
                cluster.hosts[SPARE].close();
            } catch (IOException stopped) {
                // The process would have ended.
            }
            cluster.processStops.clear();
            cluster.recover(SPARE);
            cluster.await(() -> servesIn(cluster, SPARE, 2), "it joins without the copy");
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** Nothing waits for a copy, so it is not held to the time that a rebuild gets. */
    @Test
    void aCopyMayTakeLongerThanARebuild() throws Exception {
        long rebuild = 2_000;
        try (var cluster = new HostCluster(directory, 2,
                properties -> properties.setLong(RatisPointNode.REBUILD_DEADLINE_KEY, rebuild), "m")) {
            cluster.startAll();
            load(cluster, 10);
            int leader = cluster.awaitLeader(A, -1);
            for (int host = 0; host < 3; host++) {
                cluster.node(host, A).takeCheckpoint(30).orElseThrow();
                cluster.node(host, A).onTransferChunk((file, offset) -> {
                    try {
                        Thread.sleep(700);
                    } catch (InterruptedException interrupted) {
                        throw new IOException(interrupted);
                    }
                });
            }
            cluster.openSpare();
            cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            long asked = System.nanoTime();
            cluster.hosts[SPARE].copyInAdvance(cluster.groupId(A), cluster.id(leader).toString());
            var status = copied(cluster, SPARE);
            assertFalse(System.nanoTime() - asked < TimeUnit.MILLISECONDS.toNanos(rebuild), "the source was too fast");
            assertNull(status.failure());
            assertNotNull(status.copied());
        }
    }
}
