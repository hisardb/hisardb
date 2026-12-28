package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** A voter that waits to be named copies the state before its group's step (ADR 0014 decision 6, M2B-04a). */
@Timeout(300)
class CopyInAdvanceIT {
    private static final int A = 0;
    private static final int SPARE = HostCluster.SPARE;

    @TempDir
    Path directory;

    private static Membership membership(HostCluster cluster, int host) throws IOException {
        return cluster.node(host, A).machine().membership();
    }

    private static void awaitServing(HostCluster cluster, int host, Succession step) throws Exception {
        cluster.await(() -> cluster.hosts[host].node(cluster.groupId(A)).filter(node ->
                node.machine().membership().groupId().equals(step.successor())).isPresent(), "host " + host + " goes on");
    }

    private static RatisPointHost.CopyStatus copied(HostCluster cluster, int host) throws Exception {
        cluster.await(() -> !cluster.hosts[host].copyOf(cluster.groupId(A)).running(), "the copy ends");
        return cluster.hosts[host].copyOf(cluster.groupId(A));
    }

    private static RangeDirectory.Copy copy(HostCluster cluster, int host, int gone) throws Exception {
        cluster.hosts[host].copyInAdvance(cluster.groupId(A), cluster.id(gone).toString());
        var status = copied(cluster, host);
        assertNull(status.failure());
        return status.copied();
    }

    /** Values of 20,000 bytes that do not compress, each under a key of its own. */
    private static void load(HostCluster cluster, int count, Map<String, String> written) throws Exception {
        var random = new java.util.Random(7);
        for (int i = 0; i < count; i++) {
            var value = new StringBuilder();
            while (value.length() < 20_000) {
                value.append(Long.toString(random.nextLong() & Long.MAX_VALUE, 36));
            }
            cluster.put(A, "big-" + i, value.toString(), 100_000 + i);
            written.put("big-" + i, value.toString());
        }
    }

    /** Counts the bytes that a voter sends from now on, by file. */
    private static Map<String, Long> sent(RatisPointNode node) {
        var sent = new ConcurrentHashMap<String, Long>();
        node.onTransferChunk((file, offset) -> sent.merge(file, offset + 1, Math::max));
        return sent;
    }

    private static CheckpointManifest.FileEntry largest(CheckpointManifest manifest) {
        return manifest.files().stream().max(java.util.Comparator.comparingLong(CheckpointManifest.FileEntry::length))
                .orElseThrow();
    }

    private static List<String> copies(HostCluster cluster, int host) throws IOException {
        try (var names = Files.list(cluster.rangeRoot(host, A))) {
            return names.map(file -> file.getFileName().toString()).filter(name -> name.startsWith("cop")).toList();
        }
    }

    @Test
    void onlyNewFilesComeWhenTheVoterIsNamed() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            load(cluster, 40, written);
            cluster.awaitQuiet();
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            int stays = (leader + 2) % 3;
            for (int host = 0; host < 3; host++) {
                cluster.node(host, A).takeCheckpoint(30).orElseThrow();
            }
            var fromGone = sent(cluster.node(gone, A));
            cluster.openSpare();
            var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            var first = copy(cluster, SPARE, gone);
            assertEquals(1, first.number());
            assertEquals(Map.of(), fromGone, "the voter that goes is not asked");
            int source = first.node().equals(cluster.id(leader).toString()) ? leader : stays;
            assertEquals(cluster.id(source).toString(), first.node());
            assertEquals(RatisPointHost.State.PREPARED, cluster.status(SPARE, A).state());

            // Again, with a little more.
            cluster.fill(A, 100, 5, 500, written);
            cluster.awaitQuiet();
            cluster.node(source, A).takeCheckpoint(30).orElseThrow();
            var again = sent(cluster.node(source, A));
            var second = copy(cluster, SPARE, gone);
            assertEquals(first.node(), second.node());
            assertTrue(second.manifest().index() > first.manifest().index());
            assertEquals(1, copies(cluster, SPARE).size());
            var big = largest(first.manifest());
            assertTrue(big.length() > 500_000 && big.name().endsWith(".sst"), big.toString());
            assertFalse(again.isEmpty());
            assertFalse(again.containsKey(big.name()), again.toString());

            // It survives a restart of the node.
            cluster.hosts[SPARE].close();
            cluster.recover(SPARE);
            assertEquals(second, cluster.hosts[SPARE].copyOf(cluster.groupId(A)).copied());

            cluster.fill(A, 200, 5, 500, written);
            var step = cluster.replacing(membership(cluster, leader), gone, SPARE, id);
            final Map<String, Long> joining;
            try (var turn = cluster.hosts[SPARE].limits().rebuilds().take(() -> false)) {
                assertEquals(PointResult.Ack.OK, cluster.node(leader, A).submit(new PointCommand.Succeed(step))
                        .get(20, TimeUnit.SECONDS));
                awaitServing(cluster, leader, step);
                awaitServing(cluster, stays, step);
                joining = sent(cluster.node(source, A));
            }
            awaitServing(cluster, SPARE, step);
            assertFalse(joining.isEmpty(), "it asked the voter that gave the copy");
            assertFalse(joining.containsKey(big.name()), joining.toString());
            assertNull(cluster.hosts[SPARE].copyOf(cluster.groupId(A)).copied());
            assertEquals(List.of(), copies(cluster, SPARE));

            // Only with the state of the new one.
            cluster.hosts[leader].close();
            cluster.hosts[leader] = null;
            cluster.fill(A, 300, 5, 500, written);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    @Test
    void aSourceThatGoesAwayIsReplacedAndAFailureIsTold() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            load(cluster, 10, written);
            cluster.awaitQuiet();
            int gone = cluster.awaitLeader(A, -1);
            var broken = ConcurrentHashMap.<Integer>newKeySet();
            var asked = ConcurrentHashMap.<Integer>newKeySet();
            for (int host = 0; host < 3; host++) {
                int from = host;
                cluster.node(host, A).takeCheckpoint(30).orElseThrow();
                cluster.node(host, A).onTransferChunk((file, offset) -> {
                    asked.add(from);
                    if (broken.contains(from)) {
                        throw new StorageErrors.CheckFailed("the source goes away");
                    }
                });
            }
            int one = (gone + 1) % 3;
            int two = (gone + 2) % 3;
            cluster.openSpare();
            var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            broken.addAll(List.of(one, two));
            cluster.hosts[SPARE].copyInAdvance(cluster.groupId(A), cluster.id(gone).toString());
            var failed = copied(cluster, SPARE);
            assertNotNull(failed.failure());
            assertNull(failed.copied());
            assertEquals(java.util.Set.of(one, two), asked);
            assertEquals(List.of(), copies(cluster, SPARE));

            broken.remove(two);
            assertEquals(cluster.id(two).toString(), copy(cluster, SPARE, gone).node());
            // The one that gave it fails now. The other one has none of its files.
            newImages(cluster, 100, one, two, written);
            broken.add(two);
            broken.remove(one);
            assertEquals(cluster.id(one).toString(), copy(cluster, SPARE, gone).node());
            broken.add(one);
            newImages(cluster, 200, one, two, written);
            cluster.hosts[SPARE].copyInAdvance(cluster.groupId(A), cluster.id(gone).toString());
            var kept = copied(cluster, SPARE);
            assertNotNull(kept.failure());
            assertEquals(cluster.id(one).toString(), kept.copied().node(), "the copy from before stays");
            assertEquals(RatisPointHost.State.PREPARED, cluster.status(SPARE, A).state());
            assertEquals(id, cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A)));
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** Without a new file there would be nothing to send. */
    private static void newImages(HostCluster cluster, int first, int one, int two, Map<String, String> written)
            throws Exception {
        cluster.fill(A, first, 5, 500, written);
        cluster.awaitQuiet();
        for (int host : List.of(one, two)) {
            cluster.node(host, A).takeCheckpoint(30).orElseThrow();
        }
    }

    /** A copy may take hours. Meanwhile a voter of the group can fetch, and the range can go on without the copy. */
    @Test
    void aCopyKeepsNobodyFromAnything() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            load(cluster, 10, written);
            cluster.awaitQuiet();
            int leader = cluster.awaitLeader(A, -1);
            int one = (leader + 1) % 3;
            int two = (leader + 2) % 3;
            cluster.openSpare();
            var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            var hangs = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var source = new java.util.concurrent.atomic.AtomicInteger(-1);
            for (int host : List.of(one, two)) {
                cluster.node(host, A).takeCheckpoint(30).orElseThrow();
                cluster.node(host, A).onTransferChunk((file, offset) -> {
                    if (source.compareAndSet(-1, host)) {
                        hangs.countDown();
                        try {
                            release.await(60, TimeUnit.SECONDS);
                        } catch (InterruptedException interrupted) {
                            throw new IOException(interrupted);
                        }
                    }
                });
            }
            cluster.hosts[SPARE].copyInAdvance(cluster.groupId(A), cluster.id(leader).toString());
            assertTrue(hangs.await(60, TimeUnit.SECONDS));
            assertTrue(cluster.hosts[SPARE].copyOf(cluster.groupId(A)).running());
            cluster.hosts[SPARE].copyInAdvance(cluster.groupId(A), cluster.id(leader).toString());

            var group = cluster.groups.get(A);
            var identity = LocalCheckpoints.identity(group, cluster.incarnation, cluster.voter(leader, A).ownership());
            for (int host : List.of(one, two)) {
                String address = cluster.peer(host).getAddress();
                CheckpointFetcher.fetch(address, identity, cluster.id(leader).toString(), 0,
                        directory.resolve("member-" + host), 1L << 30, Duration.ofSeconds(30));
                for (var stranger : List.of(ByteString.EMPTY, ByteString.copyFromUtf8("short"))) {
                    denied(() -> CheckpointFetcher.fetch(address, identity,
                            "stranger", 0, directory.resolve("stranger"), 1L << 30, Duration.ofSeconds(10),
                            Duration.ofSeconds(30), free -> 0, ProcessLimits.single(), () -> false,
                            new CheckpointFetcher.Wish(stranger, CheckpointFetcher.Known.NOTHING)));
                }
                var other = LocalCheckpoints.identity(group, cluster.incarnation);
                denied(() -> CheckpointFetcher.fetch(address, other, "stranger", 0,
                        directory.resolve("stranger"), 1L << 30, Duration.ofSeconds(10), Duration.ofSeconds(30),
                        free -> 0, ProcessLimits.single(), () -> false, new CheckpointFetcher.Wish(id, CheckpointFetcher.Known.NOTHING)));
            }

            // The source does not hear of the end, so its side of the copy goes on.
            cluster.isolate(source.get(), A);
            var step = cluster.replacing(membership(cluster, leader), leader, SPARE, id);
            long ended = System.nanoTime();
            assertEquals(PointResult.Ack.OK, cluster.node(leader, A).submit(new PointCommand.Succeed(step))
                    .get(20, TimeUnit.SECONDS));
            awaitServing(cluster, SPARE, step);
            // The copy still hangs. It is given up, and nobody waits until it has been silent for a minute.
            assertTrue(System.nanoTime() - ended < Duration.ofSeconds(45).toNanos());
            release.countDown();
            cluster.heal(source.get(), A);
            assertFalse(cluster.hosts[SPARE].copyOf(cluster.groupId(A)).running());
            assertThrows(StorageErrors.Inactive.class, () -> cluster.hosts[SPARE].copyInAdvance(cluster.groupId(A),
                    cluster.id(leader).toString()));
            cluster.fill(A, 100, 5, 500, written);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The source says no. The requester would find an image of another group out too, but only after it was sent. */
    private static void denied(org.junit.jupiter.api.function.Executable fetch) {
        var failure = assertThrows(StorageErrors.TransferFailed.class, fetch);
        assertTrue(failure.getMessage().contains("PERMISSION_DENIED"), failure.getMessage());
    }

    /** A voter that was replaced comes back later: it copies the state of a group that it is not in. */
    @Test
    void aVoterThatEndedCopiesBeforeItIsNamedAgain() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            load(cluster, 10, written);
            cluster.openSpare();
            var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            int leader = cluster.awaitLeader(A, -1);
            int back = (leader + 1) % 3;
            int left = (leader + 2) % 3;
            var before = membership(cluster, leader);
            var step = cluster.replacing(before, back, SPARE, id);
            assertEquals(PointResult.Ack.OK, cluster.node(leader, A).submit(new PointCommand.Succeed(step))
                    .get(20, TimeUnit.SECONDS));
            for (int host : List.of(leader, left, SPARE)) {
                awaitServing(cluster, host, step);
            }
            cluster.await(() -> cluster.status(back, A).state() == RatisPointHost.State.ENDED, "the voter ended");
            cluster.fill(A, 100, 10, 500, written);
            for (int host : List.of(leader, SPARE)) {
                cluster.node(host, A).takeCheckpoint(30).orElseThrow();
            }
            var copy = copy(cluster, back, left);
            assertEquals(2, copy.number());
            assertNotEquals(cluster.id(left).toString(), copy.node());
            cluster.hosts[back].close();
            cluster.recover(back);
            assertEquals(copy, cluster.hosts[back].copyOf(cluster.groupId(A)).copied());

            var second = cluster.replacing(step.membership(), left, back, before.voters().get(cluster.id(back).toString()));
            int leads = cluster.awaitLeader(A, -1);
            assertEquals(PointResult.Ack.OK, cluster.node(leads, A).submit(new PointCommand.Succeed(second))
                    .get(20, TimeUnit.SECONDS));
            awaitServing(cluster, back, second);
            assertEquals(List.of(), copies(cluster, back));
            cluster.fill(A, 200, 5, 500, written);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }
}
