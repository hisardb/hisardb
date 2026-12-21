package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.DeleteRequest;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * ADR 0009 decision E (M1-24): a voter below Normal whose published image alone holds tables that a compaction
 * replaced gets that space back without any new entry, and never captures in vain. The free space each voter sees is
 * computed from the table files it really holds, so a level changes only when files go away.
 */
class PointImageRecaptureIT {
    private static final int VALUES = 40;
    private static final int VALUE_BYTES = 64 << 10;
    private static final long R = StorageSpace.DEFAULT_RESERVE_BYTES;
    private static final long H = StorageSpace.DEFAULT_HEADROOM_BYTES;

    @TempDir
    Path directory;

    /**
     * The stuck leader of the M1-24 note: the last capture precedes the compaction that frees the deleted values. Every
     * voter returns to Normal by itself, and the leader admits a Put again. Held at Low afterward, it captures nothing.
     */
    @Test
    @Timeout(180)
    void idleVotersBelowNormalReturnToNormalOnceACompactionOutlivesTheirImage() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            fillAndDelete(cluster, leader, VALUES);
            var bases = settledBases(cluster);
            var images = new ArrayList<Path>();
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                var node = cluster.nodes().get(slot);
                PointStoreInspection.compact(node);
                images.add(image(cluster, slot));
                assertTrue(PointStoreInspection.tableBytes(images.get(slot)) > VALUES * VALUE_BYTES / 2,
                        "the image still holds the deleted values");
                assertTrue(PointStoreInspection.tableBytes(PointStoreInspection.liveStore(node)) < 1 << 20,
                        "the live store does not");
            }
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                normalOnceTablesTakeAtMost(cluster, slot, 1 << 20);
            }
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                var node = cluster.nodes().get(slot);
                await(() -> node.recaptures() == 1 && node.storage().level() == StorageSpace.Level.NORMAL,
                        "the voter returns to Normal without a new entry");
                assertEquals(bases.get(slot), node.logProgress().applied(), "nothing was applied");
                assertEquals(bases.get(slot), node.publishedBase().orElseThrow().getIndex(), "at its position");
                assertFalse(images.get(slot).equals(image(cluster, slot)), "another image is published");
            }
            try (var rpc = cluster.rpc(leader)) {
                assertEquals(PutResponse.getDefaultInstance(), rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                        .put(cluster.put(key(0), value(1), 5_000)));
            }

            // Held at Low with nothing to give back: the sampler asks every 100 ms, and nothing is captured.
            for (var node : cluster.nodes()) {
                node.storage().useProbe(() -> R + H - 1);
            }
            TimeUnit.SECONDS.sleep(2);
            var captures = new AtomicInteger();
            var settled = cluster.nodes().stream().map(RatisPointNode::recaptures).toList();
            for (var node : cluster.nodes()) {
                node.onLocalCheckpointCut(cut -> {
                    if (cut == LocalCheckpoints.Cut.CAPTURED) {
                        captures.incrementAndGet();
                    }
                });
            }
            TimeUnit.SECONDS.sleep(4);
            assertEquals(0, captures.get(), "a level alone is no reason to capture again");
            assertEquals(settled, cluster.nodes().stream().map(RatisPointNode::recaptures).toList());
        }
    }

    /**
     * The limit of the replacement: when no compaction runs after the Deletes, the live store itself keeps the deleted
     * values and a new image would hold the same tables. Nothing is captured in vain, and the voters stay Low. (The
     * flushes of the captures can cause a compaction of a few KiB, which allows one replacement.) A compaction of the
     * values is what is missing: once one runs, the space returns.
     */
    @Test
    @Timeout(180)
    void withoutACompactionTheDeletedValuesStayInTheLiveStoreAndNothingIsRecaptured() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            fillAndDelete(cluster, leader, VALUES / 2);
            settledBases(cluster);
            long limit = (VALUES / 2 + 4L) * VALUE_BYTES;
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                normalOnceTablesTakeAtMost(cluster, slot, limit);
            }
            TimeUnit.SECONDS.sleep(3);
            var before = cluster.nodes().stream().map(RatisPointNode::recaptures).toList();
            // Sixty samples, each of which asks for a checkpoint.
            TimeUnit.SECONDS.sleep(6);
            assertEquals(before, cluster.nodes().stream().map(RatisPointNode::recaptures).toList(),
                    "nothing is captured in vain");
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                var node = cluster.nodes().get(slot);
                assertTrue(node.recaptures() <= 1, "at most one replacement, for a small compaction");
                assertEquals(StorageSpace.Level.LOW, node.storage().level());
                assertTrue(PointStoreInspection.tableBytes(PointStoreInspection.liveStore(node))
                        > (VALUES - 2L) * VALUE_BYTES, "the live store still holds every deleted value");
            }
            try (var rpc = cluster.rpc(leader)) {
                assertThrows(StatusRuntimeException.class, () -> rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                        .put(cluster.put(key(0), value(1), 5_000)), "the leader keeps rejecting Puts");
            }
            for (var node : cluster.nodes()) {
                PointStoreInspection.compact(node);
                await(() -> node.storage().level() == StorageSpace.Level.NORMAL, "a compaction gives the space back");
            }
        }
    }

    /**
     * Two images at one position never mix. A transfer that runs while its image is replaced delivers the old image
     * whole; the next one delivers the new image whole. Both hold the same state. The sender restarts from the new one.
     */
    @Test
    @Timeout(180)
    void aTransferAcrossAReplacementDeliversOneWholeImageAndTheSenderRestartsFromTheOther() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            fillAndDelete(cluster, leader, VALUES / 2);
            int slot = (leader + 1) % PointFaultCluster.VOTERS;
            var node = cluster.nodes().get(slot);
            long base = settledBases(cluster).get(slot);
            Path oldImage = image(cluster, slot);
            var old = fingerprint(oldImage);
            var identity = LocalCheckpoints.identity(cluster.group(), cluster.incarnation());
            String target = cluster.group().getPeer(cluster.peerId(slot)).getAddress();
            String member = cluster.peerId(leader).toString();

            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var hold = new AtomicBoolean(true);
            node.onTransferChunk((file, offset) -> {
                if (hold.getAndSet(false)) {
                    entered.countDown();
                    try {
                        release.await(60, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IOException("Interrupted", interrupted);
                    }
                }
            });
            Path first = directory.resolve("received-1");
            Path second = directory.resolve("received-2");
            try {
                var running = CompletableFuture.supplyAsync(() -> {
                    try {
                        return CheckpointFetcher.fetch(target, identity, member, base, first, 1L << 30,
                                Duration.ofSeconds(90));
                    } catch (IOException failure) {
                        throw new java.io.UncheckedIOException(failure);
                    }
                });
                assertTrue(entered.await(30, TimeUnit.SECONDS), "the transfer is held at its first chunk");
                PointStoreInspection.compact(node);
                node.storage().useProbe(() -> R + H - 1);
                await(() -> node.recaptures() == 1, "the image is replaced");
                await(() -> images(cluster, slot).size() == 2, "the held transfer keeps its image");
                release.countDown();
                assertEquals(base, running.get(60, TimeUnit.SECONDS).manifest().index());
            } finally {
                release.countDown();
            }
            assertEquals(old, fingerprint(first), "the transfer finished the image it started with");
            await(() -> images(cluster, slot).size() == 1, "the replaced image goes with its transfer");
            var fetched = CheckpointFetcher.fetch(target, identity, member, base, second, 1L << 30,
                    Duration.ofSeconds(60));
            assertEquals(base, fetched.manifest().index(), "the same position");
            assertEquals(fingerprint(image(cluster, slot)), fingerprint(second), "the next transfer sends the new image");
            assertFalse(old.equals(fingerprint(second)), "the two images differ");
            assertEquals(values(first), values(second), "and hold the same state");

            node.close();
            try (var restarted = RatisPointNode.recover(cluster.voterRoot(slot), cluster.peerId(slot),
                    cluster.group(), cluster.incarnation(), (t, i, c) -> {}, (a, b) -> true,
                    properties -> properties.set(RatisPointNode.FAIL_STOP_KEY, "fence"))) {
                assertEquals(base, restarted.restoredFrom().orElseThrow().getIndex(), "from the replaced image");
                long committed = cluster.nodes().get(leader).logProgress().committed();
                await(() -> restarted.logProgress().applied() >= committed, "the sender catches up");
            }
        }
    }

    private PointFaultCluster start() throws IOException {
        RocksPointStore.BeforeWrite noGate = (term, index, command) -> {};
        var cluster = PointFaultCluster.start(directory, List.of(noGate, noGate, noGate), (s, r) -> true, properties -> {
            properties.setLong(RatisPointNode.STORAGE_CHECKPOINT_SPACING_KEY, 100);
            properties.setLong(RatisPointNode.STORAGE_SAMPLE_KEY, 100);
        });
        for (var node : cluster.nodes()) {
            node.storage().useProbe(() -> 1L << 50);
        }
        return cluster;
    }

    /** Writes {@link #VALUES} values, publishes them on every voter, then deletes the first {@code deleted}. */
    private static void fillAndDelete(PointFaultCluster cluster, int leader, int deleted) throws Exception {
        try (var rpc = cluster.rpc(leader)) {
            for (int i = 0; i < VALUES; i++) {
                assertEquals(PutResponse.getDefaultInstance(), rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                        .put(cluster.put(key(i), value(i), i + 1)));
            }
            awaitApplied(cluster, leader);
            for (var node : cluster.nodes()) {
                node.takeCheckpoint(60).orElseThrow();
            }
            for (int i = 0; i < deleted; i++) {
                rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS).delete(DeleteRequest.newBuilder().setKey(key(i))
                        .setClusterIncarnation(cluster.incarnation())
                        .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, 1_000 + i)).build());
            }
            awaitApplied(cluster, leader);
        }
    }

    /**
     * Publishes a base at the last entry on every voter and returns the bases. Ratis appends an entry of its own after
     * the last commit, so this repeats until no voter applies anything after its base.
     */
    private static List<Long> settledBases(PointFaultCluster cluster) throws Exception {
        for (int round = 0; round < 20; round++) {
            var bases = new ArrayList<Long>();
            for (var node : cluster.nodes()) {
                bases.add(node.takeCheckpoint(60).orElseThrow().getIndex());
            }
            TimeUnit.MILLISECONDS.sleep(500);
            boolean settled = true;
            for (int slot = 0; slot < bases.size(); slot++) {
                settled &= cluster.nodes().get(slot).logProgress().applied() == bases.get(slot)
                        && bases.get(slot).equals(bases.getFirst());
            }
            if (settled) {
                return bases;
            }
        }
        return fail("The log never settled");
    }

    /** From now on the voter is Low while its tables take more than {@code limit} bytes, and Normal otherwise. */
    private static void normalOnceTablesTakeAtMost(PointFaultCluster cluster, int slot, long limit) {
        Path root = cluster.voterRoot(slot);
        cluster.nodes().get(slot).storage().useProbe(() -> {
            try {
                return PointStoreInspection.tableBytes(root) > limit ? R + H - 1 : R + H;
            } catch (IOException failure) {
                throw new java.io.UncheckedIOException(failure);
            }
        });
    }

    private static void awaitApplied(PointFaultCluster cluster, int leader) throws Exception {
        long committed = cluster.nodes().get(leader).logProgress().committed();
        for (var node : cluster.nodes()) {
            await(() -> node.logProgress().applied() >= committed, "every voter applies " + committed);
        }
    }

    private static List<Path> images(PointFaultCluster cluster, int slot) throws IOException {
        try (Stream<Path> images = Files.list(cluster.voterRoot(slot).resolve("checkpoints")
                .resolve(CheckpointPublisher.IMAGES))) {
            return images.toList();
        }
    }

    private static Path image(PointFaultCluster cluster, int slot) throws Exception {
        await(() -> images(cluster, slot).size() == 1, "one image remains");
        return images(cluster, slot).getFirst();
    }

    private static List<String> fingerprint(Path image) throws IOException {
        try (Stream<Path> paths = Files.walk(image)) {
            var lines = new ArrayList<String>();
            for (Path path : (Iterable<Path>) paths.filter(Files::isRegularFile).sorted()::iterator) {
                lines.add(image.relativize(path) + " " + HexFormat.of()
                        .formatHex(CheckpointManifest.sha256(Files.readAllBytes(path))));
            }
            return lines;
        }
    }

    /** Every family's entries of an image, the marker with its position included. */
    private static List<String> values(Path image) throws Exception {
        var entries = new ArrayList<String>();
        PointStoreInspection.readStore(image.resolve(CheckpointStage.DATA), (db, families) -> {
            for (int family = 0; family < families.size(); family++) {
                try (var all = db.newIterator(families.get(family))) {
                    for (all.seekToFirst(); all.isValid(); all.next()) {
                        entries.add(family + " " + HexFormat.of().formatHex(all.key()) + " " + HexFormat.of()
                                .formatHex(CheckpointManifest.sha256(all.value())));
                    }
                    all.status();
                }
            }
        });
        return entries;
    }

    private static ByteString key(int i) {
        return ByteString.copyFromUtf8("key-" + i);
    }

    private static ByteString value(int seed) {
        var bytes = new byte[VALUE_BYTES];
        new Random(seed).nextBytes(bytes);
        return ByteString.copyFrom(bytes);
    }

    @FunctionalInterface
    private interface Condition {
        boolean holds() throws Exception;
    }

    private static void await(Condition condition, String what) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.holds()) {
            if (System.nanoTime() > until) {
                fail("Timed out: " + what);
            }
            TimeUnit.MILLISECONDS.sleep(25);
        }
    }
}
