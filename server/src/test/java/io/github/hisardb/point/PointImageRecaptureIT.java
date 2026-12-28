package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.DeleteRequest;
import io.github.hisardb.v1.PutResponse;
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
     * Decision F (M1-27): when RocksDB starts no compaction after the Deletes, the live store itself keeps the deleted
     * values and a new image would hold the same tables. Every voter compacts them in a step of its own, replaces its
     * image and returns to Normal without a new entry, and the leader admits a Put again.
     */
    @Test
    @Timeout(180)
    void deletedValuesThatNoCompactionDropsAreCompactedBelowNormal() throws Exception {
        returnsToNormalByCompacting(true);
    }

    /** As above for overwritten values, which leave no deletion behind. */
    @Test
    @Timeout(180)
    void overwrittenValuesThatNoCompactionDropsAreCompactedBelowNormal() throws Exception {
        returnsToNormalByCompacting(false);
    }

    private void returnsToNormalByCompacting(boolean delete) throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            if (delete) {
                fillAndDelete(cluster, leader, VALUES / 2);
            } else {
                fillAndDelete(cluster, leader, 0);
                try (var rpc = cluster.rpc(leader)) {
                    for (int i = 0; i < VALUES / 2; i++) {
                        rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                                .put(cluster.put(key(i), value(1_000 + i), 2_000 + i));
                    }
                }
                awaitApplied(cluster, leader);
            }
            var bases = settledBases(cluster);
            long live = delete ? VALUES / 2 : VALUES;
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                assertTrue(PointStoreInspection.tableBytes(PointStoreInspection.liveStore(cluster.nodes().get(slot)))
                        > (live + VALUES / 2 - 2L) * VALUE_BYTES, "the live store holds every old value");
                assertEquals(0, cluster.nodes().get(slot).compactions(), "no step runs at Normal");
                normalOnceTablesTakeAtMost(cluster, slot, (live + 4) * VALUE_BYTES);
            }
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                var node = cluster.nodes().get(slot);
                await(() -> node.storage().level() == StorageSpace.Level.NORMAL && node.compactions() > 0,
                        "the voter returns to Normal without a new entry");
                assertEquals(bases.get(slot), node.logProgress().applied(), "nothing was applied");
            }
            try (var rpc = cluster.rpc(leader)) {
                for (int i = VALUES / 2; i < VALUES; i++) {
                    assertEquals(value(i), rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                            .get(io.github.hisardb.v1.GetRequest.newBuilder().setKey(key(i)).build())
                            .getValue());
                }
                assertEquals(PutResponse.getDefaultInstance(), rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                        .put(cluster.put(key(0), value(1), 5_000)));
            }
        }
    }

    /**
     * A step never takes the usable bytes below the reserve: with too little above it none runs, however often the
     * sampler asks, and the voter says how much a step needs. With that much room the space returns.
     */
    @Test
    @Timeout(180)
    void aStepWithoutRoomAboveTheReserveIsReportedAndNotRun() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            fillAndDelete(cluster, leader, VALUES / 2);
            settledBases(cluster);
            for (var node : cluster.nodes()) {
                node.storage().useProbe(() -> R + VALUE_BYTES);
            }
            for (var node : cluster.nodes()) {
                await(() -> node.lastCompaction().filter(last -> last.outcome() == ValueCompactor.Outcome.NO_ROOM)
                        .isPresent(), "the voter reports that no step fits");
            }
            TimeUnit.SECONDS.sleep(3);
            var recaptures = cluster.nodes().stream().map(RatisPointNode::recaptures).toList();
            TimeUnit.SECONDS.sleep(3);
            assertEquals(recaptures, cluster.nodes().stream().map(RatisPointNode::recaptures).toList(),
                    "nothing is captured in vain");
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                var node = cluster.nodes().get(slot);
                assertEquals(0, node.compactions());
                assertTrue(PointStoreInspection.tableBytes(PointStoreInspection.liveStore(node))
                        > (VALUES - 2L) * VALUE_BYTES, "the live store still holds every deleted value");
                long needed = node.lastCompaction().orElseThrow().bytes();
                assertTrue(needed > (VALUES - 2L) * VALUE_BYTES, "the step rewrites every table: " + needed);
                node.storage().useProbe(() -> R + 2 * needed);
                await(() -> node.compactions() > 0, "a step runs once it fits");
            }
        }
    }

    /** Holds the first compaction step of the cluster until it is released. */
    private static final class Hold implements CompactionGate {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicBoolean first = new AtomicBoolean(true);

        @Override
        public void enter(ValueCompactor.Step step) {
            if (first.getAndSet(false)) {
                entered.countDown();
                try {
                    release.await(60, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    /**
     * Something else takes the room while a step runs: below the reserve the voter cancels it, and entries are applied
     * meanwhile. It runs again in the same room after the backoff, and then gives the space back.
     */
    @Test
    @Timeout(180)
    void aStepIsCanceledWhenTheUsableBytesFallBelowTheReserve() throws Exception {
        var hold = new Hold();
        try (var cluster = start(hold)) {
            int leader = cluster.awaitLeader();
            fillAndDelete(cluster, leader, VALUES / 2);
            settledBases(cluster);
            var node = cluster.nodes().get((leader + 1) % PointFaultCluster.VOTERS);
            node.storage().useProbe(() -> R + H - 1);
            assertTrue(hold.entered.await(60, TimeUnit.SECONDS), "a step starts");
            try (var rpc = cluster.rpc(leader)) {
                rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS).put(cluster.put(key(VALUES), value(1), 5_000));
            }
            awaitApplied(cluster, leader);
            node.storage().useProbe(() -> R - 1);
            await(() -> node.storage().level() == StorageSpace.Level.CRITICAL, "the space is gone");
            // The sample that sets the level cancels right after it.
            TimeUnit.MILLISECONDS.sleep(300);
            hold.release.countDown();
            await(() -> node.canceledCompactions() == 1, "the step is canceled");
            assertEquals(0, node.compactions());
            assertFalse(node.health().stopped(), node.health().toString());
            node.storage().useProbe(() -> R + H - 1);
            // The backoff is 30 s, about as long as one wait here.
            TimeUnit.SECONDS.sleep(15);
            assertEquals(0, node.compactions(), "a canceled step waits");
            await(() -> node.compactions() > 0, "a step runs again");
            assertFalse(node.health().stopped(), node.health().toString());
        }
    }

    /**
     * The next round starts once the image is replaced, not at the sampler's next request a minute later, also if the
     * replacement is an ordinary checkpoint through Ratis because entries were applied meanwhile.
     */
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    @Timeout(180)
    void theNextRoundFollowsTheNewImage(boolean busy) throws Exception {
        var entered = new CountDownLatch(PointFaultCluster.VOTERS);
        var release = new CountDownLatch(1);
        try (var cluster = start(step -> {
            entered.countDown();
            try {
                release.await(60, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }, 60_000)) {
            int leader = cluster.awaitLeader();
            fillAndDelete(cluster, leader, VALUES / 2);
            settledBases(cluster);
            for (var node : cluster.nodes()) {
                node.storage().useProbe(() -> R + H - 1);
            }
            assertTrue(entered.await(60, TimeUnit.SECONDS), "every voter starts a step");
            if (busy) {
                try (var rpc = cluster.rpc(leader)) {
                    for (int i = VALUES / 2; i < VALUES; i++) {
                        rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                                .get(io.github.hisardb.v1.GetRequest.newBuilder().setKey(key(i)).build());
                    }
                }
                awaitApplied(cluster, leader);
            }
            release.countDown();
            for (var node : cluster.nodes()) {
                try {
                    // Only a further round finds that nothing is left.
                    await(() -> node.lastCompaction()
                            .filter(last -> last.outcome() == ValueCompactor.Outcome.NOTHING_LEFT).isPresent(),
                            "the next round runs");
                } catch (AssertionError late) {
                    throw new AssertionError(node.lastCompaction() + " steps=" + node.compactions() + " recaptures="
                            + node.recaptures() + " base=" + node.publishedBase() + " " + node.raftStateSummary(), late);
                }
                assertTrue(node.compactions() > 0);
            }
        }
    }

    /** RocksDB frees the database on close even under a compaction, so a close cancels the step and waits for it. */
    @Test
    @Timeout(180)
    void aNodeThatClosesDuringAStepWaitsForIt() throws Exception {
        var hold = new Hold();
        try (var cluster = start(hold)) {
            int leader = cluster.awaitLeader();
            fillAndDelete(cluster, leader, VALUES / 2);
            settledBases(cluster);
            var node = cluster.nodes().get((leader + 1) % PointFaultCluster.VOTERS);
            node.storage().useProbe(() -> R + H - 1);
            assertTrue(hold.entered.await(60, TimeUnit.SECONDS), "a step starts");
            var close = CompletableFuture.runAsync(() -> {
                try {
                    node.close();
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            });
            TimeUnit.SECONDS.sleep(2);
            assertFalse(close.isDone(), "the close waits for the step");
            hold.release.countDown();
            close.get(60, TimeUnit.SECONDS);
            assertEquals(0, node.compactions());
            assertEquals(1, node.canceledCompactions(), "the step was canceled");
        }
    }

    /** RocksDB refuses writes after a failed compaction: the voter fails stop (ADR 0007), and the others serve. */
    @Test
    @Timeout(180)
    void aStepThatFailsOnTheDeviceFailsStop() throws Exception {
        var failed = new AtomicBoolean();
        try (var cluster = start(step -> {
            failed.set(true);
            throw new org.rocksdb.RocksDBException("injected", new org.rocksdb.Status(
                    org.rocksdb.Status.Code.IOError, org.rocksdb.Status.SubCode.None, "injected"));
        })) {
            int leader = cluster.awaitLeader();
            fillAndDelete(cluster, leader, VALUES / 2);
            settledBases(cluster);
            var node = cluster.nodes().get((leader + 1) % PointFaultCluster.VOTERS);
            node.storage().useProbe(() -> R + H - 1);
            await(() -> node.health().stopped(), "the voter fails stop");
            assertTrue(node.health().toString().contains(RatisPointStateMachine.COMPACTION_FAILED),
                    node.health().toString());
            assertTrue(failed.get());
            try (var rpc = cluster.rpc(leader)) {
                assertEquals(PutResponse.getDefaultInstance(), rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS)
                        .put(cluster.put(key(0), value(1), 5_000)));
            }
        }
    }

    /** Without deleted or overwritten values, a voter held below Normal neither compacts nor captures over and over. */
    @Test
    @Timeout(180)
    void aBelowNormalVoterWithNothingToCompactStaysQuiet() throws Exception {
        try (var cluster = start()) {
            int leader = cluster.awaitLeader();
            fillAndDelete(cluster, leader, 0);
            settledBases(cluster);
            for (var node : cluster.nodes()) {
                node.storage().useProbe(() -> R + H - 1);
            }
            for (var node : cluster.nodes()) {
                await(() -> node.lastCompaction().filter(last -> last.outcome() == ValueCompactor.Outcome.NOTHING_LEFT)
                        .isPresent(), "the voter reports that nothing is left");
            }
            TimeUnit.SECONDS.sleep(2);
            var recaptures = cluster.nodes().stream().map(RatisPointNode::recaptures).toList();
            var compactions = cluster.nodes().stream().map(RatisPointNode::compactions).toList();
            TimeUnit.SECONDS.sleep(3);
            assertEquals(recaptures, cluster.nodes().stream().map(RatisPointNode::recaptures).toList());
            assertEquals(compactions, cluster.nodes().stream().map(RatisPointNode::compactions).toList());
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

    @FunctionalInterface
    private interface CompactionGate extends RocksPointStore.BeforeWrite {
        void enter(ValueCompactor.Step step) throws org.rocksdb.RocksDBException;

        @Override
        default void beforeCompaction(ValueCompactor.Step step) throws org.rocksdb.RocksDBException {
            enter(step);
        }

        @Override
        default void beforeWrite(long term, long index, PointCommand command) {}
    }

    /**
     * A copy in advance that takes hours leaves a step only a moment between two files. The step has to be asked for
     * again soon, not with the next request of the sampler after 30 s (M2B-04a).
     */
    @Test
    @Timeout(180)
    void aStepRunsBetweenTwoFilesOfACopyInAdvance() throws Exception {
        try (var cluster = start(step -> {}, 30_000)) {
            fillAndDelete(cluster, cluster.awaitLeader(), VALUES / 2);
            settledBases(cluster);
            var node = cluster.nodes().getFirst();
            var limits = node.machine().limits();
            var stop = new AtomicBoolean();
            var files = new AtomicInteger();
            var copy = CompletableFuture.runAsync(() -> {
                try {
                    // As CheckpointFetcher does; each file takes a second to arrive.
                    while (!stop.get()) {
                        limits.letStepGoFirst(stop::get);
                        try (var space = limits.claim(() -> 1L << 50, now -> 0, 1 << 20, stop::get)) {
                            Thread.sleep(1_000);
                        }
                        files.incrementAndGet();
                    }
                } catch (InterruptedException | IOException failed) {
                    throw new AssertionError(failed);
                }
            });
            await(() -> files.get() > 0, "the copy runs");
            node.storage().useProbe(() -> R + H - 1);
            long since = System.nanoTime();
            await(() -> node.compactions() > 0, "a step");
            assertTrue(System.nanoTime() - since < Duration.ofSeconds(20).toNanos(), "only the next request brought it");
            stop.set(true);
            copy.get(20, TimeUnit.SECONDS);
        }
    }

    private PointFaultCluster start() throws IOException {
        return start(step -> {});
    }

    private PointFaultCluster start(CompactionGate noGate) throws IOException {
        return start(noGate, 100);
    }

    private PointFaultCluster start(CompactionGate noGate, long spacingMillis) throws IOException {
        var cluster = PointFaultCluster.start(directory, List.of(noGate, noGate, noGate), (s, r) -> true, properties -> {
            properties.setLong(RatisPointNode.STORAGE_CHECKPOINT_SPACING_KEY, spacingMillis);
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
