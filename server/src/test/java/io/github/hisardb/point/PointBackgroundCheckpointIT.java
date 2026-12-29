package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.DeleteRequest;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** ADR 0009 acceptance tests 1 and 7: the background publication against Ratis, and the replay debt bound. */
class PointBackgroundCheckpointIT {
    private static final ByteString BULK = ByteString.copyFrom(new byte[1024]);

    @TempDir
    Path directory;

    /**
     * A publication held at each cut leaves Ratis with the previous base and the log unpurged, while the leader keeps
     * applying and answering writes. Released, the new base reaches Ratis with no further write, and Ratis purges.
     */
    @ParameterizedTest
    @EnumSource(CheckpointPublisher.Cut.class)
    @Timeout(120)
    void aHeldPublicationReportsAndPurgesNothingUntilItIsDurable(CheckpointPublisher.Cut held) throws Exception {
        var armed = new AtomicBoolean();
        var reached = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        CheckpointPublisher.Hook hook = cut -> {
            if (cut == held && armed.getAndSet(false)) {
                reached.countDown();
                try {
                    release.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException(interrupted);
                }
            }
        };
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, purging(), hook)) {
            int leader = cluster.awaitLeader();
            write(cluster, leader, 0, 40);
            var node = cluster.nodes().get(0);
            assertTrue(firstSegmentRetained(cluster.voterRoot(0)));
            armed.set(true);
            var taken = CompletableFuture.supplyAsync(() -> {
                try {
                    return node.takeCheckpoint(60);
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            });
            assertTrue(reached.await(30, TimeUnit.SECONDS), "the publication reaches " + held);

            // Apply is not stalled: the group keeps answering writes while the publication is held.
            write(cluster, leader, 100, 10);
            assertEquals(Optional.empty(), node.reportedBase(), "Ratis has no base before the publication is durable");
            assertTrue(node.ratisSnapshotIndex() <= 0, "Ratis's own snapshot index stays unset");
            assertTrue(firstSegmentRetained(cluster.voterRoot(0)), "nothing is purged before the base is durable");
            assertTrue(node.health().serving());

            release.countDown();
            TermIndex base = taken.get(60, TimeUnit.SECONDS).orElseThrow();
            assertEquals(Optional.of(base), node.reportedBase(), "checkpointNow returns once Ratis has the base");
            // Ratis records its index just after takeSnapshot returns.
            await(() -> node.ratisSnapshotIndex() == base.getIndex(), "Ratis's own snapshot index reaches the base");
            // No write follows: the report thread's request makes Ratis take the base and purge.
            await(() -> !firstSegmentRetained(cluster.voterRoot(0)), "Ratis purges up to the base without writes");
            long start = cluster.nodes().get(0).logStartIndex();
            assertTrue(start <= base.getIndex() + 1, "nothing past the base is purged: start " + start);
        }
    }

    /**
     * Acceptance test 1c: while Ratis answers every snapshot request from its gap check, without calling
     * {@code takeSnapshot}, the durable base stays unreported and the requests keep coming. Once Ratis calls it again,
     * the base reaches Ratis's own snapshot index with no further write, and Ratis purges.
     */
    @Test
    @Timeout(120)
    void requestsAnsweredFromTheGapCheckAreResentUntilRatisHoldsTheDurableBase() throws Exception {
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, purging())) {
            int leader = cluster.awaitLeader();
            write(cluster, leader, 0, 40);
            var node = cluster.nodes().get(0);
            long before = node.ratisSnapshotIndex();
            node.useSnapshotRequestGap(Long.MAX_VALUE / 4);
            var unreported = org.junit.jupiter.api.Assertions.assertThrows(RatisPointNode.UnavailableException.class,
                    () -> node.takeCheckpoint(3), "Ratis never takes the base while it answers from its gap check");
            assertTrue(unreported.getMessage().contains("did not take the published base"), unreported::getMessage);
            TermIndex base = node.publishedBase().orElseThrow();
            assertTrue(base.getIndex() > Math.max(before, 0), "a base was published: " + base);
            var answered = node.snapshotRequest().get(10, TimeUnit.SECONDS);
            assertTrue(answered.isSuccess(), answered::toString);
            assertTrue(answered.getLogIndex() < base.getIndex(), "the gap check answers with the old index: " + answered);
            TimeUnit.SECONDS.sleep(2);
            assertTrue(node.ratisSnapshotIndex() < base.getIndex(), "Ratis still holds the old snapshot index");
            assertTrue(firstSegmentRetained(cluster.voterRoot(0)), "and purges nothing past it");

            // The report thread is still asking: with the gap back to normal, its next request reaches takeSnapshot.
            node.useSnapshotRequestGap(1);
            await(() -> node.ratisSnapshotIndex() == base.getIndex(), "Ratis takes the durable base without writes");
            assertEquals(Optional.of(base), node.reportedBase());
            await(() -> !firstSegmentRetained(cluster.voterRoot(0)), "Ratis purges up to the base");
        }
    }

    /**
     * Acceptance test 1d: Ratis's snapshot requests complete while a publication is held and after it fails, with the
     * old base and never the failed one, and the next publication succeeds: no request is left pending.
     */
    @Test
    @Timeout(120)
    void aFailedPublicationLeavesNoSnapshotRequestPending() throws Exception {
        var failing = new AtomicBoolean(true);
        var reached = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        CheckpointPublisher.Hook hook = cut -> {
            if (cut == CheckpointPublisher.Cut.MANIFEST_CHECKED && failing.get()) {
                reached.countDown();
                try {
                    release.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
                throw new StorageErrors.CheckFailed("Injected publication failure");
            }
        };
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, purging(), hook)) {
            int leader = cluster.awaitLeader();
            write(cluster, leader, 0, 40);
            var node = cluster.nodes().get(0);
            long old = node.ratisSnapshotIndex();
            var taken = CompletableFuture.supplyAsync(() -> {
                try {
                    return node.takeCheckpoint(60);
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            });
            assertTrue(reached.await(30, TimeUnit.SECONDS), "the publication reaches its manifest check");
            var whileHeld = node.snapshotRequest().get(5, TimeUnit.SECONDS);
            assertTrue(whileHeld.isSuccess(), whileHeld::toString);
            assertTrue(whileHeld.getLogIndex() <= Math.max(old, 0), "a held publication is not reported: " + whileHeld);

            release.countDown();
            var failure = org.junit.jupiter.api.Assertions.assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> taken.get(30, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof java.io.UncheckedIOException, failure::toString);
            var afterFailure = node.snapshotRequest().get(5, TimeUnit.SECONDS);
            assertTrue(afterFailure.isSuccess(), afterFailure::toString);
            assertTrue(afterFailure.getLogIndex() <= Math.max(old, 0), "a failed publication is not reported");
            assertEquals(Math.max(old, -1), node.ratisSnapshotIndex(), "Ratis holds the old snapshot index");
            assertTrue(node.health().serving(), "a failed publication is retried, not fatal");

            failing.set(false);
            TermIndex base = node.takeCheckpoint(60).orElseThrow();
            // checkpointNow returns once takeSnapshot hands Ratis the base; Ratis records it right after that return.
            await(() -> node.ratisSnapshotIndex() == base.getIndex(), "the next publication reaches Ratis");
        }
    }

    /**
     * Acceptance test 1e: once the published base covers the applied index, nothing captures again: not the report
     * thread, the repeated return of the base, nor Ratis's own requests. (The debt mark lies above the log a base leaves
     * behind, so it has no request to make here.)
     */
    @Test
    @Timeout(120)
    void anIdleLogStartsNoFurtherCapture() throws Exception {
        var captures = new java.util.concurrent.atomic.AtomicInteger();
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, purging())) {
            int leader = cluster.awaitLeader();
            write(cluster, leader, 0, 40);
            for (var node : cluster.nodes()) {
                node.onLocalCheckpointCut(cut -> {
                    if (cut == LocalCheckpoints.Cut.CAPTURED) {
                        captures.incrementAndGet();
                    }
                });
            }
            for (var node : cluster.nodes()) {
                long applied = node.logProgress().applied();
                await(() -> node.takeCheckpoint(60).map(TermIndex::getIndex).orElse(-1L) >= applied,
                        "each voter publishes what it applied");
            }
            int settled = captures.get();
            long failed = cluster.nodes().stream().mapToLong(RatisPointNode::failedPublications).sum();
            // Longer than the 10 s repeat of an unchanged base and many rounds of the report thread and the mark.
            long until = System.nanoTime() + Duration.ofSeconds(12).toNanos();
            while (System.nanoTime() < until) {
                for (var node : cluster.nodes()) {
                    assertTrue(node.snapshotRequest().get(5, TimeUnit.SECONDS).isSuccess());
                }
                TimeUnit.SECONDS.sleep(1);
            }
            assertEquals(settled, captures.get(), "an idle log captures nothing");
            assertEquals(failed, cluster.nodes().stream().mapToLong(RatisPointNode::failedPublications).sum());
        }
    }

    /**
     * With every publication failing, the leader holds Puts at {@code D_max} and then every proposing request at
     * {@code D_max + G}; Deletes and Gets still pass in between. The mark keeps asking for a checkpoint, and once
     * publications succeed again the leader admits Puts again.
     */
    @Test
    @Timeout(180)
    void theDebtBoundHoldsPutsThenEveryProposalAndLiftsOnceACheckpointPublishes() throws Exception {
        long bound = 256 << 10;
        long allowance = 64 << 10;
        var failing = new AtomicBoolean(true);
        var failures = new java.util.concurrent.atomic.AtomicInteger();
        CheckpointPublisher.Hook hook = cut -> {
            if (cut == CheckpointPublisher.Cut.MANIFEST_CHECKED && failing.get()) {
                failures.incrementAndGet();
                throw new StorageErrors.CheckFailed("Injected publication failure");
            }
        };
        Consumer<RaftProperties> tuning = properties -> {
            smallSegments().accept(properties);
            properties.setLong(RatisPointNode.REPLAY_DEBT_MAX_KEY, bound);
            properties.setLong(RatisPointNode.REPLAY_DEBT_READ_ALLOWANCE_KEY, allowance);
            properties.setLong(RatisPointNode.CHECKPOINT_BACKOFF_KEY, 100);
        };
        // Below the 4096-byte log buffer of the small-segment profile.
        var value = ByteString.copyFrom(new byte[2048]);
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, tuning, hook)) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            try (var rpc = cluster.rpc(leader)) {
                int puts = 0;
                StatusRuntimeException held = null;
                while (held == null && puts < 1_000) {
                    try {
                        deadline(rpc.stub()).put(cluster.put(ByteString.copyFromUtf8("key-" + puts), value, puts + 1));
                        puts++;
                    } catch (StatusRuntimeException rejected) {
                        held = rejected;
                    }
                }
                assertBacklog(held);
                assertTrue(puts * 2048L < bound, "admitted " + puts + " puts of 2 KiB under a bound of " + bound);
                // The report thread checks the mark about once a second, and the bound may be reached before that.
                // While the mark holds it keeps asking at the backoff's pace, so failures keep coming.
                await(() -> failures.get() >= 3, "the mark asks again after each failed publication");

                // A Delete and Gets still pass within G.
                deadline(rpc.stub()).delete(delete(cluster, ByteString.copyFromUtf8("key-0"), 5_000));
                int gets = 0;
                StatusRuntimeException readsHeld = null;
                while (readsHeld == null && gets < 10_000) {
                    try {
                        deadline(rpc.stub()).get(PointFaultCluster.get(ByteString.copyFromUtf8("key-1")));
                        gets++;
                    } catch (StatusRuntimeException rejected) {
                        readsHeld = rejected;
                    }
                }
                assertBacklog(readsHeld);
                assertTrue(gets > 10, "reads pass while only Puts are held: " + gets);
                System.out.printf("Reads admitted while Puts were held: %d, within G of %d bytes%n", gets, allowance);
                long sampled = ReplayDebt.sample(logDirectory(cluster.voterRoot(leader)),
                        node.publishedBase().map(TermIndex::getIndex).orElse(-1L));
                assertTrue(sampled <= bound + allowance + 64 * 1024 + 4096,
                        "the log after the base stays within the bound: " + sampled);
                assertTrue(node.health().serving(), "the leader keeps its role and serves what it admits");

                // Publications succeed again: the mark's next request publishes and the leader admits again.
                failing.set(false);
                // Without this wait a Put may pass before the publication: a new sample replaces the high estimate.
                await(() -> node.publishedBase().isPresent(), "the mark's next request publishes");
                long until = System.nanoTime() + Duration.ofSeconds(60).toNanos();
                while (true) {
                    try {
                        deadline(rpc.stub()).put(cluster.put(ByteString.copyFromUtf8("after"), value, 9_000));
                        break;
                    } catch (StatusRuntimeException rejected) {
                        assertBacklog(rejected);
                        if (System.nanoTime() > until) {
                            fail("The leader never admitted a Put after publications recovered");
                        }
                        TimeUnit.MILLISECONDS.sleep(100);
                    }
                }
            }
        }
    }

    /**
     * ADR 0009 decision C2, the maintainer's read availability check: with every publication failing and Puts held at
     * {@code D_max} at a fresh sample, Gets at a read rate whose rate times hold reserves at most half of {@code G} all
     * pass; Gets past {@code G} stop with {@code CHECKPOINT_BACKLOG} and stay stopped at the next sample; the reads
     * consumed {@code G} rather than stopping early, and the log stays within {@code D_max + G} plus the sample margin.
     * Once a publication succeeds, Gets pass again.
     */
    @Test
    @Timeout(240)
    void readsPassWhileTheirRateTimesTheHoldStaysWithinGAndStopPastIt() throws Exception {
        long bound = 256 << 10;
        long allowance = 64 << 10;
        long segment = 16 << 10;
        var failing = new AtomicBoolean(true);
        CheckpointPublisher.Hook hook = cut -> {
            if (cut == CheckpointPublisher.Cut.MANIFEST_CHECKED && failing.get()) {
                throw new StorageErrors.CheckFailed("Injected publication failure");
            }
        };
        Consumer<RaftProperties> tuning = properties -> {
            smallSegments().accept(properties);
            properties.setLong(RatisPointNode.REPLAY_DEBT_MAX_KEY, bound);
            properties.setLong(RatisPointNode.REPLAY_DEBT_READ_ALLOWANCE_KEY, allowance);
            properties.setLong(RatisPointNode.CHECKPOINT_BACKOFF_KEY, 100);
        };
        var value = ByteString.copyFrom(new byte[2048]);
        var readKey = ByteString.copyFromUtf8("key-1");
        long reservation = PointCommandCodec.encode(new PointCommand.Get(readKey)).size()
                + ReplayDebt.DEFAULT_ENTRY_OVERHEAD_BYTES;
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, tuning, hook)) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            Path log = logDirectory(cluster.voterRoot(leader));
            try (var rpc = cluster.rpc(leader)) {
                // Puts until one is held at a sample newer than the last admission.
                int puts = untilHeldAtSample(n -> deadline(rpc.stub())
                        .put(cluster.put(ByteString.copyFromUtf8("key-" + n), value, n + 1)));
                long base = node.publishedBase().map(TermIndex::getIndex).orElse(-1L);
                long atPutHold = ReplayDebt.sample(log, base);

                // Within G: a paced read rate whose rate times hold reserves at most half of G. Every Get passes.
                int rate = 20;
                int paced = 100;
                assertTrue(paced * reservation <= allowance / 2, "the paced reads stay within half of G");
                long start = System.nanoTime();
                for (int i = 0; i < paced; i++) {
                    long wait = start + i * (1_000_000_000L / rate) - System.nanoTime();
                    if (wait > 0) {
                        TimeUnit.NANOSECONDS.sleep(wait);
                    }
                    try {
                        deadline(rpc.stub()).get(PointFaultCluster.get(readKey));
                    } catch (StatusRuntimeException rejected) {
                        fail("Get " + i + " of " + paced + " at " + rate + "/s, " + i * reservation
                                + " bytes reserved of G = " + allowance + ", was rejected: " + rejected);
                    }
                }
                double holdSeconds = (System.nanoTime() - start) / 1e9;
                try {
                    deadline(rpc.stub()).put(cluster.put(ByteString.copyFromUtf8("during"), value, 5_000));
                    fail("A Put passed while the debt was above D_max");
                } catch (StatusRuntimeException rejected) {
                    assertBacklog(rejected);
                }

                // Past G: Gets until one is held at a fresh sample.
                int unpaced = untilHeldAtSample(n -> deadline(rpc.stub()).get(PointFaultCluster.get(readKey)));
                long atReadHold = ReplayDebt.sample(log, base);
                long readBytes = atReadHold - atPutHold;
                int reads = paced + unpaced;
                System.out.printf("READS after %d Puts held at a sample, within G: %d Gets at %d/s over %.1f s reserved %d"
                        + " of G = %d bytes, all passed;"
                        + " past G %d more passed before the hold; the log grew %d bytes by %d reads (%.1f bytes per"
                        + " read, %d reserved), from %d at the Put hold to %d at the read hold (bound %d)%n",
                        puts, paced, rate, holdSeconds, paced * reservation, allowance, unpaced, readBytes, reads,
                        (double) readBytes / reads, reservation, atPutHold, atReadHold, bound + allowance);
                assertTrue(atReadHold <= bound + allowance + 2 * segment,
                        "the log stays within D_max + G and the sample margin: " + atReadHold);
                assertTrue(readBytes >= allowance - 2 * segment - reservation,
                        "the reads consumed G before they stopped: " + readBytes);
                assertTrue(node.health().serving(), "the leader keeps its role");

                // A successful publication lowers the debt, and Gets pass again.
                failing.set(false);
                long until = System.nanoTime() + Duration.ofSeconds(60).toNanos();
                while (true) {
                    try {
                        deadline(rpc.stub()).get(PointFaultCluster.get(readKey));
                        break;
                    } catch (StatusRuntimeException rejected) {
                        assertBacklog(rejected);
                        if (System.nanoTime() > until) {
                            fail("Gets never passed again after publications recovered");
                        }
                        TimeUnit.MILLISECONDS.sleep(100);
                    }
                }
            }
        }
    }

    /**
     * Acceptance test 7, leader change: with publications failing on every voter, a new leader whose own log after its
     * base is at the bound samples before it admits, so its first Put is held; Gets pass; once publications succeed it
     * admits again.
     */
    @Test
    @Timeout(240)
    void aNewLeaderWithALargeDebtSamplesBeforeItAdmits() throws Exception {
        var failing = new AtomicBoolean(true);
        var isolated = new java.util.concurrent.atomic.AtomicReference<org.apache.ratis.protocol.RaftPeerId>();
        try (var cluster = PointFaultCluster.start(directory, noHooks(),
                (from, to) -> !from.equals(isolated.get()) && !to.equals(isolated.get()), debtTuning(),
                failingWhile(failing, new java.util.concurrent.atomic.AtomicInteger()))) {
            int leader = cluster.awaitLeader();
            int puts;
            try (var rpc = cluster.rpc(leader)) {
                puts = fillUntilHeld(cluster, rpc.stub(), 0);
                // The estimate counts h per entry, more than the log holds, so the log stops short of the bound. Deletes,
                // admitted up to D_max + G, put every follower's sampled log clearly past it.
                deleteUntil(cluster, rpc.stub(), i -> "key-" + i % puts, 6_000,
                        () -> followersAbove(cluster, leader, DEBT_BOUND + 8192));
            }
            // The followers hold the same log after the same old base.
            long committed = cluster.nodes().get(leader).logProgress().committed();
            for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
                var node = cluster.nodes().get(slot);
                await(() -> node.logProgress().applied() >= committed, "every voter applies what was admitted");
            }
            isolated.set(cluster.peerId(leader));
            int next = cluster.awaitLeaderExcluding(leader);
            try (var rpc = cluster.rpc(next)) {
                var stub = rpc.stub();
                var first = org.junit.jupiter.api.Assertions.assertThrows(StatusRuntimeException.class,
                        () -> deadline(stub).put(cluster.put(ByteString.copyFromUtf8("new-leader"), VALUE, 7_000)));
                assertBacklog(first);
                assertTrue(cluster.nodes().get(next).replayDebt() > DEBT_BOUND,
                        "the new leader sampled its own log: " + cluster.nodes().get(next).replayDebt());
                // The Deletes above removed some keys; what matters is that the Get is served, not held.
                var read = deadline(stub).get(PointFaultCluster.get(ByteString.copyFromUtf8("key-" + (puts - 1))));
                assertTrue(read.hasMissing() || read.getValue().equals(VALUE), 
                        "the new leader serves reads within G");

                failing.set(false);
                putOnceAdmitted(cluster, stub, ByteString.copyFromUtf8("new-leader"), 7_001);
                assertTrue(cluster.nodes().get(next).publishedBase().isPresent());
            }
            System.out.printf("Leader change at the bound: %d Puts admitted before the hold%n", puts);
        }
    }

    /**
     * Acceptance test 7, Deletes at Low: a leader that is Low on space and above {@code D_max} reports
     * {@code STORAGE_SPACE_LOW} for Puts (ADR 0006 is checked first), still admits Deletes up to {@code D_max + G} and
     * applies them, then holds them with {@code CHECKPOINT_BACKLOG}. Once a checkpoint publishes and space returns, it
     * admits Puts again.
     */
    @Test
    @Timeout(240)
    void deletesAtLowPassAboveTheBoundUntilTheReadAllowanceIsSpent() throws Exception {
        var failing = new AtomicBoolean(true);
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, debtTuning(),
                failingWhile(failing, new java.util.concurrent.atomic.AtomicInteger()))) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            try (var rpc = cluster.rpc(leader)) {
                var stub = rpc.stub();
                // The first Delete at Low removes this key; no other Delete touches it.
                deadline(stub).put(cluster.put(ByteString.copyFromUtf8("low-target"), VALUE, 9_999));
                int puts = fillUntilHeld(cluster, stub, 0);
                // Deletes put the sampled log above D_max first, as the followers see it.
                int deletes = deleteUntil(cluster, stub, i -> "key-" + i % puts, 10_000,
                        () -> followersAbove(cluster, leader, DEBT_BOUND + 8192));
                TimeUnit.MILLISECONDS.sleep(1_200);
                assertTrue(node.replayDebt() > DEBT_BOUND, "the debt is above D_max: " + node.replayDebt());
                long low = node.storage().reserveBytes() + 1;
                node.storage().useProbe(() -> low);
                assertEquals(StorageSpace.Level.LOW, node.storage().sample());
                var refused = org.junit.jupiter.api.Assertions.assertThrows(StatusRuntimeException.class,
                        () -> deadline(stub).put(cluster.put(ByteString.copyFromUtf8("low"), VALUE, 8_000)));
                assertEquals(PointRpcService.STORAGE_SPACE_LOW,
                        refused.getTrailers().get(PointRpcService.REJECTION_REASON), "space is reported first");

                int atLow = 0;
                StatusRuntimeException held = null;
                while (held == null && atLow < 10_000) {
                    try {
                        String key = atLow == 0 ? "low-target" : "key-" + atLow % puts;
                        deadline(stub).delete(delete(cluster, ByteString.copyFromUtf8(key),
                                20_000 + atLow));
                        atLow++;
                    } catch (StatusRuntimeException rejected) {
                        held = rejected;
                    }
                }
                assertTrue(atLow > 10, "Deletes pass at Low above the bound: " + atLow);
                // Past G a Get is held too, as every other proposal; the Deletes' effect is read after recovery.
                assertBacklog(held);
                System.out.printf("Deletes admitted at Low above D_max until G was spent: %d, after %d above it"
                        + " (debt %d)%n", atLow, deletes, node.replayDebt());

                failing.set(false);
                node.storage().useProbe(() -> Long.MAX_VALUE / 4);
                assertEquals(StorageSpace.Level.NORMAL, node.storage().sample());
                putOnceAdmitted(cluster, stub, ByteString.copyFromUtf8("after-low"), 8_001);
                assertTrue(deadline(stub).get(PointFaultCluster.get(ByteString.copyFromUtf8("low-target")))
                        .hasMissing(),
                        "the first Delete admitted at Low was applied");
            }
        }
    }

    /**
     * Measures the per-entry overhead {@code h} that the debt estimate adds to each admitted command: log bytes minus
     * command bytes, divided by the commands, over closed segments. Metadata entries Ratis writes between commands count
     * against the commands, as the bound needs. The provisional {@code h} must not underestimate it.
     */
    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"16, 1500, 1", "16, 4000, 64", "1024, 4000, 64", "65536, 300, 16",
            "1047552, 40, 4"})
    @Timeout(300)
    void thePerEntryOverheadStaysBelowTheProvisionalH(int valueBytes, int count, int inFlight) throws Exception {
        // Several closed segments per case; small entries get small segments and buffers, large ones the production ones.
        long segment = Math.max(64L << 10, 4L * valueBytes + (64 << 10));
        boolean small = valueBytes < 4096;
        Consumer<RaftProperties> tuning = properties -> {
            RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf(segment));
            RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf(small ? 16 << 10 : 64 << 10));
            if (small) {
                RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf(32 << 10));
                RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf(16 << 10));
            }
            // A smaller segment than the default 32 MB needs a smaller pending limit to pass the startup check.
            RaftServerConfigKeys.Write.setByteLimit(properties, SizeInBytes.valueOf("16MB"));
        };
        try (var cluster = PointFaultCluster.start(directory, noHooks(), (a, b) -> true, tuning)) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            var value = ByteString.copyFrom(new byte[valueBytes]);
            long start = node.logProgress().applied();
            var permits = new java.util.concurrent.Semaphore(inFlight);
            var futures = new java.util.ArrayList<CompletableFuture<?>>();
            for (int i = 0; i < count; i++) {
                permits.acquire();
                var put = new PointCommand.Put(ByteString.copyFromUtf8("h-" + i), value, cluster.incarnation(),
                        PointFaultCluster.uuidV7(PointFaultCluster.NOW, 20_000 + i), PointFaultCluster.NOW);
                futures.add(node.submit(put).whenComplete((result, failure) -> permits.release()));
            }
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).get(240, TimeUnit.SECONDS);
            long logBytes = 0;
            long commandBytes = 0;
            long commands = 0;
            long entries = 0;
            try (Stream<Path> files = Files.list(logDirectory(cluster.voterRoot(leader)))) {
                for (Path file : (Iterable<Path>) files::iterator) {
                    var closed = java.util.regex.Pattern.compile("log_(\\d+)-(\\d+)")
                            .matcher(file.getFileName().toString());
                    if (!closed.matches() || Long.parseLong(closed.group(1)) <= start) {
                        continue;
                    }
                    // A closed segment is truncated to its entries after the 8-byte format header.
                    logBytes += Files.size(file) - 8;
                    for (long index = Long.parseLong(closed.group(1)); index <= Long.parseLong(closed.group(2));
                            index++) {
                        entries++;
                        var command = node.commandAt(index);
                        if (command.isPresent()) {
                            commands++;
                            commandBytes += PointCommandCodec.encode(command.get()).size();
                        }
                    }
                }
            }
            assertTrue(commands > 0, "closed segments hold commands");
            double h = (double) (logBytes - commandBytes) / commands;
            System.out.printf("OVERHEAD valueBytes=%d inFlight=%d commands=%d entries=%d logBytes=%d commandBytes=%d"
                    + " h=%.1f%n", valueBytes, inFlight, commands, entries, logBytes, commandBytes, h);
            assertTrue(h <= ReplayDebt.DEFAULT_ENTRY_OVERHEAD_BYTES,
                    "the provisional h of " + ReplayDebt.DEFAULT_ENTRY_OVERHEAD_BYTES + " bytes covers " + h);
        }
    }

    private static final long DEBT_BOUND = 256 << 10;
    private static final long DEBT_ALLOWANCE = 64 << 10;
    // Below the 4096-byte log buffer of the small-segment profile.
    private static final ByteString VALUE = ByteString.copyFrom(new byte[2048]);

    private static Consumer<RaftProperties> debtTuning() {
        return properties -> {
            smallSegments().accept(properties);
            properties.setLong(RatisPointNode.REPLAY_DEBT_MAX_KEY, DEBT_BOUND);
            properties.setLong(RatisPointNode.REPLAY_DEBT_READ_ALLOWANCE_KEY, DEBT_ALLOWANCE);
            properties.setLong(RatisPointNode.CHECKPOINT_BACKOFF_KEY, 100);
        };
    }

    private static CheckpointPublisher.Hook failingWhile(AtomicBoolean failing,
            java.util.concurrent.atomic.AtomicInteger failures) {
        return cut -> {
            if (cut == CheckpointPublisher.Cut.MANIFEST_CHECKED && failing.get()) {
                failures.incrementAndGet();
                throw new StorageErrors.CheckFailed("Injected publication failure");
            }
        };
    }

    /** Puts 2 KiB values from {@code first} until the leader holds one with CHECKPOINT_BACKLOG. Returns the count. */
    private static int fillUntilHeld(PointFaultCluster cluster, PointServiceGrpc.PointServiceBlockingStub stub,
            int first) {
        int puts = first;
        while (puts < first + 1_000) {
            try {
                deadline(stub).put(cluster.put(ByteString.copyFromUtf8("key-" + puts), VALUE, puts + 1));
                puts++;
            } catch (StatusRuntimeException rejected) {
                assertBacklog(rejected);
                return puts - first;
            }
        }
        fail("The leader never held a Put");
        return -1;
    }

    private static void putOnceAdmitted(PointFaultCluster cluster, PointServiceGrpc.PointServiceBlockingStub stub,
            ByteString key, int mutation) throws InterruptedException {
        long until = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (true) {
            try {
                deadline(stub).put(cluster.put(key, VALUE, mutation));
                return;
            } catch (StatusRuntimeException rejected) {
                if (System.nanoTime() > until) {
                    fail("The leader never admitted a Put again: " + rejected);
                }
                TimeUnit.MILLISECONDS.sleep(100);
            }
        }
    }

    @FunctionalInterface
    private interface Attempt {
        void send(int n);
    }

    /**
     * Sends requests until one is held with {@code CHECKPOINT_BACKLOG} at a sample taken after the last admission, and
     * returns how many passed. Between samples the estimate overcounts each admitted entry, so a hold right after an
     * admission may lift at the next sample, about once a second.
     */
    private static int untilHeldAtSample(Attempt attempt) throws InterruptedException {
        int admitted = 0;
        long heldSince = -1;
        long until = System.nanoTime() + Duration.ofSeconds(120).toNanos();
        while (true) {
            assertTrue(System.nanoTime() < until, "never held at a sample after " + admitted + " admitted");
            try {
                attempt.send(admitted);
                admitted++;
                heldSince = -1;
            } catch (StatusRuntimeException rejected) {
                assertBacklog(rejected);
                if (heldSince < 0) {
                    heldSince = System.nanoTime();
                } else if (System.nanoTime() - heldSince > Duration.ofMillis(1_200).toNanos()) {
                    return admitted;
                }
                TimeUnit.MILLISECONDS.sleep(100);
            }
        }
    }

    private static void assertBacklog(StatusRuntimeException rejected) {
        if (rejected == null) {
            fail("The leader never held a request");
        }
        assertEquals(Status.Code.RESOURCE_EXHAUSTED, rejected.getStatus().getCode(), rejected::toString);
        assertEquals(PointRpcService.CHECKPOINT_BACKLOG, rejected.getTrailers().get(PointRpcService.REJECTION_REASON),
                rejected::toString);
    }

    /**
     * Deletes the keys {@code key} names, the n-th Delete its n-th key, through the leader until {@code done} holds. A
     * held Delete waits for the leader's next sample, which drops the per-entry overcount. Returns the Deletes admitted.
     */
    private static int deleteUntil(PointFaultCluster cluster, PointServiceGrpc.PointServiceBlockingStub stub,
            java.util.function.IntFunction<String> key, int firstMutation, Condition done) throws Exception {
        int admitted = 0;
        long until = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!done.test()) {
            if (System.nanoTime() > until) {
                fail("Timed out deleting after " + admitted + " Deletes");
            }
            try {
                deadline(stub).delete(delete(cluster, ByteString.copyFromUtf8(key.apply(admitted)),
                        firstMutation + admitted));
                admitted++;
            } catch (StatusRuntimeException rejected) {
                assertBacklog(rejected);
                Thread.sleep(200);
            }
        }
        return admitted;
    }

    /** Whether every follower's own debt sample, refreshed about once a second, exceeds {@code bytes}. */
    private static boolean followersAbove(PointFaultCluster cluster, int leader, long bytes) {
        for (int slot = 0; slot < PointFaultCluster.VOTERS; slot++) {
            if (slot != leader && cluster.nodes().get(slot).replayDebt() <= bytes) {
                return false;
            }
        }
        return true;
    }

    private static DeleteRequest delete(PointFaultCluster cluster, ByteString key, int mutation) {
        return DeleteRequest.newBuilder().setKey(key).setClusterIncarnation(cluster.incarnation())
                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, mutation)).build();
    }

    private static PointServiceGrpc.PointServiceBlockingStub deadline(PointServiceGrpc.PointServiceBlockingStub stub) {
        return stub.withDeadlineAfter(20, TimeUnit.SECONDS);
    }

    private static void write(PointFaultCluster cluster, int leader, int first, int count) throws Exception {
        try (var rpc = cluster.rpc(leader)) {
            for (int i = first; i < first + count; i++) {
                assertEquals(PutResponse.getDefaultInstance(), deadline(rpc.stub())
                        .put(cluster.put(ByteString.copyFromUtf8("key-" + i % 7), BULK, i + 1)));
            }
        }
    }

    private static Consumer<RaftProperties> smallSegments() {
        return properties -> {
            RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
            RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
            RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
            RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
        };
    }

    private static Consumer<RaftProperties> purging() {
        return properties -> {
            smallSegments().accept(properties);
            RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
            properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, 0);
            RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
        };
    }

    private static List<RocksPointStore.BeforeWrite> noHooks() {
        return List.of((term, index, command) -> {}, (term, index, command) -> {}, (term, index, command) -> {});
    }

    private static Path logDirectory(Path voterRoot) throws IOException {
        try (Stream<Path> groups = Files.list(voterRoot.resolve("raft"))) {
            return groups.filter(Files::isDirectory).findFirst().orElseThrow().resolve("current");
        }
    }

    private static boolean firstSegmentRetained(Path voterRoot) throws IOException {
        try (Stream<Path> files = Files.list(logDirectory(voterRoot))) {
            return files.anyMatch(path -> path.getFileName().toString().matches("log_0-\\d+|log_inprogress_0"));
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition, String description) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < until) {
            if (condition.test()) {
                return;
            }
            Thread.sleep(25);
        }
        fail("Timed out waiting: " + description);
    }
}
