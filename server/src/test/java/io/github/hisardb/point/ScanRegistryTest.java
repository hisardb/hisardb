package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.statemachine.TransactionContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.Snapshot;

/** Reservations, capture and release of scan views on one store (ADR 0004 decisions 2, 3 and 8, M1-03b). */
@Timeout(60)
class ScanRegistryTest {
    private static final ByteString INCARNATION = ByteString.copyFrom(new byte[16]);
    private static final ScanQuery ALL = new ScanQuery(null, null, 10);
    private static final long TERM = 3;
    private static final RaftPeer VOTER = RaftPeer.newBuilder().setId("voter").setAddress("127.0.0.1:12345").build();
    private static final RaftGroup GROUP = RaftGroup.valueOf(RaftGroupId.randomId(), VOTER);

    @TempDir
    Path directory;

    /**
     * Each background step gets its own thread. The common pool can have a single thread on a small runner, and a
     * close that waits for a borrower would then starve every later step.
     */
    private final java.util.concurrent.ExecutorService threads = java.util.concurrent.Executors.newCachedThreadPool();

    @org.junit.jupiter.api.AfterEach
    void stopThreads() {
        threads.shutdownNow();
    }

    private CompletableFuture<Void> runAsync(Runnable task) {
        return CompletableFuture.runAsync(task, threads);
    }

    private <T> CompletableFuture<T> supplyAsync(java.util.function.Supplier<T> task) {
        return CompletableFuture.supplyAsync(task, threads);
    }

    private final AtomicLong now = new AtomicLong();

    @Test
    void aCaptureOnTheLeaderPinsExactlyTheStateThroughItsMarker() throws Exception {
        try (var store = bootstrapped("points")) {
            var registry = registry(4);
            put(store, 2, "a", "1");
            var scanId = registry.reserve(ALL, TERM, store.generation());
            assertEquals(1, registry.size(), "the reservation charges the budget before anything is submitted");
            assertEquals(0, store.liveSnapshots(), "a reservation pins nothing");

            store.apply(TERM, 3, new PointCommand.ScanMarker(scanId), capture(registry, store, true));
            put(store, 4, "a", "2");
            put(store, 5, "b", "1");

            var view = registry.captured(scanId).orElseThrow();
            assertEquals(TERM, view.term());
            assertEquals(store.generation(), view.generation());
            assertEquals(1, store.liveSnapshots());
            assertEquals(List.of("a=1"), rows(registry, scanId), "later writes are invisible to the view");
            assertEquals(List.of("a=1"), rows(registry, scanId), "a second page reads the same view");

            registry.release(scanId);
            registry.release(scanId);
            assertEquals(0, store.liveSnapshots());
            assertEquals(0, registry.size(), "the release returns the budget");
            assertTrue(registry.captured(scanId).isEmpty());
            assertThrows(IOException.class, () -> registry.borrow(scanId));
        }
    }

    @Test
    void aMarkerAppliedWhereNoLiveMatchingReservationExistsPinsNothingAndKeepsTheStoreHealthy() throws Exception {
        try (var store = bootstrapped("points"); var other = bootstrapped("other")) {
            var registry = registry(8);
            long index = 2;
            // A follower applies the marker of another process: no reservation here.
            store.apply(TERM, index++, new PointCommand.ScanMarker(id(1)), capture(registry, store, true));

            var follower = registry.reserve(ALL, TERM, store.generation());
            store.apply(TERM, index++, new PointCommand.ScanMarker(follower), capture(registry, store, false));
            assertNothingPinned(store, registry, follower, "on a follower");

            var otherTerm = registry.reserve(ALL, TERM - 1, store.generation());
            store.apply(TERM, index++, new PointCommand.ScanMarker(otherTerm), capture(registry, store, true));
            assertNothingPinned(store, registry, otherTerm, "for a marker entry of another term");

            // A replay on a new generation after an install: the reservation names the old one.
            var otherGeneration = registry.reserve(ALL, TERM, other.generation());
            store.apply(TERM, index++, new PointCommand.ScanMarker(otherGeneration), capture(registry, store, true));
            assertNothingPinned(store, registry, otherGeneration, "on another generation");

            var cancelled = registry.reserve(ALL, TERM, store.generation());
            registry.release(cancelled);
            store.apply(TERM, index++, new PointCommand.ScanMarker(cancelled), capture(registry, store, true));
            assertNothingPinned(store, registry, cancelled, "after a cancellation");

            // A restart: a new process has a new, empty registry.
            var restarted = registry(8);
            var replayed = registry.reserve(ALL, TERM, store.generation());
            store.apply(TERM, index++, new PointCommand.ScanMarker(replayed), capture(restarted, store, true));
            assertNothingPinned(store, registry, replayed, "in a replay by a restarted process");
            assertEquals(0, restarted.size());
            registry.release(replayed);

            var expired = registry.reserve(ALL, TERM, store.generation());
            now.addAndGet(ScanRegistry.LEASE.toNanos());
            store.apply(TERM, index++, new PointCommand.ScanMarker(expired), capture(registry, store, true));
            assertNothingPinned(store, registry, expired, "after the lease ran out");

            assertEquals(0, registry.size(), "every refused capture returned its reservation");
            store.ensureHealthy();
            put(store, index, "a", "1");
        }
    }

    @Test
    void aFailedOrNullSnapshotFailsOnlyTheScan() throws Exception {
        try (var store = bootstrapped("points")) {
            var registry = registry(4);
            var nulls = new PinnedSnapshots(null, null, source(() -> null));
            var scanId = registry.reserve(ALL, TERM, store.generation());
            assertFalse(registry.capture(scanId, TERM, 3, true, store.generation(), nulls));
            assertEquals(0, registry.size(), "a null snapshot releases the reservation");
            assertEquals(0, nulls.pinned());

            var throwing = new PinnedSnapshots(null, null, source(() -> {
                throw new IllegalStateException("Injected snapshot failure");
            }));
            var second = registry.reserve(ALL, TERM, store.generation());
            assertFalse(registry.capture(second, TERM, 3, true, store.generation(), throwing));
            assertEquals(0, registry.size());

            var third = registry.reserve(ALL, TERM, store.generation());
            store.apply(TERM, 2, new PointCommand.ScanMarker(third), (term, marker) -> {
                throw new IllegalStateException("Injected capture failure");
            });
            store.ensureHealthy();
            put(store, 3, "a", "1");
            assertEquals(0, store.liveSnapshots());
        }
    }

    @Test
    void aMarkerWhoseProgressIsNotDurableCapturesNothing() throws Exception {
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION, (term, index, command) -> {
            if (command instanceof PointCommand.ScanMarker) {
                throw new IOException("Injected sync failure");
            }
        });
        try (store) {
            store.advance(1, 0);
            store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, 100));
            var registry = registry(4);
            var scanId = registry.reserve(ALL, TERM, store.generation());
            assertThrows(IOException.class,
                    () -> store.apply(TERM, 2, new PointCommand.ScanMarker(scanId), capture(registry, store, true)));
            assertThrows(IOException.class, store::ensureHealthy, "a failed persist fences the store");
            assertEquals(0, store.liveSnapshots(), "and leaves no pin");
            assertTrue(registry.captured(scanId).isEmpty());
        }
    }

    @Test
    void theBudgetRefusesBeforeSubmissionAndEveryReleaseReturnsIt() throws Exception {
        try (var store = bootstrapped("points")) {
            var registry = registry(3);
            var ids = new ArrayList<ByteString>();
            for (int i = 0; i < 3; i++) {
                ids.add(registry.reserve(ALL, TERM, store.generation()));
            }
            assertEquals(3, ids.stream().distinct().count(), "random scan IDs");
            assertThrows(ScanRegistry.CapacityExhausted.class, () -> registry.reserve(ALL, TERM, store.generation()));
            registry.release(ids.get(0));
            ids.set(0, registry.reserve(ALL, TERM, store.generation()));
            for (int i = 0; i < 3; i++) {
                store.apply(TERM, 2 + i, new PointCommand.ScanMarker(ids.get(i)), capture(registry, store, true));
            }
            assertEquals(3, store.liveSnapshots());
            assertEquals(3, registry.releaseGeneration(store.generation()));
            assertEquals(0, store.liveSnapshots());
            assertEquals(0, registry.size());
        }
    }

    @Test
    void aLeaseRunsFromTheReservationIsNotRenewedByAccessAndTheSweepEndsIt() throws Exception {
        try (var store = bootstrapped("points")) {
            var registry = registry(4);
            var scanId = registry.reserve(ALL, TERM, store.generation());
            store.apply(TERM, 2, new PointCommand.ScanMarker(scanId), capture(registry, store, true));
            now.addAndGet(ScanRegistry.LEASE.toNanos() - 1);
            assertEquals(List.of(), rows(registry, scanId));
            assertEquals(0, registry.expire());
            assertEquals(1, store.liveSnapshots());
            now.addAndGet(1);
            assertEquals(1, registry.expire(), "the access before did not renew the lease");
            assertEquals(0, store.liveSnapshots());
            assertThrows(IOException.class, () -> registry.borrow(scanId));

            var second = registry.reserve(ALL, TERM, store.generation());
            store.apply(TERM, 3, new PointCommand.ScanMarker(second), capture(registry, store, true));
            now.addAndGet(ScanRegistry.LEASE.toNanos());
            assertThrows(IOException.class, () -> registry.borrow(second), "an access past the lease also ends it");
            assertEquals(0, store.liveSnapshots());
            assertEquals(0, registry.size());
        }
    }

    @Test
    void aReleaseWhileBorrowedWaitsForTheBorrowerAndAClosedRegistryRefusesScans() throws Exception {
        try (var store = bootstrapped("points")) {
            var registry = registry(4);
            put(store, 2, "a", "1");
            var scanId = registry.reserve(ALL, TERM, store.generation());
            store.apply(TERM, 3, new PointCommand.ScanMarker(scanId), capture(registry, store, true));
            try (var borrow = registry.borrow(scanId)) {
                var iterator = borrow.values();
                registry.close();
                assertEquals(0, registry.size(), "close releases every view");
                assertEquals(1, store.liveSnapshots(), "the borrowed snapshot stays until it is returned");
                iterator.seekToFirst();
                assertEquals("a", new String(iterator.key()));
            }
            assertEquals(0, store.liveSnapshots());
            assertInstanceOf(RatisPointNode.UnavailableException.class,
                    assertThrows(IOException.class, () -> registry.reserve(ALL, TERM, store.generation())));
        }
    }

    @Test
    void closingAStoreWaitsForAnOpenIteratorAndReleasesEverySnapshotFirst() throws Exception {
        var store = bootstrapped("points");
        var registry = registry(4);
        put(store, 2, "a", "1");
        var kept = registry.reserve(ALL, TERM, store.generation());
        store.apply(TERM, 3, new PointCommand.ScanMarker(kept), capture(registry, store, true));
        var borrowed = registry.reserve(ALL, TERM, store.generation());
        store.apply(TERM, 4, new PointCommand.ScanMarker(borrowed), capture(registry, store, true));
        put(store, 5, "a", "2");
        assertEquals(2, store.liveSnapshots());

        var borrow = registry.borrow(borrowed);
        var iterator = borrow.values();
        var closing = runAsync(store::close);
        await(() -> store.pins().isClosed(), "the close refuses new pins");
        Thread.sleep(200);
        assertFalse(closing.isDone(), "the close waits for the open iterator");
        assertThrows(IOException.class, () -> registry.borrow(kept), "and lends nothing more");
        // The database is still open: the iterator reads the pinned state.
        iterator.seekToFirst();
        assertEquals("1", new String(iterator.value()));
        borrow.close();
        closing.get(10, TimeUnit.SECONDS);
        assertEquals(0, store.pins().pinned(), "every snapshot was released before the database closed");

        var late = registry.reserve(ALL, TERM, store.generation());
        assertFalse(registry.capture(late, TERM, 3, true, store.generation(), store.pins()),
                "a late marker cannot pin a closed generation");
        registry.release(kept);
        registry.release(borrowed);
        assertEquals(0, registry.size());
    }

    @Test
    void aMachineClosesItsViewsOutsideItsMonitorAndCapturesOnlyAsLeader() throws Exception {
        var store = RocksPointStore.create(directory.resolve("points"), INCARNATION);
        var registry = registry(4);
        var machine = new RatisPointStateMachine(store, GROUP, INCARNATION);
        machine.useScans(registry);
        machine.notifyTermIndexUpdated(1, 0);
        machine.applyTransaction(transaction(machine, 1, 1, new PointCommand.Bootstrap(INCARNATION, 100),
                RaftPeerRole.FOLLOWER)).join();

        var asFollower = registry.reserve(ALL, TERM, machine.storeGeneration());
        machine.applyTransaction(transaction(machine, TERM, 2, new PointCommand.ScanMarker(asFollower),
                RaftPeerRole.FOLLOWER)).join();
        assertTrue(registry.captured(asFollower).isEmpty(), "a follower's apply captures nothing");
        var asLeader = registry.reserve(ALL, TERM, machine.storeGeneration());
        machine.applyTransaction(transaction(machine, TERM, 3, new PointCommand.ScanMarker(asLeader),
                RaftPeerRole.LEADER)).join();
        assertTrue(registry.captured(asLeader).isPresent());
        assertEquals(1, machine.liveSnapshots());

        machine.notifyLeaderChanged(null, null);
        assertEquals(0, registry.size(), "a leadership change ends every view");
        assertEquals(0, machine.liveSnapshots());

        var steppedDown = registry.reserve(ALL, TERM, machine.storeGeneration());
        machine.applyTransaction(transaction(machine, TERM, 4, new PointCommand.ScanMarker(steppedDown),
                RaftPeerRole.LEADER)).join();
        assertEquals(1, machine.liveSnapshots());
        machine.notifyNotLeader(List.of());
        assertEquals(0, registry.size(), "stepping down within the term ends every view");
        assertEquals(0, machine.liveSnapshots());

        var borrowedId = registry.reserve(ALL, TERM, machine.storeGeneration());
        machine.applyTransaction(transaction(machine, TERM, 5, new PointCommand.ScanMarker(borrowedId),
                RaftPeerRole.LEADER)).join();
        var borrow = registry.borrow(borrowedId);
        borrow.values().seekToFirst();
        var closing = runAsync(() -> {
            try {
                machine.close();
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        });
        await(() -> store.pins().isClosed(), "the machine's close reaches the views");
        Thread.sleep(200);
        assertFalse(closing.isDone(), "the close waits for the open iterator");
        // The monitor is free while the close waits: another caller is answered at once.
        var probe = supplyAsync(() -> {
            try {
                machine.checkActive();
                return "active";
            } catch (IOException e) {
                return e.getMessage();
            }
        });
        assertEquals("The point node is closing", probe.get(5, TimeUnit.SECONDS));
        assertEquals(0, registry.size(), "the views of the closing generation are released");
        borrow.close();
        closing.get(10, TimeUnit.SECONDS);
        assertEquals(0, store.pins().pinned());
    }

    /**
     * M1-03e3: a view whose terminal page was read holds its pin only for the terminal hold, never past its lease,
     * and gives way first, the oldest hold first, to a new scan that finds every pin in use. A view still being read
     * never gives way.
     */
    @Test
    void aFinishedViewHoldsBrieflyAndGivesWayToANewScan() throws Exception {
        try (var store = bootstrapped("points")) {
            var registry = registry(3);
            long index = 2;
            var reading = registry.reserve(ALL, TERM, store.generation());
            store.apply(TERM, index++, new PointCommand.ScanMarker(reading), capture(registry, store, true));
            var older = registry.reserve(ALL, TERM, store.generation());
            store.apply(TERM, index++, new PointCommand.ScanMarker(older), capture(registry, store, true));
            var newer = registry.reserve(ALL, TERM, store.generation());
            store.apply(TERM, index++, new PointCommand.ScanMarker(newer), capture(registry, store, true));
            registry.finish(older);
            now.addAndGet(1);
            registry.finish(newer);
            registry.finish(older);
            assertEquals(3, store.liveSnapshots());

            var first = registry.reserve(ALL, TERM, store.generation());
            assertTrue(registry.captured(older).isEmpty(), "the oldest hold gave way");
            assertTrue(registry.captured(newer).isPresent());
            var second = registry.reserve(ALL, TERM, store.generation());
            assertTrue(registry.captured(newer).isEmpty(), "then the next one");
            assertTrue(registry.captured(reading).isPresent(), "a view still being read never gives way");
            assertThrows(ScanRegistry.CapacityExhausted.class, () -> registry.reserve(ALL, TERM, store.generation()));
            assertEquals(1, store.liveSnapshots(), "the evicted views released their snapshots");
            registry.release(first);
            registry.release(second);

            // The hold never extends a lease that ends sooner.
            now.addAndGet(ScanRegistry.LEASE.toNanos() - ScanRegistry.TERMINAL_HOLD.toNanos());
            registry.finish(reading);
            now.addAndGet(ScanRegistry.TERMINAL_HOLD.toNanos() - 1);
            assertTrue(registry.captured(reading).isEmpty(), "the lease ended before the hold");
            // A reservation that was never captured has nothing to replay and is not finished.
            var reserved = registry.reserve(ALL, TERM, store.generation());
            registry.finish(reserved);
            assertEquals(1, registry.size());
            now.addAndGet(ScanRegistry.TERMINAL_HOLD.toNanos());
            assertEquals(1, registry.size(), "an uncaptured reservation keeps its lease");
            assertEquals(0, store.liveSnapshots());
        }
    }

    /** ADR 0013 decision 2: whatever takes the pin of a round away before its release also ends the hold. */
    @Test
    void aRoundHoldsFromItsPinUntilItsReleaseOrTheLossOfThePin() throws Exception {
        try (var store = bootstrapped("points")) {
            var hold = new AnswerHold(now::get, new HeldBytes(1_000), ignored -> {});
            var registry = new ScanRegistry(now::get, 4, ScanRegistry.LEASE, ScanRegistry.TERMINAL_HOLD, hold);
            var losses = List.<Runnable>of(() -> registry.cancelRound(id(4)), registry::releaseAll,
                    () -> registry.releaseGeneration(store.generation()), () -> {
                        hold.useLimit(ScanRegistry.LEASE.multipliedBy(2));
                        now.addAndGet(ScanRegistry.LEASE.toNanos());
                        registry.expire();
                    });
            for (int loss = 0; loss < losses.size(); loss++) {
                var attempt = id(4 + loss);
                registry.reserveRound(attempt, ROUND, TERM, store.generation());
                assertFalse(hold.holds(), "a reservation holds nothing");
                assertTrue(registry.capture(attempt, TERM, 7, true, store.generation(), store.pins()));
                assertTrue(hold.holds());
                losses.get(loss).run();
                assertFalse(hold.holds(), "loss " + loss);
                assertNothingPinned(store, registry, attempt, "after loss " + loss);
                assertTrue(registry.releaseRound(attempt).isEmpty(), "the release comes too late");
                assertThrows(RatisPointNode.ScanRestartRequired.class,
                        () -> registry.reserveRound(attempt, ROUND, TERM, store.generation()), "and ends the attempt");
                now.addAndGet(4 * ScanRegistry.LEASE.toNanos());
            }

            registry.reserveRound(id(1), ROUND, TERM, store.generation());
            assertThrows(IllegalArgumentException.class,
                    () -> registry.reserveRound(id(1), ROUND, TERM, store.generation()), "one pin for one attempt");
            assertTrue(registry.capture(id(1), TERM, 8, true, store.generation(), store.pins()));
            registry.reserveRound(id(2), ROUND, TERM, store.generation());
            assertFalse(registry.capture(id(2), TERM, 9, true, store.generation(), store.pins()));
            assertNothingPinnedFor(registry, id(2));
            assertTrue(hold.holds(), "the refused round did not end the hold of the other one");
            var release = registry.releaseRound(id(1)).orElseThrow();
            assertTrue(release.first());
            assertFalse(hold.holds());
            assertTrue(registry.captured(id(1)).isPresent(), "the pin stays for the scans of the round");
            var repeated = registry.releaseRound(id(1)).orElseThrow();
            assertFalse(repeated.first(), "a repeated release commits no marker of its own");
            assertSame(release.confirmed(), repeated.confirmed());
            assertTrue(registry.captured(id(1)).isPresent());
            registry.cancelRound(id(1));
            assertNothingPinned(store, registry, id(1), "after the round");
            assertThrows(RatisPointNode.ScanRestartRequired.class,
                    () -> registry.reserveRound(id(1), ROUND, TERM, store.generation()), "the same request again");

            registry.cancelRound(id(3));
            for (int time = 0; time < 2; time++) {
                assertThrows(RatisPointNode.ScanRestartRequired.class,
                        () -> registry.reserveRound(id(3), ROUND, TERM, store.generation()), "canceled before it arrived");
            }
            for (int other = 0; other <= ScanRegistry.OVER; other++) {
                registry.cancelRound(id(10 + other));
            }
            registry.reserveRound(id(10), ROUND, TERM, store.generation());
            assertEquals(1, registry.size(), "only the last ones are remembered");
        }
    }

    /** ADR 0013 decision 6: the scans of a round read one snapshot, and the end of one does not disturb the others. */
    @Test
    void theScansOfARoundShareASnapshotAndEndByThemselves() throws Exception {
        try (var store = bootstrapped("points")) {
            var registry = new ScanRegistry(now::get, 2, ScanRegistry.LEASE, ScanRegistry.TERMINAL_HOLD,
                    new AnswerHold(now::get, new HeldBytes(1_000), ignored -> {}));
            put(store, 2, "a", "1");
            confirmedRound(registry, store, id(1));
            assertThrows(IllegalArgumentException.class, () -> registry.split(id(1), List.of(
                    new ScanRegistry.Part(id(2), ALL), new ScanRegistry.Part(id(2), ALL))), "one ID for one view");
            assertThrows(IllegalArgumentException.class, () -> registry.split(id(1), List.of(
                    new ScanRegistry.Part(id(1), ALL))), "an ID that is in use");
            var narrow = new ScanQuery(ByteString.copyFromUtf8("b"), null, 3);
            var views = registry.split(id(1), List.of(new ScanRegistry.Part(id(2), ALL),
                    new ScanRegistry.Part(id(3), narrow)));
            assertEquals(List.of(ALL, narrow), views.stream().map(ScanRegistry.Captured::query).toList());
            assertNothingPinnedFor(registry, id(1));
            assertEquals(1, store.liveSnapshots(), "one snapshot for both");
            assertTrue(registry.hasRoom(), "the budget counts snapshots");
            registry.release(id(2));
            registry.release(id(2));
            assertEquals(1, store.liveSnapshots());
            try (var borrow = registry.borrow(id(3))) {
                var iterator = borrow.values();
                iterator.seekToFirst();
                assertTrue(iterator.isValid(), "the other scan still reads");
            }
            assertThrows(RatisPointNode.ScanRestartRequired.class,
                    () -> registry.split(id(1), List.of(new ScanRegistry.Part(id(4), ALL))), "a round splits once");

            // The budget counts snapshots. A finished scan does not make room while another one reads the snapshot.
            confirmedRound(registry, store, id(5));
            registry.split(id(5), List.of(new ScanRegistry.Part(id(6), ALL), new ScanRegistry.Part(id(7), ALL)));
            assertEquals(3, registry.size());
            registry.finish(id(6));
            assertFalse(registry.hasRoom());
            assertThrows(ScanRegistry.CapacityExhausted.class,
                    () -> registry.reserve(ALL, TERM, store.generation()));
            registry.finish(id(7));
            assertTrue(registry.hasRoom());
            var next = registry.reserve(ALL, TERM, store.generation());
            assertEquals(1, store.liveSnapshots(), "both finished views gave way");
            assertTrue(registry.captured(id(3)).isPresent());
            registry.release(next);

            confirmedRound(registry, store, id(8));
            registry.split(id(8), List.of(new ScanRegistry.Part(id(9), ALL)));
            // The confirmation took a second of it.
            now.addAndGet(ScanRegistry.LEASE.toNanos() - 1_000_000_000L);
            registry.expire();
            assertEquals(0, registry.size(), "the views end with the lease of their round");
            assertEquals(0, store.liveSnapshots());
        }
    }

    /** ADR 0013, "How long a client may read", rules 1, 2 and 5. */
    @Test
    void aSignKeepsAViewButNotBeyondItsGreatestAgeOrItsLastPage() throws Exception {
        try (var store = bootstrapped("points")) {
            var registry = registry(8);
            registry.useLimits(Duration.ofSeconds(100), () -> {});
            assertThrows(IllegalArgumentException.class,
                    () -> registry.useLimits(ScanRegistry.LEASE.minusNanos(1), () -> {}));
            var kept = view(registry, store, 2);
            var silent = view(registry, store, 3);
            var finished = view(registry, store, 4);
            assertTrue(registry.sign(id(1)).isEmpty(), "an unknown view");
            var reserved = registry.reserve(ALL, TERM, store.generation());
            assertTrue(registry.sign(reserved).isEmpty(), "nothing is pinned yet");
            registry.release(kept);
            registry.release(silent);
            registry.release(finished);
            assertFalse(registry.hasViewFrom(now.get()), "a reservation is no view");
            long before = now.get();
            now.addAndGet(1);
            kept = view(registry, store, 5);
            silent = view(registry, store, 6);
            finished = view(registry, store, 7);
            assertFalse(registry.hasViewFrom(before));
            assertTrue(registry.hasViewFrom(now.get()));
            assertTrue(registry.hasViewFrom(now.get() + 1));
            now.addAndGet(Duration.ofSeconds(25).toNanos());
            assertEquals(new ScanRegistry.Left(ScanRegistry.LEASE, Duration.ofSeconds(75)), registry.sign(kept).orElseThrow());
            registry.finish(finished);
            assertEquals(Duration.ofSeconds(5), registry.sign(finished).orElseThrow().withoutSign(),
                    "the last page was read");
            now.addAndGet(Duration.ofSeconds(5).toNanos());
            registry.expire();
            assertTrue(registry.captured(kept).isPresent(), "older than one lease");
            assertEquals(1, registry.size(), "the others ended as before");
            assertEquals(ScanRegistry.End.NO_SIGN, registry.ended(silent).orElseThrow());
            assertTrue(registry.ended(finished).isEmpty(), "a scan that was read to its end lost nothing");
            for (int second = 30; second < 80; second += 10) {
                now.addAndGet(Duration.ofSeconds(10).toNanos());
                registry.sign(kept);
            }
            assertEquals(new ScanRegistry.Left(Duration.ofSeconds(20), Duration.ofSeconds(20)),
                    registry.sign(kept).orElseThrow(), "no sign moves the last end");
            now.addAndGet(Duration.ofSeconds(20).toNanos());
            assertTrue(registry.sign(kept).isEmpty());
            assertEquals(ScanRegistry.End.MAX_AGE, registry.ended(kept).orElseThrow());
            assertEquals(0, store.liveSnapshots());

            for (int i = 0; i < ScanRegistry.ENDED; i++) {
                registry.reserve(ALL, TERM, store.generation());
                registry.endAll();
            }
            assertTrue(registry.ended(kept).isEmpty(), "only the last ends are remembered");
        }
    }

    /** Rules 4 and 5: low space ends only what is kept longer than its first lease. */
    @Test
    void lowSpaceEndsTheExtendedViewsAndCriticalSpaceAll() throws Exception {
        try (var store = bootstrapped("points")) {
            var registry = registry(8);
            var old = view(registry, store, 2);
            now.addAndGet(ScanRegistry.LEASE.toNanos() / 2);
            registry.sign(old);
            var young = view(registry, store, 3);
            now.addAndGet(ScanRegistry.LEASE.toNanos() / 2);
            registry.endExtended();
            assertEquals(2, registry.size(), "both are within their first lease");
            now.addAndGet(1);
            registry.endExtended();
            assertEquals(ScanRegistry.End.LOW_SPACE, registry.ended(old).orElseThrow());
            assertTrue(registry.captured(young).isPresent());
            registry.endAll();
            assertEquals(ScanRegistry.End.LOW_SPACE, registry.ended(young).orElseThrow());
            assertEquals(0, store.liveSnapshots());
        }
    }

    /** Rule 3: the bytes of all groups count together, and the oldest views go first. */
    @Test
    void aNodeEndsItsOldestExtendedViewsAboveItsLimitInBytes() throws Exception {
        try (var busy = bootstrapped("busy"); var other = bootstrapped("other"); var quiet = bootstrapped("quiet")) {
            var registries = List.of(registry(8), registry(8), registry(8));
            var all = new ExtendedViews();
            registries.forEach(all::add);
            var quietest = view(registries.get(2), quiet, 2);
            now.addAndGet(1);
            var oldest = view(registries.get(0), busy, 2);
            now.addAndGet(1);
            var second = view(registries.get(1), other, 2);
            var tenKilobytes = "v".repeat(10_000);
            put(busy, 3, "a", tenKilobytes);
            put(other, 3, "a", tenKilobytes);
            now.addAndGet(1);
            var young = view(registries.get(0), busy, 4);
            put(busy, 5, "b", tenKilobytes);
            // Each page of the quiet view commits a marker, which costs nothing on the disk.
            quiet.apply(TERM, 3, new PointCommand.ScanMarker(id(99)));
            all.enforce(1);
            assertEquals(2, registries.get(0).size(), "within the first lease nothing counts");

            now.addAndGet(ScanRegistry.LEASE.toNanos() / 2);
            for (int i = 0; i < 3; i++) {
                for (var view : List.of(quietest, oldest, second, young)) {
                    registries.get(i).sign(view);
                }
            }
            now.addAndGet(ScanRegistry.LEASE.toNanos() / 2 - 2);
            all.enforce(1);
            assertTrue(registries.get(2).captured(quietest).isPresent(), "nothing was written since its pin");
            assertTrue(registries.get(0).captured(oldest).isPresent(), "still within its first lease");
            now.addAndGet(4);
            all.enforce(40_000);
            assertEquals(4, registries.stream().mapToInt(ScanRegistry::size).sum(), "about 30,000 bytes were written");
            all.enforce(25_000);
            assertEquals(ScanRegistry.End.WRITTEN_BYTES, registries.get(0).ended(oldest).orElseThrow());
            assertTrue(registries.get(0).captured(young).isPresent());
            assertTrue(registries.get(1).captured(second).isPresent(), "20,000 bytes are left");
            all.enforce(15_000);
            assertEquals(ScanRegistry.End.WRITTEN_BYTES, registries.get(1).ended(second).orElseThrow());
            assertTrue(registries.get(0).captured(young).isPresent());
            all.enforce(0);
            assertTrue(registries.get(0).captured(young).isEmpty());
            assertTrue(registries.get(2).captured(quietest).isPresent(), "its end would free nothing");
            registries.get(2).close();
            all.enforce(0);
        }
    }

    private ByteString view(ScanRegistry registry, RocksPointStore store, long index) throws IOException {
        var scanId = registry.reserve(ALL, TERM, store.generation());
        store.apply(TERM, index, new PointCommand.ScanMarker(scanId), capture(registry, store, true));
        assertTrue(registry.captured(scanId).isPresent());
        return scanId;
    }

    /** A new scan takes the place of the youngest view that has had its 30 seconds. The older half never gives way. */
    @Test
    void aNewScanTakesThePlaceOfTheYoungestExtendedViewButNotOfTheOlderHalf() throws Exception {
        try (var store = bootstrapped("points")) {
            var registry = registry(4);
            var ids = new ArrayList<ByteString>();
            for (int i = 0; i < 4; i++) {
                ids.add(view(registry, store, 2 + i));
                now.addAndGet(1);
            }
            now.addAndGet(ScanRegistry.LEASE.toNanos() - 5);
            ids.forEach(registry::sign);
            assertFalse(registry.hasRoom(), "all of them have their first 30 seconds");
            assertThrows(ScanRegistry.CapacityExhausted.class, () -> registry.reserve(ALL, TERM, store.generation()));
            now.addAndGet(5);
            assertTrue(registry.hasRoom());
            assertEquals(4, store.liveSnapshots(), "a question ends nothing");
            var first = view(registry, store, 6);
            assertEquals(ScanRegistry.End.SNAPSHOT_LIMIT, registry.ended(ids.get(3)).orElseThrow());
            registry.finish(ids.get(1));
            var second = view(registry, store, 7);
            assertTrue(registry.captured(ids.get(1)).isEmpty(), "a view that was read to its end goes first");
            assertTrue(registry.ended(ids.get(1)).isEmpty());
            assertTrue(registry.captured(ids.get(2)).isPresent());
            assertFalse(registry.hasRoom(), "two of the older half and two new ones");
            assertThrows(ScanRegistry.CapacityExhausted.class, () -> registry.reserve(ALL, TERM, store.generation()));
            for (int seconds = 0; seconds <= 30; seconds += 10) {
                List.of(ids.get(0), ids.get(2), first, second).forEach(id -> assertTrue(registry.sign(id).isPresent()));
                now.addAndGet(Duration.ofSeconds(10).toNanos());
            }
            var third = view(registry, store, 8);
            assertTrue(registry.captured(second).isEmpty());
            var fourth = view(registry, store, 9);
            assertTrue(registry.captured(first).isEmpty());
            assertThrows(ScanRegistry.CapacityExhausted.class, () -> registry.reserve(ALL, TERM, store.generation()));
            for (var id : List.of(ids.get(0), ids.get(2), third, fourth)) {
                assertTrue(registry.captured(id).isPresent());
            }
            assertEquals(4, store.liveSnapshots());
        }
    }

    /** The scans of one round can have all views of the group. Nothing ends for a round that finds no room anyway. */
    @Test
    void aViewGivesWayForTheLimitOfViewsOnlyIfThatMakesRoom() throws Exception {
        for (int spare : new int[] {0, 6}) {
            try (var store = bootstrapped("points-" + spare)) {
                var registry = new ScanRegistry(now::get, 8, ScanRegistry.LEASE, ScanRegistry.TERMINAL_HOLD,
                        new AnswerHold(now::get, new HeldBytes(1_000), ignored -> {}));
                var parts = new ArrayList<ScanRegistry.Part>();
                for (int i = 0; i < ScanRegistry.MAX_VIEWS - spare; i++) {
                    parts.add(new ScanRegistry.Part(id(1_000 + i), ALL));
                }
                confirmedRound(registry, store, id(1));
                registry.split(id(1), parts);
                var alone = new ArrayList<ByteString>();
                for (int i = 0; i < 6; i++) {
                    alone.add(view(registry, store, 2 + i));
                }
                for (int i = 0; i < 4; i++) {
                    now.addAndGet(Duration.ofSeconds(10).toNanos());
                    parts.forEach(part -> registry.sign(part.id()));
                    alone.forEach(registry::sign);
                }
                if (spare == 0) {
                    assertFalse(registry.hasRoom());
                    assertThrows(ScanRegistry.CapacityExhausted.class,
                            () -> registry.reserveRound(id(2), ROUND, TERM, store.generation()));
                } else {
                    assertTrue(registry.hasRoom());
                    registry.reserveRound(id(2), ROUND, TERM, store.generation());
                    assertEquals(ScanRegistry.End.SNAPSHOT_LIMIT, registry.ended(alone.removeLast()).orElseThrow());
                }
                alone.forEach(id -> assertTrue(registry.captured(id).isPresent()));
                parts.forEach(part -> assertTrue(registry.captured(part.id()).isPresent()));
            }
        }
    }

    private static final class LongScan {
        int from;
        int to;
        long done;
        /** One view for each group, or null while it waits for its start. */
        List<ByteString> views;
    }

    /**
     * The maintainer's condition: more long scans than places must not end each other in turn so that none finishes.
     * 200 clients read 4 to 8 minutes long from one to three groups, sign every 10 seconds, and start again at once when
     * they lose a view. Each scan has a snapshot of its own, which is the worst case.
     */
    @Test
    void moreLongScansThanPlacesStillFinish() throws Exception {
        for (int seed = 0; seed < 3; seed++) {
            var random = new java.util.Random(seed);
            var stores = new ArrayList<RocksPointStore>();
            try {
                var registries = new ArrayList<ScanRegistry>();
                long[] index = {2, 2, 2};
                for (int g = 0; g < 3; g++) {
                    stores.add(bootstrapped("points-" + seed + "-" + g));
                    registries.add(new ScanRegistry(now::get, ScanRegistry.MAX_PINS, ScanRegistry.LEASE));
                }
                var clients = new ArrayList<LongScan>();
                for (int i = 0; i < 200; i++) {
                    clients.add(new LongScan());
                }
                var finished = new int[8];
                var finishedByGroups = new int[4];
                int displaced = 0;
                int sinceStart = 0;
                for (int second = 0; second < 8 * 600; second++) {
                    now.addAndGet(Duration.ofSeconds(1).toNanos());
                    boolean started = false;
                    java.util.Collections.shuffle(clients, random);
                    for (var client : clients) {
                        if (client.views == null) {
                            client.from = random.nextInt(3);
                            client.to = client.from + 1 + random.nextInt(3 - client.from);
                            if (registries.subList(client.from, client.to).stream().allMatch(ScanRegistry::hasRoom)) {
                                client.views = new ArrayList<>();
                                for (int g = client.from; g < client.to; g++) {
                                    client.views.add(view(registries.get(g), stores.get(g), index[g]++));
                                }
                                client.done = now.get() + Duration.ofSeconds(240 + random.nextInt(240)).toNanos();
                                started = true;
                            }
                        } else if (second % 10 == 0 || now.get() >= client.done) {
                            boolean lost = false;
                            for (int i = 0; i < client.views.size(); i++) {
                                lost |= registries.get(client.from + i).sign(client.views.get(i)).isEmpty();
                            }
                            if (lost || now.get() >= client.done) {
                                for (int i = 0; i < client.views.size(); i++) {
                                    registries.get(client.from + i).release(client.views.get(i));
                                }
                                client.views = null;
                                if (lost) {
                                    displaced++;
                                } else {
                                    finished[second / 600]++;
                                    finishedByGroups[client.to - client.from]++;
                                }
                            }
                        }
                    }
                    sinceStart = started ? 0 : sinceStart + 1;
                    assertTrue(sinceStart <= 41, "a place is free again after 30 seconds, and a sign later");
                }
                System.out.println("LONG SCANS seed=" + seed + " finished in each 10 minutes="
                        + java.util.Arrays.toString(finished) + " with one, two and three groups="
                        + java.util.Arrays.toString(java.util.Arrays.copyOfRange(finishedByGroups, 1, 4)) + " displaced="
                        + displaced);
                for (int groups = 1; groups <= 3; groups++) {
                    assertTrue(finishedByGroups[groups] > 0, "scans of " + groups + " groups finish too");
                }
                assertTrue(displaced > 200, "there are more scans than places: " + displaced);
                for (int part : finished) {
                    // The older half of the places of one group, for at most eight minutes each.
                    assertTrue(part >= 20, "scans finish all the time: " + java.util.Arrays.toString(finished));
                }
            } finally {
                for (var store : stores) {
                    store.close();
                }
            }
        }
    }

    @Test
    void aGroupMakesNoMoreViewsThanItsLimit() throws Exception {
        try (var store = bootstrapped("points")) {
            var registry = new ScanRegistry(now::get, 8, ScanRegistry.LEASE, ScanRegistry.TERMINAL_HOLD,
                    new AnswerHold(now::get, new HeldBytes(1_000), ignored -> {}));
            var many = new ArrayList<ScanRegistry.Part>();
            for (int i = 0; i < ScanRegistry.MAX_VIEWS - 1; i++) {
                many.add(new ScanRegistry.Part(id(1_000 + i), ALL));
            }
            confirmedRound(registry, store, id(1));
            assertEquals(many.size(), registry.split(id(1), many).size());
            assertTrue(registry.hasRoom());
            confirmedRound(registry, store, id(2));
            var views = registry.split(id(2), List.of(new ScanRegistry.Part(id(3), ALL), new ScanRegistry.Part(id(4), ALL),
                    new ScanRegistry.Part(id(5), ALL)));
            assertEquals(id(3), views.getFirst().scanId(), "the first one fits");
            assertEquals(java.util.Arrays.asList(null, null), views.subList(1, 3));
            assertEquals(ScanRegistry.MAX_VIEWS, registry.size());
            assertFalse(registry.hasRoom());
            assertThrows(ScanRegistry.CapacityExhausted.class,
                    () -> registry.reserveRound(id(6), ROUND, TERM, store.generation()));
            assertEquals(2, store.liveSnapshots());
            // Views whose last page was read give way, the one that ends first before the others.
            registry.finish(id(1_001));
            now.addAndGet(1);
            registry.finish(id(1_002));
            registry.finish(id(1_003));
            assertTrue(registry.hasRoom());
            confirmedRound(registry, store, id(6));
            assertEquals(id(7), registry.split(id(6), List.of(new ScanRegistry.Part(id(7), ALL))).getFirst().scanId());
            assertTrue(registry.captured(id(1_001)).isEmpty());
            assertTrue(registry.captured(id(1_002)).isPresent());
            assertEquals(ScanRegistry.MAX_VIEWS, registry.size());
            assertEquals(3, store.liveSnapshots());
            registry.release(id(3));
            registry.release(id(7));
            assertEquals(1, store.liveSnapshots());
            registry.releaseAll();
            assertEquals(0, store.liveSnapshots());
        }
    }

    /** ADR 0013 decision 4: without the second marker nobody knows that the node still led. */
    @Test
    void aRoundWhoseConfirmationFailedHasNoViews() throws Exception {
        try (var store = bootstrapped("points")) {
            var registry = new ScanRegistry(now::get, 8, ScanRegistry.LEASE, ScanRegistry.TERMINAL_HOLD,
                    new AnswerHold(now::get, new HeldBytes(1_000), ignored -> {}));
            registry.reserveRound(id(1), ROUND, TERM, store.generation());
            assertTrue(registry.capture(id(1), TERM, 8, true, store.generation(), store.pins()));
            registry.releaseRound(id(1)).orElseThrow().confirmed().completeExceptionally(new java.io.IOException("lost"));
            assertThrows(RatisPointNode.ScanRestartRequired.class,
                    () -> registry.split(id(1), List.of(new ScanRegistry.Part(id(2), ALL))));
        }
    }

    private void confirmedRound(ScanRegistry registry, RocksPointStore store, ByteString attempt) throws Exception {
        registry.reserveRound(attempt, ROUND, TERM, store.generation());
        assertTrue(registry.capture(attempt, TERM, 8, true, store.generation(), store.pins()));
        var release = registry.releaseRound(attempt).orElseThrow();
        assertThrows(RatisPointNode.ScanRestartRequired.class,
                () -> registry.split(attempt, List.of(new ScanRegistry.Part(id(99), ALL))), "not before the proof");
        release.confirmed().complete(release.view());
        // The pause after the hold.
        now.addAndGet(1_000_000_000L);
    }

    @Test
    void aRoundWithoutASnapshotOrOnAFormerLeaderHoldsNothing() throws Exception {
        try (var store = bootstrapped("points")) {
            var hold = new AnswerHold(now::get, new HeldBytes(1_000), ignored -> {});
            var registry = new ScanRegistry(now::get, 4, ScanRegistry.LEASE, ScanRegistry.TERMINAL_HOLD, hold);
            registry.reserveRound(id(1), ROUND, TERM, store.generation());
            assertFalse(registry.capture(id(1), TERM, 7, true, store.generation(),
                    new PinnedSnapshots(null, null, source(() -> null))));
            assertFalse(hold.holds());
            registry.reserveRound(id(2), ROUND, TERM, store.generation());
            assertFalse(registry.capture(id(2), TERM, 8, false, store.generation(), store.pins()));
            registry.reserveRound(id(3), ROUND, TERM, store.generation());
            assertFalse(registry.capture(id(3), TERM + 1, 9, true, store.generation(), store.pins()));
            assertFalse(hold.holds());
            assertEquals(0, registry.size());
            assertThrows(IllegalArgumentException.class, () -> registry.reserveRound(
                    ByteString.copyFromUtf8("short"), ROUND, TERM, store.generation()));
        }
    }

    private static final RoundOrder ROUND = new RoundOrder(1, "n1", "n1", 1);

    private static void assertNothingPinnedFor(ScanRegistry registry, ByteString attempt) {
        assertTrue(registry.captured(attempt).isEmpty());
    }

    private static void assertNothingPinned(RocksPointStore store, ScanRegistry registry, ByteString scanId,
            String path) throws IOException {
        assertEquals(0, store.liveSnapshots(), "no snapshot " + path);
        assertTrue(registry.captured(scanId).isEmpty(), "no view " + path);
    }

    private RocksPointStore bootstrapped(String name) throws IOException {
        var store = RocksPointStore.create(directory.resolve(name), INCARNATION);
        store.advance(1, 0);
        store.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, 100));
        return store;
    }

    private ScanRegistry registry(int pins) {
        return new ScanRegistry(now::get, pins, ScanRegistry.LEASE);
    }

    private static RocksPointStore.AfterMarker capture(ScanRegistry registry, RocksPointStore store, boolean leader) {
        return (term, marker) -> registry.capture(marker.scanId(), term, 0, leader, store.generation(), store.pins());
    }

    private static void put(RocksPointStore store, long index, String key, String value) throws IOException {
        var mutationId = ByteString.copyFrom(java.nio.ByteBuffer.allocate(16).putLong(100L << 16 | 0x7000L)
                .putLong(Long.MIN_VALUE | index).array());
        assertEquals(PointResult.Ack.OK, store.apply(TERM, index, new PointCommand.Put(ByteString.copyFromUtf8(key),
                ByteString.copyFromUtf8(value), INCARNATION, mutationId, 100)));
    }

    private static List<String> rows(ScanRegistry registry, ByteString scanId) throws IOException {
        var rows = new ArrayList<String>();
        try (var borrow = registry.borrow(scanId)) {
            var iterator = borrow.values();
            for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                rows.add(new String(iterator.key()) + "=" + new String(iterator.value()));
            }
            try {
                iterator.status();
            } catch (org.rocksdb.RocksDBException e) {
                throw new IOException(e);
            }
        }
        return rows;
    }

    private static ByteString id(int value) {
        return ByteString.copyFrom(java.nio.ByteBuffer.allocate(16).putInt(12, value).array());
    }

    private static PinnedSnapshots.Source source(java.util.function.Supplier<Snapshot> take) {
        return new PinnedSnapshots.Source() {
            @Override
            public Snapshot take() {
                return take.get();
            }

            @Override
            public void release(Snapshot snapshot) {
                throw new AssertionError("nothing was taken");
            }
        };
    }

    private static TransactionContext transaction(RatisPointStateMachine machine, long term, long index,
            PointCommand command, RaftPeerRole role) {
        var data = org.apache.ratis.thirdparty.com.google.protobuf.ByteString.copyFrom(
                PointCommandCodec.encode(command).asReadOnlyByteBuffer());
        var entry = LogEntryProto.newBuilder().setTerm(term).setIndex(index)
                .setStateMachineLogEntry(StateMachineLogEntryProto.newBuilder().setLogData(data)).build();
        return TransactionContext.newBuilder().setStateMachine(machine).setServerRole(role).setLogEntry(entry).build();
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition, String description) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < until) {
            if (condition.test()) {
                return;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("Timed out waiting: " + description);
    }
}
