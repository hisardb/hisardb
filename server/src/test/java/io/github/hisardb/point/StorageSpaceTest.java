package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** ADR 0006 decisions 4, 5 and 7: levels, admission, checkpoint requests, view release and the restart preflight. */
class StorageSpaceTest {
    private static final long R = 1_000;
    private static final long H = 500;
    private static final ByteString KEY = ByteString.copyFromUtf8("k");
    private static final ByteString ID = PointFaultCluster.newIncarnation();
    private static final ByteString MUTATION = PointFaultCluster.uuidV7(PointFaultCluster.NOW, 1);
    private static final PointCommand PUT = new PointCommand.Put(KEY, KEY, ID, MUTATION, PointFaultCluster.NOW);
    private static final PointCommand DELETE = new PointCommand.Delete(KEY, ID, MUTATION, PointFaultCluster.NOW);
    private static final PointCommand GET = new PointCommand.Get(KEY);
    private static final PointCommand MARKER = new PointCommand.ScanMarker(ID);
    private static final PointCommand END = new PointCommand.Succeed(new Succession(new java.util.UUID(1, 1),
            new java.util.UUID(1, 1), new java.util.UUID(2, 2), 2, List.of(voter("a"), voter("b"), voter("c")), "a"));

    private final AtomicLong usable = new AtomicLong();
    private final AtomicLong now = new AtomicLong();
    private final AtomicInteger checkpoints = new AtomicInteger();
    private final AtomicInteger releases = new AtomicInteger();
    private final AtomicInteger extendedReleases = new AtomicInteger();
    private final AtomicInteger cancels = new AtomicInteger();

    private StorageSpace space(boolean admission) {
        var space = new StorageSpace(usable::get, R, H, admission, Duration.ofSeconds(30), now::get);
        space.useActions(new StorageSpace.Actions() {
            @Override
            public void requestCheckpoint() {
                checkpoints.incrementAndGet();
            }

            @Override
            public void releaseViews() {
                releases.incrementAndGet();
            }

            @Override
            public void releaseExtendedViews() {
                extendedReleases.incrementAndGet();
            }

            @Override
            public void cancelCompaction() {
                cancels.incrementAndGet();
            }
        });
        return space;
    }

    /** ADR 0012 decision 4: a restart of the process needs the reserve of every voter that has not started yet. */
    @Test
    void aRestartNeedsTheReserveOfTheVotersThatStartAfterIt() {
        var limits = ProcessLimits.shared(3, new org.apache.ratis.conf.RaftProperties());
        var groups = java.util.stream.Stream.generate(org.apache.ratis.protocol.RaftGroupId::randomId).limit(3).toList();
        assertEquals(3 * R, limits.ofAll(R));
        assertEquals(3 * R, limits.toStart(groups.get(0), R));
        assertEquals(2 * R, limits.toStart(groups.get(1), R), "the space of the first was found with the check before");
        assertEquals(2 * R, limits.toStart(groups.get(1), R), "asking again changes nothing");
        assertEquals(R, limits.toStart(groups.get(2), R));
        limits.ended(groups.get(1));
        assertEquals(R, limits.toStart(groups.get(1), R), "a voter that restarts alone needs its own");
        limits.ended(groups.get(0));
        limits.ended(groups.get(1));
        assertEquals(2 * R, limits.toStart(groups.get(1), R), "two that restart need theirs together");
        assertEquals(R, limits.toStart(groups.get(0), R));
        limits.close();

        var space = space(true);
        usable.set(2 * R - 1);
        assertThrows(StorageErrors.CheckFailed.class, () -> space.requireRestartReserve(2 * R));
        usable.set(2 * R);
        assertDoesNotThrow(() -> space.requireRestartReserve(2 * R));
        assertDoesNotThrow(() -> StorageSpace.requireVolume(24, 8, 12, 12, 8, true));
        assertThrows(StorageSpace.VolumeTooSmall.class, () -> StorageSpace.requireVolume(24, 7, 12, 12, 8, true));
    }

    /** ADR 0009 decision F: compaction uses only what lies above the reserve, and stops below it. */
    @Test
    void aCompactionGetsTheRoomAboveTheReserveAndIsCanceledBelowIt() {
        var space = space(true);
        usable.set(R + 5);
        assertEquals(5, space.roomAboveReserve(), "read now, not at the last sample");
        space.sample();
        assertEquals(0, cancels.get(), "Low lets a step run");
        usable.set(R - 1);
        assertEquals(0, space.roomAboveReserve());
        space.sample();
        assertEquals(1, cancels.get());
        space.useProbe(() -> {
            throw new java.io.UncheckedIOException(new java.io.IOException("injected"));
        });
        assertEquals(0, space.roomAboveReserve(), "no room is known");
    }

    @Test
    void theLevelFollowsTheReserveAndHeadroom() {
        var space = space(true);
        assertEquals(StorageSpace.Level.NORMAL, space.levelFor(R + H));
        assertEquals(StorageSpace.Level.LOW, space.levelFor(R + H - 1));
        assertEquals(StorageSpace.Level.LOW, space.levelFor(R));
        assertEquals(StorageSpace.Level.CRITICAL, space.levelFor(R - 1));
        assertEquals(StorageSpace.Level.CRITICAL, space.levelFor(0));
        assertThrows(IllegalArgumentException.class, () -> new StorageSpace(usable::get, -1, 0, true,
                Duration.ofSeconds(1), now::get));
        assertThrows(IllegalArgumentException.class, () -> new StorageSpace(usable::get, Long.MAX_VALUE, 1, true,
                Duration.ofSeconds(1), now::get));
    }

    @Test
    void lowRejectsPutsOnlyAndCriticalRejectsEveryProposal() {
        var space = space(true);
        usable.set(R + H);
        space.sample();
        for (var command : List.of(PUT, DELETE, GET, MARKER)) {
            assertDoesNotThrow(() -> space.requireAdmits(command));
        }
        usable.set(R);
        assertEquals(StorageSpace.Level.LOW, space.sample());
        assertThrows(StorageSpace.SpaceLow.class, () -> space.requireAdmits(PUT));
        for (var command : List.of(DELETE, GET, MARKER)) {
            assertDoesNotThrow(() -> space.requireAdmits(command));
        }
        usable.set(R - 1);
        assertEquals(StorageSpace.Level.CRITICAL, space.sample());
        for (var command : List.of(PUT, DELETE, GET, MARKER)) {
            var rejected = assertThrows(StorageSpace.SpaceLow.class, () -> space.requireAdmits(command));
            assertTrue(rejected.getMessage().contains("critical"), rejected::toString);
        }
        assertDoesNotThrow(() -> space.requireAdmits(END), "the last entry of the group");
        usable.set(R + H);
        assertEquals(StorageSpace.Level.NORMAL, space.sample());
        assertDoesNotThrow(() -> space.requireAdmits(PUT));
    }

    @Test
    void withAdmissionOffNothingIsRejected() {
        var space = space(false);
        usable.set(0);
        assertEquals(StorageSpace.Level.CRITICAL, space.sample());
        for (var command : List.of(PUT, DELETE, GET, MARKER)) {
            assertDoesNotThrow(() -> space.requireAdmits(command));
        }
    }

    @Test
    void lowSpaceAsksForSpacedCheckpointsAndCriticalReleasesViews() {
        var space = space(true);
        usable.set(R + H);
        space.sample();
        assertEquals(0, checkpoints.get());
        usable.set(R);
        space.sample();
        space.sample();
        assertEquals(1, checkpoints.get(), "at most one request per spacing");
        assertEquals(0, releases.get(), "Low keeps the views");
        assertEquals(2, extendedReleases.get(), "but not those that are kept longer");
        now.addAndGet(Duration.ofSeconds(30).toNanos());
        usable.set(R - 1);
        space.sample();
        assertEquals(2, checkpoints.get());
        assertEquals(1, releases.get(), "Critical releases the views");
        space.sample();
        assertEquals(2, releases.get(), "and keeps releasing new ones");
    }

    @Test
    void anUnreadableFilesystemKeepsTheLastLevel() {
        var space = space(true);
        usable.set(R - 1);
        space.sample();
        space.useProbe(() -> {
            throw new java.io.UncheckedIOException(new IOException("gone"));
        });
        assertEquals(StorageSpace.Level.CRITICAL, space.sample());
    }

    @Test
    void theRestartPreflightNeedsTheReserve() throws IOException {
        var space = space(false);
        usable.set(R - 1);
        var refused = assertThrows(IOException.class, space::requireRestartReserve);
        assertTrue(refused.getMessage().contains("Storage space below the restart reserve"), refused::toString);
        usable.set(R);
        space.requireRestartReserve();
    }

    @Test
    void theVolumeMustHoldTheReserveAndHeadroom() throws IOException {
        long needed = 3 + 5;
        assertThrows(StorageSpace.VolumeTooSmall.class,
                () -> StorageSpace.requireVolume(needed - 1, needed - 1, 3, 5, false));
        assertThrows(StorageSpace.VolumeTooSmall.class,
                () -> StorageSpace.requireVolume(needed - 1, needed - 1, 3, 5, true));
        // A new voter needs R + H free; a restart needs only the size, and decision 7 then asks for R.
        assertThrows(StorageSpace.VolumeTooSmall.class, () -> StorageSpace.requireVolume(needed, needed - 1, 3, 5, true));
        StorageSpace.requireVolume(needed, 0, 3, 5, false);
        StorageSpace.requireVolume(needed, needed, 3, 5, true);
    }

    private static Succession.Voter voter(String node) {
        return new Succession.Voter(node, VoterId.draw(), "127.0.0.1:1");
    }
}
