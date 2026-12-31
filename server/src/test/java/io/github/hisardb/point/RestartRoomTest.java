package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.protocol.RaftGroupId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Which voters of a node may start with the free space there is (ADR 0006, amendment of M2-04). */
@Timeout(60)
class RestartRoomTest {
    private static final long MIB = 1L << 20;
    private static final long F = RocksPointStore.fixedGenerationBytes();
    private static final long WAL = RocksPointStore.walBytes(StoreMemory.DEFAULTS);
    private static final long BASE = 1L << 30;
    private static final RaftGroupId A = group(1);
    private static final RaftGroupId B = group(2);
    private static final RaftGroupId C = group(3);

    private final AtomicLong free = new AtomicLong();
    private final AtomicLong images = new AtomicLong();
    private final AtomicLong clock = new AtomicLong();
    private final RestartRoom room = room(3);

    private static RaftGroupId group(long number) {
        return RaftGroupId.valueOf(new UUID(0, number));
    }

    private RestartRoom room(int voters) {
        return new RestartRoom(voters, StoreMemory.DEFAULTS, images::get, clock::get);
    }

    private RestartRoom.Admission admit(RaftGroupId voter, long log) throws IOException {
        return room.admit(voter, log, Long.MAX_VALUE, BASE, free::get, false, () -> false);
    }

    private CompletableFuture<RestartRoom.Admission> waiting(RaftGroupId voter, long log) {
        var admitted = new CompletableFuture<RestartRoom.Admission>();
        Thread.ofPlatform().daemon().start(() -> {
            try {
                admitted.complete(room.admit(voter, log, Long.MAX_VALUE, BASE, free::get, true, () -> false));
            } catch (Throwable failed) {
                admitted.completeExceptionally(failed);
            }
        });
        return admitted;
    }

    /** ADR 0016: a voter that must not start was announced with the others. */
    @Test
    void nobodyLeavesRoomForAVoterThatStaysDown() throws Exception {
        long log = 100 * MIB;
        room.announce(A, log);
        room.announce(B, log);
        free.set(room.need(log));
        var second = waiting(B, log);
        stillWaits(second);
        room.staysDown(A);
        second.get(10, TimeUnit.SECONDS);
    }

    private static void stillWaits(CompletableFuture<?> start) throws InterruptedException {
        Thread.sleep(300);
        assertFalse(start.isDone());
    }

    /** A single voter has only the configured reserve, which may be smaller than when its log was written. */
    @Test
    void aStartKnowsThatItNeedsMoreThanAReserveThatWasMadeSmaller() throws IOException {
        var alone = room(1);
        assertEquals(BASE, alone.reserve(BASE));
        assertEquals(BASE, alone.toStart(BASE, 0));
        long need = alone.toStart(BASE, 2 * BASE);
        assertEquals(alone.need(2 * BASE), need);
        assertTrue(need > 2 * BASE);
    }

    @Test
    void theReserveFollowsTheLogsOfAllVoters() {
        assertEquals(BASE, room.reserve(BASE), "the stores of three voters need less");
        room.holdLog(A, 200 * MIB);
        room.announce(B, 200 * MIB);
        assertEquals(1000 * MIB + 3 * F, room.reserve(BASE), "the third one counts although nothing is known of it");
        assertEquals(BASE, room.leastReserve(BASE));
        room.holdLog(A, 0);
        assertEquals(BASE, room.reserve(BASE));
        assertEquals(12 * F, room(12).reserve(BASE));
        var alone = room(1);
        alone.holdLog(A, 400 * MIB);
        assertEquals(BASE, alone.reserve(BASE), "a voter alone keeps its reserve");
    }

    /** The condition of the maintainer: what counts is the room of the voter that starts, not the reserve of the node. */
    @Test
    void aVoterStartsBelowTheReserveOfTheNodeIfItHasTheRoom() throws Exception {
        room.announce(A, 200 * MIB);
        room.announce(B, 200 * MIB);
        room.announce(C, 200 * MIB);
        free.set(500 * MIB + F - 1);
        assertThrows(RestartRoom.NoRoom.class, () -> admit(A, 200 * MIB));
        free.set(500 * MIB + F);
        assertEquals(new RestartRoom.Admission(500 * MIB + F, true), admit(A, 200 * MIB));
        free.set(4L << 30);
        assertEquals(new RestartRoom.Admission(4L << 30, false), admit(B, 200 * MIB));
    }

    @Test
    void twoVotersNeverCountOnTheSameSpace() throws Exception {
        free.set(2 * (250 * MIB + F) - 1);
        admit(A, 100 * MIB);
        var refused = assertThrows(RestartRoom.NoRoom.class, () -> admit(B, 100 * MIB));
        assertTrue(refused.getMessage().contains("Storage space below the restart reserve"), refused::getMessage);
        // Half of the log is applied. It took all that it may take for that.
        room.running(A, 50 * MIB);
        free.addAndGet(-125 * MIB);
        assertThrows(RestartRoom.NoRoom.class, () -> admit(B, 135 * MIB));
        admit(B, 100 * MIB);
        room.ended(B);
        images.set(200 * MIB);
        assertThrows(RestartRoom.NoRoom.class, () -> admit(B, 100 * MIB), "an arriving image has a part of it");
    }

    @Test
    void theNextVoterWaitsUntilTheFirstHasReplayed() throws Exception {
        free.set(250 * MIB + F + WAL);
        admit(A, 100 * MIB);
        var next = waiting(B, 100 * MIB);
        stillWaits(next);
        room.running(A, 0);
        assertTrue(next.get(10, TimeUnit.SECONDS).belowReserve());
    }

    /** On every node the same voters go first, so that their ranges have a majority. */
    @Test
    void theOrderOfTheRangesDecidesWhoGoesFirst() throws Exception {
        room.announce(A, 100 * MIB);
        room.announce(B, 100 * MIB);
        free.set(250 * MIB + F);
        assertThrows(RestartRoom.NoRoom.class, () -> admit(B, 100 * MIB), "the first one was announced");
        admit(A, 100 * MIB);
        room.ended(A);
        admit(B, 100 * MIB);
        room.ended(B);

        room.announce(A, 1000 * MIB);
        admit(B, 100 * MIB);
        room.ended(B);
        room.announce(A, 100 * MIB);
        clock.addAndGet(RestartRoom.ANNOUNCED.toNanos());
        admit(B, 100 * MIB);
    }

    @Test
    void aWaitEndsWhenNobodyCanGiveRoom() throws Exception {
        assertThrows(RestartRoom.NoRoom.class, () -> room.admit(A, 0, Long.MAX_VALUE, BASE, () -> F - 1, true,
                () -> false), "no other voter runs");
        free.set(F);
        admit(A, 0);
        var next = waiting(B, 0);
        stillWaits(next);
        clock.addAndGet(RestartRoom.QUIET.toNanos() - 1);
        room.running(A, 0);
        stillWaits(next);
        clock.addAndGet(RestartRoom.QUIET.toNanos() - 1);
        stillWaits(next);
        clock.addAndGet(1);
        var failed = assertThrows(ExecutionException.class, () -> next.get(10, TimeUnit.SECONDS));
        assertTrue(failed.getCause() instanceof RestartRoom.NoRoom, failed::toString);

        var closed = new AtomicBoolean();
        var given = new CompletableFuture<Throwable>();
        Thread.ofPlatform().daemon().start(() -> given.complete(assertThrows(IOException.class,
                () -> room.admit(B, 0, Long.MAX_VALUE, BASE, free::get, true, closed::get))));
        stillWaits(given);
        closed.set(true);
        assertTrue(given.get(10, TimeUnit.SECONDS) instanceof RatisPointNode.UnavailableException);
        room.ended(A);
        room.admit(B, 0, Long.MAX_VALUE, BASE, free::get, true, () -> true);
    }

    @Test
    void votersThatAreCreatedTogetherNeedTheReserveOnce() {
        assertEquals(12 * F + BASE, room(12).toCreate(A, BASE, BASE));
        assertEquals(2 * BASE, room.toCreate(A, BASE, BASE));
        assertEquals(2 * BASE - F, room.toCreate(B, BASE, BASE), "the first one may have taken its part");
        assertEquals(2 * BASE - F, room.toCreate(B, BASE, BASE), "asking again changes nothing");
        assertEquals(8, room(1).toCreate(A, 3, 5));
    }

    /** An image may go below the reserve only if the node is there already, and it must be able to start again after it. */
    @Test
    void anImageLeavesTheReserveOrTheRoomToStartAgain() throws Exception {
        free.set(4L << 30);
        admit(A, 200 * MIB);
        admit(B, 100 * MIB);
        room.running(A, 0);
        assertEquals(750 * MIB + 3 * F, room.leftByImage(B, Long.MAX_VALUE, BASE).applyAsLong(750 * MIB + 3 * F));
        assertEquals(500 * MIB + F + WAL, room.leftByImage(B, Long.MAX_VALUE, BASE).applyAsLong(900 * MIB),
                "the largest restart, and what the other one may still take");
        assertEquals(400 * MIB + WAL, room.leftByImage(B, 400 * MIB, BASE).applyAsLong(900 * MIB));
    }

    /** A store that never compacted would grow for ever on a node just below its reserve. */
    @Test
    void aStoreCompactsAgainIfTheNodeCouldStartAgainAfterIt() throws Exception {
        free.set(4L << 30);
        admit(A, 200 * MIB);
        admit(B, 100 * MIB);
        room.running(A, 0);
        room.running(B, 0);
        long left = 500 * MIB + F + 2 * WAL;
        assertFalse(room.mayCompact(A, 50 * MIB, Long.MAX_VALUE, BASE, () -> left + 50 * MIB - 1));
        assertTrue(room.mayCompact(A, 50 * MIB, Long.MAX_VALUE, BASE, () -> left + 50 * MIB));
        assertFalse(room.mayCompact(B, 50 * MIB, Long.MAX_VALUE, BASE, () -> left + 100 * MIB - 1),
                "the first one may not have written its tables yet");
        assertTrue(room.mayCompact(B, 50 * MIB, Long.MAX_VALUE, BASE, () -> left + 100 * MIB));
        clock.addAndGet(RestartRoom.COMPACTS.toNanos());
        room.running(A, 0);
        assertTrue(room.mayCompact(B, 50 * MIB, Long.MAX_VALUE, BASE, () -> left + 50 * MIB));

        room.running(B, 0);
        assertTrue(room.mayCompact(B, MIB, Long.MAX_VALUE, 10 * MIB, () -> 11 * MIB), "no more than the reserve stays");
        room.ended(B);
        assertFalse(room.mayCompact(B, 0, Long.MAX_VALUE, BASE, () -> 1L << 40));
    }

    /** The reserve does not contain the first compactions, so each one that was allowed comes on top of it. */
    @Test
    void compactionsThatWereAllowedAreNotFreeAboveTheReserveEither() throws Exception {
        free.set(4L << 30);
        admit(A, 200 * MIB);
        admit(B, 100 * MIB);
        room.running(A, 0);
        room.running(B, 0);
        long reserve = 300 * MIB;
        assertTrue(room.mayCompact(A, 50 * MIB, Long.MAX_VALUE, reserve, () -> reserve + 50 * MIB));
        assertFalse(room.mayCompact(B, 50 * MIB, Long.MAX_VALUE, reserve, () -> reserve + 100 * MIB - 1));
        assertTrue(room.mayCompact(B, 50 * MIB, Long.MAX_VALUE, reserve, () -> reserve + 100 * MIB));

        var image = room.leftByImage(B, Long.MAX_VALUE, BASE);
        assertEquals(500 * MIB + F + WAL + 100 * MIB, image.applyAsLong(900 * MIB), "its own compaction counts too");
        long node = room.reserve(BASE);
        assertEquals(node + 100 * MIB, image.applyAsLong(node));
        assertEquals(node + 100 * MIB, room.leftByCopy(BASE));
        room.ended(A);
        assertEquals(node + 50 * MIB, room.leftByCopy(BASE));
    }

    /** A volume that answers more slowly than the claims fall must not keep a voter from closing. */
    @Test
    void aSlowVolumeDoesNotKeepAVoterFromClosing() throws Exception {
        free.set(4L << 30);
        admit(A, 200 * MIB);
        var left = new java.util.concurrent.atomic.AtomicLong(200 * MIB);
        assertThrows(RatisPointNode.UnavailableException.class, () -> room.admit(B, 0, Long.MAX_VALUE, BASE, () -> {
            room.running(A, left.addAndGet(-1));
            return 4L << 30;
        }, true, () -> true));
    }

    @Test
    void aVoterThatRunsKnowsWhetherItCouldStartAgain() throws Exception {
        free.set(4L << 30);
        admit(A, 100 * MIB);
        admit(B, 100 * MIB);
        room.running(A, 0);
        room.running(B, 0);
        long needed = 250 * MIB + F + WAL + 7;
        assertTrue(room.couldStartAgain(A, Long.MAX_VALUE, 7, () -> needed));
        assertFalse(room.couldStartAgain(A, Long.MAX_VALUE, 7, () -> needed - 1));
    }

    /** M2-11: a voter that starts gets the space of the log that the others keep for followers. */
    @Test
    void aStartGetsTheSpaceOfTheKeptLog() throws Exception {
        var kept = new KeptLog(1_000, clock::get);
        room.useKeptLog(kept);
        kept.join(B, () -> {
            free.addAndGet(100 * MIB);
            kept.hold(B, 0);
        });
        kept.hold(B, 100 * MIB);
        free.set(150 * MIB + F - 1);
        assertThrows(RestartRoom.NoRoom.class, () -> admit(A, 100 * MIB), "both together are too little");
        assertEquals(100 * MIB, kept.bytes());
        free.set(150 * MIB + F);
        assertEquals(250 * MIB + F, admit(A, 100 * MIB).usableBytes());
        assertEquals(0, kept.bytes());
    }
}
