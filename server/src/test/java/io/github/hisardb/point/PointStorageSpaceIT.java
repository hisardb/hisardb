package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.DeleteRequest;
import io.github.hisardb.v1.GetResponse;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * ADR 0006 decisions 4, 5 and 7 on voters in one JVM. The free space each voter sees comes from a test probe, so the
 * levels can be set without filling a disk; {@code PointStorageSpaceDiskFaultIT} fills a real device on Linux.
 */
class PointStorageSpaceIT {
    private static final ByteString KEY = ByteString.copyFromUtf8("space");
    private static final ByteString A = ByteString.copyFromUtf8("a");
    private static final ByteString B = ByteString.copyFromUtf8("b");
    private static final ByteString C = ByteString.copyFromUtf8("c");
    private static final long R = StorageSpace.DEFAULT_RESERVE_BYTES;
    private static final long H = StorageSpace.DEFAULT_HEADROOM_BYTES;
    private static final long PLENTY = 1L << 50;

    @TempDir
    Path directory;

    @Test
    @Timeout(90)
    void theLeaderRejectsByLevelWithoutEffectAndServesAgainWhenSpaceReturns() throws Exception {
        RocksPointStore.BeforeWrite noGate = (term, index, command) -> {};
        try (var cluster = PointFaultCluster.start(directory, List.of(noGate, noGate, noGate), (s, r) -> true,
                properties -> properties.setLong(RatisPointNode.STORAGE_CHECKPOINT_SPACING_KEY, 200))) {
            int leaderSlot = cluster.awaitLeader();
            var leader = cluster.nodes().get(leaderSlot);
            int followerSlot = (leaderSlot + 1) % cluster.nodes().size();
            var follower = cluster.nodes().get(followerSlot);
            for (var node : cluster.nodes()) {
                node.storage().useProbe(() -> PLENTY);
            }
            try (var rpc = cluster.rpc(leaderSlot)) {
                var stub = rpc.stub();
                assertEquals(PutResponse.getDefaultInstance(), deadline(stub).put(cluster.put(KEY, A, 1)));
                var view = leader.openScan(new ScanQuery(null, null, 16)).get(10, TimeUnit.SECONDS);
                assertEquals(1, leader.scans().size(), "a pinned view before the space runs low");

                // Low: Puts are rejected before anything is proposed; reads and deletes are admitted.
                level(leader, R + H - 1, StorageSpace.Level.LOW);
                // Checked by value: the commit index once advanced on CI between the sample and the rejection.
                assertSpaceLow(() -> deadline(stub).put(cluster.put(KEY, B, 2)));
                assertEquals(A, deadline(stub).get(PointFaultCluster.get(KEY)).getValue(),
                        "the rejected Put had no effect");
                assertEquals(1, leader.scans().size(), "Low keeps the views");
                await(() -> leader.publishedBase().isPresent(), "Low asked the leader for a checkpoint");
                deadline(stub).delete(DeleteRequest.newBuilder().setKey(KEY)
                        .setClusterIncarnation(cluster.incarnation())
                        .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, 3)).build());
                assertEquals(GetResponse.ResultCase.MISSING,
                        deadline(stub).get(PointFaultCluster.get(KEY)).getResultCase());

                // Critical: every request is rejected and the pinned views are released; the node stays up.
                level(leader, R - 1, StorageSpace.Level.CRITICAL);
                assertSpaceLow(() -> deadline(stub).put(cluster.put(KEY, C, 4)));
                assertSpaceLow(() -> deadline(stub).get(PointFaultCluster.get(KEY)));
                assertSpaceLow(() -> deadline(stub).delete(DeleteRequest.newBuilder().setKey(KEY)
                        .setClusterIncarnation(cluster.incarnation())
                        .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, 5)).build()));
                var continuation = assertThrows(java.util.concurrent.ExecutionException.class,
                        () -> leader.confirmScan(view).get(10, TimeUnit.SECONDS));
                assertTrue(continuation.getCause() instanceof RatisPointNode.ScanRestartRequired,
                        continuation::toString);
                assertEquals(0, leader.scans().size(), "Critical released the views");
                assertFalse(leader.isFenced(), "no level fences or fails stop");

                // Space returns: the node serves by itself. The key stays deleted, so the Put rejected at Critical
                // had no effect.
                level(leader, PLENTY, StorageSpace.Level.NORMAL);
                assertEquals(GetResponse.ResultCase.MISSING,
                        deadline(stub).get(PointFaultCluster.get(KEY)).getResultCase());
                assertEquals(PutResponse.getDefaultInstance(), deadline(stub).put(cluster.put(KEY, B, 6)));
                assertEquals(B, deadline(stub).get(PointFaultCluster.get(KEY)).getValue());

                // A follower's level does not reject: it only asks for a checkpoint of its own.
                level(follower, 0, StorageSpace.Level.CRITICAL);
                assertEquals(PutResponse.getDefaultInstance(), deadline(stub).put(cluster.put(KEY, C, 7)));
                await(() -> follower.publishedBase().isPresent(), "the follower checkpointed");
                assertFalse(follower.isFenced());
            }
        }
    }

    @Test
    @Timeout(60)
    void aRestartWithoutTheRoomRefusesAfterRetiringAndStartsOnceItIsThere() throws Exception {
        var local = PointFaultCluster.newPeers().getFirst();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), local);
        var incarnation = PointFaultCluster.newIncarnation();
        Path voter = directory.resolve("voter");
        try (var node = RatisPointNode.start(voter, local.getId(), group, incarnation)) {
            PointFaultCluster.awaitBootstrap(List.of(node), incarnation, -1);
            assertEquals(PointResult.Ack.OK, node.submit(new PointCommand.Put(KEY, A, incarnation,
                    PointFaultCluster.uuidV7(PointFaultCluster.NOW, 1), PointFaultCluster.NOW)).get(10, TimeUnit.SECONDS));
        }
        RocksPointStore.BeforeWrite noGate = (term, index, command) -> {};
        long need = RocksPointStore.fixedGenerationBytes()
                + (long) (ReplayDebt.RESTART_FACTOR * RatisPointNode.logsIn(voter));
        assertTrue(need < R, "the voter is below its reserve and has the room");
        var free = new java.util.concurrent.atomic.AtomicLong(need - 1);
        var volume = directory.toAbsolutePath().normalize();
        StorageSpace.VOLUMES.put(volume, free::get);
        try {
            restartsWithTheRoom(voter, local.getId(), group, incarnation, noGate, free, need);
        } finally {
            StorageSpace.VOLUMES.remove(volume);
        }
    }

    private void restartsWithTheRoom(Path voter, org.apache.ratis.protocol.RaftPeerId id, RaftGroup group,
            ByteString incarnation, RocksPointStore.BeforeWrite noGate, java.util.concurrent.atomic.AtomicLong free,
            long need) throws Exception {
        var refused = assertThrows(IOException.class, () -> RatisPointNode.recover(voter, id, group, incarnation,
                noGate, (s, r) -> true, properties -> {}));
        assertTrue(refused.getMessage().contains("Storage space below the restart reserve"), refused::toString);
        assertEquals(List.of(), StoreGenerations.list(voter), "the refused restart built no generation");
        assertTrue(WitnessLedger.read(voter, incarnation).isPresent(), "the ledger holds the retired witnesses");
        free.set(need);
        try (var node = RatisPointNode.recover(voter, id, group, incarnation)) {
            assertEquals(StorageSpace.Level.CRITICAL, node.storage().sample());
            assertTrue(node.machine().compactionHeld());
            free.set(R + H);
            node.storage().sample();
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (true) {
                try {
                    assertEquals(new PointResult.Found(A),
                            node.submit(new PointCommand.Get(KEY)).get(1, TimeUnit.SECONDS));
                    break;
                } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException pending) {
                    if (System.nanoTime() > deadline) {
                        throw pending;
                    }
                    TimeUnit.MILLISECONDS.sleep(50);
                }
            }
        }
    }

    /**
     * The defaults of M1-03e2 and the start check on the voter's real volume: a volume smaller than {@code R + H}
     * refuses every start, a new voter also needs {@code R + H} free, and a restart needs only what it takes.
     */
    @Test
    @Timeout(60)
    void aVolumeThatCannotHoldTheReserveAndHeadroomRefusesTheStart() throws Exception {
        assertEquals(1L << 30, R, "the default reserve");
        assertEquals(1L << 30, H, "the default headroom");
        var local = PointFaultCluster.newPeers().getFirst();
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), local);
        var incarnation = PointFaultCluster.newIncarnation();
        Path voter = directory.resolve("voter");
        long total = java.nio.file.Files.getFileStore(directory).getTotalSpace();
        RocksPointStore.BeforeWrite noGate = (term, index, command) -> {};

        var tooSmall = assertThrows(StorageSpace.VolumeTooSmall.class, () -> RatisPointNode.start(voter,
                local.getId(), group, incarnation, index -> {}, noGate, (s, r) -> true, sizes(total, 1)));
        assertTrue(tooSmall.getMessage().contains("bytes in all")
                && tooSmall.getMessage().contains(RatisPointNode.STORAGE_RESERVE_KEY)
                && tooSmall.getMessage().contains(RatisPointNode.STORAGE_HEADROOM_KEY), tooSmall::getMessage);
        assertFalse(java.nio.file.Files.exists(voter), "a refused new voter writes nothing");
        // R + H equals the volume, but some of it is always used: a new voter cannot be at Normal.
        var notFree = assertThrows(StorageSpace.VolumeTooSmall.class, () -> RatisPointNode.start(voter,
                local.getId(), group, incarnation, index -> {}, noGate, (s, r) -> true, sizes(0, total)));
        assertTrue(notFree.getMessage().contains("A new voter needs free space"), notFree::getMessage);
        assertFalse(java.nio.file.Files.exists(voter), "a refused new voter writes nothing");

        try (var node = RatisPointNode.start(voter, local.getId(), group, incarnation)) {
            PointFaultCluster.awaitBootstrap(List.of(node), incarnation, -1);
        }
        var restart = assertThrows(StorageSpace.VolumeTooSmall.class, () -> RatisPointNode.recover(voter,
                local.getId(), group, incarnation, noGate, (s, r) -> true, sizes(total, 1)));
        assertTrue(restart.getMessage().contains("bytes in all"), restart::getMessage);
        assertEquals(1, StoreGenerations.list(voter).size(), "the refused restart retired nothing");
        try (var node = RatisPointNode.recover(voter, local.getId(), group, incarnation, noGate, (s, r) -> true,
                sizes(1L << 20, total - (1L << 20)))) {
            await(() -> node.storage().level() == StorageSpace.Level.LOW, "a voter at Low restarted");
        }
    }

    /** ADR 0013, "How long a client may read", rules 4 and 5. */
    @Test
    @Timeout(90)
    void lowSpaceEndsOnlyTheViewsThatTheirClientsKeepAndSaysWhy() throws Exception {
        RocksPointStore.BeforeWrite noGate = (term, index, command) -> {};
        try (var cluster = PointFaultCluster.start(directory, List.of(noGate, noGate, noGate), (s, r) -> true,
                properties -> properties.setLong(RatisPointNode.SCAN_LEASE_KEY, 6_000))) {
            var leader = cluster.nodes().get(cluster.awaitLeader());
            leader.storage().useProbe(() -> PLENTY);
            var kept = leader.openScan(new ScanQuery(null, null, 16)).get(10, TimeUnit.SECONDS).scanId();
            for (int i = 0; i < 14; i++) {
                TimeUnit.MILLISECONDS.sleep(500);
                assertTrue(leader.scans().sign(kept).isPresent());
            }
            var fresh = leader.openScan(new ScanQuery(null, null, 16)).get(10, TimeUnit.SECONDS).scanId();
            level(leader, R + H - 1, StorageSpace.Level.LOW);
            await(() -> leader.scans().sign(kept).isEmpty(), "Low ends what is older than the first lease");
            assertEquals(ScanRegistry.End.LOW_SPACE, leader.scans().ended(kept).orElseThrow());
            assertTrue(leader.scans().sign(fresh).isPresent(), "the first lease is kept");
            level(leader, R - 1, StorageSpace.Level.CRITICAL);
            await(() -> leader.scans().sign(fresh).isEmpty(), "Critical ends every view");
            assertEquals(ScanRegistry.End.LOW_SPACE, leader.scans().ended(fresh).orElseThrow());
            assertEquals(0, leader.liveSnapshots());
        }
    }

    private static java.util.function.Consumer<org.apache.ratis.conf.RaftProperties> sizes(long reserve,
            long headroom) {
        return properties -> {
            properties.setLong(RatisPointNode.STORAGE_RESERVE_KEY, reserve);
            properties.setLong(RatisPointNode.STORAGE_HEADROOM_KEY, headroom);
            // Reserves this small cannot hold the replay debt bound (ADR 0009 decision C4); this test studies the levels.
            properties.setBoolean(RatisPointNode.REPLAY_DEBT_ADMISSION_KEY, false);
        };
    }

    private static void level(RatisPointNode node, long usable, StorageSpace.Level expected) {
        node.storage().useProbe(() -> usable);
        assertEquals(expected, node.storage().sample());
    }

    private static void assertSpaceLow(org.junit.jupiter.api.function.Executable call) {
        var rejected = assertThrows(StatusRuntimeException.class, call);
        assertEquals(Status.Code.RESOURCE_EXHAUSTED, rejected.getStatus().getCode(), rejected::toString);
        assertEquals(PointRpcService.STORAGE_SPACE_LOW, rejected.getTrailers().get(PointRpcService.REJECTION_REASON));
    }

    private static void await(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("Timed out: " + what);
            }
            TimeUnit.MILLISECONDS.sleep(50);
        }
    }

    private static PointServiceGrpc.PointServiceBlockingStub deadline(PointServiceGrpc.PointServiceBlockingStub stub) {
        return stub.withDeadlineAfter(10, TimeUnit.SECONDS);
    }
}
