package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.DeleteRequest;
import io.github.sefamertkaya.hisardb.v1.PointServiceGrpc;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * ADR 0006 decisions 4 to 7 on a real filesystem (M1-04f). Everything of one voter except its Raft log lives on a
 * 1 GB ext4 device ({@link DiskFaultDevice}), and a ballast file on that device sets its free space. As the leader the
 * voter rejects Puts with {@code STORAGE_SPACE_LOW} once its free space falls below R + H, rejects every request below
 * R while it stays up, and serves again by itself when the ballast goes. A restart below R refuses before it builds a
 * generation. As a follower, which no level rejects for, a device filled to ENOSPC ends in a fail stop; once space
 * returns the voter restarts and equals the others.
 *
 * <p>R and H leave room for RocksDB's WAL preallocation, about 70 MiB per WAL with the default write buffer: a
 * checkpoint asked for below Normal starts a new WAL.
 *
 * <p>Runs only on Linux with passwordless sudo, through {@code .github/workflows/disk-faults.yml}; the default build
 * excludes {@code *DiskFaultIT}.
 */
class PointStorageSpaceDiskFaultIT {
    private static final long MIB = 1L << 20;
    private static final int DEVICE_MEGABYTES = 1024;
    private static final long RESERVE = 128 * MIB;
    private static final long HEADROOM = 256 * MIB;
    private static final int LARGE_VALUE_BYTES = PointCommand.MAX_VALUE_BYTES - 1024;
    private static final ByteString ABSENT = ByteString.copyFromUtf8("absent");

    @TempDir
    Path directory;
    private ByteString incarnation;

    @Test
    @Timeout(900)
    void theLeaderRejectsByItsFreeSpaceAndARestartBelowTheReserveRefuses() throws Throwable {
        var options = PointVoterProcess.Options.NONE
                .with(RatisPointNode.STORAGE_RESERVE_KEY, RESERVE)
                .with(RatisPointNode.STORAGE_HEADROOM_KEY, HEADROOM)
                .with(RatisPointNode.STORAGE_SAMPLE_KEY, 200)
                .with(RatisPointNode.STORAGE_CHECKPOINT_SPACING_KEY, 1000);
        try (var cluster = DiskFaultCluster.start(directory, Set.of(), slot -> PointVoterProcess.Options.NONE)) {
            incarnation = cluster.incarnation;
            int leader = cluster.awaitLeader(-1);
            cluster.write(leader, 30);
            cluster.awaitCaughtUp(-1);
            int victim = (leader + 1) % cluster.size();
            cluster.moveStoreOntoDevice(victim, options, DEVICE_MEGABYTES);
            cluster.lead(victim);
            cluster.write(victim, 10);
            Path root = cluster.voterPath(victim);
            Path ballast = root.resolve("ballast");
            var stub = cluster.voter(victim).stub();
            System.out.println("Usable on the victim's device: " + usable(root));

            // Low: Puts are rejected without effect; reads and deletes are served.
            fillTo(ballast, root, RESERVE + HEADROOM / 2);
            int rejected = putUntilRejected(cluster, stub);
            int lastAcknowledged = rejected - 1;
            assertEquals(DiskFaultCluster.valueBytes(lastAcknowledged), deadline(stub).get(get(lastAcknowledged))
                    .getValue(), "Low serves reads");
            assertNotEquals(DiskFaultCluster.valueBytes(rejected), deadline(stub).get(get(rejected)).getValue(),
                    "the rejected Put had no effect");
            deadline(stub).delete(delete(ABSENT, 1_000_000 + rejected));
            assertSpaceLow(() -> deadline(stub).put(cluster.put(rejected)));
            System.out.println("Low at " + usable(root) + " usable bytes");

            // Critical: every request is rejected, and the voter stays up and leads. Low requested a checkpoint, whose
            // flush preallocates a new store WAL; since ADR 0009 that may happen while this fills, so wait for it first.
            settle(root);
            fillTo(ballast, root, RESERVE / 2);
            awaitRejected(() -> deadline(stub).get(get(lastAcknowledged)));
            assertSpaceLow(() -> deadline(stub).put(cluster.put(rejected)));
            assertSpaceLow(() -> deadline(stub).delete(delete(ABSENT, 1_000_001 + rejected)));
            assertTrue(cluster.voter(victim).isAlive(), "Critical does not stop the voter");
            assertTrue(cluster.voter(victim).sampleProgress().leader(), "the voter still leads");
            System.out.println("Critical at " + usable(root) + " usable bytes");

            // Space returns: the voter serves by itself.
            Files.delete(ballast);
            int value = cluster.nextValue();
            awaitServed(() -> deadline(stub).put(cluster.put(value)));
            cluster.acknowledged(value);

            // A restart below R refuses after retiring the old generation and before it builds a new one.
            cluster.voter(victim).stopGracefully();
            fillTo(ballast, root, RESERVE / 2);
            String console = cluster.refusedRecover(victim, options);
            assertTrue(console.contains("Storage space below the restart reserve"), console);
            assertEquals(List.of(), StoreGenerations.list(root), "the refused restart built no generation");
            assertTrue(WitnessLedger.read(root, cluster.incarnation).isPresent(),
                    "the ledger holds the retired witnesses");
            Files.delete(ballast);
            var follower = cluster.recover(victim, options);

            // A follower's level rejects nothing, so a full device ends in a fail stop at a store write. Large values
            // outgrow the WAL's preallocated space and the memtable, so the store needs new blocks.
            int other = (victim + 1) % cluster.size();
            cluster.lead(other);
            cluster.write(other, 5);
            cluster.awaitCaughtUp(-1);
            fillUp(ballast);
            System.out.println("Full at " + usable(root) + " usable bytes");
            var writer = cluster.voter(other).stub();
            var large = ByteString.copyFrom(new byte[LARGE_VALUE_BYTES]);
            int largeWrites = 0;
            while (follower.isAlive() && largeWrites < 300) {
                assertEquals(PutResponse.getDefaultInstance(), deadline(writer).put(PutRequest.newBuilder()
                        .setKey(largeKey(largeWrites)).setValue(large).setClusterIncarnation(cluster.incarnation)
                        .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, 2_000_000 + largeWrites))
                        .build()));
                largeWrites++;
            }
            var exit = follower.awaitExit(Duration.ofSeconds(60));
            System.out.println("The follower stopped after " + largeWrites + " large writes");
            System.out.println(DiskFaultCluster.stopReport(exit.console()));
            assertEquals(FailStop.EXIT_STATUS, exit.status(), exit.console());
            assertEquals(1, exit.console().lines().filter(line -> line.startsWith("HisarDB fail stop:")).count(),
                    "one fail stop");
            assertTrue(exit.console().contains("No space left on device") || exit.console().contains("NoSpace"),
                    "the failure was the full device:\n" + exit.console());

            // Once space returns, the voter restarts and equals the others.
            Files.delete(ballast);
            int leaderNow = cluster.awaitLeader(victim);
            for (int i = 0; i < largeWrites; i++) {
                deadline(cluster.voter(leaderNow).stub()).delete(delete(largeKey(i), 3_000_000 + i));
            }
            cluster.recoverAndConverge(victim);
        }
    }

    private static ByteString largeKey(int index) {
        return ByteString.copyFromUtf8("large-" + index);
    }

    /** Grows the ballast with synced zeros until the device refuses the next write. */
    private static void fillUp(Path ballast) throws IOException {
        var chunk = ByteBuffer.allocateDirect((int) MIB);
        try (var channel = FileChannel.open(ballast, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.APPEND)) {
            try {
                while (true) {
                    chunk.clear();
                    while (chunk.hasRemaining()) {
                        channel.write(chunk);
                    }
                    if (channel.size() % (16 * MIB) == 0) {
                        channel.force(true);
                    }
                }
            } catch (IOException full) {
                if (!String.valueOf(full.getMessage()).contains("No space left on device")) {
                    throw full;
                }
            }
        }
    }

    /** Puts new values through the leader until one is rejected for space; returns the rejected value. */
    private static int putUntilRejected(DiskFaultCluster cluster, PointServiceGrpc.PointServiceBlockingStub stub)
            throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            int value = cluster.nextValue();
            try {
                assertEquals(PutResponse.getDefaultInstance(), deadline(stub).put(cluster.put(value)));
                cluster.acknowledged(value);
            } catch (StatusRuntimeException rejected) {
                assertSpaceLow(rejected);
                return value;
            }
            TimeUnit.MILLISECONDS.sleep(50);
        }
        return fail("The leader never rejected a Put for space");
    }

    private static void awaitRejected(org.junit.jupiter.api.function.Executable call) throws Throwable {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (true) {
            try {
                call.execute();
            } catch (StatusRuntimeException rejected) {
                assertSpaceLow(rejected);
                return;
            }
            if (System.nanoTime() > deadline) {
                fail("The leader never rejected the request for space");
            }
            TimeUnit.MILLISECONDS.sleep(50);
        }
    }

    private static void awaitServed(org.junit.jupiter.api.function.Executable call) throws Throwable {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (true) {
            try {
                call.execute();
                return;
            } catch (StatusRuntimeException rejected) {
                assertSpaceLow(rejected);
                if (System.nanoTime() > deadline) {
                    throw rejected;
                }
            }
            TimeUnit.MILLISECONDS.sleep(50);
        }
    }

    private static io.github.sefamertkaya.hisardb.v1.GetRequest get(int value) {
        return PointFaultCluster.get(ByteString.copyFromUtf8("key-" + value % 6));
    }

    private DeleteRequest delete(ByteString key, int mutation) {
        return DeleteRequest.newBuilder().setKey(key).setClusterIncarnation(incarnation)
                .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, mutation)).build();
    }

    /** Waits until the usable space stops changing for 1.5 s, at most 30 s: the voter has finished allocating. */
    private static void settle(Path root) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        long last = usable(root);
        int stable = 0;
        while (stable < 3 && System.nanoTime() < until) {
            TimeUnit.MILLISECONDS.sleep(500);
            long now = usable(root);
            stable = now == last ? stable + 1 : 0;
            last = now;
        }
        System.out.println("Settled at " + last + " usable bytes");
    }

    /** Grows the ballast with synced zeros until the device has at most {@code target} usable bytes. */
    private static void fillTo(Path ballast, Path root, long target) throws IOException {
        var chunk = ByteBuffer.allocateDirect((int) MIB);
        try (var channel = FileChannel.open(ballast, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.APPEND)) {
            while (usable(root) > target) {
                long missing = usable(root) - target;
                for (long written = 0; written < missing; written += MIB) {
                    chunk.clear();
                    while (chunk.hasRemaining()) {
                        channel.write(chunk);
                    }
                }
                channel.force(true);
            }
        }
    }

    private static long usable(Path root) throws IOException {
        return Files.getFileStore(root).getUsableSpace();
    }

    private static void assertSpaceLow(org.junit.jupiter.api.function.Executable call) {
        assertSpaceLow(assertThrows(StatusRuntimeException.class, call));
    }

    private static void assertSpaceLow(StatusRuntimeException rejected) {
        assertEquals(Status.Code.RESOURCE_EXHAUSTED, rejected.getStatus().getCode(), rejected::toString);
        assertEquals(PointRpcService.STORAGE_SPACE_LOW, rejected.getTrailers().get(PointRpcService.REJECTION_REASON),
                rejected::toString);
    }

    private static PointServiceGrpc.PointServiceBlockingStub deadline(PointServiceGrpc.PointServiceBlockingStub stub) {
        return stub.withDeadlineAfter(20, TimeUnit.SECONDS);
    }
}
