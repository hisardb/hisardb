package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * ADR 0009 acceptance test 7, the restart at the bound: a leader whose publication is held fills its log to the replay
 * debt bound, is killed, and restarts over that log on a volume of its own. The restart, replay included, must take
 * less than the restart reserve {@code R} that the startup check sized for the bound. Run with 1 MiB values and with
 * small values, where the per-entry overhead and the store's own write amplification differ.
 *
 * <p>Runs only on Linux with passwordless sudo, through {@code .github/workflows/disk-faults.yml}; the default build
 * excludes {@code *DiskFaultIT}.
 */
class PointReplayDebtDiskFaultIT {
    private static final long MIB = 1L << 20;
    private static final int DEVICE_MEGABYTES = 1024;
    // A reserve small enough for the device, with the Ratis limits lowered so that the startup check passes:
    // 2.5 x (48 + 4 + 16 + 4096 x 256 B + 8) MiB = 192.5 MiB <= 256 MiB, and the mark 24 MiB > 2 x 8 + 4 MiB.
    private static final long RESERVE = 256 * MIB;
    private static final long HEADROOM = 256 * MIB;
    private static final long BOUND = RESERVE / 5 / MIB * MIB;
    private static final long ALLOWANCE = 4 * MIB;
    private static final long PENDING = 16 * MIB;
    private static final long SEGMENT = 8 * MIB;
    private static final java.util.List<String> LONG_LIVED =
            java.util.List.of("-D" + PointVoterProcess.WATCHDOG_PROPERTY + "=1500");

    @TempDir
    Path directory;
    private DiskFaultCluster cluster;

    @AfterEach
    void printConsoles() {
        if (cluster == null) {
            return;
        }
        for (int slot = 0; slot < cluster.size(); slot++) {
            System.out.println("Voter " + slot + ": " + cluster.voter(slot).describe());
        }
    }

    private static PointVoterProcess.Options options() {
        return PointVoterProcess.Options.NONE
                .with(RaftServerConfigKeys.Log.SEGMENT_SIZE_MAX_KEY, SEGMENT)
                .with(RaftServerConfigKeys.Log.PREALLOCATED_SIZE_KEY, 4 * MIB)
                .with(RaftServerConfigKeys.Log.WRITE_BUFFER_SIZE_KEY, 8 * MIB)
                .with(RaftServerConfigKeys.Log.Appender.BUFFER_BYTE_LIMIT_KEY, 4 * MIB)
                .with(RaftServerConfigKeys.Write.BYTE_LIMIT_KEY, PENDING)
                .with(RatisPointNode.STORAGE_RESERVE_KEY, RESERVE)
                .with(RatisPointNode.STORAGE_HEADROOM_KEY, HEADROOM)
                .with(RatisPointNode.REPLAY_DEBT_ADMISSION_KEY, true)
                .with(RatisPointNode.REPLAY_DEBT_MAX_KEY, BOUND)
                .with(RatisPointNode.REPLAY_DEBT_READ_ALLOWANCE_KEY, ALLOWANCE);
    }

    @ParameterizedTest(name = "values of {0} bytes")
    @CsvSource({"1047552, 4", "128, 256"})
    @Timeout(1500)
    void aLeaderRestartedOverALogAtTheBoundStaysWithinTheReserve(int valueBytes, int inFlight) throws Throwable {
        int victim = 0;
        try (var cluster = DiskFaultCluster.start(directory, Set.of(victim), slot -> options(), DEVICE_MEGABYTES,
                LONG_LIVED)) {
            this.cluster = cluster;
            cluster.lead(victim);
            Path root = cluster.voterPath(victim);
            // The mark's first publication is held, so nothing publishes and the leader's debt reaches the bound.
            cluster.voter(victim).armPublisherCut(CheckpointPublisher.Cut.MANIFEST_CHECKED);
            long admitted = fillUntilHeld(cluster, victim, valueBytes, inFlight);
            assertEquals("MANIFEST_CHECKED", cluster.voter(victim).awaitCutName(), "the mark started a publication");
            long committed = cluster.voter(victim).sampleProgress().committed();
            cluster.awaitCaughtUp(-1);
            long retained = bytesUnder(logDirectory(root));
            long bound = BOUND + ALLOWANCE + PENDING + 4096 * ReplayDebt.DEFAULT_ENTRY_OVERHEAD_BYTES + 2 * SEGMENT;
            System.out.printf("Held at the bound: %d Puts of %d bytes admitted, retained log %d bytes (bound %d)%n",
                    admitted, valueBytes, retained, bound);
            assertTrue(retained >= BOUND / 2, "the log grew towards the bound: " + retained);
            assertTrue(retained <= bound, "the log stays within the debt bound: " + retained + " > " + bound);

            cluster.voter(victim).kill();
            long before = usable(root);
            long minUsable;
            try (var watch = new UsableWatch(root)) {
                var restarted = cluster.recover(victim, options());
                DiskFaultCluster.awaitApplied(restarted, committed);
                minUsable = watch.min();
            }
            long peak = before - minUsable;
            System.out.printf("RESTART valueBytes=%d retained=%d usableBefore=%d peak=%d ratio=%.2f R=%d%n",
                    valueBytes, retained, before, peak, (double) peak / retained, RESERVE);
            assertTrue(peak <= RESERVE, "the restart took " + peak + " bytes, more than R = " + RESERVE);
            assertTrue(cluster.voter(victim).isAlive());
        }
    }

    /** Puts through the leader until it rejects one with CHECKPOINT_BACKLOG; returns the Puts it admitted. */
    private static long fillUntilHeld(DiskFaultCluster cluster, int leader, int valueBytes, int inFlight)
            throws Exception {
        var stub = cluster.voter(leader).futureStub();
        var random = new Random(valueBytes);
        var permits = new Semaphore(inFlight);
        var held = new AtomicReference<StatusRuntimeException>();
        var failure = new AtomicReference<Throwable>();
        var admitted = new AtomicLong();
        long until = System.nanoTime() + Duration.ofMinutes(15).toNanos();
        for (int i = 0; held.get() == null && failure.get() == null; i++) {
            if (System.nanoTime() > until) {
                fail("The leader never held a Put; admitted " + admitted.get());
            }
            permits.acquire();
            var bytes = new byte[valueBytes];
            random.nextBytes(bytes);
            var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("debt-" + i))
                    .setValue(ByteString.copyFrom(bytes)).setClusterIncarnation(cluster.incarnation)
                    .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, i + 1)).build();
            Futures.addCallback(stub.withDeadlineAfter(60, TimeUnit.SECONDS).put(request),
                    new FutureCallback<PutResponse>() {
                        @Override
                        public void onSuccess(PutResponse response) {
                            admitted.incrementAndGet();
                            permits.release();
                        }

                        @Override
                        public void onFailure(Throwable thrown) {
                            if (thrown instanceof StatusRuntimeException rejected
                                    && rejected.getStatus().getCode() == Status.Code.RESOURCE_EXHAUSTED
                                    && PointRpcService.CHECKPOINT_BACKLOG.equals(
                                            rejected.getTrailers().get(PointRpcService.REJECTION_REASON))) {
                                held.compareAndSet(null, rejected);
                            } else {
                                failure.compareAndSet(null, thrown);
                            }
                            permits.release();
                        }
                    }, MoreExecutors.directExecutor());
        }
        permits.acquire(inFlight);
        if (failure.get() != null) {
            throw new AssertionError("A Put failed otherwise than by the debt bound", failure.get());
        }
        return admitted.get();
    }

    private static long usable(Path root) throws IOException {
        return Files.getFileStore(root).getUsableSpace();
    }

    private static Path logDirectory(Path voterRoot) throws IOException {
        try (Stream<Path> groups = Files.list(voterRoot.resolve("raft"))) {
            return groups.filter(Files::isDirectory).findFirst().orElseThrow().resolve("current");
        }
    }

    private static long bytesUnder(Path root) throws IOException {
        try (Stream<Path> files = Files.walk(root)) {
            return files.filter(Files::isRegularFile).mapToLong(path -> {
                try {
                    return Files.size(path);
                } catch (IOException gone) {
                    return 0;
                }
            }).sum();
        }
    }

    /** The lowest usable space of a volume, sampled every 20 ms until closed. */
    private static final class UsableWatch implements AutoCloseable {
        private final AtomicLong min = new AtomicLong(Long.MAX_VALUE);
        private final Thread thread;
        private volatile boolean running = true;

        UsableWatch(Path root) {
            thread = Thread.ofPlatform().daemon().name("usable-watch").start(() -> {
                while (running) {
                    try {
                        min.accumulateAndGet(usable(root), Math::min);
                        Thread.sleep(20);
                    } catch (IOException | InterruptedException stopped) {
                        return;
                    }
                }
            });
        }

        long min() {
            return min.get();
        }

        @Override
        public void close() throws InterruptedException {
            running = false;
            thread.join();
        }
    }
}
