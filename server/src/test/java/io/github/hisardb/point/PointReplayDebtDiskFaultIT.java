package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.protobuf.ByteString;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.PutResponse;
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

    /**
     * Sizes for one case, each passing the startup check {@code 2.5 × (D_max + G + P + 4096 × h + S) + F ≤ R}, where F
     * is the 144.8 MiB a new store generation may preallocate (two WAL blocks and the MANIFEST). With 1 MiB values, R =
     * 448 MiB and D_max = 88 MiB, just under R / 5, with G = 4, P = 16 and S = 8 MiB give 292.5 + 144.8 = 437.3 MiB. With
     * small values, R = 192 MiB with D_max = 9 MiB and G = P = S = 1 MiB give 32.5 + 144.8 = 177.3 MiB; the lower
     * D_max keeps the Puts below the 65,536 retained retry outcomes of the point API. Each mark lies above two segments
     * plus G.
     */
    private record Sizes(long reserve, long bound, long allowance, long pending, long segment, long writeBuffer) {
        PointVoterProcess.Options options() {
            return PointVoterProcess.Options.NONE
                    .with(RaftServerConfigKeys.Log.SEGMENT_SIZE_MAX_KEY, segment)
                    .with(RaftServerConfigKeys.Log.PREALLOCATED_SIZE_KEY, segment / 4)
                    .with(RaftServerConfigKeys.Log.WRITE_BUFFER_SIZE_KEY, writeBuffer)
                    .with(RaftServerConfigKeys.Log.Appender.BUFFER_BYTE_LIMIT_KEY, writeBuffer / 2)
                    .with(RaftServerConfigKeys.Write.BYTE_LIMIT_KEY, pending)
                    // The larger of the two counts as P.
                    .with(RaftServerConfigKeys.Log.QUEUE_BYTE_LIMIT_KEY, pending)
                    .with(RatisPointNode.STORAGE_RESERVE_KEY, reserve)
                    .with(RatisPointNode.STORAGE_HEADROOM_KEY, 128 * MIB)
                    .with(RatisPointNode.REPLAY_DEBT_ADMISSION_KEY, true)
                    .with(RatisPointNode.REPLAY_DEBT_MAX_KEY, bound())
                    .with(RatisPointNode.REPLAY_DEBT_READ_ALLOWANCE_KEY, allowance);
        }
    }

    private static Sizes sizes(int valueBytes) {
        return valueBytes >= MIB / 2 ? new Sizes(448 * MIB, 88 * MIB, 4 * MIB, 16 * MIB, 8 * MIB, 8 * MIB)
                : new Sizes(192 * MIB, 9 * MIB, MIB, MIB, MIB, MIB);
    }

    @ParameterizedTest(name = "values of {0} bytes")
    @CsvSource({"1047552, 4", "128, 256"})
    @Timeout(1500)
    void aLeaderRestartedOverALogAtTheBoundStaysWithinTheReserve(int valueBytes, int inFlight) throws Throwable {
        int victim = 0;
        var sizes = sizes(valueBytes);
        try (var cluster = DiskFaultCluster.start(directory, Set.of(victim), slot -> sizes.options(),
                DEVICE_MEGABYTES, LONG_LIVED)) {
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
            long bound = sizes.bound() + sizes.allowance() + sizes.pending()
                    + 4096 * ReplayDebt.DEFAULT_ENTRY_OVERHEAD_BYTES + 2 * sizes.segment();
            System.out.printf("Held at the bound: %d Puts of %d bytes admitted, retained log %d bytes (bound %d)%n",
                    admitted, valueBytes, retained, bound);
            assertTrue(retained >= sizes.bound() / 2, "the log grew towards the bound: " + retained);
            assertTrue(retained <= bound, "the log stays within the debt bound: " + retained + " > " + bound);

            cluster.voter(victim).kill();
            long before = usable(root);
            // The restart removes the held stage and retires the old store generation before it checks for R (ADR 0006
            // decision 7). The restarted voter reports the usable bytes it saw at that check and when; R bounds what
            // the restart uses from there until it has replayed the log.
            long minUsable;
            long settledUsable;
            PointVoterProcess.RestartCheck check;
            try (var watch = new UsableWatch(root)) {
                long recovering = System.nanoTime();
                var restarted = cluster.recover(victim, sizes.options());
                long readyMillis = Duration.ofNanos(System.nanoTime() - recovering).toMillis();
                try {
                    // M1-16: the replay runs after the voter is ready, one synced batch per entry, so its length
                    // follows the disk. A voter that keeps applying is waited for; one that stops fails the test.
                    var applied = DiskFaultCluster.awaitAppliedWhileProgressing(restarted, committed,
                            Duration.ofSeconds(30), Duration.ofMinutes(10));
                    long base = restarted.restoredFrom().orElse(-1);
                    long millis = applied.getLast().millis();
                    System.out.printf("REPLAY valueBytes=%d base=%d committed=%d readyAfterMs=%d appliedAfterMs=%d"
                            + " entriesPerSecond=%.0f timeline=%s%n", valueBytes, base, committed, readyMillis, millis,
                            (committed - base) * 1000.0 / Math.max(1, millis), applied);
                } catch (AssertionError stuck) {
                    System.out.println(
                            PointVoterProcess.describeAll("restart-at-bound", cluster.size(), cluster::voter));
                    throw stuck;
                }
                long applied = System.currentTimeMillis();
                check = cluster.voter(victim).restartCheck();
                minUsable = Math.min(check.usableBytes(), watch.minBetween(check.atMillis(), applied));
                // Compaction and the first publication after the replay are left to the headroom H; shown only.
                Thread.sleep(15_000);
                settledUsable = Math.min(minUsable, watch.minBetween(applied, System.currentTimeMillis()));
            }
            long peak = check.usableBytes() - minUsable;
            System.out.printf("RESTART valueBytes=%d retained=%d usableAfterKill=%d usableAtCheck=%d freedBeforeCheck=%d"
                    + " peak=%d ratio=%.2f R=%d afterReplay=%d%n", valueBytes, retained, before, check.usableBytes(),
                    check.usableBytes() - before, peak, (double) peak / retained, sizes.reserve(),
                    check.usableBytes() - settledUsable);
            assertTrue(check.usableBytes() >= before, "the restart freed space before its check");
            assertTrue(peak <= sizes.reserve(), "the restart took " + peak + " bytes, more than R = "
                    + sizes.reserve());
            assertTrue(cluster.voter(victim).isAlive());
        }
    }

    /** Puts through the leader until it rejects one with CHECKPOINT_BACKLOG; returns the Puts it admitted. */
    /**
     * Sends one fill Put. A Put that timed out in consensus has an unknown outcome; it is sent again with the same
     * mutation ID, as a client does, at most five times. With 128-byte values the 256 Puts in flight queue behind apply,
     * which syncs one RocksDB batch per entry and starts slowly on a new device, so a Put may wait longer than the
     * 5 s submission timeout (M1-16 repeat runs). The test is about the restart, not about that latency.
     */
    private static void send(PointServiceGrpc.PointServiceFutureStub stub, PutRequest request, int attempt,
            AtomicLong admitted, AtomicLong retried, AtomicReference<StatusRuntimeException> held,
            AtomicReference<Throwable> failure, Semaphore permits) {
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
                        } else if (thrown instanceof StatusRuntimeException timedOut
                                && timedOut.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED && attempt < 5) {
                            retried.incrementAndGet();
                            send(stub, request, attempt + 1, admitted, retried, held, failure, permits);
                            return;
                        } else {
                            failure.compareAndSet(null, thrown);
                        }
                        permits.release();
                    }
                }, MoreExecutors.directExecutor());
    }

    private static long fillUntilHeld(DiskFaultCluster cluster, int leader, int valueBytes, int inFlight)
            throws Exception {
        var stub = cluster.voter(leader).futureStub();
        var random = new Random(valueBytes);
        var permits = new Semaphore(inFlight);
        var held = new AtomicReference<StatusRuntimeException>();
        var failure = new AtomicReference<Throwable>();
        var admitted = new AtomicLong();
        var retried = new AtomicLong();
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
            send(stub, request, 0, admitted, retried, held, failure, permits);
        }
        permits.acquire(inFlight);
        if (failure.get() != null) {
            throw new AssertionError("A Put failed otherwise than by the debt bound", failure.get());
        }
        if (retried.get() > 0) {
            System.out.println("Fill: " + retried.get() + " Puts timed out in consensus and were sent again");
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
        private final java.util.concurrent.ConcurrentLinkedQueue<long[]> samples =
                new java.util.concurrent.ConcurrentLinkedQueue<>();
        private final Thread thread;
        private volatile boolean running = true;

        UsableWatch(Path root) {
            thread = Thread.ofPlatform().daemon().name("usable-watch").start(() -> {
                while (running) {
                    try {
                        samples.add(new long[] {System.currentTimeMillis(), usable(root)});
                        Thread.sleep(20);
                    } catch (IOException | InterruptedException stopped) {
                        return;
                    }
                }
            });
        }

        /** The lowest usable bytes sampled from {@code fromMillis} to {@code toMillis}, wall clock. */
        long minBetween(long fromMillis, long toMillis) {
            return samples.stream().filter(s -> s[0] >= fromMillis && s[0] <= toMillis).mapToLong(s -> s[1]).min()
                    .orElse(Long.MAX_VALUE);
        }

        @Override
        public void close() throws InterruptedException {
            running = false;
            thread.join();
        }
    }
}
