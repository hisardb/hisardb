package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.PutRequest;
import io.github.hisardb.v1.PutResponse;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Scan views on three voters: capture, budget and every release path (ADR 0004 decisions 2, 3 and 8, M1-03b). */
class PointScanViewIT {
    private static final ScanQuery ALL = new ScanQuery(null, null, 1024);
    private static final Pattern SEGMENT = Pattern.compile("log_(?:inprogress_(\\d+)|(\\d+)-\\d+)");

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

    private final AtomicInteger isolated = new AtomicInteger(-1);

    @Test
    @Timeout(120)
    void onlyTheLeaderCapturesAndEveryExitReleasesTheView() throws Exception {
        try (var cluster = start(properties -> {})) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            var follower = cluster.nodes().get((leader + 1) % PointFaultCluster.VOTERS);
            write(cluster, leader, 1, 3);

            var refused = assertThrows(ExecutionException.class, () -> follower.openScan(ALL).get(10, TimeUnit.SECONDS));
            assertInstanceOf(RatisPointNode.UnavailableException.class, refused.getCause());
            assertEquals(0, follower.scans().size(), "a follower reserves nothing");

            var view = node.openScan(ALL).get(10, TimeUnit.SECONDS);
            long committed = node.logProgress().committed();
            for (var voter : cluster.nodes()) {
                awaitApplied(voter, committed);
                assertEquals(voter == node ? 1 : 0, voter.liveSnapshots(), "only the reserving leader pins");
                assertEquals(voter == node ? 1 : 0, voter.scans().size());
            }
            write(cluster, leader, 4, 3);
            assertEquals(3, rows(node, view.scanId()).size(), "the view holds the state at its marker only");
            node.scans().release(view.scanId());
            assertEquals(0, node.liveSnapshots());

            // The budget refuses the 65th scan before anything is submitted.
            var views = new ArrayList<ScanRegistry.Captured>();
            for (int i = 0; i < ScanRegistry.MAX_PINS; i++) {
                views.add(node.openScan(ALL).get(10, TimeUnit.SECONDS));
            }
            assertEquals(ScanRegistry.MAX_PINS, node.liveSnapshots());
            long before = node.logProgress().committed();
            var full = assertThrows(ExecutionException.class, () -> node.openScan(ALL).get(10, TimeUnit.SECONDS));
            assertInstanceOf(ScanRegistry.CapacityExhausted.class, full.getCause());
            Thread.sleep(200);
            // Ratis may commit an entry of its own meanwhile, such as a new leader's first entry: look at each one.
            long after = node.logProgress().committed();
            for (long index = before + 1; index <= after; index++) {
                var command = node.commandAt(index);
                assertFalse(command.isPresent() && command.get() instanceof PointCommand.ScanMarker,
                        "a refused scan submits no marker, index " + index);
            }
            views.forEach(captured -> node.scans().release(captured.scanId()));
            assertEquals(0, node.liveSnapshots());
            assertEquals(0, node.scans().size());

            // A cancelled acquisition gives its reservation back, whenever its marker applies.
            var cancelled = node.openScan(ALL);
            cancelled.cancel(true);
            long marker = node.logProgress().committed() + 1;
            await(() -> node.logProgress().applied() >= marker, "the cancelled scan's marker applies");
            // Well inside the 30-second lease, so the sweeper cannot be what released it.
            await(() -> node.scans().size() == 0, "the cancelled acquisition releases its reservation",
                    Duration.ofSeconds(5));
            assertEquals(0, node.liveSnapshots());
        }
    }

    @Test
    @Timeout(120)
    void closingTheNodeWaitsForAnOpenIteratorOutsideTheMonitor() throws Exception {
        try (var cluster = start(properties -> {})) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            write(cluster, leader, 1, 3);
            var view = node.openScan(ALL).get(10, TimeUnit.SECONDS);
            var borrow = node.scans().borrow(view.scanId());
            var iterator = borrow.values();
            var closing = runAsync(() -> {
                try {
                    node.close();
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            });
            await(() -> waitingIn("RatisPointStateMachine", "close") != null, "the close waits for the iterator");
            Thread.sleep(300);
            assertFalse(closing.isDone(), "the node close waits for the open iterator");
            assertEquals(0, node.scans().size(), "the close released the view");
            // The state-machine monitor is free meanwhile.
            assertEquals(0, supplyAsync(node::reloadsStarted).get(5, TimeUnit.SECONDS));
            iterator.seekToFirst();
            assertTrue(iterator.isValid(), "the database is still open under the iterator");
            assertEquals("key-1", new String(iterator.key()));
            borrow.close();
            closing.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    @Timeout(300)
    void aLeaderChangeEndsTheViewsAndAnInstallSwapWaitsForABorrowerOutsideTheMonitor() throws Exception {
        leaderChangeThenInstall(false);
    }

    @Test
    @Timeout(300)
    void afterAFailedReloadTheCloseWaitsForABorrowerOutsideTheMonitor() throws Exception {
        leaderChangeThenInstall(true);
    }

    private void leaderChangeThenInstall(boolean failReload) throws Exception {
        try (var cluster = start(PointScanViewIT::installing)) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            write(cluster, leader, 1, 5);
            long opened = System.nanoTime();
            var view = node.openScan(ALL).get(10, TimeUnit.SECONDS);
            var oldGeneration = view.generation();
            var borrow = node.scans().borrow(view.scanId());
            var iterator = borrow.values();
            if (failReload) {
                node.onInstallStep(step -> {
                    if (step == FollowerInstall.Step.RELOADING) {
                        throw new IOException("Injected failure before the reopen");
                    }
                });
            }
            try {
                cluster.awaitNoEmptyLog();
                long flushed = node.logProgress().flushed();
                isolated.set(leader);
                int next = cluster.awaitLeaderExcluding(leader);
                int other = 3 - leader - next;
                await(() -> node.scans().size() == 0, "the leadership change releases the view while isolated");
                long released = System.nanoTime() - opened;
                System.out.printf("The isolated leader released its view %d ms after opening it%n", released / 1_000_000);
                assertTrue(released < ScanRegistry.LEASE.toNanos() - Duration.ofSeconds(5).toNanos(),
                        "the leadership change, not the lease, released the view");
                assertEquals(1, node.liveSnapshots(), "the borrowed snapshot stays until it is returned");
                write(cluster, next, 6, 300);
                awaitApplied(cluster.nodes().get(other), cluster.nodes().get(next).logProgress().committed());
                cluster.nodes().get(next).takeCheckpoint(30).orElseThrow();
                cluster.nodes().get(other).takeCheckpoint(30).orElseThrow();
                await(() -> lowestSegmentStart(cluster.voterRoot(next)) > flushed + 1
                        && lowestSegmentStart(cluster.voterRoot(other)) > flushed + 1,
                        "the other voters purge past the old leader");
                isolated.set(-1);
                if (failReload) {
                    // The injected failure makes the reload fail stop, which only fences here.
                    await(() -> node.reloadsStarted() == 1, "the reload starts and fails");
                    var closing = runAsync(() -> {
                        try {
                            node.close();
                        } catch (IOException e) {
                            throw new java.io.UncheckedIOException(e);
                        }
                    });
                    await(() -> waitingIn("RatisPointStateMachine", "close") != null,
                            "the close of the old generation waits for the borrowed iterator");
                    Thread.sleep(300);
                    assertFalse(closing.isDone(), "the close waits for the open iterator");
                    assertEquals(1, supplyAsync(node::reloadsStarted).get(5, TimeUnit.SECONDS),
                            "the state-machine monitor is free while the close waits");
                    iterator.seekToFirst();
                    assertTrue(iterator.isValid(), "the old generation is still open under the iterator");
                    borrow.close();
                    closing.get(30, TimeUnit.SECONDS);
                    return;
                }

                await(() -> waitingIn("RatisPointStateMachine", "reinitialize") != null,
                        "the install swap waits for the borrowed iterator");
                Thread.sleep(300);
                assertEquals(1, supplyAsync(node::reloadsStarted).get(5, TimeUnit.SECONDS),
                        "the state-machine monitor is free while the swap waits");
                assertTrue(waitingIn("RatisPointStateMachine", "reinitialize") != null, "the swap still waits");
                iterator.seekToFirst();
                assertTrue(iterator.isValid(), "the old generation is still open under the iterator");
            } finally {
                borrow.close();
            }
            long target = cluster.nodes().get((leader + 1) % 3).logProgress().committed();
            await(() -> node.logProgress().applied() >= target, "the old leader installs and catches up");
            assertTrue(node.installFailure().isEmpty(), "the install did not fail");
            assertFalse(oldGeneration.equals(node.storeGeneration()), "a new generation serves after the install");
            assertEquals(0, node.liveSnapshots(), "the new generation pins nothing");
        }
    }

    @Test
    @Timeout(180)
    void anAcquisitionThatTimesOutIsCancelledAfterCaptureOrLosesLeadershipReleasesItsView() throws Exception {
        var slowMarkers = new java.util.concurrent.atomic.AtomicBoolean();
        try (var cluster = start(properties -> {}, (term, index, command) -> {
            if (slowMarkers.get() && command instanceof PointCommand.ScanMarker) {
                try {
                    Thread.sleep(7_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        })) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            write(cluster, leader, 1, 3);

            // The marker's apply outlasts the five-second submission timeout.
            slowMarkers.set(true);
            var timedOut = assertThrows(ExecutionException.class, () -> node.openScan(ALL).get(20, TimeUnit.SECONDS));
            assertInstanceOf(java.util.concurrent.TimeoutException.class, timedOut.getCause());
            slowMarkers.set(false);
            assertEquals(0, node.scans().size(), "the timeout released the reservation");
            long committed = node.logProgress().committed();
            awaitApplied(node, committed);
            assertEquals(0, node.liveSnapshots(), "the marker applied later and pinned nothing");

            // Cancelled after the capture, before the view is delivered.
            var reached = new java.util.concurrent.CountDownLatch(1);
            var proceed = new java.util.concurrent.CountDownLatch(1);
            node.beforeScanDelivery(() -> {
                reached.countDown();
                try {
                    proceed.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            var cancelled = node.openScan(ALL);
            assertTrue(reached.await(10, TimeUnit.SECONDS));
            assertEquals(1, node.liveSnapshots(), "the view was captured");
            cancelled.cancel(true);
            proceed.countDown();
            await(() -> node.scans().size() == 0 && node.liveSnapshots() == 0,
                    "the cancellation after capture releases the view", Duration.ofSeconds(5));

            // Leadership is lost after the capture, before the view is delivered.
            var reachedAgain = new java.util.concurrent.CountDownLatch(1);
            var proceedAgain = new java.util.concurrent.CountDownLatch(1);
            node.beforeScanDelivery(() -> {
                reachedAgain.countDown();
                try {
                    proceedAgain.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            var superseded = node.openScan(ALL);
            assertTrue(reachedAgain.await(10, TimeUnit.SECONDS));
            assertEquals(1, node.liveSnapshots());
            cluster.awaitNoEmptyLog();
            isolated.set(leader);
            await(() -> !node.isLeader() && node.scans().size() == 0, "the isolated leader steps down",
                    Duration.ofSeconds(20));
            proceedAgain.countDown();
            var restart = assertThrows(ExecutionException.class, () -> superseded.get(10, TimeUnit.SECONDS));
            assertInstanceOf(RatisPointNode.ScanRestartRequired.class, restart.getCause());
            assertEquals(0, node.liveSnapshots());
            node.beforeScanDelivery(() -> {});
            isolated.set(-1);
        }
    }

    /** The thread whose stack shows {@code PinnedSnapshots.close} called within {@code owner.method}, if any. */
    private static Thread waitingIn(String owner, String method) {
        for (var entry : Thread.getAllStackTraces().entrySet()) {
            var frames = Arrays.asList(entry.getValue());
            boolean draining = frames.stream().anyMatch(f -> f.getClassName().endsWith(".PinnedSnapshots")
                    && f.getMethodName().equals("close"));
            boolean within = frames.stream().anyMatch(f -> f.getClassName().endsWith("." + owner)
                    && f.getMethodName().equals(method));
            if (draining && within && entry.getKey().getState() == Thread.State.WAITING) {
                return entry.getKey();
            }
        }
        return null;
    }

    private PointFaultCluster start(java.util.function.Consumer<RaftProperties> tuning) throws IOException {
        return start(tuning, (t, i, c) -> {});
    }

    private PointFaultCluster start(java.util.function.Consumer<RaftProperties> tuning, RocksPointStore.BeforeWrite hook)
            throws IOException {
        var hooks = List.of(hook, hook, hook);
        return PointFaultCluster.start(directory, hooks, (sender, receiver) -> {
            int blocked = isolated.get();
            if (blocked < 0) {
                return true;
            }
            var id = RaftPeerId.valueOf("point-" + blocked);
            return !sender.equals(id) && !receiver.equals(id);
        }, tuning);
    }

    private static void installing(RaftProperties properties) {
        properties.setBoolean(RatisPointNode.FOLLOWER_INSTALL_KEY, true);
        properties.set(RatisPointNode.FAIL_STOP_KEY, "fence");
        properties.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY, true);
        RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf("16KB"));
        RaftServerConfigKeys.Log.setWriteBufferSize(properties, SizeInBytes.valueOf("8KB"));
        RaftServerConfigKeys.Log.Appender.setBufferByteLimit(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPreallocatedSize(properties, SizeInBytes.valueOf("4KB"));
        RaftServerConfigKeys.Log.setPurgeGap(properties, 1);
        properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, 0);
        RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
    }

    private static List<String> rows(RatisPointNode node, ByteString scanId) throws IOException {
        var rows = new ArrayList<String>();
        try (var borrow = node.scans().borrow(scanId)) {
            var iterator = borrow.values();
            for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                rows.add(new String(iterator.key()));
            }
        }
        return rows;
    }

    private static void write(PointFaultCluster cluster, int leader, int first, int count) throws Exception {
        try (var rpc = cluster.rpc(leader)) {
            for (int i = first; i < first + count; i++) {
                byte[] value = new byte[100];
                Arrays.fill(value, (byte) i);
                var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + i))
                        .setValue(ByteString.copyFrom(value)).setClusterIncarnation(cluster.incarnation())
                        .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, i)).build();
                assertEquals(PutResponse.getDefaultInstance(),
                        rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS).put(request));
            }
        }
    }

    private static void awaitApplied(RatisPointNode node, long index) throws Exception {
        await(() -> node.logProgress().applied() >= index, "a voter applies index " + index);
    }

    private static long lowestSegmentStart(Path voterRoot) throws IOException {
        Path current;
        try (Stream<Path> groups = Files.list(voterRoot.resolve("raft"))) {
            current = groups.filter(Files::isDirectory).findFirst().orElseThrow().resolve("current");
        }
        try (Stream<Path> files = Files.list(current)) {
            return files.map(path -> SEGMENT.matcher(path.getFileName().toString())).filter(Matcher::matches)
                    .mapToLong(m -> Long.parseLong(m.group(1) != null ? m.group(1) : m.group(2))).min().orElseThrow();
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition, String description) throws Exception {
        await(condition, description, Duration.ofSeconds(90));
    }

    private static void await(Condition condition, String description, Duration limit) throws Exception {
        long until = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < until) {
            if (condition.test()) {
                return;
            }
            Thread.sleep(25);
        }
        fail("Timed out waiting: " + description);
    }
}
