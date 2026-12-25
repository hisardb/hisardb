package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import com.sun.management.UnixOperatingSystemMXBean;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** M2-00: one voter of a process with several groups restarts alone (ADR 0003 decision 6). */
class PointHostRestartIT {
    /** The group whose voter restarts, and the one that must not notice. */
    private static final int A = 0;
    private static final int B = 1;

    @TempDir
    Path directory;

    /** How an install becomes ambiguous. */
    enum Ambiguity { UNFINISHED_ADOPTION, ANSWER_NOT_CONSUMED, FAILED_RELOAD, FENCED_DURING_THE_RELOAD }

    @ParameterizedTest
    @EnumSource(Ambiguity.class)
    @Timeout(240)
    void anAmbiguousInstallRestartsItsVoterWhileTheOtherGroupServes(Ambiguity ambiguity) throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {
            HostCluster.installing(properties);
            if (ambiguity == Ambiguity.ANSWER_NOT_CONSUMED) {
                properties.setLong(RatisPointNode.INSTALL_RELOAD_DEADLINE_KEY, 500);
            }
        })) {
            cluster.startAll();
            // The hardest place for the other group: its leader runs in the process where the voter restarts.
            int host = cluster.awaitLeader(B, -1);
            var writtenA = new TreeMap<String, String>();
            cluster.fill(A, 1, 5, 10, writtenA);
            cluster.isolate(host, A);
            int leader = cluster.awaitLeader(A, host);
            var old = cluster.node(host, A);
            long own = old.logProgress().flushed();
            cluster.fill(A, 100, 12, 3_500, writtenA);
            cluster.node(leader, A).takeCheckpoint(30).orElseThrow();
            cluster.await(() -> cluster.node(leader, A).logStartIndex() > own + 1, "the leader purges what the voter needs");
            var ambiguous = ambiguity == Ambiguity.FAILED_RELOAD || ambiguity == Ambiguity.FENCED_DURING_THE_RELOAD
                    ? FollowerInstall.Step.RELOADING : FollowerInstall.Step.PUBLISHED;
            var division = old.division();
            old.onInstallStep(step -> {
                if (step == ambiguous && ambiguity == Ambiguity.ANSWER_NOT_CONSUMED) {
                    // Ratis consumes the answer under this monitor, so it cannot before the deadline.
                    var held = new CountDownLatch(1);
                    Thread.ofPlatform().daemon().start(() -> {
                        synchronized (division) {
                            held.countDown();
                            while (!old.isFenced()) {
                                java.util.concurrent.locks.LockSupport.parkNanos(1_000_000);
                            }
                        }
                    });
                    held.await();
                } else if (step == ambiguous && ambiguity == Ambiguity.FENCED_DURING_THE_RELOAD) {
                    // The retirement begins while the reload runs, and has the time to reach the close of Ratis.
                    old.machine().failStopDivision("test", null);
                    Thread.sleep(2_000);
                } else if (step == ambiguous) {
                    // Not an IOException: that would count as an I/O error of the storage and stop the process.
                    throw new IllegalStateException("cut at " + step);
                }
            });
            var other = cluster.node(host, B);
            try (var traffic = new Traffic(cluster, host, B)) {
                traffic.awaitWrites(20);
                cluster.heal(host, A);
                cluster.await(() -> cluster.status(host, A).retirements() == 1
                        && cluster.status(host, A).state() == RatisPointHost.State.SERVING, "the voter restarts");
                var fresh = cluster.node(host, A);
                assertNotSame(old, fresh);
                assertTrue(fresh.restoredFrom().orElseThrow().getIndex() > own, "it recovers from the installed base");
                long target = cluster.node(leader, A).logProgress().committed();
                cluster.await(() -> fresh.logProgress().applied() >= target, "the fresh instance catches up");
                traffic.awaitWrites(20);
                traffic.requireUndisturbed();
            }
            assertSame(other, cluster.node(host, B), "the other group's voter is the same instance");
            assertTrue(cluster.node(host, B).isLeader(), "and it still leads");
            assertEquals(java.util.List.of(), cluster.processStops);
            assertEquals(1, cluster.status(host, A).retirements());

            // The fresh instance is a full voter: without the third one, its vote and its log decide.
            cluster.isolate(3 - host - leader, A);
            cluster.fill(A, 200, 3, 10, writtenA);
            cluster.requireAll(A, writtenA);
        }
    }

    /** Writes to one group through the voter of one host, one at a time, and notes every failure and the longest wait. */
    private static final class Traffic implements AutoCloseable {
        private final AtomicBoolean ending = new AtomicBoolean();
        private final AtomicInteger acknowledged = new AtomicInteger();
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final AtomicLong longest = new AtomicLong();
        private final HostCluster cluster;
        private final Thread thread;

        Traffic(HostCluster cluster, int host, int group) {
            this.cluster = cluster;
            var node = cluster.node(host, group);
            thread = Thread.ofPlatform().start(() -> {
                for (int i = 0; !ending.get(); i++) {
                    long started = System.nanoTime();
                    try {
                        node.submit(new PointCommand.Put(ByteString.copyFromUtf8("traffic"),
                                ByteString.copyFromUtf8("v" + i), cluster.incarnation, PointFaultCluster.uuidV7(
                                        PointFaultCluster.NOW, 1_000_000 + i), PointFaultCluster.NOW))
                                .get(10, TimeUnit.SECONDS);
                    } catch (Exception failed) {
                        failure.compareAndSet(null, failed);
                        return;
                    }
                    longest.accumulateAndGet(System.nanoTime() - started, Math::max);
                    acknowledged.incrementAndGet();
                }
            });
        }

        void awaitWrites(int count) throws Exception {
            int target = acknowledged.get() + count;
            cluster.await(() -> acknowledged.get() >= target || failure.get() != null, "the other group writes");
        }

        void requireUndisturbed() {
            if (failure.get() != null) {
                throw new AssertionError("The other group did not serve", failure.get());
            }
            System.out.println("OTHER GROUP: " + acknowledged + " writes, longest "
                    + TimeUnit.NANOSECONDS.toMillis(longest.get()) + " ms");
        }

        @Override
        public void close() throws InterruptedException {
            ending.set(true);
            thread.join();
        }
    }

    @Test
    @Timeout(400)
    void repeatedRestartsLoseNothingAndLeakNothing() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {
            HostCluster.installing(properties);
            properties.setLong(RatisPointHost.SETTLED_KEY, 0);
        })) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            var random = new java.util.Random(20261223);
            var system = (UnixOperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
            long filesBefore = 0;
            int threadsBefore = 0;
            int suffix = 1;
            for (int round = 0; round < 40; round++) {
                // The leader as well as followers.
                int host = random.nextInt(HostCluster.HOSTS);
                var old = cluster.node(host, A);
                long term = old.currentTerm();
                long retirements = cluster.status(host, A).retirements();
                old.machine().failStopDivision("test", null);
                cluster.fill(A, suffix, 3, 200, written);
                suffix += 3;
                cluster.await(() -> cluster.status(host, A).retirements() == retirements + 1
                        && cluster.status(host, A).state() == RatisPointHost.State.SERVING, "the voter restarts");
                assertTrue(cluster.node(host, A).currentTerm() >= term, "a voter never forgets its term");
                if (round % 5 == 0) {
                    cluster.node(cluster.awaitLeader(A, -1), A).takeCheckpoint(30);
                }
                if (round == 9) {
                    filesBefore = system.getOpenFileDescriptorCount() - liveTables();
                    threadsBefore = Thread.getAllStackTraces().size();
                }
            }
            assertEquals(java.util.List.of(), cluster.processStops);
            cluster.requireAll(A, written);
            long files = system.getOpenFileDescriptorCount() - liveTables();
            int threads = Thread.getAllStackTraces().size();
            System.out.println("RESTARTS: files " + filesBefore + " -> " + files + ", threads " + threadsBefore + " -> "
                    + threads);
            // 30 more restarts. One leaked store or log would hold several files each time.
            assertTrue(files < filesBefore + 30, "open files grew from " + filesBefore + " to " + files);
            assertTrue(threads < threadsBefore + 30, "threads grew from " + threadsBefore + " to " + threads);
        }
    }

    /**
     * The RocksDB tables of the stores that run. Compaction decides how many there are, so they say nothing about a
     * leak. A table that a leaked store holds is deleted with its generation and still counts as an open file.
     */
    private long liveTables() throws java.io.IOException {
        try (var files = java.nio.file.Files.find(directory, 8, (path, attributes) -> path.toString().endsWith(".sst")
                && path.getParent().getFileName().toString().startsWith("points"))) {
            return files.count();
        }
    }

    /** The log worker hangs in a write: Ratis gives up on it after three seconds, but it could still write later. */
    @Test
    @Timeout(120)
    void anInstanceThatDoesNotEndStopsTheProcessAndNoSecondOneStarts() throws Exception {
        var hang = new AtomicBoolean();
        var release = new CountDownLatch(1);
        try (var cluster = new HostCluster(directory, 2, properties ->
                properties.setLong(RatisPointHost.RETIRE_DEADLINE_KEY, 5_000))) {
            var hung = new AtomicReference<Thread>();
            var follower = new AtomicReference<String>();
            cluster.onLogFlush(A, index -> {
                if (hang.get() && Thread.currentThread().getName().startsWith(follower.get())
                        && hung.compareAndSet(null, Thread.currentThread())) {
                    try {
                        release.await();
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            cluster.startAll();
            int host = (cluster.awaitLeader(A, -1) + 1) % HostCluster.HOSTS;
            follower.set(cluster.id(host) + "@");
            hang.set(true);
            cluster.put(A, "key", "value", 1);
            cluster.await(() -> hung.get() != null, "a log worker hangs");
            cluster.node(host, A).machine().failStopDivision("test", null);
            cluster.await(() -> !cluster.processStops.isEmpty(), "the process stops");
            assertTrue(cluster.processStops.getFirst().contains("did not end within"), cluster.processStops::toString);
            assertTrue(cluster.hosts[host].node(cluster.groupId(A)).isEmpty(), "no second instance");
            var owned = assertThrows(IOException.class, () -> VoterGenesis.open(cluster.voterRoot(host, A),
                    cluster.id(host), cluster.groups.get(A), cluster.incarnation));
            assertTrue(owned.getMessage().contains("already owned"), owned::getMessage);
            var other = new TreeMap<String, String>();
            cluster.fill(B, 1, 3, 10, other);
            cluster.requireAll(B, other);
            release.countDown();
        } finally {
            release.countDown();
        }
    }

    /**
     * Ratis closes the log file and frees the write buffer three seconds after it asked the worker to end, whether it
     * did or not. A worker that ends later leaves nothing behind to see, but it may have written into freed memory.
     */
    @ParameterizedTest
    @ValueSource(longs = {1_000, 5_000})
    @Timeout(120)
    void aLogWorkerThatEndsAfterRatisGaveUpStopsTheProcess(long stall) throws Exception {
        var hang = new AtomicBoolean();
        var release = new CountDownLatch(1);
        try (var cluster = new HostCluster(directory, 2, properties -> {})) {
            var hung = new AtomicReference<Thread>();
            var follower = new AtomicReference<String>();
            cluster.onLogFlush(A, index -> {
                if (hang.get() && Thread.currentThread().getName().startsWith(follower.get())
                        && hung.compareAndSet(null, Thread.currentThread())) {
                    awaitUninterruptibly(release);
                }
            });
            cluster.startAll();
            int host = (cluster.awaitLeader(A, -1) + 1) % HostCluster.HOSTS;
            follower.set(cluster.id(host) + "@");
            hang.set(true);
            cluster.put(A, "key", "value", 1);
            cluster.await(() -> hung.get() != null, "a log worker hangs");
            var old = cluster.node(host, A);
            old.machine().failStopDivision("test", null);
            cluster.await(() -> !old.logOpen(), "Ratis closes the log");
            Thread.sleep(stall);
            release.countDown();
            if (stall < 3_000) {
                cluster.await(() -> cluster.status(host, A).state() == RatisPointHost.State.SERVING,
                        "the voter serves again");
                assertEquals(java.util.List.of(), cluster.processStops);
                return;
            }
            cluster.await(() -> !cluster.processStops.isEmpty(), "the process stops");
            assertTrue(cluster.processStops.getFirst().contains("could not be restarted"),
                    cluster.processStops::toString);
            assertTrue(cluster.hosts[host].node(cluster.groupId(A)).isEmpty(), "no second instance");
            assertThrows(IOException.class, () -> VoterGenesis.open(cluster.voterRoot(host, A), cluster.id(host),
                    cluster.groups.get(A), cluster.incarnation), "the directory stays owned");
        } finally {
            release.countDown();
        }
    }

    /** The other voters may still serve while one of them closes, so the same rule holds there. */
    @Test
    @Timeout(120)
    void aLogWorkerThatEndsTooLateInAHostsCloseStopsTheProcess() throws Exception {
        var hang = new AtomicBoolean();
        var release = new CountDownLatch(1);
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            var hung = new AtomicReference<Thread>();
            var follower = new AtomicReference<String>();
            cluster.onLogFlush(A, index -> {
                if (hang.get() && Thread.currentThread().getName().startsWith(follower.get())
                        && hung.compareAndSet(null, Thread.currentThread())) {
                    awaitUninterruptibly(release);
                }
            });
            cluster.startAll();
            int host = (cluster.awaitLeader(A, -1) + 1) % HostCluster.HOSTS;
            follower.set(cluster.id(host) + "@");
            hang.set(true);
            cluster.put(A, "key", "value", 1);
            cluster.await(() -> hung.get() != null, "a log worker hangs");
            var old = cluster.node(host, A);
            var closing = java.util.concurrent.CompletableFuture.supplyAsync(() -> assertThrows(IOException.class,
                    cluster.hosts[host]::close));
            cluster.await(() -> !old.logOpen(), "Ratis closes the log");
            Thread.sleep(5_000);
            release.countDown();
            closing.get();
            assertTrue(cluster.processStops.getFirst().contains("did not close"), cluster.processStops::toString);
        } finally {
            release.countDown();
        }
    }

    /** ADR 0007 also holds while a voter already retires. */
    @Test
    @Timeout(120)
    void aStorageErrorDuringARetirementStopsTheProcess() throws Exception {
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            cluster.startAll();
            var machine = cluster.node(0, A).machine();
            var fenced = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            cluster.hosts[0].onStep((group, step) -> {
                if (step == RatisPointHost.Step.FENCED) {
                    fenced.countDown();
                    release.await();
                }
            });
            try {
                machine.failStopDivision("test", null);
                fenced.await();
                machine.failStopLater("a state failure", new StorageErrors.CheckFailed("test"));
                Thread.sleep(200);
                assertEquals(java.util.List.of(), cluster.processStops);
                machine.failStopLater("an error of the device", new IOException("Input/output error"));
                cluster.await(() -> !cluster.processStops.isEmpty(), "the process stops");
                assertTrue(cluster.processStops.getFirst().contains("an error of the device"),
                        cluster.processStops::toString);
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    @Timeout(120)
    void twoVotersOfOneHostRestartAtTheSameTime() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {})) {
            cluster.startAll();
            var written = java.util.List.of(new TreeMap<String, String>(), new TreeMap<String, String>());
            var both = new CountDownLatch(2);
            cluster.hosts[0].onStep((group, step) -> {
                if (step == RatisPointHost.Step.FENCED) {
                    both.countDown();
                    both.await();
                }
            });
            for (int group = 0; group < 2; group++) {
                cluster.awaitLeader(group, -1);
                cluster.fill(group, 1, 5, 10, written.get(group));
            }
            cluster.node(0, A).machine().failStopDivision("test", null);
            cluster.node(0, B).machine().failStopDivision("test", null);
            for (int group = 0; group < 2; group++) {
                int g = group;
                cluster.await(() -> cluster.status(0, g).retirements() == 1
                        && cluster.status(0, g).state() == RatisPointHost.State.SERVING, "voter " + g + " serves again");
                cluster.fill(group, 100, 5, 10, written.get(group));
                cluster.requireAll(group, written.get(group));
            }
            assertEquals(java.util.List.of(), cluster.processStops);
        }
    }

    /** The host closes while a voter ends, or while it waits for the next try of its recovery. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(120)
    void aHostClosesDuringARestart(boolean waiting) throws Exception {
        try (var cluster = new HostCluster(directory, 1, properties -> {
            // The second restart in a row waits.
            properties.setLong(RatisPointHost.SETTLED_KEY, TimeUnit.MINUTES.toMillis(5));
        })) {
            cluster.startAll();
            var host = cluster.hosts[0];
            if (waiting) {
                cluster.node(0, A).machine().failStopDivision("first", null);
                cluster.await(() -> cluster.status(0, A).retirements() == 1
                        && cluster.status(0, A).state() == RatisPointHost.State.SERVING, "the voter serves again");
            }
            var closer = new AtomicReference<Thread>();
            var closed = new java.util.concurrent.CompletableFuture<Void>();
            host.onStep((group, step) -> {
                if (step == (waiting ? RatisPointHost.Step.RELEASED : RatisPointHost.Step.FENCED)) {
                    closer.set(Thread.ofPlatform().start(() -> {
                        try {
                            host.close();
                            closed.complete(null);
                        } catch (Throwable failure) {
                            closed.completeExceptionally(failure);
                        }
                    }));
                    Thread.sleep(100);
                }
            });
            cluster.node(0, A).machine().failStopDivision("test", null);
            cluster.await(closed::isDone, "the host closes");
            closed.get();
            assertEquals(RatisPointHost.State.CLOSED, cluster.status(0, A).state());
            assertEquals(java.util.List.of(), cluster.processStops);
            assertEquals(java.util.List.of(), DivisionThreads.of(cluster.id(0) + "@" + cluster.groupId(A)));
            VoterGenesis.open(cluster.voterRoot(0, A), cluster.id(0), cluster.groups.get(A), cluster.incarnation)
                    .close();
        }
    }

    @Test
    @Timeout(120)
    void aHostWhoseVoterDoesNotCloseStopsTheProcess() throws Exception {
        try (var cluster = new HostCluster(directory, 1, properties ->
                properties.setLong(RatisPointHost.RETIRE_DEADLINE_KEY, 2_000))) {
            cluster.startAll();
            var machine = cluster.node(0, A).machine();
            var held = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var holder = Thread.ofPlatform().daemon().start(() -> {
                synchronized (machine) {
                    held.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            held.await();
            var closing = java.util.concurrent.CompletableFuture.supplyAsync(() -> assertThrows(IOException.class,
                    cluster.hosts[0]::close));
            cluster.await(() -> !cluster.processStops.isEmpty(), "the process stops");
            assertTrue(cluster.processStops.getFirst().contains("did not close within"),
                    cluster.processStops::toString);
            release.countDown();
            holder.join();
            closing.get();
        }
    }

    /** A peer's message that is still inside the old division holds the fresh instance back. */
    @Test
    @Timeout(120)
    void aMessageInsideTheOldInstanceHoldsTheFreshOneBack() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {})) {
            cluster.startAll();
            int leader = cluster.awaitLeader(A, -1);
            int host = (leader + 1) % HostCluster.HOSTS;
            var old = cluster.node(host, A);
            var server = old.division();
            var written = new TreeMap<String, String>();
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            // Holds the server's monitor: the next append waits for it inside the gate.
            var holder = Thread.ofPlatform().start(() -> {
                synchronized (server) {
                    entered.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            entered.await();
            cluster.fill(A, 1, 3, 10, written);
            old.machine().failStopDivision("test", null);
            cluster.await(() -> cluster.status(host, A).state() == RatisPointHost.State.RETIRING, "the voter retires");
            Thread.sleep(1_000);
            assertEquals(RatisPointHost.State.RETIRING, cluster.status(host, A).state());
            release.countDown();
            holder.join();
            cluster.await(() -> cluster.status(host, A).state() == RatisPointHost.State.SERVING, "the voter serves again");
            cluster.requireAll(A, written);
            assertEquals(java.util.List.of(), cluster.processStops);
        }
    }

    @Test
    @Timeout(120)
    void aRecoveryThatFailsIsTriedAgainWhileTheOtherGroupServes() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {})) {
            cluster.startAll();
            int host = cluster.awaitLeader(B, -1);
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 5, 10, written);
            Path foreign = cluster.voterRoot(host, A).resolve("raft").resolve("unexpected");
            cluster.hosts[host].onStep((group, step) -> {
                if (step == RatisPointHost.Step.RELEASED) {
                    Files.createFile(foreign);
                }
            });
            try (var traffic = new Traffic(cluster, host, B)) {
                cluster.node(host, A).machine().failStopDivision("test", null);
                cluster.await(() -> cluster.status(host, A).failedRecoveries() >= 2, "two recoveries fail");
                assertTrue(cluster.hosts[host].node(cluster.groupId(A)).isEmpty());
                assertTrue(cluster.status(host, A).failure().getMessage().contains("unexpected group directory"),
                        () -> cluster.status(host, A).toString());
                traffic.awaitWrites(10);
                Files.delete(foreign);
                cluster.await(() -> cluster.status(host, A).state() == RatisPointHost.State.SERVING, "it recovers");
                traffic.requireUndisturbed();
            }
            cluster.requireAll(A, written);
            assertEquals(java.util.List.of(), cluster.processStops);
        }
    }

    /** Ratis drops a division that it could not start without closing it: only the end of the process releases it. */
    @Test
    @Timeout(120)
    void aDivisionThatRatisCannotAddStopsTheProcess() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {})) {
            cluster.startAll();
            int host = cluster.awaitLeader(B, -1);
            Path lock = cluster.voterRoot(host, A).resolve("raft").resolve(cluster.groupId(A).getUuid().toString())
                    .resolve("in_use.lock");
            var channel = new AtomicReference<java.nio.channels.FileChannel>();
            cluster.hosts[host].onStep((group, step) -> {
                if (step == RatisPointHost.Step.RELEASED) {
                    channel.set(java.nio.channels.FileChannel.open(lock, java.nio.file.StandardOpenOption.CREATE,
                            java.nio.file.StandardOpenOption.WRITE));
                    channel.get().lock();
                }
            });
            try {
                cluster.node(host, A).machine().failStopDivision("test", null);
                cluster.await(() -> !cluster.processStops.isEmpty(), "the process stops");
                assertTrue(cluster.processStops.getFirst().contains("could not be released"),
                        cluster.processStops::toString);
                assertTrue(cluster.hosts[host].node(cluster.groupId(A)).isEmpty());
                assertEquals(0, cluster.status(host, A).failedRecoveries(), "it is not tried again");
                assertThrows(IOException.class, () -> VoterGenesis.open(cluster.voterRoot(host, A), cluster.id(host),
                        cluster.groups.get(A), cluster.incarnation), "the directory stays owned");
            } finally {
                channel.get().close();
            }
        }
    }

    /** ADR 0007: the storage and the process are shared, so their failures still end the process. */
    @Test
    @Timeout(120)
    void aFailureOfTheStorageOrTheProcessStopsTheProcess() throws Exception {
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            cluster.startAll();
            cluster.node(0, A).machine().failStopDivision("an install failed", new IOException("a wrapper",
                    new java.nio.file.FileSystemException("file", null, "Input/output error")));
            cluster.node(1, A).machine().failStopDivision("an install failed", new IOException(new OutOfMemoryError("test")));
            cluster.node(2, A).machine().failStop("Persistent Raft log failed", null);
            assertEquals(3, cluster.processStops.size(), cluster.processStops::toString);
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                assertEquals(0, cluster.status(host, A).retirements());
            }
        }
    }

    @Test
    @Timeout(120)
    void aClosedHostRecoversItsVoters() throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing)) {
            cluster.startAll();
            var written = Map.of(A, new TreeMap<String, String>(), B, new TreeMap<String, String>());
            for (int group : written.keySet()) {
                cluster.fill(group, 1, 10, 500, written.get(group));
            }
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                cluster.hosts[host].close();
            }
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                cluster.recover(host);
            }
            for (int group : written.keySet()) {
                cluster.requireAll(group, written.get(group));
            }
            assertEquals(java.util.List.of(), cluster.processStops);
        }
    }

    /** Like a stalled device: no interrupt ends it. */
    private static void awaitUninterruptibly(CountDownLatch release) {
        boolean interrupted = false;
        while (release.getCount() > 0) {
            try {
                release.await();
            } catch (InterruptedException ignored) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
