package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.StateMachineLogEntryProto;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.raftlog.segmented.LogMark;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLog;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.util.CodeInjectionForTesting;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The patched Ratis log syncs the entries that wait at once, and marks them before it counts them (M1-51). */
@Timeout(60)
class RaftLogSharedSyncTest {
    private static final String RUN_WORKER = "SegmentedRaftLogWorker.runWorker";

    @TempDir
    Path directory;

    private final Flushes flushes = new Flushes();
    private int queueElements = 4_096;
    private volatile CountDownLatch serverMayClose = new CountDownLatch(0);
    private final AtomicReference<Thread> closedBy = new AtomicReference<>();
    private final java.util.concurrent.atomic.AtomicInteger serverCloses =
            new java.util.concurrent.atomic.AtomicInteger();
    private final AtomicReference<Runnable> onFlushIndex = new AtomicReference<>(() -> {});

    /** The writes that wait for a held worker, from the first entry of the log on. */
    @Test
    void waitingWritesShareASyncAndNoneCompletesBeforeIt() throws Exception {
        try (var storage = storage(); var held = new HeldWorker(); var log = log(storage)) {
            var writes = append(log, 0, 299, 1, 100);
            flushes.hold();
            held.release();
            assertEquals(127, flushes.next());
            TimeUnit.MILLISECONDS.sleep(200);
            assertTrue(writes.stream().noneMatch(CompletableFuture::isDone), "no write completes before its sync");
            assertEquals(-1, log.getFlushIndex());
            assertEquals(-1, marked());
            flushes.release(1);
            assertEquals(255, flushes.next());
            writes.get(127).get(10, TimeUnit.SECONDS);
            assertFalse(writes.get(128).isDone());
            assertEquals(127, log.getFlushIndex());
            assertEquals(127, marked());
            flushes.release(2);
            assertEquals(299, flushes.next());
            writes.getLast().get(10, TimeUnit.SECONDS);
            assertEquals(299, marked());
        }
    }

    @Test
    void aSyncStartsOnceFourMebibytesWait() throws Exception {
        try (var storage = storage(); var held = new HeldWorker(); var log = log(storage)) {
            var writes = append(log, 0, 9, 1, 1 << 20);
            held.release();
            writes.getLast().get(20, TimeUnit.SECONDS);
            assertEquals(List.of(3L, 7L, 9L), flushes.all());
        }
    }

    /** Upstream completes a write that ends below an earlier end of the log as soon as it is written. */
    @Test
    void aWriteAfterATruncationWaitsForItsSync() throws Exception {
        try (var storage = storage(); var log = log(storage)) {
            append(log, 0, 5, 1, 100).getLast().get(10, TimeUnit.SECONDS);
            flushes.clear();
            flushes.holdTruncation();
            var writes = log.append(List.of(entry(3, 2, 100), entry(4, 2, 100), entry(5, 2, 100)));
            flushes.hold();
            flushes.releaseTruncation();
            assertEquals(5, flushes.next());
            TimeUnit.MILLISECONDS.sleep(200);
            // The first future is the one of the truncation.
            assertEquals(List.of(true, false, false, false), writes.stream().map(CompletableFuture::isDone).toList());
            assertEquals(2, log.getFlushIndex());
            assertEquals(2, marked());
            flushes.release(1);
            writes.getLast().get(10, TimeUnit.SECONDS);
            assertEquals(5, marked());
        }
    }

    /** Upstream leaves the futures of all but the last write open. */
    @Test
    void aFailedSyncFailsEveryWriteThatItCovered() throws Exception {
        try (var storage = storage(); var held = new HeldWorker(); var log = log(storage)) {
            var writes = append(log, 0, 199, 1, 100);
            flushes.failFrom(128);
            held.release();
            writes.get(127).get(10, TimeUnit.SECONDS);
            for (int index = 128; index < 200; index++) {
                var write = writes.get(index);
                assertThrows(ExecutionException.class, () -> write.get(10, TimeUnit.SECONDS), "the write of " + index);
            }
            assertEquals(127, log.getFlushIndex());
            assertEquals(127, marked());
        }
    }

    /** The other writes of the batch get their answer even if the report of the failure fails. */
    @Test
    void aFailedReportOfAFailedSyncLeavesNoWriteOpen() throws Exception {
        try (var storage = storage(); var held = new HeldWorker(); var log = log(storage)) {
            var writes = append(log, 0, 19, 1, 100);
            flushes.failFrom(0);
            flushes.reportsFail = true;
            held.release();
            for (var write : writes) {
                assertThrows(ExecutionException.class, () -> write.get(10, TimeUnit.SECONDS));
            }
        }
    }

    /** A log that closes between two writes of a batch syncs neither, and says so. */
    @Test
    void aWriteThatAClosedLogDoesNotSyncFails() throws Exception {
        try (var storage = storage()) {
            var log = log(storage);
            flushes.hold();
            var first = log.appendEntry(entry(0, 1, 100));
            assertEquals(0, flushes.next());
            // The worker then waits for the data of entry 2 while entry 1 waits for its sync.
            flushes.data = new CompletableFuture<>();
            var writes = log.append(List.of(entry(1, 1, 100), withData(2), entry(3, 1, 100)));
            flushes.release(10);
            first.get(10, TimeUnit.SECONDS);
            var closing = Thread.ofPlatform().start(() -> {
                try {
                    log.close();
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            });
            TimeUnit.MILLISECONDS.sleep(500);
            flushes.data.complete(null);
            assertTrue(closing.join(java.time.Duration.ofSeconds(20)));
            assertThrows(ExecutionException.class, () -> writes.get(0).get(1, TimeUnit.SECONDS));
            assertThrows(ExecutionException.class, () -> writes.get(1).get(1, TimeUnit.SECONDS));
            assertThrows(ExecutionException.class, () -> writes.get(2).get(1, TimeUnit.SECONDS), "still queued");
            assertThrows(Exception.class, () -> log.appendEntry(entry(4, 1, 100)).get(5, TimeUnit.SECONDS));
            assertEquals(0, marked());
            assertEquals(0, flushes.reports, "an orderly close is no failure of the log");
        }
    }

    /**
     * Ratis closes the log when a client's write on a leader fails, once for each write and on the thread that fails it.
     * That must not hold the end of the worker, which a voter that retires waits for.
     */
    @Test
    void theWorkerOfALeaderEndsAtOnceWithWritesThatWait() throws Exception {
        try (var storage = storage()) {
            var log = log(storage);
            flushes.hold();
            log.append(1, client(false));
            assertEquals(0, flushes.next());
            flushes.data = new CompletableFuture<>();
            for (int i = 1; i < 60; i++) {
                log.append(1, client(i == 40));
            }
            flushes.release(10);
            var worker = worker();
            long started = System.nanoTime();
            var closing = Thread.ofPlatform().start(() -> {
                try {
                    log.close();
                } catch (IOException failure) {
                    throw new java.io.UncheckedIOException(failure);
                }
            });
            TimeUnit.MILLISECONDS.sleep(500);
            flushes.data.complete(null);
            assertTrue(worker.join(java.time.Duration.ofSeconds(30)));
            assertTrue(closing.join(java.time.Duration.ofSeconds(30)));
            long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertTrue(millis < 2_500, "the worker and the close ended after " + millis + " ms");
            assertEquals(0, flushes.reports);
        }
    }

    /** The writes that a dead worker abandons close the log, and the server must still learn that the worker died. */
    @Test
    void aWorkerThatDiesWithALeadersWritesClosesTheServer() throws Exception {
        try (var storage = storage(); var held = new HeldWorker(); var log = log(storage)) {
            for (int i = 0; i < 4; i++) {
                log.append(1, client(false));
            }
            var worker = worker();
            flushes.dieFrom = 0;
            held.release();
            assertTrue(worker.join(java.time.Duration.ofSeconds(20)));
            for (int i = 0; serverCloses.get() == 0 && i < 500; i++) {
                TimeUnit.MILLISECONDS.sleep(10);
            }
            assertEquals(1, serverCloses.get());
        }
    }

    /** An append holds the log's lock while the worker dies. Neither waits for the other. */
    @Test
    void anAppendDuringTheEndOfTheWorkerDoesNotWaitForIt() throws Exception {
        try (var storage = storage(); var held = new HeldWorker(); var log = log(storage)) {
            // The first 128 writes start the sync that ends the worker. The others stay in the queue.
            for (int i = 0; i < 134; i++) {
                log.append(1, client(false));
            }
            var worker = worker();
            flushes.dieFrom = 0;
            var locked = new CountDownLatch(1);
            var goOn = new CountDownLatch(1);
            var appending = Thread.ofPlatform().start(() -> {
                try {
                    log.append(1, client(false, () -> {
                        locked.countDown();
                        goOn.await();
                        return null;
                    }));
                } catch (Exception | AssertionError refused) {
                    System.out.println("The append during the end of the worker: " + refused);
                }
            });
            assertTrue(locked.await(10, TimeUnit.SECONDS));
            held.release();
            assertEquals(127, flushes.next(), "the sync that ends the worker");
            boolean ended = ends(worker);
            long started = System.nanoTime();
            goOn.countDown();
            assertTrue(ended, "the worker does not wait for the log's lock");
            assertTrue(appending.join(java.time.Duration.ofSeconds(60)));
            long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertTrue(millis < 2_500, "the append ended after " + millis + " ms");
        }
    }

    /**
     * A leader's write fails while an append holds the log's lock and waits for room in the queue, which only the worker
     * makes. The failed write closes the log, which needs that lock, so it must not do so on the worker's thread (M1-54).
     */
    @Test
    void aFailedWriteOfALeaderDoesNotWaitForAnAppendThatWaitsForTheWorker() throws Exception {
        queueElements = 4;
        try (var storage = storage()) {
            var log = log(storage);
            flushes.hold();
            log.append(1, client(false));
            assertEquals(0, flushes.next());
            var worker = worker();
            // Threads of their own, which stay behind if they wait for good.
            var appending = Thread.ofPlatform().daemon().start(() -> {
                try {
                    for (int i = 0; i < 20; i++) {
                        log.append(1, client(false));
                    }
                } catch (Exception | AssertionError refused) {
                    System.out.println("The append with a full queue: " + refused);
                }
            });
            for (int i = 0; !waitsForRoom(appending) && i < 1_000; i++) {
                TimeUnit.MILLISECONDS.sleep(10);
            }
            assertTrue(waitsForRoom(appending), "the append waits for room in the queue");
            flushes.failFrom(0);
            flushes.release(1_000);
            assertTrue(appending.join(java.time.Duration.ofSeconds(10)), () -> "the append ends: "
                    + java.util.Arrays.toString(appending.getStackTrace()) + ", the worker: "
                    + java.util.Arrays.toString(worker.getStackTrace()));
            assertTrue(worker.join(java.time.Duration.ofSeconds(10)), "the log closes");
            assertThrows(Exception.class, () -> log.append(1, client(false)));
            // The failed write closes the log on a thread of its own. Two closes at once can meet (M1-72).
            for (var thread : Thread.getAllStackTraces().keySet()) {
                if (thread.getName().equals(log.getName() + "-close")) {
                    assertTrue(thread.join(java.time.Duration.ofSeconds(10)), "the close ends");
                }
            }
            log.close();
            assertTrue(flushes.reports > 0);
        }
    }

    /**
     * An interrupted append gives up its place in the full queue. It holds the log's lock, so it must not close the
     * server itself, and no entry counts after the one that is missing (M1-58).
     */
    @Test
    void aWriteThatIsNotQueuedEndsTheLogWithoutAWaitUnderItsLock() throws Exception {
        queueElements = 4;
        try (var storage = storage(); var log = log(storage)) {
            flushes.hold();
            var first = log.appendEntry(entry(0, 1, 100));
            assertEquals(0, flushes.next());
            var writes = new java.util.concurrent.CopyOnWriteArrayList<CompletableFuture<Long>>();
            var appending = Thread.ofPlatform().daemon().start(() -> writes.addAll(append(log, 1, 5, 1, 100)));
            for (int i = 0; !waitsForRoom(appending) && i < 1_000; i++) {
                TimeUnit.MILLISECONDS.sleep(10);
            }
            assertTrue(waitsForRoom(appending), "the append waits for room in the queue");
            appending.interrupt();
            assertTrue(appending.join(java.time.Duration.ofSeconds(10)));
            for (int i = 0; closedBy.get() == null && i < 500; i++) {
                TimeUnit.MILLISECONDS.sleep(10);
            }
            assertTrue(closedBy.get() != null, "the server closes");
            assertTrue(closedBy.get() != appending, "on a thread of its own");
            assertEquals(5, writes.size());
            assertThrows(ExecutionException.class, () -> writes.getLast().get(10, TimeUnit.SECONDS), "not queued");
            flushes.release(1_000);
            first.get(10, TimeUnit.SECONDS);
            for (var write : writes) {
                assertThrows(ExecutionException.class, () -> write.get(10, TimeUnit.SECONDS));
            }
            assertEquals(0, log.getFlushIndex());
            assertEquals(0, marked());
        }
    }

    /** The roll of a segment is lost, and the entries after it fit the last written one. None of them may count. */
    @Test
    void noEntryCountsAfterARollThatIsNotQueued() throws Exception {
        queueElements = 1;
        try (var storage = storage(); var log = log(storage)) {
            flushes.hold();
            log.appendEntry(entry(0, 1, 100));
            assertEquals(0, flushes.next());
            var second = log.appendEntry(entry(1, 1, 100));
            var later = new java.util.concurrent.CopyOnWriteArrayList<CompletableFuture<Long>>();
            // The new term rolls the segment.
            var appending = Thread.ofPlatform().daemon().start(() -> later.add(log.appendEntry(entry(2, 2, 100))));
            for (int i = 0; !waitsForRoom(appending) && i < 1_000; i++) {
                TimeUnit.MILLISECONDS.sleep(10);
            }
            assertTrue(waitsForRoom(appending), "the roll waits for room in the queue");
            appending.interrupt();
            for (int i = 0; closedBy.get() == null && i < 500; i++) {
                TimeUnit.MILLISECONDS.sleep(10);
            }
            flushes.release(1_000);
            assertTrue(appending.join(java.time.Duration.ofSeconds(10)));
            assertThrows(ExecutionException.class, () -> later.getFirst().get(10, TimeUnit.SECONDS));
            assertThrows(ExecutionException.class, () -> second.get(10, TimeUnit.SECONDS));
            assertEquals(0, log.getFlushIndex());
            assertEquals(0, marked());
        }
    }

    /** An install waits for its marker with the server's monitor, so it must not wait for the server's close. */
    @Test
    void anInstallWhoseMarkerIsNotQueuedEndsBeforeTheServerCloses() throws Exception {
        queueElements = 1;
        try (var storage = storage(); var log = log(storage)) {
            flushes.hold();
            log.appendEntry(entry(0, 1, 100));
            assertEquals(0, flushes.next());
            log.appendEntry(entry(1, 1, 100));
            serverMayClose = new CountDownLatch(1);
            try {
                var failure = new AtomicReference<Throwable>();
                var installing = Thread.ofPlatform().daemon().start(() -> {
                    try {
                        log.onSnapshotInstalled(5);
                    } catch (Throwable expected) {
                        failure.set(expected);
                    }
                });
                for (int i = 0; !waitsForRoom(installing) && i < 1_000; i++) {
                    TimeUnit.MILLISECONDS.sleep(10);
                }
                assertTrue(waitsForRoom(installing), "the marker waits for room in the queue");
                installing.interrupt();
                assertTrue(installing.join(java.time.Duration.ofSeconds(10)), "the install ends");
                assertTrue(failure.get() instanceof IllegalStateException, "the install fails: " + failure.get());
            } finally {
                serverMayClose.countDown();
                flushes.release(1_000);
            }
        }
    }

    /** Closing the server waits for its monitor and for the log's lock, which an append that waits for room may hold. */
    @Test
    void theWorkerDoesNotCloseTheServerOnItsOwnThread() throws Exception {
        try (var storage = storage(); var log = log(storage)) {
            var worker = worker();
            flushes.breakFrom = 0;
            var write = log.appendEntry(entry(0, 1, 100));
            assertThrows(ExecutionException.class, () -> write.get(10, TimeUnit.SECONDS));
            for (int i = 0; closedBy.get() == null && i < 500; i++) {
                TimeUnit.MILLISECONDS.sleep(10);
            }
            assertTrue(closedBy.get() != null, "the server closes");
            assertTrue(closedBy.get() != worker, "on a thread of its own");
        }
    }

    /** The worker's thread stays in its executor until the log closes. */
    private static boolean ends(Thread worker) throws InterruptedException {
        for (int i = 0; i < 1_000; i++) {
            if (!worker.isAlive() || java.util.Arrays.stream(worker.getStackTrace())
                    .anyMatch(frame -> frame.getMethodName().equals("getTask"))) {
                return true;
            }
            TimeUnit.MILLISECONDS.sleep(10);
        }
        return false;
    }

    private static boolean waitsForRoom(Thread thread) {
        return thread.getState() == Thread.State.TIMED_WAITING && java.util.Arrays.stream(thread.getStackTrace())
                .anyMatch(frame -> frame.getMethodName().equals("offer"));
    }

    private static Thread worker() {
        var workers = Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().contains("SegmentedRaftLogWorker")).toList();
        assertEquals(1, workers.size(), workers.toString());
        return workers.getFirst();
    }

    private static org.apache.ratis.statemachine.TransactionContext client(boolean data) {
        return client(data, () -> null);
    }

    /** What a leader appends for a client. The hook runs under the log's lock. */
    private static org.apache.ratis.statemachine.TransactionContext client(boolean data,
            java.util.concurrent.Callable<Void> underTheLock) {
        return (org.apache.ratis.statemachine.TransactionContext) Proxy.newProxyInstance(
                RaftLogSharedSyncTest.class.getClassLoader(),
                new Class<?>[] {org.apache.ratis.statemachine.TransactionContext.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "preAppendTransaction" -> {
                        underTheLock.call();
                        yield proxy;
                    }
                    case "initLogEntry" -> {
                        var entry = data ? withData((Long) arguments[1]) : entry((Long) arguments[1], 1, 100);
                        yield entry.toBuilder().setStateMachineLogEntry(entry.getStateMachineLogEntry().toBuilder()
                                .setClientId(org.apache.ratis.protocol.ClientId.randomId().toByteString())
                                .setCallId((Long) arguments[1])).build();
                    }
                    default -> null;
                });
    }

    private static LogEntryProto withData(long index) {
        return LogEntryProto.newBuilder().setTerm(1).setIndex(index).setStateMachineLogEntry(
                StateMachineLogEntryProto.newBuilder().setLogData(ByteString.copyFrom(new byte[10]))
                        .setStateMachineEntry(org.apache.ratis.proto.RaftProtos.StateMachineEntryProto.newBuilder()
                                .setStateMachineData(ByteString.copyFrom(new byte[10])))).build();
    }

    /**
     * Whatever is queued behind whatever: when the flush index moves, both copies of the mark name an entry at or above
     * it, and an entry of the log.
     */
    @Test
    void nothingCountsAsFlushedBeforeItsMark() throws Exception {
        long seed = Long.getLong("hisardb.test.seed", System.nanoTime());
        System.out.println("M1-51 shared syncs, seed " + seed);
        var random = new Random(seed);
        var written = ConcurrentHashMap.<Map.Entry<Long, Long>>newKeySet();
        written.add(Map.entry(-1L, 0L));
        var wrong = new AtomicReference<String>();
        long next = 0;
        long term = 1;
        try (var storage = storage(); var log = log(storage)) {
            onFlushIndex.set(() -> {
                try {
                    var mark = LogMark.read(directory.resolve("raft"));
                    long flushed = log.getFlushIndex();
                    if (!mark.equal() || mark.first().truncating() || mark.first().index() < flushed
                            || !written.contains(Map.entry(mark.first().index(), mark.first().term()))) {
                        wrong.compareAndSet(null, "flushed " + flushed + " with " + mark);
                    }
                } catch (IOException failure) {
                    wrong.compareAndSet(null, failure.toString());
                }
            });
            CompletableFuture<Long> last = CompletableFuture.completedFuture(null);
            for (int step = 0; step < 400; step++) {
                int count = 1 + random.nextInt(20);
                if (next > 5 && random.nextInt(10) == 0) {
                    next -= 1 + random.nextInt(5);
                    term++;
                } else if (random.nextInt(10) == 0) {
                    term++;
                }
                var batch = new ArrayList<LogEntryProto>();
                for (int i = 0; i < count; i++) {
                    batch.add(entry(next, term, random.nextInt(3_000)));
                    written.add(Map.entry(next++, term));
                }
                last = log.append(batch).getLast();
                if (random.nextInt(20) == 0) {
                    last.get(10, TimeUnit.SECONDS);
                }
            }
            last.get(10, TimeUnit.SECONDS);
            assertEquals(next - 1, log.getFlushIndex());
            assertEquals(next - 1, marked());
            assertEquals(null, wrong.get());
        }
        assertTrue(flushes.all().size() < next, "syncs were shared: " + flushes.all().size() + " for " + next);
        try (var storage = storage(); var log = log(storage)) {
            assertEquals(next - 1, log.getLastEntryTermIndex().getIndex());
        }
    }

    private long marked() throws IOException {
        var mark = LogMark.read(directory.resolve("raft"));
        assertTrue(mark.equal(), mark.toString());
        return mark.first().index();
    }

    private static List<CompletableFuture<Long>> append(SegmentedRaftLog log, long first, long last, long term,
            int bytes) {
        var writes = new ArrayList<CompletableFuture<Long>>();
        for (long index = first; index <= last; index++) {
            writes.add(log.appendEntry(entry(index, term, bytes)));
        }
        return writes;
    }

    private static LogEntryProto entry(long index, long term, int bytes) {
        return LogEntryProto.newBuilder().setTerm(term).setIndex(index).setStateMachineLogEntry(
                StateMachineLogEntryProto.newBuilder().setLogData(ByteString.copyFrom(new byte[bytes]))).build();
    }

    private RaftStorage storage() throws Exception {
        Path raft = directory.resolve("raft");
        var storage = RaftStorage.newBuilder().setDirectory(raft.toFile())
                .setOption(java.nio.file.Files.exists(raft) ? RaftStorage.StartupOption.RECOVER
                        : RaftStorage.StartupOption.FORMAT)
                .setStorageFreeSpaceMin(SizeInBytes.ONE_MB).build();
        storage.initialize();
        return storage;
    }

    private SegmentedRaftLog log(RaftStorage storage) throws Exception {
        var properties = new RaftProperties();
        RaftServerConfigKeys.Log.setForceSyncNum(properties, 128);
        RaftServerConfigKeys.Log.setQueueElementLimit(properties, queueElements);
        var server = (RaftServer.Division) Proxy.newProxyInstance(RaftLogSharedSyncTest.class.getClassLoader(),
                new Class<?>[] {RaftServer.Division.class}, (proxy, method, arguments) -> switch (method.getName()) {
                    case "getStateMachine" -> flushes;
                    case "getId" -> RaftPeerId.valueOf("test");
                    case "close" -> {
                        serverCloses.incrementAndGet();
                        closedBy.set(Thread.currentThread());
                        serverMayClose.await();
                        yield null;
                    }
                    default -> throw new UnsupportedOperationException(method.toString());
                });
        var log = SegmentedRaftLog.newBuilder()
                .setMemberId(RaftGroupMemberId.valueOf(RaftPeerId.valueOf("test"), RaftGroupId.randomId()))
                .setNotifyTruncatedLogEntry(entry -> {}).setGetTransactionContext((entry, create) -> null)
                .setSubmitUpdateCommitEvent(() -> onFlushIndex.get().run()).setStateMachine(flushes).setStorage(storage)
                .setSnapshotIndexSupplier(() -> -1).setProperties(properties).setServer(server).build();
        LogMarks.accept(storage.getStorageDir().getRoot().toPath(), -1);
        log.open(-1, null);
        return log;
    }

    /** Keeps the log worker from its first task until released. */
    private static final class HeldWorker implements AutoCloseable {
        private final CountDownLatch released = new CountDownLatch(1);

        HeldWorker() {
            CodeInjectionForTesting.put(RUN_WORKER, (local, remote, arguments) -> {
                try {
                    released.await();
                } catch (InterruptedException ended) {
                    Thread.currentThread().interrupt();
                }
                return true;
            });
        }

        void release() {
            released.countDown();
        }

        @Override
        public void close() {
            released.countDown();
            CodeInjectionForTesting.put(RUN_WORKER, (local, remote, arguments) -> true);
        }
    }

    /** Sees each sync of the log right before it, and can hold or fail it. */
    private static final class Flushes extends BaseStateMachine implements StateMachine.DataApi {
        private final List<Long> all = new ArrayList<>();
        private final LinkedBlockingQueue<Long> seen = new LinkedBlockingQueue<>();
        private final Semaphore permits = new Semaphore(0);
        private volatile boolean held;
        private volatile long failFrom = Long.MAX_VALUE;
        private volatile long dieFrom = Long.MAX_VALUE;
        private volatile long breakFrom = Long.MAX_VALUE;
        private volatile CompletableFuture<Void> truncation = CompletableFuture.completedFuture(null);

        private volatile boolean reportsFail;
        private volatile int reports;
        private volatile CompletableFuture<Void> data = CompletableFuture.completedFuture(null);

        @Override
        public CompletableFuture<?> write(LogEntryProto entry, org.apache.ratis.statemachine.TransactionContext context) {
            return data;
        }

        @Override
        public void notifyLogFailed(Throwable cause, LogEntryProto entry) {
            reports++;
            if (reportsFail) {
                throw new IllegalStateException("Injected failure of the report");
            }
        }

        void hold() {
            held = true;
        }

        void release(int count) {
            permits.release(count);
        }

        void failFrom(long index) {
            failFrom = index;
        }

        void holdTruncation() {
            truncation = new CompletableFuture<>();
        }

        void releaseTruncation() {
            truncation.complete(null);
        }

        long next() throws InterruptedException {
            Long index = seen.poll(10, TimeUnit.SECONDS);
            return index == null ? Long.MIN_VALUE : index;
        }

        synchronized void clear() {
            all.clear();
            seen.clear();
        }

        synchronized List<Long> all() {
            return List.copyOf(all);
        }

        @Override
        public CompletableFuture<Void> flush(long index) {
            synchronized (this) {
                all.add(index);
                seen.add(index);
            }
            if (index >= dieFrom) {
                throw new StackOverflowError("Injected end of the log worker");
            }
            if (index >= breakFrom) {
                throw new IllegalStateException("Injected exception of the log worker");
            }
            if (held) {
                permits.acquireUninterruptibly();
            }
            if (index >= failFrom) {
                return CompletableFuture.failedFuture(new IOException("Injected failure of the sync up to " + index));
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> truncate(long index) {
            return truncation;
        }
    }
}
