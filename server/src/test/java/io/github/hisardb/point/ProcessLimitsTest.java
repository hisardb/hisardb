package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** What the voters of a process share (ADR 0012 decision 4, M2-01d). */
@Timeout(120)
class ProcessLimitsTest {
    private static final ByteString INCARNATION = PointFaultCluster.newIncarnation();

    @TempDir
    Path directory;

    @Test
    void aNodeHoldsAtMost48Voters() throws Exception {
        for (int voters : new int[] {0, 49}) {
            assertThrows(IllegalArgumentException.class, () -> RatisPointHost.open(directory,
                    RaftPeerId.valueOf("point-1"), 1, voters, properties -> {}, null));
        }
        try (var cluster = new HostCluster(directory, 2, properties -> {})) {
            var address = cluster.peers.getFirst().getAddress();
            java.nio.file.Files.createDirectories(cluster.hostRoot(0));
            try (var host = RatisPointHost.open(cluster.hostRoot(0), cluster.id(0),
                    Integer.parseInt(address.substring(address.indexOf(':') + 1)), 1, properties -> {}, null)) {
                host.start(cluster.voter(0, 0));
                assertThrows(IllegalStateException.class, () -> host.start(cluster.voter(0, 1)));
                assertFalse(java.nio.file.Files.exists(cluster.rangeRoot(0, 1)), "nothing was created");
            }
        }
    }

    @Test
    void everyVoterGetsAnEqualShareOfTheMemory() {
        var properties = new RaftProperties();
        ProcessLimits.divideLogCache(48, properties);
        assertEquals(ProcessLimits.DEFAULT_LOG_CACHE_BYTES / 48,
                RaftServerConfigKeys.Log.segmentCacheSizeMax(properties).getSize());
        assertEquals(ProcessLimits.MIN_LOG_SEGMENT_BYTES,
                RaftServerConfigKeys.Log.segmentSizeMax(properties).getSize(), "a quarter of it would be too small");
        try (var limits = ProcessLimits.shared(48, properties)) {
            assertEquals(ProcessLimits.DEFAULT_MEMTABLE_BYTES / 48, limits.memory().memtableBytes());
        }
        properties.setLong(ProcessLimits.MEMTABLES_KEY, 48 * ProcessLimits.MIN_MEMTABLE_BYTES - 1);
        assertThrows(IllegalArgumentException.class, () -> ProcessLimits.shared(48, properties));
    }

    /**
     * 48 stores that all write, and are all read after it. Each store may hold twice its share while it flushes, as
     * RocksDB keeps the memtable that it flushes besides the next one. The memtables of its three other column families
     * take their memory in blocks of an eighth of the share, one in each, and also have one that is flushed. With the
     * flushes stopped, a store took no more writes at 7.6 to 8.7 MB, depending on which of them had a block.
     */
    @Test
    void theStoresOf48VotersStayInTheirMemory() throws Exception {
        int voters = 48;
        long cache = 16L << 20;
        var properties = new RaftProperties();
        properties.setLong(ProcessLimits.MEMTABLES_KEY, voters * ProcessLimits.MIN_MEMTABLE_BYTES);
        properties.setLong(ProcessLimits.BLOCK_CACHE_KEY, cache);
        var limits = ProcessLimits.shared(voters, properties);
        var stores = new ArrayList<RocksPointStore>();
        try {
            for (int i = 0; i < voters; i++) {
                stores.add(RocksPointStore.create(directory.resolve("store-" + i), INCARNATION,
                        (term, index, command) -> {}, limits.memory()));
                stores.getLast().advance(1, 0);
                stores.getLast().apply(1, 1, new PointCommand.Bootstrap(INCARNATION, PointFaultCluster.NOW));
            }
            var random = new Random(48);
            byte[] value = new byte[256 << 10];
            long most = 0;
            long limit = 2 * ProcessLimits.MIN_MEMTABLE_BYTES + 2 * 3 * ProcessLimits.MIN_MEMTABLE_BYTES / 8 + (64 << 10);
            int writes = 48;
            for (int n = 0; n < writes; n++) {
                for (var store : stores) {
                    random.nextBytes(value);
                    store.apply(1, 2 + n, new PointCommand.Put(key(n), ByteString.copyFrom(value), INCARNATION,
                            PointFaultCluster.uuidV7(PointFaultCluster.NOW, n), PointFaultCluster.NOW));
                }
                long sum = 0;
                for (var store : stores) {
                    long held = store.memtableBytes();
                    assertTrue(held <= limit, "one store holds " + held);
                    sum += held;
                }
                most = Math.max(most, sum);
            }
            assertTrue(writes * (long) value.length > 2 * ProcessLimits.MIN_MEMTABLE_BYTES, "every store had to flush");
            for (int n = 0; n < writes; n++) {
                for (var store : stores) {
                    assertTrue(store.apply(1, 2 + writes + n, new PointCommand.Get(key(n)))
                            instanceof PointResult.Found);
                }
                long cached = limits.memory().blockCache().getUsage();
                assertTrue(cached <= cache + (4 << 20), "the cache holds " + cached);
            }
            assertTrue(limits.memory().blockCache().getUsage() > cache / 2, "the stores do use the cache");
            System.out.println("M2-01d memtables of " + voters + " stores: at most " + most + " bytes, cache "
                    + limits.memory().blockCache().getUsage());
        } finally {
            for (var store : stores) {
                store.close();
            }
            limits.close();
        }
    }

    @Test
    void turnsGoRoundInTheOrderOfTheAsking() throws Exception {
        var turns = new Turns(1);
        var order = new CopyOnWriteArrayList<Integer>();
        var first = turns.take(() -> true);
        var threads = new ArrayList<Thread>();
        for (int i = 0; i < 5; i++) {
            int me = i;
            threads.add(Thread.ofPlatform().start(() -> {
                try (var turn = turns.take(() -> false)) {
                    order.add(me);
                } catch (InterruptedException impossible) {
                    order.add(-1);
                }
            }));
            while (turns.waiting() <= i) {
                Thread.sleep(1);
            }
        }
        assertNull(turns.take(() -> true), "one that no longer wants it does not wait");
        first.close();
        first.close();
        for (var thread : threads) {
            thread.join();
        }
        assertEquals(List.of(0, 1, 2, 3, 4), order);
        assertTrue(turns.idle());
    }

    @Test
    void aTurnIsTakenWithoutAWaitOnlyIfNobodyWaits() throws Exception {
        var turns = new Turns(1);
        var held = turns.tryTake();
        assertNull(turns.tryTake());
        var took = new java.util.concurrent.CountDownLatch(1);
        var ends = new java.util.concurrent.CountDownLatch(1);
        var waits = Thread.ofPlatform().start(() -> {
            try (var turn = turns.take(() -> false)) {
                took.countDown();
                ends.await();
            } catch (InterruptedException impossible) {
                throw new IllegalStateException(impossible);
            }
        });
        while (turns.waiting() < 1) {
            Thread.sleep(1);
        }
        held.close();
        took.await();
        assertNull(turns.tryTake());
        ends.countDown();
        waits.join();
        turns.tryTake().close();
        assertTrue(turns.idle());
    }

    /** An image that arrives and a compaction step must not both count on the same free bytes. */
    @Test
    void twoVotersDoNotCountOnTheSameFreeSpace() throws Exception {
        var limits = ProcessLimits.shared(2, new RaftProperties());
        try (limits) {
            var free = new java.util.concurrent.atomic.AtomicLong(100);
            try (var image = limits.claim(free::get, now -> 0, 70, () -> false)) {
                assertNull(limits.claim(free::get, now -> 0, 31, () -> false));
                assertFalse(limits.beginStep(), "no compaction while an image arrives");
                // 50 bytes of the image arrive: the volume shows them, and the claim shrinks with them.
                free.set(50);
                image.used(50);
                limits.claim(free::get, now -> 0, 30, () -> false).close();
                assertNull(limits.claim(free::get, now -> 0, 31, () -> false));
                assertFalse(limits.idle());
            }
            limits.claim(free::get, now -> 0, 50, () -> false).close();
            assertTrue(limits.idle());

            // An image that comes while a step runs waits for it, and no further step starts before it.
            assertTrue(limits.beginStep());
            assertFalse(limits.beginStep());
            var arrives = new java.util.concurrent.FutureTask<>(() -> limits.claim(free::get, now -> 0, 50, () -> false));
            var thread = Thread.ofPlatform().start(arrives);
            while (thread.getState() != Thread.State.TIMED_WAITING) {
                Thread.sleep(1);
            }
            assertThrows(RatisPointNode.UnavailableException.class, () -> limits.claim(free::get, now -> 0, 50, () -> true));
            limits.endStep();
            try (var image = arrives.get()) {
                assertFalse(limits.beginStep());
            }
            assertTrue(limits.beginStep());
            limits.endStep();
            assertTrue(limits.idle());
        }
    }

    /** A voter that is admitted while an image asks for room leaves less for it. */
    @Test
    void anImageCountsTheVotersThatWereAdmittedBeforeItsClaim() throws Exception {
        try (var limits = ProcessLimits.shared(3, new RaftProperties())) {
            var room = limits.restarts();
            long mib = 1L << 20;
            long base = 1L << 30;
            var voters = java.util.stream.IntStream.range(0, 3).mapToObj(i -> org.apache.ratis.protocol.RaftGroupId.valueOf(
                    new java.util.UUID(1, i))).toList();
            voters.forEach(voter -> room.announce(voter, 200 * mib));
            long need = room.need(200 * mib);
            long free = 2 * need + 10 * mib;
            var left = room.leftByImage(voters.get(0), Long.MAX_VALUE, base);
            assertEquals(need, left.applyAsLong(free), "nobody has started");
            limits.claim(() -> free, left, need, () -> false).close();

            var admitted = new AtomicBoolean();
            // The second voter starts between the look at the volume and the claim.
            assertNull(limits.claim(() -> {
                if (admitted.compareAndSet(false, true)) {
                    try {
                        room.admit(voters.get(1), 200 * mib, Long.MAX_VALUE, base, () -> 4 * free, false, () -> false);
                    } catch (java.io.IOException impossible) {
                        throw new java.io.UncheckedIOException(impossible);
                    }
                }
                return free;
            }, left, need, () -> false));
            assertTrue(limits.idle());
            room.ended(voters.get(1));
            limits.claim(() -> free, left, need, () -> false).close();
        }
    }

    /** A copy that takes hours claims file by file, and a compaction step that it kept off runs between two files. */
    @Test
    void aCopyInAdvanceLetsAWaitingStepGoFirst() throws Exception {
        try (var limits = ProcessLimits.shared(2, new RaftProperties())) {
            limits.letStepGoFirst(() -> fail("nobody waits"));
            try (var file = limits.claim(() -> 100, now -> 0, 10, () -> false)) {
                assertFalse(limits.beginStep());
            }
            var next = new java.util.concurrent.FutureTask<>(() -> {
                limits.letStepGoFirst(() -> false);
                return limits.claim(() -> 100, now -> 0, 10, () -> false);
            });
            Thread.ofPlatform().start(next);
            Thread.sleep(200);
            assertFalse(next.isDone());
            assertTrue(limits.beginStep(), "the copy keeps off until the step has begun");
            limits.endStep();
            next.get(10, java.util.concurrent.TimeUnit.SECONDS).close();
            limits.letStepGoFirst(() -> fail("the step had its turn"));

            // A step that is not needed any more does not hold the copy up for good.
            try (var file = limits.claim(() -> 100, now -> 0, 10, () -> false)) {
                assertFalse(limits.beginStep());
            }
            limits.letStepGoFirst(() -> false);
            limits.letStepGoFirst(() -> fail("nobody waits any more"));
            assertTrue(limits.idle());
        }
    }

    @Test
    void oneThatLeavesTheQueueDoesNotHoldUpTheOthers() throws Exception {
        var turns = new Turns(1);
        var held = turns.take(() -> false);
        var leaves = new AtomicBoolean();
        var results = new CopyOnWriteArrayList<String>();
        var gone = Thread.ofPlatform().start(() -> {
            try (var turn = turns.take(leaves::get)) {
                results.add("" + turn);
            } catch (InterruptedException impossible) {
                results.add("interrupted");
            }
        });
        while (turns.waiting() < 1) {
            Thread.sleep(1);
        }
        var interrupted = Thread.ofPlatform().start(() -> {
            try (var turn = turns.take(() -> false)) {
                results.add("" + turn);
            } catch (InterruptedException expected) {
                results.add("interrupted");
            }
        });
        while (turns.waiting() < 2) {
            Thread.sleep(1);
        }
        leaves.set(true);
        gone.join();
        interrupted.interrupt();
        interrupted.join();
        assertEquals(List.of("null", "interrupted"), results);
        held.close();
        assertTrue(turns.idle());
        turns.take(() -> false).close();
    }

    private static ByteString key(int n) {
        return ByteString.copyFromUtf8("key-" + n);
    }

    /** M2-11: log that voters keep for followers goes when an image needs its space, but not for an image too large anyway. */
    @Test
    void anImageGetsTheSpaceOfTheKeptLog() throws Exception {
        try (var limits = ProcessLimits.shared(3, new RaftProperties())) {
            var free = new java.util.concurrent.atomic.AtomicLong(100);
            var asked = new java.util.concurrent.atomic.AtomicInteger();
            limits.keptLog().join("voter", () -> {
                asked.incrementAndGet();
                Thread.ofPlatform().start(() -> {
                    free.addAndGet(50);
                    limits.keptLog().hold("voter", 0, 0);
                });
            });
            limits.keptLog().hold("voter", 50, 5);
            assertNull(limits.claim(free::get, now -> 0, 151, () -> false));
            assertEquals(0, asked.get(), "it would not be enough");
            limits.claim(free::get, now -> 0, 100, () -> false).close();
            assertEquals(0, asked.get(), "it is not needed");
            limits.claim(free::get, now -> 0, 150, () -> false).close();
            assertEquals(1, asked.get());
            org.junit.jupiter.api.Assertions.assertTrue(limits.idle());
        }
    }
}
