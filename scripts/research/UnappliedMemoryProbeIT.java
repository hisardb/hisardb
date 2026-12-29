package io.github.hisardb.point;

import java.nio.file.Path;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** What a follower holds in memory whose apply stands still (M1-66): docs/research/2026-12-25-log-memory-bound.md. */
class UnappliedMemoryProbeIT {
    @TempDir
    Path directory;

    private static long heap() {
        System.gc();
        System.gc();
        return (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) >> 20;
    }

    private static int contexts(RatisPointNode node) throws Exception {
        var division = node.division();
        var method = division.getClass().getDeclaredMethod("getTransactionContextMapForTesting");
        method.setAccessible(true);
        return ((java.util.Map<?, ?>) method.invoke(division)).size();
    }

    @Test
    @Timeout(170)
    void aFollowerThatDoesNotApply() throws Exception {
        var go = new CountDownLatch(1);
        var slow = new java.util.concurrent.atomic.AtomicReference<String>("nobody");
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            cluster.onApply(0, (term, index, command) -> {
                if (Thread.currentThread().getName().startsWith(slow.get())) {
                    try {
                        go.await();
                    } catch (InterruptedException e) {
                        throw new java.io.IOException(e);
                    }
                }
            });
            cluster.startAll();
            int leader = cluster.awaitLeader(0, -1);
            int follower = (leader + 1) % HostCluster.HOSTS;
            var written = new TreeMap<String, String>();
            cluster.fill(0, 0, 5, 1_000_000, written);
            cluster.awaitQuiet();
            System.out.println("PROBE thread names " + Thread.getAllStackTraces().keySet().stream().map(Thread::getName)
                    .filter(name -> name.contains("Updater")).toList());
            System.out.println("PROBE before: heap " + heap() + " MiB, contexts " + contexts(cluster.node(follower, 0)));
            slow.set(cluster.id(follower).toString());
            for (int round = 1; round <= 4; round++) {
                cluster.fill(0, round * 100, 100, 1_000_000, written);
                long other = contexts(cluster.node((leader + 2) % 3, 0));
                System.out.println("PROBE " + round * 100 + " MiB not applied: heap " + heap() + " MiB, contexts "
                        + contexts(cluster.node(follower, 0)) + ", other follower " + other + ", leader "
                        + contexts(cluster.node(leader, 0)));
            }
            go.countDown();
            cluster.awaitQuiet();
            System.out.println("PROBE applied: heap " + heap() + " MiB, contexts " + contexts(cluster.node(follower, 0)));
        } finally {
            go.countDown();
        }
    }

    /** The same with many small values, which are written many at a time. */
    @Test
    @Timeout(170)
    void aFollowerThatDoesNotApplySmallValues() throws Exception {
        var go = new CountDownLatch(1);
        var slow = new java.util.concurrent.atomic.AtomicReference<String>("nobody");
        try (var cluster = new HostCluster(directory, 1, properties -> {})) {
            cluster.onApply(0, (term, index, command) -> {
                if (Thread.currentThread().getName().startsWith(slow.get())) {
                    try {
                        go.await();
                    } catch (InterruptedException e) {
                        throw new java.io.IOException(e);
                    }
                }
            });
            cluster.startAll();
            int leader = cluster.awaitLeader(0, -1);
            int follower = (leader + 1) % HostCluster.HOSTS;
            cluster.fill(0, 0, 5, 100, new TreeMap<>());
            cluster.awaitQuiet();
            System.out.println("PROBE small, before: heap " + heap() + " MiB");
            slow.set(cluster.id(follower).toString());
            var node = cluster.node(leader, 0);
            var room = new java.util.concurrent.Semaphore(500);
            var failed = new java.util.concurrent.atomic.AtomicInteger();
            var value = com.google.protobuf.ByteString.copyFromUtf8("v".repeat(100));
            long start = System.nanoTime();
            for (int i = 1; i <= 20_000; i++) {
                room.acquire();
                node.submit(new PointCommand.Put(com.google.protobuf.ByteString.copyFromUtf8("small-" + i % 1000), value,
                        cluster.incarnation, PointFaultCluster.uuidV7(PointFaultCluster.NOW, 1_000_000 + i),
                        PointFaultCluster.NOW)).whenComplete((r, e) -> {
                            room.release();
                            if (e != null && failed.incrementAndGet() % 2_000 == 1) {
                                System.out.println("PROBE small, failure " + failed + " after " + (System.nanoTime() - start)
                                        / 1_000_000 + " ms: " + e);
                            }
                        });
                if (i % 10_000 == 0) {
                    room.acquire(500);
                    room.release(500);
                    var there = cluster.node(follower, 0).logProgress();
                    System.out.println("PROBE small, " + i + " written: heap " + heap() + " MiB, not applied "
                            + (there.flushed() - there.applied()) + ", failed " + failed + ", contexts "
                            + contexts(cluster.node(follower, 0)));
                }
            }
            long began = System.nanoTime();
            go.countDown();
            cluster.awaitQuiet();
            System.out.println("PROBE small, applied after " + (System.nanoTime() - began) / 1_000_000 + " ms: heap " + heap()
                    + " MiB");
        } finally {
            go.countDown();
        }
    }
}
