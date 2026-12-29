package io.github.hisardb.point;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** How long a Put waits that needs a follower which has just begun to apply again. */
class WaitProbeIT {
    @TempDir Path directory;
    static CompletableFuture<PointResult> put(HostCluster c, int host, int i) throws Exception {
        return c.node(host, 0).submit(new PointCommand.Put(com.google.protobuf.ByteString.copyFromUtf8("k"), com.google.protobuf.ByteString.copyFromUtf8("v" + i), c.incarnation,
                PointFaultCluster.uuidV7(PointFaultCluster.NOW, i), PointFaultCluster.NOW));
    }
    @ParameterizedTest @Timeout(60) @CsvSource({"100,300", "100,300", "100,300", "100,1000", "100,2000", "100,3000", "1000000,3000"})
    void waits(long limit, int entries) throws Exception {
        var go = new CountDownLatch(1); var held = new AtomicReference<>("nobody");
        try (var cluster = new HostCluster(directory, 1, p -> { p.setLong(ProcessLimits.UNAPPLIED_ENTRIES_KEY, limit); RaftServerConfigKeys.Log.Appender.setBufferElementLimit(p, 20); }); AutoCloseable r = go::countDown) {
            cluster.onApply(0, (t, i, c) -> { if (Thread.currentThread().getName().startsWith(held.get())) try { go.await(); } catch (InterruptedException e) { throw new java.io.IOException(e); } });
            cluster.startAll(); int leader = cluster.awaitLeader(0, -1); int f = (leader + 1) % 3;
            var w = new TreeMap<String, String>(); cluster.fill(0, 0, 5, 100, w); cluster.awaitQuiet(); held.set(cluster.id(f).toString());
            var all = new ArrayList<CompletableFuture<PointResult>>(); for (int i = 0; i < entries; i++) { all.add(put(cluster, leader, 1000 + i)); if (i % 100 == 99) all.get(i).get(20, TimeUnit.SECONDS); }
            for (var one : all) one.get(20, TimeUnit.SECONDS);
            Thread.sleep(1500); int third = 3 - leader - f; cluster.hosts[third].close(); cluster.hosts[third] = null;
            var needs = put(cluster, leader, 900_000); Thread.sleep(500);
            var before = cluster.node(f, 0).logProgress(); long end = cluster.node(leader, 0).logProgress().flushed();
            long t = System.nanoTime(); go.countDown(); String how; try { how = String.valueOf(needs.get(40, TimeUnit.SECONDS)); } catch (Exception e) { how = e.toString(); }
            System.out.println("PROBE limit " + limit + ", follower misses " + (end - before.flushed()) + " and has " + (before.flushed() - before.applied()) + " not applied: the Put waited " + (System.nanoTime() - t) / 1_000_000 + " ms, " + how);
        }
    }
}
