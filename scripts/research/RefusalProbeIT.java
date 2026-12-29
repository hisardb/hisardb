package io.github.hisardb.point;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.AppendEntriesRequestProto;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.CodeInjectionForTesting;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

class RefusalProbeIT {
    @TempDir Path directory;
    final CountDownLatch go = new CountDownLatch(1);
    final AtomicReference<String> held = new AtomicReference<>("nobody");

    void holdable(HostCluster cluster) {
        cluster.onApply(0, (t, i, c) -> { if (Thread.currentThread().getName().startsWith(held.get())) try { go.await(); } catch (InterruptedException e) { throw new java.io.IOException(e); } });
    }
    static void put(HostCluster cluster, int host, int i, int bytes) throws Exception {
        cluster.node(host, 0).submit(new PointCommand.Put(com.google.protobuf.ByteString.copyFromUtf8("tail"), com.google.protobuf.ByteString.copyFromUtf8("v".repeat(bytes)), cluster.incarnation,
                PointFaultCluster.uuidV7(PointFaultCluster.NOW, i), PointFaultCluster.NOW));
    }
    static String all(HostCluster cluster) throws Exception { var s = new StringBuilder(); for (int h = 0; h < 3; h++) s.append(" host").append(h).append('=').append(cluster.node(h, 0).logProgress()); return s.toString(); }

    @Test @Timeout(110) void longerTail() throws Exception {
        try (var cluster = new HostCluster(directory, 1, p -> p.setLong(ProcessLimits.UNAPPLIED_ENTRIES_KEY, 100)); AutoCloseable r = go::countDown) {
            holdable(cluster); cluster.startAll(); int a = cluster.awaitLeader(0, -1);
            var w = new TreeMap<String, String>(); cluster.fill(0, 0, 5, 100, w); cluster.awaitQuiet();
            held.set(cluster.id(a).toString());
            for (int i = 0; i < 150; i++) put(cluster, a, 1000 + i, 50);
            cluster.await(() -> { var p = cluster.node(a, 0).logProgress(); return p.committed() - p.applied() > 140; }, "backlog");
            cluster.isolate(a, 0);
            for (int i = 0; i < 60; i++) put(cluster, a, 2000 + i, 50);
            int b = cluster.awaitLeader(0, a);
            System.out.println("PROBE tail: old leader " + a + ", new leader " + b + all(cluster));
            cluster.heal(a, 0); Thread.sleep(4000);
            System.out.println("PROBE tail: healed 4 s" + all(cluster));
            go.countDown(); held.set("nobody");
            for (int i = 0; i < 4; i++) { Thread.sleep(4000); System.out.println("PROBE tail: applying again for " + 4 * (i + 1) + " s" + all(cluster) + " stops " + cluster.processStops); }
            System.out.println("PROBE tail: leader " + cluster.node(b, 0).raftStateSummary());
        }
    }

    @Test @Timeout(110) void resendsSmall() throws Exception { resends(20, 100, 200, 600, "20 x 200 B"); }
    @Test @Timeout(110) void resendsLarge() throws Exception { resends(2048, 100, 100_000, 400, "4 MB of 100 kB"); }

    void resends(int batch, int limit, int bytes, int entries, String name) throws Exception {
        var target = new AtomicReference<>("nobody"); var sends = new AtomicLong(); var sent = new AtomicLong(); var beats = new AtomicLong();
        CodeInjectionForTesting.put("RaftServerImpl.appendEntries", (local, remote, args) -> {
            if (String.valueOf(local).equals(target.get())) for (var x : args) if (x instanceof AppendEntriesRequestProto p) {
                if (p.getEntriesCount() > 0) { sends.incrementAndGet(); sent.addAndGet(p.getSerializedSize()); } else beats.incrementAndGet(); }
            return false; });
        try (var cluster = new HostCluster(directory, 1, p -> { p.setLong(ProcessLimits.UNAPPLIED_ENTRIES_KEY, limit); RaftServerConfigKeys.Log.Appender.setBufferElementLimit(p, batch); }); AutoCloseable r = go::countDown) {
            holdable(cluster); cluster.startAll(); int leader = cluster.awaitLeader(0, -1); int f = (leader + 1) % 3;
            var w = new TreeMap<String, String>(); cluster.fill(0, 0, 5, 100, w); cluster.awaitQuiet();
            held.set(cluster.id(f).toString()); target.set(cluster.id(f).toString());
            cluster.fill(0, 5, entries, bytes, w);
            for (int i = 0; i < 10; i++) { long a = sends.get(), b = sent.get(), c = beats.get(); Thread.sleep(1000);
                System.out.printf("PROBE %s second %d: %d requests, %.1f MiB, %d heartbeats%n", name, i, sends.get() - a, (sent.get() - b) / 1048576.0, beats.get() - c); }
            System.out.println("PROBE " + name + all(cluster));
            long t = System.nanoTime(); go.countDown(); cluster.awaitQuiet();
            System.out.println("PROBE " + name + " caught up in ms " + (System.nanoTime() - t) / 1_000_000 + ", same leader " + (leader == cluster.awaitLeader(0, -1)));
        } finally { CodeInjectionForTesting.remove("RaftServerImpl.appendEntries"); go.countDown(); }
    }
}
