package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.server.RaftServer;

/**
 * Research harness for M1-05: a short, time-boxed write measurement on a three-voter in-process group, to compare
 * Ratis variants. It is not a benchmark: one host, one run per invocation, no warmup control beyond a fixed prefix.
 *
 * <p>Arguments: {@code DIR SEQUENTIAL CONCURRENT IN_FLIGHT}. It bootstraps the group, writes 200 warmup puts, then
 * SEQUENTIAL puts one at a time and CONCURRENT puts with at most IN_FLIGHT outstanding, all values of
 * {@code probe.value} bytes (1 KiB by default) to the leader, and prints the elapsed times. The system property {@code probe.outstanding}, when set, sets the leader's
 * {@code raft.grpc.server.leader.outstanding.appends.max}, and {@code probe.compose} sets
 * {@code raft.server.log.append-entries.compose.enabled} (ignored before Ratis 3.2.2). Which RaftServerImpl runs
 * depends on the classpath order.
 *
 * <p>Not a test: it does not run in the Maven build. See docs/research/2026-12-08-ratis-skipped-append.md.
 */
public final class PointWriteThroughputProbe {
    private PointWriteThroughputProbe() {
    }

    public static void main(String[] args) throws Exception {
        Path directory = Files.createDirectories(Path.of(args[0]));
        int sequential = Integer.parseInt(args[1]);
        int concurrent = Integer.parseInt(args[2]);
        int inFlight = Integer.parseInt(args[3]);
        String outstanding = System.getProperty("probe.outstanding");
        String compose = System.getProperty("probe.compose");
        var source = RaftServer.class.getClassLoader()
                .getResource("org/apache/ratis/server/impl/RaftServerImpl.class");
        System.out.println("RaftServerImpl from " + source + "; outstanding appends "
                + (outstanding == null ? "default" : outstanding) + "; compose " + (compose == null ? "default" : compose));
        RocksPointStore.BeforeWrite none = (term, index, command) -> {};
        try (var cluster = PointFaultCluster.start(directory, List.of(none, none, none), (from, to) -> true,
                properties -> {
                    if (compose != null) {
                        properties.setBoolean("raft.server.log.append-entries.compose.enabled",
                                Boolean.parseBoolean(compose));
                    }
                    if (outstanding != null) {
                        GrpcConfigKeys.Server.setLeaderOutstandingAppendsMax(properties,
                                Integer.parseInt(outstanding));
                    }
                })) {
            int leader = cluster.awaitLeader();
            RatisPointNode node = cluster.nodes().get(leader);
            var value = ByteString.copyFrom(new byte[Integer.getInteger("probe.value", 1024)]);
            int[] next = {0};
            for (int i = 0; i < 200; i++) {
                node.submit(put(cluster, next[0]++, value)).get(20, TimeUnit.SECONDS);
            }

            long began = System.nanoTime();
            for (int i = 0; i < sequential; i++) {
                node.submit(put(cluster, next[0]++, value)).get(20, TimeUnit.SECONDS);
            }
            double sequentialSeconds = (System.nanoTime() - began) / 1e9;

            var permits = new Semaphore(inFlight);
            List<CompletableFuture<PointResult>> futures = new ArrayList<>();
            began = System.nanoTime();
            for (int i = 0; i < concurrent; i++) {
                permits.acquire();
                var future = node.submit(put(cluster, next[0]++, value));
                future.whenComplete((result, failure) -> permits.release());
                futures.add(future);
            }
            for (var future : futures) {
                future.get(60, TimeUnit.SECONDS);
            }
            double concurrentSeconds = (System.nanoTime() - began) / 1e9;

            System.out.printf("RESULT sequential %d puts %.2f s (%.0f/s, %.2f ms each); concurrent %d puts with %d"
                    + " in flight %.2f s (%.0f/s)%n", sequential, sequentialSeconds, sequential / sequentialSeconds,
                    1000 * sequentialSeconds / sequential, concurrent, inFlight, concurrentSeconds,
                    concurrent / concurrentSeconds);
        }
        System.exit(0);
    }

    private static PointCommand put(PointFaultCluster cluster, int key, ByteString value) {
        return new PointCommand.Put(ByteString.copyFromUtf8("throughput-" + key), value, cluster.incarnation(),
                PointFaultCluster.uuidV7(PointFaultCluster.NOW, key), PointFaultCluster.NOW);
    }
}
