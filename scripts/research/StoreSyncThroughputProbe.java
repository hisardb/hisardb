package io.github.sefamertkaya.hisardb.point;

import com.google.protobuf.ByteString;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.rocksdb.WriteOptions;

/**
 * M1-18 research probe: what the sync of every store batch costs a three-voter in-process group whose Raft log is
 * synced as in production. It is not a benchmark: one host, three voters on one disk.
 *
 * <p>Arguments: {@code DIR ROUNDS PUTS IN_FLIGHT VALUE_BYTES}. Each round starts a new group twice, first with the
 * sync of each voter's store {@code WriteOptions} turned on by reflection right after the start (one synced RocksDB
 * batch per entry, {@code sync=true}, the policy before ADR 0010), then with the production store ({@code sync=false}
 * since ADR 0010; the store WAL stays on).
 * Each run writes 200 warmup Puts, 200 Puts one at a time, then {@code PUTS} Puts with at most {@code IN_FLIGHT}
 * outstanding to the leader, and waits until every voter has applied them. It prints one {@code RESULT} line per run.
 * Keep {@code PUTS} below the 65,536 retry outcomes the store retains per 60 s, which would otherwise bound the rate.
 *
 * <p>See docs/research/2026-12-18-state-machine-sync.md.
 */
public final class StoreSyncThroughputProbe {
    private StoreSyncThroughputProbe() {
    }

    public static void main(String[] args) throws Exception {
        Path directory = Files.createDirectories(Path.of(args[0]));
        int rounds = Integer.parseInt(args[1]);
        int puts = Integer.parseInt(args[2]);
        int inFlight = Integer.parseInt(args[3]);
        int valueBytes = Integer.parseInt(args[4]);
        System.out.printf("ENV os=%s %s cpus=%d java=%s dir=%s%n", System.getProperty("os.name"),
                System.getProperty("os.arch"), Runtime.getRuntime().availableProcessors(),
                System.getProperty("java.version"), directory.toAbsolutePath());
        for (int round = 1; round <= rounds; round++) {
            for (boolean sync : new boolean[] {true, false}) {
                var runDirectory = Files.createDirectories(directory.resolve("round-" + round + "-sync-" + sync));
                run(runDirectory, round, sync, puts, inFlight, valueBytes);
            }
        }
        System.exit(0);
    }

    private static void run(Path directory, int round, boolean sync, int puts, int inFlight, int valueBytes)
            throws Exception {
        RocksPointStore.BeforeWrite none = (term, index, command) -> {};
        try (var cluster = PointFaultCluster.start(directory, List.of(none, none, none), (from, to) -> true)) {
            for (var voter : cluster.nodes()) {
                var writes = storeWrites(voter);
                writes.setSync(sync);
                if (writes.sync() != sync || writes.disableWAL()) {
                    throw new IllegalStateException("The store write options did not switch");
                }
            }
            int leader = cluster.awaitLeader();
            RatisPointNode node = cluster.nodes().get(leader);
            var value = ByteString.copyFrom(new byte[valueBytes]);
            int next = 0;
            for (int i = 0; i < 200; i++) {
                node.submit(put(cluster, next++, value)).get(20, TimeUnit.SECONDS);
            }

            long began = System.nanoTime();
            for (int i = 0; i < 200; i++) {
                node.submit(put(cluster, next++, value)).get(20, TimeUnit.SECONDS);
            }
            double sequentialMillis = (System.nanoTime() - began) / 1e6 / 200;

            var permits = new Semaphore(inFlight);
            List<CompletableFuture<PointResult>> futures = new ArrayList<>(puts);
            began = System.nanoTime();
            for (int i = 0; i < puts; i++) {
                permits.acquire();
                var future = node.submit(put(cluster, next++, value));
                future.whenComplete((result, failure) -> permits.release());
                futures.add(future);
            }
            int failed = 0;
            for (var future : futures) {
                try {
                    future.get(120, TimeUnit.SECONDS);
                } catch (java.util.concurrent.ExecutionException failure) {
                    failed++;
                }
            }
            double acknowledgedSeconds = (System.nanoTime() - began) / 1e9;
            long target = node.logProgress().applied();
            for (var voter : cluster.nodes()) {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
                while (voter.logProgress().applied() < target) {
                    if (System.nanoTime() > deadline) {
                        throw new IllegalStateException("A voter did not apply " + target);
                    }
                    Thread.sleep(5);
                }
            }
            double appliedSeconds = (System.nanoTime() - began) / 1e9;
            System.out.printf("RESULT round=%d sync=%s valueBytes=%d sequentialMs=%.2f puts=%d failed=%d inFlight=%d"
                    + " acknowledgedS=%.2f putsPerSecond=%.0f allAppliedS=%.2f%n", round, sync, valueBytes,
                    sequentialMillis, puts, failed, inFlight, acknowledgedSeconds, puts / acknowledgedSeconds,
                    appliedSeconds);
        }
    }

    private static WriteOptions storeWrites(RatisPointNode node) throws ReflectiveOperationException {
        var machineField = RatisPointNode.class.getDeclaredField("stateMachine");
        machineField.setAccessible(true);
        var storeField = RatisPointStateMachine.class.getDeclaredField("store");
        storeField.setAccessible(true);
        var writesField = RocksPointStore.class.getDeclaredField("writes");
        writesField.setAccessible(true);
        return (WriteOptions) writesField.get(storeField.get(machineField.get(node)));
    }

    private static PointCommand put(PointFaultCluster cluster, int key, ByteString value) {
        return new PointCommand.Put(ByteString.copyFromUtf8("sync-" + key), value, cluster.incarnation(),
                PointFaultCluster.uuidV7(PointFaultCluster.NOW, key), PointFaultCluster.NOW);
    }
}
