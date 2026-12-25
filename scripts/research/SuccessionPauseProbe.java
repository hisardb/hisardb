package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Research harness for M2B-01: how long does a group not write if a replacement ends its Raft group and goes on in a new
 * one? The probe does the slow steps of that with what exists: under writes, two voters publish a checkpoint right after
 * an earlier one, end their division, recover from that base in a fresh one and elect a leader. The third voter is cut
 * off, as one that is lost. It does not build the new group itself.
 *
 * <p>Arguments: {@code DIR ROWS VALUE_BYTES ROUNDS [KEY=VALUE...]}. Not a test. See
 * docs/research/2026-12-25-membership-change.md.
 */
public final class SuccessionPauseProbe {
    private static final AtomicInteger SUFFIX = new AtomicInteger(1);

    private SuccessionPauseProbe() {
    }

    public static void main(String[] args) throws Exception {
        int rows = Integer.parseInt(args[1]);
        int bytes = Integer.parseInt(args[2]);
        int rounds = Integer.parseInt(args[3]);
        try (var cluster = new HostCluster(Files.createDirectories(Path.of(args[0])), 1, properties -> {
            properties.setLong(RatisPointHost.SETTLED_KEY, 0);
            for (int i = 4; i < args.length; i++) {
                properties.set(args[i].substring(0, args[i].indexOf('=')), args[i].substring(args[i].indexOf('=') + 1));
            }
        })) {
            cluster.startAll();
            int first = cluster.awaitLeader(0, -1);
            var last = new CompletableFuture[256];
            for (int row = 0; row < rows; row++) {
                int slot = row % last.length;
                if (last[slot] != null) {
                    last[slot].get(60, TimeUnit.SECONDS);
                }
                last[slot] = put(cluster, first, "key-%08d".formatted(row), bytes);
            }
            for (var open : last) {
                if (open != null) {
                    open.get(60, TimeUnit.SECONDS);
                }
            }
            for (int round = 0; round < rounds; round++) {
                int leader = cluster.awaitLeader(0, -1);
                int stays = (leader + 1) % HostCluster.HOSTS;
                int lost = (leader + 2) % HostCluster.HOSTS;
                cluster.awaitQuiet();
                cluster.isolate(lost, 0);
                both(leader, stays, host -> cluster.node(host, 0).takeCheckpoint(60));
                // What arrives between the copy for the new voter and the end of the old group.
                for (int i = 0; i < 1_000; i++) {
                    last[i % last.length] = put(cluster, leader, "key-%08d".formatted(i * 7 % rows), bytes);
                    if (i % 2 == 0) {
                        Thread.sleep(1);
                    }
                }
                for (var open : last) {
                    if (open != null) {
                        open.get(60, TimeUnit.SECONDS);
                    }
                }
                long[] retired = {cluster.status(leader, 0).retirements(), cluster.status(stays, 0).retirements()};
                long began = System.nanoTime();
                both(leader, stays, host -> cluster.node(host, 0).takeCheckpoint(60));
                long published = System.nanoTime();
                cluster.node(leader, 0).machine().failStopDivision("probe", null);
                cluster.node(stays, 0).machine().failStopDivision("probe", null);
                while (cluster.status(leader, 0).retirements() == retired[0] || cluster.status(stays, 0).retirements() == retired[1]
                        || cluster.node(leader, 0) == null || cluster.node(stays, 0) == null) {
                    Thread.sleep(1);
                }
                long recovered = System.nanoTime();
                boolean acknowledged = false;
                while (!acknowledged) {
                    for (int host : new int[] {leader, stays}) {
                        try {
                            put(cluster, host, "after", bytes).get(5, TimeUnit.SECONDS);
                            acknowledged = true;
                            break;
                        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException notYet) {
                            // The other one may lead.
                        }
                    }
                }
                long served = System.nanoTime();
                System.out.printf("RESULT round %d: published after %d ms, both recovered after %d ms, first write after %d ms"
                        + " (total)%n", round, millis(published - began), millis(recovered - began), millis(served - began));
                cluster.heal(lost, 0);
            }
            System.out.println("STOPS " + cluster.processStops);
        }
        System.exit(0);
    }

    private interface Step {
        void run(int host) throws Exception;
    }

    private static void both(int one, int other, Step step) throws Exception {
        var beside = CompletableFuture.runAsync(() -> {
            try {
                step.run(other);
            } catch (Exception failed) {
                throw new IllegalStateException(failed);
            }
        });
        step.run(one);
        beside.get(120, TimeUnit.SECONDS);
    }

    private static long millis(long nanos) {
        return TimeUnit.NANOSECONDS.toMillis(nanos);
    }

    private static CompletableFuture<?> put(HostCluster cluster, int host, String key, int bytes) {
        var value = new byte[bytes];
        java.util.concurrent.ThreadLocalRandom.current().nextBytes(value);
        int suffix = SUFFIX.getAndIncrement();
        // Each mutation moves the clock, so that the outcomes of the older ones expire.
        long now = PointFaultCluster.NOW + 2L * suffix;
        try {
            return cluster.node(host, 0).submit(new PointCommand.Put(ByteString.copyFromUtf8(key),
                    ByteString.copyFrom(value), cluster.incarnation, PointFaultCluster.uuidV7(now, suffix), now));
        } catch (Exception failed) {
            return CompletableFuture.failedFuture(failed);
        }
    }
}
