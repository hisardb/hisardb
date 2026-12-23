package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.TimeDuration;

/**
 * Research harness for M1-28 and M2-01: how long the groups of a lost node have no leader while the other groups keep
 * the disks busy. A voter syncs its vote before it answers, and a candidate waits for the answers no longer than an
 * election timeout.
 *
 * <p>Arguments: {@code DIR GROUPS WRITERS ROUNDS VALUE_BYTES MIN_MS MAX_MS}. Three hosts in one process hold a
 * voter of each group, and WRITERS closed-loop writers are spread over the groups. In each round one host is cut off
 * from the two others in every group. The probe prints how long each group that it led had no other leader and no
 * acknowledged write, and how many terms began while nothing was cut off.
 *
 * <p>Not a test: it does not run in the Maven build. See docs/research/2026-12-09-raft-timing-profile.md.
 */
public final class NodeLossProbe {
    private static final long GIVE_UP_NANOS = TimeUnit.SECONDS.toNanos(20);

    private NodeLossProbe() {}

    public static void main(String[] args) throws Exception {
        Path directory = Files.createDirectories(Path.of(args[0]));
        int groups = Integer.parseInt(args[1]);
        int writers = Integer.parseInt(args[2]);
        int rounds = Integer.parseInt(args[3]);
        var value = ByteString.copyFrom(new byte[Integer.parseInt(args[4])]);
        long min = Long.parseLong(args[5]);
        long max = Long.parseLong(args[6]);
        try (var cluster = new HostCluster(directory.resolve("groups-" + groups), groups, properties -> {
            RaftServerConfigKeys.Rpc.setTimeoutMin(properties, TimeDuration.valueOf(min, TimeUnit.MILLISECONDS));
            RaftServerConfigKeys.Rpc.setTimeoutMax(properties, TimeDuration.valueOf(max, TimeUnit.MILLISECONDS));
        })) {
            cluster.startAll();
            var leaders = new AtomicIntegerArray(groups);
            for (int g = 0; g < groups; g++) {
                cluster.lead(g, g % HostCluster.HOSTS);
                leaders.set(g, g % HostCluster.HOSTS);
            }
            var written = new AtomicLongArray(groups);
            var writes = new AtomicLong();
            var next = new AtomicInteger(1_000);
            // Between rounds nobody writes, because a group may find no leader otherwise.
            var paused = new AtomicBoolean();
            for (int w = 0; w < writers; w++) {
                int group = w % groups;
                Thread.ofPlatform().daemon().start(() -> {
                    while (true) {
                        if (paused.get()) {
                            sleep(20);
                            continue;
                        }
                        int suffix = next.getAndIncrement();
                        try {
                            cluster.node(leaders.get(group), group).submit(new PointCommand.Put(
                                    ByteString.copyFromUtf8("key-" + suffix), value, cluster.incarnation,
                                    PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix), PointFaultCluster.NOW))
                                    .get(20, TimeUnit.SECONDS);
                            written.set(group, System.nanoTime());
                            writes.incrementAndGet();
                        } catch (Exception failure) {
                            int leader = leader(cluster, group, -1);
                            if (leader >= 0) {
                                leaders.set(group, leader);
                            }
                            sleep(5);
                        }
                    }
                });
            }
            sleep(3_000);
            var noLeader = new ArrayList<Long>();
            var noWrite = new ArrayList<Long>();
            int none = 0;
            long unplanned = 0;
            long quietNanos = 0;
            long quietWrites = 0;
            for (int round = 0; round < rounds; round++) {
                long[] terms = terms(cluster, groups);
                long before = writes.get();
                long from = System.nanoTime();
                sleep(5_000);
                quietWrites += writes.get() - before;
                quietNanos += System.nanoTime() - from;
                long[] later = terms(cluster, groups);
                for (int g = 0; g < groups; g++) {
                    unplanned += later[g] - terms[g];
                }
                int lost = round % HostCluster.HOSTS;
                var affected = new ArrayList<Integer>();
                for (int g = 0; g < groups; g++) {
                    if (leader(cluster, g, -1) == lost) {
                        affected.add(g);
                    }
                }
                long cut = System.nanoTime();
                for (int g = 0; g < groups; g++) {
                    cluster.isolate(lost, g);
                }
                var led = new long[groups];
                var wrote = new long[groups];
                while (System.nanoTime() - cut < GIVE_UP_NANOS
                        && affected.stream().anyMatch(g -> led[g] == 0 || wrote[g] == 0)) {
                    for (int g : affected) {
                        if (led[g] == 0) {
                            int leader = leader(cluster, g, lost);
                            if (leader >= 0) {
                                led[g] = System.nanoTime();
                                leaders.set(g, leader);
                            }
                        } else if (wrote[g] == 0 && written.get(g) > led[g]) {
                            wrote[g] = written.get(g);
                        }
                    }
                    sleep(2);
                }
                for (int g : affected) {
                    if (led[g] == 0) {
                        none++;
                        report("NO NEW LEADER", cluster, g, cut, System.nanoTime(), lost);
                        for (int host = 0; host < HostCluster.HOSTS; host++) {
                            System.out.println("host " + host + " " + cluster.node(host, g).raftStateSummary());
                        }
                    } else {
                        noLeader.add(TimeUnit.NANOSECONDS.toMillis(led[g] - cut));
                        long first = wrote[g] == 0 ? System.nanoTime() : wrote[g];
                        if (first - led[g] > TimeUnit.SECONDS.toNanos(6)) {
                            report("SLOW FIRST WRITE", cluster, g, led[g], first, lost);
                        }
                        if (wrote[g] != 0) {
                            noWrite.add(TimeUnit.NANOSECONDS.toMillis(wrote[g] - cut));
                        }
                    }
                }
                paused.set(true);
                for (int g = 0; g < groups; g++) {
                    cluster.heal(lost, g);
                }
                long healed = System.nanoTime();
                for (int g = 0; g < groups; g++) {
                    try {
                        cluster.lead(g, g % HostCluster.HOSTS);
                    } catch (AssertionError none60) {
                        System.out.println("NO LEADER round " + round + " lost " + lost + " after "
                                + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - healed) + " ms: " + none60);
                        for (int i = 0; i < 20; i++) {
                            System.out.println("sync ms " + syncMillis(cluster) + " leaders " + leadersNow(cluster, groups));
                            sleep(3_000);
                        }
                        throw none60;
                    }
                    leaders.set(g, g % HostCluster.HOSTS);
                }
                System.out.println("round " + round + " settled after "
                        + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - healed) + " ms");
                paused.set(false);
                sleep(1_000);
            }
            System.out.printf("timeout %d-%d ms groups %d writers %d: %.0f puts/s; without a leader ms %s; without a"
                    + " write ms %s; no leader within 20 s %d of %d; leader changes without a fault %d; stops %s%n",
                    min, max, groups, writers, quietWrites * 1e9 / quietNanos, describe(noLeader), describe(noWrite),
                    none, none + noLeader.size(), unplanned, cluster.processStops);
            System.out.flush();
            // The writers go on, so nothing is closed in order.
            Runtime.getRuntime().halt(0);
        }
    }

    /** One write and sync of 4 KiB on each host's volume, as long as a vote takes. */
    private static ArrayList<Long> syncMillis(HostCluster cluster) throws java.io.IOException {
        var millis = new ArrayList<Long>();
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            long from = System.nanoTime();
            try (var file = java.nio.channels.FileChannel.open(cluster.hostRoot(host).resolve("probe"),
                    java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.WRITE)) {
                file.write(java.nio.ByteBuffer.allocate(4_096));
                file.force(true);
            }
            millis.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - from));
        }
        return millis;
    }

    /** The script shows what Ratis logged about this group between the two times. */
    private static void report(String what, HostCluster cluster, int group, long from, long to, int lost) {
        var now = java.time.LocalTime.now();
        long passed = System.nanoTime();
        System.out.printf("%s %s %tT %tT lost %d%n", what, cluster.groupId(group), now.minusNanos(passed - from),
                now.minusNanos(passed - to), lost);
    }

    private static ArrayList<Integer> leadersNow(HostCluster cluster, int groups) {
        var now = new ArrayList<Integer>();
        for (int g = 0; g < groups; g++) {
            now.add(leader(cluster, g, -1));
        }
        return now;
    }

    private static String describe(ArrayList<Long> millis) {
        long[] sorted = millis.stream().mapToLong(Long::longValue).sorted().toArray();
        return sorted.length == 0 ? "-" : "p50 " + sorted[sorted.length / 2] + " p90 " + sorted[sorted.length * 9 / 10]
                + " max " + sorted[sorted.length - 1];
    }

    private static int leader(HostCluster cluster, int group, int excluded) {
        int found = -1;
        long term = -1;
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            try {
                var node = cluster.node(host, group);
                if (host != excluded && node != null && node.isLeader() && node.currentTerm() > term) {
                    term = node.currentTerm();
                    found = host;
                }
            } catch (Exception restarting) {
                // Not a leader then.
            }
        }
        return found;
    }

    private static long[] terms(HostCluster cluster, int groups) throws Exception {
        var terms = new long[groups];
        for (int g = 0; g < groups; g++) {
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                terms[g] = Math.max(terms[g], cluster.node(host, g).currentTerm());
            }
        }
        return terms;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
