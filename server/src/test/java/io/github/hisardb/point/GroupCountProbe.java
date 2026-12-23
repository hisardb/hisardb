package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import com.sun.management.OperatingSystemMXBean;
import com.sun.management.UnixOperatingSystemMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Research harness for the placement decision before M2-01: what one more Raft group costs a process, with M1's layout
 * of one Raft log and one RocksDB for each group. It is not a benchmark: three hosts share one process, one disk and
 * the processors with the writers. {@code scripts/research/group_count_disks.sh} gives each host a disk of its own.
 *
 * <p>Arguments: {@code DIR GROUPS WRITERS SECONDS VALUE_BYTES [DEVICES]}. DEVICES are the block devices, separated by
 * commas, whose writes, flushes and busy time are counted while the writers run (Linux). It starts GROUPS groups with three voters each, prints
 * the process's threads, open files, heap, resident memory and idle processor use for each voter, and then the
 * throughput and latency of WRITERS closed-loop writers spread evenly over the groups.
 *
 * <p>Not a test: it does not run in the Maven build. See docs/research/2026-12-23-m2-placement.md.
 */
public final class GroupCountProbe {
    private GroupCountProbe() {
    }

    public static void main(String[] args) throws Exception {
        Path directory = Files.createDirectories(Path.of(args[0]));
        int groups = Integer.parseInt(args[1]);
        int writers = Integer.parseInt(args[2]);
        int seconds = Integer.parseInt(args[3]);
        var value = ByteString.copyFrom(new byte[Integer.parseInt(args[4])]);
        int voters = groups * HostCluster.HOSTS;
        long[] before = resources();
        long began = System.nanoTime();
        try (var cluster = new HostCluster(directory.resolve("groups-" + groups), groups, properties -> {})) {
            cluster.startAll();
            double started = (System.nanoTime() - began) / 1e9;
            var leaders = new int[groups];
            for (int g = 0; g < groups; g++) {
                leaders[g] = cluster.awaitLeader(g, -1);
            }
            var system = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
            Thread.sleep(2_000);
            long cpu = system.getProcessCpuTime();
            long wall = System.nanoTime();
            Thread.sleep(8_000);
            double idle = (double) (system.getProcessCpuTime() - cpu) / (System.nanoTime() - wall);
            long[] after = resources();
            System.out.printf("groups %d voters %d started %.1f s; per voter: threads %.1f files %.1f heap %.2f MiB"
                    + " resident %.2f MiB; idle cores %.3f%n", groups, voters, started,
                    (double) (after[0] - before[0]) / voters, (double) (after[1] - before[1]) / voters,
                    (after[2] - before[2]) / 1048576.0 / voters, (after[3] - before[3]) / 1024.0 / voters, idle);

            var next = new AtomicInteger(1_000);
            var failed = new AtomicLong();
            var latencies = new long[writers][];
            var devices = args.length > 5 ? List.of(args[5].split(",")) : List.<String>of();
            var logger = Thread.ofPlatform().daemon().start(() -> {
                try {
                    Thread.sleep(3_000);
                    long loadCpu = system.getProcessCpuTime();
                    long loadWall = System.nanoTime();
                    var first = disks(devices);
                    Thread.sleep(seconds * 1_000L - 500);
                    double elapsed = (System.nanoTime() - loadWall) / 1e9;
                    System.out.printf("groups %d under load: cores %.2f%n", groups,
                            (system.getProcessCpuTime() - loadCpu) / 1e9 / elapsed);
                    var last = disks(devices);
                    for (String device : devices) {
                        long[] a = first.get(device);
                        long[] b = last.get(device);
                        System.out.printf("groups %d device %s: writes/s %.0f flushes/s %.0f MiB/s %.1f busy %.0f%%%n", groups,
                                device, (b[0] - a[0]) / elapsed, (b[3] - a[3]) / elapsed,
                                (b[1] - a[1]) / 2048.0 / elapsed, (b[2] - a[2]) / 10.0 / elapsed);
                    }
                } catch (Exception failure) {
                    failure.printStackTrace(System.out);
                }
            });
            long warm = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            long until = warm + TimeUnit.SECONDS.toNanos(seconds);
            var threads = new Thread[writers];
            for (int w = 0; w < writers; w++) {
                int writer = w;
                threads[w] = Thread.ofPlatform().start(() -> {
                    int group = writer % groups;
                    var own = new long[1 << 16];
                    int count = 0;
                    while (System.nanoTime() < until) {
                        int suffix = next.getAndIncrement();
                        long start = System.nanoTime();
                        try {
                            cluster.node(leaders[group], group).submit(new PointCommand.Put(
                                    ByteString.copyFromUtf8("key-" + suffix), value, cluster.incarnation,
                                    PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix), PointFaultCluster.NOW))
                                    .get(20, TimeUnit.SECONDS);
                            if (start >= warm && count < own.length) {
                                own[count++] = System.nanoTime() - start;
                            }
                        } catch (Exception failure) {
                            if (failed.incrementAndGet() == 1) {
                                System.out.println("groups " + groups + " first failure: " + failure);
                            }
                            java.util.concurrent.locks.LockSupport.parkNanos(50_000_000);
                        }
                    }
                    latencies[writer] = Arrays.copyOf(own, count);
                });
            }
            for (var thread : threads) {
                thread.join();
            }
            logger.join();
            long[] all = Arrays.stream(latencies).flatMapToLong(Arrays::stream).sorted().toArray();
            System.out.printf("groups %d writers %d: %.0f puts/s p50 %.2f ms p99 %.2f ms max %.1f ms; failed %d;"
                    + " process stops %s%n", groups, writers, (double) all.length / seconds, at(all, 0.5), at(all, 0.99),
                    at(all, 1), failed.get(), cluster.processStops);
        }
        // Idle threads of shared pools must not hold the process.
        System.exit(0);
    }

    /** Writes, sectors written, busy milliseconds and flushes of each device so far. */
    private static Map<String, long[]> disks(List<String> devices) throws Exception {
        var found = new HashMap<String, long[]>();
        if (!devices.isEmpty()) {
            for (String line : Files.readAllLines(Path.of("/proc/diskstats"))) {
                var fields = line.strip().split("\\s+");
                if (devices.contains(fields[2])) {
                    found.put(fields[2], new long[] {Long.parseLong(fields[7]), Long.parseLong(fields[9]),
                            Long.parseLong(fields[12]), Long.parseLong(fields[18])});
                }
            }
        }
        return found;
    }

    private static double at(long[] sorted, double quantile) {
        return sorted.length == 0 ? Double.NaN : sorted[(int) Math.min(sorted.length - 1, quantile * sorted.length)] / 1e6;
    }

    /** Threads, open files, used heap in bytes, resident memory in KiB. */
    private static long[] resources() throws Exception {
        System.gc();
        Thread.sleep(200);
        System.gc();
        var ps = new ProcessBuilder("ps", "-o", "rss=", "-p", Long.toString(ProcessHandle.current().pid())).start();
        long resident = Long.parseLong(new String(ps.getInputStream().readAllBytes()).trim());
        var unix = (UnixOperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        return new long[] {ManagementFactory.getThreadMXBean().getThreadCount(), unix.getOpenFileDescriptorCount(),
                ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed(), resident};
    }
}
