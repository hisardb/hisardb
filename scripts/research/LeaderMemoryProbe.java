package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.util.ProtoUtils;

/**
 * Research harness for M2-11: the memory of a node that leads several groups while the voters of another node, which was
 * killed, read far behind in their logs. This process holds only the leaders. The two other nodes are processes of
 * their own. See docs/research/2026-12-29-follower-catch-up.md for how to run it.
 */
final class LeaderMemoryProbe {
    private static final int GROUPS = Integer.getInteger("probe.groups", 1);
    private static final int VALUE = Integer.getInteger("probe.value", (1 << 20) - 64);
    /** What is written to each group while the node is away. */
    private static final int BACKLOG_MIB = Integer.getInteger("probe.backlog", 300);
    private static final int WINDOW = Integer.getInteger("probe.window", 4);
    private static final int KEYS = Integer.getInteger("probe.keys", 100);
    /** For how long the node that comes back does not run at all while it catches up. Its connections stay. */
    private static final int STOPPED_SECONDS = Integer.getInteger("probe.stopped", 0);
    /** Whether the node that comes back runs only a tenth of the time, so that it reads slowly for long. */
    private static final boolean SLOW = Boolean.getBoolean("probe.slow");
    /** Whether live memory is measured, by a collection before each sample. */
    private static final boolean COLLECT = Boolean.parseBoolean(System.getProperty("probe.collect", "true"));

    private static void tune(org.apache.ratis.conf.RaftProperties properties, boolean follows) {
        properties.setLong(RatisPointNode.LEADER_HANDOVER_AFTER_KEY, TimeUnit.HOURS.toMillis(2));
        properties.setLong(RatisPointNode.PREFERRED_LEADER_AFTER_KEY, 0);
        for (var setting : System.getProperty("probe.set", "").split(",")) {
            if (!setting.isEmpty()) {
                properties.set(setting.substring(0, setting.indexOf('=')), setting.substring(setting.indexOf('=') + 1));
            }
        }
        if (follows) {
            org.apache.ratis.server.RaftServerConfigKeys.Rpc.setTimeoutMin(properties,
                    org.apache.ratis.util.TimeDuration.valueOf(30, TimeUnit.SECONDS));
            org.apache.ratis.server.RaftServerConfigKeys.Rpc.setTimeoutMax(properties,
                    org.apache.ratis.util.TimeDuration.valueOf(35, TimeUnit.SECONDS));
        }
    }

    public static void main(String[] arguments) throws Exception {
        try {
            if (arguments.length > 1) {
                follow(arguments);
            } else {
                lead(Path.of(arguments[0]));
            }
        } catch (Throwable failed) {
            failed.printStackTrace();
            Runtime.getRuntime().halt(3);
        }
        Runtime.getRuntime().halt(0);
    }

    private static void follow(String[] arguments) throws Exception {
        Path root = Files.createDirectories(Path.of(arguments[0]));
        var id = RaftPeerId.valueOf(arguments[1]);
        var incarnation = ByteString.copyFrom(Base64.getDecoder().decode(arguments[2]));
        boolean recover = Boolean.parseBoolean(arguments[3]);
        var groups = new ArrayList<RaftGroup>();
        for (int i = 4; i < arguments.length; i++) {
            groups.add(PointVoterProcess.Child.readGroup(arguments[i]));
        }
        String address = groups.getFirst().getPeer(id).getAddress();
        var host = RatisPointHost.open(root, id, Integer.parseInt(address.substring(address.indexOf(':') + 1)),
                groups.size(), properties -> tune(properties, true));
        var voters = new ArrayList<RatisPointHost.Voter>();
        for (int g = 0; g < groups.size(); g++) {
            voters.add(new RatisPointHost.Voter(root.resolve("group-" + g), groups.get(g), incarnation, null));
        }
        host.announce(voters);
        for (var voter : voters) {
            if (recover) {
                host.recover(voter);
            } else {
                host.start(voter);
            }
        }
        // The parent ends this process. It must not outlive it.
        ProcessHandle.current().parent().orElseThrow().onExit().get();
    }

    private static Process follower(HostCluster cluster, int host, boolean recover, Path console) throws Exception {
        var command = new ArrayList<String>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx1g", "--enable-native-access=ALL-UNNAMED", "-Dprobe.set=" + System.getProperty("probe.set", ""),
                "-cp", System.getProperty("java.class.path"), LeaderMemoryProbe.class.getName(),
                cluster.hostRoot(host).toString(), cluster.id(host).toString(),
                Base64.getEncoder().encodeToString(cluster.incarnation.toByteArray()), Boolean.toString(recover)));
        for (var group : cluster.groups) {
            command.add(Base64.getEncoder().encodeToString(ProtoUtils.toRaftGroupProtoBuilder(group).build().toByteArray()));
        }
        return new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(console.toFile()).start();
    }

    private static void lead(Path directory) throws Exception {
        var cluster = new HostCluster(directory, GROUPS, properties -> tune(properties, false));
        cluster.start(0);
        var near = follower(cluster, 1, false, directory.resolve("near.log"));
        var away = follower(cluster, 2, false, directory.resolve("away.log"));
        for (int g = 0; g < GROUPS; g++) {
            cluster.awaitLeader(g, -1);
        }
        var bytes = new byte[VALUE];
        new Random(5).nextBytes(bytes);
        var tail = ByteString.copyFrom(bytes);
        var ended = new AtomicBoolean();
        var failed = new AtomicLong();
        var why = new java.util.concurrent.ConcurrentHashMap<String, Integer>();
        var written = new AtomicLong[GROUPS];
        var quota = new AtomicLong(writes(60));
        var writers = new ArrayList<Thread>();
        for (int g = 0; g < GROUPS; g++) {
            int group = g;
            written[g] = new AtomicLong();
            writers.add(Thread.ofPlatform().daemon().start(() -> {
                var window = new Semaphore(WINDOW);
                for (int n = 0; !ended.get(); n++) {
                    try {
                        while (n >= quota.get() && !ended.get()) {
                            Thread.sleep(5);
                        }
                        window.acquire();
                        cluster.node(0, group).submit(new PointCommand.Put(ByteString.copyFromUtf8("k" + n % KEYS),
                                ByteString.copyFromUtf8(n + "-").concat(tail), cluster.incarnation,
                                PointFaultCluster.uuidV7(PointFaultCluster.NOW, 1 + n), PointFaultCluster.NOW))
                                .whenComplete((answer, failure) -> {
                                    window.release();
                                    (failure == null ? written[group] : failed).incrementAndGet();
                                    if (failure != null) {
                                        why.merge(String.valueOf(failure.getMessage()).replaceAll("[0-9]+", "N"), 1, Integer::sum);
                                    }
                                });
                    } catch (Exception refused) {
                        window.release();
                        failed.incrementAndGet();
                    }
                }
            }));
        }
        awaitWritten(written, quota.get(), failed);
        // A steady load with everyone there, as the reference.
        quota.addAndGet(writes(100));
        sample(cluster, "all there", () -> done(written, quota.get(), failed) && behind(cluster) < 2L * WINDOW * GROUPS, 40);
        away.destroyForcibly().waitFor();
        quota.addAndGet(Math.max(1, ((long) BACKLOG_MIB << 20) / VALUE));
        sample(cluster, "one node away", () -> done(written, quota.get(), failed), 200);
        classes("one node away");
        long behind = behind(cluster);
        away = follower(cluster, 2, true, directory.resolve("away-again.log"));
        long returned = System.nanoTime();
        // It has to replay its own log before it answers.
        while (behind(cluster) >= behind && System.nanoTime() - returned < 60_000_000_000L) {
            Thread.sleep(20);
        }
        // Writes go on while it catches up.
        quota.addAndGet(writes(50));
        if (STOPPED_SECONDS > 0) {
            while (behind(cluster) > behind * 4 / 5) {
                Thread.sleep(5);
            }
            signal(away, "-STOP");
            sample(cluster, "stopped at " + behind(cluster) + " entries", () -> false, STOPPED_SECONDS);
            signal(away, "-CONT");
        }
        var slowed = away;
        var slow = Thread.ofPlatform().daemon().unstarted(() -> {
            try {
                while (slowed.isAlive()) {
                    signal(slowed, "-STOP");
                    Thread.sleep(180);
                    signal(slowed, "-CONT");
                    Thread.sleep(20);
                }
            } catch (Exception over) {
                // The process has ended.
            }
        });
        if (SLOW) {
            slow.start();
        }
        sample(cluster, "catches up from " + behind + " entries", () -> behind(cluster) < 2L * WINDOW * GROUPS, 120);
        System.out.printf("PROBE caught up %.1f s after its start, %d still behind%n",
                (System.nanoTime() - returned) / 1e9, behind(cluster));
        classes("caught up");
        long failures = failed.get();
        ended.set(true);
        long images = 0;
        for (int g = 0; g < GROUPS; g++) {
            try (var stores = Files.newDirectoryStream(cluster.voterRoot(2, g), StoreGenerations.REPLAY_PREFIX + "*")) {
                for (var store : stores) {
                    images++;
                }
            }
        }
        System.out.printf("PROBE groups %d, value %d, max heap %d MiB: %d failed writes, %d store generations of %d voters%n",
                GROUPS, VALUE, Runtime.getRuntime().maxMemory() >> 20, failures, images, GROUPS);
        System.out.println("PROBE failures " + why + ", did not lead " + changes);
        near.destroyForcibly().waitFor();
        away.destroyForcibly().waitFor();
    }

    /** The writes to each group for a part of the load that is the same for any number of groups and few for small values. */
    private static long writes(int mib) {
        return Math.clamp(((long) mib << 20) / GROUPS / VALUE, 1, 4_000);
    }

    private static void signal(Process process, String signal) throws Exception {
        new ProcessBuilder("kill", signal, Long.toString(process.pid())).start().waitFor();
    }

    private static boolean done(AtomicLong[] written, long quota, AtomicLong failed) {
        long sum = failed.get();
        for (var group : written) {
            sum += group.get();
        }
        return sum >= quota * written.length;
    }

    private static void awaitWritten(AtomicLong[] written, long quota, AtomicLong failed) throws Exception {
        while (!done(written, quota, failed)) {
            Thread.sleep(20);
        }
    }

    /** What fills the heap. */
    private static void classes(String phase) throws Exception {
        var all = (String) ManagementFactory.getPlatformMBeanServer().invoke(
                new javax.management.ObjectName("com.sun.management:type=DiagnosticCommand"), "gcClassHistogram",
                new Object[] {new String[0]}, new String[] {String[].class.getName()});
        all.lines().skip(2).limit(22).forEach(line -> System.out.println("PROBE classes, " + phase + ": " + line));
    }

    /** How often a voter of this process was found not to lead. */
    private static final AtomicLong changes = new AtomicLong();

    /** The entries that the node that was away has not confirmed, of all groups. */
    private static long behind(HostCluster cluster) throws Exception {
        long behind = 0;
        for (int g = 0; g < GROUPS; g++) {
            var division = cluster.node(0, g).division();
            var followers = division.getInfo().getRoleInfoProto().getLeaderInfo().getFollowerInfoList();
            long[] match = division.getInfo().getFollowerMatchIndices();
            if (match == null || match.length != followers.size()) {
                // It does not lead just now. The node is as far behind as everything.
                changes.incrementAndGet();
                behind += division.getRaftLog().getLastEntryTermIndex().getIndex();
                continue;
            }
            for (int f = 0; f < match.length; f++) {
                if (followers.get(f).getId().getId().toStringUtf8().equals(cluster.id(2).toString())) {
                    behind += division.getRaftLog().getLastEntryTermIndex().getIndex() - Math.max(0, match[f]);
                }
            }
        }
        return behind;
    }

    private static void sample(HostCluster cluster, String phase, java.util.concurrent.Callable<Boolean> over,
            int seconds) throws Exception {
        long began = System.nanoTime();
        long heap = 0;
        long direct = 0;
        long netty = -1;
        long resident = 0;
        long entries = 0;
        long cache = 0;
        long kept = 0;
        int samples = 0;
        boolean ends = false;
        long pause = COLLECT ? 100 : 20;
        while (!ends && System.nanoTime() - began < seconds * 1_000_000_000L) {
            Thread.sleep(pause);
            ends = over.call();
            if (COLLECT) {
                // Collections that follow each other too closely keep the leader from leading.
                long collects = System.nanoTime();
                System.gc();
                pause = Math.max(100, 4 * (System.nanoTime() - collects) / 1_000_000);
            }
            heap = Math.max(heap, Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory());
            direct = Math.max(direct, ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class).stream()
                    .filter(pool -> pool.getName().equals("direct")).mapToLong(BufferPoolMXBean::getMemoryUsed).sum());
            netty = Math.max(netty, org.apache.ratis.thirdparty.io.netty.util.internal.PlatformDependent.usedDirectMemory());
            long cached = 0;
            long keeps = 0;
            long holds = 0;
            resident = Math.max(resident, residentKib());
            for (int g = 0; g < GROUPS; g++) {
                cached += cached(cluster.node(0, g).division().getRaftLog());
                keeps += cluster.node(0, g).keptLogBytes();
                var log = cluster.node(0, g).division().getRaftLog();
                holds += log.getLastEntryTermIndex().getIndex() - log.getStartIndex();
            }
            cache = Math.max(cache, cached);
            kept = Math.max(kept, keeps);
            entries = Math.max(entries, holds);
            samples++;
        }
        System.out.printf("PROBE %-32s %5.1f s, %3d samples: %s heap %4d MiB, direct %4d MiB, netty %d, resident %d MiB, log cache %4d"
                + " MiB, kept log %4d MiB, %d entries in the logs%s%n", phase, (System.nanoTime() - began) / 1e9, samples,
                COLLECT ? "live" : "used", heap >> 20, direct >> 20, netty, resident >> 10, cache >> 20, kept >> 20, entries,
                ends ? "" : ", NOT DONE");
    }

    private static long residentKib() throws Exception {
        var process = new ProcessBuilder("ps", "-o", "rss=", "-p", Long.toString(ProcessHandle.current().pid())).start();
        try (var out = process.inputReader()) {
            return Long.parseLong(out.readLine().strip());
        }
    }

    /** Ratis does not show the size of its cache, only the number of segments. */
    private static long cached(Object log) throws Exception {
        Object cache = field(log, "cache");
        Object closed = field(cache, "closedSegments");
        var info = closed.getClass().getDeclaredMethod("getCacheInfo");
        info.setAccessible(true);
        Object found = info.invoke(closed);
        var size = found.getClass().getDeclaredMethod("getSize");
        size.setAccessible(true);
        return (long) size.invoke(found);
    }

    private static Object field(Object owner, String name) throws Exception {
        var field = owner.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(owner);
    }
}
