package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Research harness for M2-08: what a purge gap of 1 costs a follower that is away for a short time while others write
 * large values. Copy it to the point tests of the server and run it with Failsafe. It prints how many images the
 * follower took until it had caught up, and how long that took. See docs/research/2026-12-28-space-of-many-voters.md.
 */
class ShortAbsenceProbeIT {
    private static final int LIVE = Integer.getInteger("probe.live", 400);
    private static final int AWAY_MILLIS = Integer.getInteger("probe.away", 3000);
    /** The most values of 1 MiB in one second. 0 is as many as go. */
    private static final int RATE = Integer.getInteger("probe.rate", 0);

    /** The bound of the replay debt in MiB. A leader takes a checkpoint at half of it. */
    private static final int DEBT = Integer.getInteger("probe.debt", 204);

    @TempDir
    Path directory;

    @ParameterizedTest
    @CsvSource({"1", "1024"})
    void probe(int gap) throws Exception {
        var bytes = new byte[(1 << 20) - 64];
        new Random(5).nextBytes(bytes);
        var tail = ByteString.copyFrom(bytes);
        try (var cluster = new HostCluster(directory, 1, properties -> {
            RaftServerConfigKeys.Log.setPurgeGap(properties, gap);
            properties.setLong(RatisPointNode.REPLAY_DEBT_MAX_KEY, (long) DEBT << 20);
            if (DEBT < 204) {
                properties.setLong(RatisPointNode.REPLAY_DEBT_READ_ALLOWANCE_KEY, 4 << 20);
                RaftServerConfigKeys.Log.setSegmentSizeMax(properties, org.apache.ratis.util.SizeInBytes.valueOf(4 << 20));
            }
            properties.setLong(RatisPointNode.LEADER_HANDOVER_AFTER_KEY, TimeUnit.HOURS.toMillis(2));
        })) {
            cluster.startAll();
            int leader = cluster.awaitLeader(0, -1);
            int away = (leader + 1) % HostCluster.HOSTS;
            var next = new AtomicInteger();
            var written = new AtomicLong();
            var refused = new AtomicLong();
            var ended = new AtomicBoolean();
            var writers = new Thread[8];
            long began = System.nanoTime();
            for (int w = 0; w < writers.length; w++) {
                writers[w] = Thread.ofPlatform().start(() -> {
                    while (!ended.get()) {
                        int n = next.getAndIncrement();
                        try {
                            if (RATE > 0 && n > LIVE) {
                                long due = began + (long) (n * 1e9 / RATE);
                                while (System.nanoTime() < due && !ended.get()) {
                                    Thread.sleep(5);
                                }
                            }
                            cluster.node(leader, 0).submit(new PointCommand.Put(ByteString.copyFromUtf8("k" + n % LIVE),
                                    ByteString.copyFromUtf8(n + "-").concat(tail), cluster.incarnation,
                                    PointFaultCluster.uuidV7(PointFaultCluster.NOW, 1 + n), PointFaultCluster.NOW))
                                    .get(30, TimeUnit.SECONDS);
                            written.incrementAndGet();
                        } catch (Exception failed) {
                            refused.incrementAndGet();
                        }
                    }
                });
            }
            while (written.get() < LIVE + 200) {
                Thread.sleep(20);
            }
            Path root = cluster.voterRoot(away, 0);
            var stores = stores(root);
            long before = written.get();
            cluster.isolate(away, 0);
            Thread.sleep(AWAY_MILLIS);
            cluster.heal(away, 0);
            long healed = System.nanoTime();
            long atHeal = written.get();
            int images = 0;
            double caughtUp = -1;
            while (System.nanoTime() - healed < TimeUnit.SECONDS.toNanos(40)) {
                var now = stores(root);
                now.removeAll(stores);
                images += now.size();
                stores.addAll(now);
                var node = cluster.node(away, 0);
                long applied = node == null ? -1 : node.logProgress().applied();
                long behind = cluster.node(leader, 0).logProgress().applied() - applied;
                if (applied >= 0 && behind < 30) {
                    caughtUp = caughtUp < 0 ? (System.nanoTime() - healed) / 1e9 : caughtUp;
                } else {
                    caughtUp = -1;
                }
                Thread.sleep(50);
            }
            double rate = (written.get() - atHeal) / ((System.nanoTime() - healed) / 1e9);
            ended.set(true);
            for (var writer : writers) {
                writer.join();
            }
            System.out.printf("PROBE gap %d, live %d MiB, away %d ms: %d MiB written meanwhile, then %.0f MiB/s, %d images,"
                    + " caught up for good after %.1f s, %d refused%n", gap, LIVE, AWAY_MILLIS, atHeal - before, rate,
                    images, caughtUp, refused.get());
        }
    }

    private static HashSet<Path> stores(Path root) throws Exception {
        var found = new HashSet<Path>();
        try (var files = Files.newDirectoryStream(root, StoreGenerations.REPLAY_PREFIX + "*")) {
            files.forEach(found::add);
        }
        return found;
    }
}
