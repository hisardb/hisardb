package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.point.SnapshotHistory.Read;
import io.github.hisardb.point.SnapshotHistory.Write;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.TimeDuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * A group gets another leader in the middle of a round (ADR 0013, "How we check it", item 3). The hold of the old leader
 * goes on, because it does not know yet, and the new leader answers. Only the second marker can tell. Chance does not
 * bring this about: an election takes longer than a hold may last. So the test is the coordinator, holds have no limit
 * here, and the election happens between the pins of the two groups.
 */
class SnapshotLeaderChangeIT {
    private static final int WANTED = 2;

    @TempDir
    Path directory;

    private final long began = System.nanoTime();
    private final List<Write> writes = new ArrayList<>();
    private final List<Read> reads = new ArrayList<>();
    private final int[] versions = new int[2];
    private int suffix;

    @Test
    @Timeout(180)
    void aSnapshotDoesNotSurviveAnotherLeaderBetweenItsPins() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {
            // The old leader steps down after the longest timeout. One of the two others asks for votes well before.
            RaftServerConfigKeys.Rpc.setTimeoutMin(properties, TimeDuration.valueOf(500, TimeUnit.MILLISECONDS));
            RaftServerConfigKeys.Rpc.setTimeoutMax(properties, TimeDuration.valueOf(6, TimeUnit.SECONDS));
        }, "1")) {
            cluster.startAll();
            write(cluster, 0, cluster.awaitLeader(0, -1));
            write(cluster, 1, cluster.awaitLeader(1, -1));
            int oldLed = 0;
            int complete = 0;
            int rounds = 0;
            for (int i = 0; i < 20 && oldLed < WANTED; i++) {
                int old = cluster.awaitLeader(0, -1);
                int other = cluster.awaitLeader(1, -1);
                for (int group = 0; group < 2; group++) {
                    cluster.node(group == 0 ? old : other, group).scans().hold().useLimit(Duration.ofMinutes(1));
                }
                long start = now();
                var first = pin(cluster.node(old, 0));
                if (i > 0) {
                    cluster.isolate(old, 0);
                    write(cluster, 0, cluster.awaitLeader(0, old));
                    // It starts after the answer to the one before, which the first pin did not see.
                    write(cluster, 1, other);
                }
                var second = pin(cluster.node(other, 1));
                boolean leads = cluster.node(old, 0).isLeader() && cluster.node(old, 0).scans().hold().holds();
                var views = new ArrayList<Integer>();
                try {
                    var ends = List.of(cluster.node(old, 0).releaseRound(first), cluster.node(other, 1).releaseRound(second));
                    views.add(value(cluster.node(old, 0), ends.get(0).get(20, TimeUnit.SECONDS).view().scanId()));
                    views.add(value(cluster.node(other, 1), ends.get(1).get(20, TimeUnit.SECONDS).view().scanId()));
                    reads.add(new Read("round " + i, start, now(), Map.of("0-key", views.get(0), "1-key", views.get(1))));
                    complete++;
                } catch (ExecutionException refused) {
                    assertTrue(i > 0, "a round without a new leader has a snapshot: " + refused);
                }
                assertEquals(Optional.empty(), SnapshotHistory.check(writes, reads));
                oldLed += i > 0 && leads ? 1 : 0;
                rounds++;
                cluster.heal(old, 0);
                cluster.node(other, 1).scans().releaseAll();
                cluster.node(old, 0).scans().releaseAll();
            }
            System.out.println("LEADER CHANGE the old leader still held in " + oldLed + " of " + rounds + " rounds, complete="
                    + complete);
            assertEquals(WANTED, oldLed, "rounds in which the old leader had not noticed the new one");
            assertEquals(1, complete, "only the round without a new leader");
        }
    }

    private void write(HostCluster cluster, int group, int leader) throws Exception {
        long start = now();
        int version = ++versions[group];
        // Not through the old leader, which would keep it until it steps down.
        assertEquals(PointResult.Ack.OK, cluster.node(leader, group).submit(new PointCommand.Put(
                ByteString.copyFromUtf8(group + "-key"), ByteString.copyFromUtf8("" + version), cluster.incarnation,
                PointFaultCluster.uuidV7(PointFaultCluster.NOW, ++suffix), PointFaultCluster.NOW)).get(20, TimeUnit.SECONDS));
        writes.add(new Write(group + "-key", version, start, now()));
    }

    /** A group that pauses or whose marker takes long refuses, and is asked again. */
    private ByteString pin(RatisPointNode node) throws Exception {
        while (true) {
            var attempt = ByteString.copyFrom(ByteBuffer.allocate(PointCommand.IDENTITY_BYTES).putInt(++suffix).array());
            if (node.pinRound(attempt, new RoundOrder(1, "test", "test", 1)).get(20, TimeUnit.SECONDS).pinned()) {
                return attempt;
            }
            Thread.sleep(20);
        }
    }

    private static int value(RatisPointNode node, ByteString scan) throws Exception {
        try (var borrow = node.scans().borrow(scan)) {
            var rows = borrow.values();
            rows.seekToFirst();
            return Integer.parseInt(new String(rows.value(), StandardCharsets.UTF_8));
        }
    }

    private long now() {
        return System.nanoTime() - began;
    }
}
