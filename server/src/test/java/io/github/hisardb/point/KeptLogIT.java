package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.TreeMap;
import java.util.function.Consumer;
import org.apache.ratis.conf.RaftProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** M2-11: a leader keeps the log that a follower still needs, and lets it go when it may not or need not. */
class KeptLogIT {
    @TempDir
    Path directory;

    private final TreeMap<String, String> written = new TreeMap<>();
    private int next;

    private HostCluster cluster(Consumer<RaftProperties> more) throws Exception {
        var cluster = new HostCluster(directory, 1, properties -> {
            HostCluster.installing(properties);
            properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, RatisPointNode.DEFAULT_KEPT_LOG_SILENCE.toMillis());
            more.accept(properties);
        });
        cluster.startAll();
        return cluster;
    }

    /** Several files of the log, and then a checkpoint of each voter that is there. */
    private void writeAndCheckpoint(HostCluster cluster, int except) throws Exception {
        cluster.fill(0, next, 60, 2_000, written);
        next += 60;
        for (int host = 0; host < HostCluster.HOSTS; host++) {
            if (host != except && cluster.hosts[host] != null) {
                cluster.node(host, 0).takeCheckpoint(30).orElseThrow();
            }
        }
    }

    private static long base(RatisPointNode node) {
        return node.publishedBase().orElseThrow().getIndex();
    }

    /** Whether the voter has removed its log up to its base, but for the file that the base is in. */
    private static boolean removed(RatisPointNode node) throws Exception {
        return node.keptLogBytes() == 0 && node.logStartIndex() > base(node) - 30;
    }

    @Test
    @Timeout(180)
    void aFollowerThatWasAwayForAShortTimeTakesNoImage() throws Exception {
        try (var cluster = cluster(properties -> {})) {
            int leader = cluster.awaitLeader(0, -1);
            int away = (leader + 1) % HostCluster.HOSTS;
            int other = (leader + 2) % HostCluster.HOSTS;
            writeAndCheckpoint(cluster, -1);
            cluster.awaitQuiet();
            cluster.isolate(away, 0);
            long confirmed = cluster.node(away, 0).logProgress().flushed();
            for (int round = 0; round < 3; round++) {
                writeAndCheckpoint(cluster, away);
            }
            // The leader is asked for its log only now, so that it had the time to remove too much.
            Thread.sleep(2_500);
            var leads = cluster.node(leader, 0);
            assertTrue(leads.logStartIndex() <= confirmed, "the follower's last entry is still there");
            assertTrue(leads.keptLogBytes() > 100_000, () -> "kept " + leads.keptLogBytes());
            cluster.await(() -> removed(cluster.node(other, 0)), "a voter that does not lead keeps nothing");
            cluster.heal(away, 0);
            cluster.await(() -> cluster.node(away, 0).logProgress().applied()
                    >= cluster.node(leader, 0).logProgress().applied(), "the follower catches up");
            assertEquals(0, cluster.node(away, 0).reloadsStarted(), "from the log alone");
            // Nothing is written any more.
            cluster.await(() -> removed(leads), "the log goes once the follower has it");
            cluster.requireAll(0, written);
        }
    }

    @Test
    @Timeout(180)
    void theLogOfASilentFollowerGoesWithoutAWrite() throws Exception {
        try (var cluster = cluster(properties -> properties.setLong(RatisPointNode.KEPT_LOG_SILENCE_KEY, 12_000))) {
            int leader = cluster.awaitLeader(0, -1);
            int away = (leader + 1) % HostCluster.HOSTS;
            writeAndCheckpoint(cluster, -1);
            cluster.isolate(away, 0);
            writeAndCheckpoint(cluster, away);
            var leads = cluster.node(leader, 0);
            cluster.await(() -> leads.keptLogBytes() > 0, "the leader keeps log");
            cluster.await(() -> removed(leads), "it goes after the time");
            cluster.heal(away, 0);
            writeAndCheckpoint(cluster, away);
            cluster.await(() -> cluster.node(away, 0).logProgress().applied()
                    >= cluster.node(leader, 0).logProgress().applied(), "the follower catches up");
            assertTrue(cluster.node(away, 0).reloadsStarted() > 0, "with an image");
            cluster.requireAll(0, written);
        }
    }

    @Test
    @Timeout(180)
    void keptLogGoesWhenSpaceIsLow() throws Exception {
        try (var cluster = cluster(properties -> {})) {
            int leader = cluster.awaitLeader(0, -1);
            int away = (leader + 1) % HostCluster.HOSTS;
            writeAndCheckpoint(cluster, -1);
            cluster.isolate(away, 0);
            writeAndCheckpoint(cluster, away);
            var leads = cluster.node(leader, 0);
            cluster.await(() -> leads.keptLogBytes() > 0, "the leader keeps log");
            var space = leads.storage();
            space.useProbe(() -> space.reserveBytes() + space.headroomBytes() + 100_000);
            cluster.await(() -> removed(leads), "more than half of the room is kept");
            cluster.heal(away, 0);
            writeAndCheckpoint(cluster, away);
            cluster.await(() -> cluster.node(away, 0).logProgress().applied()
                    >= cluster.node(leader, 0).logProgress().applied(), "the follower catches up");
            cluster.requireAll(0, written);
        }
    }

    /** The voter that led before removes what it kept, and the one that leads now serves the follower. */
    @Test
    @Timeout(180)
    void aLeaderThatStepsDownKeepsNothing() throws Exception {
        try (var cluster = cluster(properties -> {})) {
            int leader = cluster.awaitLeader(0, -1);
            int away = (leader + 1) % HostCluster.HOSTS;
            writeAndCheckpoint(cluster, -1);
            cluster.isolate(away, 0);
            writeAndCheckpoint(cluster, away);
            var led = cluster.node(leader, 0);
            cluster.await(() -> led.keptLogBytes() > 0, "the leader keeps log");
            cluster.heal(away, 0);
            // It may lose its leadership while it sends the log.
            cluster.isolate(leader, 0);
            int now = cluster.awaitLeader(0, leader);
            cluster.heal(leader, 0);
            cluster.await(() -> !led.division().getInfo().isLeader() && removed(led), "the old leader keeps nothing");
            writeAndCheckpoint(cluster, -1);
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                var node = cluster.node(host, 0);
                cluster.await(() -> node.logProgress().applied() >= cluster.node(now, 0).logProgress().applied(),
                        "every voter catches up");
            }
            cluster.requireAll(0, written);
        }
    }

    @Test
    @Timeout(180)
    void aRestartDoesNotCountTheKeptLog() throws Exception {
        try (var cluster = cluster(properties -> {})) {
            int leader = cluster.awaitLeader(0, -1);
            int away = (leader + 1) % HostCluster.HOSTS;
            writeAndCheckpoint(cluster, -1);
            cluster.isolate(away, 0);
            writeAndCheckpoint(cluster, away);
            writeAndCheckpoint(cluster, away);
            var leads = cluster.node(leader, 0);
            cluster.await(() -> leads.keptLogBytes() > 200_000, "the leader keeps log");
            long kept = leads.keptLogBytes();
            cluster.hosts[leader].close();
            cluster.hosts[leader] = null;
            Path voter = cluster.voterRoot(leader, 0);
            long all = PointDeadFollowerSpaceIT.logBytes(voter);
            long counted = RatisPointNode.logsIn(voter);
            assertTrue(all >= kept && counted <= all - kept, () -> all + " bytes of log, kept " + kept + ", counted " + counted);
            cluster.recover(leader);
            cluster.heal(away, 0);
            cluster.awaitLeader(0, -1);
            cluster.await(() -> cluster.node(leader, 0) != null && removed(cluster.node(leader, 0))
                    || cluster.node(leader, 0).division().getInfo().isLeader(), "it lets go, unless it leads again");
            writeAndCheckpoint(cluster, -1);
            cluster.awaitQuiet();
            cluster.requireAll(0, written);
        }
    }
}
