package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** A replacement while disks are full (M2B-04c). The free space that a voter sees comes from a probe. */
@Timeout(240)
class ReplaceFullDiskIT {
    private static final int A = 0;
    private static final int SPARE = HostCluster.SPARE;
    private static final long H = StorageSpace.DEFAULT_HEADROOM_BYTES;
    /**
     * What a voter without a log needs to start in the next group: its new store and what the end writes, beyond what the
     * other voter of the host may take. It is less than the reserve.
     */
    private static final long NEED = RocksPointStore.fixedGenerationBytes() + RocksPointStore.walBytes(StoreMemory.DEFAULTS)
            + H / 4;
    /** Enough for the small logs of these tests. */
    private static final long LOGS = 32L << 20;

    @TempDir
    Path directory;

    private final TreeMap<String, String> written = new TreeMap<>();
    private HostCluster cluster;
    private int leader;

    @BeforeEach
    void start() throws Exception {
        cluster = new HostCluster(directory, 2, properties -> {
            HostCluster.installing(properties);
            properties.setLong(RatisPointNode.REPLAY_DEBT_MAX_KEY, 256 << 10);
            properties.setLong(RatisPointNode.REPLAY_DEBT_READ_ALLOWANCE_KEY, 4 << 10);
            properties.setLong(RatisPointNode.LEADER_HANDOVER_AFTER_KEY, Duration.ofHours(1).toMillis());
        }, "m");
        cluster.startAll();
        cluster.fill(A, 1, 20, 500, written);
        cluster.awaitQuiet();
        cluster.openSpare();
        leader = cluster.awaitLeader(A, -1);
    }

    @AfterEach
    void stop() throws Exception {
        try {
            assertEquals(List.of(), cluster.processStops);
        } finally {
            cluster.close();
        }
    }

    /** Below the reserves of both voters of the host, so a leader refuses every request. */
    private void free(int host, long bytes) throws Exception {
        var space = cluster.node(host, A).storage();
        space.useProbe(() -> bytes);
        assertEquals(StorageSpace.Level.CRITICAL, space.sample());
    }

    private Succession replace(int gone, Duration limit) throws Exception {
        return cluster.hosts[SPARE].replace(cluster.voter(SPARE, A), cluster.groupId(A).getUuid(),
                cluster.id(gone).toString(), limit);
    }

    private void waitsForRoom(int gone, int... full) {
        var waits = assertThrows(Replacement.Unfinished.class, () -> replace(gone, Duration.ofSeconds(12)));
        for (int host : full) {
            assertTrue(waits.getMessage().contains(cluster.id(host) + "=has no room"), waits.getMessage());
        }
        for (int host = 0; host < 3; host++) {
            assertEquals(1, cluster.node(host, A).machine().membership().number());
        }
    }

    /** The leader has said that it has no room, and the limit ends {@code asked} looks at the clock later. */
    private void saysWhyWhereverTheLimitEnds(int gone, int asked) throws Exception {
        var said = new AtomicBoolean();
        cluster.node(leader, A).storage().useProbe(() -> {
            if (StackWalker.getInstance().walk(frames -> frames.anyMatch(
                    frame -> frame.getMethodName().equals("hasRoomForNextGroup")))) {
                said.set(true);
            }
            return NEED - 1;
        });
        var looks = new java.util.concurrent.atomic.AtomicInteger();
        var waits = assertThrows(Replacement.Unfinished.class, () -> cluster.hosts[SPARE].replace(cluster.voter(SPARE, A),
                cluster.groupId(A).getUuid(), cluster.id(gone).toString(),
                () -> said.get() && looks.incrementAndGet() >= asked));
        assertTrue(waits.getMessage().contains(cluster.id(leader) + "=has no room"), asked + ": " + waits.getMessage());
    }

    private void goesOn(int gone) throws Exception {
        var step = replace(gone, Duration.ofSeconds(60));
        assertEquals(2, step.number());
        assertTrue(step.voters().stream().noneMatch(voter -> voter.node().equals(cluster.id(gone).toString())));
        cluster.fill(A, 100, 5, 500, written);
        cluster.requireAll(A, written);
    }

    @Test
    void aLeaderWithAFullDiskEndsItsGroupAndLeaves() throws Exception {
        free(leader, 0);
        var refused = assertThrows(Exception.class, () -> cluster.node(leader, A).submit(
                new PointCommand.Get(ByteString.copyFromUtf8("a"))).get());
        assertTrue(refused.getCause() instanceof StorageSpace.SpaceLow, refused.toString());
        goesOn(leader);
    }

    /** With a full disk no checkpoint may be published, so the log grows until the leader takes nothing more. */
    @Test
    void aLeaderAtTheBoundOfItsReplayDebtEndsItsGroup() throws Exception {
        var failing = new AtomicBoolean(true);
        for (int host = 0; host < 3; host++) {
            cluster.node(host, A).onLocalCheckpointCut(cut -> {
                if (failing.get()) {
                    throw new StorageErrors.CheckFailed("Injected publication failure");
                }
            });
        }
        var key = ByteString.copyFromUtf8("a");
        var value = ByteString.copyFrom(new byte[2_000]);
        // Puts are held first, then everything else.
        untilHeld(i -> new PointCommand.Put(key, value, cluster.incarnation,
                PointFaultCluster.uuidV7(PointFaultCluster.NOW, 10_000 + i), PointFaultCluster.NOW));
        untilHeld(i -> new PointCommand.Get(key));
        var voter = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
        var node = cluster.node(leader, A);
        var step = cluster.replacing(node.machine().membership(), (leader + 1) % 3, SPARE, voter);
        assertEquals(PointResult.Ack.OK, node.submit(new PointCommand.Succeed(step)).get(20, TimeUnit.SECONDS));
        failing.set(false);
        cluster.await(() -> cluster.status(SPARE, A).state() == RatisPointHost.State.SERVING, "the new voter joins");
    }

    private void untilHeld(java.util.function.IntFunction<PointCommand> command) {
        var held = assertThrows(ExecutionException.class, () -> {
            for (int i = 0; i < 2_000; i++) {
                cluster.node(leader, A).submit(command.apply(i)).get(20, TimeUnit.SECONDS);
            }
        });
        assertTrue(held.getCause() instanceof ReplayDebt.Backlog, held.toString());
    }

    /** It could not start in the next group, so it is to get room or be replaced itself. */
    @Test
    void aFollowerWithAFullDiskIsReplacedButDoesNotStay() throws Exception {
        int full = (leader + 1) % 3;
        free(full, NEED - 1);
        waitsForRoom((leader + 2) % 3, full);
        goesOn(full);
    }

    @Test
    void withTwoFullDisksOneOfThemNeedsRoomFirst() throws Exception {
        int other = (leader + 1) % 3;
        free(leader, NEED - 1);
        free(other, 0);
        waitsForRoom((leader + 2) % 3, leader, other);
        waitsForRoom(other, leader);
        for (int asked = 1; asked <= 5; asked++) {
            saysWhyWhereverTheLimitEnds(other, asked);
        }
        // Still below the reserve.
        free(leader, NEED + LOGS);
        goesOn(other);
    }
}
