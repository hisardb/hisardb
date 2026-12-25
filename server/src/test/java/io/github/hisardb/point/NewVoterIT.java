package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The new voter of a range, the one that missed the end of its group, and the one that the next group does not name
 * (ADR 0014 decisions 3, 5 and 8, M2B-03d).
 */
@Timeout(300)
class NewVoterIT {
    private static final int A = 0;
    private static final int SPARE = HostCluster.SPARE;

    @TempDir
    Path directory;

    /** The new voter gets the state while the writes go on, and from then on the range can lose another node. */
    @Test
    void aPreparedVoterJoinsAndCounts() throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 20, 500, written);
            cluster.openSpare();
            var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            assertEquals(RatisPointHost.State.PREPARED, cluster.status(SPARE, A).state());
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            int other = (leader + 2) % 3;
            var step = cluster.replacing(membership(cluster, leader), gone, SPARE, id);
            var stop = new AtomicBoolean();
            var next = new AtomicInteger(100);
            var writer = CompletableFuture.runAsync(() -> {
                while (!stop.get()) {
                    try {
                        cluster.fill(A, next.getAndIncrement(), 1, 500, written);
                    } catch (Exception failed) {
                        throw new AssertionError(failed);
                    }
                }
            });
            submit(cluster, step);
            for (int host : List.of(leader, other, SPARE)) {
                awaitServing(cluster, host, step);
            }
            stop.set(true);
            writer.get(60, TimeUnit.SECONDS);
            cluster.await(() -> cluster.status(gone, A).state() == RatisPointHost.State.ENDED, "the third voter ended");

            // Only with the vote and the log of the new one.
            cluster.hosts[leader].close();
            cluster.hosts[leader] = null;
            cluster.fill(A, 10_000, 20, 500, written);
            cluster.requireAll(A, written);

            // All again. The one that is not named keeps what it has, and learns of the end again if it has to.
            for (int host : List.of(gone, other, SPARE)) {
                cluster.hosts[host].close();
            }
            for (int host = 0; host <= SPARE; host++) {
                cluster.recover(host);
            }
            for (int host : List.of(leader, other, SPARE)) {
                awaitServing(cluster, host, step);
            }
            cluster.fill(A, 20_000, 5, 500, written);
            cluster.requireAll(A, written);
            cluster.await(() -> cluster.status(gone, A).state() == RatisPointHost.State.ENDED, "it knows the end again");
            assertTrue(Files.exists(cluster.voterRoot(gone, A)));
            assertFalse(Files.exists(cluster.rangeRoot(SPARE, A).resolve(RangeDirectory.WAITING)));
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** It may restart before it is named, and at each step of its joining. */
    @ParameterizedTest
    @EnumSource(value = RatisPointHost.Step.class, names = {"FILLED", "LEFT", "MOVED"})
    void aNewVoterThatClosesAtAStepJoins(RatisPointHost.Step at) throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            var closing = new CompletableFuture<Void>();
            var once = new AtomicBoolean();
            cluster.steps = (host, step) -> {
                if (host == SPARE && step == at && once.compareAndSet(false, true)) {
                    CompletableFuture.runAsync(() -> {
                        try {
                            cluster.hosts[SPARE].close();
                            closing.complete(null);
                        } catch (Throwable failed) {
                            closing.completeExceptionally(failed);
                        }
                    });
                    // The close has begun, and waits for this step.
                    Thread.sleep(100);
                }
            };
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 20, 500, written);
            cluster.openSpare();
            var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            cluster.hosts[SPARE].close();
            cluster.recover(SPARE);
            assertEquals(RatisPointHost.State.PREPARED, cluster.status(SPARE, A).state());
            int leader = cluster.awaitLeader(A, -1);
            var step = cluster.replacing(membership(cluster, leader), (leader + 1) % 3, SPARE, id);
            submit(cluster, step);
            closing.get(60, TimeUnit.SECONDS);
            cluster.recover(SPARE);
            awaitServing(cluster, SPARE, step);
            loseOneAndWrite(cluster, leader, written);
        }
    }

    /** The first source fails in the middle of a file, so the state comes from the other one. */
    @Test
    void aSourceThatGoesAwayIsReplaced() throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 20, 500, written);
            cluster.openSpare();
            var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            cluster.hosts[SPARE].close();
            cluster.hosts[SPARE] = null;
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            var step = cluster.replacing(membership(cluster, leader), gone, SPARE, id);
            submit(cluster, step);
            for (int host : List.of(leader, (leader + 2) % 3)) {
                awaitServing(cluster, host, step);
            }
            cluster.fill(A, 100, 20, 500, written);
            int first = host(cluster, step.voters().getFirst().node());
            var asked = new AtomicBoolean();
            cluster.node(first, A).onTransferChunk((file, offset) -> {
                asked.set(true);
                throw new StorageErrors.CheckFailed("the source goes away");
            });
            cluster.recover(SPARE);
            awaitServing(cluster, SPARE, step);
            assertTrue(asked.get());
            // The source stops for good, also as a voter.
            loseOneAndWrite(cluster, first, written);
        }
    }

    /**
     * A voter was away while its range went through two steps. The second one names it or does not. The new voter of the
     * second step is on a node that had one in the first group and lost its disk.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aVoterReturnsAfterSeveralSteps(boolean named) throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 20, 500, written);
            cluster.awaitQuiet();
            int leader = cluster.awaitLeader(A, -1);
            int lost = (leader + 1) % 3;
            int away = (leader + 2) % 3;
            cluster.openSpare();
            var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            cluster.hosts[away].close();
            cluster.hosts[away] = null;
            var step = cluster.replacing(membership(cluster, leader), lost, SPARE, id);
            submit(cluster, step);
            awaitServing(cluster, leader, step);
            awaitServing(cluster, SPARE, step);
            cluster.fill(A, 100, 20, 500, written);

            cluster.hosts[lost].close();
            CheckpointStage.deleteTree(cluster.hostRoot(lost));
            Files.createDirectories(cluster.hostRoot(lost));
            cluster.openHost(lost);
            var again = cluster.hosts[lost].prepare(cluster.voter(lost, A));
            var second = cluster.replacing(step.membership(), named ? SPARE : away, lost, again);
            submit(cluster, second);
            var others = named ? List.of(leader, lost) : List.of(leader, lost, SPARE);
            for (int host : others) {
                awaitServing(cluster, host, second);
            }
            cluster.fill(A, 200, 20, 500, written);
            cluster.await(() -> !Files.exists(cluster.voterRoot(leader, A)), "the first group is deleted");

            cluster.recover(away);
            if (named) {
                awaitServing(cluster, away, second);
                assertFalse(Files.exists(cluster.rangeRoot(away, A).resolve("group-2")), "it was never in the second");
                cluster.await(() -> !Files.exists(cluster.voterRoot(away, A)), "its first group is deleted");
                loseOneAndWrite(cluster, leader, written);
            } else {
                cluster.await(() -> cluster.status(away, A).state() == RatisPointHost.State.ENDED, "it hears of the end");
                assertTrue(Files.exists(cluster.voterRoot(away, A)), "it keeps what it has");
                cluster.requireAll(A, written);
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** A node that lost its disk and was prepared once more is not the voter that the step names. */
    @Test
    void aVoterWithAnotherIdDoesNotJoin() throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 20, 500, written);
            cluster.openSpare();
            var first = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            cluster.hosts[SPARE].close();
            CheckpointStage.deleteTree(cluster.hostRoot(SPARE));
            cluster.openSpare();
            var second = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            assertFalse(first.equals(second));
            int leader = cluster.awaitLeader(A, -1);
            var step = cluster.replacing(membership(cluster, leader), (leader + 1) % 3, SPARE, first);
            submit(cluster, step);
            awaitServing(cluster, leader, step);
            awaitServing(cluster, (leader + 2) % 3, step);
            cluster.fill(A, 100, 20, 500, written);
            // Several rounds of its questions.
            Thread.sleep(3_000);
            assertEquals(RatisPointHost.State.PREPARED, cluster.status(SPARE, A).state());
            assertNull(cluster.node(SPARE, A));
            assertFalse(Files.exists(cluster.rangeRoot(SPARE, A).resolve("group-2")));
            cluster.requireAll(A, written);

            // A step that names it replaces the voter that is lost.
            var repaired = cluster.replacing(step.membership(), SPARE, SPARE, second);
            submit(cluster, repaired);
            awaitServing(cluster, SPARE, repaired);
            loseOneAndWrite(cluster, leader, written);
        }
    }

    /** The base of a voter that missed the end is damaged, its log cannot help, and nobody of the old group is left. */
    @Test
    void aVoterThatCannotStartInItsOldGroupJoinsTheNewOne() throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 60, 1_000, written);
            cluster.awaitQuiet();
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            int away = (leader + 2) % 3;
            cluster.node(away, A).takeCheckpoint(30).orElseThrow();
            cluster.openSpare();
            var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            cluster.hosts[away].close();
            cluster.hosts[away] = null;
            var step = cluster.replacing(membership(cluster, leader), gone, SPARE, id);
            submit(cluster, step);
            long ended = System.nanoTime();
            awaitServing(cluster, leader, step);
            long took = (System.nanoTime() - ended) / 1_000_000;
            System.out.println("M2B-03d the leader went on without a dead voter after " + took + " ms");
            assertTrue(took < 20_000, "nobody waits 30 s for a voter that does not answer: " + took + " ms");
            awaitServing(cluster, SPARE, step);
            cluster.fill(A, 100, 20, 500, written);
            cluster.hosts[gone].close();
            cluster.hosts[gone] = null;
            Path pointer = cluster.voterRoot(away, A).resolve(BaseRebuild.ROOT).resolve(CheckpointPublisher.POINTER);
            byte[] bytes = Files.readAllBytes(pointer);
            bytes[bytes.length / 2] ^= 1;
            Files.write(pointer, bytes);

            cluster.recover(away);
            awaitServing(cluster, away, step);
            loseOneAndWrite(cluster, leader, written);
        }
    }

    /** It had fixed the three first voters and not begun when the others did, and its group ended without it. */
    @Test
    void aFirstVoterThatNeverBeganJoinsTheNextGroup() throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                Files.createDirectories(cluster.hostRoot(host));
                cluster.openHost(host);
            }
            // It still answers the others from then on, but nobody answers it.
            cluster.hosts[2].onFounding(step -> {
                if (Files.exists(cluster.voterRoot(2, A).resolve(RangeDirectory.VOTERS))) {
                    cluster.muted.add(A + cluster.id(2).toString());
                }
            });
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                for (int group = 0; group < 2; group++) {
                    cluster.hosts[host].found(cluster.voter(host, group));
                }
            }
            for (int host = 0; host < 2; host++) {
                int begins = host;
                cluster.await(() -> cluster.status(begins, A).state() == RatisPointHost.State.SERVING, "the others begin");
            }
            assertEquals(RatisPointHost.State.FOUNDING, cluster.status(2, A).state());
            cluster.hosts[2].close();
            cluster.hosts[2] = null;
            cluster.muted.clear();
            var written = new TreeMap<String, String>();
            // A group does not begin before all three voters run, so only this way around that check leads here.
            cluster.await(() -> {
                for (int host = 0; host < 2; host++) {
                    var node = cluster.node(host, A);
                    try {
                        node.propose(new PointCommand.Bootstrap(cluster.incarnation, PointFaultCluster.NOW,
                                node.clusterProfile())).get(1, TimeUnit.SECONDS);
                        return true;
                    } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException other) {
                        // The other one may lead.
                    }
                }
                return false;
            }, "the group begins");
            cluster.fill(A, 1, 20, 500, written);
            cluster.openSpare();
            var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            int leader = cluster.awaitLeader(A, -1);
            int gone = 1 - leader;
            var step = cluster.replacing(membership(cluster, leader), gone, SPARE, id);
            submit(cluster, step);
            awaitServing(cluster, leader, step);
            awaitServing(cluster, SPARE, step);
            // It would still say that the first group has begun.
            cluster.hosts[gone].close();
            cluster.hosts[gone] = null;
            cluster.recover(2);
            assertEquals(RatisPointHost.State.FOUNDING, cluster.status(2, A).state());
            awaitServing(cluster, 2, step);
            loseOneAndWrite(cluster, leader, written);
        }
    }

    /** The voter fails and must restart while it waits for the state, and the first fetch comes to nothing. */
    @Test
    void aVoterThatFailsWhileItFetchesRestarts() throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 20, 500, written);
            cluster.awaitQuiet();
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            int away = (leader + 2) % 3;
            cluster.openSpare();
            var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
            cluster.hosts[away].close();
            cluster.hosts[away] = null;
            var step = cluster.replacing(membership(cluster, leader), gone, SPARE, id);
            submit(cluster, step);
            var release = new java.util.concurrent.CountDownLatch(1);
            var asked = new java.util.concurrent.CountDownLatch(1);
            var failed = new AtomicBoolean();
            for (int host : List.of(leader, SPARE)) {
                awaitServing(cluster, host, step);
            }
            for (int host : List.of(leader, SPARE)) {
                cluster.node(host, A).onTransferChunk((file, offset) -> {
                    asked.countDown();
                    try {
                        release.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        throw new IOException(interrupted);
                    }
                    if (!failed.get()) {
                        throw new StorageErrors.CheckFailed("the source goes away");
                    }
                });
            }
            cluster.recover(away);
            assertTrue(asked.await(60, TimeUnit.SECONDS), "it fetches the state");
            assertEquals(RatisPointHost.State.MOVING, cluster.status(away, A).state());
            var fenced = new ConcurrentHashMap<Integer, Boolean>();
            cluster.steps = (host, now) -> fenced.put(host, true);
            cluster.node(away, A).machine().failStopDivision("test", null);
            // Its restart finds the voter on its way to the next group and leaves it alone.
            Thread.sleep(500);
            assertEquals(RatisPointHost.State.MOVING, cluster.status(away, A).state());
            release.countDown();
            cluster.await(() -> fenced.containsKey(away), "the voter restarts although it got nothing");
            failed.set(true);
            awaitServing(cluster, away, step);
            loseOneAndWrite(cluster, leader, written);
        }
    }

    private static Membership membership(HostCluster cluster, int host) {
        return cluster.node(host, A).machine().membership();
    }

    private static int host(HostCluster cluster, String node) {
        for (int host = 0; host <= SPARE; host++) {
            if (cluster.id(host).toString().equals(node)) {
                return host;
            }
        }
        throw new AssertionError(node);
    }

    /** Without {@code lost} every write needs the voter that came last. */
    private static void loseOneAndWrite(HostCluster cluster, int lost, Map<String, String> written) throws Exception {
        cluster.hosts[lost].close();
        cluster.hosts[lost] = null;
        cluster.fill(A, 50_000, 10, 500, written);
        cluster.requireAll(A, written);
        assertEquals(List.of(), cluster.processStops);
    }

    private static void submit(HostCluster cluster, Succession step) throws Exception {
        assertEquals(PointResult.Ack.OK, cluster.node(cluster.awaitLeader(A, -1), A)
                .submit(new PointCommand.Succeed(step)).get(20, TimeUnit.SECONDS));
    }

    private static void awaitServing(HostCluster cluster, int host, Succession step) throws Exception {
        cluster.await(() -> {
            var node = cluster.node(host, A);
            return node != null && node.machine().membership().equals(step.membership())
                    && cluster.status(host, A).state() == RatisPointHost.State.SERVING;
        }, "host " + host + " serves in the group " + step.number());
    }
}
