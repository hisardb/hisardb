package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The voters that stay go on in the next group of their range (ADR 0014 decisions 5 and 8, M2B-03c). */
@Timeout(300)
class NextGroupIT {
    /** The group that ends, and one that must not notice. */
    private static final int A = 0;
    private static final int B = 1;

    @TempDir
    Path directory;

    /** Two voters serve without the third one, which does not exist yet, and nothing that was acknowledged is lost. */
    @Test
    void twoVotersGoOnWithoutTheNewOne() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            long begun = System.nanoTime();
            cluster.steps = (host, step) -> System.out.println("M2B-03c host " + host + " " + step + " at "
                    + (System.nanoTime() - begun) / 1_000_000 + " ms");
            cluster.startAll();
            cluster.put(B, "z", "in B", 1);
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            int other = (leader + 2) % 3;
            var step = cluster.replacing(cluster.node(leader, A).machine().membership(), cluster.id(gone).toString());
            var written = new ConcurrentSkipListMap<String, String>();
            var stop = new AtomicBoolean();
            var sequence = new AtomicInteger(1_000);
            var pause = new AtomicLong();
            var writers = new ArrayList<CompletableFuture<Void>>();
            for (int w = 0; w < 4; w++) {
                writers.add(CompletableFuture.runAsync(() -> {
                    long last = System.nanoTime();
                    while (!stop.get()) {
                        int number = sequence.incrementAndGet();
                        try {
                            cluster.put(A, "a-" + number, "v" + number, number);
                        } catch (Exception failed) {
                            throw new AssertionError(failed);
                        }
                        written.put("a-" + number, "v" + number);
                        long now = System.nanoTime();
                        pause.accumulateAndGet(now - last, Math::max);
                        last = now;
                    }
                }));
            }
            cluster.await(() -> written.size() > 200, "the writers run");
            assertEquals(PointResult.Ack.OK, cluster.node(leader, A).submit(new PointCommand.Succeed(step))
                    .get(20, TimeUnit.SECONDS));
            for (int host : List.of(leader, other)) {
                cluster.await(() -> serves(cluster, host, step), "host " + host + " serves in the next group");
            }
            int before = written.size();
            cluster.await(() -> written.size() > before + 200, "the writers go on");
            stop.set(true);
            for (var writer : writers) {
                writer.get(60, TimeUnit.SECONDS);
            }
            System.out.println("M2B-03c longest write " + pause.get() / 1_000_000 + " ms, " + written.size() + " writes");
            cluster.requireAll(A, written);

            // A repeated mutation from before the end is known and changes nothing.
            var first = written.firstEntry();
            cluster.put(A, first.getKey(), first.getValue(), Integer.parseInt(first.getKey().substring(2)));
            for (int host : List.of(leader, other)) {
                cluster.await(() -> !Files.exists(cluster.voterRoot(host, A)), "the old group is deleted");
                assertTrue(Files.exists(cluster.rangeRoot(host, A).resolve("group-2")));
            }
            assertTrue(Files.exists(cluster.voterRoot(gone, A)), "the third voter keeps what it has");

            for (int host = 0; host < HostCluster.HOSTS; host++) {
                cluster.hosts[host].close();
            }
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                cluster.recover(host);
            }
            for (int host : List.of(leader, other)) {
                cluster.await(() -> serves(cluster, host, step), "host " + host + " serves again");
            }
            cluster.put(A, "after-the-restart", "v", 9);
            written.put("after-the-restart", "v");
            cluster.requireAll(A, written);
            cluster.requireAll(B, new TreeMap<>(Map.of("z", "in B")));
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /**
     * The voter that does not go on is dead, and the leader cannot tell the follower that the last entry is committed
     * until it has prepared the next group. It must not leave the follower alone.
     */
    @Test
    void theLeaderDoesNotLeaveAVoterThatDoesNotKnowTheEnd() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            var last = new AtomicLong(Long.MAX_VALUE);
            var flushed = new AtomicInteger();
            var leading = new AtomicInteger(-1);
            cluster.onLogFlush(A, index -> {
                // The leader, then the follower, whose answer still reaches the leader.
                if (index >= last.get() && flushed.incrementAndGet() == 2) {
                    cluster.muted.add(A + cluster.id(leading.get()).toString());
                }
            });
            var knew = new java.util.concurrent.ConcurrentHashMap<Integer, Long>();
            cluster.steps = (host, step) -> {
                if (step == RatisPointHost.Step.ENDED) {
                    knew.put(host, System.nanoTime());
                }
                if (step == RatisPointHost.Step.FILLED && host == leading.get()) {
                    knew.put(-1, (long) knew.size());
                    Thread.ofPlatform().daemon().start(() -> {
                        try {
                            Thread.sleep(200);
                        } catch (InterruptedException stopped) {
                            return;
                        }
                        cluster.muted.clear();
                    });
                }
            };
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 20, 100, written);
            cluster.awaitQuiet();
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            int other = (leader + 2) % 3;
            leading.set(leader);
            var node = cluster.node(leader, A);
            var step = cluster.replacing(node.machine().membership(), cluster.id(gone).toString());
            cluster.hosts[gone].close();
            cluster.hosts[gone] = null;
            last.set(cluster.settled(node) + 1);
            assertEquals(PointResult.Ack.OK, node.submit(new PointCommand.Succeed(step)).get(20, TimeUnit.SECONDS));
            for (int host : List.of(leader, other)) {
                cluster.await(() -> serves(cluster, host, step), "host " + host + " serves in the next group");
            }
            System.out.println("M2B-03c the follower knew the end when the leader was ready: " + (knew.get(-1) > 1));
            // It has heard of the step from the leader meanwhile. That is no reason to leave it, or it would copy a state
            // that it has already.
            assertTrue(knew.containsKey(other), "the follower learned the end in its own group");
            cluster.fill(A, 100, 5, 100, written);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** An instance that fails on its way out is replaced at once. */
    @Test
    void anInstanceThatFailsOnItsWayOutHoldsNothingUp() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            var ended = new java.util.concurrent.ConcurrentHashMap<Integer, Long>();
            cluster.steps = (host, step) -> {
                if (step == RatisPointHost.Step.ENDED && ended.putIfAbsent(host, System.nanoTime()) == null) {
                    cluster.node(host, A).machine().failStopDivision("test", new IllegalStateException("on its way out"));
                }
            };
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 20, 100, written);
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            var step = cluster.replacing(cluster.node(leader, A).machine().membership(), cluster.id(gone).toString());
            submit(cluster, step);
            for (int host : List.of(leader, (leader + 2) % 3)) {
                cluster.await(() -> serves(cluster, host, step), "host " + host + " serves in the next group");
                long took = (System.nanoTime() - ended.get(host)) / 1_000_000;
                System.out.println("M2B-03c a failed instance was replaced after " + took + " ms");
                assertTrue(took < 30_000, "it took " + took + " ms");
            }
            cluster.fill(A, 100, 5, 100, written);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** A second step follows the first one, and only the directory of the newest group stays. */
    @Test
    void oneStepFollowsAnother() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 20, 100, written);
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            var staying = List.of(leader, (leader + 2) % 3);
            var step = cluster.replacing(cluster.node(leader, A).machine().membership(), cluster.id(gone).toString());
            var old = staying.stream().map(host -> cluster.node(host, A)).toList();
            submit(cluster, step);
            for (int host : staying) {
                cluster.await(() -> serves(cluster, host, step), "host " + host + " serves in the next group");
            }
            // The instances that left ask for a restart too late. That concerns nobody.
            var now = staying.stream().map(host -> cluster.node(host, A)).toList();
            old.forEach(left -> left.machine().failStopDivision("test", null));
            Thread.sleep(500);
            assertEquals(now, staying.stream().map(host -> cluster.node(host, A)).toList(), "the new instances stay");
            cluster.fill(A, 100, 20, 100, written);
            var voters = new ArrayList<>(step.voters().subList(0, 2));
            voters.add(new Succession.Voter("another-new-node", VoterId.draw(), NodePlaces.address("another-new-node")));
            var next = new Succession(step.rangeId(), step.successor(), java.util.UUID.randomUUID(), 3, voters,
                    voters.getFirst().node());
            submit(cluster, next);
            for (int host : staying) {
                cluster.await(() -> serves(cluster, host, next), "host " + host + " serves in the third group");
            }
            cluster.fill(A, 200, 20, 100, written);
            cluster.requireAll(A, written);
            for (int host : staying) {
                cluster.await(() -> !Files.exists(cluster.voterRoot(host, A))
                        && !Files.exists(cluster.rangeRoot(host, A).resolve("group-2")), "the old groups are deleted");
                assertTrue(Files.exists(cluster.rangeRoot(host, A).resolve("group-3")));
            }

            // The third node lost its disk, and somebody asks it for a founding.
            cluster.hosts[gone].close();
            CheckpointStage.deleteTree(cluster.hostRoot(gone));
            var refused = org.junit.jupiter.api.Assertions.assertThrows(StorageErrors.CheckFailed.class,
                    () -> cluster.start(gone));
            assertTrue(refused.getMessage().contains("has gone on in the group 3 with voters on"), refused.getMessage());
            assertFalse(Files.exists(cluster.rangeRoot(gone, A).resolve(RangeDirectory.RECORD)), "nothing is founded");
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** Both hosts that go on are closed at a step, and started again. */
    @ParameterizedTest
    @EnumSource(value = RatisPointHost.Step.class, names = {"ENDED", "FILLED", "LEFT", "MOVED"})
    void hostsThatCloseAtAStepGoOn(RatisPointHost.Step at) throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            var closing = new java.util.concurrent.ConcurrentHashMap<Integer, CompletableFuture<Void>>();
            cluster.steps = (host, step) -> {
                if (step == at) {
                    closing.computeIfAbsent(host, h -> CompletableFuture.runAsync(() -> {
                        try {
                            cluster.hosts[h].close();
                        } catch (java.io.IOException failed) {
                            throw new java.io.UncheckedIOException(failed);
                        }
                    }));
                    // The close has begun, and waits for this step.
                    Thread.sleep(100);
                }
            };
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 20, 500, written);
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            var staying = List.of(leader, (leader + 2) % 3);
            var step = cluster.replacing(cluster.node(leader, A).machine().membership(), cluster.id(gone).toString());
            submit(cluster, step);
            for (int host : staying) {
                cluster.await(() -> closing.containsKey(host), "host " + host + " gets to " + at);
                closing.get(host).get(60, TimeUnit.SECONDS);
            }
            cluster.steps = (host, step2) -> {};
            for (int host : staying) {
                cluster.recover(host);
            }
            for (int host : staying) {
                cluster.await(() -> serves(cluster, host, step), "host " + host + " serves in the next group");
            }
            cluster.fill(A, 100, 5, 100, written);
            cluster.requireAll(A, written);
            for (int host : staying) {
                cluster.await(() -> !Files.exists(cluster.voterRoot(host, A)), "the old group is deleted");
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** As long as the next group has committed nothing, the voter that is in it may have the only copy of the state. */
    @Test
    void theOldGroupStaysUntilTheNextOneHasCommitted() throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 20, 500, written);
            cluster.awaitQuiet();
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            int away = (leader + 2) % 3;
            var step = cluster.replacing(cluster.node(leader, A).machine().membership(), cluster.id(gone).toString());
            cluster.hosts[away].close();
            cluster.hosts[away] = null;
            submit(cluster, step);
            cluster.await(() -> serves(cluster, leader, step), "the leader goes on alone");
            Thread.sleep(3_000);
            assertTrue(Files.exists(cluster.voterRoot(leader, A)), "the first group is still here");
            // It learns the end from the voter that is not named, and then the next group has its majority.
            cluster.recover(away);
            cluster.fill(A, 100, 5, 100, written);
            cluster.await(() -> !Files.exists(cluster.voterRoot(leader, A)), "the first group is deleted");
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The voters' own images hold the end, so the step needs nothing of the old group, whose logs are gone. */
    @Test
    void anUnfinishedStepDoesNotNeedTheOldLog() throws Exception {
        try (var cluster = new HostCluster(directory, 2, HostCluster::installing, "m")) {
            cluster.stayInEndedGroups = true;
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(A, 1, 20, 500, written);
            int leader = cluster.awaitLeader(A, -1);
            int gone = (leader + 1) % 3;
            var staying = List.of(leader, (leader + 2) % 3);
            var step = cluster.replacing(cluster.node(leader, A).machine().membership(), cluster.id(gone).toString());
            submit(cluster, step);
            for (int host : staying) {
                cluster.await(() -> cluster.node(host, A).health().reason().contains("has ended"), "it applied the end");
                cluster.node(host, A).takeCheckpoint(30).orElseThrow();
            }
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                cluster.hosts[host].close();
                cluster.hosts[host] = null;
            }
            cluster.stayInEndedGroups = false;
            for (int host : staying) {
                CheckpointStage.deleteTree(cluster.voterRoot(host, A).resolve("raft"));
                cluster.recover(host);
            }
            for (int host : staying) {
                cluster.await(() -> serves(cluster, host, step), "host " + host + " serves in the next group");
            }
            cluster.fill(A, 100, 5, 100, written);
            cluster.requireAll(A, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The process of a voter dies at every step. The next one goes on, and its vote is needed from then on. */
    @ParameterizedTest
    @ValueSource(strings = {"ENDED", "FILLED", "LEFT", "MOVED", "FORGOTTEN"})
    void aProcessKilledAtAStepGoesOn(String dieAt) throws Exception {
        try (var cluster = new HostCluster(directory.resolve("cluster"), 2, HostCluster::installing, "m");
                var child = PointHostProcess.start(cluster, 2, directory("first"), false, dieAt)) {
            cluster.start(0);
            cluster.start(1);
            child.awaitFile("ready");
            var written = new TreeMap<String, String>();
            for (int group = 0; group < 2; group++) {
                cluster.awaitLeader(group, -1);
                cluster.awaitConfigured(2, group);
            }
            cluster.fill(A, 1, 20, 500, written);
            // The parent cannot ask the child for its voter ID, but every voter of the group knows it.
            var step = cluster.replacing(cluster.node(0, A).machine().membership(), cluster.id(1).toString());
            submit(cluster, step);
            assertEquals(PointHostProcess.Child.KILLED, child.awaitDeath(), child::consoleOrFailure);
            try (var again = PointHostProcess.start(cluster, 2, directory("second"), true, "NEVER")) {
                again.awaitFile("ready");
                try {
                    cluster.await(() -> serves(cluster, 0, step), "host 0 serves in the next group");
                    cluster.fill(A, 100, 5, 100, written);
                    cluster.requireAll(A, written);
                    cluster.await(() -> !Files.exists(cluster.voterRoot(2, A)), "the old group is deleted");
                } catch (AssertionError failed) {
                    throw new AssertionError("The child: " + again.consoleOrFailure(), failed);
                }
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }

    private Path directory(String name) throws java.io.IOException {
        Files.createDirectories(directory.resolve("cluster"));
        return directory.resolve(name);
    }

    /** Proposes the step to whoever leads. */
    private static void submit(HostCluster cluster, Succession step) throws Exception {
        assertEquals(PointResult.Ack.OK, cluster.node(cluster.awaitLeader(A, -1), A)
                .submit(new PointCommand.Succeed(step)).get(20, TimeUnit.SECONDS));
    }

    private static boolean serves(HostCluster cluster, int host, Succession step) {
        var node = cluster.node(host, A);
        return node != null && node.machine().membership().equals(step.membership())
                && cluster.status(host, A).state() == RatisPointHost.State.SERVING;
    }
}
