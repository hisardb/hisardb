package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The founding of ranges by three hosts, and a host that lost its disk (ADR 0014 decisions 3 and 4). */
@Timeout(180)
class FoundingIT {
    @TempDir
    Path directory;

    private static String failure(HostCluster cluster, int host, int group) {
        return String.valueOf(cluster.status(host, group).failure());
    }

    private static void close(HostCluster cluster, int host) throws Exception {
        cluster.hosts[host].close();
        cluster.hosts[host] = null;
    }

    @Test
    void twoVotersDoNotStartWithoutTheThirdAndARestartGoesOn() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.start(0);
            cluster.start(1);
            cluster.await(() -> failure(cluster, 0, 0).contains("waits for the voters on point-2"), "host 0 waits");
            Thread.sleep(1_000);
            for (int host = 0; host < 2; host++) {
                assertEquals(RatisPointHost.State.FOUNDING, cluster.status(host, 0).state());
                assertNull(cluster.node(host, 0));
            }
            close(cluster, 1);
            cluster.recover(1);
            assertEquals(RatisPointHost.State.FOUNDING, cluster.status(1, 0).state());

            cluster.start(2);
            for (int group = 0; group < 2; group++) {
                var written = new TreeMap<String, String>();
                cluster.awaitLeader(group, -1);
                cluster.fill(group, 1, 5, 50, written);
                cluster.requireAll(group, written);
            }
            int leader = cluster.awaitLeader(0, -1);
            var begun = assertThrows(StorageErrors.CheckFailed.class,
                    () -> cluster.hosts[leader].abandonFounding(cluster.voter(leader, 0), true));
            assertTrue(begun.getMessage().contains("has begun"), begun.getMessage());
            assertNotNull(cluster.node(leader, 0), "it serves on");
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /**
     * A host whose disk was replaced comes back under its name. It gets no voter by itself, and also if the operator asks
     * for a founding by mistake, its voter never votes: the others know another one.
     */
    @Test
    void aHostWithALostDiskNeverVotesAgain() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.startAll();
            var written = new TreeMap<String, String>();
            cluster.fill(0, 1, 5, 50, written);
            close(cluster, 2);
            for (int group = 0; group < 2; group++) {
                CheckpointStage.deleteTree(cluster.rangeRoot(2, group));
            }
            var refused = assertThrows(StorageErrors.CheckFailed.class, () -> cluster.recover(2));
            assertTrue(refused.getMessage().contains("has no voter of the range"), refused.getMessage());
            assertTrue(Files.notExists(cluster.rangeRoot(2, 0)));
            close(cluster, 2);

            cluster.start(2);
            cluster.await(() -> failure(cluster, 2, 0).contains("has begun"), "the others have begun with another one");
            // Only one of the old voters is left. With a vote of the new one it would lead.
            int leader = cluster.awaitLeader(0, -1);
            cluster.fill(0, 10, 3, 50, written);
            close(cluster, leader);
            Thread.sleep(5_000);
            assertNull(cluster.node(2, 0));
            int left = 1 - leader;
            assertTrue(!cluster.node(left, 0).isLeader(), "no majority without the lost voter");
            cluster.hosts[2].abandonFounding(cluster.voter(2, 0), false);
            cluster.recover(leader);
            cluster.awaitLeader(0, 2);
            cluster.requireAll(0, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The voters of a founding that was thrown away had lower terms, so nobody takes a late message of theirs. */
    @Test
    void aFoundingBeginsInItsOwnTermsAlsoAfterARestart() throws Exception {
        long first = ClusterMark.firstTerm(ClusterMark.Number.after(null, "a"));
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                Files.createDirectories(cluster.hostRoot(host));
                cluster.openHost(host);
                cluster.hosts[host].beginIn(first);
                for (int group = 0; group < 2; group++) {
                    cluster.hosts[host].found(cluster.voter(host, group));
                }
            }
            var written = new TreeMap<String, String>();
            for (int group = 0; group < 2; group++) {
                int leader = cluster.awaitLeader(group, -1);
                long term = cluster.node(leader, group).currentTerm();
                assertTrue(term > first && term < first + 1_000, "term " + term);
            }
            cluster.fill(0, 1, 5, 50, written);
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                cluster.awaitConfigured(host, 0);
                cluster.node(host, 0).takeCheckpoint(30);
            }
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                close(cluster, host);
            }
            // It is durable, and a later start needs no setting.
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                cluster.recover(host);
            }
            int leader = cluster.awaitLeader(0, -1);
            assertTrue(cluster.node(leader, 0).currentTerm() > first);
            cluster.requireAll(0, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    private static void foundIn(HostCluster cluster, int host, long term) throws Exception {
        cluster.hosts[host].beginIn(term);
        for (int group = 0; group < 2; group++) {
            cluster.hosts[host].found(cluster.voter(host, group));
        }
    }

    /**
     * Each voter is thrown away in another state: one leads or follows, one waits in the founding, one is not open. The
     * others go on meanwhile, and nothing of the first founding is left in the second one.
     */
    @Test
    void aFoundingIsThrownAwayInAnyStateAndASecondOneBeginsFromNothing() throws Exception {
        long first = ClusterMark.firstTerm(new ClusterMark.Number(1, "a", new java.util.UUID(0, 1)));
        long second = ClusterMark.firstTerm(new ClusterMark.Number(2, "a", new java.util.UUID(0, 1)));
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                Files.createDirectories(cluster.hostRoot(host));
                cluster.openHost(host);
            }
            foundIn(cluster, 0, first);
            foundIn(cluster, 1, first);
            cluster.await(() -> failure(cluster, 0, 0).contains("waits for the voters on point-2"), "host 0 waits");
            for (int group = 0; group < 2; group++) {
                cluster.hosts[0].throwAwayFounding(cluster.voter(0, group));
                cluster.hosts[2].throwAwayFounding(cluster.voter(2, group));
                assertTrue(Files.notExists(cluster.voter(2, group).directory()), "there was nothing to throw away");
            }
            // The one that waited has fixed nothing yet, so it goes on with the new ones.
            foundIn(cluster, 0, first);
            foundIn(cluster, 2, first);
            var old = List.of(new TreeMap<String, String>(), new TreeMap<String, String>());
            for (int group = 0; group < 2; group++) {
                cluster.awaitLeader(group, -1);
                cluster.fill(group, 1, 5, 50, old.get(group));
                cluster.requireAll(group, old.get(group));
            }
            close(cluster, 2);
            cluster.openHost(2);
            for (int host : new int[] {2, cluster.awaitLeader(0, -1), 1 - cluster.awaitLeader(0, -1)}) {
                for (int group = 0; group < 2; group++) {
                    cluster.hosts[host].throwAwayFounding(cluster.voter(host, group));
                    try (var left = Files.list(cluster.voter(host, group).directory())) {
                        assertEquals(List.of(RangeDirectory.LOCK_FILE), left.map(file -> file.getFileName().toString())
                                .toList());
                    }
                    // The request may be repeated.
                    cluster.hosts[host].throwAwayFounding(cluster.voter(host, group));
                    var gone = cluster.voter(host, group);
                    assertThrows(StorageErrors.CheckFailed.class, () -> cluster.hosts[host].recover(gone));
                }
            }
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                foundIn(cluster, host, second);
            }
            for (int group = 0; group < 2; group++) {
                int leader = cluster.awaitLeader(group, -1);
                assertTrue(cluster.node(leader, group).currentTerm() > second);
                old.get(group).replaceAll((key, value) -> "missing");
                cluster.requireAll(group, old.get(group));
                var written = new TreeMap<String, String>();
                cluster.fill(group, 1, 5, 50, written);
                cluster.requireAll(group, written);
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** A deployment that gave one node another map. The range begins once the operator has corrected it. */
    @Test
    void aRangeIsNotFoundedWithTwoMaps() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            var right = cluster.maps[2];
            cluster.maps[2] = cluster.map("n");
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                cluster.start(host);
            }
            Thread.sleep(2_000);
            for (int host = 0; host < HostCluster.HOSTS; host++) {
                assertEquals(RatisPointHost.State.FOUNDING, cluster.status(host, 0).state());
                assertTrue(failure(cluster, host, 0).contains(host == 2 ? "point-0, point-1" : "point-2"),
                        failure(cluster, host, 0));
            }
            assertTrue(failure(cluster, 0, 0).contains("Another cluster or keyspace map"), failure(cluster, 0, 0));
            // The natural way: stop the node, correct its map, start it again.
            close(cluster, 2);
            cluster.maps[2] = right;
            assertThrows(StorageErrors.CheckFailed.class, () -> cluster.recover(2));
            for (int group = 0; group < 2; group++) {
                var voter = cluster.voter(2, group);
                assertThrows(StorageErrors.CheckFailed.class, () -> cluster.hosts[2].found(voter));
                cluster.hosts[2].abandonFounding(voter, false);
                assertThrows(StorageErrors.CheckFailed.class, () -> cluster.hosts[2].abandonFounding(voter, false));
                cluster.hosts[2].found(voter);
            }
            for (int group = 0; group < 2; group++) {
                var written = new TreeMap<String, String>();
                cluster.awaitLeader(group, -1);
                cluster.fill(group, 1, 5, 50, written);
                cluster.requireAll(group, written);
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The host object of a process that goes on after its close, or a second command of the operator. */
    @Test
    void aClosedHostGivesUpNothing() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.start(0);
            cluster.start(1);
            var old = cluster.hosts[0];
            close(cluster, 0);
            cluster.recover(0);
            assertThrows(StorageErrors.CheckFailed.class, () -> {
                try (var second = new HostOfOneMap(cluster)) {
                    second.host.abandonFounding(cluster.voter(0, 0), true);
                }
            }, "another host owns the directory");
            cluster.start(2);
            var written = new TreeMap<String, String>();
            cluster.awaitLeader(0, -1);
            cluster.fill(0, 1, 5, 50, written);
            assertThrows(StorageErrors.Inactive.class, () -> old.abandonFounding(cluster.voter(0, 0), true));
            close(cluster, 0);
            cluster.recover(0);
            cluster.awaitConfigured(0, 0);
            cluster.requireAll(0, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** A host for the directories of host 0 on another port. */
    private static final class HostOfOneMap implements AutoCloseable {
        final RatisPointHost host;

        HostOfOneMap(HostCluster cluster) throws Exception {
            int port;
            try (var socket = new java.net.ServerSocket(0)) {
                port = socket.getLocalPort();
            }
            host = RatisPointHost.open(cluster.hostRoot(0), cluster.id(0), port, cluster.maps[0], properties -> {},
                    (reason, cause) -> {});
        }

        @Override
        public void close() throws Exception {
            host.close();
        }
    }

    @Test
    void severalCallsGiveUpAVoterOnce() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.start(0);
            var voter = cluster.voter(0, 0);
            for (int round = 0; round < 20; round++) {
                var given = new java.util.concurrent.atomic.AtomicInteger();
                var calls = new java.util.ArrayList<java.util.concurrent.FutureTask<Void>>();
                for (int call = 0; call < 3; call++) {
                    var task = new java.util.concurrent.FutureTask<Void>(() -> {
                        try {
                            cluster.hosts[0].abandonFounding(voter, false);
                            given.incrementAndGet();
                        } catch (StorageErrors.CheckFailed nothingLeft) {
                            assertTrue(nothingLeft.getMessage().contains("founds no range"), nothingLeft.getMessage());
                        }
                        return null;
                    });
                    calls.add(task);
                    Thread.ofPlatform().daemon().start(task);
                }
                for (var call : calls) {
                    call.get(30, java.util.concurrent.TimeUnit.SECONDS);
                }
                assertEquals(1, given.get());
                cluster.hosts[0].found(voter);
                assertEquals(RatisPointHost.State.FOUNDING, cluster.status(0, 0).state());
            }
            cluster.start(1);
            cluster.start(2);
            cluster.awaitLeader(0, -1);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The founding is asked for and given up at the same time. */
    @Test
    void givingUpDoesNotWaitForAVoterThatIsBeingOpened() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            var opening = new java.util.concurrent.CountDownLatch(1);
            var goOn = new java.util.concurrent.CountDownLatch(1);
            Files.createDirectories(cluster.hostRoot(0));
            cluster.openHost(0);
            cluster.hosts[0].found(cluster.voter(0, 1));
            cluster.hosts[0].onFounding(step -> {
                if (step == RangeDirectory.Step.PREPARED && opening.getCount() > 0) {
                    opening.countDown();
                    try {
                        goOn.await();
                    } catch (InterruptedException impossible) {
                        throw new AssertionError(impossible);
                    }
                }
            });
            var founding = inBackground(() -> cluster.hosts[0].found(cluster.voter(0, 0)));
            assertTrue(opening.await(30, java.util.concurrent.TimeUnit.SECONDS));
            var early = inBackground(() -> assertThrows(StorageErrors.Inactive.class,
                    () -> cluster.hosts[0].abandonFounding(cluster.voter(0, 0), false)));
            early.get(20, java.util.concurrent.TimeUnit.SECONDS);
            inBackground(() -> cluster.hosts[0].abandonFounding(cluster.voter(0, 1), false))
                    .get(20, java.util.concurrent.TimeUnit.SECONDS);
            goOn.countDown();
            founding.get(20, java.util.concurrent.TimeUnit.SECONDS);
            // Without a hook, at any moment of the opening.
            for (int round = 0; round < 40; round++) {
                cluster.hosts[0].abandonFounding(cluster.voter(0, 0), false);
                var again = inBackground(() -> cluster.hosts[0].found(cluster.voter(0, 0)));
                Thread.sleep(round % 10);
                inBackground(() -> {
                    try {
                        cluster.hosts[0].abandonFounding(cluster.voter(0, 0), false);
                    } catch (StorageErrors.Inactive | StorageErrors.CheckFailed notYet) {
                        // It was being opened, or nothing was there.
                    }
                }).get(20, java.util.concurrent.TimeUnit.SECONDS);
                try {
                    again.get(20, java.util.concurrent.TimeUnit.SECONDS);
                } catch (java.util.concurrent.ExecutionException beingGivenUp) {
                    assertTrue(beingGivenUp.getCause() instanceof IllegalStateException, beingGivenUp::toString);
                }
                if (Files.notExists(cluster.rangeRoot(0, 0).resolve(RangeDirectory.RECORD))) {
                    cluster.hosts[0].found(cluster.voter(0, 0));
                }
            }
            assertEquals(List.of(), cluster.processStops);
        }
    }

    @Test
    void anInterruptedCallLeavesTheFoundingGoingOn() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            cluster.start(0);
            for (int round = 0; round < 10; round++) {
                var caller = new java.util.concurrent.atomic.AtomicReference<Throwable>();
                var thread = Thread.ofPlatform().daemon().start(() -> {
                    Thread.currentThread().interrupt();
                    try {
                        cluster.hosts[0].abandonFounding(cluster.voter(0, 0), false);
                    } catch (Throwable expected) {
                        caller.set(expected);
                    }
                });
                assertTrue(thread.join(java.time.Duration.ofSeconds(20)));
                assertTrue(caller.get() instanceof StorageErrors.Inactive, () -> String.valueOf(caller.get()));
                assertEquals(RatisPointHost.State.FOUNDING, cluster.status(0, 0).state());
            }
            cluster.start(1);
            cluster.start(2);
            var written = new TreeMap<String, String>();
            cluster.awaitLeader(0, -1);
            cluster.fill(0, 1, 5, 50, written);
            cluster.requireAll(0, written);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    private static java.util.concurrent.FutureTask<Void> inBackground(org.junit.jupiter.api.function.Executable work) {
        var task = new java.util.concurrent.FutureTask<Void>(() -> {
            try {
                work.execute();
            } catch (Exception | Error failed) {
                throw failed;
            } catch (Throwable other) {
                throw new AssertionError(other);
            }
            return null;
        });
        Thread.ofPlatform().daemon().start(task);
        return task;
    }

    /** The third voter confirmed and hears nothing any more, while the others began with it. */
    @Test
    void aVoterThatFixedIsNotGivenUpInIgnorance() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            var ranges = new java.util.ArrayList<RangeDirectory>();
            var ids = new TreeMap<String, com.google.protobuf.ByteString>();
            for (int host = 0; host < 3; host++) {
                Files.createDirectories(cluster.hostRoot(host));
                var voter = cluster.voter(host, 0);
                var range = RangeDirectory.found(voter.directory(), cluster.id(host), voter.group(),
                        cluster.incarnation, voter.ownership(), step -> {});
                ranges.add(range);
                ids.put(cluster.id(host).toString(), range.held().voterId());
            }
            for (int host = 0; host < 3; host++) {
                try (var range = ranges.get(host)) {
                    range.fix(ids);
                    if (host < 2) {
                        range.begin();
                    }
                }
            }
            for (int host = 0; host < 3; host++) {
                cluster.isolate(2, 0);
                cluster.hosts[host] = null;
            }
            for (int host = 0; host < 3; host++) {
                cluster.openHost(host);
                cluster.hosts[host].recover(cluster.voter(host, 0));
                cluster.hosts[host].found(cluster.voter(host, 1));
            }
            for (int host = 0; host < 2; host++) {
                int serving = host;
                cluster.await(() -> cluster.status(serving, 0).state() == RatisPointHost.State.SERVING, "it serves");
            }
            var kept = assertThrows(StorageErrors.CheckFailed.class,
                    () -> cluster.hosts[2].abandonFounding(cluster.voter(2, 0), false));
            assertTrue(kept.getMessage().contains("Nothing is known of the voters on"), kept.getMessage());
            assertEquals(RatisPointHost.State.FOUNDING, cluster.status(2, 0).state(), "the founding goes on");
            cluster.heal(2, 0);
            cluster.awaitLeader(0, -1);
            cluster.awaitConfigured(2, 0);
            assertEquals(List.of(), cluster.processStops);
        }
    }

    /** The first instance asks for its restart before the thread that founded it has ended. */
    @Test
    void aCloseWaitsForARestartRightAfterTheFounding() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            var founded = new java.util.concurrent.CountDownLatch(1);
            var goOn = new java.util.concurrent.CountDownLatch(1);
            var fenced = new java.util.concurrent.CountDownLatch(1);
            var release = new java.util.concurrent.CountDownLatch(1);
            Files.createDirectories(cluster.hostRoot(0));
            cluster.openHost(0);
            cluster.hosts[0].onStep((group, step) -> {
                if (!group.equals(cluster.groupId(0))) {
                    return;
                }
                if (step == RatisPointHost.Step.FOUNDED) {
                    founded.countDown();
                    goOn.await();
                } else if (step == RatisPointHost.Step.FENCED) {
                    fenced.countDown();
                    release.await();
                }
            });
            for (int group = 0; group < 2; group++) {
                cluster.hosts[0].found(cluster.voter(0, group));
            }
            cluster.start(1);
            cluster.start(2);
            assertTrue(founded.await(60, java.util.concurrent.TimeUnit.SECONDS));
            cluster.node(0, 0).machine().failStopDivision("test", null);
            assertTrue(fenced.await(30, java.util.concurrent.TimeUnit.SECONDS));
            goOn.countDown();
            Thread.sleep(500);
            var host = cluster.hosts[0];
            var closing = new java.util.concurrent.FutureTask<Void>(() -> {
                host.close();
                return null;
            });
            Thread.ofPlatform().daemon().start(closing);
            Thread.sleep(1_000);
            assertEquals(RatisPointHost.State.RETIRING, host.status(cluster.groupId(0)).state(),
                    "the voter is not closed while its old instance has not ended");
            assertTrue(!closing.isDone());
            release.countDown();
            closing.get(60, java.util.concurrent.TimeUnit.SECONDS);
            cluster.hosts[0] = null;
            assertEquals(List.of(), cluster.processStops);
        }
    }

    @Test
    void aFullVolumeDelaysAFoundingAndAnIoErrorStopsTheProcess() throws Exception {
        try (var cluster = new HostCluster(directory, 2, properties -> {}, "m")) {
            var full = new java.util.concurrent.atomic.AtomicBoolean(true);
            Files.createDirectories(cluster.hostRoot(0));
            cluster.openHost(0);
            cluster.hosts[0].onFounding(step -> {
                if (full.get() && step == RangeDirectory.Step.FIXED) {
                    throw new java.io.IOException(StorageErrors.ENOSPC);
                }
            });
            Files.createDirectories(cluster.hostRoot(1));
            cluster.openHost(1);
            cluster.hosts[1].onFounding(step -> {
                if (step == RangeDirectory.Step.BEGUN) {
                    throw new java.io.IOException("Input/output error");
                }
            });
            cluster.hosts[0].found(cluster.voter(0, 0));
            cluster.hosts[1].found(cluster.voter(1, 0));
            cluster.start(2);
            cluster.await(() -> failure(cluster, 0, 0).contains("free space"), "host 0 waits for space");
            assertEquals(RatisPointHost.State.FOUNDING, cluster.status(0, 0).state());
            assertEquals(List.of(), cluster.processStops);
            full.set(false);
            cluster.await(() -> !cluster.processStops.isEmpty(), "host 1 stops");
            assertTrue(cluster.processStops.stream().allMatch(stop -> stop.startsWith("1: ")
                    && stop.contains("could not be founded")), cluster.processStops::toString);
            // It began with what the two others had fixed. The group itself needs the third one to begin.
            cluster.await(() -> cluster.status(0, 0).state() == RatisPointHost.State.SERVING, "host 0 begins");
        }
    }
}
