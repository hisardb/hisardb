package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** What the operator deletes, and what stays because the range may need it (ADR 0014 decision 8, M2B-04d). */
@Timeout(240)
class DeleteVoterIT {
    private static final int A = 0;
    private static final int SPARE = HostCluster.SPARE;

    @TempDir
    Path directory;

    private final TreeMap<String, String> written = new TreeMap<>();
    private HostCluster cluster;
    private int leader;

    @BeforeEach
    void start() throws Exception {
        cluster = new HostCluster(directory, 2, HostCluster::installing, "m");
        cluster.startAll();
        cluster.fill(A, 1, 20, 500, written);
        cluster.awaitQuiet();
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

    /** The command may end a moment before a voter says that the next group has committed an entry. */
    private void deleteOnceSettled(int host) throws Exception {
        cluster.await(() -> {
            try {
                delete(host);
                return true;
            } catch (StorageErrors.CheckFailed soon) {
                assertTrue(soon.getMessage().contains("only copy"), soon.getMessage());
                return false;
            }
        }, "a voter says that the next group has committed");
    }

    private void delete(int host) throws Exception {
        cluster.hosts[host].delete(cluster.voter(host, A));
        try (var left = Files.list(cluster.voter(host, A).directory())) {
            assertEquals(List.of("range.lock"), left.map(file -> file.getFileName().toString()).toList());
        }
        assertThrows(NullPointerException.class, () -> cluster.status(host, A));
    }

    private void kept(int host, String why) {
        var refused = assertThrows(StorageErrors.CheckFailed.class,
                () -> cluster.hosts[host].delete(cluster.voter(host, A)));
        assertTrue(refused.getMessage().contains(why), refused.getMessage());
    }

    private Succession replace(int gone, int host, UUID group) throws Exception {
        return cluster.hosts[host].replace(cluster.voter(host, A), group, cluster.id(gone).toString(),
                Duration.ofSeconds(60));
    }

    private CompletableFuture<Succession> replacing(int gone, int host) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return replace(gone, host, cluster.groupId(A).getUuid());
            } catch (Exception failed) {
                throw new java.util.concurrent.CompletionException(failed);
            }
        });
    }

    /** It was prepared and has a copy. One node alone may not know that a step names it. */
    @Test
    void aPreparedVoterThatNobodyWants() throws Exception {
        cluster.openSpare();
        kept(leader, "SERVING");
        var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
        cluster.await(() -> {
            // The first request may only make the source take a checkpoint.
            cluster.hosts[SPARE].copyInAdvance(cluster.groupId(A), cluster.id(leader).toString());
            Thread.sleep(100);
            return cluster.hosts[SPARE].copyOf(cluster.groupId(A)).copied() != null;
        }, "the copy");
        int one = (leader + 1) % 3;
        int two = (leader + 2) % 3;
        cluster.isolate(one, A);
        cluster.isolate(two, A);
        kept(SPARE, "Fewer than two");
        assertEquals(RatisPointHost.State.PREPARED, cluster.status(SPARE, A).state());
        cluster.heal(two, A);
        delete(SPARE);
        cluster.heal(one, A);
        assertThrows(IllegalArgumentException.class, () -> cluster.hosts[SPARE].delete(cluster.voter(SPARE, A)));

        assertNotEquals(id, cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A)), "another voter");
        replace(leader, SPARE, cluster.groupId(A).getUuid());
        kept(SPARE, "SERVING");
        cluster.requireAll(A, written);
    }

    /** A node that lost its disk answers again as soon as it has a new voter, which knows nothing of the range. */
    @Test
    void aVoterWithoutAGroupDoesNotCount() throws Exception {
        cluster.openSpare();
        cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
        int cut = (leader + 1) % 3;
        int lost = (leader + 2) % 3;
        cluster.isolate(cut, A);
        cluster.hosts[lost].close();
        kept(SPARE, "Fewer than two");
        CheckpointStage.deleteTree(cluster.hostRoot(lost));
        Files.createDirectories(cluster.hostRoot(lost));
        cluster.openHost(lost);
        cluster.hosts[lost].prepare(cluster.voter(lost, A));
        // The connection to a node that was away comes back after a second or two.
        for (long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(8); System.nanoTime() < until;) {
            kept(SPARE, "Fewer than two");
            Thread.sleep(200);
        }
        cluster.heal(cut, A);
        cluster.await(() -> cluster.awaitLeader(A, -1) >= 0, "a leader");
        delete(SPARE);
    }

    /** The step commits, and the operator asks for the deletion before the voter has heard of it. */
    @Test
    void aVoterThatWasJustNamed() throws Exception {
        cluster.openSpare();
        var id = cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
        int gone = (leader + 1) % 3;
        var step = cluster.replacing(cluster.node(leader, A).machine().membership(), gone, SPARE, id);
        assertEquals(PointResult.Ack.OK, cluster.node(leader, A).submit(new PointCommand.Succeed(step))
                .get(20, TimeUnit.SECONDS));
        var refused = assertThrows(StorageErrors.CheckFailed.class,
                () -> cluster.hosts[SPARE].delete(cluster.voter(SPARE, A))).getMessage();
        System.out.println("JUST NAMED: " + refused);
        assertTrue(refused.contains("names it") || refused.contains("Only one that was never named"), refused);
        cluster.await(() -> cluster.status(SPARE, A).state() == RatisPointHost.State.SERVING, "it joins");
        cluster.requireAll(A, written);
    }

    /** Two nodes know that the group has ended, and none has a commit of the next one yet. */
    @Test
    void theVoterThatWasReplacedStaysUntilTheNextGroupHasCommitted() throws Exception {
        var release = new AtomicReference<>(new CountDownLatch(1));
        cluster.steps = (host, step) -> {
            if (step == RatisPointHost.Step.LEFT) {
                try {
                    release.get().await(60, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    throw new AssertionError(interrupted);
                }
            }
        };
        for (int host = 0; host < 3; host++) {
            cluster.hosts[host].close();
            cluster.recover(host);
        }
        cluster.openSpare();
        int gone = cluster.awaitLeader(A, -1);
        var command = replacing(gone, SPARE);
        cluster.await(() -> cluster.status(gone, A).state() == RatisPointHost.State.ENDED, "the replaced voter ended");
        kept(gone, "only copy");
        release.get().countDown();
        var step = command.get(120, TimeUnit.SECONDS);
        cluster.fill(A, 100, 5, 500, written);
        deleteOnceSettled(gone);
        assertThrows(StorageErrors.CheckFailed.class, () -> cluster.hosts[gone].recover(cluster.voter(gone, A)));

        // The same with a voter of the second group, which has committed entries of its own. They say nothing here.
        release.set(new CountDownLatch(1));
        var again = java.util.concurrent.CompletableFuture.supplyAsync(() -> {
            try {
                return replace(SPARE, gone, step.successor());
            } catch (Exception failed) {
                throw new AssertionError(failed);
            }
        });
        cluster.await(() -> cluster.status(SPARE, A).state() == RatisPointHost.State.ENDED, "the spare voter ended");
        kept(SPARE, "only copy");
        release.get().countDown();
        var back = again.get(120, TimeUnit.SECONDS);
        assertEquals(3, back.number());
        assertTrue(back.membership().voters().containsKey(cluster.id(gone).toString()));
        cluster.await(() -> cluster.status(SPARE, A).state() == RatisPointHost.State.ENDED, "the spare voter ended");
        // Also one that ended and was opened again.
        cluster.hosts[SPARE].close();
        cluster.recover(SPARE);
        cluster.await(() -> cluster.status(SPARE, A).state() == RatisPointHost.State.ENDED, "it is still ended");
        deleteOnceSettled(SPARE);
        cluster.requireAll(A, written);
    }

    /**
     * M3-09: a voter that did not start is deleted by a node that was not told where the range went. It hears that only
     * from the voters that it asks for the deletion, and must not forget it.
     */
    @Test
    void aVoterThatDidNotStart() throws Exception {
        cluster.close();
        cluster = new HostCluster(Files.createDirectory(directory.resolve("quiet")), 2, properties -> {
            HostCluster.installing(properties);
            // Only when a node starts, or has something new to tell.
            properties.setLong(RatisPointHost.PLACES_KEY, TimeUnit.DAYS.toMillis(1));
        }, "m");
        cluster.startAll();
        cluster.fill(A, 1, 20, 500, written);
        cluster.awaitQuiet();
        leader = cluster.awaitLeader(A, -1);
        int gone = (leader + 1) % 3;
        cluster.hosts[gone].close();
        cluster.openHost(gone);
        kept(gone, "only copy");
        assertTrue(Files.exists(cluster.rangeRoot(gone, A).resolve(RangeDirectory.RECORD)));
        cluster.hosts[gone].close();
        cluster.openSpare();
        var step = replace(gone, SPARE, cluster.groupId(A).getUuid());
        cluster.fill(A, 100, 5, 500, written);

        cluster.isolate(gone, A);
        cluster.openHost(gone);
        // Its first exchange tells nothing of the range.
        Thread.sleep(3_000);
        cluster.heal(gone, A);
        assertNull(cluster.hosts[gone].places().newest(cluster.groupId(A).getUuid()));
        deleteOnceSettled(gone);
        assertEquals(step, cluster.hosts[gone].places().newest(cluster.groupId(A).getUuid()));
        // Without anybody to ask.
        for (int host = 0; host <= SPARE; host++) {
            cluster.hosts[host].close();
        }
        cluster.openHost(gone);
        assertEquals(step, cluster.hosts[gone].places().newest(cluster.groupId(A).getUuid()));
        cluster.hosts[gone].close();
        for (int host = 0; host <= SPARE; host++) {
            if (host != gone) {
                cluster.recover(host);
            }
        }
        cluster.openHost(gone);
        cluster.requireAll(A, written);
    }

    /**
     * All three first voters move to other nodes and are deleted. Nobody founds the range a second time next to the one
     * that serves, and a node with an empty disk still finds it.
     */
    @Test
    void aRangeWithoutItsFirstVotersIsStillThere() throws Exception {
        Succession step = null;
        for (int host = 0; host < 3; host++) {
            int gone = host;
            cluster.openSpare(SPARE + host);
            step = replace(host, SPARE + host, step == null ? cluster.groupId(A).getUuid() : step.successor());
            cluster.fill(A, 100 * (host + 1), 5, 500, written);
            cluster.await(() -> cluster.status(gone, A).state() == RatisPointHost.State.ENDED, "the replaced voter ended");
            cluster.await(() -> {
                try {
                    delete(gone);
                    return true;
                } catch (StorageErrors.CheckFailed soon) {
                    assertTrue(soon.getMessage().contains("only copy"), soon.getMessage());
                    return false;
                }
            }, "it is deleted");
        }
        assertEquals(4, step.number());

        // Each of them alone, with nobody to ask. Nothing is written.
        for (int host = 0; host < HostCluster.HOSTS + HostCluster.SPARES; host++) {
            cluster.hosts[host].close();
        }
        for (int host = 0; host < 3; host++) {
            cluster.openHost(host);
            int asked = host;
            var refused = assertThrows(StorageErrors.CheckFailed.class,
                    () -> cluster.hosts[asked].found(cluster.voter(asked, A)));
            assertTrue(refused.getMessage().contains("has gone on in the group"), refused.getMessage());
            assertFalse(Files.exists(cluster.rangeRoot(host, A).resolve(RangeDirectory.RECORD)));
            // What it left behind is damaged. That says at least that the range exists.
            cluster.hosts[host].close();
            var left = cluster.hostRoot(host).resolve(RangePlaces.LEFT).resolve(cluster.groupId(A).getUuid().toString());
            byte[] whole = Files.readAllBytes(left);
            whole[whole.length / 2]++;
            Files.write(left, whole);
            cluster.openHost(host);
            refused = assertThrows(StorageErrors.CheckFailed.class,
                    () -> cluster.hosts[asked].found(cluster.voter(asked, A)));
            assertTrue(refused.getMessage().contains("cannot read what a deleted voter"), refused.getMessage());
            cluster.hosts[host].close();
            whole[whole.length / 2]--;
            Files.write(left, whole);
            // The file cannot be read, or nobody can say whether there is one. The node opens all the same.
            for (var closed : List.of(left, left.getParent())) {
                var allowed = Files.getPosixFilePermissions(closed);
                Files.setPosixFilePermissions(closed, java.util.Set.of());
                try {
                    cluster.openHost(host);
                    refused = assertThrows(StorageErrors.CheckFailed.class,
                            () -> cluster.hosts[asked].found(cluster.voter(asked, A)));
                    assertTrue(refused.getMessage().contains("cannot read what a deleted voter"), refused.getMessage());
                    cluster.hosts[host].close();
                } finally {
                    Files.setPosixFilePermissions(closed, allowed);
                }
            }
        }

        // The disk of one that has a voter now is lost, and its node knows only the map.
        CheckpointStage.deleteTree(cluster.hostRoot(SPARE));
        for (int host = 0; host < 3; host++) {
            cluster.openHost(host);
        }
        cluster.recover(SPARE + 1);
        cluster.recover(SPARE + 2);
        cluster.openSpare(SPARE);
        assertNull(cluster.hosts[SPARE].places().newest(cluster.groupId(A).getUuid()));
        var last = replace(SPARE, SPARE, step.successor());
        assertEquals(5, last.number());
        assertEquals(step.voters().stream().map(Succession.Voter::node).sorted().toList(),
                last.voters().stream().map(Succession.Voter::node).sorted().toList());
        cluster.requireAll(A, written);
    }

    /** The process stops in the middle. Nothing starts from the rest, and the same request ends it. */
    @Test
    void aStopInTheMiddle() throws Exception {
        cluster.openSpare();
        cluster.hosts[SPARE].onFounding(step -> {
            if (step == RangeDirectory.Step.MARKED) {
                throw new StorageErrors.CheckFailed("stop");
            }
        });
        cluster.hosts[SPARE].prepare(cluster.voter(SPARE, A));
        assertEquals("stop", assertThrows(StorageErrors.CheckFailed.class,
                () -> cluster.hosts[SPARE].delete(cluster.voter(SPARE, A))).getMessage());
        cluster.hosts[SPARE].close();
        cluster.openHost(SPARE);
        assertTrue(assertThrows(StorageErrors.CheckFailed.class, () -> cluster.hosts[SPARE].recover(
                cluster.voter(SPARE, A))).getMessage().contains("The same request goes on"));
        assertTrue(assertThrows(StorageErrors.CheckFailed.class, () -> cluster.hosts[SPARE].prepare(
                cluster.voter(SPARE, A))).getMessage().contains("The same request goes on"));
        delete(SPARE);
        assertNull(cluster.hosts[SPARE].node(cluster.groupId(A)).orElse(null));
        replace(leader, SPARE, cluster.groupId(A).getUuid());
        cluster.requireAll(A, written);
    }
}
