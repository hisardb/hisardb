package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.protobuf.ByteString;
import io.github.hisardb.v1.DeleteRequest;
import io.github.hisardb.v1.ScanRequest;
import io.github.hisardb.v1.ScanStart;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.apache.ratis.conf.RaftProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The hold of one group on three voters, from the pin of a round to its second marker (ADR 0013, M2-02a). */
@Timeout(120)
class PointAnswerHoldIT {
    private static final Duration LONG = Duration.ofSeconds(60);

    @TempDir
    Path directory;

    private final AtomicInteger isolated = new AtomicInteger(-1);
    private final AtomicInteger attempts = new AtomicInteger();
    private final AtomicLong markerDelay = new AtomicLong();

    @Test
    void everyAnswerThatTheGroupDecidesWaitsForTheReleaseAndPagesDoNot() throws Exception {
        // One slot: a held start that kept it would shut every page out.
        try (var cluster = start(properties -> properties.setInt(RatisPointNode.SCAN_PAGE_LIMIT_KEY, 1))) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            node.scans().hold().useLimit(LONG);
            try (var rpc = cluster.rpc(leader)) {
                var old = cluster.put(key("a"), key("1"), 1);
                rpc.stub().put(old);
                rpc.stub().put(cluster.put(key("b"), key("1"), 2));
                var page = rpc.stub().scan(startScan());
                assertTrue(page.hasContinuation());
                assertEquals(0, node.scans().hold().counters().answers(), "nothing waits without a round");

                var attempt = pinned(node, order(1));
                var later = rpc.futureStub().withDeadlineAfter(60, TimeUnit.SECONDS);
                var waiting = new ArrayList<ListenableFuture<?>>();
                waiting.add(later.put(cluster.put(key("a"), key("2"), 3)));
                waiting.add(later.get(PointFaultCluster.get(key("b"))));
                waiting.add(later.get(PointFaultCluster.get(key("none"))));
                waiting.add(later.delete(DeleteRequest.newBuilder().setKey(key("b"))
                        .setClusterIncarnation(cluster.incarnation())
                        .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, 4)).build()));
                // The result of a mutation that was applied before the pin, asked for again, and a conflict with it.
                waiting.add(later.put(old));
                var conflict = later.put(cluster.put(key("a"), key("other"), 1));
                waiting.add(conflict);
                for (int start = 1; start <= 3; start++) {
                    int expected = waiting.size() + 1;
                    waiting.add(later.scan(startScan()));
                    // One after the other: each one finds the slot only once the one before is held.
                    await(() -> node.scans().hold().counters().answers() == expected, "start " + start + " waits");
                }
                var older = rpc.stub().withDeadlineAfter(10, TimeUnit.SECONDS)
                        .scan(ScanRequest.newBuilder().setContinuation(page.getContinuation()).build());
                assertEquals(key("b"), older.getRows(0).getKey(), "a page of an older view does not wait");
                Thread.sleep(300);
                assertEquals(0, waiting.stream().filter(ListenableFuture::isDone).count());

                var end = node.releaseRound(attempt).get(10, TimeUnit.SECONDS);
                var view = end.view();
                assertTrue(end.pauseNanos() > 0, "the hold lasted longer than its second marker");
                for (var answer : waiting) {
                    if (answer != conflict) {
                        answer.get(10, TimeUnit.SECONDS);
                    }
                }
                var rejected = assertThrows(ExecutionException.class, () -> conflict.get(10, TimeUnit.SECONDS));
                assertEquals(Status.Code.ALREADY_EXISTS,
                        ((StatusRuntimeException) rejected.getCause()).getStatus().getCode());
                assertEquals(List.of("a=1", "b=1"), rows(node, view.scanId()), "the state at the pin");
                assertEquals(2, markers(node, attempt), "the pin and the proof of its term");
                assertEquals(new AnswerHold.Counters(1, 0, 9, node.scans().hold().counters().heldNanos()),
                        node.scans().hold().counters());

                node.cancelRound(attempt);
                node.scans().releaseAll();
                assertEquals(0, node.liveSnapshots());
                assertNotHeld(node);
                rpc.stub().withDeadlineAfter(10, TimeUnit.SECONDS).put(cluster.put(key("c"), key("1"), 5));
            }
        }
    }

    @Test
    void aHoldEndsAtItsLimitAndThenTheReleaseFails() throws Exception {
        try (var cluster = start(properties -> {})) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            try (var rpc = cluster.rpc(leader)) {
                rpc.stub().put(cluster.put(key("a"), key("1"), 1));
                // On a slow disk one marker can take longer than a coordinator waits: that round gets no pin.
                ByteString attempt;
                long began;
                do {
                    attempt = attempt();
                    began = System.nanoTime();
                } while (!node.pinRound(attempt, order(1)).get(10, TimeUnit.SECONDS).pinned());
                long pinned = System.nanoTime();
                rpc.stub().withDeadlineAfter(10, TimeUnit.SECONDS).put(cluster.put(key("a"), key("2"), 2));
                long answered = System.nanoTime();
                assertTrue(answered - began >= AnswerHold.LIMIT.toNanos(), "the answer waited for the limit");
                assertTrue(answered - pinned < Duration.ofSeconds(5).toNanos());

                var late = attempt;
                var lost = assertThrows(ExecutionException.class,
                        () -> node.releaseRound(late).get(10, TimeUnit.SECONDS));
                assertInstanceOf(RatisPointNode.ScanRestartRequired.class, lost.getCause());
                assertEquals(1, markers(node, late), "no second marker for a round that lost the group");
                assertEquals(0, node.liveSnapshots());
                assertEquals(1, node.scans().hold().counters().ranOut());
                assertNotHeld(node);
            }
        }
    }

    @Test
    void aGroupPausesAfterAHoldAndKeepsItsPlaceForTheLowerRound() throws Exception {
        try (var cluster = start(properties -> {})) {
            var node = cluster.nodes().get(cluster.awaitLeader());
            node.scans().hold().useLimit(LONG);
            var first = pinned(node, order(5));
            var second = node.pinRound(attempt(), order(4)).get(10, TimeUnit.SECONDS);
            assertFalse(second.pinned(), "the group holds for another round");
            assertEquals(order(5), second.standing().keptFor());
            assertEquals(1, node.liveSnapshots());
            // Long enough that the pause outlasts the marker of the next attempt, also on a slow disk.
            Thread.sleep(700);
            node.releaseRound(first).get(10, TimeUnit.SECONDS);
            var paused = node.askRound(order(4));
            assertTrue(paused.waitNanos() > AnswerHold.ASK_AGAIN.toNanos(), "the pause: " + paused);
            assertFalse(node.pinRound(attempt(), order(4)).get(10, TimeUnit.SECONDS).pinned());
            await(() -> node.askRound(order(4)).free(), "the pause ends");
            assertEquals(order(4), node.askRound(order(9)).keptFor());
            assertFalse(node.pinRound(attempt(), order(9)).get(10, TimeUnit.SECONDS).pinned());
            node.giveBackRound(order(4));
            pinned(node, order(9));
            assertEquals(9, node.askRound(order(9)).highestNumber());
            node.scans().releaseAll();
            assertNotHeld(node);

            var follower = cluster.nodes().stream().filter(other -> other != node).findFirst().orElseThrow();
            assertThrows(RatisPointNode.UnavailableException.class, () -> follower.askRound(order(1)));
            var refused = assertThrows(ExecutionException.class,
                    () -> follower.pinRound(attempt(), order(1)).get(10, TimeUnit.SECONDS));
            assertInstanceOf(RatisPointNode.UnavailableException.class, refused.getCause());
            assertNotHeld(follower);
        }
    }

    @Test
    void aMarkerThatAppliesTooLateOrAfterACancellationHoldsNothing() throws Exception {
        try (var cluster = start(properties -> {})) {
            var node = cluster.nodes().get(cluster.awaitLeader());
            markerDelay.set(AnswerHold.PIN_WAIT.toMillis() + 50);
            assertFalse(node.pinRound(attempt(), order(1)).get(10, TimeUnit.SECONDS).pinned());

            var attempt = attempt();
            markerDelay.set(100);
            var pin = node.pinRound(attempt, order(1));
            node.cancelRound(attempt);
            assertFalse(pin.get(10, TimeUnit.SECONDS).pinned());

            // The cancellation came first: two messages have no order between them.
            var overtaken = attempt();
            node.cancelRound(overtaken);
            var refused = assertThrows(ExecutionException.class,
                    () -> node.pinRound(overtaken, order(1)).get(10, TimeUnit.SECONDS));
            assertInstanceOf(RatisPointNode.ScanRestartRequired.class, refused.getCause());
            assertEquals(0, markers(node, overtaken));
            assertEquals(0, node.scans().hold().counters().holds());
            assertEquals(0, node.liveSnapshots());
            assertNotHeld(node);
        }
    }

    @Test
    void aLeaderThatLosesItsRoleLetsTheAnswersGoAndItsRoundFails() throws Exception {
        try (var cluster = start(properties -> {})) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            node.scans().hold().useLimit(LONG);
            try (var rpc = cluster.rpc(leader)) {
                rpc.stub().put(cluster.put(key("a"), key("1"), 1));
                cluster.awaitNoEmptyLog();
                var attempt = pinned(node, order(1));
                var held = node.submit(new PointCommand.Get(key("a")));
                await(() -> node.scans().hold().counters().answers() == 1, "the read waits");
                assertFalse(held.isDone());
                isolated.set(leader);
                await(() -> !node.isLeader(), "the isolated leader steps down");
                try {
                    held.get(5, TimeUnit.SECONDS);
                } catch (ExecutionException unknown) {
                    // Its own time limit may have come first: five seconds after its start.
                    assertInstanceOf(java.util.concurrent.TimeoutException.class, unknown.getCause());
                }
                var lost = assertThrows(ExecutionException.class,
                        () -> node.releaseRound(attempt).get(10, TimeUnit.SECONDS));
                assertInstanceOf(RatisPointNode.ScanRestartRequired.class, lost.getCause());
                assertEquals(0, node.liveSnapshots());
                assertNotHeld(node);
            }
        }
    }

    @Test
    void aReleaseInTimeWithoutItsSecondMarkerDoesNotCount() throws Exception {
        try (var cluster = start(properties -> {})) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            node.scans().hold().useLimit(LONG);
            cluster.awaitNoEmptyLog();
            var attempt = pinned(node, order(1));
            // It still believes that it leads, so the release comes in time. Only the marker shows that others may answer.
            isolated.set(leader);
            var released = node.releaseRound(attempt);
            assertNotHeld(node);
            assertThrows(ExecutionException.class, () -> released.get(20, TimeUnit.SECONDS));
            assertEquals(0, node.liveSnapshots(), "a round that fails leaves no pin");
        }
    }

    @Test
    void aRepeatedReleaseHasTheResultOfTheFirst() throws Exception {
        try (var cluster = start(properties -> {})) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            node.scans().hold().useLimit(LONG);
            var attempt = pinned(node, order(1));
            assertEquals(attempt, node.releaseRound(attempt).get(10, TimeUnit.SECONDS).view().scanId());
            // A marker of its own could not commit now, and its failure would take the view of the round.
            isolated.set(leader);
            assertEquals(attempt, node.releaseRound(attempt).get(1, TimeUnit.SECONDS).view().scanId());
            assertTrue(node.scans().captured(attempt).isPresent());
        }
    }

    private static void assertNotHeld(RatisPointNode node) {
        assertFalse(node.scans().hold().holds());
    }

    /** Asks again only if the marker took longer than a coordinator waits. A group rightly takes no pin then. */
    private ByteString pinned(RatisPointNode node, RoundOrder order) throws Exception {
        for (long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);;) {
            var attempt = attempt();
            long asked = System.nanoTime();
            if (node.pinRound(attempt, order).get(10, TimeUnit.SECONDS).pinned()) {
                return attempt;
            }
            long now = System.nanoTime();
            assertTrue(now - asked > AnswerHold.PIN_WAIT.toNanos(), "refused after " + (now - asked) / 1_000 + " us");
            assertTrue(now < until, "every marker was late");
        }
    }

    private ByteString attempt() {
        return PointFaultCluster.uuidV7(PointFaultCluster.NOW, 1_000 + attempts.incrementAndGet());
    }

    private static RoundOrder order(long number) {
        return new RoundOrder(number, "n1", "n1", 1);
    }

    private static ByteString key(String key) {
        return ByteString.copyFromUtf8(key);
    }

    private static ScanRequest startScan() {
        return ScanRequest.newBuilder().setStart(ScanStart.newBuilder().setLimit(1)).build();
    }

    private static long markers(RatisPointNode node, ByteString attempt) throws Exception {
        long found = 0;
        for (long index = 0; index <= node.logProgress().committed(); index++) {
            if (node.commandAt(index).orElse(null) instanceof PointCommand.ScanMarker marker
                    && marker.scanId().equals(attempt)) {
                found++;
            }
        }
        return found;
    }

    private static List<String> rows(RatisPointNode node, ByteString scanId) throws IOException {
        var rows = new ArrayList<String>();
        try (var borrow = node.scans().borrow(scanId)) {
            var iterator = borrow.values();
            for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                rows.add(new String(iterator.key()) + "=" + new String(iterator.value()));
            }
        }
        return rows;
    }

    private PointFaultCluster start(Consumer<RaftProperties> tuning) throws IOException {
        RocksPointStore.BeforeWrite slowMarkers = (term, index, command) -> {
            long delay = command instanceof PointCommand.ScanMarker ? markerDelay.get() : 0;
            if (delay > 0) {
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        return PointFaultCluster.start(directory, List.of(slowMarkers, slowMarkers, slowMarkers), (from, to) -> {
            int slot = isolated.get();
            return slot < 0 || !from.toString().equals("point-" + slot) && !to.toString().equals("point-" + slot);
        }, tuning);
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition, String description) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.test()) {
            if (System.nanoTime() > until) {
                fail("Timed out waiting: " + description);
            }
            Thread.sleep(10);
        }
    }
}
