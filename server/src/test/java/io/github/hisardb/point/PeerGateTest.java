package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.ServerCall;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class PeerGateTest {
    private final Recorded recorded = new Recorded();
    private final PeerGate.GuardedCall<String, String> call = new PeerGate.GuardedCall<>(recorded);

    @Test
    void aShutGateWaitsForTheMessageInsideAndRefusesTheNext() throws Exception {
        var gate = new PeerGate(true);
        assertTrue(gate.enter(call));
        gate.shut();
        assertFalse(gate.enter(call));
        assertFalse(gate.awaitEmpty(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(50)), "a message is inside");
        Thread.ofPlatform().start(gate::leave);
        assertTrue(gate.awaitEmpty(in(10)));
    }

    @Test
    void aGateThatWasShutNeverOpens() {
        var gate = new PeerGate(false);
        assertFalse(gate.enter(call), "closed until the division runs");
        gate.open();
        assertTrue(gate.enter(call));
        gate.leave();
        gate.shut();
        gate.open();
        assertFalse(gate.enter(call));
    }

    @Test
    void shuttingEndsTheCallsThatPassedAndDropsTheirLateAnswers() {
        var gate = new PeerGate(true);
        var other = new Recorded();
        var ended = new PeerGate.GuardedCall<String, String>(other);
        assertTrue(gate.enter(call));
        assertTrue(gate.enter(ended));
        gate.forget(ended);
        call.sendMessage("before");
        gate.shut();
        call.sendMessage("late");
        call.close(Status.OK, new Metadata());
        assertEquals(List.of("before", "UNAVAILABLE"), recorded.events);
        assertEquals(List.of(), other.events, "a call that ended by itself is left alone");
    }

    @Test
    void theThreadsOfAMemberAreFoundByItsWholeName() throws Exception {
        var release = new CountDownLatch(1);
        var own = thread("test@group-0123456789AB-SegmentedRaftLogWorker", release);
        var appender = thread("test@group-0123456789AB->peer-GrpcLogAppender", release);
        var longer = thread("test@group-0123456789ABC-SegmentedRaftLogWorker", release);
        try {
            assertEquals(java.util.Set.of(own, appender),
                    java.util.Set.copyOf(DivisionThreads.of("test@group-0123456789AB")));
            assertThrows(TimeoutException.class, () -> DivisionThreads.awaitNone("test@group-0123456789AB",
                    System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(50)));
            assertTrue(own.isAlive(), "a thread that may write is never interrupted");
        } finally {
            release.countDown();
        }
        DivisionThreads.awaitNone("test@group-0123456789AB", in(10));
        longer.join();
    }

    @Test
    void aFollowersTimerThatStartedAgainIsEnded() throws Exception {
        var timer = thread("test@group-0123456789AB-FollowerState", new CountDownLatch(1));
        DivisionThreads.awaitNone("test@group-0123456789AB", in(10));
        assertFalse(timer.isAlive());
    }

    private static long in(int seconds) {
        return System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
    }

    private static Thread thread(String name, CountDownLatch release) {
        return Thread.ofPlatform().daemon().name(name).start(() -> {
            try {
                release.await();
            } catch (InterruptedException ended) {
                Thread.currentThread().interrupt();
            }
        });
    }

    private static final class Recorded extends ServerCall<String, String> {
        private final List<String> events = new ArrayList<>();

        @Override
        public void request(int count) {}

        @Override
        public void sendHeaders(Metadata headers) {}

        @Override
        public void sendMessage(String message) {
            events.add(message);
        }

        @Override
        public void close(Status status, Metadata trailers) {
            events.add(status.getCode().name());
        }

        @Override
        public boolean isCancelled() {
            return false;
        }

        @Override
        public MethodDescriptor<String, String> getMethodDescriptor() {
            throw new UnsupportedOperationException();
        }
    }
}
