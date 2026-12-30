package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.ratis.proto.RaftProtos.RequestVoteRequestProto;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerRpc;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class PeerReturnTest {
    private static final RaftPeerId SILENT = RaftPeerId.valueOf("silent");
    private static final RaftPeerId REFUSING = RaftPeerId.valueOf("refusing");
    private static final RaftPeerId THERE = RaftPeerId.valueOf("there");

    /** One round fails, one peer never answers, and the other ones are still asked in each round. */
    @Test
    @Timeout(60)
    void aFailedRoundAndASilentPeerHoldUpNobody() throws Exception {
        var rounds = new AtomicInteger();
        var silentAsked = new AtomicInteger();
        var thereAsked = new AtomicInteger();
        var replaced = new Semaphore(0);
        var othersReplaced = new AtomicInteger();
        var end = new CountDownLatch(1);
        var rpc = (RaftServerRpc) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {RaftServerRpc.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("handleException")) {
                        if (arguments[0].equals(REFUSING) && arguments[2].equals(true)) {
                            replaced.release();
                        } else {
                            othersReplaced.incrementAndGet();
                        }
                        return null;
                    }
                    assertEquals("requestVote", method.getName());
                    var request = ((RequestVoteRequestProto) arguments[0]).getServerRequest();
                    assertTrue(request.getRequestorId().isEmpty(), "the peer refuses it before Ratis sees it");
                    var peer = RaftPeerId.valueOf(request.getReplyId());
                    if (peer.equals(SILENT)) {
                        silentAsked.incrementAndGet();
                        end.await();
                    } else if (peer.equals(THERE)) {
                        thereAsked.incrementAndGet();
                        throw Status.INVALID_ARGUMENT.asRuntimeException();
                    }
                    throw Status.UNAVAILABLE.asRuntimeException();
                });
        try (var returning = new PeerReturn(rpc, () -> {
            if (rounds.incrementAndGet() == 1) {
                throw new IllegalStateException("The first round fails");
            }
            return Set.of(SILENT, REFUSING, THERE);
        }, () -> Set.of(SILENT, REFUSING, THERE))) {
            returning.start();
            assertTrue(replaced.tryAcquire(2, 6 * PeerReturn.INTERVAL_MILLIS, TimeUnit.MILLISECONDS), "asked again");
            assertEquals(1, silentAsked.get(), "one question at a time");
            assertTrue(thereAsked.get() >= 1);
            assertEquals(0, othersReplaced.get(), "who answers keeps the connection");
        } finally {
            end.countDown();
        }
    }

    /** A follower sends nothing to the other one, and may have to as soon as it leads. */
    @Test
    @Timeout(60)
    void aPeerThatNobodyNeedsNowIsAskedMoreSeldomUntilItIsMissing() throws Exception {
        var asked = new java.util.concurrent.LinkedBlockingQueue<Long>();
        var rpc = (RaftServerRpc) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {RaftServerRpc.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("handleException")) {
                        return null;
                    }
                    asked.add(System.nanoTime());
                    throw Status.UNAVAILABLE.asRuntimeException();
                });
        long began = System.nanoTime();
        try (var returning = new PeerReturn(rpc, Set::of, () -> Set.of(REFUSING))) {
            returning.start();
            long first = asked.poll(30, TimeUnit.SECONDS);
            assertTrue(first - began >= TimeUnit.MILLISECONDS.toNanos(PeerReturn.ALL_ROUNDS * PeerReturn.INTERVAL_MILLIS));
            long next = asked.poll(30, TimeUnit.SECONDS);
            assertTrue(next - first < TimeUnit.MILLISECONDS.toNanos(4 * PeerReturn.INTERVAL_MILLIS), "asked again soon");
        }
    }
}
