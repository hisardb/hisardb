package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyServerBuilder;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(60)
class NewestGroupTest {
    private static final Ownership RANGE = new Ownership(1, ByteString.copyFrom(new byte[32]), new UUID(0, 1),
            ByteString.EMPTY, null);

    /**
     * A node is asked every 100 ms while it is away. gRPC waits longer and longer before it connects again, and until
     * then every question fails at once. The first question that counts by itself reaches the node after it is back,
     * and one of the others does within a second.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aNodeThatWasAwayAnswersSoonAfterItIsBack(boolean once) throws Exception {
        String address = PointFaultCluster.newPeers().getFirst().getAddress();
        try (var asks = new NewestGroup(RaftPeerId.valueOf("n1"), Duration.ofSeconds(5))) {
            for (long until = System.nanoTime() + 6_000_000_000L; System.nanoTime() < until;) {
                assertEquals(Status.Code.UNAVAILABLE, answer(asks, address, false));
                Thread.sleep(100);
            }
            var server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1",
                            Integer.parseInt(address.substring(address.indexOf(':') + 1))))
                    .addService(NewestGroup.definition(RaftPeerId.valueOf("n2"), range -> null)).build().start();
            try {
                // It has nothing of the range, and says so.
                assertEquals(Status.Code.NOT_FOUND, answer(asks, address, once));
            } catch (org.opentest4j.AssertionFailedError missed) {
                if (once) {
                    throw missed;
                }
                Thread.sleep(500);
                assertEquals(Status.Code.NOT_FOUND, answer(asks, address, false));
            } finally {
                server.shutdownNow();
            }
        }
    }

    private static Status.Code answer(NewestGroup asks, String address, boolean once) {
        var asked = asks.ask(RANGE, ByteString.copyFrom(new byte[16]), List.of(address), once);
        var failed = assertThrows(ExecutionException.class, () -> asked.answers().get(address).get());
        return Status.fromThrowable(failed).getCode();
    }
}
