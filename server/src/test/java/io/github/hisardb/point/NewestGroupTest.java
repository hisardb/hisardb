package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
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
     * and one of the others does soon.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aNodeThatRefusedAnswersSoonAfterItIsBack(boolean once) throws Exception {
        String address = PointFaultCluster.newPeers().getFirst().getAddress();
        // The wait that is left after 6 s is longer than this in most runs.
        try (var asks = new NewestGroup(RaftPeerId.valueOf("n1"), Duration.ofSeconds(2))) {
            for (long until = System.nanoTime() + 6_000_000_000L; System.nanoTime() < until;) {
                assertEquals(Status.Code.UNAVAILABLE, answer(asks, address, false));
                Thread.sleep(100);
            }
            requireAnswer(asks, address, once);
        }
    }

    /** Nobody refuses anything: the connection stays, and what is sent there is lost. */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aNodeThatWentSilentAnswersSoonAfterItIsBack(boolean once) throws Exception {
        String address = PointFaultCluster.newPeers().getFirst().getAddress();
        var held = new ArrayList<Socket>();
        try (var asks = new NewestGroup(RaftPeerId.valueOf("n1"), Duration.ofSeconds(2))) {
            try (var silent = new ServerSocket()) {
                silent.bind(socket(address));
                var accepting = Thread.startVirtualThread(() -> {
                    try {
                        while (true) {
                            held.add(silent.accept());
                        }
                    } catch (IOException closed) {
                        // The node comes back.
                    }
                });
                assertEquals(Status.Code.DEADLINE_EXCEEDED, answer(asks, address, once));
                silent.close();
                accepting.join();
            }
            requireAnswer(asks, address, once);
        } finally {
            for (var socket : held) {
                socket.close();
            }
        }
    }

    /** Starts a node that has nothing of the range and says so. */
    private static void requireAnswer(NewestGroup asks, String address, boolean once) throws Exception {
        var server = NettyServerBuilder.forAddress(socket(address))
                .addService(NewestGroup.definition(RaftPeerId.valueOf("n2"), range -> null)).build().start();
        try {
            var answer = answer(asks, address, once);
            for (int i = 0; !once && i < 10 && answer != Status.Code.NOT_FOUND; i++) {
                Thread.sleep(100);
                answer = answer(asks, address, false);
            }
            assertEquals(Status.Code.NOT_FOUND, answer);
        } finally {
            server.shutdownNow();
        }
    }

    private static InetSocketAddress socket(String address) {
        return new InetSocketAddress("127.0.0.1", Integer.parseInt(address.substring(address.indexOf(':') + 1)));
    }

    private static Status.Code answer(NewestGroup asks, String address, boolean once) {
        var asked = asks.ask(RANGE, ByteString.copyFrom(new byte[16]), List.of(address), once);
        var failed = assertThrows(ExecutionException.class, () -> asked.answers().get(address).get());
        return Status.fromThrowable(failed).getCode();
    }
}
