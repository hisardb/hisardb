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
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.thirdparty.io.grpc.netty.NettyServerBuilder;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

@Timeout(60)
class NewestGroupTest {
    private static final Ownership RANGE = new Ownership(1, ByteString.copyFrom(new byte[32]), new UUID(0, 1),
            ByteString.EMPTY, null);

    enum Absence { REFUSES, SILENT, REFUSES_THEN_SILENT }

    /** gRPC alone fails every question for a growing time after refusals, and for as long as a silent connection hangs. */
    @ParameterizedTest
    @EnumSource
    void aNodeThatWasAwayAnswersTheFirstQuestionAfterItIsBack(Absence absence) throws Exception {
        String address = PointFaultCluster.newPeers().getFirst().getAddress();
        var held = Collections.synchronizedList(new ArrayList<Socket>());
        try (var asks = new NewestGroup(RaftPeerId.valueOf("n1"), Duration.ofSeconds(2))) {
            if (absence != Absence.SILENT) {
                // Then the wait of gRPC that is left is longer than a question lasts in most runs.
                for (long until = System.nanoTime() + 6_000_000_000L; System.nanoTime() < until;) {
                    assertEquals(Status.Code.UNAVAILABLE, answer(asks, address));
                    Thread.sleep(100);
                }
            }
            if (absence != Absence.REFUSES) {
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
                    assertEquals(Status.Code.DEADLINE_EXCEEDED, answer(asks, address));
                    assertEquals(Status.Code.DEADLINE_EXCEEDED, answer(asks, address));
                    silent.close();
                    accepting.join();
                }
            }
            var server = NettyServerBuilder.forAddress(socket(address))
                    .addService(NewestGroup.definition(RaftPeerId.valueOf("n2"), range -> null)).build().start();
            try {
                // It has nothing of the range and says so.
                assertEquals(Status.Code.NOT_FOUND, answer(asks, address));
            } finally {
                server.shutdownNow();
            }
        } finally {
            for (var socket : held) {
                socket.close();
            }
        }
    }

    private static InetSocketAddress socket(String address) {
        return new InetSocketAddress("127.0.0.1", Integer.parseInt(address.substring(address.indexOf(':') + 1)));
    }

    private static Status.Code answer(NewestGroup asks, String address) {
        var asked = asks.ask(RANGE, ByteString.copyFrom(new byte[16]), List.of(address));
        var failed = assertThrows(ExecutionException.class, () -> asked.answers().get(address).get());
        return Status.fromThrowable(failed).getCode();
    }
}
