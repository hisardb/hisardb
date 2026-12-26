package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** {@link NewestGroupTest} has the nodes that were away. */
@Timeout(60)
class PeerChannelsTest {
    private static final MethodDescriptor.Marshaller<byte[]> BYTES = new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(byte[] value) {
            return new ByteArrayInputStream(value);
        }

        @Override
        public byte[] parse(InputStream stream) {
            try {
                return stream.readAllBytes();
            } catch (IOException failed) {
                throw new UncheckedIOException(failed);
            }
        }
    };
    private static final MethodDescriptor<byte[], byte[]> ASK = MethodDescriptor.<byte[], byte[]>newBuilder()
            .setType(MethodDescriptor.MethodType.UNARY).setFullMethodName("test.Peer/Ask").setRequestMarshaller(BYTES)
            .setResponseMarshaller(BYTES).build();

    /** Each question that has arrived. The test answers it, or does not. */
    private final SynchronousQueue<StreamObserver<byte[]>> arrived = new SynchronousQueue<>();
    private Server server;
    private String address;

    @BeforeEach
    void start() throws IOException {
        server = NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
                .addService(ServerServiceDefinition.builder("test.Peer").addMethod(ASK,
                        ServerCalls.asyncUnaryCall((byte[] question, StreamObserver<byte[]> answer) -> {
                            try {
                                arrived.put(answer);
                            } catch (InterruptedException ending) {
                                Thread.currentThread().interrupt();
                            }
                        })).build()).build().start();
        address = "127.0.0.1:" + server.getPort();
    }

    @AfterEach
    void stop() {
        server.shutdownNow();
    }

    @Test
    void aQuestionThatFailsTakesNoOtherOneWithIt() throws Exception {
        try (var channels = new PeerChannels(Duration.ofSeconds(3))) {
            var never = channels.ask(address, ASK, new byte[] {1});
            arrived.take();
            Thread.sleep(1500);
            var late = channels.ask(address, ASK, new byte[] {2});
            var answer = arrived.take();
            assertEquals("DEADLINE_EXCEEDED", failure(never));
            // On another channel now.
            var next = channels.ask(address, ASK, new byte[] {3});
            var nextAnswer = arrived.take();
            answer.onNext(new byte[] {2});
            answer.onCompleted();
            assertArrayEquals(new byte[] {2}, late.get());
            nextAnswer.onNext(new byte[] {3});
            nextAnswer.onCompleted();
            assertArrayEquals(new byte[] {3}, next.get());
        }
    }

    @Test
    void aCloseEndsTheQuestionsOnEveryChannel() throws Exception {
        var channels = new PeerChannels(Duration.ofSeconds(8));
        var first = channels.ask(address, ASK, new byte[] {1});
        arrived.take();
        Thread.sleep(6000);
        // This one is left on the channel that the first one takes out of use, and the last one is on the next channel.
        var second = channels.ask(address, ASK, new byte[] {2});
        arrived.take();
        assertEquals("DEADLINE_EXCEEDED", failure(first));
        var third = channels.ask(address, ASK, new byte[] {3});
        arrived.take();
        long start = System.nanoTime();
        channels.close();
        assertEquals("UNAVAILABLE", failure(second));
        assertEquals("UNAVAILABLE", failure(third));
        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(3), "before their time was over");
        assertEquals("CANCELLED", failure(channels.ask(address, ASK, new byte[] {4})));
    }

    /** Like a node whose ranges have all lost their leader. While some still ask, others have been refused already. */
    @Test
    void manyQuestionsToANodeThatRefusesOnlyFail() throws Exception {
        String away = PointFaultCluster.newPeers().getFirst().getAddress();
        try (var channels = new PeerChannels(Duration.ofSeconds(5))) {
            for (long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(3); System.nanoTime() < until;) {
                var asked = new ArrayList<Future<byte[]>>();
                for (int i = 0; i < 100; i++) {
                    asked.add(channels.ask(away, ASK, new byte[] {1}));
                }
                for (var each : asked) {
                    assertEquals("UNAVAILABLE", failure(each));
                }
            }
        }
    }

    private static String failure(Future<byte[]> question) {
        assertThrows(ExecutionException.class, question::get);
        return PeerChannels.failure(question);
    }
}
