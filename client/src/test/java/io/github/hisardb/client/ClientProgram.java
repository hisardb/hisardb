package io.github.hisardb.client;

import com.google.protobuf.ByteString;
import io.github.hisardb.v1.GetRequest;
import io.github.hisardb.v1.PointServiceGrpc;
import io.github.hisardb.v1.PutRequest;
import io.grpc.StatusRuntimeException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

/**
 * A program of a client that has nothing of HisarDB but this module and the protocol. A test of the server starts it, also
 * with Java 17. It writes and reads until its input ends, over connections that change with its files.
 *
 * <p>Arguments: the certificate, the key, the CAs of the nodes, the incarnation of the cluster in hexadecimal digits, and
 * {@code node=host:port} for each node.
 */
public final class ClientProgram {
    private static final SecureRandom RANDOM = new SecureRandom();

    private ClientProgram() {}

    public static void main(String[] arguments) throws Exception {
        var places = new TreeMap<String, String>();
        for (String each : List.of(arguments).subList(4, arguments.length)) {
            places.put(each.substring(0, each.indexOf('=')), each.substring(each.indexOf('=') + 1));
        }
        var incarnation = ByteString.copyFrom(HexFormat.of().parseHex(arguments[3]));
        var over = new AtomicBoolean();
        var input = new Thread(() -> {
            try {
                System.in.readAllBytes();
            } catch (java.io.IOException closed) {
                // It has ended too.
            }
            over.set(true);
        });
        input.setDaemon(true);
        input.start();
        var tls = NodeTls.read(Path.of(arguments[0]), Path.of(arguments[1]), Path.of(arguments[2]));
        try (var nodes = new NodeChannels(places, tls)) {
            System.out.println("runs with Java " + Runtime.version().feature());
            for (int i = 0; !over.get(); i++) {
                var key = ByteString.copyFromUtf8("client-program-" + i % 10);
                var value = ByteString.copyFromUtf8("v" + i);
                // The same identity each time, so that the write happens once.
                var put = PutRequest.newBuilder().setKey(key).setValue(value).setClusterIncarnation(incarnation)
                        .setMutationId(mutation()).build();
                ask(nodes, List.copyOf(places.keySet()), stub -> stub.put(put));
                var found = ask(nodes, List.copyOf(places.keySet()),
                        stub -> stub.get(GetRequest.newBuilder().setKey(key).build()));
                if (!found.getValue().equals(value)) {
                    throw new IllegalStateException("Wrote " + value.toStringUtf8() + " and read " + found);
                }
                if (i == 0) {
                    System.out.println("wrote and read");
                }
                Thread.sleep(20);
            }
            System.out.println("ends with problem " + nodes.problem().orElse("none"));
        }
    }

    /** Asks one node after the other until the leader answers. */
    private static <T> T ask(NodeChannels nodes, List<String> names, Function<PointServiceGrpc.PointServiceBlockingStub, T> call)
            throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(50);
        for (int turn = 0; ; turn++) {
            var channel = nodes.to(names.get(turn % names.size())).orElseThrow();
            try {
                return call.apply(PointServiceGrpc.newBlockingStub(channel).withDeadlineAfter(3, TimeUnit.SECONDS));
            } catch (StatusRuntimeException failed) {
                if (System.nanoTime() > until) {
                    throw failed;
                }
                Thread.sleep(5);
            }
        }
    }

    /** A UUID of version 7. */
    private static ByteString mutation() {
        return ByteString.copyFrom(ByteBuffer.allocate(16)
                .putLong(System.currentTimeMillis() << 16 | 0x7000 | RANDOM.nextInt(0x1000))
                .putLong(Long.MIN_VALUE | RANDOM.nextLong() >>> 2).array());
    }
}
