package io.github.hisardb.client;

import com.google.protobuf.ByteString;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A program of a client that has nothing of HisarDB but this module and the protocol. A test of the server starts it, also
 * with Java 17. It writes and reads until its input ends, over connections that change with its files.
 *
 * <p>Arguments: the certificate, the key, the CAs of the nodes, the incarnation of the cluster in hexadecimal digits, and
 * {@code node=host:port} for each node.
 */
public final class ClientProgram {
    private static final Duration LIMIT = Duration.ofSeconds(50);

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
            var cluster = new HisarDbClient(nodes, incarnation);
            var ordered = cluster.createOrdered("client-program-ordered", List.of(ByteString.copyFromUtf8("k-5")), LIMIT);
            var hashed = cluster.createHashed("client-program-hashed", LIMIT);
            for (int i = 0; !over.get(); i++) {
                var key = ByteString.copyFromUtf8("k-" + i % 10);
                var value = ByteString.copyFromUtf8("v" + i);
                for (var each : List.of(ordered, hashed)) {
                    var at = each == ordered ? Key.of(key) : Key.of(key, ByteString.EMPTY);
                    each.put(at, value, LIMIT);
                    var found = each.get(at, LIMIT);
                    if (!found.equals(Optional.of(value))) {
                        throw new IllegalStateException("Wrote " + value.toStringUtf8() + " and read " + found);
                    }
                }
                if (i == 0) {
                    System.out.println("wrote and read");
                }
                Thread.sleep(20);
            }
            System.out.println("ends with problem " + nodes.problem().orElse("none"));
        }
    }
}
