package io.github.hisardb.program;

import io.github.hisardb.client.Bytes;
import io.github.hisardb.client.HisarDbClient;
import io.github.hisardb.client.Key;
import io.github.hisardb.client.NodeTls;
import io.github.hisardb.client.Row;
import io.github.hisardb.client.ScanRange;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A program of a client that has nothing but the jar of this module. A test of the server starts it, also with Java 17. It
 * writes, reads and scans until its input ends, over connections that change with its files. It is in another package, so it
 * sees only what is public.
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
        var incarnation = Bytes.of(HexFormat.of().parseHex(arguments[3]));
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
        try (var cluster = HisarDbClient.open(places, tls, incarnation)) {
            System.out.println("runs with Java " + Runtime.version().feature());
            var ordered = cluster.createOrdered("client-program-ordered", List.of(Bytes.utf8("k-5")), LIMIT);
            var hashed = cluster.createHashed("client-program-hashed", LIMIT);
            for (int i = 0; !over.get(); i++) {
                var key = Bytes.utf8("k-" + i % 10);
                var value = Bytes.utf8("v" + i);
                for (var each : List.of(ordered, hashed)) {
                    var at = each == ordered ? Key.of(key) : Key.of(key, Bytes.EMPTY);
                    each.put(at, value, LIMIT);
                    var found = each.get(at, LIMIT);
                    if (!found.equals(Optional.of(value))) {
                        throw new IllegalStateException("Wrote " + value.toUtf8() + " and read " + found);
                    }
                    // Each of them lies in one group.
                    var range = each == ordered ? ScanRange.all().prefix(key) : ScanRange.partition(key);
                    try (var rows = each.scan(range, LIMIT)) {
                        var row = rows.next();
                        if (!row.equals(new Row(at, value)) || rows.hasNext()) {
                            throw new IllegalStateException("Wrote " + value.toUtf8() + " and scanned " + row);
                        }
                    }
                }
                if (i == 0) {
                    System.out.println("wrote and read");
                }
                Thread.sleep(20);
            }
            System.out.println("ends with problem " + cluster.problem().orElse("none"));
        }
    }
}
