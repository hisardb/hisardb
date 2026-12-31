package io.github.hisardb.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.hisardb.placement.KeyspaceMapFile;
import io.github.hisardb.point.NodeRuntime;
import io.github.hisardb.point.TestCertificates;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class NodeConfigTest {
    private static final String MAP = """
            version: 1
            incarnation: "00112233445566778899aabbccddeeff"
            epoch: 1
            ranges:
              - to: "utf8:m"
                group: "6f1c0f1e-6f0e-4a53-9d5e-0d6f1f3f0a01"
                voters: ["node-a", "node-b", "node-c"]
                preferredLeader: "node-a"
              - from: "utf8:m"
                group: "6f1c0f1e-6f0e-4a53-9d5e-0d6f1f3f0a02"
                voters: ["node-a", "node-b", "node-c"]
                preferredLeader: "node-b"
            """;

    /** In /tmp, because a socket has to fit into the data directory. */
    @TempDir(factory = ShortDirectory.class)
    Path directory;

    static final class ShortDirectory implements org.junit.jupiter.api.io.TempDirFactory {
        @Override
        public Path createTempDirectory(org.junit.jupiter.api.extension.AnnotatedElementContext element,
                org.junit.jupiter.api.extension.ExtensionContext context) throws IOException {
            return Files.createTempDirectory(Path.of("/tmp"), "hisardb-").toRealPath();
        }
    }

    private String valid;

    @BeforeEach
    void writeMap() throws IOException {
        var map = Files.writeString(directory.resolve("map.yaml"), MAP);
        String digest = HexFormat.of().formatHex(KeyspaceMapFile.readUnchecked(map).digest().toByteArray());
        valid = """
                version: 1
                node: "node-a"
                data: "%s/data"
                map:
                  file: "%s"
                  digest: "%s"
                peers:
                  listen: "127.0.0.1:7401"
                  addresses:
                    node-a: ["127.0.0.1:7401"]
                    node-b: ["127.0.0.1:7402", "127.0.0.1:7412"]
                    node-c: ["127.0.0.1:7403"]
                clients:
                  listen: "127.0.0.1:7501"
                health:
                  listen: "127.0.0.1:7601"
                """.formatted(directory, map, digest);
    }

    private NodeConfig read(String yaml) throws IOException {
        return NodeConfig.read(Files.writeString(directory.resolve("node.yaml"), yaml));
    }

    private List<String> files() throws IOException {
        try (var files = Files.walk(directory)) {
            return files.map(Path::toString).sorted().toList();
        }
    }

    @Test
    void readsAllAndWritesNothing() throws IOException {
        var file = Files.writeString(directory.resolve("node.yaml"), valid
                .replace("clients:\n", "clients:\n  connections: 100\n")
                + "storage: {voters: 48, reserveBytes: 5000000000, headroomBytes: 1}\n"
                + "memory: {blockCacheBytes: 1000000000, memtableBytes: 600000000, logCacheBytes: 300000000}\n");
        var before = files();
        var config = NodeConfig.read(file);
        assertEquals("node-a", config.node());
        assertEquals(directory.resolve("data"), config.data());
        assertEquals(2, config.map().ranges().size());
        assertEquals(new NodeConfig.Place("127.0.0.1", 7401), config.peerListen());
        assertEquals(Map.of("node-a", List.of("127.0.0.1:7401"), "node-b", List.of("127.0.0.1:7402", "127.0.0.1:7412"),
                "node-c", List.of("127.0.0.1:7403")), config.addresses().entrySet().stream().collect(
                        java.util.stream.Collectors.toMap(Map.Entry::getKey,
                                entry -> entry.getValue().stream().map(Object::toString).toList())));
        assertEquals("127.0.0.1:7501", config.clientListen().toString());
        assertEquals("127.0.0.1:7601", config.healthListen().toString());
        assertEquals(new NodeRuntime.Limits(48, 5_000_000_000L, 1L, 1_000_000_000L, 600_000_000L, 300_000_000L, 100),
                config.limits());
        assertEquals(before, files());
    }

    @Test
    void theLimitsMayBeLeftOut() throws IOException {
        assertEquals(new NodeRuntime.Limits(null, null, null, null, null, null, null), read(valid).limits());
    }

    /** One change of a valid file each, and what the message has to say. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            version: 1                     | version: 2                          | Unsupported version
            node: "node-a"                 | node: "node a"                      | Invalid node ID
            node: "node-a"                 | node: 5                             | needs a text for 'node'
            node: "node-a"                 | name: "node-a"                      | unknown entry 'name'
            node: "node-a"                 | node: "node-b"                      | listens on 127.0.0.1:7401
            node: "node-a"                 | node: "node-d"                      | where the node node-d is
            clients:                       | peers:                              | duplicate key
            digest: "                      | digest: "0                          | 64 hexadecimal digits
            /map.yaml                      | /other.yaml                         | NoSuchFileException
            /data"                         | /absent/data"                       | neither a directory nor in one
            /data"                         | /map.yaml"                          | neither a directory nor in one
            /data"                         | /a/../data"                         | absolute path
            node-c: ["127.0.0.1:7403"]     | node-d: ["127.0.0.1:7403"]          | where the node node-c is
            node-c: ["127.0.0.1:7403"]     | node-c: "127.0.0.1:7403"            | needs a list of places for node-c
            node-c: ["127.0.0.1:7403"]     | node-c: []                          | needs a list of places for node-c
            node-c: ["127.0.0.1:7403"]     | node-c: ["127.0.0.1:7412"]          | are both at 127.0.0.1:7412
            node-c: ["127.0.0.1:7403"]     | node-c: ["127.0.0.1"]               | not a host and a port
            node-c: ["127.0.0.1:7403"]     | node-c: ["127.0.0.1:0"]             | not a host and a port
            node-c: ["127.0.0.1:7403"]     | node-c: ["127.0.0.1:65536"]         | not a host and a port
            node-c: ["127.0.0.1:7403"]     | node-c: ["node-c.example:7403"]     | needs TLS
            node-c: ["127.0.0.1:7403"]     | node-c: ["localhost:7403"]          | needs TLS
            listen: "127.0.0.1:7501"       | listen: "0.0.0.0:7501"              | needs TLS
            listen: "127.0.0.1:7501"       | listen: "127.0.0.1:7401"            | port of its own
            listen: "127.0.0.1:7601"       | listen: "127.0.0.1:7501"            | port of its own
            clients:                       | storage: {voters: 1}\\nclients:     | may have only 1
            clients:                       | storage: {reserveBytes: 9}\\nclients: | Replay debt bound exceeds the restart reserve
            clients:                       | storage: {voters: 49}\\nclients:    | holds at most 48
            clients:                       | memory: {memtableBytes: 1}\\nclients: | memtables need at least
            clients:                       | memory: {logCacheBytes: 1}\\nclients: | the Raft log needs at least
            clients:                       | memory: {heapBytes: 1}\\nclients:   | unknown entry 'heapBytes'
            clients:                       | storage: {voters: 0}\\nclients:     | must be positive
            clients:                       | storage: {voters: "9"}\\nclients:   | needs an integer
            clients:                       | storage: {disks: 9}\\nclients:      | unknown entry 'disks'
            clients:                       | clients:\\n  tls: {}                | needs a text for 'certificate'
            clients:                       | clients:\\n  connections: 0      | must be positive
            clients:                       | ? [                                 | Invalid configuration
            """)
    void refusesAFileThatIsWrong(String part, String instead, String why) throws IOException {
        assertTrue(valid.contains(part), part);
        int at = valid.indexOf(part);
        String changed = valid.substring(0, at) + instead.replace("\\n", "\n") + valid.substring(at + part.length());
        var refused = assertThrows(NodeConfig.InvalidConfigException.class, () -> read(changed));
        assertTrue(refused.getMessage().contains(why), refused.getMessage());
    }

    @Test
    void refusesAMapThatIsNotTheExpectedOne() throws IOException {
        Files.writeString(directory.resolve("map.yaml"), MAP.replace("epoch: 1", "epoch: 2"));
        var refused = assertThrows(NodeConfig.InvalidConfigException.class, () -> read(valid));
        assertTrue(refused.getMessage().contains("expected was"), refused.getMessage());
    }

    @Test
    void withTlsTheNodesMayBeAnywhere() throws Exception {
        var ca = TestCertificates.ca();
        Files.writeString(directory.resolve("ca.crt"), TestCertificates.pem(ca.certificate()));
        ca.issue("node-a").make().write(directory, "node-a");
        ca.issue("node-b").make().write(directory, "node-b");
        String tls = "  tls: {certificate: \"" + directory + "/node-a.crt\", key: \"" + directory + "/node-a.key\", ca: \""
                + directory + "/ca.crt\"}\n";
        String config = valid.replaceFirst("(?s)  listen: \"127.0.0.1:7401\".*?clients:", java.util.regex.Matcher
                .quoteReplacement("  listen: \"0.0.0.0:7400\"\n  address: \"{node}.peers:7400\"\n" + tls + "clients:"));
        var read = read(config);
        assertEquals("node-c.peers:7400", read.places("node-c").getFirst().toString());
        assertEquals("a-new-node.peers:7400", read.places("a-new-node").getFirst().toString());
        assertEquals(List.of(), read.places("Not.a.label"));

        for (var wrong : Map.of("node-a.crt", "is for [node-b] and not for the node node-a", "node-a.key", "does not belong",
                "ca.crt", "no certificate").entrySet()) {
            String other = wrong.getKey().equals("ca.crt") ? "node-b.key" : wrong.getKey().replace("node-a", "node-b");
            var refused = assertThrows(NodeConfig.InvalidConfigException.class,
                    () -> read(config.replace("/" + wrong.getKey(), "/" + other)));
            assertTrue(refused.getMessage().contains(wrong.getValue()), refused.getMessage());
        }
        var refused = assertThrows(NodeConfig.InvalidConfigException.class, () -> read(config.replace(tls, "")));
        assertTrue(refused.getMessage().contains("needs TLS"), refused.getMessage());
        refused = assertThrows(NodeConfig.InvalidConfigException.class, () -> read(config.replace("  tls:",
                "  addresses: {Node_D: [\"d.peers:7400\"]}\n  tls:")));
        assertTrue(refused.getMessage().contains("cannot be in a certificate"), refused.getMessage());
        refused = assertThrows(NodeConfig.InvalidConfigException.class, () -> read(config.replace("0.0.0.0:7400",
                "nowhere.invalid:7400")));
        assertTrue(refused.getMessage().contains("cannot listen on nowhere.invalid:7400"), refused.getMessage());
    }

    @Test
    void withTlsClientsMayBeAnywhere() throws Exception {
        var ca = TestCertificates.ca();
        Files.writeString(directory.resolve("ca.crt"), TestCertificates.pem(ca.certificate()));
        ca.issue("node-a").usages(TestCertificates.SERVERS).make().write(directory, "node-a");
        ca.issue("node-a").make().write(directory, "peer");
        String tls = "\n  tls: {certificate: \"" + directory + "/node-a.crt\", key: \"" + directory + "/node-a.key\", ca: \""
                + directory + "/ca.crt\"}";
        String open = valid.replace("listen: \"127.0.0.1:7501\"", "listen: \"0.0.0.0:7501\"");
        String config = open.replace("listen: \"0.0.0.0:7501\"", "listen: \"0.0.0.0:7501\"" + tls);
        var read = read(config);
        assertEquals("0.0.0.0:7501", read.clientListen().toString());
        assertNotNull(read.clientTls());
        // On this host too, if the files are there.
        assertNotNull(read(valid.replace("listen: \"127.0.0.1:7501\"", "listen: \"127.0.0.1:7501\"" + tls)).clientTls());

        for (var wrong : Map.of(open, "needs TLS, which is 'tls' in 'clients'",
                config.replace("/node-a.", "/peer."), "for servers, and not for clients",
                config.replace("0.0.0.0:7501", "nowhere.invalid:7501"), "cannot listen on nowhere.invalid:7501",
                config.replace("  listen: \"127.0.0.1:7401\"", "  listen: \"127.0.0.1:7401\"" + tls.replace("/node-a.", "/peer.")),
                "is not separate from the CA of the nodes").entrySet()) {
            var refused = assertThrows(NodeConfig.InvalidConfigException.class, () -> read(wrong.getKey()));
            assertTrue(refused.getMessage().contains(wrong.getValue()), refused.getMessage());
        }
    }

    @Test
    void aPatternGivesThePlacesOfAllOtherNodes() {
        // Every place still has to be on this host, and there the pattern cannot tell two nodes apart.
        String pattern = valid.replaceAll("(?s)  addresses:.*?clients:", "  address: \"{node}.peers:7400\"\nclients:");
        var refused = assertThrows(NodeConfig.InvalidConfigException.class, () -> read(pattern));
        assertTrue(refused.getMessage().contains("node-a.peers:7400") && refused.getMessage().contains("needs TLS"),
                refused.getMessage());
        String same = valid.replaceAll("(?s)  addresses:.*?clients:", "  address: \"127.0.0.1:7401\"\nclients:");
        refused = assertThrows(NodeConfig.InvalidConfigException.class, () -> read(same));
        assertTrue(refused.getMessage().contains("has no {node}"), refused.getMessage());
    }

    @Test
    void refusesADirectoryInWhichNoSocketFits() throws IOException {
        var deep = Files.createDirectory(directory.resolve("d".repeat(100)));
        var refused = assertThrows(NodeConfig.InvalidConfigException.class,
                () -> read(valid.replace(directory + "/data", deep.toString())));
        assertTrue(refused.getMessage().contains("too long by"), refused.getMessage());
    }

    @Test
    void theCommandHasItsExitCodes() throws IOException {
        var said = new ByteArrayOutputStream();
        var stream = new PrintStream(said, true);
        var file = Files.writeString(directory.resolve("node.yaml"), valid);
        assertEquals(HisarDb.DONE, HisarDb.run(new String[] {"check", file.toString()}, stream, stream));
        assertTrue(said.toString().contains("gives it 2 of 2 ranges"), said.toString());
        assertEquals(HisarDb.CONFIGURATION,
                HisarDb.run(new String[] {"check", directory.resolve("absent").toString()}, stream, stream));
        assertEquals(HisarDb.USAGE, HisarDb.run(new String[] {"check"}, stream, stream));
        assertEquals(HisarDb.USAGE, HisarDb.run(new String[] {"serve", file.toString()}, stream, stream));
    }
}
