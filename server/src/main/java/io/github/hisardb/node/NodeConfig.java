package io.github.hisardb.node;

import com.google.protobuf.ByteString;
import io.github.hisardb.config.YamlFields;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.placement.KeyspaceMapFile;
import io.github.hisardb.point.NodeRuntime;
import io.github.hisardb.point.ClientTls;
import io.github.hisardb.point.PeerTls;
import io.github.hisardb.tls.Certificates;
import io.github.hisardb.tls.InvalidTls;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import org.yaml.snakeyaml.error.YAMLException;

/**
 * The configuration of a node (ADR 0015 decision 5), read from one YAML file:
 *
 * <pre>{@code
 * version: 1
 * node: "node-a"
 * data: "/var/lib/hisardb"
 * map:
 *   file: "/etc/hisardb/map.yaml"
 *   digest: "<64 hexadecimal digits>"
 * peers:
 *   listen: "127.0.0.1:7401"
 *   addresses: {node-a: ["127.0.0.1:7401"], node-b: ["127.0.0.1:7402"], node-c: ["127.0.0.1:7403"]}
 *   tls: {certificate: "/etc/hisardb/peer/tls.crt", key: "/etc/hisardb/peer/tls.key", ca: "/etc/hisardb/peer/ca.crt"}
 * clients:
 *   listen: "127.0.0.1:7501"
 * health:
 *   listen: "127.0.0.1:7601"
 * storage:
 *   voters: 48
 * memory:
 *   blockCacheBytes: 1073741824
 * }</pre>
 *
 * <p>{@code peers} may have an {@code address} with {@code {node}} for the ID of a node, for all nodes that
 * {@code addresses} does not name. Without {@code tls} all nodes are on this host, and so are
 * all clients without {@code tls} in {@code clients}. {@code storage}, {@code memory} and their entries may be left out. Everything else is required, and nothing
 * unknown is accepted. Reading it writes nothing.
 *
 * @param addresses where each node is, for all nodes of the map and all that the file names
 * @param peerTls how the nodes prove who they are, or null if all are on this host
 * @param clientTls how the node and its clients prove who they are, or null if all clients are on this host
 */
public record NodeConfig(String node, Path data, KeyspaceMap map, Place peerListen, PeerTls peerTls,
        Map<String, List<Place>> addresses, String addressPattern, Place clientListen, ClientTls clientTls,
        Place healthListen, NodeRuntime.Limits limits) {
    /** The file for the commands of an operator, in the data directory. */
    public static final String CONTROL_SOCKET = io.github.hisardb.point.ControlSocket.FILE;
    /** What the address of a Unix domain socket holds on macOS, without the final zero. Linux has 107. */
    private static final int MAX_SOCKET_PATH_BYTES = 103;
    private static final int MAX_FILE_BYTES = 1024 * 1024;
    private static final int VERSION = 1;
    private static final String PEER_TLS = "TLS, which is 'tls' in 'peers'";
    private static final String CLIENT_TLS = "TLS, which is 'tls' in 'clients'";
    private static final String NODE = "{node}";
    private static final Pattern DIGEST = Pattern.compile("[0-9a-fA-F]{64}");
    private static final Pattern HOST = Pattern.compile("[A-Za-z0-9]([A-Za-z0-9.-]{0,251}[A-Za-z0-9])?");

    /** A host and its port. */
    public record Place(String host, int port) {
        static Place parse(String text, String what) {
            int colon = text.lastIndexOf(':');
            if (colon <= 0) {
                throw new IllegalArgumentException(what + " '" + text + "' is not a host and a port");
            }
            String host = text.substring(0, colon);
            String digits = text.substring(colon + 1);
            int port = digits.matches("[1-9][0-9]{0,4}") ? Integer.parseInt(digits) : 0;
            if (!HOST.matcher(host).matches() || host.contains("..") || port < 1 || port > 65_535) {
                throw new IllegalArgumentException(what + " '" + text + "' is not a host and a port");
            }
            return new Place(host, port);
        }

        /** The only host that needs no TLS. A name may lead elsewhere. */
        public boolean isLoopback() {
            return host.equals("127.0.0.1");
        }

        @Override
        public String toString() {
            return host + ":" + port;
        }
    }

    /** The file does not hold a configuration with which a node can start. */
    public static final class InvalidConfigException extends IOException {
        InvalidConfigException(String message) {
            super(message);
        }

        InvalidConfigException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** @throws InvalidConfigException if a node cannot start with this file, or with the map that it names */
    public static NodeConfig read(Path file) throws InvalidConfigException {
        byte[] yaml = load(file);
        try {
            return parse(yaml);
        } catch (YAMLException | IllegalArgumentException invalid) {
            throw new InvalidConfigException("Invalid configuration " + file + ": " + invalid.getMessage(), invalid);
        } catch (IOException map) {
            throw new InvalidConfigException("The keyspace map of the configuration " + file + " cannot be used: "
                    + (map instanceof KeyspaceMapFile.InvalidMapException ? map.getMessage() : map), map);
        }
    }

    /**
     * Where a node that runs with this file has its data, for a command to it. Nothing else is looked at: its certificates may
     * have ended meanwhile, and then an operator needs the command most.
     *
     * @throws InvalidConfigException if the file does not say it
     */
    public static Path data(Path file) throws InvalidConfigException {
        byte[] yaml = load(file);
        try {
            return data(root(yaml));
        } catch (YAMLException | IllegalArgumentException invalid) {
            throw new InvalidConfigException("Invalid configuration " + file + ": " + invalid.getMessage(), invalid);
        }
    }

    private static byte[] load(Path file) throws InvalidConfigException {
        final byte[] yaml;
        try (var in = Files.newInputStream(file)) {
            yaml = in.readNBytes(MAX_FILE_BYTES + 1);
        } catch (IOException unreadable) {
            throw new InvalidConfigException("The configuration " + file + " cannot be read: " + unreadable, unreadable);
        }
        if (yaml.length > MAX_FILE_BYTES) {
            throw new InvalidConfigException("The configuration has more than " + MAX_FILE_BYTES + " bytes");
        }
        return yaml;
    }

    private static YamlFields root(byte[] yaml) {
        var root = new YamlFields(YamlFields.load(yaml), "The configuration",
                Set.of("version", "node", "data", "map", "peers", "clients", "health", "storage", "memory"));
        if (root.integer("version") != VERSION) {
            throw new IllegalArgumentException("Unsupported version of the configuration");
        }
        return root;
    }

    private static Path data(YamlFields root) {
        Path data = path(root.text("data"), "The data directory");
        requireData(data);
        return data;
    }

    private static NodeConfig parse(byte[] yaml) throws IOException {
        var root = root(yaml);
        String node = root.text("node");
        if (!KeyspaceMap.isNodeId(node)) {
            throw new IllegalArgumentException("Invalid node ID '" + node + "'");
        }
        Path data = data(root);

        var peers = root.fields("peers", Set.of("listen", "address", "addresses", "tls"));
        var clients = root.fields("clients", Set.of("listen", "tls", "connections"));
        var health = root.fields("health", Set.of("listen"));
        var peerListen = Place.parse(peers.text("listen"), "The address on which the node listens for others");
        var clientListen = Place.parse(clients.text("listen"), "The address on which the node listens for clients");
        var healthListen = Place.parse(health.text("listen"), "The address of the health endpoint");
        requireKnownHost(healthListen, "The health endpoint");
        requireKnownHost(peerListen, "The endpoint for other nodes");
        requireKnownHost(clientListen, "The endpoint for clients");
        var peerTls = peers.has("tls") ? tls(peers, (certificate, key, ca) -> PeerTls.read(node, certificate, key, ca)) : null;
        var clientTls = clients.has("tls") ? tls(clients, (certificate, key, ca) -> ClientTls.read(node, certificate, key, ca,
                peerTls)) : null;
        if (peerTls == null) {
            requireLoopback(peerListen, "The endpoint for other nodes", PEER_TLS);
        }
        if (clientTls == null) {
            requireLoopback(clientListen, "The endpoint for clients", CLIENT_TLS);
        }
        if (IntStream.of(peerListen.port(), clientListen.port(), healthListen.port()).distinct().count() != 3) {
            throw new IllegalArgumentException("Each endpoint needs a port of its own");
        }

        var limits = limits(root, clients);
        var mapFields = root.fields("map", Set.of("file", "digest"));
        String digest = mapFields.text("digest");
        if (!DIGEST.matcher(digest).matches()) {
            throw new IllegalArgumentException("The digest of the keyspace map needs 64 hexadecimal digits");
        }
        var map = KeyspaceMapFile.read(path(mapFields.text("file"), "The keyspace map"),
                ByteString.copyFrom(HexFormat.of().parseHex(digest)));
        String pattern = peers.has("address") ? peers.text("address") : null;
        var addresses = addresses(peers, pattern, map, node, peerTls != null);
        if (peerTls == null && !addresses.get(node).contains(peerListen)) {
            throw new IllegalArgumentException("The other nodes would reach this one at " + addresses.get(node)
                    + ", and it listens on " + peerListen);
        }
        String objection = NodeRuntime.objection(map, node, limits);
        if (objection != null) {
            throw new IllegalArgumentException(objection);
        }
        return new NodeConfig(node, data, map, peerListen, peerTls, addresses, pattern, clientListen, clientTls,
                healthListen, limits);
    }

    private static void requireKnownHost(Place listen, String what) {
        if (new java.net.InetSocketAddress(listen.host(), listen.port()).isUnresolved()) {
            throw new IllegalArgumentException(what + " cannot listen on " + listen + ", because nobody knows that host");
        }
    }

    private static Map<String, List<Place>> addresses(YamlFields peers, String pattern, KeyspaceMap map, String node,
            boolean tls) {
        var found = new TreeMap<String, List<Place>>();
        if (peers.has("addresses")) {
            if (!(peers.values().get("addresses") instanceof Map<?, ?> named)) {
                throw new IllegalArgumentException("'addresses' is not a mapping");
            }
            named.forEach((id, places) -> {
                if (!(id instanceof String text) || !KeyspaceMap.isNodeId(text)) {
                    throw new IllegalArgumentException("'addresses' has the invalid node ID '" + id + "'");
                }
                if (!(places instanceof List<?> list) || list.isEmpty()) {
                    throw new IllegalArgumentException("'addresses' needs a list of places for " + text);
                }
                found.put(text, list.stream().map(place -> {
                    if (!(place instanceof String one)) {
                        throw new IllegalArgumentException("A place of " + text + " is not a text");
                    }
                    return Place.parse(one, "The address of " + text);
                }).distinct().toList());
            });
        }
        if (pattern != null && !pattern.contains(NODE)) {
            throw new IllegalArgumentException("'address' has no " + NODE + ", so all nodes would be at the same place");
        }
        var needed = new TreeSet<String>();
        needed.add(node);
        map.ranges().forEach(range -> needed.addAll(range.voters()));
        for (String id : needed) {
            if (!found.containsKey(id)) {
                if (pattern == null) {
                    throw new IllegalArgumentException("Nothing says where the node " + id + " is");
                }
                found.put(id, List.of(Place.parse(pattern.replace(NODE, id), "The address of " + id)));
            }
        }
        var owners = new HashMap<Place, String>();
        found.forEach((id, places) -> places.forEach(place -> {
            requireUsable(id, place, tls);
            String other = owners.put(place, id);
            if (other != null) {
                throw new IllegalArgumentException("The nodes " + other + " and " + id + " are both at " + place);
            }
        }));
        return Map.copyOf(found);
    }

    private static NodeRuntime.Limits limits(YamlFields root, YamlFields clients) {
        var storage = root.has("storage") ? root.fields("storage", Set.of("voters", "reserveBytes", "headroomBytes")) : null;
        var memory = root.has("memory")
                ? root.fields("memory", Set.of("blockCacheBytes", "memtableBytes", "logCacheBytes")) : null;
        Long voters = positive(storage, "voters");
        Long connections = positive(clients, "connections");
        return new NodeRuntime.Limits(voters == null ? null : (int) Math.min(voters, Integer.MAX_VALUE),
                positive(storage, "reserveBytes"), positive(storage, "headroomBytes"), positive(memory, "blockCacheBytes"),
                positive(memory, "memtableBytes"), positive(memory, "logCacheBytes"),
                connections == null ? null : (int) Math.min(connections, Integer.MAX_VALUE));
    }

    /** Where a node is. One that the file does not name, because it is new, is where the pattern says. */
    List<Place> places(String id) {
        var named = addresses.get(id);
        if (named != null || addressPattern == null || !KeyspaceMap.isNodeId(id)) {
            return named == null ? List.of() : named;
        }
        try {
            var place = Place.parse(addressPattern.replace(NODE, id), "The address of " + id);
            requireUsable(id, place, peerTls != null);
            return List.of(place);
        } catch (IllegalArgumentException noPlace) {
            return List.of();
        }
    }

    /** What the running node needs. */
    NodeRuntime.Settings settings() {
        return new NodeRuntime.Settings(node, data, map, addresses.keySet(), id -> places(id).stream()
                .map(place -> java.net.InetSocketAddress.createUnresolved(place.host(), place.port())).toList(), peerListen.host(), peerListen.port(), peerTls,
                clientListen.host(), clientListen.port(), clientTls,
                new java.net.InetSocketAddress(healthListen.host(), healthListen.port()), limits);
    }

    private static Long positive(YamlFields fields, String key) {
        if (fields == null || !fields.has(key)) {
            return null;
        }
        long value = fields.integer(key);
        if (value <= 0) {
            throw new IllegalArgumentException("'" + key + "' must be positive");
        }
        return value;
    }

    private static Path path(String text, String what) {
        try {
            var path = Path.of(text);
            if (!path.isAbsolute() || !path.equals(path.normalize())) {
                throw new IllegalArgumentException(what + " needs an absolute path without '.' and '..', not '" + text + "'");
            }
            return path;
        } catch (InvalidPathException invalid) {
            throw new IllegalArgumentException(what + " has an invalid path: " + invalid.getMessage(), invalid);
        }
    }

    private static void requireData(Path data) {
        if (Files.exists(data) ? !Files.isDirectory(data) : data.getParent() == null || !Files.isDirectory(data.getParent())) {
            throw new IllegalArgumentException("The data directory " + data + " is neither a directory nor in one");
        }
        int length = data.resolve(CONTROL_SOCKET).toString().getBytes(StandardCharsets.UTF_8).length;
        if (length > MAX_SOCKET_PATH_BYTES) {
            throw new IllegalArgumentException("The path of the data directory is too long by "
                    + (length - MAX_SOCKET_PATH_BYTES) + " bytes for the socket that is in it");
        }
    }

    @FunctionalInterface
    private interface Tls<T> {
        T read(Path certificate, Path key, Path ca) throws InvalidTls;
    }

    private static <T> T tls(YamlFields endpoint, Tls<T> tls) {
        var files = endpoint.fields("tls", Set.of("certificate", "key", "ca"));
        try {
            return tls.read(path(files.text("certificate"), "The certificate"), path(files.text("key"), "The key"),
                    path(files.text("ca"), "The CA file"));
        } catch (InvalidTls unusable) {
            throw new IllegalArgumentException(unusable.getMessage(), unusable);
        }
    }

    /** With TLS a node may be anywhere, but its ID has to fit into a certificate. */
    private static void requireUsable(String id, Place place, boolean tls) {
        if (!tls) {
            requireLoopback(place, "The address of " + id, PEER_TLS);
        } else if (!Certificates.canName(id)) {
            throw new IllegalArgumentException("The node ID '" + id + "' cannot be in a certificate. It needs lower-case"
                    + " letters, digits and hyphens, at most 63");
        }
    }

    private static void requireLoopback(Place place, String what, String needs) {
        if (!place.isLoopback()) {
            throw new IllegalArgumentException(what + ", " + place + ", is not on 127.0.0.1. That needs " + needs);
        }
    }
}
