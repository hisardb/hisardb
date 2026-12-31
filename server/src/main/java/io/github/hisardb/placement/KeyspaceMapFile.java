package io.github.hisardb.placement;

import com.google.protobuf.ByteString;
import io.github.hisardb.config.YamlFields;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.yaml.snakeyaml.error.YAMLException;

/**
 * Reads a {@link KeyspaceMap} from the YAML file of a deployment:
 *
 * <pre>{@code
 * version: 1
 * incarnation: "00112233445566778899aabbccddeeff"
 * epoch: 1
 * ranges:
 *   - to: "utf8:m"
 *     group: "6f1c0f1e-6f0e-4a53-9d5e-0d6f1f3f0a01"
 *     voters: ["node-a", "node-b", "node-c"]
 *     preferredLeader: "node-a"
 *   - from: "utf8:m"
 *     group: "6f1c0f1e-6f0e-4a53-9d5e-0d6f1f3f0a02"
 *     voters: ["node-a", "node-b", "node-c"]
 *     preferredLeader: "node-b"
 * }</pre>
 *
 * <p>A bound is {@code utf8:} and text or {@code hex:} and bytes. The first range has no {@code from} and the last no
 * {@code to}. Everything else is required, nothing unknown is accepted, and a text must not look like a number.
 *
 * <p>Version 2 is a map for collections (ADR 0016). It has {@code groups} instead of {@code ranges}, without bounds: the
 * first group has the number 0, and the order is part of the map.
 */
public final class KeyspaceMapFile {
    private static final int MAX_FILE_BYTES = 4 * 1024 * 1024;
    private static final int VERSION = 1;
    private static final int VERSION_NUMBERED = 2;

    private KeyspaceMapFile() {}

    /**
     * Reads {@code file} and compares it with {@code expectedDigest}, which the deployment gives separately.
     *
     * @throws InvalidMapException if the file is not a valid map or is not the expected one
     */
    public static KeyspaceMap read(Path file, ByteString expectedDigest) throws IOException {
        KeyspaceMap map = parse(readBounded(file));
        if (!map.digest().equals(expectedDigest)) {
            throw new InvalidMapException("The keyspace map has the digest " + hex(map.digest()) + ", expected was "
                    + hex(expectedDigest));
        }
        return map;
    }

    /** The map in {@code file} without a check of its digest: for the tool that prints the digest. */
    public static KeyspaceMap readUnchecked(Path file) throws IOException {
        return parse(readBounded(file));
    }

    /** The file does not hold the map that this node must use. */
    public static final class InvalidMapException extends IOException {
        InvalidMapException(String message) {
            super(message);
        }

        InvalidMapException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /**
     * The text of a file for {@code map}, which {@link #read} takes. Only for a numbered map: one with bounds of keys is not
     * for a node.
     *
     * <p>The epoch comes last. A file that was cut off has none then, and is refused. Otherwise one that ends after a whole
     * group would be a valid map with fewer groups.
     */
    public static String yaml(KeyspaceMap map) {
        if (!map.numbered()) {
            throw new IllegalArgumentException("Only a map with numbered groups is written");
        }
        var text = new StringBuilder("version: " + VERSION_NUMBERED + "\nincarnation: \"" + hex(map.incarnation())
                + "\"\ngroups:\n");
        for (var group : map.ranges()) {
            text.append("  - group: \"").append(group.groupId()).append("\"\n    voters: [\"")
                    .append(String.join("\", \"", group.voters())).append("\"]\n    preferredLeader: \"")
                    .append(group.preferredLeader()).append("\"\n");
        }
        text.append("epoch: ").append(map.epoch()).append('\n');
        // All of it is ASCII.
        if (text.length() > MAX_FILE_BYTES) {
            throw new IllegalArgumentException("The map would have more than " + MAX_FILE_BYTES + " bytes, and no node reads"
                    + " that");
        }
        return text.toString();
    }

    private static byte[] readBounded(Path file) throws IOException {
        try (var in = Files.newInputStream(file)) {
            byte[] bytes = in.readNBytes(MAX_FILE_BYTES + 1);
            if (bytes.length > MAX_FILE_BYTES) {
                throw new InvalidMapException("The keyspace map has more than " + MAX_FILE_BYTES + " bytes");
            }
            return bytes;
        }
    }

    static KeyspaceMap parse(byte[] yaml) throws InvalidMapException {
        try {
            var root = new YamlFields(YamlFields.load(yaml), "The keyspace map",
                    Set.of("version", "incarnation", "epoch", "ranges", "groups"));
            long version = root.integer("version");
            if (version != VERSION && version != VERSION_NUMBERED) {
                throw new IllegalArgumentException("Unsupported version of the keyspace map");
            }
            boolean numbered = version == VERSION_NUMBERED;
            if (root.has(numbered ? "ranges" : "groups")) {
                throw new IllegalArgumentException("Version 1 of the keyspace map has 'ranges', and version 2 has"
                        + " 'groups'");
            }
            if (numbered) {
                var groups = new ArrayList<KeyspaceMap.Group>();
                for (Object loaded : root.list("groups")) {
                    var name = "Group " + groups.size();
                    var fields = new YamlFields(loaded, name, Set.of("group", "voters", "preferredLeader"));
                    groups.add(new KeyspaceMap.Group(id(fields, name), voters(fields, name),
                            fields.text("preferredLeader")));
                }
                return KeyspaceMap.ofGroups(bytes(root.text("incarnation")), root.integer("epoch"), groups);
            }
            var ranges = new ArrayList<KeyspaceMap.Range>();
            for (Object range : root.list("ranges")) {
                ranges.add(range(range, ranges.size() + 1));
            }
            return new KeyspaceMap(bytes(root.text("incarnation")), root.integer("epoch"), ranges);
        } catch (YAMLException | IllegalArgumentException invalid) {
            throw new InvalidMapException("Invalid keyspace map: " + invalid.getMessage(), invalid);
        }
    }

    private static KeyspaceMap.Range range(Object loaded, int number) {
        var fields = new YamlFields(loaded, "Range " + number,
                Set.of("from", "to", "group", "voters", "preferredLeader"));
        return new KeyspaceMap.Range(fields.has("from") ? bound(fields.text("from")) : ByteString.EMPTY,
                fields.has("to") ? bound(fields.text("to")) : null, id(fields, "Range " + number),
                voters(fields, "Range " + number), fields.text("preferredLeader"));
    }

    private static List<String> voters(YamlFields fields, String name) {
        var voters = new ArrayList<String>();
        for (Object voter : fields.list("voters")) {
            if (!(voter instanceof String text)) {
                throw new IllegalArgumentException(name + " has a voter that is not a text");
            }
            voters.add(text);
        }
        return voters;
    }

    private static UUID id(YamlFields fields, String name) {
        String group = fields.text("group");
        UUID id = UUID.fromString(group);
        if (!id.toString().equalsIgnoreCase(group)) {
            throw new IllegalArgumentException(name + " has the malformed group ID '" + group + "'");
        }
        return id;
    }

    private static ByteString bound(String text) {
        ByteString bound;
        if (text.startsWith("utf8:")) {
            String value = text.substring("utf8:".length());
            if (!StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
                throw new IllegalArgumentException("A bound is not valid Unicode");
            }
            bound = ByteString.copyFromUtf8(value);
        } else if (text.startsWith("hex:")) {
            bound = bytes(text.substring("hex:".length()));
        } else {
            throw new IllegalArgumentException("The bound '" + text + "' starts neither with utf8: nor with hex:");
        }
        if (bound.isEmpty()) {
            throw new IllegalArgumentException("A bound is empty; leave out 'from' or 'to' for a range without one");
        }
        return bound;
    }

    private static ByteString bytes(String hex) {
        return ByteString.copyFrom(HexFormat.of().parseHex(hex));
    }

    private static String hex(ByteString bytes) {
        return HexFormat.of().formatHex(bytes.toByteArray());
    }
}
