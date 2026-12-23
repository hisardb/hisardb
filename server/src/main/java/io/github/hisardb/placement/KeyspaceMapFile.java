package io.github.hisardb.placement;

import com.google.protobuf.ByteString;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;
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
 */
public final class KeyspaceMapFile {
    private static final int MAX_FILE_BYTES = 4 * 1024 * 1024;
    private static final int VERSION = 1;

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
        var options = new LoaderOptions();
        options.setAllowDuplicateKeys(false);
        options.setMaxAliasesForCollections(0);
        options.setCodePointLimit(MAX_FILE_BYTES);
        var strict = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        try {
            Object loaded = new Yaml(new SafeConstructor(options))
                    .load(new InputStreamReader(new ByteArrayInputStream(yaml), strict));
            var root = new Fields(loaded, "The keyspace map", Set.of("version", "incarnation", "epoch", "ranges"));
            if (root.integer("version") != VERSION) {
                throw new IllegalArgumentException("Unsupported version of the keyspace map");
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
        var fields = new Fields(loaded, "Range " + number,
                Set.of("from", "to", "group", "voters", "preferredLeader"));
        var voters = new ArrayList<String>();
        for (Object voter : fields.list("voters")) {
            if (!(voter instanceof String text)) {
                throw new IllegalArgumentException("Range " + number + " has a voter that is not a text");
            }
            voters.add(text);
        }
        String group = fields.text("group");
        UUID id = UUID.fromString(group);
        if (!id.toString().equalsIgnoreCase(group)) {
            throw new IllegalArgumentException("Range " + number + " has the malformed group ID '" + group + "'");
        }
        return new KeyspaceMap.Range(fields.has("from") ? bound(fields.text("from")) : ByteString.EMPTY,
                fields.has("to") ? bound(fields.text("to")) : null, id, voters, fields.text("preferredLeader"));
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

    /** The entries of one YAML mapping. */
    private record Fields(Map<?, ?> values, String name) {
        Fields(Object loaded, String name, Set<String> known) {
            if (!(loaded instanceof Map<?, ?> map)) {
                throw new IllegalArgumentException(name + " is not a mapping");
            }
            for (Object key : map.keySet()) {
                if (!(key instanceof String text) || !known.contains(text)) {
                    throw new IllegalArgumentException(name + " has the unknown entry '" + key + "'");
                }
            }
            this(map, name);
        }

        boolean has(String key) {
            return values.containsKey(key);
        }

        String text(String key) {
            if (!(values.get(key) instanceof String text)) {
                throw new IllegalArgumentException(name + " needs a text for '" + key + "'");
            }
            return text;
        }

        long integer(String key) {
            return switch (values.get(key)) {
                case Integer number -> number;
                case Long number -> number;
                case null, default -> throw new IllegalArgumentException(name + " needs an integer for '" + key + "'");
            };
        }

        List<?> list(String key) {
            if (!(values.get(key) instanceof List<?> list)) {
                throw new IllegalArgumentException(name + " needs a list for '" + key + "'");
            }
            return list;
        }
    }
}
