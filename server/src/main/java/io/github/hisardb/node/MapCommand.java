package io.github.hisardb.node;

import com.google.protobuf.ByteString;
import io.github.hisardb.placement.GroupSpread;
import io.github.hisardb.placement.KeyspaceMap;
import io.github.hisardb.placement.KeyspaceMapFile;
import io.github.hisardb.tls.Certificates;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.SecureRandom;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * {@code hisardb map}: makes the keyspace map of a new cluster and tells the digest of one. It needs no node and no
 * configuration. What a script needs goes to {@code out}, and what a person should know to {@code err}.
 */
final class MapCommand {
    static final String NAME = "map";
    static final List<String> USAGE = List.of("map create --nodes <ID>,<ID>,<ID>[,...] --groups <number> [--output <file>]",
            "map digest <map file>");
    private static final String NODES = "--nodes";
    private static final String GROUPS = "--groups";
    private static final String OUTPUT = "--output";

    private MapCommand() {}

    /** Whether {@code arguments}, with the name of the command, have the right form. */
    static boolean isCommand(List<String> arguments) {
        if (arguments.size() < 2 || !arguments.getFirst().equals(NAME)) {
            return false;
        }
        var follows = arguments.subList(2, arguments.size());
        return switch (arguments.get(1)) {
            case "create" -> {
                var options = options(follows);
                yield options != null && options.containsKey(NODES) && options.containsKey(GROUPS)
                        && options.get(GROUPS).matches("[1-9][0-9]{0,8}");
            }
            case "digest" -> follows.size() == 1;
            default -> false;
        };
    }

    static int run(List<String> arguments, PrintStream out, PrintStream err) {
        try {
            return arguments.get(1).equals("digest") ? digest(Path.of(arguments.get(2)), out, err)
                    : create(options(arguments.subList(2, arguments.size())), out, err);
        } catch (IllegalArgumentException wrong) {
            err.println(wrong.getMessage());
            return HisarDb.USAGE;
        } catch (KeyspaceMapFile.InvalidMapException unusable) {
            err.println(unusable.getMessage());
            return HisarDb.CONFIGURATION;
        } catch (FileAlreadyExistsException exists) {
            err.println(exists.getFile() + " exists and stays as it is. It may be the map of a cluster, which must never"
                    + " change");
            return HisarDb.FAILED;
        } catch (NoSuchFileException absent) {
            err.println(absent.getFile() + " does not exist, or its directory does not");
            return HisarDb.FAILED;
        } catch (IOException failed) {
            err.println(failed);
            return HisarDb.FAILED;
        }
    }

    /** By their names, or null if one is unknown, comes twice or has no value. */
    private static Map<String, String> options(List<String> arguments) {
        var found = new HashMap<String, String>();
        for (int i = 0; i < arguments.size(); i += 2) {
            if (!List.of(NODES, GROUPS, OUTPUT).contains(arguments.get(i)) || i + 1 == arguments.size()
                    || found.put(arguments.get(i), arguments.get(i + 1)) != null) {
                return null;
            }
        }
        return found;
    }

    private static int digest(Path file, PrintStream out, PrintStream err) throws IOException {
        var map = KeyspaceMapFile.readUnchecked(file);
        if (!map.numbered()) {
            err.println("A node needs a map with 'groups', which has the version 2");
            return HisarDb.CONFIGURATION;
        }
        return print(out, hex(map.digest()) + "\n");
    }

    private static int create(Map<String, String> options, PrintStream out, PrintStream err) throws IOException {
        // An empty name at the end counts, and is refused.
        var nodes = List.of(options.get(NODES).split(",", -1));
        int count = Integer.parseInt(options.get(GROUPS));
        var random = new SecureRandom();
        var incarnation = new byte[KeyspaceMap.INCARNATION_BYTES];
        random.nextBytes(incarnation);
        var map = KeyspaceMap.ofGroups(ByteString.copyFrom(incarnation), 1, GroupSpread.of(nodes, count, UUID::randomUUID));
        String yaml = KeyspaceMapFile.yaml(map);
        String digest = hex(map.digest());

        String output = options.get(OUTPUT);
        if (output != null) {
            if (output.isEmpty()) {
                throw new IllegalArgumentException("The name of the file is empty");
            }
            write(Path.of(output), yaml, map);
        }
        try {
            print(out, output == null ? yaml : digest + "\n");
        } catch (IOException unread) {
            if (output != null) {
                err.println(output + " is complete, and only its digest could not be printed. hisardb map digest does that");
            }
            throw unread;
        }
        long most = nodes.stream().mapToInt(map::votersOn).max().orElseThrow();
        err.println((output == null ? "The map" : output) + " has " + count + (count == 1 ? " group" : " groups") + " on "
                + nodes.size() + " nodes, with up to " + most + " voters on each. Its digest is " + digest + ".");
        err.println("Every node gets this file and this digest. Neither may change once the cluster is founded, and so the"
                + " number of groups is final. Another call makes a map for another cluster.");
        var unfit = nodes.stream().filter(node -> !Certificates.canName(node)).toList();
        if (!unfit.isEmpty()) {
            err.println("Warning: certificates cannot name " + String.join(", ", unfit) + ", so such a node works only if all"
                    + " are on one host. An ID needs lower-case letters, digits and hyphens, at most 63, and not digits"
                    + " alone.");
        }
        return HisarDb.DONE;
    }

    private static void write(Path file, String yaml, KeyspaceMap map) throws IOException {
        try (var channel = FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            try {
                var bytes = ByteBuffer.wrap(yaml.getBytes(StandardCharsets.UTF_8));
                while (bytes.hasRemaining()) {
                    channel.write(bytes);
                }
                channel.force(true);
                KeyspaceMapFile.read(file, map.digest());
            } catch (IOException | RuntimeException incomplete) {
                Files.deleteIfExists(file);
                throw incomplete;
            }
        }
        try (var directory = FileChannel.open(file.toAbsolutePath().getParent())) {
            directory.force(true);
        }
    }

    private static int print(PrintStream out, String text) throws IOException {
        out.print(text);
        out.flush();
        if (out.checkError()) {
            throw new IOException("The output could not be written");
        }
        return HisarDb.DONE;
    }

    private static String hex(ByteString bytes) {
        return HexFormat.of().formatHex(bytes.toByteArray());
    }
}
