package io.github.hisardb.client;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.IntStream;

/**
 * Compares the hash and the group of partition keys with the vectors that all languages share. It is a program without a test
 * framework, so that it also runs with Java 17 and nothing but the jar for clients (M3-17).
 */
public final class GroupVectors {
    private static final String GROUPS = "of (\\d+) groups";

    private GroupVectors() {}

    public static void main(String[] arguments) throws Exception {
        System.out.println("Java " + Runtime.version().feature() + " agrees with " + check(Files.readAllLines(Path.of(arguments[0])))
                + " partition keys");
    }

    /** The number of keys that were compared. */
    static int check(List<String> lines) {
        var names = lines.get(1).split("\t");
        int keys = 0;
        for (var line : lines.subList(2, lines.size())) {
            var values = line.split("\t");
            var partition = Bytes.of(HexFormat.of().parseHex(values[0]));
            require(values.length == names.length, line);
            require(Groups.hash(partition) == HexFormat.fromHexDigits(values[1]), line);
            for (int i = 2; i < names.length; i++) {
                int count = Integer.parseInt(names[i].replaceFirst(GROUPS, "$1"));
                var collection = new Description(Bytes.of(new byte[16]), "c", true, List.of(),
                        IntStream.range(0, count).boxed().toList());
                require(Groups.of(collection, Key.of(partition, Bytes.EMPTY)) == Integer.parseInt(values[i]),
                        names[i] + " " + line);
            }
            keys++;
        }
        return keys;
    }

    private static void require(boolean agrees, String vector) {
        if (!agrees) {
            throw new IllegalStateException("This differs: " + vector);
        }
    }
}
