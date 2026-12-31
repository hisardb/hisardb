package io.github.hisardb.point;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/** Reads the point state a stopped voter left, so that a test can compare the voters. */
final class VoterState {
    private static final HexFormat HEX = HexFormat.of();

    private VoterState() {}

    /** The generation the voter used last: RocksDB keeps writing into its directory until the orderly stop. */
    static Path newestGeneration(Path voterRoot) throws IOException {
        try (Stream<Path> entries = Files.list(voterRoot)) {
            var all = entries.filter(path -> path.getFileName().toString().equals("points")
                    || path.getFileName().toString().startsWith("points-replay-")).toList();
            Path newest = all.getFirst();
            for (Path candidate : all) {
                if (Files.getLastModifiedTime(candidate).compareTo(Files.getLastModifiedTime(newest)) > 0) {
                    newest = candidate;
                }
            }
            return newest;
        }
    }

    static Map<String, Map<String, String>> dump(Path store) throws Exception {
        var result = new TreeMap<String, Map<String, String>>();
        PointStoreInspection.readStore(store, (db, families) -> {
            String[] names = {"default", "values", "outcomes", "expiry"};
            for (int i = 0; i < names.length; i++) {
                var entries = new TreeMap<String, String>();
                try (var iterator = db.newIterator(families.get(i))) {
                    for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                        entries.put(HEX.formatHex(iterator.key()), HEX.formatHex(iterator.value()));
                    }
                    iterator.status();
                }
                if (names[i].equals("default")) {
                    // Term and index differ by voter, because each applied its own metadata entries. The admission
                    // watermark and the retry counter are functions of the applied mutations alone.
                    var marker = marker(entries.get(PointStoreInspection.hex("point-state")));
                    result.put("marker", new TreeMap<>(Map.of("watermark", Long.toString(marker[3]),
                            "retries", Long.toString(marker[4]))));
                    String prefix = HEX.formatHex(RocksPointStore.DEFINITION_PREFIX);
                    entries.keySet().removeIf(key -> !key.startsWith(prefix));
                    result.put("definitions", entries);
                } else {
                    result.put(names[i], entries);
                }
            }
        });
        return result;
    }

    /** Decodes {format, term, index, watermark, count} from a hex-encoded point-state marker. */
    private static long[] marker(String hex) {
        var in = java.nio.ByteBuffer.wrap(HEX.parseHex(hex));
        int format = in.getInt();
        in.position(in.position() + PointCommand.IDENTITY_BYTES);
        return new long[] {format, in.getLong(), in.getLong(), in.getLong(), in.getInt()};
    }
}
