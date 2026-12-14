import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.stream.Stream;
import org.rocksdb.Checkpoint;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.WriteOptions;

/**
 * M1-11 research probe: how much space does a RocksDB checkpoint come to hold of its own while the live store keeps
 * being overwritten and compacted? See docs/research/2026-12-10-checkpoint-image-limit.md.
 *
 * <p>Arguments: {@code DIR STORE_MIB VALUE_KIB OVERWRITE_FACTOR SAMPLES}. It opens a store in {@code DIR/live} with the
 * column families and options of {@code RocksPointStore} (RocksDB defaults, synced writes), loads {@code STORE_MIB} of
 * random values under distinct keys, and creates a checkpoint in {@code DIR/image} with RocksDB's {@code Checkpoint},
 * as {@code RocksPointStore.checkpointTo} does. It then overwrites uniformly chosen existing keys with new random values,
 * {@code OVERWRITE_FACTOR} times the loaded bytes in all, and prints a {@code SAMPLE} line {@code SAMPLES} times: the
 * bytes written since the checkpoint, the live store, the image, and both together with each hard-linked file counted
 * once. The image's own bytes are the difference between the last two, the space that only the image holds.
 *
 * <p>Run with the RocksDB JNI JAR of the build, for example:
 *
 * <pre>
 * java --enable-native-access=ALL-UNNAMED -cp ~/.m2/repository/org/rocksdb/rocksdbjni/9.10.0/rocksdbjni-9.10.0.jar \
 *     scripts/research/CheckpointDivergenceProbe.java /tmp/div 1024 64 3 30
 * </pre>
 *
 * <p>Limits: the values are incompressible and the keys uniform, so every overwrite replaces a live value. The
 * outcomes and expiry families that a real Put also writes stay empty.
 */
class CheckpointDivergenceProbe {
    private static final List<String> FAMILIES = List.of("values", "outcomes", "expiry");

    public static void main(String[] args) throws Exception {
        Path directory = Path.of(args[0]).toAbsolutePath();
        long storeBytes = Long.parseLong(args[1]) << 20;
        int valueBytes = Integer.parseInt(args[2]) << 10;
        double overwriteFactor = Double.parseDouble(args[3]);
        int samples = Integer.parseInt(args[4]);
        Path live = directory.resolve("live");
        Path image = directory.resolve("image");
        if (Files.exists(live) || Files.exists(image)) {
            throw new IllegalArgumentException("Use a fresh directory");
        }
        Files.createDirectories(directory);
        RocksDB.loadLibrary();
        long keys = storeBytes / valueBytes;
        var random = new SplittableRandom(11);
        byte[] value = new byte[valueBytes];

        var handles = new ArrayList<ColumnFamilyHandle>();
        try (var options = new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true);
                var familyOptions = new ColumnFamilyOptions();
                var writes = new WriteOptions().setSync(true).setDisableWAL(false)) {
            var descriptors = new ArrayList<ColumnFamilyDescriptor>();
            descriptors.add(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, familyOptions));
            for (String family : FAMILIES) {
                descriptors.add(new ColumnFamilyDescriptor(family.getBytes(StandardCharsets.US_ASCII), familyOptions));
            }
            try (var db = RocksDB.open(options, live.toString(), descriptors, handles)) {
                var values = handles.get(1);
                long began = System.nanoTime();
                for (long key = 0; key < keys; key++) {
                    random.nextBytes(value);
                    db.put(values, writes, key(key), value);
                }
                long loadMs = (System.nanoTime() - began) / 1_000_000;
                db.syncWal();
                System.out.printf("LOADED keys=%d valueBytes=%d loadMs=%d live=%d%n", keys, valueBytes, loadMs,
                        unique(List.of(live)));

                began = System.nanoTime();
                try (var checkpoint = Checkpoint.create(db)) {
                    checkpoint.createCheckpoint(image.toString());
                }
                long checkpointMs = (System.nanoTime() - began) / 1_000_000;
                sample("CHECKPOINT", 0, live, image, checkpointMs);

                long overwriteBytes = (long) (storeBytes * overwriteFactor);
                long step = Math.max(valueBytes, overwriteBytes / samples);
                long written = 0;
                long next = step;
                began = System.nanoTime();
                while (written < overwriteBytes) {
                    random.nextBytes(value);
                    db.put(values, writes, key(random.nextLong(keys)), value);
                    written += valueBytes;
                    if (written >= next) {
                        sample("SAMPLE", written, live, image, (System.nanoTime() - began) / 1_000_000);
                        next += step;
                    }
                }
            } finally {
                handles.forEach(ColumnFamilyHandle::close);
            }
        }
    }

    private static byte[] key(long key) {
        return String.format("k%012d", key).getBytes(StandardCharsets.US_ASCII);
    }

    private static void sample(String kind, long written, Path live, Path image, long elapsedMs) throws IOException {
        long liveBytes = unique(List.of(live));
        long imageBytes = unique(List.of(image));
        long both = unique(List.of(live, image));
        System.out.printf("%s written=%d live=%d image=%d both=%d imageOnly=%d elapsedMs=%d%n", kind, written,
                liveBytes, imageBytes, both, both - liveBytes, elapsedMs);
    }

    /** The bytes of the regular files under the roots, each inode counted once. */
    private static long unique(List<Path> roots) throws IOException {
        Map<Object, Long> sizes = new HashMap<>();
        for (Path root : roots) {
            try (Stream<Path> files = Files.walk(root)) {
                for (Path file : (Iterable<Path>) files::iterator) {
                    try {
                        if (Files.isRegularFile(file)) {
                            sizes.put(Files.getAttribute(file, "unix:ino"), Files.size(file));
                        }
                    } catch (java.nio.file.NoSuchFileException deletedMeanwhile) {
                        // Compaction removed it between the listing and the read.
                    }
                }
            } catch (java.io.UncheckedIOException deletedMeanwhile) {
                // A directory entry vanished during the walk; the next sample sees the new state.
            }
        }
        return sizes.values().stream().mapToLong(Long::longValue).sum();
    }
}
