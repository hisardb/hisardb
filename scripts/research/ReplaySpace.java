import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.rocksdb.Checkpoint;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

/**
 * Research harness for M2-08: what a store that replays a log takes beyond the checkpoint image that it shares its tables
 * with, with and without RocksDB's own compactions. It uses RocksDB alone, with the column families of a point store.
 *
 * <p>Run with the RocksDB JNI 9.10.0 jar as {@code $JAR}, for a new directory:
 * <pre>
 * javac -cp $JAR -d $OUT scripts/research/ReplaySpace.java
 * java --enable-native-access=ALL-UNNAMED -cp $JAR:$OUT ReplaySpace DIRECTORY LIVE_MIB LOG_MIB VALUE_BYTES COMPACTS
 * </pre>
 * {@code COMPACTS} is true or false. Each run needs about three times {@code LIVE_MIB} and prints one line.
 * See docs/research/2026-12-28-space-of-many-voters.md.
 */
public final class ReplaySpace {
    private static final long MIB = 1L << 20;
    private static final int ENTRY_OVERHEAD = 150;

    private final List<ColumnFamilyHandle> families = new ArrayList<>();
    private final Random random = new Random(7);
    private final byte[] value;
    private final int keys;

    private ReplaySpace(long liveBytes, int valueBytes) {
        this.value = new byte[valueBytes];
        this.keys = (int) (liveBytes / valueBytes);
    }

    public static void main(String[] args) throws Exception {
        RocksDB.loadLibrary();
        long log = Long.parseLong(args[2]) * MIB;
        var probe = new ReplaySpace(Long.parseLong(args[1]) * MIB, Integer.parseInt(args[3]));
        long most = probe.run(Files.createDirectories(Path.of(args[0])), log, Boolean.parseBoolean(args[4]));
        System.out.printf("live %s MiB, log %s MiB, values of %s bytes, compacts %s: at most %d MiB, %.2f times the log%n",
                args[1], args[2], args[3], args[4], most / MIB, most / (double) log);
    }

    private long run(Path root, long log, boolean compacts) throws Exception {
        Path image = root.resolve("image");
        try (var db = open(root.resolve("store"), true)) {
            for (int i = 0; i < 2 * keys; i++) {
                put(db, i);
            }
            try (var checkpoint = Checkpoint.create(db)) {
                checkpoint.createCheckpoint(image.toString());
            }
            families.forEach(ColumnFamilyHandle::close);
        }
        Path copy = Files.createDirectory(root.resolve("copy"));
        try (var files = Files.list(image)) {
            for (var file : (Iterable<Path>) files::iterator) {
                Path target = copy.resolve(file.getFileName());
                if (file.toString().endsWith(".sst")) {
                    Files.createLink(target, file);
                } else {
                    Files.copy(file, target);
                }
            }
        }
        var most = new AtomicLong();
        var ended = new AtomicBoolean();
        var sampler = Thread.ofPlatform().start(() -> {
            try {
                while (!ended.get()) {
                    most.accumulateAndGet(ownBytes(copy, image), Math::max);
                    Thread.sleep(10);
                }
            } catch (IOException | InterruptedException failure) {
                failure.printStackTrace();
            }
        });
        try (var db = open(copy, compacts)) {
            long replayed = 0;
            for (int i = 0; replayed < log; i++) {
                put(db, i);
                replayed += value.length + ENTRY_OVERHEAD;
            }
            // A compaction that has begun may still write.
            Thread.sleep(8_000);
            ended.set(true);
            sampler.join();
            families.forEach(ColumnFamilyHandle::close);
        }
        return most.get();
    }

    private RocksDB open(Path directory, boolean compacts) throws Exception {
        families.clear();
        var plain = new ColumnFamilyOptions().setDisableAutoCompactions(!compacts);
        var values = new ColumnFamilyOptions().setDisableAutoCompactions(!compacts).setMaxCompactionBytes(128 * MIB);
        return RocksDB.open(new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true),
                directory.toString(), List.of(new ColumnFamilyDescriptor("default".getBytes(), plain),
                        new ColumnFamilyDescriptor("values".getBytes(), values),
                        new ColumnFamilyDescriptor("outcomes".getBytes(), plain),
                        new ColumnFamilyDescriptor("expiry".getBytes(), plain)), families);
    }

    /** One command: a value, its outcome with the expiry, and the position. */
    private void put(RocksDB db, long index) throws Exception {
        var mutation = new byte[24];
        random.nextBytes(mutation);
        random.nextBytes(value);
        byte[] key = ("key-" + random.nextInt(keys)).getBytes();
        try (var batch = new WriteBatch(); var options = new WriteOptions()) {
            batch.put(families.get(1), key, value);
            batch.put(families.get(2), mutation, new byte[32]);
            batch.put(families.get(3), mutation, key);
            batch.put(families.get(0), "position".getBytes(), Long.toString(index).getBytes());
            db.write(options, batch);
        }
    }

    private static long ownBytes(Path copy, Path image) throws IOException {
        var shared = new HashSet<Object>();
        try (var files = Files.list(image)) {
            for (var file : (Iterable<Path>) files::iterator) {
                shared.add(Files.getAttribute(file, "unix:ino"));
            }
        }
        long bytes = 0;
        try (var files = Files.list(copy)) {
            for (var file : (Iterable<Path>) files::iterator) {
                try {
                    if (!shared.contains(Files.getAttribute(file, "unix:ino"))) {
                        bytes += Files.size(file);
                    }
                } catch (IOException gone) {
                    // Deleted meanwhile.
                }
            }
        }
        return bytes;
    }
}
