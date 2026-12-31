import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Random;
import org.rocksdb.FlushOptions;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

/**
 * ADR 0016 (proposed): what two bytes with the number of the group, the same in front of every key of a store, cost on
 * disk. It fills one store without them and one with them, in random order, and prints the bytes of the RocksDB log and
 * of the tables after a full compaction.
 *
 * <p>Run: {@code java -cp ~/.m2/repository/org/rocksdb/rocksdbjni/9.10.0/rocksdbjni-9.10.0.jar
 * scripts/research/GroupPrefixProbe.java <new directory> <keys> <bytes in each value>}. A key is the number of a
 * collection and 16 bytes of the application. It uses the defaults of RocksDB and not HisarDB.
 */
public class GroupPrefixProbe {
    public static void main(String[] arguments) throws Exception {
        RocksDB.loadLibrary();
        int keys = Integer.parseInt(arguments[1]);
        var root = Files.createDirectory(Path.of(arguments[0]));
        for (int prefix : new int[] {0, 2}) {
            try (var options = new Options().setCreateIfMissing(true).setWriteBufferSize(1L << 30);
                    var db = RocksDB.open(options, root.resolve("prefix-" + prefix).toString());
                    var write = new WriteOptions(); var flush = new FlushOptions().setWaitForFlush(true)) {
                var random = new Random(1);
                var value = new byte[Integer.parseInt(arguments[2])];
                for (int written = 0; written < keys;) {
                    try (var batch = new WriteBatch()) {
                        for (int row = 0; row < 100; row++, written++) {
                            var key = ByteBuffer.allocate(prefix + 20);
                            if (prefix > 0) {
                                key.putShort((short) 7);
                            }
                            key.putInt(random.nextInt(10)).putLong(random.nextLong() >>> 20).putLong(random.nextLong());
                            random.nextBytes(value);
                            batch.put(key.array(), value);
                        }
                        db.write(write, batch);
                    }
                }
                long log = 0;
                for (var file : new ArrayList<>(db.getSortedWalFiles())) {
                    log += file.sizeFileBytes();
                }
                db.flush(flush);
                db.compactRange();
                System.out.printf("prefix of %d bytes: %.2f bytes a key in the log, %.2f in the tables%n", prefix,
                        (double) log / keys, (double) db.getLongProperty("rocksdb.total-sst-files-size") / keys);
            }
        }
    }
}
