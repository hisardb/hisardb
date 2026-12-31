import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.rocksdb.CompactRangeOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.Options;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.Slice;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

/**
 * ADR 0016 (proposed): what one range deletion in RocksDB does when several collections share a store. All have the same
 * size, and one is deleted. It prints how long the deletion takes, what an open snapshot still reads, how fast a neighbor
 * is scanned meanwhile and which way gives the space back: a compaction while the snapshot is open or after it is closed,
 * a forced one of the last level, or removing the tables that hold nothing else.
 *
 * <p>Run: {@code java -cp ~/.m2/repository/org/rocksdb/rocksdbjni/9.10.0/rocksdbjni-9.10.0.jar
 * scripts/research/DeleteCollectionProbe.java <new directory> <collections> <keys in each> <open|closed|files>}. It writes
 * 270 bytes for each key and does not use HisarDB.
 */
public class DeleteCollectionProbe {
    private static final int GONE = 1;

    private static byte[] key(int collection, int number) {
        return ByteBuffer.allocate(12).putInt(collection).putLong(number).array();
    }

    private static byte[] start(int collection) {
        return ByteBuffer.allocate(4).putInt(collection).array();
    }

    public static void main(String[] arguments) throws Exception {
        RocksDB.loadLibrary();
        int collections = Integer.parseInt(arguments[1]);
        int keys = Integer.parseInt(arguments[2]);
        String way = arguments[3];
        var directory = Files.createDirectory(Path.of(arguments[0]));
        try (var options = new Options().setCreateIfMissing(true); var db = RocksDB.open(options, directory.toString());
                var write = new WriteOptions(); var flush = new FlushOptions().setWaitForFlush(true)) {
            var random = new Random(1);
            var value = new byte[256];
            for (int number = 0; number < keys; number++) {
                try (var batch = new WriteBatch()) {
                    for (int collection = 0; collection < collections; collection++) {
                        random.nextBytes(value);
                        batch.put(key(collection, number), value);
                    }
                    db.write(write, batch);
                }
            }
            db.flush(flush);
            db.compactRange();
            print(db, "filled");
            System.out.println("scan of a neighbor: " + scan(db, null, GONE + 1));
            var snapshot = db.getSnapshot();
            long from = System.nanoTime();
            db.deleteRange(write, start(GONE), start(GONE + 1));
            System.out.printf("range deletion: %.2f ms%n", (System.nanoTime() - from) / 1e6);
            db.flush(flush);
            print(db, "deleted, snapshot open");
            System.out.println("deleted one, now: " + scan(db, null, GONE));
            System.out.println("deleted one, open snapshot: " + scan(db, snapshot, GONE));
            System.out.println("scan of a neighbor: " + scan(db, null, GONE + 1));
            if (way.equals("open")) {
                db.compactRange(null, start(GONE), start(GONE + 1), new CompactRangeOptions());
                print(db, "compacted, snapshot open");
                System.out.println("deleted one, open snapshot: " + scan(db, snapshot, GONE));
            }
            db.releaseSnapshot(snapshot);
            Thread.sleep(5_000);
            print(db, "snapshot closed, 5 s later");
            from = System.nanoTime();
            if (way.equals("files")) {
                db.deleteFilesInRanges(null, List.of(start(GONE), start(GONE + 1)), false);
            } else {
                db.compactRange(null, start(GONE), start(GONE + 1), new CompactRangeOptions());
            }
            System.out.printf("%s: %.0f ms%n", way.equals("files") ? "removing tables" : "compaction",
                    (System.nanoTime() - from) / 1e6);
            print(db, "after that");
            db.compactRange(null, start(GONE), start(GONE + 1), new CompactRangeOptions()
                    .setBottommostLevelCompaction(CompactRangeOptions.BottommostLevelCompaction.kForce));
            print(db, "last level compacted by force");
            System.out.println("scan of a neighbor: " + scan(db, null, GONE + 1));
        }
    }

    private static void print(RocksDB db, String when) {
        long bytes = 0;
        long deletions = 0;
        List<String> levels = new ArrayList<>();
        for (var file : db.getLiveFilesMetaData()) {
            bytes += file.size();
            deletions += file.numDeletions();
            levels.add("L" + file.level());
        }
        System.out.printf("%s: %.1f MB in %d tables %s, deletions that the table list shows: %d%n", when, bytes / 1e6,
                levels.size(), levels.stream().distinct().sorted().toList(), deletions);
    }

    private static String scan(RocksDB db, org.rocksdb.Snapshot snapshot, int collection) throws Exception {
        int rows = 0;
        long from = System.nanoTime();
        try (var end = new Slice(start(collection + 1));
                var read = new ReadOptions().setIterateUpperBound(end).setFillCache(false)) {
            if (snapshot != null) {
                read.setSnapshot(snapshot);
            }
            try (var rowsOf = db.newIterator(read)) {
                for (rowsOf.seek(start(collection)); rowsOf.isValid(); rowsOf.next()) {
                    rows++;
                }
                rowsOf.status();
            }
        }
        return String.format("%,d rows in %.0f ms", rows, (System.nanoTime() - from) / 1e6);
    }
}
