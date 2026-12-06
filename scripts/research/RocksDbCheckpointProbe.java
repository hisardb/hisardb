import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import org.rocksdb.Checkpoint;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.WriteOptions;

// Run with a RocksDB JNI JAR on the classpath and a fresh working directory.
class RocksDbCheckpointProbe {
    public static void main(String[] args) throws Exception {
        if (args.length != 1 || !Files.isDirectory(Path.of(args[0]))) {
            throw new IllegalArgumentException("Pass an existing, empty working directory");
        }
        Path live = Path.of(args[0], "live");
        Path snapshot = Path.of(args[0], "checkpoint");
        if (Files.exists(live) || Files.exists(snapshot)) {
            throw new IllegalArgumentException("Use a fresh working directory");
        }

        RocksDB.loadLibrary();
        byte[] key = {0, (byte) 0xff};
        byte[] original = {1};
        byte[] updated = {2};
        try (var options = new Options().setCreateIfMissing(true);
                var writeOptions = new WriteOptions().setSync(true);
                var db = RocksDB.open(options, live.toString());
                var checkpoint = Checkpoint.create(db)) {
            db.put(writeOptions, key, original);
            checkpoint.createCheckpoint(snapshot.toString());
            db.put(writeOptions, key, updated);
        }

        try (var options = new Options();
                var db = RocksDB.openReadOnly(options, live.toString());
                var checkpointDb = RocksDB.openReadOnly(options, snapshot.toString())) {
            if (!Arrays.equals(updated, db.get(key))
                    || !Arrays.equals(original, checkpointDb.get(key))) {
                throw new IllegalStateException("Live data or checkpoint differs from expected value");
            }
        }
        System.out.printf("PASS load, close, checkpoint and reopen | Java %s | %s %s%n",
                Runtime.version(), System.getProperty("os.name"), System.getProperty("os.arch"));
    }
}
