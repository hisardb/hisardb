import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.ValueLayout;
import java.nio.file.Path;
import java.util.List;
import java.util.Random;
import org.rocksdb.AbstractEventListener;
import org.rocksdb.CompactionJobInfo;
import org.rocksdb.Options;
import org.rocksdb.RateLimiter;
import org.rocksdb.RocksDB;
import org.rocksdb.WriteOptions;

/**
 * M1-27: how long does a process take to end while RocksDB compacts, with and without a Java event listener? The
 * compaction is slowed to a few seconds. {@code Runtime.halt} ends in the C library's {@code exit}, whose handlers wait
 * for RocksDB's threads; {@code _exit} runs none.
 *
 * <p>Run: {@code java --enable-native-access=ALL-UNNAMED -cp <rocksdbjni-9.10.0.jar>
 * scripts/research/ExitDuringCompactionProbe.java <empty directory> <listener: true or false> <halt or _exit>}, then
 * read the status and the time that passed since the line it prints.
 */
public class ExitDuringCompactionProbe {
    public static void main(String[] args) throws Throwable {
        RocksDB.loadLibrary();
        var linker = Linker.nativeLinker();
        var exitNow = linker.downcallHandle(linker.defaultLookup().find("_exit").orElseThrow(),
                FunctionDescriptor.ofVoid(ValueLayout.JAVA_INT));
        var options = new Options().setCreateIfMissing(true).setWriteBufferSize(4 << 20)
                .setRateLimiter(new RateLimiter(8 << 20));
        if (Boolean.parseBoolean(args[1])) {
            options.setListeners(List.of(new AbstractEventListener() {
                @Override
                public void onCompactionCompleted(RocksDB db, CompactionJobInfo info) {}
            }));
        }
        var db = RocksDB.open(options, Path.of(args[0]).toString());
        var random = new Random(1);
        var writes = new WriteOptions();
        byte[] value = new byte[4096];
        while (db.getLongProperty("rocksdb.num-running-compactions") == 0) {
            random.nextBytes(value);
            db.put(writes, ("key-" + random.nextInt(100_000)).getBytes(), value);
        }
        System.out.println("ending");
        if (args[2].equals("halt")) {
            Runtime.getRuntime().halt(70);
        }
        exitNow.invokeExact(70);
    }
}
