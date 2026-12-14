import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.ConfigOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.RocksDB;

/**
 * M1-14 research probe: does RocksJava 9.10.0 expose RocksDB's whole-file SST checksums? See
 * docs/research/2026-12-15-async-checkpoint.md.
 *
 * <p>It opens two databases under {@code DIR}: one with programmatic default options, one whose {@code DBOptions} come
 * from {@code DBOptions.getDBOptionsFromProps} with {@code file_checksum_gen_factory=FileChecksumGenCrc32cFactory}.
 * Each writes one key, flushes, and prints the checksum length of every live SST file and the factory recorded in
 * its OPTIONS file. It also lists any public {@code DBOptions} method whose name mentions a checksum generator.
 *
 * <pre>
 * java --enable-native-access=ALL-UNNAMED \
 *     -cp ~/.m2/repository/org/rocksdb/rocksdbjni/9.10.0/rocksdbjni-9.10.0.jar \
 *     scripts/research/RocksDbFileChecksumProbe.java /tmp/checksum-probe
 * </pre>
 */
public class RocksDbFileChecksumProbe {
    public static void main(String[] args) throws Exception {
        RocksDB.loadLibrary();
        Path root = Files.createDirectories(Path.of(args[0]));
        var defaults = new Properties();
        defaults.setProperty("create_if_missing", "true");
        run("default", root, defaults);
        var crc = new Properties();
        crc.setProperty("create_if_missing", "true");
        crc.setProperty("file_checksum_gen_factory", "FileChecksumGenCrc32cFactory");
        run("crc32c-from-string", root, crc);
        for (var method : DBOptions.class.getMethods()) {
            if (method.getName().toLowerCase().contains("checksumgen")) {
                System.out.println("SETTER " + method);
            }
        }
        System.out.println("SETTER_SEARCH done");
    }

    // Compares RocksDB's 4-byte value with java.util.zip.CRC32C over the whole file, in both byte orders.
    private static String crcMatch(Path dir, String name, byte[] checksum) throws java.io.IOException {
        if (checksum == null || checksum.length != 4) {
            return "";
        }
        var crc = new java.util.zip.CRC32C();
        crc.update(Files.readAllBytes(dir.resolve(name.startsWith("/") ? name.substring(1) : name)));
        int value = (int) crc.getValue();
        int bigEndian = java.nio.ByteBuffer.wrap(checksum).getInt();
        int littleEndian = java.nio.ByteBuffer.wrap(checksum).order(java.nio.ByteOrder.LITTLE_ENDIAN).getInt();
        return " javaCrc32cEqualsBigEndian=" + (value == bigEndian) + " equalsLittleEndian=" + (value == littleEndian);
    }

    private static void run(String label, Path root, Properties properties) throws Exception {
        Path dir = Files.createTempDirectory(root, label);
        try (var config = new ConfigOptions();
                var options = DBOptions.getDBOptionsFromProps(config, properties);
                var family = new ColumnFamilyOptions();
                var flush = new FlushOptions().setWaitForFlush(true)) {
            List<ColumnFamilyHandle> handles = new ArrayList<>();
            try (var db = RocksDB.open(options, dir.toString(),
                    List.of(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, family)), handles)) {
                db.put("k".getBytes(), "v".getBytes());
                db.flush(flush);
                for (var file : db.getLiveFilesMetaData()) {
                    byte[] checksum = file.fileChecksum();
                    System.out.println(label + " FILE " + file.fileName() + " checksumBytes="
                            + (checksum == null ? "null" : checksum.length) + crcMatch(dir, file.fileName(), checksum));
                }
                handles.forEach(ColumnFamilyHandle::close);
            }
        }
        try (var files = Files.list(dir)) {
            Path optionsFile = files.filter(p -> p.getFileName().toString().startsWith("OPTIONS")).findFirst()
                    .orElseThrow();
            for (String line : Files.readAllLines(optionsFile)) {
                if (line.contains("file_checksum_gen_factory")) {
                    System.out.println(label + " OPTION " + line.trim());
                }
            }
        }
    }
}
