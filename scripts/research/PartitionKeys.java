import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

/**
 * M3-12: the proposed format of partition_keys.py in Java, to see that two languages agree, and what the hash costs.
 *
 * <pre>
 * java scripts/research/PartitionKeys.java            the test vectors
 * java scripts/research/PartitionKeys.java time       nanoseconds for one key of 32 bytes
 * </pre>
 */
public final class PartitionKeys {
    private static byte[] encode(byte[] partition, byte[] sort) throws Exception {
        var key = new ByteArrayOutputStream();
        key.write(MessageDigest.getInstance("SHA-256").digest(partition), 0, 2);
        key.write(partition.length >>> 8);
        key.write(partition.length);
        key.writeBytes(partition);
        key.writeBytes(sort);
        return key.toByteArray();
    }

    private static byte[] text(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String hex(byte[] bytes) {
        return bytes.length == 0 ? "-" : HexFormat.of().formatHex(bytes);
    }

    public static void main(String[] arguments) throws Exception {
        if (arguments.length == 1) {
            var partition = new byte[32];
            long sum = 0;
            for (int round = 0; round < 5; round++) {
                long from = System.nanoTime();
                for (int i = 0; i < 2_000_000; i++) {
                    partition[i & 31]++;
                    sum += encode(partition, partition)[0];
                }
                System.out.println((System.nanoTime() - from) / 2_000_000 + " ns for each key");
            }
            System.out.println("ignore: " + sum);
            return;
        }
        byte[][][] vectors = {
            {text("user-1"), {}}, {text("user-1"), text("2026-12-31")},
            {{0, (byte) 0xff, (byte) 0x80}, {(byte) 0xff, 0}}, {text("m\u00fc\u015fteri"), text("1")},
            {text("a".repeat(1000)), text("z")}};
        for (byte[][] each : vectors) {
            System.out.println(hex(each[0]) + " " + hex(each[1]) + " " + HexFormat.of().formatHex(encode(each[0], each[1])));
        }
    }
}
