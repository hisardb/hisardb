import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;

/**
 * M1-04a feasibility probe (research only, not part of the build). Run with the Java source launcher:
 *
 * <pre>
 * java FsProbe.java write &lt;dir&gt;      # prepare the power-loss cases, sync only where each case says
 * java FsProbe.java check &lt;dir&gt;      # after the cut and remount, print what survived
 * java FsProbe.java eio &lt;dir&gt; &lt;ready&gt; &lt;go&gt;   # write and force, then wait for the harness to fail writes
 * </pre>
 *
 * Each case prints one line, {@code CASE name expected=... observed=...}, so the harness can compare.
 */
public final class FsProbe {
    private FsProbe() {}

    public static void main(String[] args) throws Exception {
        Path dir = Path.of(args[1]);
        switch (args[0]) {
            case "write" -> write(dir);
            case "check" -> check(dir);
            case "eio" -> eio(dir, Path.of(args[2]), Path.of(args[3]));
            default -> throw new IllegalArgumentException(args[0]);
        }
    }

    private static void write(Path dir) throws IOException {
        // synced: data forced with the file.
        put(dir.resolve("synced"), "A", true);
        // unsynced: data written, never forced. A later sync commits its creation, so its data, not its name, is at stake.
        put(dir.resolve("unsynced"), "B", false);
        // rename-dirsync: a forced file renamed, then the directory synced.
        put(dir.resolve("tmp-e"), "E", true);
        Files.move(dir.resolve("tmp-e"), dir.resolve("rename-dirsync"), StandardCopyOption.ATOMIC_MOVE);
        syncDirectory(dir);
        // rename-nosync: the last operation, a forced file renamed with no sync afterwards.
        put(dir.resolve("tmp-d"), "D", true);
        Files.move(dir.resolve("tmp-d"), dir.resolve("rename-nosync"), StandardCopyOption.ATOMIC_MOVE);
        System.out.println("WROTE " + Instant.now());
    }

    private static void check(Path dir) throws IOException {
        report(dir, "synced", "A", "present");
        report(dir, "unsynced", "B", "lost-or-empty");
        report(dir, "rename-dirsync", "E", "present");
        report(dir, "rename-nosync", "D", "lost");
        System.out.println("CASE tmp-d-left observed=" + (Files.exists(dir.resolve("tmp-d")) ? "present" : "absent"));
    }

    private static void report(Path dir, String name, String content, String expected) throws IOException {
        Path file = dir.resolve(name);
        String observed;
        if (!Files.exists(file)) {
            observed = "lost";
        } else {
            String read = Files.readString(file, StandardCharsets.UTF_8);
            observed = read.equals(content) ? "present" : read.isEmpty() ? "empty" : "other:" + read;
        }
        System.out.println("CASE " + name + " expected=" + expected + " observed=" + observed);
    }

    private static void eio(Path dir, Path ready, Path go) throws Exception {
        try (var channel = FileChannel.open(dir.resolve("log"), StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
            channel.write(ByteBuffer.wrap(new byte[1 << 20]));
            channel.force(true);
            System.out.println("EIO healthy write and force succeeded");
            Files.writeString(ready, "ready");
            var deadline = Instant.now().plus(Duration.ofMinutes(2));
            while (!Files.exists(go)) {
                if (Instant.now().isAfter(deadline)) {
                    throw new IllegalStateException("no go signal");
                }
                Thread.sleep(50);
            }
            step("write", () -> channel.write(ByteBuffer.wrap(new byte[1 << 20])));
            step("force", () -> { channel.force(true); return "forced"; });
            step("second write", () -> channel.write(ByteBuffer.wrap(new byte[4096])));
            step("second force", () -> { channel.force(true); return "forced"; });
        }
        step("new file", () -> Files.writeString(dir.resolve("after"), "x"));
        step("read back", () -> Files.size(dir.resolve("log")));
    }

    private interface Step {
        Object run() throws IOException;
    }

    private static void step(String name, Step step) {
        try {
            System.out.println("EIO " + name + " ok " + step.run());
        } catch (IOException e) {
            System.out.println("EIO " + name + " failed " + e.getClass().getName() + ": " + e.getMessage());
        }
    }

    private static void put(Path file, String content, boolean force) throws IOException {
        try (var channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE)) {
            channel.write(ByteBuffer.wrap(content.getBytes(StandardCharsets.UTF_8)));
            if (force) {
                channel.force(true);
            }
        }
    }

    private static void syncDirectory(Path dir) throws IOException {
        try (var channel = FileChannel.open(dir, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }
}
