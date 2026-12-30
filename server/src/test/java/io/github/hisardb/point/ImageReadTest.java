package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** When the read of an image counts (ADR 0009, amendment M2B-07). */
@Timeout(60)
class ImageReadTest {
    @TempDir
    Path directory;

    private final AtomicLong ahead = new AtomicLong();

    /** A store with its checkpoints, without Ratis. */
    private static final class Fixture implements AutoCloseable {
        private static final ByteString INCARNATION = ByteString.copyFrom(new byte[16]);
        private final RocksPointStore store;
        private final LocalCheckpoints checkpoints;
        private long index = 1;
        private long sealedAt;

        Fixture(Path directory) throws Exception {
            var group = RaftGroup.valueOf(RaftGroupId.randomId(),
                    RaftPeer.newBuilder().setId("a").setAddress("127.0.0.1:1").build());
            store = RocksPointStore.create(directory.resolve("store"), INCARNATION);
            checkpoints = LocalCheckpoints.create(directory.resolve("checkpoints"), store, group, INCARNATION);
            store.advance(1, 0);
            store.apply(1, index, new PointCommand.Bootstrap(INCARNATION, PointFaultCluster.NOW));
        }

        void put(String key, int suffix) throws Exception {
            put(key, ByteString.copyFromUtf8("value"), suffix);
        }

        void put(String key, ByteString value, int suffix) throws Exception {
            store.apply(1, ++index, new PointCommand.Put(ByteString.copyFromUtf8(key), value,
                    INCARNATION, PointFaultCluster.uuidV7(PointFaultCluster.NOW, suffix), PointFaultCluster.NOW));
        }

        CheckpointPublisher.Published checkpoint() throws Exception {
            sealedAt = System.nanoTime();
            return checkpoints.checkpoint();
        }

        @Override
        public void close() throws Exception {
            checkpoints.close();
            store.close();
        }
    }

    private ImageRead over(LocalCheckpoints checkpoints) {
        return new ImageRead(checkpoints, "a voter", Duration.ofMinutes(10), () -> System.nanoTime() + ahead.get(),
                error -> { throw new AssertionError(error); });
    }

    private ImageRead.Answer afterReading(ImageRead read) throws Exception {
        assertEquals(ImageRead.State.READING, read.ask().state());
        ahead.set(0);
        while (read.ask().state() == ImageRead.State.READING) {
            Thread.sleep(5);
        }
        return read.ask();
    }

    @Test
    void aKeptTableHasTheTimeOfItsOwnRead() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var read = over(fixture.checkpoints);
            assertEquals(ImageRead.State.NONE, read.ask().state(), "nothing to read, and nothing to give");
            fixture.put("a", 1);
            fixture.checkpoint();
            assertEquals(ImageRead.State.WHOLE, read.ask().state(), "it was read when it was written");

            fixture.put("b", 2);
            fixture.checkpoint();
            assertTrue(fixture.checkpoints.lastSealed().reusedBytes() > 0, "it shares a table with the image before");
            assertTrue(fixture.checkpoints.readSince().getAsLong() <= fixture.sealedAt, "not the time of the second image");

            ahead.set(Duration.ofMinutes(11).toNanos());
            long before = System.nanoTime();
            assertEquals(ImageRead.State.WHOLE, afterReading(read).state());
            assertTrue(fixture.checkpoints.readSince().getAsLong() - before >= 0, "all of it was read now");
        }
    }

    @Test
    void aTableWithAnIoErrorCountsAsDamagedAndDoesNotStopTheVoter() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var stops = new java.util.concurrent.CopyOnWriteArrayList<Throwable>();
            var read = new ImageRead(fixture.checkpoints, "a voter", Duration.ofMinutes(10),
                    () -> System.nanoTime() + ahead.get(), stops::add);
            fixture.put("a", 1);
            var table = largestTable(fixture.checkpoint());
            String name = table.getFileName().toString();
            // The JDK reports this as an I/O error of the file.
            Files.setPosixFilePermissions(table, java.util.Set.of());
            ahead.set(Duration.ofMinutes(11).toNanos());
            var answer = afterReading(read);
            assertEquals(ImageRead.State.DAMAGED, answer.state());
            assertTrue(answer.damage().contains("I/O error") && answer.damage().contains(name), answer.damage());
            assertTrue(answer.notRepaired().contains("a start that meets it again is refused"), answer.notRepaired());
            assertEquals(java.util.Set.of(name), fixture.checkpoints.unreadableFiles().keySet());
            assertEquals(java.util.Set.of(), fixture.checkpoints.damagedFiles());

            // The exception is only for this read.
            try (var pin = fixture.checkpoints.pin()) {
                var failed = assertThrows(java.io.IOException.class, () -> pin.read(() -> false));
                assertTrue(StorageErrors.isIoError(failed), "every other reader fails stop: " + failed);
            }
            Files.setPosixFilePermissions(table, java.nio.file.attribute.PosixFilePermissions.fromString("rw-------"));
            fixture.put("b", 2);
            fixture.checkpoint();
            answer = read.ask(true);
            assertEquals(ImageRead.State.DAMAGED, answer.state(),
                    "the next image has the same table, and a disk that answers again proves nothing");
            assertTrue(answer.damage().contains(name), answer.damage());
            assertEquals(java.util.List.of(), stops);
        }
    }

    @Test
    void anIoErrorOutsideTheTablesCountsForThisImageAndTheNextOneIsReadAnew() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var stops = new java.util.concurrent.CopyOnWriteArrayList<Throwable>();
            var read = new ImageRead(fixture.checkpoints, "a voter", Duration.ofMinutes(10),
                    () -> System.nanoTime() + ahead.get(), stops::add);
            fixture.put("a", 1);
            var image = fixture.checkpoint();
            Files.setPosixFilePermissions(image.directory().resolve("manifest"), java.util.Set.of());
            ahead.set(Duration.ofMinutes(11).toNanos());
            var answer = afterReading(read);
            assertEquals(ImageRead.State.DAMAGED, answer.state());
            assertTrue(!answer.notRepaired().isEmpty(), "a restart would not help");
            assertTrue(fixture.checkpoints.readSince().isEmpty(), "nobody knows where the error was");

            fixture.put("b", 2);
            fixture.checkpoint();
            assertEquals(ImageRead.State.WHOLE, afterReading(read).state());
            assertEquals(java.util.List.of(), stops);
        }
    }

    @Test
    void anImageThatIsToReplaceAnotherOneIsReadJustBefore() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var read = over(fixture.checkpoints);
            fixture.put("a", 1);
            fixture.checkpoint();
            assertEquals(ImageRead.State.WHOLE, read.ask(true).state());
            ahead.set(Duration.ofMinutes(2).toNanos());
            assertEquals(ImageRead.State.WHOLE, read.ask(false).state());
            assertEquals(ImageRead.State.READING, read.ask(true).state());
        }
    }

    private static Path largestTable(CheckpointPublisher.Published image) throws Exception {
        try (var files = Files.list(image.data())) {
            return files.filter(file -> file.toString().endsWith(".sst"))
                    .max(java.util.Comparator.comparingLong(file -> file.toFile().length())).orElseThrow();
        }
    }

    @Test
    void aTableThatWasCutShortStaysKnown() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var read = over(fixture.checkpoints);
            var noise = new byte[20_000];
            new java.util.Random(1).nextBytes(noise);
            fixture.put("a", ByteString.copyFrom(noise), 1);
            var table = largestTable(fixture.checkpoint());
            try (var file = java.nio.channels.FileChannel.open(table, java.nio.file.StandardOpenOption.WRITE)) {
                file.truncate(file.size() - 4_096);
            }
            ahead.set(Duration.ofMinutes(11).toNanos());
            var answer = afterReading(read);
            assertEquals(ImageRead.State.DAMAGED, answer.state());
            assertTrue(answer.damage().contains(table.getFileName().toString()), answer.damage());
            assertEquals(ImageRead.State.DAMAGED, read.ask(true).state());
            assertEquals(java.util.Set.of(table.getFileName().toString()), fixture.checkpoints.damagedFiles());
        }
    }

    @Test
    void damageThatChangedTheTimeOfATableStaysKnownInLaterImages() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var read = over(fixture.checkpoints);
            var noise = new byte[20_000];
            new java.util.Random(1).nextBytes(noise);
            fixture.put("a", ByteString.copyFrom(noise), 1);
            var table = largestTable(fixture.checkpoint());
            byte[] content = Files.readAllBytes(table);
            content[content.length / 4] ^= 1;
            Files.write(table, content);
            Files.setLastModifiedTime(table, java.nio.file.attribute.FileTime.fromMillis(1_000));
            ahead.set(Duration.ofMinutes(11).toNanos());
            assertEquals(ImageRead.State.DAMAGED, afterReading(read).state());
            fixture.put("b", 2);
            fixture.checkpoint();
            assertEquals(ImageRead.State.DAMAGED, read.ask().state(), "the next image has the same table");
            assertEquals(java.util.Set.of(table.getFileName().toString()), fixture.checkpoints.damagedFiles());
        }
    }

    @Test
    void aFileWithAnotherTimeAndTheSameContentIsWhole() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var read = over(fixture.checkpoints);
            fixture.put("a", 1);
            var table = largestTable(fixture.checkpoint());
            Files.setLastModifiedTime(table, java.nio.file.attribute.FileTime.fromMillis(1_000));
            ahead.set(Duration.ofMinutes(11).toNanos());
            assertEquals(ImageRead.State.WHOLE, afterReading(read).state());
            assertEquals(ImageRead.State.WHOLE, read.ask().state(), "it does not read again and again");
        }
    }

    @Test
    void aDamagedTableStaysKnownInLaterImages() throws Exception {
        try (var fixture = new Fixture(directory)) {
            var read = over(fixture.checkpoints);
            var noise = new byte[20_000];
            new java.util.Random(1).nextBytes(noise);
            fixture.put("a", ByteString.copyFrom(noise), 1);
            var image = fixture.checkpoint();
            Path table = largestTable(image);
            var modified = Files.getLastModifiedTime(table);
            byte[] bytes = Files.readAllBytes(table);
            // In the value, which the next write does not read.
            bytes[bytes.length / 2] ^= 1;
            Files.write(table, bytes);
            Files.setLastModifiedTime(table, modified);
            assertEquals(ImageRead.State.WHOLE, read.ask().state(), "the last read is recent, so nobody knows");

            ahead.set(Duration.ofMinutes(11).toNanos());
            var answer = afterReading(read);
            assertEquals(ImageRead.State.DAMAGED, answer.state());
            assertTrue(answer.damage().contains(table.getFileName().toString()), answer.damage());
            assertEquals(ImageRead.State.DAMAGED, read.ask().state(), "it does not read the same image again");

            fixture.put("b", 2);
            fixture.checkpoint();
            answer = read.ask();
            assertEquals(ImageRead.State.DAMAGED, answer.state(), "the next image has the same table");
            assertTrue(answer.damage().contains(table.getFileName().toString()), answer.damage());

            // One that begins now, while another image is published before it ends.
            var later = over(fixture.checkpoints);
            assertEquals(ImageRead.State.DAMAGED, later.ask().state(), "the publisher knows it");
            read.close();
            assertThrows(StorageErrors.Inactive.class, read::ask);
        }
    }
}
