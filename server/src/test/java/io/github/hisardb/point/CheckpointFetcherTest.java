package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.point.CheckpointManifest.Identity;
import io.github.hisardb.v1.CheckpointFetchResponse;
import io.github.hisardb.v1.CheckpointFileChunk;
import io.github.hisardb.v1.CheckpointFooter;
import io.github.hisardb.v1.CheckpointHeader;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The receive side of the checkpoint transfer, fed fabricated streams built from a real published image. Every
 * rejection must leave no stage behind, and the accepted stream must reproduce the published image exactly.
 */
class CheckpointFetcherTest {
    private static final ByteString INCARNATION = hex("ff009b6fa72149c3a2057812b978887a");
    private static final ByteString GROUP = hex("0102030405060708090a0b0c0d0e0f10");
    private static final ByteString VOTERS = ByteString.copyFrom(CheckpointManifest.sha256(new byte[] {1}));
    private static final Identity IDENTITY = new Identity(GROUP, INCARNATION, VOTERS);
    private static final long LIMIT = 64L << 20;
    private static final int CHUNK = 700;

    @TempDir
    Path temp;

    private RocksPointStore live;
    private CheckpointPublisher publisher;
    private CheckpointPublisher.Published published;

    @BeforeEach
    void publishAnImage() throws Exception {
        live = RocksPointStore.create(temp.resolve("live"), INCARNATION);
        live.bindCheckpointIdentity(IDENTITY);
        live.advance(1, 0);
        live.apply(1, 1, new PointCommand.Bootstrap(INCARNATION, 10_000));
        for (int i = 2; i <= 40; i++) {
            long time = 10_000 + i * 1_000L;
            live.apply(1, i, new PointCommand.Put(ByteString.copyFrom(new byte[] {0, (byte) (i % 5)}),
                    ByteString.copyFrom(new byte[200 + i]), INCARNATION, id(time, i), time));
        }
        publisher = CheckpointPublisher.create(temp.resolve("root"), IDENTITY, LIMIT);
        published = publisher.publish(publisher.begin(), CheckpointStage.stage(live, publisher.stagingDirectory(),
                "base", IDENTITY, LIMIT).directory());
    }

    @AfterEach
    void close() throws Exception {
        if (publisher != null) {
            publisher.close();
        }
        if (live != null) {
            live.close();
        }
    }

    @Test
    void aCompleteStreamReproducesThePublishedImageByteForByte() throws Exception {
        Path stage = temp.resolve("received");
        var staged = CheckpointFetcher.receive(stream(), IDENTITY, 0, stage, LIMIT);
        assertEquals(published.manifest(), staged.manifest());
        assertEquals(fingerprint(published.directory()), fingerprint(stage));
        assertTrue(files().size() > 1, "the image has several files, so file boundaries are exercised");
        assertTrue(files().stream().anyMatch(file -> file.length() > CHUNK), "at least one file spans several chunks");
        assertDoesNotThrowVerify(stage);
    }

    @Test
    void aFlippedByteIsRejectedAndLeavesNothing() throws Exception {
        rejected("Digest mismatch", messages -> {
            int at = firstChunk(messages);
            var chunk = messages.get(at).getChunk();
            byte[] data = chunk.getData().toByteArray();
            data[data.length / 2] ^= 1;
            messages.set(at, chunkOf(chunk.getName(), chunk.getOffset(), data));
        });
    }

    @Test
    void aTruncatedFileIsRejected() throws Exception {
        rejected("ended inside", messages -> {
            int at = lastChunk(messages);
            messages.subList(at, messages.size()).clear();
        });
        rejected("Expected a chunk", messages -> {
            int at = lastChunk(messages);
            messages.subList(at, messages.size() - 1).clear();
        });
    }

    @Test
    void aStreamThatEndsEarlyIsRejected() throws Exception {
        rejected("ended", messages -> messages.subList(messages.size() / 2, messages.size()).clear());
        rejected("empty", List::clear);
    }

    @Test
    void aMissingFooterIsRejected() throws Exception {
        rejected("without its footer", messages -> messages.remove(messages.size() - 1));
    }

    @Test
    void dataAfterTheFooterIsRejected() throws Exception {
        rejected("continued after its footer", messages -> messages.add(messages.get(firstChunk(messages))));
    }

    @Test
    void anOutOfOrderOrWrongOffsetChunkIsRejected() throws Exception {
        rejected("Out of order", messages -> {
            int at = firstChunk(messages);
            var chunk = messages.get(at).getChunk();
            messages.set(at, chunkOf(chunk.getName(), chunk.getOffset() + 1, chunk.getData().toByteArray()));
        });
        rejected("Out of order", messages -> {
            int at = firstChunk(messages);
            messages.add(at + 1, messages.get(at));
        });
        rejected("Out of order", messages -> {
            int at = firstChunk(messages);
            var chunk = messages.get(at).getChunk();
            messages.set(at, chunkOf("other.sst", chunk.getOffset(), chunk.getData().toByteArray()));
        });
    }

    @Test
    void anEmptyChunkIsRejected() throws Exception {
        rejected("empty", messages -> {
            int at = firstChunk(messages);
            messages.add(at, chunkOf(messages.get(at).getChunk().getName(), 0, new byte[0]));
        });
    }

    @Test
    void aChunkThatOverrunsItsFileIsRejected() throws Exception {
        rejected("oversized", messages -> {
            int at = lastChunk(messages);
            var chunk = messages.get(at).getChunk();
            byte[] more = Arrays.copyOf(chunk.getData().toByteArray(), chunk.getData().size() + 1);
            messages.set(at, chunkOf(chunk.getName(), chunk.getOffset(), more));
        });
    }

    @Test
    void aStreamThatDoesNotStartWithTheHeaderIsRejected() throws Exception {
        rejected("does not start with a header", messages -> messages.remove(0));
    }

    @Test
    void aManifestOfAnotherGroupIncarnationOrVoterSetIsRejected() throws Exception {
        var group = new Identity(ByteString.copyFrom(new byte[16]), INCARNATION, VOTERS);
        var incarnation = new Identity(GROUP, hex("ff009b6fa72149c3a2057812b978887b"), VOTERS);
        var voters = new Identity(GROUP, INCARNATION, ByteString.copyFrom(CheckpointManifest.sha256(new byte[] {2})));
        for (Identity other : List.of(group, incarnation, voters)) {
            Path stage = temp.resolve("wrong-" + other.hashCode());
            var failure = assertThrows(IOException.class,
                    () -> CheckpointFetcher.receive(stream(), other, 0, stage, LIMIT));
            assertTrue(failure.getMessage().contains("another group, incarnation or voter set"), failure.getMessage());
            assertFalse(Files.exists(stage), "nothing is left behind");
        }
    }

    @Test
    void aHeaderThatDisagreesWithItsManifestIsRejected() throws Exception {
        rejected("disagrees with the manifest", messages -> {
            var header = messages.get(0).getHeader();
            messages.set(0, CheckpointFetchResponse.newBuilder().setHeader(CheckpointHeader.newBuilder()
                    .setTerm(header.getTerm()).setIndex(header.getIndex() + 1).setManifest(header.getManifest()))
                    .build());
        });
    }

    @Test
    void aGarbledManifestIsRejected() throws Exception {
        rejected(null, messages -> {
            var header = messages.get(0).getHeader();
            byte[] manifest = header.getManifest().toByteArray();
            manifest[manifest.length / 2] ^= 1;
            messages.set(0, CheckpointFetchResponse.newBuilder().setHeader(CheckpointHeader.newBuilder()
                    .setTerm(header.getTerm()).setIndex(header.getIndex())
                    .setManifest(ByteString.copyFrom(manifest))).build());
        });
    }

    @Test
    void anOfferBelowTheRequestedMinimumIsRejected() throws Exception {
        Path stage = temp.resolve("too-old");
        var failure = assertThrows(IOException.class,
                () -> CheckpointFetcher.receive(stream(), IDENTITY, published.index() + 1, stage, LIMIT));
        assertTrue(failure.getMessage().contains("older than requested"), failure.getMessage());
        assertFalse(Files.exists(stage));
        // The boundary itself is acceptable.
        assertDoesNotThrowReceive(published.index(), "boundary");
    }

    @Test
    void anImageThatWouldLeaveLessThanTheStorageReserveIsRejectedBeforeAnyFileIsWritten() throws Exception {
        // ADR 0006 decision 8: free space minus the image must stay at least the reserve.
        Path stage = temp.resolve("reserve");
        IOException failure = null;
        for (int round = 0; failure == null; round++) {
            long usable = Files.getFileStore(temp).getUsableSpace();
            try {
                CheckpointFetcher.receive(stream(), IDENTITY, 0, stage, LIMIT, usable);
                // Another process may have freed space on this disk after the measurement.
                assertTrue(round < 20 && Files.getFileStore(temp).getUsableSpace() > usable, "the offer was accepted");
                CheckpointStage.deleteTree(stage);
            } catch (IOException refused) {
                failure = refused;
            }
        }
        assertTrue(failure.getMessage().contains("storage reserve"), failure.getMessage());
        assertFalse(Files.exists(stage.resolve(CheckpointStage.DATA)), "no file was received");
        var staged = CheckpointFetcher.receive(stream(), IDENTITY, 0, temp.resolve("fits"), LIMIT, 1L << 20);
        assertEquals(published.manifest().totalBytes(), staged.manifest().totalBytes());
    }

    /** Only a test bound below the manifest's structural limit reaches this check; production uses that limit. */
    @Test
    void anImageAboveTheSizeLimitIsRejectedBeforeAnyFileIsWritten() throws Exception {
        Path stage = temp.resolve("too-big");
        long total = published.manifest().totalBytes();
        var failure = assertThrows(IOException.class,
                () -> CheckpointFetcher.receive(stream(), IDENTITY, 0, stage, total - 1));
        assertTrue(failure.getMessage().contains("offered checkpoint exceeds the size limit"), failure.getMessage());
        assertTrue(failure instanceof StorageErrors.TransferFailed, "a failed transfer, which an install retries");
        assertFalse(Files.exists(stage));
        // The exact size passes the limit.
        var staged = CheckpointFetcher.receive(stream(), IDENTITY, 0, temp.resolve("exact"), total);
        assertEquals(total, staged.manifest().totalBytes());
    }

    @Test
    void aStageThatAlreadyExistsIsNeverOverwritten() throws Exception {
        Path stage = Files.createDirectory(temp.resolve("occupied"));
        Files.writeString(stage.resolve("keep"), "mine");
        assertThrows(java.nio.file.FileAlreadyExistsException.class,
                () -> CheckpointFetcher.receive(stream(), IDENTITY, 0, stage, LIMIT));
        assertEquals("mine", Files.readString(stage.resolve("keep")));
    }

    private CheckpointStage.Staged receive(List<CheckpointFetchResponse> messages, Path stage, ByteString preparedId,
            CheckpointFetcher.Known known) throws IOException {
        return CheckpointFetcher.receive(messages.iterator(), IDENTITY, 0, stage, LIMIT, () -> LIMIT, free -> 0, ProcessLimits.single(), () -> false,
                () -> false, new CheckpointFetcher.Wish(preparedId, known));
    }

    /** The files of an earlier copy are linked. One that is known and sent anyway is an error, as is one left out. */
    @Test
    void knownFilesAreLinkedAndNotExpected() throws Exception {
        for (var prepared : List.of(ByteString.EMPTY, id(1, 1))) {
            Path earlier = temp.resolve("earlier-" + prepared.size());
            receive(messages(), earlier, prepared, CheckpointFetcher.Known.NOTHING);
            var table = files().stream().filter(file -> file.name().endsWith(".sst")).findFirst().orElseThrow();
            // Under another name, because names of different images may differ.
            Path data = Files.createDirectory(temp.resolve("known-" + prepared.size()));
            Files.createLink(data.resolve("000777.sst"), earlier.resolve(CheckpointStage.DATA).resolve(table.name()));
            var known = new CheckpointFetcher.Known(data,
                    List.of(new CheckpointManifest.FileEntry("000777.sst", table.length(), table.sha256())));
            var without = messages();
            without.removeIf(message -> message.hasChunk() && message.getChunk().getName().equals(table.name()));
            Path stage = temp.resolve("linked-" + prepared.size());
            assertEquals(published.manifest(), receive(without, stage, prepared, known).manifest());
            assertEquals(fingerprint(published.directory()), fingerprint(stage));
            assertTrue(Files.isSameFile(data.resolve("000777.sst"),
                    stage.resolve(CheckpointStage.DATA).resolve(table.name())));

            Path refused = temp.resolve("refused-" + prepared.size());
            assertThrows(StorageErrors.TransferFailed.class, () -> receive(messages(), refused, prepared, known));
            assertFalse(Files.exists(refused));
            assertThrows(StorageErrors.TransferFailed.class,
                    () -> receive(without, refused, prepared, CheckpointFetcher.Known.NOTHING));
            assertFalse(Files.exists(refused));
        }
    }

    /** Damage of a known file is told from damage of what arrives, because only a transfer without it can succeed. */
    @Test
    void aKnownFileThatIsDamagedOrLostIsNamed() throws Exception {
        var table = files().stream().filter(file -> file.name().endsWith(".sst")).findFirst().orElseThrow();
        var without = messages();
        without.removeIf(message -> message.hasChunk() && message.getChunk().getName().equals(table.name()));
        Path data = Files.createDirectory(temp.resolve("known"));
        byte[] bytes = Files.readAllBytes(published.data().resolve(table.name()));
        bytes[bytes.length / 2] ^= 1;
        Files.write(data.resolve(table.name()), bytes);
        var known = new CheckpointFetcher.Known(data, List.of(table));
        Path stage = temp.resolve("stage");
        assertThrows(CheckpointFetcher.KnownDamaged.class, () -> receive(without, stage, ByteString.EMPTY, known));
        assertFalse(Files.exists(stage));
        Files.delete(data.resolve(table.name()));
        assertThrows(CheckpointFetcher.KnownDamaged.class, () -> receive(without, stage, ByteString.EMPTY, known));
        assertFalse(Files.exists(stage));
    }

    /** Reading a large image again takes long, and a voter that closes or joins does not wait for it. */
    @Test
    void anImageThatIsNotWantedAnyMoreIsNotVerified() throws Exception {
        for (int asks : List.of(0, files().size(), 2 * files().size() - 1)) {
            var left = messages().iterator();
            var asked = new java.util.concurrent.atomic.AtomicInteger();
            Path stage = temp.resolve("unwanted-" + asks);
            var failure = assertThrows(RatisPointNode.UnavailableException.class, () -> CheckpointFetcher.receive(left,
                    IDENTITY, 0, stage, LIMIT, () -> LIMIT, free -> 0, ProcessLimits.single(), () -> false,
                    () -> !left.hasNext() && asked.getAndIncrement() >= asks, CheckpointFetcher.Wish.MEMBER));
            assertTrue(failure.getMessage().contains("not wanted"), failure.getMessage());
            assertEquals(asks + 1, asked.get());
            assertFalse(Files.exists(stage));
        }
    }

    /** The deadline of a transfer ends with the last byte. What is here is synced, verified and used. */
    @Test
    void anImageThatHasArrivedIsNotLate() throws Exception {
        var left = messages().iterator();
        CheckpointFetcher.receive(left, IDENTITY, 0, temp.resolve("late"), LIMIT, () -> LIMIT, free -> 0,
                ProcessLimits.single(), () -> !left.hasNext(), () -> false, CheckpointFetcher.Wish.MEMBER);
    }

    /** A copy in advance needs the room for all of it before the first file. */
    @Test
    void aCopyInAdvanceThatDoesNotFitIsRefusedAtOnce() throws Exception {
        Path stage = temp.resolve("full");
        long all = files().stream().mapToLong(CheckpointManifest.FileEntry::length).sum();
        var wish = new CheckpointFetcher.Wish(id(1, 1), CheckpointFetcher.Known.NOTHING);
        // Each file alone would fit. Only the header is taken.
        var tooMuch = messages();
        var left = tooMuch.iterator();
        assertThrows(StorageSpace.SpaceLow.class, () -> CheckpointFetcher.receive(left, IDENTITY, 0, stage, LIMIT,
                () -> all - 1, free -> 0, ProcessLimits.single(), () -> false, () -> false, wish));
        assertFalse(Files.exists(stage));
        int remaining = 0;
        for (; left.hasNext(); left.next()) {
            remaining++;
        }
        assertEquals(tooMuch.size() - 1, remaining);
        assertEquals(all, wish.progress().expected());
        assertEquals(0, wish.progress().arrived());
        CheckpointFetcher.receive(stream(), IDENTITY, 0, stage, LIMIT, () -> all, free -> 0, ProcessLimits.single(),
                () -> false, () -> false, wish);
        assertEquals(all, wish.progress().arrived());
    }

    /** M2-11: log that voters keep for followers goes before a copy in advance is refused. */
    @Test
    void aCopyInAdvanceGetsTheSpaceOfTheKeptLog() throws Exception {
        long all = files().stream().mapToLong(CheckpointManifest.FileEntry::length).sum();
        var wish = new CheckpointFetcher.Wish(id(1, 1), CheckpointFetcher.Known.NOTHING);
        var limits = ProcessLimits.single();
        var free = new java.util.concurrent.atomic.AtomicLong(all - 10);
        limits.keptLog().join("voter", () -> {
            free.addAndGet(10);
            limits.keptLog().hold("voter", 0);
        });
        limits.keptLog().hold("voter", 10);
        CheckpointFetcher.receive(stream(), IDENTITY, 0, temp.resolve("kept"), LIMIT, free::get, now -> 0, limits,
                () -> false, () -> false, wish);
        assertEquals(all, free.get());
    }

    /** What must stay free can grow while a copy arrives for hours, because the logs of the voters do. */
    @Test
    void aCopyAsksForEachFileWhatMustStayFree() throws Exception {
        assertTrue(files().size() > 1);
        var wish = new CheckpointFetcher.Wish(id(1, 1), CheckpointFetcher.Known.NOTHING);
        var asked = new java.util.concurrent.atomic.AtomicInteger();
        Path stage = temp.resolve("grown");
        // The first question is about the whole image, the second one about its first file.
        assertThrows(StorageSpace.SpaceLow.class, () -> CheckpointFetcher.receive(stream(), IDENTITY, 0, stage, LIMIT,
                () -> LIMIT, free -> asked.incrementAndGet() <= 2 ? 0 : free, ProcessLimits.single(), () -> false,
                () -> false, wish));
        assertEquals(3, asked.get());
        assertFalse(Files.exists(stage));
    }

    private void assertDoesNotThrowReceive(long minimum, String name) throws Exception {
        var staged = CheckpointFetcher.receive(stream(), IDENTITY, minimum, temp.resolve(name), LIMIT);
        assertEquals(published.index(), staged.manifest().index());
    }

    private static void assertDoesNotThrowVerify(Path stage) throws Exception {
        CheckpointStage.verify(stage, IDENTITY, LIMIT);
    }

    private void rejected(String message, Consumer<List<CheckpointFetchResponse>> damage) throws Exception {
        var messages = messages();
        damage.accept(messages);
        Path stage = temp.resolve("stage-" + System.nanoTime());
        var failure = assertThrows(Exception.class,
                () -> CheckpointFetcher.receive(messages.iterator(), IDENTITY, 0, stage, LIMIT));
        if (message != null) {
            assertTrue(failure.getMessage() != null && failure.getMessage().contains(message),
                    "expected '" + message + "' but got: " + failure);
        }
        assertFalse(Files.exists(stage), "a rejected transfer leaves no stage");
    }

    private java.util.Iterator<CheckpointFetchResponse> stream() throws IOException {
        return messages().iterator();
    }

    private List<CheckpointManifest.FileEntry> files() {
        return published.manifest().files();
    }

    /** The complete stream the service would send for the published image. */
    private List<CheckpointFetchResponse> messages() throws IOException {
        return messages(published);
    }

    static List<CheckpointFetchResponse> messages(CheckpointPublisher.Published published) throws IOException {
        var out = new ArrayList<CheckpointFetchResponse>();
        out.add(CheckpointFetchResponse.newBuilder().setHeader(CheckpointHeader.newBuilder()
                .setTerm(published.term()).setIndex(published.index())
                .setManifest(ByteString.copyFrom(published.manifest().encode()))).build());
        for (var file : published.manifest().files()) {
            byte[] content = Files.readAllBytes(published.data().resolve(file.name()));
            assertEquals(file.length(), content.length);
            for (int offset = 0; offset < content.length; offset += CHUNK) {
                int end = Math.min(content.length, offset + CHUNK);
                out.add(chunkOf(file.name(), offset, Arrays.copyOfRange(content, offset, end)));
            }
        }
        out.add(CheckpointFetchResponse.newBuilder().setFooter(CheckpointFooter.getDefaultInstance()).build());
        return out;
    }

    private static CheckpointFetchResponse chunkOf(String name, long offset, byte[] data) {
        return CheckpointFetchResponse.newBuilder().setChunk(CheckpointFileChunk.newBuilder().setName(name)
                .setOffset(offset).setData(ByteString.copyFrom(data))).build();
    }

    private static int firstChunk(List<CheckpointFetchResponse> messages) {
        for (int i = 0; i < messages.size(); i++) {
            if (messages.get(i).hasChunk()) {
                return i;
            }
        }
        throw new AssertionError("no chunk");
    }

    private static int lastChunk(List<CheckpointFetchResponse> messages) {
        for (int i = messages.size() - 1; i >= 0; i--) {
            if (messages.get(i).hasChunk()) {
                return i;
            }
        }
        throw new AssertionError("no chunk");
    }

    private static List<String> fingerprint(Path image) throws IOException {
        try (Stream<Path> paths = Files.walk(image)) {
            var lines = new ArrayList<String>();
            for (Path path : (Iterable<Path>) paths.sorted()::iterator) {
                String relative = image.relativize(path).toString();
                lines.add(Files.isDirectory(path) ? relative + "/" : relative + " " + HexFormat.of()
                        .formatHex(CheckpointManifest.sha256(Files.readAllBytes(path))));
            }
            return lines;
        }
    }

    private static ByteString id(long timestamp, int sequence) {
        return ByteString.copyFrom(ByteBuffer.allocate(16)
                .putLong(timestamp << 16 | 0x7000L)
                .putLong(Long.MIN_VALUE | sequence)
                .array());
    }

    private static ByteString hex(String encoded) {
        return ByteString.copyFrom(HexFormat.of().parseHex(encoded));
    }
}
