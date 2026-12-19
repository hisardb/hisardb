package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.sefamertkaya.hisardb.point.CheckpointManifest.Identity;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * The checkpoint transfer service on the Ratis peer port of real voters, and the client that fetches from it. The
 * service is off unless a voter is started with the switch, and nothing here installs a received image.
 */
class CheckpointTransferIT {
    private static final Duration DEADLINE = Duration.ofSeconds(30);
    private static final long LIMIT = 64L << 20;

    @TempDir
    Path directory;

    private final ExecutorService executor = Executors.newCachedThreadPool();
    private int stages;

    @AfterEach
    void stopExecutor() {
        executor.shutdownNow();
    }

    @Test
    @Timeout(180)
    void aMemberFetchesTheImageAVoterPublishedAndOthersAreRefused() throws Exception {
        try (var cluster = start(true)) {
            int leader = cluster.awaitLeader();
            String target = address(cluster, leader);
            var identity = LocalCheckpoints.identity(cluster.group(), cluster.incarnation());
            String member = cluster.peerId((leader + 1) % PointFaultCluster.VOTERS).toString();

            var early = assertThrows(IOException.class,
                    () -> CheckpointFetcher.fetch(target, identity, member, 0, stage(), LIMIT, DEADLINE));
            assertTrue(early.getMessage().contains("refused or interrupted"), early.getMessage());

            write(cluster, leader, 1, 20);
            long index = checkpoint(cluster, leader);

            Path received = stage();
            var staged = CheckpointFetcher.fetch(target, identity, member, 0, received, LIMIT, DEADLINE);
            assertEquals(index, staged.manifest().index());
            assertTrue(images(cluster, leader).contains(fingerprint(received)),
                    "the received stage equals a published image file for file");

            // The boundary and a newer request. ADR 0011 decision 8: above what the voter applied, the request is
            // refused; at or below it, the voter captures a newer base and tells the requester to retry.
            CheckpointFetcher.fetch(target, identity, member, index, stage(), LIMIT, DEADLINE);
            // One more Put, so that what the voter applied is above the published base; otherwise that base already
            // satisfies a request at the applied index and nothing is captured.
            write(cluster, leader, 21, 1);
            long applied = cluster.nodes().get(leader).logProgress().applied();
            assertTrue(applied > index, "the voter applied past the published base");
            refused("FAILED_PRECONDITION", target, identity, member, applied + 1_000);
            refused("being captured", target, identity, member, applied);
            CheckpointStage.Staged newer = null;
            long until = System.nanoTime() + java.time.Duration.ofSeconds(60).toNanos();
            while (newer == null) {
                try {
                    newer = CheckpointFetcher.fetch(target, identity, member, applied, stage(), LIMIT, DEADLINE);
                } catch (IOException retry) {
                    assertTrue(System.nanoTime() < until, "the captured base arrives: " + retry.getMessage());
                    Thread.sleep(100);
                }
            }
            assertTrue(newer.manifest().index() >= applied);

            var otherGroup = new Identity(ByteString.copyFrom(new byte[16]), identity.incarnation(),
                    identity.voterDigest());
            var otherIncarnation = new Identity(identity.groupId(), PointFaultCluster.newIncarnation(),
                    identity.voterDigest());
            var otherVoters = new Identity(identity.groupId(), identity.incarnation(),
                    ByteString.copyFrom(CheckpointManifest.sha256(new byte[] {9})));
            for (Identity other : List.of(otherGroup, otherIncarnation, otherVoters)) {
                refused("PERMISSION_DENIED", target, other, member, 0);
            }
            refused("PERMISSION_DENIED", target, identity, "point-9", 0);
            var noRequester = assertThrows(IOException.class,
                    () -> CheckpointFetcher.fetch(target, identity, "", 0, stage(), LIMIT, DEADLINE));
            assertTrue(noRequester.getMessage().contains("INVALID_ARGUMENT")
                    || noRequester.getMessage().contains("PERMISSION_DENIED"), noRequester.getMessage());
            assertNothingLeft();
        }
    }

    @Test
    @Timeout(180)
    void theServiceIsAbsentUnlessSwitchedOn() throws Exception {
        try (var cluster = start(false)) {
            int leader = cluster.awaitLeader();
            write(cluster, leader, 1, 5);
            checkpoint(cluster, leader);
            var identity = LocalCheckpoints.identity(cluster.group(), cluster.incarnation());
            var failure = assertThrows(IOException.class, () -> CheckpointFetcher.fetch(address(cluster, leader),
                    identity, cluster.peerId((leader + 1) % PointFaultCluster.VOTERS).toString(), 0, stage(), LIMIT,
                    DEADLINE));
            assertTrue(failure.getMessage().contains("UNIMPLEMENTED") || failure.getMessage().contains("PERMISSION"),
                    failure.getMessage());
            assertNothingLeft();
        }
    }

    @Test
    @Timeout(240)
    void aHeldStreamKeepsItsImageWhileNewerOnesArePublishedAndCancelReleasesIt() throws Exception {
        try (var cluster = start(true)) {
            int leader = cluster.awaitLeader();
            var node = cluster.nodes().get(leader);
            String target = address(cluster, leader);
            var identity = LocalCheckpoints.identity(cluster.group(), cluster.incarnation());
            String member = cluster.peerId((leader + 1) % PointFaultCluster.VOTERS).toString();
            write(cluster, leader, 1, 20);
            long first = checkpoint(cluster, leader);
            var firstImage = images(cluster, leader);
            assertEquals(1, firstImage.size());

            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var chunks = new AtomicInteger();
            node.onTransferChunk((file, offset) -> {
                if (chunks.incrementAndGet() == 2) {
                    entered.countDown();
                    try {
                        release.await(60, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IOException("Interrupted", interrupted);
                    }
                }
            });
            try {
                Path held = stage();
                CompletableFuture<CheckpointStage.Staged> running = CompletableFuture.supplyAsync(() -> {
                    try {
                        return CheckpointFetcher.fetch(target, identity, member, 0, held, LIMIT, DEADLINE);
                    } catch (IOException failure) {
                        throw new java.io.UncheckedIOException(failure);
                    }
                }, executor);
                assertTrue(entered.await(30, TimeUnit.SECONDS), "the stream is held mid-transfer");
                assertFalse(running.isDone());

                // A second transfer is refused while one runs.
                refused("UNAVAILABLE", target, identity, member, 0);

                // A newer base is published and the first one is superseded, but the held stream pins it.
                write(cluster, leader, 21, 20);
                long second = checkpoint(cluster, leader);
                assertTrue(second > first, "a newer base was published: " + first + " -> " + second);
                assertEquals(2, imageDirectories(cluster, leader).size(), "the pinned image stays beside the new one");
                release.countDown();

                var staged = running.get(60, TimeUnit.SECONDS);
                assertEquals(first, staged.manifest().index(), "the stream finished the image it started with");
                assertEquals(firstImage.get(0), fingerprint(held), "the received stage equals the pinned image");
                await(() -> imageDirectories(cluster, leader).size() == 1,
                        "the superseded image is removed once its stream ends");
            } finally {
                release.countDown();
            }

            write(cluster, leader, 41, 20);
            long third = checkpoint(cluster, leader);
            assertTrue(third > first);
            assertEquals(1, imageDirectories(cluster, leader).size(), "no pin outlives the finished stream");

            // A client that gives up mid-stream releases the transfer slot and the pin.
            var entered2 = new CountDownLatch(1);
            var release2 = new CountDownLatch(1);
            var chunks2 = new AtomicInteger();
            node.onTransferChunk((file, offset) -> {
                if (chunks2.incrementAndGet() == 2) {
                    entered2.countDown();
                    try {
                        release2.await(60, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IOException("Interrupted", interrupted);
                    }
                }
            });
            Path abandoned = stage();
            try (var stream = CheckpointFetcher.open(target, identity, member, 0, DEADLINE)) {
                // Read the header and the first chunk, then drop the call while the server is held.
                stream.responses.next();
                assertTrue(entered2.await(30, TimeUnit.SECONDS), "the server is held mid-stream");
            }
            node.onTransferChunk((file, offset) -> {});
            release2.countDown();
            assertFalse(Files.exists(abandoned));

            write(cluster, leader, 61, 20);
            long fourth = checkpoint(cluster, leader);
            assertTrue(fourth > third);
            await(() -> imageDirectories(cluster, leader).size() == 1,
                    "the cancelled stream's pin is released so the older image is pruned");
            var after = CheckpointFetcher.fetch(target, identity, member, 0, stage(), LIMIT, DEADLINE);
            assertEquals(fourth, after.manifest().index(), "the transfer slot is free again and serves the newest base");
        }
    }

    @Test
    @Timeout(180)
    void anImageDamagedAtRestIsNeverDeliveredAsComplete() throws Exception {
        try (var cluster = start(true)) {
            int leader = cluster.awaitLeader();
            String target = address(cluster, leader);
            var identity = LocalCheckpoints.identity(cluster.group(), cluster.incarnation());
            String member = cluster.peerId((leader + 1) % PointFaultCluster.VOTERS).toString();
            write(cluster, leader, 1, 20);
            checkpoint(cluster, leader);
            Path image = imageDirectories(cluster, leader).get(0);
            Path table;
            try (Stream<Path> files = Files.list(image.resolve(CheckpointStage.DATA))) {
                table = files.filter(path -> path.getFileName().toString().endsWith(".sst")).findFirst().orElseThrow();
            }
            byte[] bytes = Files.readAllBytes(table);
            bytes[bytes.length / 2] ^= 1;
            Files.write(table, bytes);

            Path damaged = stage();
            var failure = assertThrows(IOException.class,
                    () -> CheckpointFetcher.fetch(target, identity, member, 0, damaged, LIMIT, DEADLINE));
            assertNotEquals(null, failure.getMessage());
            assertFalse(Files.exists(damaged), "nothing of a failed transfer is kept");
        }
    }

    private void refused(String code, String target, Identity identity, String requester, long minimum) {
        var failure = assertThrows(IOException.class,
                () -> CheckpointFetcher.fetch(target, identity, requester, minimum, stage(), LIMIT, DEADLINE));
        assertTrue(failure.getMessage().contains(code), "expected " + code + " but got " + failure.getMessage());
    }

    private PointFaultCluster start(boolean transfer) throws IOException {
        var hooks = List.<RocksPointStore.BeforeWrite>of((t, i, c) -> {}, (t, i, c) -> {}, (t, i, c) -> {});
        return PointFaultCluster.start(Files.createDirectories(directory.resolve("cluster-" + transfer)), hooks,
                (sender, receiver) -> true, properties -> properties.setBoolean(RatisPointNode.CHECKPOINT_TRANSFER_KEY,
                        transfer));
    }

    private Path stage() throws IOException {
        Path received = Files.createDirectories(directory.resolve("received"));
        return received.resolve("stage-" + stages++);
    }

    private void assertNothingLeft() throws IOException {
        try (Stream<Path> entries = Files.list(Files.createDirectories(directory.resolve("received")))) {
            assertEquals(List.of(), entries.filter(path -> !Files.exists(path.resolve(CheckpointStage.MANIFEST))
                    || !Files.isDirectory(path.resolve(CheckpointStage.DATA))).toList(),
                    "no partial stage remains after a failed or refused transfer");
        }
    }

    private static String address(PointFaultCluster cluster, int slot) {
        return cluster.group().getPeer(cluster.peerId(slot)).getAddress();
    }

    private static long checkpoint(PointFaultCluster cluster, int slot) throws Exception {
        long committed = cluster.nodes().get(slot).logProgress().committed();
        await(() -> cluster.nodes().get(slot).logProgress().applied() >= committed, "the voter applies " + committed);
        long index = cluster.nodes().get(slot).takeCheckpoint(30).orElseThrow().getIndex();
        assertTrue(index >= committed, "the published base covers what was committed");
        return index;
    }

    private static List<Path> imageDirectories(PointFaultCluster cluster, int slot) throws IOException {
        try (Stream<Path> images = Files.list(cluster.voterRoot(slot).resolve("checkpoints")
                .resolve(CheckpointPublisher.IMAGES))) {
            return images.filter(Files::isDirectory).sorted().toList();
        }
    }

    private static List<List<String>> images(PointFaultCluster cluster, int slot) throws IOException {
        var out = new ArrayList<List<String>>();
        for (Path image : imageDirectories(cluster, slot)) {
            out.add(fingerprint(image));
        }
        return out;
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

    private static void write(PointFaultCluster cluster, int leader, int first, int count) throws Exception {
        try (var rpc = cluster.rpc(leader)) {
            for (int i = first; i < first + count; i++) {
                byte[] value = new byte[3_000];
                java.util.Arrays.fill(value, (byte) i);
                var request = PutRequest.newBuilder().setKey(ByteString.copyFromUtf8("key-" + i))
                        .setValue(ByteString.copyFrom(value)).setClusterIncarnation(cluster.incarnation())
                        .setMutationId(PointFaultCluster.uuidV7(PointFaultCluster.NOW, i)).build();
                assertEquals(PutResponse.getDefaultInstance(),
                        rpc.stub().withDeadlineAfter(20, TimeUnit.SECONDS).put(request));
            }
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean test() throws Exception;
    }

    private static void await(Condition condition, String description) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < until) {
            if (condition.test()) {
                return;
            }
            Thread.sleep(25);
        }
        fail("Timed out waiting: " + description);
    }
}
