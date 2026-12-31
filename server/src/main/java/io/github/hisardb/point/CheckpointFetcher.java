package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import io.github.hisardb.point.CheckpointManifest.Identity;
import io.github.hisardb.v1.CheckpointFetchRequest;
import io.github.hisardb.v1.CheckpointFetchResponse;
import io.grpc.CallOptions;
import io.grpc.MethodDescriptor;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCalls;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.LongUnaryOperator;

/**
 * Receives a peer's published checkpoint into a new stage directory and verifies it (ADR 0003). Nothing becomes
 * visible to the rest of the node: the stage is deleted on any failure, and a returned stage has passed
 * {@link CheckpointStage#verify}.
 */
final class CheckpointFetcher {
    private static final long SPACE_MARGIN = 64L << 20;

    private CheckpointFetcher() {}

    /**
     * Files that this node has already, from an image that passed {@link CheckpointStage#verify}. They are linked into the
     * new stage and not sent again.
     */
    record Known(Path data, List<CheckpointManifest.FileEntry> files) {
        static final Known NOTHING = new Known(null, List.of());

        Known {
            files = List.copyOf(files);
        }
    }

    /** What a voter gives of itself and has already. {@code preparedId} is empty for a voter of the group. */
    record Wish(ByteString preparedId, Known known, Progress progress) {
        static final Wish MEMBER = new Wish(ByteString.EMPTY, Known.NOTHING);

        Wish(ByteString preparedId, Known known) {
            this(preparedId, known, new Progress());
        }

        /** Whether the image is only a copy in advance, which must not keep others from their work. */
        boolean inAdvance() {
            return !preparedId.isEmpty();
        }
    }

    /** How much of an image has arrived, for whoever waits for it. Files that are known already do not count. */
    static final class Progress {
        private volatile long expected;
        private final java.util.concurrent.atomic.AtomicLong arrived = new java.util.concurrent.atomic.AtomicLong();

        /** 0 until the image is known. */
        long expected() {
            return expected;
        }

        long arrived() {
            return arrived.get();
        }

        private void begins(long bytes) {
            arrived.set(0);
            expected = bytes;
        }
    }

    /** The known files are not what they were when they were verified. Without them the transfer can succeed. */
    static final class KnownDamaged extends StorageErrors.CheckFailed {
        KnownDamaged(Throwable cause) {
            super("The files of an earlier copy are damaged", cause);
        }
    }

    /** An open response stream and the channel behind it. Closing it cancels the call. */
    static final class Stream implements AutoCloseable {
        private final io.grpc.ManagedChannel channel;
        final Iterator<CheckpointFetchResponse> responses;

        private Stream(io.grpc.ManagedChannel channel, Iterator<CheckpointFetchResponse> responses) {
            this.channel = channel;
            this.responses = responses;
        }

        @Override
        public void close() {
            channel.shutdownNow();
        }
    }

    /** Opens the stream of {@code target}, the host:port of a peer endpoint. A refusal surfaces on first use. */
    static Stream open(String target, Identity identity, String requesterId, long minimumIndex, Duration deadline) {
        return open(target, identity, requesterId, minimumIndex, deadline, Wish.MEMBER);
    }

    private static Stream open(String target, Identity identity, String requesterId, long minimumIndex,
            Duration deadline, Wish wish) {
        var marshaller = new MethodDescriptor.Marshaller<byte[]>() {
            @Override
            public InputStream stream(byte[] value) {
                return new ByteArrayInputStream(value);
            }

            @Override
            public byte[] parse(InputStream stream) {
                try {
                    return stream.readAllBytes();
                } catch (IOException failure) {
                    throw new IllegalStateException(failure);
                }
            }
        };
        var method = MethodDescriptor.<byte[], byte[]>newBuilder().setType(MethodDescriptor.MethodType.SERVER_STREAMING)
                .setFullMethodName(CheckpointTransferService.FETCH).setRequestMarshaller(marshaller)
                .setResponseMarshaller(marshaller).build();
        var request = CheckpointFetchRequest.newBuilder().setGroupId(identity.groupId())
                .setIncarnation(identity.incarnation()).setVoterDigest(identity.voterDigest())
                .setRequesterId(requesterId).setMinimumIndex(minimumIndex).setPreparedVoterId(wish.preparedId())
                .addAllKnownSha256(wish.known().files().stream().map(CheckpointManifest.FileEntry::sha256).distinct()
                        .toList()).build();
        var channel = PeerConnection.open(target);
        Iterator<byte[]> raw = ClientCalls.blockingServerStreamingCall(channel, method,
                CallOptions.DEFAULT.withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS),
                request.toByteArray());
        return new Stream(channel, new Iterator<>() {
            @Override
            public boolean hasNext() {
                return raw.hasNext();
            }

            @Override
            public CheckpointFetchResponse next() {
                try {
                    return CheckpointFetchResponse.parseFrom(raw.next());
                } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                    throw new IllegalStateException("Malformed checkpoint message", malformed);
                }
            }
        });
    }

    /** Fetches from {@code target} into {@code stage}, which must not exist. */
    static CheckpointStage.Staged fetch(String target, Identity identity, String requesterId, long minimumIndex,
            Path stage, long maxBytes, Duration deadline) throws IOException {
        return fetch(target, identity, requesterId, minimumIndex, stage, maxBytes, deadline, free -> 0,
                ProcessLimits.single(), () -> false);
    }

    /**
     * Like the variant above, but the image is accepted only if at least {@code left} stays free after it
     * (ADR 0006 decision 8), and never less than the fixed margin. What has not arrived yet is claimed in
     * {@code limits}, so that no other voter of the process uses it meanwhile. The wait for that ends with the deadline
     * or when {@code givenUp} says so.
     */
    static CheckpointStage.Staged fetch(String target, Identity identity, String requesterId, long minimumIndex,
            Path stage, long maxBytes, Duration deadline, LongUnaryOperator left, ProcessLimits limits,
            java.util.function.BooleanSupplier givenUp) throws IOException {
        long until = System.nanoTime() + deadline.toNanos();
        try (Stream stream = open(target, identity, requesterId, minimumIndex, deadline)) {
            return receive(stream.responses, identity, minimumIndex, stage, maxBytes, StorageSpace.volume(parent(stage)),
                    withMargin(left), limits, () -> System.nanoTime() - until >= 0 || givenUp.getAsBoolean(), givenUp,
                    Wish.MEMBER);
        } catch (StatusRuntimeException failed) {
            CheckpointStage.deleteTree(stage);
            throw new StorageErrors.TransferFailed(
                    "The peer refused or interrupted the checkpoint transfer: " + failed.getStatus(), failed);
        }
    }

    /**
     * Like the variant above, with an idle timeout instead of a deadline for the transfer (ADR 0011 decision 4): the
     * call is cancelled when no message arrives for {@code idle}, so an image of any allowed size can arrive while a
     * stalled peer is left. {@code deadline} still bounds the whole call.
     */
    static CheckpointStage.Staged fetch(String target, Identity identity, String requesterId, long minimumIndex,
            Path stage, long maxBytes, Duration idle, Duration deadline, LongUnaryOperator left, ProcessLimits limits)
            throws IOException {
        return fetch(target, identity, requesterId, minimumIndex, stage, maxBytes, idle, deadline, left, limits,
                () -> false);
    }

    static CheckpointStage.Staged fetch(String target, Identity identity, String requesterId, long minimumIndex,
            Path stage, long maxBytes, Duration idle, Duration deadline, LongUnaryOperator left, ProcessLimits limits,
            java.util.function.BooleanSupplier givenUp) throws IOException {
        return fetch(target, identity, requesterId, minimumIndex, stage, maxBytes, idle, deadline, left, limits,
                givenUp, Wish.MEMBER);
    }

    static CheckpointStage.Staged fetch(String target, Identity identity, String requesterId, long minimumIndex,
            Path stage, long maxBytes, Duration idle, Duration deadline, LongUnaryOperator left, ProcessLimits limits,
            java.util.function.BooleanSupplier givenUp, Wish wish) throws IOException {
        long until = System.nanoTime() + deadline.toNanos();
        var watchdog = java.util.concurrent.Executors.newSingleThreadScheduledExecutor(task -> {
            var thread = new Thread(task, "checkpoint-fetch-idle");
            thread.setDaemon(true);
            return thread;
        });
        try (Stream stream = open(target, identity, requesterId, minimumIndex, deadline, wish)) {
            // Only time spent waiting for the peer counts: writing and syncing a received file is local work.
            var waitingSince = new java.util.concurrent.atomic.AtomicLong(System.nanoTime());
            var idled = new java.util.concurrent.atomic.AtomicBoolean();
            long period = Math.clamp(idle.toMillis() / 4, 1, 1_000);
            watchdog.scheduleWithFixedDelay(() -> {
                long since = waitingSince.get();
                if (givenUp.getAsBoolean()) {
                    stream.close();
                } else if (since != NOT_WAITING && System.nanoTime() - since > idle.toNanos()) {
                    idled.set(true);
                    stream.close();
                }
            }, period, period, TimeUnit.MILLISECONDS);
            Iterator<CheckpointFetchResponse> watched = new Iterator<>() {
                @Override
                public boolean hasNext() {
                    waitingSince.set(System.nanoTime());
                    try {
                        return stream.responses.hasNext();
                    } finally {
                        waitingSince.set(NOT_WAITING);
                    }
                }

                @Override
                public CheckpointFetchResponse next() {
                    waitingSince.set(System.nanoTime());
                    try {
                        return stream.responses.next();
                    } finally {
                        waitingSince.set(NOT_WAITING);
                    }
                }
            };
            try {
                return receive(watched, identity, minimumIndex, stage, maxBytes, StorageSpace.volume(parent(stage)),
                        withMargin(left), limits, () -> System.nanoTime() - until >= 0 || givenUp.getAsBoolean(), givenUp, wish);
            } catch (StatusRuntimeException failed) {
                CheckpointStage.deleteTree(stage);
                throw new StorageErrors.TransferFailed((idled.get() ? "The peer sent nothing for " + idle.toMillis()
                        + " ms: " : "The peer refused or interrupted the checkpoint transfer: ") + failed.getStatus(),
                        failed);
            }
        } finally {
            watchdog.shutdownNow();
        }
    }

    private static final long NOT_WAITING = Long.MIN_VALUE;

    /** The receive state machine, apart from the transport so that tests can feed it any stream. */
    static CheckpointStage.Staged receive(Iterator<CheckpointFetchResponse> stream, Identity identity,
            long minimumIndex, Path stage, long maxBytes) throws IOException {
        return receive(stream, identity, minimumIndex, stage, maxBytes, SPACE_MARGIN);
    }

    static CheckpointStage.Staged receive(Iterator<CheckpointFetchResponse> stream, Identity identity,
            long minimumIndex, Path stage, long maxBytes, long freeAfter) throws IOException {
        return receive(stream, identity, minimumIndex, stage, maxBytes, StorageSpace.volume(parent(stage)),
                free -> freeAfter, ProcessLimits.single(), () -> false, () -> false, Wish.MEMBER);
    }

    private static Path parent(Path stage) {
        return stage.toAbsolutePath().getParent();
    }

    private static LongUnaryOperator withMargin(LongUnaryOperator left) {
        return free -> Math.max(SPACE_MARGIN, left.applyAsLong(free));
    }

    /**
     * {@code left} is what must stay free of the {@code usable} bytes, asked before each claim: other voters may have
     * started and logs may have grown since the fetch began. {@code late} ends the waits before the last byte. After it
     * only {@code givenUp} does: an image that is here is not thrown away because its transfer took long.
     */
    static CheckpointStage.Staged receive(Iterator<CheckpointFetchResponse> stream, Identity identity,
            long minimumIndex, Path stage, long maxBytes, java.util.function.LongSupplier usable, LongUnaryOperator left,
            ProcessLimits limits, java.util.function.BooleanSupplier late, java.util.function.BooleanSupplier givenUp, Wish wish) throws IOException {
        Files.createDirectory(stage);
        try {
            CheckpointManifest manifest = receiveHeader(stream, identity, minimumIndex, stage, maxBytes);
            Path data = Files.createDirectory(stage.resolve(CheckpointStage.DATA));
            var arriving = link(manifest, wish.known(), data);
            long bytes = arriving.stream().mapToLong(CheckpointManifest.FileEntry::length).sum();
            wish.progress().begins(bytes);
            try {
                if (wish.inAdvance()) {
                    // It may take hours. A claim keeps off the compaction of every voter of this node, so it covers one
                    // file, and a step that waits goes first.
                    long missing = missing(usable, left, bytes);
                    if (missing > 0 && limits.keptLog().makeRoom(missing, late)) {
                        missing = missing(usable, left, bytes);
                    }
                    if (missing > 0) {
                        throw noRoom();
                    }
                    for (var file : arriving) {
                        limits.letStepGoFirst(late);
                        try (var space = limits.claim(usable, left, file.length(), late)) {
                            receiveFile(stream, file, data.resolve(file.name()), space, wish.progress());
                        }
                    }
                } else {
                    try (var space = limits.claim(usable, left, bytes, late)) {
                        for (var file : arriving) {
                            receiveFile(stream, file, data.resolve(file.name()), space, wish.progress());
                        }
                    }
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new java.io.InterruptedIOException("Interrupted while waiting for a compaction step");
            }
            if (!stream.hasNext() || !stream.next().hasFooter()) {
                throw new StorageErrors.TransferFailed(
                        "The checkpoint stream ended without its footer or sent extra data");
            }
            if (stream.hasNext()) {
                throw new StorageErrors.TransferFailed("The checkpoint stream continued after its footer");
            }
            CheckpointStage.syncImage(stage, givenUp);
            try {
                return CheckpointStage.verify(stage, identity, maxBytes, givenUp);
            } catch (StorageErrors.BaseDamaged damaged) {
                // What arrived was compared with its digests on the way.
                throw arriving.size() < manifest.files().size() ? new KnownDamaged(damaged) : damaged;
            }
        } catch (IOException | RuntimeException | Error failure) {
            try {
                CheckpointStage.deleteTree(stage);
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private static long missing(java.util.function.LongSupplier usable, LongUnaryOperator left, long bytes) {
        long free = usable.getAsLong();
        return bytes - (free - left.applyAsLong(free));
    }

    /** Links the files of the manifest that are known, and returns the others. */
    private static List<CheckpointManifest.FileEntry> link(CheckpointManifest manifest, Known known, Path data)
            throws IOException {
        var names = new java.util.HashMap<ByteString, String>();
        known.files().forEach(file -> names.put(file.sha256(), file.name()));
        var arriving = new java.util.ArrayList<CheckpointManifest.FileEntry>();
        for (var file : manifest.files()) {
            String name = names.get(file.sha256());
            if (name == null) {
                arriving.add(file);
            } else {
                try {
                    Files.createLink(data.resolve(file.name()), known.data().resolve(name));
                } catch (java.nio.file.NoSuchFileException lost) {
                    throw new KnownDamaged(lost);
                }
            }
        }
        return arriving;
    }

    private static StorageSpace.SpaceLow noRoom() {
        return new StorageSpace.SpaceLow("Not enough free space for the offered checkpoint and the storage reserve");
    }

    private static CheckpointManifest receiveHeader(Iterator<CheckpointFetchResponse> stream, Identity identity,
            long minimumIndex, Path stage, long maxBytes) throws IOException {
        if (!stream.hasNext()) {
            throw new StorageErrors.TransferFailed("The checkpoint stream is empty");
        }
        var first = stream.next();
        if (!first.hasHeader()) {
            throw new StorageErrors.TransferFailed("The checkpoint stream does not start with a header");
        }
        var header = first.getHeader();
        CheckpointManifest manifest = CheckpointManifest.decode(header.getManifest().toByteArray());
        if (manifest.isLegacy() || !manifest.identity().equals(identity)) {
            throw new StorageErrors.TransferFailed(
                    "The offered checkpoint belongs to another group, incarnation or voter set");
        }
        if (manifest.term() != header.getTerm() || manifest.index() != header.getIndex()) {
            throw new StorageErrors.TransferFailed("The header position disagrees with the manifest");
        }
        if (manifest.index() < minimumIndex) {
            throw new StorageErrors.TransferFailed("The offered checkpoint is older than requested");
        }
        if (manifest.totalBytes() > maxBytes) {
            throw new StorageErrors.TransferFailed("The offered checkpoint exceeds the size limit: " + manifest.totalBytes()
                    + " bytes above " + maxBytes);
        }
        Files.write(stage.resolve(CheckpointStage.MANIFEST), header.getManifest().toByteArray());
        return manifest;
    }

    private static void receiveFile(Iterator<CheckpointFetchResponse> stream, CheckpointManifest.FileEntry file,
            Path target, ProcessLimits.Claim space, Progress progress) throws IOException {
        if (space == null) {
            throw noRoom();
        }
        MessageDigest digest = sha256();
        long written = 0;
        try (FileChannel channel = FileChannel.open(target, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            while (written < file.length()) {
                if (!stream.hasNext()) {
                    throw new StorageErrors.TransferFailed("The checkpoint stream ended inside " + file.name());
                }
                var part = stream.next();
                if (!part.hasChunk()) {
                    throw new StorageErrors.TransferFailed("Expected a chunk of " + file.name());
                }
                var chunk = part.getChunk();
                ByteString data = chunk.getData();
                if (!chunk.getName().equals(file.name()) || chunk.getOffset() != written || data.isEmpty()
                        || data.size() > file.length() - written) {
                    throw new StorageErrors.TransferFailed("Out of order, empty or oversized chunk for " + file.name());
                }
                digest.update(data.asReadOnlyByteBuffer());
                ByteBuffer buffer = data.asReadOnlyByteBuffer();
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                space.used(data.size());
                progress.arrived.addAndGet(data.size());
                written += data.size();
            }
            channel.force(true);
        }
        if (!MessageDigest.isEqual(digest.digest(), file.sha256().toByteArray())) {
            throw new StorageErrors.TransferFailed("Digest mismatch in " + file.name());
        }
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
