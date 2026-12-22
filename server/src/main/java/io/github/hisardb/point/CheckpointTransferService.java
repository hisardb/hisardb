package io.github.hisardb.point;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.github.hisardb.point.CheckpointManifest.Identity;
import io.github.hisardb.v1.CheckpointFetchRequest;
import io.github.hisardb.v1.CheckpointFetchResponse;
import io.github.hisardb.v1.CheckpointFileChunk;
import io.github.hisardb.v1.CheckpointFooter;
import io.github.hisardb.v1.CheckpointHeader;
import io.github.hisardb.v1.VoterStatusRequest;
import io.github.hisardb.v1.VoterStatusResponse;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Set;
import java.util.concurrent.Semaphore;
import org.apache.ratis.thirdparty.io.grpc.MethodDescriptor;
import org.apache.ratis.thirdparty.io.grpc.ServerServiceDefinition;
import org.apache.ratis.thirdparty.io.grpc.Status;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCallStreamObserver;
import org.apache.ratis.thirdparty.io.grpc.stub.ServerCalls;
import org.apache.ratis.thirdparty.io.grpc.stub.StreamObserver;

/**
 * Serves the published checkpoint of this voter to a peer (ADR 0003). Ratis shades its gRPC, so the service is built
 * from the shaded types around a byte array marshaller and carries serialized Protobuf messages. A transfer pins the
 * image so a newer publication cannot remove it, and one transfer runs at a time.
 *
 * <p>The requester id is a claim: the peer endpoint has no transport authentication yet.
 */
final class CheckpointTransferService {
    static final String SERVICE = "hisardb.v1.CheckpointTransfer";
    static final String FETCH = SERVICE + "/Fetch";
    static final String STATUS = SERVICE + "/Status";
    static final int CHUNK_BYTES = 1 << 20;
    private static final Status NOT_A_MEMBER = Status.PERMISSION_DENIED
            .withDescription("Not this group, incarnation, voter set or a member voter");

    /** Test seam: runs before each chunk is sent. */
    @FunctionalInterface
    interface Hook {
        void beforeChunk(String file, long offset) throws IOException;
    }

    private final CheckpointPublisher publisher;
    private final Identity identity;
    private final Set<String> members;
    private volatile Hook hook;
    private final Semaphore transfers = new Semaphore(1);
    private final java.util.function.Consumer<Throwable> storageIoError;
    private volatile java.util.function.LongPredicate captureNewer = minimum -> false;
    private volatile StatusSource status;

    /**
     * {@code storageIoError} receives an I/O error of the local storage met while serving (ADR 0007), on the serving
     * thread with no lock of this service or the publisher held.
     */
    CheckpointTransferService(CheckpointPublisher publisher, Identity identity, Set<String> members, Hook hook,
            java.util.function.Consumer<Throwable> storageIoError) {
        this.storageIoError = java.util.Objects.requireNonNull(storageIoError, "storageIoError");
        this.publisher = publisher;
        this.identity = identity;
        this.members = Set.copyOf(members);
        this.hook = hook;
    }

    /**
     * ADR 0011 decision 8: what to do when a request asks for a base above the published one. The predicate returns
     * true when this voter has applied the minimum and a checkpoint was requested or is on its way; the requester is
     * then told to retry. It must not block.
     */
    void onOlderThanRequested(java.util.function.LongPredicate captureNewer) {
        this.captureNewer = java.util.Objects.requireNonNull(captureNewer, "captureNewer");
    }

    /** Answers a leader that asks whether this voter can take over (ADR 0009, M1-15). */
    @FunctionalInterface
    interface StatusSource {
        /** May wait a moment for {@code committed} to be applied. */
        VoterStatusResponse status(long committed) throws IOException, InterruptedException;
    }

    void onStatus(StatusSource status) {
        this.status = java.util.Objects.requireNonNull(status, "status");
    }

    /** Test seam: replaces the hook that runs before each chunk. */
    void onChunk(Hook hook) {
        this.hook = hook;
    }

    ServerServiceDefinition definition() {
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
        var method = MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(MethodDescriptor.MethodType.SERVER_STREAMING).setFullMethodName(FETCH)
                .setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
        var statusMethod = MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(MethodDescriptor.MethodType.UNARY).setFullMethodName(STATUS)
                .setRequestMarshaller(marshaller).setResponseMarshaller(marshaller).build();
        return ServerServiceDefinition.builder(SERVICE)
                .addMethod(method, ServerCalls.asyncServerStreamingCall(this::fetch))
                .addMethod(statusMethod, ServerCalls.asyncUnaryCall(this::status)).build();
    }

    private boolean isMember(ByteString groupId, ByteString incarnation, ByteString voterDigest, String requester) {
        return groupId.equals(identity.groupId()) && incarnation.equals(identity.incarnation())
                && voterDigest.equals(identity.voterDigest()) && members.contains(requester);
    }

    private void status(byte[] encoded, StreamObserver<byte[]> out) {
        VoterStatusRequest request;
        try {
            request = VoterStatusRequest.parseFrom(encoded);
        } catch (InvalidProtocolBufferException malformed) {
            out.onError(Status.INVALID_ARGUMENT.withDescription("Malformed request").asRuntimeException());
            return;
        }
        if (!isMember(request.getGroupId(), request.getIncarnation(), request.getVoterDigest(),
                request.getRequesterId())) {
            out.onError(NOT_A_MEMBER.asRuntimeException());
            return;
        }
        var source = status;
        if (source == null) {
            out.onError(Status.UNAVAILABLE.withDescription("The voter is starting").asRuntimeException());
            return;
        }
        VoterStatusResponse answer;
        try {
            answer = source.status(request.getCommittedIndex());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            out.onError(Status.UNAVAILABLE.withDescription("The voter is closing").asRuntimeException());
            return;
        } catch (IOException | RuntimeException failure) {
            if (StorageErrors.isIoError(failure)) {
                storageIoError.accept(failure);
            }
            out.onError(Status.INTERNAL.withDescription("Could not read the voter's status").asRuntimeException());
            return;
        }
        out.onNext(answer.toByteArray());
        out.onCompleted();
    }

    private void fetch(byte[] encoded, StreamObserver<byte[]> observer) {
        var out = (ServerCallStreamObserver<byte[]>) observer;
        CheckpointFetchRequest request;
        try {
            request = CheckpointFetchRequest.parseFrom(encoded);
        } catch (InvalidProtocolBufferException malformed) {
            out.onError(Status.INVALID_ARGUMENT.withDescription("Malformed request").asRuntimeException());
            return;
        }
        if (!isMember(request.getGroupId(), request.getIncarnation(), request.getVoterDigest(),
                request.getRequesterId())) {
            out.onError(NOT_A_MEMBER.asRuntimeException());
            return;
        }
        // A request that can only be refused, or that only asks for a newer capture, does not take the transfer slot.
        try {
            var current = publisher.current();
            if (current.isEmpty() || current.get().index() < request.getMinimumIndex()) {
                refuseOlder(out, request.getMinimumIndex());
                return;
            }
        } catch (IOException | RuntimeException unusable) {
            out.onError(Status.INTERNAL.withDescription("Could not serve the checkpoint").asRuntimeException());
            return;
        }
        if (!transfers.tryAcquire()) {
            out.onError(Status.UNAVAILABLE.withDescription("A transfer is already running").asRuntimeException());
            return;
        }
        try (var pin = publisher.pinIfPublished()) {
            if (pin == null || pin.published().index() < request.getMinimumIndex()) {
                refuseOlder(out, request.getMinimumIndex());
                return;
            }
            var published = pin.published();
            send(out, CheckpointFetchResponse.newBuilder().setHeader(CheckpointHeader.newBuilder()
                    .setTerm(published.term()).setIndex(published.index())
                    .setManifest(ByteString.copyFrom(published.manifest().encode()))).build());
            for (var file : published.manifest().files()) {
                if (!stream(out, published.data().resolve(file.name()), file)) {
                    return;
                }
            }
            send(out, CheckpointFetchResponse.newBuilder().setFooter(CheckpointFooter.getDefaultInstance()).build());
            out.onCompleted();
        } catch (IOException | RuntimeException failure) {
            // The pin is closed by now. A send that failed because the requester went away is not a storage error.
            if (StorageErrors.isIoError(failure)) {
                storageIoError.accept(failure);
            }
            if (!out.isCancelled()) {
                out.onError(Status.INTERNAL.withDescription("Could not serve the checkpoint").asRuntimeException());
            }
        } finally {
            transfers.release();
        }
    }

    /** ADR 0011 decision 8: asks for a newer capture if this voter applied the minimum, and tells the requester. */
    private void refuseOlder(ServerCallStreamObserver<byte[]> out, long minimum) {
        if (captureNewer.test(minimum)) {
            out.onError(Status.UNAVAILABLE.withDescription(
                    "A checkpoint at or above the requested index is being captured; retry").asRuntimeException());
        } else {
            out.onError(Status.FAILED_PRECONDITION
                    .withDescription("The published checkpoint is older than requested").asRuntimeException());
        }
    }

    /** Streams one file and checks it against the manifest on the way. Returns false when the call ended. */
    private boolean stream(ServerCallStreamObserver<byte[]> out, java.nio.file.Path path,
            CheckpointManifest.FileEntry file) throws IOException {
        MessageDigest digest = sha256();
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
            if (channel.size() != file.length()) {
                throw new StorageErrors.CheckFailed("The published image no longer matches its manifest");
            }
            var buffer = ByteBuffer.allocate((int) Math.min(CHUNK_BYTES, Math.max(1, file.length())));
            long offset = 0;
            while (offset < file.length()) {
                buffer.clear();
                buffer.limit((int) Math.min(buffer.capacity(), file.length() - offset));
                while (buffer.hasRemaining()) {
                    if (channel.read(buffer) < 0) {
                        throw new StorageErrors.CheckFailed("The published image is shorter than its manifest");
                    }
                }
                buffer.flip();
                byte[] data = new byte[buffer.remaining()];
                buffer.get(data);
                digest.update(data);
                hook.beforeChunk(file.name(), offset);
                if (!awaitReady(out)) {
                    return false;
                }
                send(out, CheckpointFetchResponse.newBuilder().setChunk(CheckpointFileChunk.newBuilder()
                        .setName(file.name()).setOffset(offset).setData(ByteString.copyFrom(data))).build());
                offset += data.length;
            }
        }
        if (!MessageDigest.isEqual(digest.digest(), file.sha256().toByteArray())) {
            throw new StorageErrors.CheckFailed("The published image no longer matches its manifest digest");
        }
        return true;
    }

    private static boolean awaitReady(ServerCallStreamObserver<byte[]> out) throws IOException {
        while (!out.isReady()) {
            if (out.isCancelled()) {
                return false;
            }
            try {
                Thread.sleep(1);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while serving a checkpoint", interrupted);
            }
        }
        return !out.isCancelled();
    }

    private static void send(StreamObserver<byte[]> out, CheckpointFetchResponse response) {
        out.onNext(response.toByteArray());
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
