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
 * image so a newer publication cannot remove it. One transfer to a member runs at a time, and next to it one to a voter
 * that copies the state before it is named (ADR 0014 decision 6).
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
    /** Apart from the transfers to members: a copy in advance may take hours, and a member that installs cannot wait. */
    private final Semaphore copies = new Semaphore(1);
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
        VoterStatusResponse status(long committed, boolean withoutSync) throws IOException, InterruptedException;
    }

    void onStatus(StatusSource status) {
        this.status = java.util.Objects.requireNonNull(status, "status");
    }

    /** Test seam: replaces the hook that runs before each chunk. */
    void onChunk(Hook hook) {
        this.hook = hook;
    }

    private volatile boolean retired;

    /** Ends the transfer under way at its next chunk, and refuses every later request. */
    void retire() {
        retired = true;
    }

    /** One service for every voter of a server. {@code voters} finds the one a request names, or null. */
    static ServerServiceDefinition definition(java.util.function.Function<ByteString, CheckpointTransferService> voters) {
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
                .addMethod(method, ServerCalls.asyncServerStreamingCall((request, out) -> fetch(voters, request, out)))
                .addMethod(statusMethod, ServerCalls.asyncUnaryCall((request, out) -> status(voters, request, out)))
                .build();
    }

    private boolean isMember(ByteString groupId, ByteString incarnation, ByteString voterDigest, String requester) {
        return isThisGroup(groupId, incarnation, voterDigest) && members.contains(requester);
    }

    private boolean isThisGroup(ByteString groupId, ByteString incarnation, ByteString voterDigest) {
        return groupId.equals(identity.groupId()) && incarnation.equals(identity.incarnation())
                && voterDigest.equals(identity.voterDigest());
    }

    /** A voter that may be named later takes a copy. Its node may be one of the group, with a new disk. */
    private static boolean copies(CheckpointFetchRequest request) {
        return !request.getPreparedVoterId().isEmpty();
    }

    private boolean mayFetch(CheckpointFetchRequest request) {
        return copies(request)
                ? isThisGroup(request.getGroupId(), request.getIncarnation(), request.getVoterDigest())
                        && request.getPreparedVoterId().size() == VoterId.BYTES
                        && io.github.hisardb.placement.KeyspaceMap.isNodeId(request.getRequesterId())
                : isMember(request.getGroupId(), request.getIncarnation(), request.getVoterDigest(),
                        request.getRequesterId());
    }

    private static void status(java.util.function.Function<ByteString, CheckpointTransferService> voters,
            byte[] encoded, StreamObserver<byte[]> out) {
        VoterStatusRequest request;
        try {
            request = VoterStatusRequest.parseFrom(encoded);
        } catch (InvalidProtocolBufferException malformed) {
            out.onError(Status.INVALID_ARGUMENT.withDescription("Malformed request").asRuntimeException());
            return;
        }
        var voter = voters.apply(request.getGroupId());
        if (voter == null || !voter.isMember(request.getGroupId(), request.getIncarnation(), request.getVoterDigest(),
                request.getRequesterId())) {
            out.onError(NOT_A_MEMBER.asRuntimeException());
            return;
        }
        voter.status(request, out);
    }

    private void status(VoterStatusRequest request, StreamObserver<byte[]> out) {
        var source = retired ? null : status;
        if (source == null) {
            out.onError(Status.UNAVAILABLE.withDescription("The voter is starting").asRuntimeException());
            return;
        }
        VoterStatusResponse answer;
        try {
            answer = source.status(request.getCommittedIndex(), request.getWithoutSync());
            var unknown = request.getNextNodeIdsList().stream().filter(node -> !NodePlaces.PROCESS.knows(node)).toList();
            answer = unknown.isEmpty() ? answer : answer.toBuilder().addAllUnknownNodeIds(unknown).build();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            out.onError(Status.UNAVAILABLE.withDescription("The voter is closing").asRuntimeException());
            return;
        } catch (IOException | RuntimeException failure) {
            // Its only disk access is the sync probe, which reports an I/O error itself.
            out.onError(Status.INTERNAL.withDescription("Could not read the voter's status").asRuntimeException());
            return;
        }
        out.onNext(answer.toByteArray());
        out.onCompleted();
    }

    private static void fetch(java.util.function.Function<ByteString, CheckpointTransferService> voters,
            byte[] encoded, StreamObserver<byte[]> observer) {
        var out = (ServerCallStreamObserver<byte[]>) observer;
        CheckpointFetchRequest request;
        try {
            request = CheckpointFetchRequest.parseFrom(encoded);
        } catch (InvalidProtocolBufferException malformed) {
            out.onError(Status.INVALID_ARGUMENT.withDescription("Malformed request").asRuntimeException());
            return;
        }
        if (request.getKnownSha256Count() > CheckpointManifest.MAX_FILES) {
            out.onError(Status.INVALID_ARGUMENT.withDescription("Too many known files").asRuntimeException());
            return;
        }
        var voter = voters.apply(request.getGroupId());
        if (voter == null || !voter.mayFetch(request)) {
            out.onError(NOT_A_MEMBER.asRuntimeException());
            return;
        }
        voter.fetch(request, out);
    }

    private void fetch(CheckpointFetchRequest request, ServerCallStreamObserver<byte[]> out) {
        // A request that can only be refused, or that only asks for a newer capture, does not take the transfer slot.
        try {
            if (publisher.isUnreadable()) {
                // Reading it for somebody else would only meet the I/O error again and stop this process.
                out.onError(Status.UNAVAILABLE.withDescription("The disk of this voter reports an I/O error in its"
                        + " checkpoint").asRuntimeException());
                return;
            }
            var current = publisher.current();
            if (current.isEmpty() || current.get().index() < request.getMinimumIndex()) {
                refuseOlder(out, request.getMinimumIndex());
                return;
            }
        } catch (IOException | RuntimeException unusable) {
            out.onError(Status.INTERNAL.withDescription("Could not serve the checkpoint").asRuntimeException());
            return;
        }
        var slot = copies(request) ? copies : transfers;
        if (!slot.tryAcquire()) {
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
            var known = Set.copyOf(request.getKnownSha256List());
            for (var file : published.manifest().files()) {
                if (!known.contains(file.sha256()) && !stream(out, published.data().resolve(file.name()), file)) {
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
            slot.release();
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

    private boolean awaitReady(ServerCallStreamObserver<byte[]> out) throws IOException {
        while (retired || !out.isReady()) {
            if (retired || out.isCancelled()) {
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
