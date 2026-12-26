package io.github.hisardb.point;

import com.google.common.util.concurrent.ListenableFuture;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Channels to other nodes for short questions (M1-61). A question that does not reach its node takes the channel out of
 * use, and the next one opens another. So a node that was away is reached by the first question that is sent after it is
 * back and after the ones before have failed.
 *
 * <p>gRPC alone would wait longer after each refused connection, up to two minutes, and fail every call until then. A
 * connection to a node that went silent, for example without power, or an attempt to open one may hang for minutes.
 * {@link ManagedChannel#enterIdle} would do, but a call that begins at the same moment may throw. For the same reason no
 * channel goes idle by itself.
 */
final class PeerChannels implements AutoCloseable {
    /** gRPC takes 30 days or more as never. */
    private static final int NEVER_DAYS = 365;

    private final Duration deadline;
    private final Map<String, ManagedChannel> channels = new HashMap<>();
    /** Out of use. Other questions may still wait for an answer there, at most until their deadline. */
    private final List<ManagedChannel> retired = new ArrayList<>();
    private boolean closed;

    /** {@code deadline} is the one of each question. */
    PeerChannels(Duration deadline) {
        this.deadline = deadline;
    }

    /**
     * Sends the question and does not wait. After a close it has failed already.
     *
     * @throws IllegalArgumentException if gRPC cannot use the address
     */
    synchronized Future<byte[]> ask(String address, MethodDescriptor<byte[], byte[]> method, byte[] request) {
        var result = new CompletableFuture<byte[]>();
        if (closed) {
            result.completeExceptionally(Status.CANCELLED.withDescription("Closed").asRuntimeException());
            return result;
        }
        var channel = channels.computeIfAbsent(address,
                target -> ManagedChannelBuilder.forTarget(target).usePlaintext().idleTimeout(NEVER_DAYS, TimeUnit.DAYS)
                        .build());
        // Within the monitor, so that the channel is not taken out of use before the call has begun.
        ListenableFuture<byte[]> answer = ClientCalls.futureUnaryCall(channel.newCall(method,
                CallOptions.DEFAULT.withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS)), request);
        answer.addListener(() -> {
            if (answer.state() == Future.State.SUCCESS) {
                result.complete(answer.resultNow());
                return;
            }
            var failure = answer.state() == Future.State.FAILED ? answer.exceptionNow()
                    : Status.CANCELLED.asRuntimeException();
            var code = Status.fromThrowable(failure).getCode();
            if (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED) {
                retire(address, channel);
            }
            // Only now, so that whoever sees the failure and asks again gets another channel.
            result.completeExceptionally(failure);
        }, Runnable::run);
        return result;
    }

    private synchronized void retire(String address, ManagedChannel channel) {
        if (channels.remove(address, channel)) {
            retired.removeIf(ManagedChannel::isTerminated);
            retired.add(channel);
            channel.shutdown();
        }
    }

    /** Why there is no answer to a question that has ended, or was not sent. */
    static String failure(Future<byte[]> answer) {
        if (answer == null) {
            return "not asked";
        }
        return answer.state() == Future.State.FAILED
                ? Status.fromThrowable(answer.exceptionNow()).getCode().toString() : "no usable answer";
    }

    /** Ends the questions that wait for an answer. */
    @Override
    public synchronized void close() {
        closed = true;
        channels.values().forEach(ManagedChannel::shutdownNow);
        retired.forEach(ManagedChannel::shutdownNow);
    }
}
