package io.github.hisardb.point;

import com.google.common.util.concurrent.ListenableFuture;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * A short question to another node over a channel that stays open (M1-61). A node that was away is reached soon after it
 * is back, however long it was away and in whichever way it went:
 *
 * <ul>
 * <li>If it refused connections, gRPC would wait longer after each attempt, up to two minutes, and fail every call
 * until then. Each question starts an attempt at once.
 * <li>If it went silent, for example without power, a connection or an attempt may hang for minutes. A question
 * without an answer in time gives the connection up, and the next one opens another.
 * </ul>
 */
final class PeerQuestion {
    private PeerQuestion() {
    }

    /**
     * Sends the question and does not wait. {@code once} is for a question that counts by itself: it waits for the
     * connection, so a node that is away costs the whole deadline. One that is asked again soon fails at once instead, and
     * may miss a node that has just come back.
     */
    static Future<byte[]> send(ManagedChannel channel, MethodDescriptor<byte[], byte[]> method, byte[] request,
            Duration deadline, boolean once) {
        channel.resetConnectBackoff();
        var options = CallOptions.DEFAULT.withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS);
        ListenableFuture<byte[]> answer = ClientCalls.futureUnaryCall(
                channel.newCall(method, once ? options.withWaitForReady() : options), request);
        answer.addListener(() -> {
            if (answer.isCancelled()) {
                return;
            }
            try {
                answer.get();
            } catch (ExecutionException failed) {
                if (Status.fromThrowable(failed).getCode() == Status.Code.DEADLINE_EXCEEDED) {
                    // Calls that others have on the connection go on.
                    channel.enterIdle();
                }
            } catch (InterruptedException impossible) {
                // It is done.
                Thread.currentThread().interrupt();
            }
        }, Runnable::run);
        return answer;
    }

    /** Why there is no answer: the code of the status. */
    static String failure(Future<byte[]> answer) {
        return answer == null || answer.state() != Future.State.FAILED ? "no usable answer"
                : Status.fromThrowable(answer.exceptionNow()).getCode().toString();
    }
}
