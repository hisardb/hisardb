package io.github.hisardb.point;

import com.google.common.util.concurrent.ListenableFuture;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.stub.ClientCalls;
import java.time.Duration;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * A short question to another node over a channel that stays open (M1-61). One that does not reach the node gives the
 * connection up, and the next one opens another. So a node that was away is reached by the first question that is sent
 * after it is back and after the ones before have failed.
 *
 * <p>gRPC alone would wait longer after each refused connection, up to two minutes, and fail every call until then. A
 * connection to a node that went silent, for example without power, or an attempt to open one may hang for minutes.
 */
final class PeerQuestion {
    private PeerQuestion() {
    }

    /** Sends the question and does not wait. */
    static Future<byte[]> send(ManagedChannel channel, MethodDescriptor<byte[], byte[]> method, byte[] request,
            Duration deadline) {
        ListenableFuture<byte[]> answer = ClientCalls.futureUnaryCall(channel.newCall(method,
                CallOptions.DEFAULT.withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS)), request);
        answer.addListener(() -> {
            if (answer.state() == Future.State.FAILED) {
                var code = Status.fromThrowable(answer.exceptionNow()).getCode();
                if (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED) {
                    // Calls that others have on the connection go on.
                    channel.enterIdle();
                }
            }
        }, Runnable::run);
        return answer;
    }

    /** Why there is no answer to a question that has ended, or was not sent. */
    static String failure(Future<byte[]> answer) {
        if (answer == null) {
            return "not asked";
        }
        return answer.state() == Future.State.FAILED
                ? Status.fromThrowable(answer.exceptionNow()).getCode().toString() : "no usable answer";
    }
}
