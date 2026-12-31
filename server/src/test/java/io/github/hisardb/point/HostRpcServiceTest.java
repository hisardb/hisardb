package io.github.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class HostRpcServiceTest {
    /** What a caller sees, and whether the call is over, as gRPC has it. */
    private static final class Answers implements StreamObserver<String> {
        private final List<String> seen = new ArrayList<>();
        private boolean over;

        @Override
        public void onNext(String value) {
            seen.add(value);
        }

        @Override
        public void onError(Throwable failure) {
            end(Status.fromThrowable(failure).getCode().name());
        }

        @Override
        public void onCompleted() {
            end("completed");
        }

        private void end(String how) {
            if (over) {
                throw new IllegalStateException("call is closed");
            }
            over = true;
            seen.add(how);
        }
    }

    /** gRPC does not see an exception in work that goes on later, and the client would wait until its time is over. */
    @Test
    void anUnexpectedFailureIsAnswered() {
        var answers = new Answers();
        var undone = new ArrayList<String>();
        HostRpcService.answering(answers, () -> {
            throw new IllegalStateException("a test wants it");
        }, () -> undone.add("undone"));
        assertEquals(List.of("INTERNAL"), answers.seen);
        assertEquals(List.of("undone"), undone);
    }

    @Test
    void aFailureAfterTheAnswerChangesNothingForTheClient() {
        var answers = new Answers();
        HostRpcService.answering(answers, () -> {
            answers.onNext("a");
            answers.onCompleted();
            throw new IllegalStateException("a test wants it");
        }, () -> { });
        assertEquals(List.of("a", "completed"), answers.seen);
    }

    @Test
    void theAnswerHasTimeToReachTheClient() {
        assertEquals(Duration.ofMillis(-40), HostRpcService.withoutAnswer(Duration.ofMillis(10)));
        assertEquals(Duration.ofMillis(150), HostRpcService.withoutAnswer(Duration.ofMillis(200)));
        assertEquals(Duration.ofMillis(1_800), HostRpcService.withoutAnswer(Duration.ofMillis(2_000)));
        assertEquals(Duration.ofMillis(29_500), HostRpcService.withoutAnswer(Duration.ofSeconds(30)));
    }
}
