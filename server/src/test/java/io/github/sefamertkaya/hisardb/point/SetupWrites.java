package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.github.sefamertkaya.hisardb.v1.DeleteRequest;
import io.github.sefamertkaya.hisardb.v1.DeleteResponse;
import io.github.sefamertkaya.hisardb.v1.PutRequest;
import io.github.sefamertkaya.hisardb.v1.PutResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;

/**
 * Writes that prepare a child-process test whose subject is not leadership (M1-06). They follow the client behavior of
 * the point API contract: an attempt that fails with {@code UNAVAILABLE}, {@code DEADLINE_EXCEEDED}, {@code CANCELLED}
 * or a transport failure ({@code UNKNOWN}, such as a closed channel to a killed voter) has an unknown outcome, so the
 * same immutable request, with its mutation ID, is sent again to the voter that now serves committed reads. The
 * retries end within {@link #BUDGET}. Any other failure, a lookup that finds no leader, and a budget that runs out
 * fail the test with the history of the attempts. A test whose subject is leadership calls its voter directly.
 */
final class SetupWrites {
    /** How long one setup write may take across its attempts. */
    static final Duration BUDGET = Duration.ofSeconds(90);
    private static final Duration ATTEMPT = Duration.ofSeconds(20);
    private static final Duration BACKOFF = Duration.ofMillis(200);

    /** Finds the slot of the voter that serves committed reads, as the test's own leader lookup does. */
    @FunctionalInterface
    interface Leader {
        int find() throws Exception;
    }

    /** One attempt on the voter in {@code slot}. */
    @FunctionalInterface
    interface Attempt<T> {
        T on(int slot);
    }

    /** What the voter in {@code slot} answered. */
    record Answer<T>(int slot, T result) {
    }

    private SetupWrites() {
    }

    /**
     * Puts {@code request} through the voter in {@code first} and, after an attempt with an unknown outcome, through
     * the voter {@code leader} finds. The put must be acknowledged. Returns the slot of the voter that acknowledged it,
     * where the next setup write should go.
     */
    static int put(IntFunction<PointVoterProcess> voters, int first, Leader leader, PutRequest request) {
        var answer = call(first, leader, slot -> voters.apply(slot).stub()
                .withDeadlineAfter(ATTEMPT.toMillis(), TimeUnit.MILLISECONDS).put(request), BUDGET);
        assertEquals(PutResponse.getDefaultInstance(), answer.result(), "the setup write was acknowledged");
        return answer.slot();
    }

    /** Deletes like {@link #put}. The delete must be acknowledged. Returns the slot that acknowledged it. */
    static int delete(IntFunction<PointVoterProcess> voters, int first, Leader leader, DeleteRequest request) {
        var answer = call(first, leader, slot -> voters.apply(slot).stub()
                .withDeadlineAfter(ATTEMPT.toMillis(), TimeUnit.MILLISECONDS).delete(request), BUDGET);
        assertEquals(DeleteResponse.getDefaultInstance(), answer.result(), "the setup delete was acknowledged");
        return answer.slot();
    }

    /** The retry loop of {@link #put}, apart from gRPC stubs so that its rules can be tested. */
    static <T> Answer<T> call(int first, Leader leader, Attempt<T> attempt, Duration budget) {
        long deadline = System.nanoTime() + budget.toNanos();
        List<String> history = new ArrayList<>();
        int slot = first;
        while (true) {
            try {
                T result = attempt.on(slot);
                if (!history.isEmpty()) {
                    history.add("voter " + slot + ": OK");
                    System.out.println("A setup write was retried: " + history);
                }
                return new Answer<>(slot, result);
            } catch (StatusRuntimeException failed) {
                history.add("voter " + slot + ": " + failed.getStatus());
                if (!unknownOutcome(failed.getStatus().getCode())) {
                    throw new AssertionError("A setup write failed: " + history, failed);
                }
                if (System.nanoTime() - deadline >= 0) {
                    throw new AssertionError("A setup write ran out of its " + budget + " budget: " + history, failed);
                }
            }
            try {
                TimeUnit.NANOSECONDS.sleep(Math.min(BACKOFF.toNanos(), Math.max(0, deadline - System.nanoTime())));
                slot = leader.find();
            } catch (Exception | AssertionError lookup) {
                if (lookup instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                throw new AssertionError("A setup write found no leader to retry on: " + history, lookup);
            }
        }
    }

    private static boolean unknownOutcome(Status.Code code) {
        return switch (code) {
            case UNAVAILABLE, DEADLINE_EXCEEDED, CANCELLED, UNKNOWN -> true;
            default -> false;
        };
    }
}
