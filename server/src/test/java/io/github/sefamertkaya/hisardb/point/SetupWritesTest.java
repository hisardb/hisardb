package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.Status;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class SetupWritesTest {
    @Test
    void anUnknownOutcomeRetriesTheSameRequestOnTheNewLeader() {
        List<Integer> tried = new ArrayList<>();
        var leaders = List.of(2, 1).iterator();
        var answer = SetupWrites.call(0, leaders::next, slot -> {
            tried.add(slot);
            return switch (slot) {
                case 0 -> throw Status.UNAVAILABLE.withDescription("not the leader").asRuntimeException();
                case 2 -> throw Status.UNKNOWN.withDescription("channel closed").asRuntimeException();
                default -> "acknowledged by " + slot;
            };
        }, Duration.ofSeconds(10));
        assertEquals(new SetupWrites.Answer<>(1, "acknowledged by 1"), answer);
        assertEquals(List.of(0, 2, 1), tried);
    }

    @Test
    void aDefiniteRejectionIsNotRetried() {
        List<Integer> tried = new ArrayList<>();
        var failure = assertThrows(AssertionError.class, () -> SetupWrites.call(0, () -> 1, slot -> {
            tried.add(slot);
            throw Status.FAILED_PRECONDITION.withDescription("MUTATION_ID_CONFLICT").asRuntimeException();
        }, Duration.ofSeconds(10)));
        assertEquals(List.of(0), tried);
        assertTrue(failure.getMessage().contains("MUTATION_ID_CONFLICT"), failure.getMessage());
    }

    @Test
    void theRetriesEndWithinTheBudgetAndReportTheHistory() {
        long started = System.nanoTime();
        var failure = assertThrows(AssertionError.class, () -> SetupWrites.call(0, () -> 1, slot -> {
            throw Status.DEADLINE_EXCEEDED.asRuntimeException();
        }, Duration.ofMillis(500)));
        assertTrue(Duration.ofNanos(System.nanoTime() - started).compareTo(Duration.ofSeconds(5)) < 0);
        assertTrue(failure.getMessage().contains("budget"), failure.getMessage());
        assertTrue(failure.getMessage().contains("voter 0: Status{code=DEADLINE_EXCEEDED")
                && failure.getMessage().contains("voter 1: Status{code=DEADLINE_EXCEEDED"), failure.getMessage());
    }

    @Test
    void aLookupThatFindsNoLeaderFailsWithTheHistory() {
        var failure = assertThrows(AssertionError.class, () -> SetupWrites.call(0, () -> {
            throw new AssertionError("No eligible voter answered a committed read");
        }, slot -> {
            throw Status.UNAVAILABLE.asRuntimeException();
        }, Duration.ofSeconds(10)));
        assertTrue(failure.getMessage().contains("found no leader") && failure.getMessage().contains("voter 0"),
                failure.getMessage());
    }
}
