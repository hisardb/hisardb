package io.github.hisardb.point;

import static io.github.hisardb.point.LinearizableHistory.UNKNOWN;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.github.hisardb.point.LinearizableHistory.Kind;
import io.github.hisardb.point.LinearizableHistory.Operation;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class LinearizableHistoryTest {
    private static Operation put(String value, long start, long end) {
        return new Operation("k", Kind.PUT, value, start, end, "c");
    }

    private static Operation get(String value, long start, long end) {
        return new Operation("k", Kind.GET, value, start, end, "c");
    }

    private static Operation delete(long start, long end) {
        return new Operation("k", Kind.DELETE, null, start, end, "c");
    }

    private static boolean linearizable(Operation... history) {
        return LinearizableHistory.check(List.of(history)).isEmpty();
    }

    @Test
    void acceptsWhatARegisterCanDo() {
        assertTrue(linearizable());
        assertTrue(linearizable(get(null, 1, 2), put("a", 3, 4), get("a", 5, 6), delete(7, 8), get(null, 9, 10)));
        assertTrue(linearizable(put("a", 1, 10), get("a", 2, 3), get("a", 4, 5)), "seen before its answer");
        assertTrue(linearizable(put("a", 1, 2), put("b", 3, 10), get("a", 4, 5), get("b", 6, 7)));
        assertTrue(linearizable(put("a", 1, 2), get(null, 2, 3)), "one ends when the other starts");
    }

    @Test
    void findsAStaleReadALostWriteAndADoubledWrite() {
        assertFalse(linearizable(put("a", 1, 2), put("b", 3, 4), get("a", 5, 6)), "a stale read");
        assertFalse(linearizable(put("a", 1, 10), get("a", 2, 3), get(null, 4, 5)), "a value that goes away again");
        assertFalse(linearizable(put("a", 1, 2), get(null, 3, 4)), "a lost write");
        assertFalse(linearizable(put("a", 1, 2), put("b", 3, 4), get("b", 5, 6), get("a", 7, 8)), "a doubled write");
        assertFalse(linearizable(put("a", 1, 2), delete(3, 4), get("a", 5, 6)), "a delete undone");
        assertFalse(linearizable(get("b", 5, 6)), "a value that nobody wrote");
        assertFalse(linearizable(get("a", 1, 2), put("a", 3, 4)), "a value before its write");
    }

    @Test
    void aMutationWithoutAnOutcomeMayHappenOnceOrNever() {
        assertTrue(linearizable(put("a", 1, 2), put("b", 3, UNKNOWN), get("a", 5, 6), get("b", 100, 101)));
        assertTrue(linearizable(put("a", 1, 2), put("b", 3, UNKNOWN), get("a", 5, 6)));
        assertTrue(linearizable(put("a", 1, 2), delete(3, UNKNOWN), get("a", 5, 6), get(null, 7, 8)));
        assertFalse(linearizable(put("a", 1, 2), delete(3, UNKNOWN), get(null, 5, 6), get("a", 7, 8)));
        assertFalse(linearizable(put("a", 1, 2), put("b", 3, UNKNOWN), get("b", 5, 6), put("c", 7, 8), get("b", 9, 10)));
        assertFalse(linearizable(get("b", 1, 2), put("b", 3, UNKNOWN)), "not before its start");
        assertTrue(linearizable(get("nobody wrote this", 1, UNKNOWN)), "an unanswered read says nothing");
    }

    @Test
    void namesTheKeyAndTheOperation() {
        var violation = LinearizableHistory.check(List.of(put("a", 1, 2),
                new Operation("other", Kind.PUT, "x", 1, 2, "c"), new Operation("other", Kind.GET, null, 3, 4, "d")))
                .orElseThrow();
        assertEquals("other", violation.key());
        assertEquals("d", violation.stuck().client());
        assertTrue(violation.toString().contains("d GET other absent"), violation::toString);
        assertThrows(IllegalArgumentException.class, () -> linearizable(put("a", 1, 2), put("a", 3, 4)));
    }

    /** Every small history gets the answer of a search that tries every order and every set of unanswered mutations. */
    @Test
    void agreesWithAnExhaustiveSearch() {
        var random = new Random(20261223);
        int accepted = 0;
        int rejected = 0;
        for (int round = 0; round < 40_000; round++) {
            var history = new ArrayList<Operation>();
            int size = 1 + random.nextInt(7);
            var values = new ArrayList<String>();
            values.add(null);
            for (int i = 0; i < size; i++) {
                long start = random.nextInt(12);
                long end = random.nextInt(4) == 0 ? UNKNOWN : start + random.nextInt(6);
                history.add(switch (random.nextInt(5)) {
                    case 0, 1 -> {
                        values.add("v" + i);
                        yield put("v" + i, start, end);
                    }
                    case 2 -> delete(start, end);
                    default -> get(values.get(random.nextInt(values.size())), start, start + random.nextInt(6));
                });
            }
            boolean expected = exhaustive(history);
            assertEquals(expected, LinearizableHistory.check(history).isEmpty(), history::toString);
            if (expected) {
                accepted++;
            } else {
                rejected++;
            }
        }
        assertTrue(accepted > 5_000 && rejected > 5_000, accepted + " accepted, " + rejected + " rejected");
    }

    /** While no voter leads, every client gives up on one mutation after the other. */
    @Test
    void decidesAHistoryWithManyUnansweredMutations() {
        var history = new ArrayList<Operation>();
        for (int i = 0; i < 120; i++) {
            history.add(i % 3 == 0 ? put("lost" + i, 10 + i, UNKNOWN) : delete(10 + i, UNKNOWN));
        }
        history.add(put("a", 1, 2));
        for (int i = 0; i < 60; i++) {
            history.add(put("v" + i, 200 + 10 * i, 212 + 10 * i));
            history.add(get(i % 7 == 0 ? null : "v" + i, 213 + 10 * i, 214 + 10 * i));
        }
        history.add(get("lost0", 900, 901));
        assertTrue(LinearizableHistory.check(history).isEmpty());
        history.add(get("lost0", 902, 903));
        assertTrue(LinearizableHistory.check(history).isEmpty());
        history.add(get("v59", 904, 905));
        assertFalse(LinearizableHistory.check(history).isEmpty(), "a value that comes back");
    }

    private static boolean exhaustive(List<Operation> history) {
        var unknown = history.stream().filter(operation -> !operation.known()).toList();
        for (int chosen = 0; chosen < 1 << unknown.size(); chosen++) {
            var operations = new ArrayList<PointHistory.Operation>();
            for (var operation : history) {
                int index = unknown.indexOf(operation);
                if (index < 0 || (chosen >> index & 1) == 1) {
                    operations.add(new PointHistory.Operation(PointHistory.Kind.valueOf(operation.kind().name()),
                            operation.value() == null ? null : ByteString.copyFromUtf8(operation.value()),
                            operation.start(), operation.end()));
                }
            }
            if (PointHistory.isLinearizable(operations)) {
                return true;
            }
        }
        return false;
    }

    /** Eight clients on one key with unanswered mutations, far more than a run puts on a key. */
    @Test
    void checksALongHistoryQuicklyAndFindsOneChangedRead() {
        var random = new Random(7);
        var history = new ArrayList<Operation>();
        String state = null;
        long[] free = new long[8];
        for (int i = 0; i < 20_000; i++) {
            // Operation i takes effect at time 10 i, somewhere inside its interval.
            int client = random.nextInt(free.length);
            long effect = 10L * i + 5;
            if (free[client] >= effect) {
                continue;
            }
            long start = Math.max(free[client] + 1, effect - random.nextInt(60));
            long end = effect + random.nextInt(60);
            free[client] = end;
            int kind = random.nextInt(10);
            if (kind < 4) {
                boolean answered = random.nextInt(50) != 0;
                boolean happens = answered || random.nextBoolean();
                history.add(put("v" + i, start, answered ? end : UNKNOWN));
                state = happens ? "v" + i : state;
            } else if (kind == 4) {
                history.add(delete(start, end));
                state = null;
            } else {
                history.add(get(state, start, end));
            }
        }
        Assertions.assertTimeout(Duration.ofSeconds(20), () -> assertTrue(LinearizableHistory.check(history).isEmpty()));
        int changed = history.size() / 2;
        while (history.get(changed).kind() != Kind.GET || history.get(changed).value() == null) {
            changed++;
        }
        var read = history.get(changed);
        String old = history.stream().filter(operation -> operation.kind() == Kind.PUT && operation.known())
                .findFirst().orElseThrow().value();
        history.set(changed, get(old, read.start(), read.end()));
        Assertions.assertTimeout(Duration.ofSeconds(20),
                () -> assertFalse(LinearizableHistory.check(history).isEmpty(), "an old value in the middle"));
    }
}
