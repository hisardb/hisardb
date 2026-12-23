package io.github.hisardb.point;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Checks a history of Get, Put and Delete for linearizability (M2-03). Linearizability is compositional, so each key is
 * checked on its own, as a register that starts absent. The search is the one of Wing and Gong with Lowe's memory of
 * visited configurations (G. Lowe, "Testing for linearizability", 2017), as Porcupine and Knossos use it.
 *
 * <p>A mutation without a known outcome may take effect at any time after its start, or never. A Get without an answer
 * says nothing. Every Put of a key must have a value of its own: a Get then names the Put that it saw, so that a write
 * which is applied twice shows as an old value.
 */
final class LinearizableHistory {
    enum Kind { PUT, GET, DELETE }

    /** The end of an operation whose outcome nobody knows. */
    static final long UNKNOWN = Long.MAX_VALUE;

    /**
     * One operation as its client saw it. {@code value} is what a Put wrote or what a Get returned, null for absent.
     * Operations of which one ends when the other starts count as concurrent.
     */
    record Operation(String key, Kind kind, String value, long start, long end, String client) {
        Operation {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(kind, "kind");
            if (start > end || kind == Kind.PUT && value == null || kind == Kind.DELETE && value != null) {
                throw new IllegalArgumentException("Invalid operation");
            }
        }

        boolean known() {
            return end != UNKNOWN;
        }

        @Override
        public String toString() {
            return "[" + start + ", " + (known() ? end : "?") + "] " + client + " " + kind + " " + key
                    + (kind == Kind.DELETE ? "" : " " + (value == null ? "absent" : value));
        }
    }

    /** The key whose history has no order, and the longest part of it that has one. */
    record Violation(String key, List<Operation> history, List<Operation> ordered, Operation stuck) {
        @Override
        public String toString() {
            var text = new StringBuilder("The history of key " + key + " is not linearizable: no order of its "
                    + history.size() + " operations explains " + stuck + "\nThe longest order found, from its end:");
            ordered.reversed().stream().limit(12).forEach(operation -> text.append("\n  ").append(operation));
            text.append("\nOperations that overlap or follow it:");
            history.stream().filter(operation -> operation.end() >= stuck.start()).limit(12)
                    .forEach(operation -> text.append("\n  ").append(operation));
            return text.toString();
        }
    }

    /** Too many configurations to decide. This is neither a pass nor a violation. */
    static final class Undecided extends RuntimeException {
        Undecided(String key, int operations, long configurations) {
            super("Key " + key + " with " + operations + " operations is undecided after " + configurations
                    + " configurations");
        }
    }

    static final long MAX_CONFIGURATIONS = 5_000_000;

    private LinearizableHistory() {}

    /** The first key without an order, or nothing if the whole history is linearizable. */
    static Optional<Violation> check(List<Operation> history) {
        var keys = new LinkedHashMap<String, List<Operation>>();
        for (var operation : history) {
            keys.computeIfAbsent(operation.key(), key -> new ArrayList<>()).add(operation);
        }
        for (var key : keys.entrySet()) {
            var violation = checkKey(key.getKey(), key.getValue());
            if (violation.isPresent()) {
                return violation;
            }
        }
        return Optional.empty();
    }

    private static Optional<Violation> checkKey(String key, List<Operation> history) {
        var values = new HashMap<String, Integer>();
        var read = new HashSet<String>();
        for (var operation : history) {
            if (operation.kind() == Kind.PUT && values.putIfAbsent(operation.value(), values.size() + 1) != null) {
                throw new IllegalArgumentException("Two Puts of key " + key + " write " + operation.value());
            }
            if (operation.kind() == Kind.GET && operation.known() && operation.value() != null) {
                read.add(operation.value());
            }
        }
        for (var operation : history) {
            if (operation.kind() == Kind.GET && operation.known() && operation.value() != null
                    && !values.containsKey(operation.value())) {
                return Optional.of(new Violation(key, history, List.of(), operation));
            }
        }
        // An unanswered Put that no Get saw changes nothing that anybody saw: taking it out of an order leaves an order.
        // Without this each such Put doubles the search.
        var operations = history.stream().filter(operation -> operation.known()
                || operation.kind() == Kind.DELETE || operation.kind() == Kind.PUT && read.contains(operation.value()))
                .sorted(Comparator.comparingLong(Operation::start)).toArray(Operation[]::new);
        return search(key, history, operations, values);
    }

    /** The start or the end of an operation in the list of what is not ordered yet. */
    private static final class Event {
        final int operation;
        final Event end;
        Event previous;
        Event next;

        Event(int operation, Event end) {
            this.operation = operation;
            this.end = end;
        }
    }

    private record Configuration(BitSet ordered, int state) {}

    /**
     * Three choices need no second try, since every order can be turned into one that takes them:
     * a Get that sees the present value comes next, because it changes nothing; of the Deletes without an outcome the
     * one that started first is used first, because they differ in nothing else and none of them ever ends; and such a
     * Delete is not used while the key is absent. Without them a few unanswered Deletes make the search explode.
     */
    private static Optional<Violation> search(String key, List<Operation> history, Operation[] operations,
            Map<String, Integer> values) {
        Event head = events(operations);
        int remaining = (int) Arrays.stream(operations).filter(Operation::known).count();
        var ordered = new BitSet(operations.length);
        Set<Configuration> visited = new HashSet<>();
        var starts = new ArrayList<Event>();
        var states = new ArrayList<Integer>();
        int state = 0;
        List<Operation> longest = List.of();
        Operation stuck = null;
        Event event = head.next;
        boolean arrived = true;
        while (true) {
            if (arrived) {
                for (Event get = matchingGet(head, operations, values, state); get != null;
                        get = matchingGet(head, operations, values, state)) {
                    ordered.set(get.operation);
                    starts.add(get);
                    states.add(state);
                    remove(get);
                    remove(get.end);
                    remaining--;
                }
                event = head.next;
                arrived = false;
            }
            if (remaining == 0) {
                return Optional.empty();
            }
            Operation operation = operations[event.operation];
            boolean start = event.end != null || !operation.known();
            if (start) {
                if (operation.kind() != Kind.GET && (operation.known() || operation.kind() == Kind.PUT
                        || state != 0 && firstUnansweredDelete(head, operations) == event)) {
                    int next = operation.value() == null ? 0 : values.get(operation.value());
                    ordered.set(event.operation);
                    if (visited.add(new Configuration((BitSet) ordered.clone(), next))) {
                        if (visited.size() > MAX_CONFIGURATIONS) {
                            throw new Undecided(key, operations.length, visited.size());
                        }
                        starts.add(event);
                        states.add(state);
                        state = next;
                        remove(event);
                        if (event.end != null) {
                            remove(event.end);
                            remaining--;
                        }
                        arrived = true;
                        continue;
                    }
                    ordered.clear(event.operation);
                }
                event = event.next;
            } else {
                // This operation has ended, so it must come before whatever starts later: undo the last choice.
                if (stuck == null || starts.size() > longest.size()) {
                    longest = starts.stream().map(each -> operations[each.operation]).toList();
                    stuck = operation;
                }
                Event last;
                do {
                    if (starts.isEmpty()) {
                        return Optional.of(new Violation(key, history, longest, stuck));
                    }
                    last = starts.removeLast();
                    state = states.removeLast();
                    ordered.clear(last.operation);
                    if (last.end != null) {
                        insert(last.end);
                        remaining++;
                    }
                    insert(last);
                } while (operations[last.operation].kind() == Kind.GET);
                event = last.next;
            }
        }
    }

    /** A Get that may come next and saw {@code state}, or null. */
    private static Event matchingGet(Event head, Operation[] operations, Map<String, Integer> values, int state) {
        for (Event event = head.next; event != null; event = event.next) {
            Operation operation = operations[event.operation];
            if (event.end == null && operation.known()) {
                return null;
            }
            if (operation.kind() == Kind.GET
                    && (operation.value() == null ? 0 : values.get(operation.value())) == state) {
                return event;
            }
        }
        return null;
    }

    private static Event firstUnansweredDelete(Event head, Operation[] operations) {
        Event event = head.next;
        while (operations[event.operation].known() || operations[event.operation].kind() != Kind.DELETE) {
            event = event.next;
        }
        return event;
    }

    /** Every start and every known end in the order of time, starts first where the times are equal. */
    private static Event events(Operation[] operations) {
        record Timed(long time, boolean end, Event event) {}
        var timed = new ArrayList<Timed>();
        for (int i = 0; i < operations.length; i++) {
            Event end = null;
            if (operations[i].known()) {
                end = new Event(i, null);
                timed.add(new Timed(operations[i].end(), true, end));
            }
            timed.add(new Timed(operations[i].start(), false, new Event(i, end)));
        }
        timed.sort(Comparator.comparingLong(Timed::time).thenComparing(Timed::end));
        var head = new Event(-1, null);
        Event last = head;
        for (var each : timed) {
            last.next = each.event();
            each.event().previous = last;
            last = each.event();
        }
        return head;
    }

    private static void remove(Event event) {
        event.previous.next = event.next;
        if (event.next != null) {
            event.next.previous = event.previous;
        }
    }

    /** Undoes {@link #remove}. The events must come back in the reverse order of their removal. */
    private static void insert(Event event) {
        event.previous.next = event;
        if (event.next != null) {
            event.next.previous = event;
        }
    }
}
