package io.github.sefamertkaya.hisardb.point;

import com.google.protobuf.ByteString;
import java.util.List;
import java.util.Objects;

/** Checks a short successful single-key history against an initially absent key. */
final class PointHistory {
    private static final int MAX_OPERATIONS = 8;

    enum Kind { PUT, GET, DELETE }

    record Operation(Kind kind, ByteString value, long start, long end) {
        Operation {
            Objects.requireNonNull(kind, "kind");
            if (start > end) {
                throw new IllegalArgumentException("Operation must end at or after its start");
            }
            if (kind == Kind.PUT && value == null) {
                throw new IllegalArgumentException("Put requires a value");
            }
            if (kind == Kind.DELETE && value != null) {
                throw new IllegalArgumentException("Delete has no value");
            }
        }
    }

    private PointHistory() {}

    static boolean isLinearizable(List<Operation> operations) {
        if (operations.size() > MAX_OPERATIONS) {
            throw new IllegalArgumentException("Point history exceeds " + MAX_OPERATIONS + " operations");
        }
        List<Operation> history = List.copyOf(operations);
        int[] predecessors = new int[history.size()];
        for (int current = 0; current < history.size(); current++) {
            for (int possiblePredecessor = 0; possiblePredecessor < history.size(); possiblePredecessor++) {
                if (history.get(possiblePredecessor).end() < history.get(current).start()) {
                    predecessors[current] |= 1 << possiblePredecessor;
                }
            }
        }
        int remaining = (1 << history.size()) - 1;
        return search(history, predecessors, remaining, null);
    }

    private static boolean search(List<Operation> operations, int[] predecessors, int remaining, ByteString value) {
        if (remaining == 0) {
            return true;
        }
        for (int index = 0; index < operations.size(); index++) {
            int bit = 1 << index;
            if ((remaining & bit) == 0 || (remaining & predecessors[index]) != 0) {
                continue;
            }
            Operation operation = operations.get(index);
            if (operation.kind() == Kind.GET && !Objects.equals(value, operation.value())) {
                continue;
            }
            ByteString next = switch (operation.kind()) {
                case PUT -> operation.value();
                case GET -> value;
                case DELETE -> null;
            };
            if (search(operations, predecessors, remaining & ~bit, next)) {
                return true;
            }
        }
        return false;
    }
}
