package io.github.hisardb.point;

import java.util.Objects;

/**
 * The place of a snapshot round in the one order that all groups use (ADR 0013 decision 4). A round has the lowest
 * number of its scans. {@code numberedBy} is the node that gave this number, and it decides between equal ones. The
 * coordinator that runs the round and the ID of its start come last, so that two rounds are never equal.
 */
record RoundOrder(long number, String numberedBy, String coordinator, long start) implements Comparable<RoundOrder> {
    RoundOrder {
        Objects.requireNonNull(numberedBy, "numberedBy");
        Objects.requireNonNull(coordinator, "coordinator");
        if (number < 1) {
            throw new IllegalArgumentException("A round has a positive number");
        }
    }

    @Override
    public int compareTo(RoundOrder other) {
        int order = Long.compare(number, other.number);
        order = order != 0 ? order : numberedBy.compareTo(other.numberedBy);
        order = order != 0 ? order : coordinator.compareTo(other.coordinator);
        return order != 0 ? order : Long.compare(start, other.start);
    }
}
