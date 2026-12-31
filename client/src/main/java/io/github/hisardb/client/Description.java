package io.github.hisardb.client;

import java.util.List;

/**
 * What a collection is.
 *
 * @param bounds only of an ordered one: where the second and each later range begins
 * @param groups those of the ranges in key order, or all of the cluster
 */
record Description(Bytes id, String name, boolean hashed, List<Bytes> bounds, List<Integer> groups) {
    Description {
        bounds = List.copyOf(bounds);
        groups = List.copyOf(groups);
        if (groups.size() != bounds.size() + 1 && !hashed || groups.isEmpty()) {
            throw new IllegalArgumentException("The description of the collection " + name + " does not fit together");
        }
    }
}
