package io.github.hisardb.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnsafeByteOperations;

/** Between the types that programs see and those of the protocol, which they never see. */
final class Wire {
    private Wire() {}

    static ByteString of(Bytes bytes) {
        // Nobody changes the array.
        return UnsafeByteOperations.unsafeWrap(bytes.array());
    }

    static Bytes of(ByteString bytes) {
        return Bytes.own(bytes.toByteArray());
    }

    static Description of(io.github.hisardb.v1.Collection collection) {
        return switch (collection.getStrategyCase()) {
            case ORDERED -> new Description(of(collection.getId()), collection.getName(), false,
                    collection.getOrdered().getBoundsList().stream().map(Wire::of).toList(),
                    collection.getOrdered().getGroupsList());
            case HASHED -> new Description(of(collection.getId()), collection.getName(), true, java.util.List.of(),
                    java.util.stream.IntStream.range(0, collection.getHashed().getGroups()).boxed().toList());
            case STRATEGY_NOT_SET -> throw new HisarDbException("The collection " + collection.getName()
                    + " has a strategy that this version does not know", "UNKNOWN_ANSWER", false, null);
        };
    }
}
