package io.github.hisardb.client;

/** A request ended without its answer. */
public final class HisarDbException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final String reason;
    private final boolean outcomeUnknown;

    HisarDbException(String message, String reason, boolean outcomeUnknown, Throwable cause) {
        super(message, cause);
        this.reason = reason;
        this.outcomeUnknown = outcomeUnknown;
    }

    /**
     * The last reason that a node gave, such as {@code COLLECTION_UNKNOWN}, or the name of the gRPC status if none gave one.
     * It is for programs, and the message is for people.
     */
    public String reason() {
        return reason;
    }

    /**
     * Whether the write or the creation may have happened, or may still happen. For a {@link Mutation} it covers every time
     * that this object was sent, and for a creation only this call. Both can be sent again. Always false for reads.
     */
    public boolean outcomeUnknown() {
        return outcomeUnknown;
    }
}
