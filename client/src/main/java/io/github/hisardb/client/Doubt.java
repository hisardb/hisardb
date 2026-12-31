package io.github.hisardb.client;

/**
 * Whether something that is sent may have happened, or may still happen. A call that goes on counts, also while it waits
 * between two attempts, and a later attempt that is refused does not take the doubt away.
 */
final class Doubt {
    private int calls;
    private boolean lasting;

    /** A call begins to send it. */
    synchronized void begin() {
        calls++;
    }

    /** The call sends it no more. */
    synchronized void end() {
        calls--;
    }

    /** An attempt has succeeded, or nobody knows what it did. */
    synchronized void remains() {
        lasting = true;
    }

    /** For a call that has not ended and has no attempt open. */
    synchronized boolean existsForCaller() {
        return lasting || calls > 1;
    }
}
