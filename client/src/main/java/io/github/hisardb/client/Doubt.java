package io.github.hisardb.client;

/**
 * Whether something that was sent may have happened. Any attempt counts, also one of another thread that has no answer yet,
 * and a later attempt that is refused does not take the doubt away.
 */
final class Doubt {
    private int open;
    private boolean lasting;

    /** Before an attempt is sent. */
    synchronized void begin() {
        open++;
    }

    /** @param nothing whether the attempt certainly had no effect. False also if it is confirmed */
    synchronized void end(boolean nothing) {
        open--;
        lasting |= !nothing;
    }

    synchronized boolean exists() {
        return lasting || open > 0;
    }
}
