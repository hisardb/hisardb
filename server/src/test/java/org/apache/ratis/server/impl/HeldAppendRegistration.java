package org.apache.ratis.server.impl;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.ratis.server.RaftServer;

/**
 * Holds one AppendEntries request of a follower where it registers its entries, so that a test decides which request
 * goes first (M1-25). It replaces the follower's index registry, which only this package can reach.
 */
public final class HeldAppendRegistration extends ServerImplUtils.NavigableIndices {
    /** Where the next request with entries is held. */
    public enum At {
        /** It passed the checks against the term and the log, and has registered nothing. */
        BEFORE,
        /** It is registered, and its write is not queued yet. */
        AFTER
    }

    private final At at;
    private final AtomicBoolean hold = new AtomicBoolean(true);
    private final CountDownLatch held = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);

    private HeldAppendRegistration(At at) {
        this.at = at;
    }

    public static HeldAppendRegistration install(RaftServer.Division follower, At at)
            throws ReflectiveOperationException {
        var registry = new HeldAppendRegistration(at);
        var field = RaftServerImpl.class.getDeclaredField("appendLogTermIndices");
        field.setAccessible(true);
        field.set(follower, registry);
        return registry;
    }

    public boolean awaitHeld() throws InterruptedException {
        return held.await(20, TimeUnit.SECONDS);
    }

    public void release() {
        release.countDown();
    }

    @Override
    boolean append(List<ServerImplUtils.ConsecutiveIndices> indices) {
        boolean chosen = hold.getAndSet(false);
        if (chosen && at == At.BEFORE) {
            pause();
        }
        boolean added = super.append(indices);
        if (chosen && at == At.AFTER) {
            pause();
        }
        return added;
    }

    private void pause() {
        held.countDown();
        try {
            if (!release.await(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("The held request was never released");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
    }
}
