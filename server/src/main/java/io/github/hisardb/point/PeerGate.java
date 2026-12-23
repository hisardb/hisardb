package io.github.hisardb.point;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.thirdparty.io.grpc.ForwardingServerCall.SimpleForwardingServerCall;
import org.apache.ratis.thirdparty.io.grpc.Metadata;
import org.apache.ratis.thirdparty.io.grpc.ServerCall;
import org.apache.ratis.thirdparty.io.grpc.Status;

/**
 * Counts the peer messages that one division instance handles now, and ends them for good when the instance retires
 * (ADR 0003 decision 6, M2-00).
 *
 * <p>Ratis 3.2.1 checks the life cycle of a division before it takes the server's monitor for an installation
 * notification, and then persists the term under the monitor. A handler that passed the check can therefore write
 * {@code raft-meta} after the division closed. In a process that ends this is harmless. In a process that goes on, it
 * could undo a vote of the next instance. So no next instance starts before every handler has left this gate.
 */
final class PeerGate {
    private final Set<GuardedCall<?, ?>> calls = new HashSet<>();
    private boolean open;
    private boolean retired;
    private int inside;

    PeerGate(boolean open) {
        this.open = open;
    }

    /** Lets messages through. Does nothing once the gate is shut. */
    synchronized void open() {
        open = !retired;
    }

    /** Enters the gate for one message. Every {@code true} needs one {@link #leave()}. */
    synchronized boolean enter(GuardedCall<?, ?> call) {
        if (!open) {
            return false;
        }
        calls.add(call);
        inside++;
        return true;
    }

    synchronized void leave() {
        inside--;
        if (inside == 0) {
            notifyAll();
        }
    }

    /** The call ended: nothing has to close it any more. */
    synchronized void forget(GuardedCall<?, ?> call) {
        calls.remove(call);
    }

    /**
     * Refuses every later message and closes the calls that reached this instance. A stream must not outlive it: Ratis
     * answers the messages of a stream in order, and a message whose division is gone may never be answered.
     */
    void shut() {
        Set<GuardedCall<?, ?>> ending;
        synchronized (this) {
            open = false;
            retired = true;
            ending = new HashSet<>(calls);
            calls.clear();
        }
        for (var call : ending) {
            call.close(Status.UNAVAILABLE.withDescription("The Raft division is restarting"), new Metadata());
        }
    }

    synchronized boolean isShut() {
        return retired;
    }

    /** Waits until no message is inside a shut gate. Returns false at {@code until} ({@link System#nanoTime()}). */
    synchronized boolean awaitEmpty(long until) throws InterruptedException {
        while (inside > 0) {
            long left = until - System.nanoTime();
            if (left <= 0) {
                return false;
            }
            TimeUnit.NANOSECONDS.timedWait(this, left);
        }
        return true;
    }

    /** A call that another thread may close: gRPC calls are not safe for use by several threads. */
    static final class GuardedCall<Req, Resp> extends SimpleForwardingServerCall<Req, Resp> {
        private boolean closed;

        GuardedCall(ServerCall<Req, Resp> call) {
            super(call);
        }

        @Override
        public synchronized void sendHeaders(Metadata headers) {
            if (!closed) {
                super.sendHeaders(headers);
            }
        }

        @Override
        public synchronized void sendMessage(Resp message) {
            // The handler of a call closed by the gate may still answer. Nobody waits for that answer.
            if (!closed) {
                super.sendMessage(message);
            }
        }

        @Override
        public synchronized void close(Status status, Metadata trailers) {
            if (!closed) {
                closed = true;
                super.close(status, trailers);
            }
        }
    }
}
