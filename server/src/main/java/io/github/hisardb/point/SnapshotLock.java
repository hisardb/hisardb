package io.github.hisardb.point;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/** The snapshot lock of a voter. Unlike a monitor it can be tried, by a thread that must not wait for this voter. */
final class SnapshotLock {
    /** Gives the lock back. */
    interface Held extends AutoCloseable {
        @Override
        void close();
    }

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();

    Held hold() {
        lock.lock();
        return lock::unlock;
    }

    /** Null if another thread keeps the lock for {@code millis}. */
    Held tryHold(long millis) throws InterruptedException {
        return lock.tryLock(millis, TimeUnit.MILLISECONDS) ? lock::unlock : null;
    }

    /** Waits for {@link #changed} for at most {@code millis}. The caller holds the lock and looks again. */
    void await(long millis) throws InterruptedException {
        changed.await(millis, TimeUnit.MILLISECONDS);
    }

    void changed() {
        changed.signalAll();
    }
}
