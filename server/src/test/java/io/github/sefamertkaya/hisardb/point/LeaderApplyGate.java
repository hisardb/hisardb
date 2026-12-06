package io.github.sefamertkaya.hisardb.point;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Pauses the first Put for one key after staging the write batch and before its WAL sync. */
final class LeaderApplyGate implements RocksPointStore.BeforeWrite, AutoCloseable {
    private final ByteString key;
    private final CompletableFuture<Position> entered = new CompletableFuture<>();
    private final CountDownLatch released = new CountDownLatch(1);

    record Position(long term, long index) {}

    LeaderApplyGate(ByteString key) {
        this.key = Objects.requireNonNull(key);
    }

    @Override
    public void beforeWrite(long term, long index, PointCommand command) throws IOException {
        if (!(command instanceof PointCommand.Put put) || !key.equals(put.key())
                || !entered.complete(new Position(term, index))) {
            return;
        }
        try {
            if (!released.await(30, TimeUnit.SECONDS)) {
                throw new IOException("Leader apply gate was not released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for the leader apply gate", e);
        }
    }

    Position awaitEntered(Duration timeout) throws InterruptedException, TimeoutException, ExecutionException {
        return entered.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    boolean hasEntered() {
        return entered.isDone();
    }

    void release() {
        released.countDown();
    }

    @Override
    public void close() {
        release();
    }
}
