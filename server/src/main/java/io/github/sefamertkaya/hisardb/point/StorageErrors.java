package io.github.sefamertkaya.hisardb.point;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import org.rocksdb.RocksDBException;
import org.rocksdb.Status;

/**
 * Classifies failures by ADR 0007: a verified I/O error of the local storage fails stop, with no retry.
 *
 * <p>Java exposes no errno, so a failure counts only if a local file or RocksDB operation reported the C library's text
 * for EIO: {@value #EIO} (glibc and macOS) or {@value #EIO_MUSL} (musl). That is an {@link IOException} whose message
 * carries it, or a {@link RocksDBException} with an {@code IOError} status, other than out of space, whose message
 * carries it. RocksDB's own prefix, {@code IO error:}, is not such a text.
 * The check follows causes and suppressed failures, so an EIO met while cleaning up after another failure counts too.
 *
 * <p>A cause chain that passed through gRPC came from a peer or the network, not from this node's storage: no message
 * on it counts, and a transfer failure is retried as before. Out of space ({@code ENOSPC}) follows ADR 0006, and any
 * other failure keeps the handling of its path.
 */
final class StorageErrors {
    /** {@code strerror(EIO)} in glibc and macOS. */
    static final String EIO = "Input/output error";
    /** {@code strerror(EIO)} in musl. */
    static final String EIO_MUSL = "I/O error";

    private StorageErrors() {}

    static boolean isVerifiedIoError(Throwable failure) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        var starts = new ArrayDeque<Throwable>();
        if (failure != null) {
            starts.push(failure);
        }
        while (!starts.isEmpty()) {
            List<Throwable> chain = new ArrayList<>();
            for (Throwable link = starts.pop(); link != null && seen.add(link); link = link.getCause()) {
                chain.add(link);
            }
            boolean remote = chain.stream().anyMatch(StorageErrors::isRemote);
            for (Throwable link : chain) {
                if (!remote && reportsEio(link)) {
                    return true;
                }
                for (Throwable suppressed : link.getSuppressed()) {
                    starts.push(suppressed);
                }
            }
        }
        return false;
    }

    private static boolean isRemote(Throwable link) {
        return link instanceof io.grpc.StatusRuntimeException || link instanceof io.grpc.StatusException;
    }

    private static boolean reportsEio(Throwable link) {
        if (link instanceof RocksDBException rocks) {
            Status status = rocks.getStatus();
            if (status != null && (status.getCode() != Status.Code.IOError
                    || status.getSubCode() == Status.SubCode.NoSpace)) {
                return false;
            }
            return contains(rocks.getMessage());
        }
        return link instanceof IOException && contains(link.getMessage());
    }

    private static boolean contains(String message) {
        return message != null && (message.contains(EIO) || message.contains(EIO_MUSL));
    }
}
