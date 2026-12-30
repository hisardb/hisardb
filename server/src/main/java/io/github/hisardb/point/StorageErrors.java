package io.github.hisardb.point;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileLockInterruptionException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import org.rocksdb.RocksDBException;
import org.rocksdb.Status;

/**
 * Classifies failures by ADR 0007: an I/O error of a local storage operation fails stop, with no retry, unless an
 * explicit exception below applies.
 *
 * <p>Each cause chain is classified by its origin, the last link. A link that passed through gRPC makes the chain a
 * {@link Kind#TRANSFER}. A link that reports a closed, fenced or unavailable component ({@link Kind#STATE}) makes the
 * chain a report of a condition that was handled when it arose. Otherwise the origin decides:
 * <ul>
 *   <li>a {@link Classified} failure that HisarDB raised has the kind it declares;
 *   <li>a {@link RocksDBException} is classified by its status code: {@code IOError} with the {@code NoSpace} subcode
 *       is {@link Kind#OUT_OF_SPACE}, any other {@code IOError}, {@code Undefined} or a missing status is
 *       {@link Kind#IO_ERROR},
 *       {@code Corruption} is {@link Kind#CORRUPTION}, {@code ShutdownInProgress}, {@code Busy}, {@code TryAgain},
 *       {@code TimedOut} and {@code Aborted} are {@link Kind#STATE}, and every other code is {@link Kind#VALIDATION};
 *   <li>an interruption, a closed channel or a Ratis {@code RaftException} is {@link Kind#STATE};
 *   <li>any other {@link IOException} came from the JDK's file system code and is {@link Kind#IO_ERROR}, unless it
 *       reports {@value #ENOSPC}, which is {@link Kind#OUT_OF_SPACE};
 *   <li>anything else, such as a runtime exception, is {@link Kind#VALIDATION}.
 * </ul>
 * A failure with suppressed failures takes the most severe kind among all its chains, so an I/O error met while
 * cleaning up after another failure counts. Failures suppressed below a state report are not followed: they belong to
 * the failure that was handled when it arose.
 *
 * <p>Java exposes no errno. RocksDB's status code and the JDK's exception type carry the classification, with one
 * exception: the JDK reports out of space only through the C library's text, which is the same in glibc, musl and
 * macOS. A text that is not recognized classifies the failure as an I/O error, so the check can only fail stop.
 */
final class StorageErrors {
    /** {@code strerror(ENOSPC)} in glibc, musl and macOS. */
    static final String ENOSPC = "No space left on device";

    /** What a failure means for its path, most severe first. */
    enum Kind {
        /** A local storage operation failed: fail stop (ADR 0007). */
        IO_ERROR,
        /** RocksDB found damaged data by its own checksums. */
        CORRUPTION,
        /** The local volume is out of space: ADR 0006. */
        OUT_OF_SPACE,
        /** A peer or the network failed, or a peer sent data that does not match what it announced. */
        TRANSFER,
        /** A check of content, identity, limits or invariants failed. The device answered. */
        VALIDATION,
        /** A component is closing, fenced, busy or was interrupted. */
        STATE
    }

    /** A failure that HisarDB raises itself and whose kind it declares. */
    interface Classified {
        Kind kind();
    }

    /** A HisarDB check of content, identity, limits or invariants failed. */
    static class CheckFailed extends IOException implements Classified {
        CheckFailed(String message) {
            super(message);
        }

        CheckFailed(String message, Throwable cause) {
            super(message, cause);
        }

        @Override
        public Kind kind() {
            return Kind.VALIDATION;
        }
    }

    /** A peer refused or broke a transfer, or sent data that does not match what it announced. */
    static final class TransferFailed extends IOException implements Classified {
        TransferFailed(String message) {
            super(message);
        }

        TransferFailed(String message, Throwable cause) {
            super(message, cause);
        }

        @Override
        public Kind kind() {
            return Kind.TRANSFER;
        }
    }

    /**
     * A table's bytes differ from the checksum RocksDB recorded when it wrote the table (ADR 0009 decision B4). The
     * live store shares the damaged inode, so the voter fails stop (ADR 0008 class A).
     */
    static final class Damaged extends IOException implements Classified {
        Damaged(String message) {
            super(message);
        }

        @Override
        public Kind kind() {
            return Kind.CORRUPTION;
        }
    }

    /**
     * The published base's content is damaged (ADR 0011 decision 2): a pointer or manifest that fails its digest, a
     * pointer that names a missing image or does not match it, or image files that differ from the manifest's
     * inventory. Raised only at those checks. A voter rebuilds its base from a peer on this failure alone.
     */
    static final class BaseDamaged extends IOException implements Classified {
        /** The files whose content is wrong, with the stamps that they had. Empty if the damage is of another kind. */
        final transient java.util.Map<String, CheckpointStage.Stamp> files;

        BaseDamaged(String message) {
            this(message, java.util.Map.of());
        }

        BaseDamaged(String message, java.util.Map<String, CheckpointStage.Stamp> files) {
            super(message);
            this.files = java.util.Map.copyOf(files);
        }

        @Override
        public Kind kind() {
            return Kind.VALIDATION;
        }
    }

    /**
     * A file of an image could not be read. The cause decides the kind, so this is an I/O error as every other one. Only
     * the read before a group ends handles it in its own way (ADR 0007, exception of M2B-07).
     */
    static final class Unreadable extends IOException {
        final transient String file;
        /** What the file looked like before the read, or null if not even that is known. */
        final transient CheckpointStage.Stamp stamp;

        Unreadable(String file, CheckpointStage.Stamp stamp, IOException cause) {
            super("Cannot read " + file + ": " + cause, cause);
            this.file = file;
            this.stamp = stamp;
        }
    }

    /** Whether a {@link Damaged} failure is anywhere in the cause chain or among the suppressed failures. */
    static boolean isDamaged(Throwable failure) {
        var seen = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
        var pending = new ArrayDeque<Throwable>();
        if (failure != null) {
            pending.push(failure);
        }
        while (!pending.isEmpty()) {
            Throwable link = pending.pop();
            if (!seen.add(link)) {
                continue;
            }
            if (link instanceof Damaged) {
                return true;
            }
            if (link.getCause() != null) {
                pending.push(link.getCause());
            }
            for (Throwable suppressed : link.getSuppressed()) {
                pending.push(suppressed);
            }
        }
        return false;
    }

    /** A component is closed or fenced. Its cause, if any, was handled when it arose. */
    static final class Inactive extends IOException implements Classified {
        Inactive(String message) {
            super(message);
        }

        Inactive(String message, Throwable cause) {
            super(message, cause);
        }

        @Override
        public Kind kind() {
            return Kind.STATE;
        }
    }

    private StorageErrors() {}

    /** Whether the failure is an I/O error of the local storage, which fails stop. False for null. */
    static boolean isIoError(Throwable failure) {
        return failure != null && classify(failure) == Kind.IO_ERROR;
    }

    static Kind classify(Throwable failure) {
        java.util.Objects.requireNonNull(failure, "failure");
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        var starts = new ArrayDeque<Throwable>();
        starts.push(failure);
        Kind worst = null;
        while (!starts.isEmpty()) {
            List<Throwable> chain = new ArrayList<>();
            Throwable link = starts.pop();
            for (; link != null && seen.add(link); link = link.getCause()) {
                chain.add(link);
            }
            if (chain.isEmpty()) {
                continue;
            }
            // A chain cut short by a link already seen has no origin of its own: the rest was classified already.
            if (link == null) {
                Kind kind = chainKind(chain);
                if (worst == null || kind.ordinal() < worst.ordinal()) {
                    worst = kind;
                }
            }
            // Failures suppressed below a state report belong to the failure that was handled when it arose.
            for (Throwable member : chain) {
                for (Throwable suppressed : member.getSuppressed()) {
                    starts.push(suppressed);
                }
                if (member instanceof Classified c && c.kind() == Kind.STATE) {
                    break;
                }
            }
        }
        return worst == null ? Kind.STATE : worst;
    }

    private static Kind chainKind(List<Throwable> chain) {
        if (chain.stream().anyMatch(StorageErrors::isRemote)) {
            return Kind.TRANSFER;
        }
        if (chain.stream().anyMatch(link -> link instanceof Classified c && c.kind() == Kind.STATE)) {
            return Kind.STATE;
        }
        return originKind(chain.getLast());
    }

    private static boolean isRemote(Throwable link) {
        return link instanceof io.grpc.StatusRuntimeException || link instanceof io.grpc.StatusException;
    }

    private static Kind originKind(Throwable origin) {
        return switch (origin) {
            case Classified classified -> classified.kind();
            case RocksDBException rocks -> rocksKind(rocks.getStatus());
            case org.apache.ratis.protocol.exceptions.RaftException ignored -> Kind.STATE;
            case InterruptedIOException ignored -> Kind.STATE;
            case ClosedChannelException ignored -> Kind.STATE;
            case FileLockInterruptionException ignored -> Kind.STATE;
            case IOException io -> io.getMessage() != null && io.getMessage().contains(ENOSPC) ? Kind.OUT_OF_SPACE
                    : Kind.IO_ERROR;
            case InterruptedException ignored -> Kind.STATE;
            default -> Kind.VALIDATION;
        };
    }

    private static Kind rocksKind(Status status) {
        if (status == null) {
            return Kind.IO_ERROR;
        }
        return switch (status.getCode()) {
            case IOError -> status.getSubCode() == Status.SubCode.NoSpace ? Kind.OUT_OF_SPACE : Kind.IO_ERROR;
            case Corruption -> Kind.CORRUPTION;
            case ShutdownInProgress, Busy, TryAgain, TimedOut, Aborted -> Kind.STATE;
            case Undefined -> Kind.IO_ERROR;
            default -> Kind.VALIDATION;
        };
    }
}
