package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.sefamertkaya.hisardb.point.StorageErrors.Kind;
import io.grpc.Status;
import java.io.IOException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileSystemException;
import java.nio.file.NoSuchFileException;
import org.rocksdb.RocksDBException;
import org.junit.jupiter.api.Test;

final class StorageErrorsTest {
    /** glibc's {@code strerror(EIO)}. The classification never reads it. */
    private static final String EIO = "Input/output error";

    private static RocksDBException rocks(org.rocksdb.Status.Code code, org.rocksdb.Status.SubCode subCode,
            String message) {
        return new RocksDBException(message, new org.rocksdb.Status(code, subCode, message));
    }

    @Test
    void localStorageFailuresAreIoErrorsWhateverTheirText() {
        assertEquals(Kind.IO_ERROR, StorageErrors.classify(new IOException(EIO)), "FileChannel.force");
        assertEquals(Kind.IO_ERROR, StorageErrors.classify(new IOException("Girdi/Çıktı hatası")),
                "a localized text");
        assertEquals(Kind.IO_ERROR, StorageErrors.classify(
                new FileSystemException("image/MANIFEST", null, "Read-only file system")), "EROFS");
        assertEquals(Kind.IO_ERROR, StorageErrors.classify(
                new FileSystemException("image", null, "Structure needs cleaning")), "EUCLEAN");
        assertEquals(Kind.IO_ERROR, StorageErrors.classify(new AccessDeniedException("image")));
        assertEquals(Kind.IO_ERROR, StorageErrors.classify(new NoSuchFileException("image/000012.sst")));
        assertEquals(Kind.IO_ERROR, StorageErrors.classify(rocks(org.rocksdb.Status.Code.IOError,
                org.rocksdb.Status.SubCode.None,
                "While open a file for appending: 000014.sst: Read-only file system")));
        assertEquals(Kind.IO_ERROR, StorageErrors.classify(rocks(org.rocksdb.Status.Code.IOError,
                org.rocksdb.Status.SubCode.StaleFile, "")), "any IOError subcode but out of space");
        assertEquals(Kind.IO_ERROR, StorageErrors.classify(new RocksDBException("no status")), "a missing status");
        assertEquals(Kind.IO_ERROR, StorageErrors.classify(new IllegalStateException("wrapped", new IOException(EIO))),
                "under an unchecked wrapper");
        assertEquals(Kind.IO_ERROR, StorageErrors.classify(new StorageErrors.CheckFailed("Malformed checkpoint pointer",
                new IOException(EIO))), "the origin decides, not a wrapper");
        assertEquals(Kind.IO_ERROR, StorageErrors.classify(new IOException("Could not create a point checkpoint",
                rocks(org.rocksdb.Status.Code.IOError, org.rocksdb.Status.SubCode.None, "While fsync: a directory"))));
    }

    @Test
    void theRocksDbStatusCodeDecidesNotTheMessage() {
        assertEquals(Kind.CORRUPTION, StorageErrors.classify(rocks(org.rocksdb.Status.Code.Corruption,
                org.rocksdb.Status.SubCode.None, "block checksum mismatch " + EIO)));
        assertEquals(Kind.OUT_OF_SPACE, StorageErrors.classify(rocks(org.rocksdb.Status.Code.IOError,
                org.rocksdb.Status.SubCode.NoSpace, EIO)));
        assertEquals(Kind.STATE, StorageErrors.classify(rocks(org.rocksdb.Status.Code.ShutdownInProgress,
                org.rocksdb.Status.SubCode.None, EIO)));
        assertEquals(Kind.VALIDATION, StorageErrors.classify(rocks(org.rocksdb.Status.Code.InvalidArgument,
                org.rocksdb.Status.SubCode.None, EIO)));
    }

    @Test
    void outOfSpaceFollowsAdr0006AndAnUnrecognizedTextFailsStop() {
        assertEquals(Kind.OUT_OF_SPACE, StorageErrors.classify(
                new FileSystemException("image", null, StorageErrors.ENOSPC)));
        assertEquals(Kind.OUT_OF_SPACE, StorageErrors.classify(new IOException(StorageErrors.ENOSPC)));
        assertEquals(Kind.OUT_OF_SPACE, StorageErrors.classify(new StorageSpace.SpaceLow("Not enough free space")));
        assertEquals(Kind.IO_ERROR, StorageErrors.classify(new IOException("Aygıtta boş alan kalmadı")),
                "a localized out-of-space text is not recognized and fails stop");
    }

    @Test
    void hisarDbChecksAndInvariantsAreValidation() {
        assertEquals(Kind.VALIDATION, StorageErrors.classify(new StorageErrors.CheckFailed("Digest mismatch")));
        assertEquals(Kind.VALIDATION, StorageErrors.classify(new StorageErrors.CheckFailed("Unexpected file name",
                new IllegalArgumentException("name"))));
        assertEquals(Kind.VALIDATION, StorageErrors.classify(new IllegalStateException(EIO)));
        assertFalse(StorageErrors.isIoError(new IllegalStateException(EIO)), "only an I/O failure's origin counts");
        assertFalse(StorageErrors.isIoError(null));
    }

    @Test
    void reportsOfAFencedClosedOrInterruptedComponentAreState() {
        assertEquals(Kind.STATE, StorageErrors.classify(new StorageErrors.Inactive("Point store is fenced",
                new IOException(EIO))), "the fencing failure was handled when it arose");
        assertEquals(Kind.STATE, StorageErrors.classify(new RatisPointNode.UnavailableException("closing")));
        assertEquals(Kind.STATE, StorageErrors.classify(new ClosedByInterruptException()));
        assertEquals(Kind.STATE, StorageErrors.classify(new IOException("Interrupted while serving a checkpoint",
                new InterruptedException())));
        assertEquals(Kind.STATE, StorageErrors.classify(
                new org.apache.ratis.protocol.exceptions.RaftException("refused")));
    }

    @Test
    void failuresThatCameThroughGrpcAreTransfers() {
        var remote = Status.INTERNAL.withDescription(EIO).withCause(new IOException(EIO)).asRuntimeException();
        assertEquals(Kind.TRANSFER, StorageErrors.classify(remote));
        assertEquals(Kind.TRANSFER, StorageErrors.classify(new StorageErrors.TransferFailed(
                "The peer refused or interrupted the checkpoint transfer", remote)));
        assertEquals(Kind.TRANSFER, StorageErrors.classify(Status.UNAVAILABLE.withDescription("io exception")
                .withCause(new IOException("Connection reset by peer")).asException()));
        assertEquals(Kind.TRANSFER, StorageErrors.classify(new StorageErrors.TransferFailed("Digest mismatch in x")));
    }

    @Test
    void theMostSevereChainWinsSoACleanupErrorCounts() {
        var remote = Status.UNAVAILABLE.withDescription("io exception").asRuntimeException();
        remote.addSuppressed(new FileSystemException("install-stage/data/000012.sst", null, EIO));
        assertTrue(StorageErrors.isIoError(new StorageErrors.TransferFailed("The transfer failed", remote)));
        var space = new StorageSpace.SpaceLow("Not enough free space");
        space.addSuppressed(rocks(org.rocksdb.Status.Code.Corruption, org.rocksdb.Status.SubCode.None, "bad block"));
        assertEquals(Kind.CORRUPTION, StorageErrors.classify(space));
        var cyclic = new StorageErrors.CheckFailed("outer");
        var inner = new StorageErrors.CheckFailed("inner", cyclic);
        cyclic.addSuppressed(inner);
        assertEquals(Kind.VALIDATION, StorageErrors.classify(cyclic), "a cycle ends");
        var wrapper = new RuntimeException("wrapper");
        var looped = new StorageErrors.CheckFailed("looped", wrapper);
        looped.addSuppressed(new java.io.IOException("Cleanup failed", wrapper));
        assertEquals(Kind.VALIDATION, StorageErrors.classify(looped), "a chain cut short adds no kind of its own");
    }

    @Test
    void failuresSuppressedBelowAStateReportBelongToTheHandledFailure() {
        var handled = new StorageErrors.CheckFailed("The stage did not verify");
        handled.addSuppressed(new FileSystemException("stage/data/000012.sst", null, EIO));
        var fenced = new StorageErrors.Inactive("Checkpoint publisher is fenced", handled);
        assertEquals(Kind.STATE, StorageErrors.classify(fenced));
        var report = new StorageErrors.Inactive("Point store is closed");
        report.addSuppressed(new FileSystemException("points/LOCK", null, EIO));
        assertEquals(Kind.IO_ERROR, StorageErrors.classify(report), "a failure suppressed on the report itself counts");
    }
}
