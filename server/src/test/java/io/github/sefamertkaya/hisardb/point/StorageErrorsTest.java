package io.github.sefamertkaya.hisardb.point;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.Status;
import java.io.IOException;
import java.nio.file.FileSystemException;
import org.rocksdb.RocksDBException;
import org.junit.jupiter.api.Test;

final class StorageErrorsTest {
    private static RocksDBException rocks(org.rocksdb.Status.Code code, org.rocksdb.Status.SubCode subCode,
            String message) {
        return new RocksDBException(message, new org.rocksdb.Status(code, subCode, message));
    }

    @Test
    void localIoErrorsCount() {
        assertTrue(StorageErrors.isVerifiedIoError(new IOException(StorageErrors.EIO)), "FileChannel.force");
        assertTrue(StorageErrors.isVerifiedIoError(new FileSystemException("image/MANIFEST", null, StorageErrors.EIO)));
        assertTrue(StorageErrors.isVerifiedIoError(rocks(org.rocksdb.Status.Code.IOError,
                org.rocksdb.Status.SubCode.None, "While pread offset 0 len 4096: 000012.sst: " + StorageErrors.EIO)));
        assertTrue(StorageErrors.isVerifiedIoError(new IOException("Could not create a point checkpoint",
                new RocksDBException("While fdatasync: 000004.log: " + StorageErrors.EIO))), "a wrapped cause");
        assertTrue(StorageErrors.isVerifiedIoError(new IllegalStateException("wrapped",
                new IOException(StorageErrors.EIO))), "under an unchecked wrapper");
        assertTrue(StorageErrors.isVerifiedIoError(new IOException(StorageErrors.EIO_MUSL)), "musl");
    }

    @Test
    void rocksDbsOwnPrefixIsNotAnEioReport() {
        assertFalse(StorageErrors.isVerifiedIoError(rocks(org.rocksdb.Status.Code.IOError,
                org.rocksdb.Status.SubCode.None, "IO error: No such file or directory")));
        assertFalse(StorageErrors.isVerifiedIoError(new IOException("IO error: Permission denied")));
    }

    @Test
    void otherLocalFailuresDoNot() {
        assertFalse(StorageErrors.isVerifiedIoError(null));
        assertFalse(StorageErrors.isVerifiedIoError(new FileSystemException("image", null, "No space left on device")));
        assertFalse(StorageErrors.isVerifiedIoError(rocks(org.rocksdb.Status.Code.IOError,
                org.rocksdb.Status.SubCode.NoSpace, "While appending: No space left on device")));
        assertFalse(StorageErrors.isVerifiedIoError(rocks(org.rocksdb.Status.Code.IOError,
                org.rocksdb.Status.SubCode.NoSpace, StorageErrors.EIO)), "out of space follows ADR 0006");
        assertFalse(StorageErrors.isVerifiedIoError(rocks(org.rocksdb.Status.Code.Corruption,
                org.rocksdb.Status.SubCode.None, "block checksum mismatch " + StorageErrors.EIO)));
        assertFalse(StorageErrors.isVerifiedIoError(new IOException("The published image no longer matches")));
        assertFalse(StorageErrors.isVerifiedIoError(new IllegalStateException(StorageErrors.EIO)),
                "only an I/O failure's own report counts");
    }

    @Test
    void failuresThatCameThroughGrpcDoNot() {
        var remote = Status.INTERNAL.withDescription(StorageErrors.EIO).withCause(new IOException(StorageErrors.EIO))
                .asRuntimeException();
        assertFalse(StorageErrors.isVerifiedIoError(remote));
        assertFalse(StorageErrors.isVerifiedIoError(new IOException(
                "The peer refused or interrupted the checkpoint transfer: " + StorageErrors.EIO, remote)));
        assertFalse(StorageErrors.isVerifiedIoError(Status.UNAVAILABLE.withDescription("io exception")
                .withCause(new IOException("Connection reset by peer")).asException()));
    }

    @Test
    void aLocalErrorMetWhileCleaningUpCounts() {
        var remote = Status.UNAVAILABLE.withDescription("io exception").asRuntimeException();
        remote.addSuppressed(new FileSystemException("install-stage/data/000012.sst", null, StorageErrors.EIO));
        assertTrue(StorageErrors.isVerifiedIoError(new IOException("The peer refused or interrupted the transfer",
                remote)));
        var cyclic = new IOException("outer");
        var inner = new IOException("inner", cyclic);
        cyclic.addSuppressed(inner);
        assertFalse(StorageErrors.isVerifiedIoError(cyclic));
    }
}
