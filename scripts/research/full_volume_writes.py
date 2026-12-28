"""Writes files on a volume that is nearly full, as RocksDB writes its tables, and reads them again.

It has nothing of HisarDB or RocksDB in it. It answers whether the volume itself loses data (M2-08): in the runs with 48
voters, tables held pages of zeros that nobody wrote. See docs/research/2026-12-28-space-of-many-voters.md.

Arguments: DIRECTORY SECONDS LEFT_MIB PREALLOCATE(0|1) SYNC(0|1). Before a file is read again its pages leave the memory,
so that the volume has to answer. With SYNC each file is synced before it is closed. Prints each difference and a summary.
"""
import collections
import ctypes
import errno
import os
import sys
import threading
import time

MIB = 1 << 20
PAGE = 4096
KEEP_SIZE = 1
# SYNC_FILE_RANGE_WAIT_BEFORE, _WRITE and _WAIT_AFTER: it writes the pages, and reports no lost space like fsync does.
WRITE_PAGES = 7
PUNCH_HOLE = 2
WRITERS = 24
KEPT = 3
root, seconds, left, preallocate = sys.argv[1], float(sys.argv[2]), int(sys.argv[3]) * MIB, sys.argv[4] == "1"
sync = sys.argv[5] == "1"
libc = ctypes.CDLL(None, use_errno=True)
libc.fallocate.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_long, ctypes.c_long]
libc.sync_file_range.argtypes = [ctypes.c_int, ctypes.c_long, ctypes.c_long, ctypes.c_uint]
counts = collections.Counter()
least = [1 << 60]


def free():
    found = os.statvfs(root)
    bytes_free = found.f_bavail * found.f_frsize
    least[0] = min(least[0], bytes_free)
    return bytes_free


def fallocate(fd, mode, at, length):
    if libc.fallocate(fd, mode, at, length) != 0:
        raise OSError(ctypes.get_errno(), "fallocate")


def write(path, data):
    """Appends of 1 MiB into space that was taken before, and the end cut off, like RocksDB's PosixWritableFile."""
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
    try:
        if preallocate:
            fallocate(fd, KEEP_SIZE, 0, 8 * MIB)
        for at in range(0, len(data), MIB):
            part = memoryview(data)[at:at + MIB]
            while part:
                part = part[os.write(fd, part):]
        os.ftruncate(fd, len(data))
        if preallocate:
            fallocate(fd, KEEP_SIZE | PUNCH_HOLE, len(data), 8 * MIB)
        if sync:
            os.fsync(fd)
    finally:
        os.close(fd)


def compare(path, data, when):
    with open(path, "rb") as file:
        if libc.sync_file_range(file.fileno(), 0, 0, WRITE_PAGES) != 0:
            counts[f"write-back failed with {errno.errorcode[ctypes.get_errno()]}"] += 1
        os.posix_fadvise(file.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        found = file.read()
    if found == data:
        return
    counts["different"] += 1
    pages = [at for at in range(0, len(data), PAGE) if found[at:at + PAGE] != data[at:at + PAGE]]
    zeros = sum(not any(found[at:at + PAGE]) for at in pages)
    print(f"DIFFERENT {when}: {path}, {len(found)} of {len(data)} bytes, {len(pages)} pages from {pages[0]} to {pages[-1]},"
          f" {zeros} of them zeros, free {free() // MIB} MiB", flush=True)


def writer(number, until):
    kept = collections.deque()
    turn = 0
    while time.monotonic() < until:
        turn += 1
        path = os.path.join(root, f"table-{number}-{turn}")
        data = os.urandom(7 * MIB + 1000 * number + turn)
        try:
            write(path, data)
            counts["written"] += 1
            compare(path, data, "at once")
            kept.append((path, data))
        except OSError as failed:
            if failed.errno != errno.ENOSPC:
                raise
            counts["full"] += 1
            if os.path.exists(path):
                os.unlink(path)
        free()
        if len(kept) > KEPT or kept and counts["full"] and free() < 64 * MIB:
            old, data = kept.popleft()
            compare(old, data, "later")
            os.unlink(old)
    for old, data in kept:
        compare(old, data, "at the end")


with open(os.path.join(root, "ballast"), "wb", buffering=0) as ballast:
    block = bytes(MIB)
    while free() > left:
        ballast.write(block)
least[0] = 1 << 60
end = time.monotonic() + seconds
threads = [threading.Thread(target=writer, args=(n, end)) for n in range(WRITERS)]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
print(f"RAW {root}: {dict(counts)}, least free {least[0] // MIB} MiB", flush=True)
