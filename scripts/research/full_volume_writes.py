"""Writes files on a volume that is nearly full, as RocksDB writes its tables, and reads them again.

It has nothing of HisarDB or RocksDB in it. It answers whether the volume itself loses data (M2-08): in the runs with 48
voters, tables held pages of zeros that nobody wrote. See docs/research/2026-12-28-space-of-many-voters.md.

Arguments: DIRECTORY SECONDS LEFT_MIB PREALLOCATE(0|1) SYNC(0|1|2|3). Before a file is read again its pages leave the memory,
so that the volume has to answer. With SYNC each file is synced before it is closed. With SYNC=2 the
kernel is told to begin to write after each MiB too, as RocksDB does with bytes_per_sync. With SYNC=3 a
writer syncs its files later, TOGETHER (20) at a time, as a checkpoint does, and compares them after that. Prints each difference and a summary.

The environment may change more (M2-10): WRITERS (24), FILE_MIB (7), and FLOOR_MIB. With a floor a file is begun only if
the volume keeps that much free after it and after all files that are being written. KEPT (3) is how many files a writer
keeps. With PURGE=1 all writers delete all of theirs at once when one finds no room, as a database that drops old tables.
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
WRITERS = int(os.environ.get("WRITERS", "24"))
FILE = int(os.environ.get("FILE_MIB", "7")) * MIB
FLOOR = int(os.environ.get("FLOOR_MIB", "-1")) * MIB
KEPT = int(os.environ.get("KEPT", "3"))
PURGE = os.environ.get("PURGE") == "1"
root, seconds, left, preallocate = sys.argv[1], float(sys.argv[2]), int(sys.argv[3]) * MIB, sys.argv[4] == "1"
sync, early, late = sys.argv[5] in "12", sys.argv[5] == "2", sys.argv[5] == "3"
TOGETHER = int(os.environ.get("TOGETHER", "20"))
BEGIN_WRITE = 2
libc = ctypes.CDLL(None, use_errno=True)
libc.fallocate.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_long, ctypes.c_long]
libc.sync_file_range.argtypes = [ctypes.c_int, ctypes.c_long, ctypes.c_long, ctypes.c_uint]
counts = collections.Counter()
least = [1 << 60]
being_written = [0]
purges = [0]
room = threading.Lock()


def free():
    found = os.statvfs(root)
    bytes_free = found.f_bavail * found.f_frsize
    least[0] = min(least[0], bytes_free)
    return bytes_free


def begin():
    """Whether a file may be begun. What the others will still take is not free."""
    with room:
        if FLOOR >= 0 and free() - being_written[0] - (FILE + MIB) < FLOOR:
            return False
        being_written[0] += FILE + MIB
        return True


def written():
    with room:
        being_written[0] -= FILE + MIB


def fallocate(fd, mode, at, length):
    if libc.fallocate(fd, mode, at, length) != 0:
        raise OSError(ctypes.get_errno(), "fallocate")


def write(path, data):
    """Appends of 1 MiB into space that was taken before, and the end cut off, like RocksDB's PosixWritableFile."""
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
    try:
        if preallocate:
            fallocate(fd, KEEP_SIZE, 0, FILE + MIB)
        for at in range(0, len(data), MIB):
            part = memoryview(data)[at:at + MIB]
            while part:
                part = part[os.write(fd, part):]
            if early:
                libc.sync_file_range(fd, at, MIB, BEGIN_WRITE)
        os.ftruncate(fd, len(data))
        if preallocate:
            fallocate(fd, KEEP_SIZE | PUNCH_HOLE, len(data), FILE + MIB)
        if sync:
            os.fsync(fd)
    finally:
        os.close(fd)


def compare(path, data, when, begun=0.0):
    with open(path, "rb") as file:
        found = os.fstat(file.fileno())
        place = f"{os.major(found.st_dev)}:{os.minor(found.st_dev)}:{found.st_ino}"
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
          f" {zeros} of them zeros, free {free() // MIB} MiB, inode {place}, from {begun:.6f} to {time.monotonic():.6f}",
          flush=True)


def sync_later(files):
    """Syncs files that were written a while ago. An error of a sync is no silent loss, so such a file is not compared."""
    for path, data, begun in files:
        fd = os.open(path, os.O_RDWR)
        try:
            os.fsync(fd)
            compare(path, data, "at once", begun)
        except OSError as failed:
            counts[f"sync failed with {errno.errorcode[failed.errno]}"] += 1
        finally:
            os.close(fd)
    files.clear()


def writer(number, until):
    kept = collections.deque()
    unsynced = []
    turn = purged = 0
    while time.monotonic() < until:
        turn += 1
        if purged != purges[0]:
            purged = purges[0]
            unsynced.clear()
            while kept:
                os.unlink(kept.popleft()[0])
        path = os.path.join(root, f"table-{number}-{turn}")
        if not begin():
            counts["waited"] += 1
            if PURGE and kept:
                purges[0] += 1
            elif kept:
                old, data = kept.popleft()
                compare(old, data, "later")
                os.unlink(old)
            else:
                time.sleep(0.05)
            continue
        data = os.urandom(FILE + 1000 * number + turn)
        begun = time.monotonic()
        try:
            try:
                write(path, data)
            finally:
                written()
            counts["written"] += 1
            if late:
                unsynced.append((path, data, begun))
                if len(unsynced) >= TOGETHER:
                    sync_later(unsynced)
            else:
                compare(path, data, "at once", begun)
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
    sync_later(unsynced)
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
