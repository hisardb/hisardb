#!/usr/bin/env python3
"""How long does a small append WITHOUT a sync take while other processes flush other files of the same volume?

A voter that restarts applies its log with appends to RocksDB's WAL that are not synced (ADR 0010). This probe shows
whether the file system makes such appends wait for the flushes of other processes.

Usage: write_behind_flush_probe.py <directory> [flushing processes, default 8] [seconds per case, default 6]
"""
import fcntl
import multiprocessing
import os
import sys
import tempfile
import time


def flush(fd):
    if sys.platform == "darwin":
        fcntl.fcntl(fd, fcntl.F_FULLFSYNC)  # what FileChannel.force does in Java
    else:
        os.fdatasync(fd)


def flusher(directory, number, over, count):
    fd = os.open(os.path.join(directory, f"flushed-{number}"), os.O_CREAT | os.O_WRONLY | os.O_APPEND)
    while not over.is_set():
        os.write(fd, b"x" * 300)
        flush(fd)
        with count.get_lock():
            count.value += 1
        time.sleep(0.005)


def appends(directory, seconds):
    fd = os.open(os.path.join(directory, "appended"), os.O_CREAT | os.O_WRONLY | os.O_APPEND)
    times = []
    end = time.perf_counter() + seconds
    while time.perf_counter() < end:
        began = time.perf_counter()
        os.write(fd, b"y" * 300)
        times.append((time.perf_counter() - began) * 1000)
    os.close(fd)
    return sorted(times)


def main():
    parent = sys.argv[1]
    processes = int(sys.argv[2]) if len(sys.argv) > 2 else 8
    seconds = float(sys.argv[3]) if len(sys.argv) > 3 else 6
    with tempfile.TemporaryDirectory(dir=parent) as directory:
        for others in (0, processes):
            over, count = multiprocessing.Event(), multiprocessing.Value("i", 0)
            running = [multiprocessing.Process(target=flusher, args=(directory, n, over, count)) for n in range(others)]
            for process in running:
                process.start()
            time.sleep(1)
            before = count.value
            times = appends(directory, seconds)
            flushes = count.value - before
            over.set()
            for process in running:
                process.join()
            print(f"{others} flushing processes ({flushes / seconds:.0f} flushes/s): {len(times) / seconds:.0f} appends/s, "
                  f"median {times[len(times) // 2]:.3f} ms, p99 {times[int(len(times) * 0.99)]:.3f} ms, max {times[-1]:.1f} ms",
                  flush=True)


if __name__ == "__main__":
    main()
