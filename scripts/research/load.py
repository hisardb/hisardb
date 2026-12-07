"""Generate controlled CPU or fsync load for a timing experiment, until the given number of seconds passes.

cpu: N processes spin. fsync: N processes each append 64 KiB and fsync in a loop in DIRECTORY, and report the
slowest fsync they saw, so the experiment records how much it delayed the disk.
"""

import argparse
import multiprocessing
import os
import time


def spin(deadline):
    while time.monotonic() < deadline:
        pass


def fsync_loop(deadline, path, worst):
    block = os.urandom(64 * 1024)
    slowest = 0.0
    with open(path, "wb") as out:
        while time.monotonic() < deadline:
            out.write(block)
            began = time.monotonic()
            os.fsync(out.fileno())
            slowest = max(slowest, time.monotonic() - began)
            if out.tell() > 256 * 1024 * 1024:
                out.seek(0)
                out.truncate()
    os.remove(path)
    worst.put(slowest)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=["cpu", "fsync"])
    parser.add_argument("processes", type=int)
    parser.add_argument("seconds", type=float)
    parser.add_argument("--directory", default=".")
    args = parser.parse_args()
    deadline = time.monotonic() + args.seconds
    worst = multiprocessing.Queue()
    workers = []
    for i in range(args.processes):
        if args.kind == "cpu":
            worker = multiprocessing.Process(target=spin, args=(deadline,))
        else:
            path = os.path.join(args.directory, f"load-{os.getpid()}-{i}.bin")
            worker = multiprocessing.Process(target=fsync_loop, args=(deadline, path, worst))
        worker.start()
        workers.append(worker)
    for worker in workers:
        worker.join()
    if args.kind == "fsync":
        print("slowest fsync %.3f s" % max(worst.get() for _ in workers))


if __name__ == "__main__":
    main()
