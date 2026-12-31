#!/usr/bin/env python3
"""M3-12: what equal ranges do to keys, with and without a hashed partition key.

python3 scripts/research/partition_keys.py            the share of the busiest range for several kinds of keys
python3 scripts/research/partition_keys.py vectors    test vectors, to compare with PartitionKeys.java

The format is a proposal and not part of HisarDB. Only the Python standard library is needed.
"""
import hashlib
import random
import struct
import sys
import uuid

RANGES = 12
KEYS = 120_000


def encode(partition, sort):
    """first 2 bytes of SHA-256(partition) | length of partition, 2 bytes | partition | sort"""
    return hashlib.sha256(partition).digest()[:2] + struct.pack(">H", len(partition)) + partition + sort


def bounds(count):
    """The lower bounds of equal ranges over the first two bytes, without the first one."""
    return [struct.pack(">H", 65_536 * i // count) for i in range(1, count)]


def shares(keys):
    limits = bounds(RANGES)
    found = [0] * RANGES
    for key in keys:
        found[sum(1 for limit in limits if limit <= key)] += 1
    return found


def uuid7(rng, millis):
    return struct.pack(">Q", millis << 16 | 0x7000 | rng.getrandbits(12)) + struct.pack(">Q", 1 << 63 | rng.getrandbits(62))


def kinds(rng):
    now = 1_798_675_200_000
    yield "random bytes (UUIDv4, binary)", (rng.randbytes(16) for _ in range(KEYS))
    yield "UUIDv4 as text", (str(uuid.UUID(bytes=rng.randbytes(16), version=4)).encode() for _ in range(KEYS))
    yield "UUIDv7, binary, one day", (uuid7(rng, now + rng.randrange(86_400_000)) for _ in range(KEYS))
    yield "number, 8 bytes, 0 to 119,999", (struct.pack(">Q", i) for i in range(KEYS))
    yield "number as decimal text", (str(rng.randrange(10**9)).encode() for _ in range(KEYS))
    yield "text 'user:<n>'", (b"user:%d" % i for i in range(KEYS))
    yield "lower-case letters, random", (bytes(rng.randrange(97, 123) for _ in range(8)) for _ in range(KEYS))


def table():
    rng = random.Random(1)
    print(f"{RANGES} equal ranges, {KEYS} keys. Even would be {100 / RANGES:.1f}% each.\n")
    print("| Keys as they are | Ranges with keys | Busiest range |\n| --- | --- | --- |")
    for name, keys in kinds(rng):
        found = shares(keys)
        print(f"| {name} | {sum(1 for each in found if each)} of {RANGES} | {100 * max(found) / sum(found):.1f}% |")
    print("\n| With a hashed partition key | Ranges with keys | Busiest range, median and worst of 200 samples |\n| --- | --- | --- |")
    for partitions in (1, 12, 100, 1_000, 10_000, 100_000):
        busiest, used = [], []
        for sample in range(200 if partitions <= 10_000 else 20):
            found = shares(encode(b"%d/%d" % (sample, i), b"") for i in range(partitions))
            busiest.append(100 * max(found) / partitions)
            used.append(sum(1 for each in found if each))
        busiest.sort()
        used.sort()
        note = "" if partitions <= 10_000 else " (20 samples)"
        print(f"| {partitions:,} partitions of equal load | {used[len(used) // 2]} of {RANGES} | {busiest[len(busiest) // 2]:.1f}% and {busiest[-1]:.1f}%{note} |")


VECTORS = [(b"user-1", b""), (b"user-1", b"2026-12-31"), (bytes([0x00, 0xFF, 0x80]), bytes([0xFF, 0x00])),
           ("müşteri".encode(), b"1"), (b"a" * 1000, b"z")]


def vectors():
    for partition, sort in VECTORS:
        print(partition.hex(), sort.hex() or "-", encode(partition, sort).hex())


if __name__ == "__main__":
    vectors() if sys.argv[1:] == ["vectors"] else table()
