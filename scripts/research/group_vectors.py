#!/usr/bin/env python3
"""M3-17: which group holds a key of a hashed collection, in Python, with test vectors for clients in any language.

python3 scripts/research/group_vectors.py write <file>    writes the vectors
python3 scripts/research/group_vectors.py check <file>    computes them again and compares; CI runs this

The rule is in point.proto. Only the Python standard library is needed.
"""
import hashlib
import sys

COUNTS = (1, 3, 7, 12, 1_000, 65_536)
# Then keys whose hash is 0, 65,535, the last one of a group, or one for which hash * groups // 65536 or // 65535 is wrong.
PARTITIONS = [b"user-1", b"\x00\xff\x80", "müşteri".encode(), b"\x00", b"\xff", b"a" * 1_000, b"\x00" * 1_024,
              b"k78144", b"k66286", b"k38", b"k1587", b"k12187", b"k61", b"k10330", b"k17580",
              b"k22009", b"k35499"]


def hash_of(partition):
    return int.from_bytes(hashlib.sha256(partition).digest()[:2], "big")


def group_of(partition, groups):
    """The last group whose first hash is not above the one of the partition."""
    value = hash_of(partition)
    low, high = 0, groups - 1
    while low < high:
        middle = (low + high + 1) // 2
        if 65_536 * middle // groups <= value:
            low = middle
        else:
            high = middle - 1
    return low


def lines():
    yield "# Written by scripts/research/group_vectors.py. The partition key and its hash are hexadecimal, the groups decimal."
    yield "\t".join(["partition", "hash"] + [f"of {count} groups" for count in COUNTS])
    for partition in PARTITIONS:
        yield "\t".join([partition.hex(), f"{hash_of(partition):04x}"] + [str(group_of(partition, count)) for count in COUNTS])


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] not in ("write", "check"):
        sys.exit(__doc__)
    text = "\n".join(lines()) + "\n"
    if sys.argv[1] == "write":
        with open(sys.argv[2], "w", encoding="ascii", newline="\n") as file:
            file.write(text)
    else:
        with open(sys.argv[2], encoding="ascii", newline="") as file:
            if file.read() != text:
                sys.exit(f"{sys.argv[2]} does not hold what this program computes")
        print(f"{len(PARTITIONS)} partition keys have the same hash and groups")
