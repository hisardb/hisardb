"""Count ownership for the two-byte key intervals in the M0 research note."""

from hashlib import sha256


def hash_group(key):
    return sha256(key).digest()[0] >> 6


def count_owners(start, stop):
    by_range = [0] * 4
    by_whole_key = [0] * 4
    by_partition_key = [0] * 4
    for number in range(start, stop):
        key = number.to_bytes(2, "big")
        by_range[number >> 14] += 1
        by_whole_key[hash_group(key)] += 1
        by_partition_key[hash_group(key[:1])] += 1
    return by_range, by_whole_key, by_partition_key


if __name__ == "__main__":
    print("Interval | Range | Whole-key hash | Partition-key hash")
    for start, stop in [(0xF000, 0x10000), (0x0100, 0x0200)]:
        columns = [f"[0x{start:04X}, 0x{stop:04X})"]
        for counts in count_owners(start, stop):
            columns.append(" / ".join(map(str, counts)))
        print(" | ".join(columns))
