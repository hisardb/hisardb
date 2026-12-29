"""Matches the zeros that full_volume_writes.py found with the ranges that ext4 zeroed (M2-10).

Arguments: TRACE RESULT, the outputs of ext4_zeroed_writes.bt and full_volume_writes.py from the same run. For each file
that came back with zeros it says whether ext4 zeroed all of these pages while the file was written, and with which calls.
"""
import collections
import re
import sys

PAGE = 4096
zeroed = collections.defaultdict(list)
room = []
with open(sys.argv[1]) as trace:
    for line in trace:
        if line.startswith("ZERO "):
            _, at, place, first, blocks, free, dirty, reserved = line.split()[:8]
            zeroed[place].append((int(at) / 1e9, int(first), int(blocks)))
            room.append((int(free) - int(dirty) - int(reserved)) * PAGE / (1 << 20))
explained = other = 0
with open(sys.argv[2]) as result:
    for line in result:
        found = re.search(r"DIFFERENT at once: (\S+), .* pages from (\d+) to (\d+),.* inode (\S+), from (\S+) to (\S+)", line)
        if not found:
            continue
        path, first, last, place, begun, read = found.groups()
        first, last = int(first) // PAGE, int(last) // PAGE
        during = [(block, blocks) for at, block, blocks in zeroed[place] if float(begun) <= at <= float(read)]
        covered = set(range(first, last + 1)) <= {b for block, blocks in during for b in range(block, block + blocks)}
        explained += covered
        other += not covered
        print(f"{path}: blocks {first} to {last} came back as zeros; ext4 zeroed (first, count) {during}")
print(f"MATCHED {explained} files with zeros, {other} not; {sum(map(len, zeroed.values()))} ranges"
      f" were zeroed" + (f", with {min(room):.0f} to {max(room):.0f} MiB available" if room else ""))
