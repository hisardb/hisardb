"""Matches the zeros that full_volume_writes.py found with the ranges that ext4 zeroed (M2-10).

Arguments: TRACE RESULT KERNEL_LOG, the outputs of ext4_zeroed_writes.bt, full_volume_writes.py and dmesg from one run. For each file
that came back with zeros it says whether ext4 zeroed all of these pages while the file was written, and with which calls.
A file whose inode the kernel log names had a part whose conversion failed, which is another form of the loss.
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
failed = set()
with open(sys.argv[3]) as log:
    for line in log:
        found = re.search(r"\((\w+)\): failed to convert unwritten extents .*\(inode (\d+),", line)
        if found:
            failed.add(found.groups())
explained = other = logged = 0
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
        device, inode = place.rsplit(":", 1)
        minor = int(device.split(":")[1])
        named = (f"loop{minor}", inode) in failed or (f"vd{chr(ord('a') + minor // 16)}", inode) in failed
        logged += named
        print(f"{path}: blocks {first} to {last} came back as zeros; ext4 zeroed (first, count) {during}"
              f"{'; the kernel log names it' if named else ''}")
print(f"MATCHED {explained} files with zeros, {other} not, the kernel log names {logged}; {sum(map(len, zeroed.values()))} ranges"
      f" were zeroed" + (f", with {min(room):.0f} to {max(room):.0f} MiB available" if room else ""))
