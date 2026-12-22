"""Sums jdk.FileForce events by the code that asked for the sync. See raft_sync_cost.sh."""
import collections
import json
import re
import sys

ADDED = {"SegmentedRaftLogWorker": "M1-22: log segment roll, creation, truncation",
         "RaftStorageMetadataFileImpl": "M1-22: term and vote", "RaftStorageImpl": "M1-22: configuration file"}


def seconds(duration):
    return float(re.fullmatch(r"PT([0-9.]+)S", duration).group(1))


def source(event):
    frames = [(f["method"]["type"]["name"].rsplit("/", 1)[-1].rsplit(".", 1)[-1], f["method"]["name"])
              for f in (event.get("stackTrace") or {}).get("frames", [])]
    for kind, method in frames:
        if method == "force" and kind in ADDED:
            return ADDED[kind]
    for kind, method in frames:
        if "SegmentedRaftLog" in kind or "BufferedWriteChannel" in kind:
            return "Ratis: log entries"
    for kind, method in frames:
        if "AtomicFileOutputStream" in kind or "RaftStorage" in kind:
            return "Ratis: metadata files"
    return "HisarDB: other files"


events = [e["values"] for e in json.load(open(sys.argv[1]))["recording"]["events"]]
groups = collections.defaultdict(list)
for event in events:
    groups[source(event)].append(1000 * seconds(event["duration"]))
total = sum(map(sum, groups.values()))
for name, times in sorted(groups.items()):
    times.sort()
    print(f"{name}: {len(times)} syncs, {sum(times):.0f} ms in all ({100 * sum(times) / total:.2f}% of sync time), "
          f"median {times[len(times) // 2]:.2f} ms, max {times[-1]:.2f} ms")
