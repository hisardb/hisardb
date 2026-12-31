# What many collections cost (M3-16)

December 31, 2026. **Question:** what do 1, 100 and 1,000 collections cost in memory, at the first request, at a restart and in the latency of requests? 1,000 is the starting limit of [ADR 0016](../adr/0016-collections.md).

**Answer:** little. Compared with one collection, 1,000 take at most about 15 MiB of heap on each node and make a restart less than a second longer. The latency of requests does not change. With definitions of 3 MB in all, near the limit of 4 MiB, it is about 50 to 90 MiB and one to two seconds. With 1,000 collections, the first Put of one in a group took about 6 ms and the second less than 1 ms.

## How it was measured

[`CollectionCountProbe`](../../scripts/research/CollectionCountProbe.java), run with [`collection_count.sh`](../../scripts/research/collection_count.sh):

```bash
zsh scripts/research/collection_count.sh <empty directory> 1000 small
```

- Three nodes, each in a process of its own (heap of 512 MiB) with a voter of all four groups and the settings of a server, and one client with `hisardb-client`. The storage limits are smaller than the defaults, so that the nodes fit on the disk.
- `small`: in turn an ordered collection with four ranges and a hashed one. `large`: ordered ones whose three bounds take 1,000 bytes each, so 1,000 definitions take about 3 MB.
- Every collection gets two Puts in each group, one caller at a time. Then 8,000 more rows of 100 bytes are spread over all collections, and four callers write and read rows of random collections for 8 seconds each, after 2 seconds that do not count.
- Heap: what a full collection leaves, for each node. Restart: all three nodes are killed and started together, three times.
- Commit 75761ef with the probe, on macOS 27.2, 8 cores and 16 GiB, with a disk in memory. Each line except the one for 100 `small` had two runs in this series; for 100 the first was minutes earlier. The table gives both.

## Result

| | 1 | 100 | 1,000 | 1,000 `large` |
| --- | --- | --- | --- | --- |
| Live heap of a node, all collections used, MiB | 26–31 | 28–32 | 39–44 | 78–82 |
| The same after a restart, MiB | 48–49 | 50–51 | 63 | 96–140 |
| Creation, median, ms | (one, the first: 180) | 6.2, 6.3 | 5.3, 5.3 | 5.3, 5.3 |
| First Put in a group, median, ms | 16, 11 | 7.3, 7.4 | 6.2, 6.1 | 6.1, 6.1 |
| Second Put in a group, median, ms | 4.8, 4.5 | 2.3, 2.4 | 0.8, 0.8 | 0.7, 0.8 |
| Put with four callers, median / 99th percentile, ms | 2.2 / 3.7, 2.2 / 4.2 | 2.2 / 4.3, 2.2 / 4.7 | 2.2 / 3.5, 2.2 / 3.3 | 2.2 / 3.4, 2.2 / 3.4 |
| Get with four callers, median / 99th percentile, ms | 2.1 / 3.2, 2.1 / 3.2 | 2.1 / 3.2, 2.1 / 3.2 | 2.1 / 3.2, 2.1 / 3.2 | 2.1 / 3.3, 2.1 / 3.3 |
| List of all collections, median, ms | 2.8, 2.8 | 2.7, 2.8 | 2.7, 2.7 | 2.8, 2.7 |
| Restart until every group answers, median, s | 4.2, 4.3 | 4.4, 4.5 | 5.0, 5.1 | 5.9, 5.4 |

The first and second Puts get faster from left to right because the processes are still warming up: with one collection there are only four of each. Compare them within a column.

## What this does not say

- All nodes and the client share one machine, and a sync to a disk in memory costs almost nothing. A creation and a first request need commits in two groups, and a first request also a question to a node with the definition; on real disks and networks each costs more. The real figures belong to M3-06.
- The heap is an upper bound for the collections. The two Puts for each group mean 16,000 writes and 12,000 rows in all with 1,000 collections, and 8,008 and 8,004 with one. What the writes leave on the heap counts too.
- One first Put in four goes to group 0, which has the definition since the creation. In the other groups a first Put takes somewhat longer than the median in the table.
- The heap after a restart also holds the part of the Raft log that was read, which has the definitions once more.
- A node with more groups holds the definitions of the collections that each of its groups has used. The heap grows with the number of groups times collections, and only four groups were measured.
- The nodes had 512 MiB of heap and a few megabytes of rows. Nothing here says how collections share a large data set.
