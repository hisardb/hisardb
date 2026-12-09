# Retained storage of pinned scan views and the storage budgets (M1-03e2)

**Question.** How much disk do pinned scan views hold under sustained writes, how much larger do they make a checkpoint image, and what do the reserve `R` and headroom `H` of [ADR 0006](../adr/0006-storage-failure-restart-and-disk-full.md) have to cover?

**Answer, measured.** A pinned view holds a RocksDB snapshot, so neither a flush nor a compaction drops a version the view can see. With views pinned without a break, the store keeps every version written during the lease plus the flush interval. The checkpoint image grows with it, because a checkpoint links the same table files. One view held for its 30-second lease raised the peak store from 70 MB to 98 MB, and the store returned to normal after the lease. A new view every 500 ms, which keeps 55 of the 64 pins in use, grew the store steadily from 32 MB of live data to 97 MB in 60 seconds while 82 MB were overwritten. Without views, compaction brought it back to 32 MB.

**Answer, derived (not measured).** The retained bytes scale with the write rate: about the write rate times (lease + flush interval), so 1.4 MB/s here, and several GB at the rates of a fast Linux volume. A constant `R` and `H` cannot cover that. The levels bound it instead: at Low the leader rejects Puts, so the retention stops growing, and at Critical it releases every view, so the next compaction drops what they held. `R` and `H` must cover the space that RocksDB and Ratis take without notice between two samples. With their default settings, that is a few hundred MB (table below), not 64 MiB.

## Measurement

[`PointPinnedStorageProbe`](../../server/src/test/java/io/github/sefamertkaya/hisardb/point/PointPinnedStorageProbe.java) starts a one-voter group for each condition. It loads 2,048 keys of 16 KiB of random (incompressible) bytes, 32 MB of live data. For 60 seconds it then overwrites random keys with new random values, 64 Puts in flight, and takes a checkpoint every 10 seconds, which flushes the memtable as the automatic checkpoints of a busy node would. Disk use counts each inode once, so a table file linked into a checkpoint counts once.

```
java --enable-native-access=ALL-UNNAMED -cp server/target/test-classes:server/target/classes:$(cat cp.txt) \
  io.github.sefamertkaya.hisardb.point.PointPinnedStorageProbe DIR 2048 16384 64 60
```

The classpath is built as in the [page delivery note](2026-12-09-scan-page-apply-delay.md). Environment: macOS, 8 CPUs, APFS, Java 25.0.2, December 9, 2026. On this machine a synchronous write takes milliseconds, so the write rate was only 1.4 to 1.5 MB/s.

| Condition | Store at the checkpoints at 10, 21, 31, 42, 53 s (MB) | Views | Final image | Store peak |
|---|---|---|---|---|
| none | 32, 44, 56, 32, 44 | 0 | 54 MB | 70 MB |
| one (released by its lease at 30 s) | 44, 56, 57, 32, 44 | 1, then 0 | 53 MB | 98 MB |
| staggered (a new view every 500 ms) | 46, 61, 75, 73, 86 | 20 to 57 | 97 MB | 97 MB |

The image equaled the store at each checkpoint, apart from the store having compacted after the checkpoint at 42 s.

A first run with all-zero values is not used. Compression shrank the images to 3 MB, and at 1.5 MB/s the 64 MiB memtable never flushed, so the WAL hid every difference.

## What `R` and `H` must cover

ADR 0006 decision 9 lists what `R` covers. With the settings the node uses, which are the RocksDB 9.10.0 and Ratis 3.2.1 defaults except for the Ratis log write buffer:

| Item | Size | Source |
|---|---|---|
| WAL preallocation at a switch, old and new WAL | about 2 × 70 MiB | 1.1 × `write_buffer_size` (64 MiB); the M1-04f full-disk test on Linux saw 63 MB vanish at the first Low checkpoint ([Storage space levels](../features/point-reference.md#storage-space-levels)) |
| Memtable flush output | up to 2 × 64 MiB | `write_buffer_size`, `max_write_buffer_number` = 2 |
| L0 to L1 compaction, inputs and outputs both on disk | up to 4 × 64 MiB + 256 MiB | `level0_file_num_compaction_trigger` = 4, `max_bytes_for_level_base` = 256 MiB |
| Ratis segment and its preallocation | about 32 MiB + 4 MiB | Ratis 3.2.1 `raft.server.log.segment.size.max` 32MB and `raft.server.log.preallocated.size` 4MB (checked in the jar) |
| Ledger, manifests, a checkpoint stage of links | under 1 MiB | measured in M1-04e and in this note |

The total is about 800 MiB. The worst case of a deeper compaction is larger and grows with the store: a compaction between deeper levels rewrites part of the next level. `H` must cover what is written while the leader's sample is up to one second old, and the skew between voters. The skew comes from checkpoints at different indexes and from compactions at different times, so it is of the same order as the compaction item.

## Decision

The maintainer approved on December 9, 2026:

- `R` = 1 GiB and `H` = 1 GiB by default, both configurable. A voter volume needs about 2 GiB beyond its data to stay at Normal. `H` should also cover about one second of the expected write rate.
- A start refuses with an explicit error when the volume cannot hold `R + H` (implemented in M1-03e2, see the [storage space levels](../features/point-reference.md#storage-space-levels)).
- The pin cost is bounded by time, not bytes: the 30-second lease without renewal and the 64 pins per process stay. At the maintainer's request, M1-03e3 keeps a view only 10 seconds after its terminal page, which also shortens what a finished scan retains. The levels bound the bytes.

The sizes are not measured on Linux, nor at a realistic write rate. The compaction items are the RocksDB defaults' worst cases, not observations.

## Limits

- One host, macOS, about 1.5 MB/s of writes, a 60-second window and 32 MB of live data. The retention rule (write rate × (lease + flush interval)) fits these runs, but at a high write rate compactions run more often. A Linux run at volume write rates is not done.
- No restart or install was run with views pinned. The install image check (decision 8) and the release of every view at Critical (decision 4) bound those cases by design, not by measurement here.
