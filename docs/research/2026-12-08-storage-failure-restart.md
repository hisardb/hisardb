# Restart after a torn store WAL, and a full disk

**Task.** M1-04d in the [backlog](../BACKLOG.md). **Questions.**

1. Can a voter whose RocksDB store lost or tore the tail of its WAL, after a failed sync or a power loss, restart at all? If not, can the restart rebuild it from the base and the Raft log without weakening its safety checks?
2. What does a voter do when its disk fills, and what does a restart need?

The answers feed [ADR 0006](../adr/0006-storage-failure-restart-and-disk-full.md).

## What the restart reads from an old generation

Every restart already rebuilds the store. `RatisPointNode.recover` restores a new `points-replay-<uuid>` generation from the published base, by hard links to the image's files, or creates an empty one. Ratis then replays the retained log into it. No restart reads data from an old generation or writes to it.

An old generation serves one purpose: `PointRecoveryWitness.load` opens every generation (`points` and each `points-replay-*`) read-only and reads its point-state marker, the last applied term and index that its store made durable. `RatisLogRecovery.verify` then demands that the retained Raft log holds each of these positions at the same term. The base is added as one more witness. This rejects a log that lost a suffix at a valid record boundary, which the log's own checks cannot see ([Restart from the retained log](../features/point-reference.md#restart-from-the-retained-log)). A voter that forgot entries it had acknowledged could otherwise rejoin and help elect a leader without them.

The witness read opens with `paranoid_checks` and `WALRecoveryMode.AbsoluteConsistency`, and any error refuses the start. Old generations are never deleted: each restart and each install reload adds one.

Why a witness from a damaged tail can still be sound. The store writes each batch with `sync=true` and applies an entry only after Ratis has made it durable in the local log. `RaftLogBase.updateCommitIndex` caps the commit index at the flush index; for a follower this was measured ([follower flush evidence](../features/point-reference.md#crash-tests-around-publication-and-purge)). The leader reaches the same method through `ServerState.updateCommitIndex`, and `LeaderStateImpl.updateCommit` counts the leader's own `RaftLog.getFlushIndex` toward the majority (3.2.1 bytecode, read with `javap`; not tested for the leader). A WAL tail can be damaged only past the last sync that succeeded:

- the batch whose sync failed, after which the node fails stop (M1-04c); or
- the batch in flight at a power loss.

Under the failure model of [durable recovery](../specifications/durable-recovery.md), which assumes storage honors successful syncs, every earlier batch is intact. The last intact marker is therefore exactly what a strict read of an undamaged WAL would return, and the log holds it.

## Probe: which recovery mode opens a damaged WAL

[`scripts/research/torn_wal/TornWalProbe.java`](../../scripts/research/torn_wal/TornWalProbe.java) runs on RocksDB JNI 9.10.0 and Java 25.0.2, on macOS ARM64, December 8, 2026. Run command: `java --enable-native-access=ALL-UNNAMED -cp ~/.m2/repository/org/rocksdb/rocksdbjni/9.10.0/rocksdbjni-9.10.0.jar scripts/research/torn_wal/TornWalProbe.java <empty directory>`.

Setup:

1. A store writes 50 synchronous batches, each with a position marker and a 1 KiB value.
2. Its files are copied while the store is still open, as a crash leaves them: the batches are in the 53,848-byte WAL only.
3. Each case damages the copy's WAL. Each mode opens the copy read-only with paranoid checks and reads the marker and the last sequence number. Each batch takes two sequence numbers.
4. The WAL framing check reads the damaged file without RocksDB, as ADR 0006 rule 3 proposes. It walks the 32 KiB blocks to the first record whose masked CRC32C over type and payload fails, then looks at every later offset for an intact record. "Tail only" means there is none.

| WAL damage | `AbsoluteConsistency` (today's witness read) | `TolerateCorruptedTailRecords` | `PointInTimeRecovery` | `SkipAnyCorruptedRecords` | WAL framing check |
| --- | --- | --- | --- | --- | --- |
| None | 50 | 50 | 50 | 50 | no damage |
| Last record cut short by 100 bytes | refused: truncated record body | 49 | 49 | 49 | tail only |
| 4 KiB of zeros appended | 50 | 50 | 50 | 50 | tail only |
| 4 KiB of random bytes appended | refused: truncated record body | 50 | 50 | 50 | tail only |
| Last 300 bytes zeroed, size kept | refused: checksum mismatch | refused: checksum mismatch | 49 | 49 | tail only |
| One byte flipped in the last record | refused: checksum mismatch | refused: checksum mismatch | 49 | 49 | tail only |
| One byte flipped in the middle | refused: checksum mismatch | refused: checksum mismatch | 25 (sequence 50) | 50 (sequence 100) | refused |
| Middle flip and last record cut short | refused: checksum mismatch | refused: checksum mismatch | 25 (sequence 50) | 49 (sequence 98) | refused |
| One byte flipped at offset 33,000, in the last block | refused: checksum mismatch | refused: checksum mismatch | 30 (sequence 60) | 30 (sequence 60) | refused |
| One byte flipped 5,000 bytes before the end | refused: checksum mismatch | refused: checksum mismatch | 45 (sequence 90) | 45 (sequence 90) | refused |
| One byte flipped at offset 20,000, in the first block | refused: checksum mismatch | refused: checksum mismatch | 18 (sequence 36) | 50 (sequence 100) | refused |

Findings:

- **The strict read refuses ordinary tail damage.** A record cut short, which is what a crash during a write can leave, makes today's witness read refuse the start. So does a zeroed tail whose size survived, the shape the kernel's "failed to convert unwritten extents" can leave after a write error (seen in the [disk fault probe](2026-12-08-disk-fault-layer.md)). Such a voter can never restart without an operator, and M1 has no repair tool.
- **No single mode is right.**
  - `TolerateCorruptedTailRecords` still refuses a zeroed tail.
  - `PointInTimeRecovery` opens everything. After a flip in the middle it silently returns position 25 instead of 50, hiding damage to synced data.
  - `SkipAnyCorruptedRecords` reads past the damage and returns records after it.
- **Comparing the two permissive modes is not enough.** The first version of ADR 0006 proposed to accept the point-in-time marker when `PointInTimeRecovery` and `SkipAnyCorruptedRecords` reported the same last sequence number. The independent review found the hole: after a bad record, RocksDB's reader skips the rest of its 32 KiB block, so damage anywhere in the last block passes. The probe confirms it at offsets 33,000 and 5,000 bytes before the end, where both modes report 30 or 45 of 50 although intact batches follow.
- **The framing check separates the cases.** It found an intact record after the damage in all five cases where one exists, and accepted all five tail cases. The zeros case passes the strict read anyway.

Limits of the probe:

- The damage is made to files, not by a disk. The real write errors and power-loss cuts of M1-04 never produced a torn tail: dm-flakey drops or fails whole writes, and every restart there passed the strict read.
- Only the WAL was damaged. A damaged MANIFEST fails the paranoid open; damaged SST files were not probed, and a read-only open checks only the blocks it reads.
- One store and one WAL file, with RocksDB's default record format (no recycled WAL files). With four column families several WAL files are normal; damage at the end of an earlier WAL file was not probed, and the ADR refuses it.
- macOS file system only. The read-only open writes nothing (`openReadOnly`), which was not separately checked on Linux.

## Review of the implementation (M1-04e)

The independent review of the M1-04e implementation (December 9, 2026) reproduced two states on RocksDB JNI 9.10.0 that the framing check of the first ADR wording refused, although only the unsynced last batch was damaged:

- **A header cut short at the end of the file.** The file cut 3 bytes past the start of the last record: `AbsoluteConsistency` fails with `Corruption` "truncated header", `PointInTimeRecovery` returns the previous batch, and the check treated the short remainder as a block trailer and reported the WAL intact. A power loss can keep only the page before the boundary that the header crosses.
- **A fragmented last batch persisted out of order.** A batch larger than the rest of its block is written as a first fragment and middle or last fragments at the start of the next blocks. With the first fragment zeroed and its last fragment kept, `AbsoluteConsistency` fails with "missing start of fragmented record", `PointInTimeRecovery` returns the previous batch, and the check refused because an intact record followed.

The check now treats a short remainder at the end of the file as not intact, and after the damage refuses only an intact record that starts a batch (full, first, metadata or unknown type). `PointRecoveryWitnessTest` covers both shapes. The review also found that a restart without a base did not sync the voter directory after creating the new generation, which is now done, and that an install reload could retire a generation while the node closed, which it no longer does.

## A full disk today

What fills a voter's filesystem:

- the retained Raft log, which grows until a checkpoint lets Ratis purge it; the default purge bound keeps entries that a lagging or dead follower still needs ([Lagging follower and the purge bound](../features/point-reference.md#lagging-follower-and-the-purge-bound));
- the live generation, with RocksDB space amplification;
- every old generation, never deleted;
- the published checkpoint image, which shares files with the live store through hard links until compaction rewrites them;
- staging for one checkpoint, and for an install a fetched image of up to 8 GiB (`LocalCheckpoints.MAX_BYTES`);
- the views pinned by scans (measured by M1-03e).

What happens when it is full:

- A RocksDB write fails with a `RocksDBException`. Since M1-04c that is a `StorageFailure`, and the node fails stop.
- A failed Raft log write fails stop through `notifyLogFailed` (M1-04b). Whether a failed segment allocation reaches that callback was not traced: Ratis 3.2.1 calls it only for a failed `WriteLog` or `FinalizeLogSegment` task (ADR 0005).
- The restart then needs room for another generation, while the old ones stay. It likely fails again with the disk still full: a crash loop, which the M1-04c review predicted. This was not run.

How other systems handle it (documentation read December 8, 2026):

| System | Behavior | Source |
| --- | --- | --- |
| etcd | When the backend exceeds its space quota, a cluster-wide `NOSPACE` alarm puts the cluster in a maintenance mode that accepts only key reads and deletes. Writes come back after compaction, defragmentation and an explicit disarm. | [etcd 3.5 maintenance guide](https://etcd.io/docs/v3.5/op-guide/maintenance/) |
| TiKV | A placeholder file (`space_placeholder_file`, size `storage.reserve-space`) holds back space. Below the reserve TiKV rejects writes, and an operator can delete the file to restart a node that ran out. Whether deletes stay allowed is a stated goal, not documented behavior. | [TiKV storage configuration](https://tikv.org/docs/4.0/tasks/configure/storage/), [tikv#10537](https://github.com/tikv/tikv/issues/10537) |
| CockroachDB | Creates an emergency ballast file at startup. A node that ran out of space shuts down and cannot restart until an operator deletes the ballast or adds space. | [cockroach debug ballast](https://www.cockroachlabs.com/docs/stable/cockroach-debug-ballast) |
| RocksDB | Can recover by itself from out-of-space background errors through `SstFileManager`, after free space returns. | [Background error handling, wiki mirror](https://github-wiki-see.page/m/cz2h/rocksdb/wiki/Background-Error-Handling), [RocksDB #8376](https://git.nextgraph.org/NextGraph/rocksdb/commit/58162835d11aa3bb83123da8afba59dba0247572) |

The RocksDB pages are a mirror and a commit, not the official wiki, which the search did not return. The TiKV defaults differ between versions and were not checked. Common to all three databases: stop admitting growth before the filesystem is full, keep a reserve for recovery, and keep reads available.

## Recommendation

See ADR 0006:

- a witness ledger that replaces old generations as the record of applied positions, so that a restart deletes them before it rebuilds;
- a tail-only fallback for a damaged witness WAL;
- leader-side space admission with two thresholds;
- a restart preflight;
- fail stop on any storage write failure, kept.

Experiments still needed, as acceptance tests of the ADR:

- The probe's damage shapes through `PointRecoveryWitness`, and a restart over each.
- A small dm-flakey device filled to each threshold.
- A restart loop that no longer grows the voter directory.
