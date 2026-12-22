# Raft log pages a failed sync left clean (M1-20)

**Task.** M1-20 in the [backlog](../BACKLOG.md), found by the M1-19 review.

**Question.** After a Raft log sync fails with EIO, [ADR 0007](../adr/0007-local-storage-io-errors-fail-stop.md) fails stop. The orchestrator restarts the voter. On Kubernetes that restart is a container restart on the same node, with the volume still mounted, so the restart runs on the same kernel and the same page cache. How does the restart learn what the device actually holds?

**Answer.** On Linux the restart cannot learn this from a sync, but it can make the device match what it reads.

Measured on the disk fault runner:
- After the failed sync, the page cache keeps the new data, marked clean.
- The device holds the old content.
- Every later sync on a new descriptor succeeds without writing anything.
- A power loss then drops the data.

So M1-19's startup sync does not help, and a restarted voter counts entries the device never received as flushed.

**Corrected on December 22, 2026 (M1-31):** the rewrite in place, described below as option D, does not help if the failed sync had to allocate blocks. The restart now replaces the segment with a synced copy: see [the correction](#correction-new-blocks-m1-31).

**The fix.** At start, before the sync, each open Raft segment is rewritten in place through the page cache, which marks its pages dirty again, and synced chunk by chunk.
- Without the fix, the new disk fault test failed 3 of 3 times: the restarted voter reported the entry flushed, and a power cut lost it.
- With the fix, see the evidence below.

No deployment rule and no native code is needed.

## Sources

Read on December 19, 2026.

- J. Rebello et al., [Can Applications Recover from fsync Failures?](https://www.usenix.org/conference/atc20/presentation/rebello), USENIX ATC 2020. The abstract states that after a failed fsync, ext4, XFS and Btrfs mark the pages clean, while page content and failure reporting vary. The body of the PDF could not be read here, so the per-filesystem details are taken from the probe below, not from the paper.
- LWN, [PostgreSQL's fsync() surprise](https://lwn.net/Articles/752063/) (April 18, 2018). Failed pages are usually discarded in the sense of being marked clean. A read after the failure may return something other than what is on the device. The kernel developers quoted recommend direct I/O.
- LWN, [Improved block-layer error handling](https://lwn.net/Articles/724307/) (June 2, 2017): errseq, merged in 4.13 with changes in 4.16.
- Kernel documentation, [errseq_t](https://docs.kernel.org/core-api/errseq.html) and [VFS: handling errors during writeback](https://docs.kernel.org/filesystems/vfs.html):
  - each error is reported once to a subscriber;
  - a sampler opened after the error sees it only if nobody has seen it yet;
  - later calls return 0 until another error occurs.
  - Nothing says that a later sync rewrites the pages.
- Ratis 3.2.1 source:
  - `SegmentedRaftLogWorker`: `WriteLog`, `flushIfNecessary`, `FinalizeLogSegment` and `TruncateLog`;
  - `SegmentedRaftLogOutputStream`;
  - `RaftStorageMetadataFileImpl`.

## Probe

[`FailedSyncPageCacheDiskFaultIT`](../../server/src/test/java/io/github/hisardb/point/FailedSyncPageCacheDiskFaultIT.java) runs in the disk fault workflow:

```bash
gh workflow run disk-faults.yml --ref <branch> -f tests=FailedSyncPageCacheDiskFaultIT
```

Setup:
- ext4 on dm-flakey over a loop device.
- Each file is laid out like a Ratis segment: zeros written and synced, then 1 MiB of `A`, synced.
- With the device failing writes (`error_writes`), 256 KiB of `B` is written at offset 1 MiB, and the sync throws.
- The device is then made healthy again without a remount (`healWrites`).
- One file is not preallocated: there, `B` extends the file.

Result of [run 50414553173](https://github.com/hisardb/hisardb/actions/runs/50414553173) (kernel `7.0.0-1020-azure`, x86-64, ext4 with default options):

| Observation | Preallocated file | Extended file |
| --- | --- | --- |
| First sync while writes fail | `IOException: Input/output error` | the same |
| Cached read of the new range after healing | all `B` | all `B` |
| `O_DIRECT` read of the same range (the device) | all zeros | all zeros |
| File size after healing | unchanged | extended (1,310,720) |
| Sync on a new descriptor, twice | both succeed | both succeed |
| After a power-loss cut | zeros: `B` is lost | size kept, zeros: `B` is lost |
| Rewritten through the cache and synced, then cut | `B` survives | not tried |

A sync that succeeds after a failed one therefore proves nothing about the data the failed one covered. The rewrite does: an `O_DIRECT` read right after it already returns `B`.

## Where such pages can be

- **Raft log.** Only an open segment (`log_inprogress_*`) can hold data whose sync failed while the process went on:
  - Each `WriteLog` that is followed by a task that is not a `WriteLog` syncs (`shouldFlush`), so the data of a segment is synced before `FinalizeLogSegment` renames it.
  - A failed sync fails the task, and every later task fails with it. The node then fails stop (ADR 0005, ADR 0007).
  - `FinalizeLogSegment` closes the stream with `IOUtils.cleanup`, which drops an exception. By then nothing is left to write, so only an error that a sync already reported could be dropped there.
  - This needs every write synced before the next task: `RatisPointNode.properties` pins sync flush with `forceSyncNum=1` and now refuses a tuning that changes it.
  - One exception, found by the review: the worker ignores a failed sync of entries that a checkpoint install covered meanwhile (`syncWithSnapshot` on another thread). A later `FinalizeLogSegment` then re-syncs the same descriptor, which succeeds, and closes the segment over failed pages without a fail stop. The published base holds those entries, so after a power loss the log check refuses the closed segment: a lost start, not a lost write. M1-21 tracks it.
- **The state machine.** Every restart rebuilds a new store generation from the published base and the log, so a store page that a failed sync left clean is never trusted. The witness read from the old generation is a lower bound: the log must hold that position.
- **Checkpoint images and pointer.** A failed sync fails the publication, so the pointer never names the image.
- **Raft metadata.** `raft-meta` and `raft-meta.conf` are written to a temporary file, synced and renamed. A failed sync aborts the write and leaves the old file.
- **Small records.** The ledger, `install-base`, `rebuilt-base` and `point-rebuilds` use the same pattern, with a directory sync.

## Options

| Option | How the restart learns what the device holds | Assessment |
| --- | --- | --- |
| A. Deployment rule: a log I/O fail stop needs a fresh page cache (new node or reboot) | The orchestrator gives it a cache that never held the pages | Rejected. Kubernetes restarts a container in place with the volume mounted, and the process cannot tell the orchestrator to move it. The rule would rely on operator discipline for a safety property. |
| B. Re-read the log with `O_DIRECT` and compare it with the cached read | It sees the device directly | Detects the problem but cannot fix it: Ratis reads through the cache. On a mismatch the start could only refuse, which costs availability, and every start pays a second full read of the log. |
| C. Drop the log's pages from the cache (`posix_fadvise(POSIX_FADV_DONTNEED)`) after the sync, so that Ratis reads the device | Ratis reads from the device | Works for clean pages, but Java has no `fadvise`: it would need the FFM API and native access (a restricted method in Java 25). The advice is not binding, and the entries that the device lost then simply vanish from the log, which is safe because they were never acknowledged. |
| **D. Rewrite each open segment through the cache and sync it** | The device is made to hold what the voter reads | **Chosen.** Pure Java and local to M1-19's startup sync. The extra cost is at most one open segment per start (32 MiB at the Ratis default). Making durable entries the old process wrote but could not sync is safe: they are in the voter's log anyway, and the leader truncates them if they conflict. If the device still fails, the sync fails the start. |

## Decision and implementation

*This section describes the first version, which M1-31 replaced: see [the correction](#correction-new-blocks-m1-31).*

`RatisLogRecovery.syncRetained` rewrites every open segment before it syncs each file and the directories. The rewrite reads 1 MiB, writes it back at the same offset and calls `force(false)`, in file order. A power loss during the rewrite leaves a synced prefix of what the voter read. The chunk being written may persist only some of its pages, so the result can include zeros inside the last record or before later data. Failed pages that the kernel evicted before the restart give the same shapes. The restart's log check refuses both: zeros followed by data fail with "Unexpected bytes after the complete open Raft entries", and zeros inside a record fail its checksum. The voter then needs an operator, as after a power loss during an append.

The rewrite's first sync on a new descriptor may report a writeback error that no one has seen yet, for example when the process was killed before its own sync. That start fails, and the next start does not see the error again and goes on. One EIO at start therefore does not by itself mean a dead disk. If the ext4 journal aborted, the volume is read-only, and opening the segment for writing fails the start until the volume is repaired. A read-only log volume now always fails the start.

## Independent review

A read-only review of the code, the Ratis 3.2.1 sources and the tests found no blocker. Its findings and what was done:

| Finding | Disposition |
| --- | --- |
| Important: Ratis can ignore a failed sync of entries an install covered, then close the segment over the failed pages | The javadoc and this note name the exception. Availability only, because the base covers the entries. Tracked in M1-21. |
| Important: the test injected the failure itself, into a file without padding, and nothing showed the failed state existed | A second test lets the voter's own Ratis sync fail in the preallocated layout, then fails stop, heals, restarts alone and cuts power. Both tests now assert, with an `O_DIRECT` read, that the device lacks what the cache holds. |
| Minor: a test tuning could weaken the log sync | The properties refuse unsafe flush, async flush and `forceSyncNum` other than 1. |
| Minor: "a synced prefix" overstated a torn rewrite | Corrected above. |
| Minor: an unseen writeback error fails one start; a read-only volume fails the start | Documented above. |
| Minor: cost, ENOSPC, stale blocks after eviction | Accepted: at most 32 MiB per start; checksums reject foreign data. |

The `cut()` model counts what reached the device mapper as durable, so it cannot catch a missing cache FLUSH. The rewrite uses `fdatasync`, which sends one.

## Evidence

- Without the fix: `PointRaftLogStartupSyncDiskFaultIT#aRestartedVoterDoesNotCountLogEntriesWhoseSyncFailedAsFlushed` failed 3 of 3 times in [run 50414877923](https://github.com/hisardb/hisardb/actions/runs/50414877923) at `b915be3`. The restarted victim reported `flushed=19`, and after the power cut entry 19 was missing.
- With the fix: run [50415253646](https://github.com/hisardb/hisardb/actions/runs/50415253646) at `113fd16` passed 5 of 5.
- After the review: both startup sync tests, the second letting the voter's own sync fail in Ratis's preallocated layout, passed 5 of 5 in [run 50424784945](https://github.com/hisardb/hisardb/actions/runs/50424784945) at `8af872e`. Before each restart an `O_DIRECT` read showed the failure state: 590 bytes (the copied entry) and 45 bytes (the voter's own failed write) in the cache but not on the device.
- At `8af872e`: the full disk fault suite, [run 50420956138](https://github.com/hisardb/hisardb/actions/runs/50420956138) (66 tests), CI [run 50420957410](https://github.com/hisardb/hisardb/actions/runs/50420957410) (409 tests) and local `mvn clean verify` passed.
- One local full build before that failed in `CheckpointTransferIT`: a race in the test since M1-09, fixed in `8af872e` (the base already covered the applied index, so no capture was refused).

## Correction: new blocks (M1-31)

A full disk fault run ([50972819051](https://github.com/hisardb/hisardb/actions/runs/50972819051)) failed in `PointRaftLogStartupSyncDiskFaultIT`: the restarted voter counted an entry as flushed, and the power cut lost it. The entry ended 39 bytes past a 4 KiB block boundary. In the earlier runs that were compared it had always fit into the last block. The table above had left this case, a rewrite of a file that the failed write extended, as "not tried".

[Run 50978835855](https://github.com/hisardb/hisardb/actions/runs/50978835855) (`6735c9f`, ext4, kernel 7.0) tried it, with the same result in 3 of 3 copies:

| After a failed sync that extended the file by 256 KiB, and healing | `O_DIRECT` read | After a power cut |
| --- | --- | --- |
| Synced again | zeros | zeros |
| **Rewritten in place and synced, both without an error** | zeros | zeros: the data is lost |
| **Copied to a new file, synced, renamed over the old one** | the data | the data survives |

The voter test with an entry of 10 KB, which always needs new blocks, failed in the same 3 copies, and the case without new blocks passed. A likely mechanism, not checked in the kernel source: the failed writeback allocates blocks but never marks them written, while the cached pages count as mapped. A later writeback then writes the data and leaves that mark out, so reads from the device return zeros.

**Who is affected.** Ratis writes entries over zeros that it has written ahead, so most entries need no new block. A sync that fails while it also covers a newly preallocated range does. An acknowledged write is at risk only if such a sync fails, the device heals, the voter restarts on the same kernel, and its machine then loses power.

**Fix.** `RatisLogRecovery.syncRetained` copies each open segment to `log_inprogress_<n>.copy`, syncs the copy, renames it over the segment and syncs the directory, before anything reads the log. The new file shares no page or block with the old one, so the result no longer depends on what a filesystem does with a failed page that is written again. It still depends on what the page cache shows at the restart (see the limits). A crash leaves the old segment, perhaps with a copy, which the next start removes. The copy needs room, at most 32 MiB. An independent review pointed out that a volume with less free space would then refuse every restart, although a restart also frees space; it showed the refusal for `syncRetained` alone. So without room the voter syncs the segment and compares it with an `O_DIRECT` read, and keeps it if both return the same bytes. If they differ, the start fails until there is room.

The comparison is used on ext4 and XFS only, where the tests saw the direct read bypass the page cache. On any other filesystem the start fails without room. The second review found that some of them accept `O_DIRECT` and still read through the cache: Btrfs with [compression](https://btrfs.readthedocs.io/en/latest/Compression.html), and OpenZFS up to 2.2. ext4 does the same for a file without support for direct reads, for example in an [encrypted directory](https://docs.kernel.org/filesystems/fscrypt.html#direct-i-o-support). The voter cannot see that, so the comparison proves nothing there. A quota error is not treated as a lack of room, and refuses the start.

**Evidence.** Each run repeats its tests in parallel copies.
- `PointRaftLogStartupSyncDiskFaultIT`, with an entry that needs new blocks: failed 3 of 3 before the fix, passed 5 of 5 with it on ext4 ([run 50979349122](https://github.com/hisardb/hisardb/actions/runs/50979349122)). The value of that entry was all zeros, which lost blocks also return, so only 79 bytes differed. With random bytes about 10,040 differed, and the test passed 3 of 3 ([run 50980384336](https://github.com/hisardb/hisardb/actions/runs/50980384336), in which another test failed).
- `RaftLogStartupCopyDiskFaultIT` runs the startup sync itself on ext4 and XFS and passed 3 of 3 ([run 50982417234](https://github.com/hisardb/hisardb/actions/runs/50982417234), `73f1aec`). After a failed sync that extended the segment, a full volume refuses the start, and with room the data survives a power cut. A healthy segment on a full volume does not stop the start.
- The same class restarts a whole voter on ext4 whose log volume has 9 MB free and an open segment of more than 10 MiB. It starts without the copy, catches up and equals the other voters, 3 of 3 times in the same run.
- The full suite ([50982730004](https://github.com/hisardb/hisardb/actions/runs/50982730004)) found a restart that failed after a power cut on ext4 **without a journal**: creating the copy returned EIO. The filesystem was at fault, not the copy: creating an empty file failed the same way in 3 of 3 copies ([50988806986](https://github.com/hisardb/hisardb/actions/runs/50988806986)), and the kernel logged "mounting unchecked fs, running e2fsck is recommended" and then "failed to insert inode 17: doubly allocated?". The power cut lost the inode bitmap, which nothing orders without a journal. The log entries were intact. Such a filesystem needs `e2fsck` after a power loss before it is mounted: a mount first can destroy synced files ([cause](2026-12-08-disk-fault-layer.md#mounting-ext4-without-a-journal-before-e2fsck)). The earlier restart created no file that early, so it may have hidden this. The truncation test now runs the check.
- Two earlier runs of that class failed in the test setup. In [50980384336](https://github.com/hisardb/hisardb/actions/runs/50980384336) it did not really fill XFS, and it synced the ext4 filesystem in a way that reported the old error again. In [50982014627](https://github.com/hisardb/hisardb/actions/runs/50982014627) it left its ballast file in the Raft directory, where the log check refuses foreign files.

Not tested: a kill or power cut inside the copy, the rename or the directory sync (argued from the order of the steps), Btrfs, and other kernels. A writeback error on the old file that no one has seen no longer fails the start, because the copy holds all that the voter reads.

## Limits

- The probe ran on one kernel and on ext4 only. On XFS only the M1-31 fix was tested, not the rewrite in place. Btrfs is untested; the paper reports that their page content after a failure differs.
- If the kernel evicts some failed pages before the restart and keeps others, the cached view holds a hole followed by data. The copy makes that view durable, and the restart's log check refuses a segment with bytes after its end. The voter then needs an operator, as before.
- The copy covers only the Raft log, by the argument above.
- Found while reading Ratis for this task, and outside its scope: a Ratis log truncation (`TruncateLog`) truncates (`FileChannel.truncate`) and renames (`Files.move`) segment files without a sync, as `javap` on `ratis-common` 3.2.1 shows. On ext4 the next sync's journal commit usually covers both, but nothing guarantees that. Backlog task M1-21 tracks it, with the install race above.
