# Raft storage changes Ratis does not sync (M1-21)

**Task.** M1-21 in the [backlog](../BACKLOG.md), found during M1-20.

**Question.** Ratis 3.2.1 creates, renames, truncates and deletes Raft storage files without syncing the directory that names them. After a power loss, can a voter then vote or acknowledge with state it lost? The task names two cases:
- a truncation that was undone, or an acknowledged entry whose segment file vanished;
- a second finding of the M1-20 review: Ratis ignores a failed sync of entries that a checkpoint install covered meanwhile.

**Answer.** Yes, through a path the task did not name: the term and vote.

- **The term and vote.** Ratis writes them to `raft-meta` as follows: write a temporary file, sync it, rename it over the old file. The directory is never synced. Ratis replies to a vote request right after that write.
  - On ext4, on ext4 with fast commits, and on XFS, a power cut after that write brought back the old `raft-meta` in 15 of 15 runs. A synced log append afterward did not commit the rename either; a directory sync after the rename did.
  - A voter can therefore forget a vote it granted, or a term it adopted, and vote again in the same term after its restart. Raft then allows two leaders in one term.
- **Log truncation and segment files.** On the same three filesystems, no hazard was measured. Every segment step was durable once the next new segment's data was synced, which happens before any later entry is acknowledged.
  - The fsync of a new file made its name durable, and every earlier namespace change with it. That is how these filesystems work, not a POSIX or Linux promise.
  - A real truncation at the voter level survived a power cut 5 of 5 times.
  - Every other state a power loss can leave between these steps is one the voter durably held before, or one the restart's log check refuses.
- **The install race** costs availability only.

**Decision (December 19, 2026):** the maintainer approved option A with `raft-meta.conf` added; M1-22 implemented it as an amendment to [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-directory-syncs-in-raft-storage-m1-22-accepted-maintainer-approval-december-19-2026), which records the evidence. See [Options](#options).

## Sources

- **Ratis 3.2.1 source:**
  - `RaftServerImpl.requestVote`, in HisarDB's patched copy, around line 1470: the voter grants the vote, calls `state.persistMetadata()`, then builds the reply;
  - `ServerState.persistMetadata` → `SegmentedRaftLog.persistMetadata` → `RaftStorageMetadataFileImpl.persist`, which writes through `AtomicFileOutputStream`;
  - `SegmentedRaftLogWorker`: `StartLogSegment`, `FinalizeLogSegment`, `TruncateLog`, the worker loop and `syncWithSnapshot`;
  - `SegmentedRaftLogCache.truncate` and `validateAdding`;
  - `LogSegment.loadSegment`;
  - `SegmentedRaftLog.onSnapshotInstalled`, in HisarDB's patched copy.
- **`ratis-common` 3.2.1 bytecode (`javap -c`):**
  - `AtomicFileOutputStream.close` closes the temporary file, whose stream forces it at close, then calls `FileUtils.move`;
  - `FileUtils.truncateFile` calls `FileChannel.truncate` with no `force`;
  - `FileUtils.move` calls `Files.move`.
  - Nothing syncs a directory.
- **Apache Ratis `master`** (read December 19, 2026; no commit shown): `AtomicFileOutputStream.close` and `FileUtils` are unchanged in this respect. `FileUtils` has no method that syncs a directory.
- **Linux man-pages 6.20, [fsync(2)](https://man7.org/linux/man-pages/man2/fsync.2.html) (February 8, 2026):** a file's fsync does not necessarily make its directory entry durable, and a separate fsync of the directory is needed. `fdatasync` still flushes metadata that a later read needs, such as the file size.

## What Ratis does

| Step | File operations | Synced |
| --- | --- | --- |
| Persist term and vote (`raft-meta`), before a vote reply and at every term change | write `raft-meta.tmp`, `force(true)`, rename over `raft-meta` | the temporary file only |
| `StartLogSegment` | create `log_inprogress_<start>`, write the header, preallocate | nothing; the first `WriteLog` syncs the data with `fdatasync` |
| `WriteLog` | append entries | `fdatasync` before the next task (pinned by HisarDB, M1-20) |
| `FinalizeLogSegment` (roll) | truncate the padding, rename to `log_<start>-<end>` | nothing |
| `TruncateLog` | delete later segments, truncate the segment that holds the truncation point, rename it | nothing |
| Purge | delete segments the base covers | nothing |
| `raft-meta.conf` | like `raft-meta` | the temporary file only; Ratis ignores write errors here |

## What a power loss can leave

| State after the power loss | Outcome |
| --- | --- |
| **`raft-meta` from before the last vote or term change** | **The voter can grant a second vote in a term, or accept a deposed leader's appends. Raft safety is violated.** |
| **A new segment's data is durable, but its name is not** | **The follower loses entries it acknowledged. Raft safety is violated.** Not observed on the three filesystems; POSIX allows it. |
| Nothing after a truncation is durable | The log the voter durably held before, and it acknowledged nothing after the truncation: safe. |
| The truncation is durable, the next append is not | A shorter log; the lost entries were never acknowledged: safe. |
| The next append is durable, but the truncation, a rename or a deletion is not | Overlapping segments or two open segments. `RatisLogRecovery.verify` refuses with "gap, overlap or repeated open segment", and so would Ratis (`validateAdding`). Availability only. |
| A segment truncated but not renamed, or renamed with its old length back | "Closed Raft segment does not match its declared range or length": refused. Availability only. A plain kill reaches the first of the two. Neither can occur since M1-43 ([ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md)). |
| A purge's deletion is lost | Segments below the base come back as a contiguous prefix. |
| `raft-meta.conf` from before its last write | The configuration is fixed in HisarDB, so the old file holds the same voters. The restart compares it with the log. |

Truncation never leaves an acknowledged gap. `SegmentedRaftLogCache.truncate` always leaves no open segment, so the next appended entry goes into a new file. HisarDB's patched `RaftServerImpl` (ADR 0005) acknowledges only flushed entries, and none above an append that may still be truncating. So no entry at or after the truncation point is acknowledged before a new file's data was synced.

## Probe

[`RaftLogMetadataDiskFaultIT`](../../server/src/test/java/io/github/hisardb/point/RaftLogMetadataDiskFaultIT.java) runs in the disk fault workflow:
- It repeats each Ratis step with the device's writeback held: `vm.dirty_*` raised, and on ext4 `commit=3600`. Nothing reaches the device unless something syncs it.
- After each scenario it cuts power.
- It runs on ext4, ext4 with `fast_commit`, and XFS.
- Two controls change metadata and sync nothing. The test asserts that both are lost; if either survived, the cut would be keeping unsynced metadata and the other observations would prove nothing.

```bash
gh workflow run disk-faults.yml --ref <branch> -f tests=RaftLogMetadataDiskFaultIT -f copies='[1,2,3,4,5]'
```

[Run 50493496239](https://github.com/hisardb/hisardb/actions/runs/50493496239) at `3dfee09` (kernel 7.0, x86-64) gave the same result in all 15 cases: 5 copies on each of the three filesystems. Runs [50492837700](https://github.com/hisardb/hisardb/actions/runs/50492837700) (ext4, XFS) and [50493152288](https://github.com/hisardb/hisardb/actions/runs/50493152288) (all three) agree on the segment steps.

| Scenario (Ratis step) | After the cut |
| --- | --- |
| Control: create and write, no sync | file absent |
| Control: truncate and rename, no sync | old name with its old length; new name absent |
| **Vote: temporary file synced, renamed over `raft-meta`** | **old content; the new vote only in `raft-meta.tmp`** |
| **Vote, then a log append into preallocated space, `fdatasync`** | **old content** |
| Vote, then the directory synced (the proposed patch) | new content |
| New segment: create, write, `fdatasync` | present with its data |
| Roll: rename, then a new file written and `fdatasync`ed | closed name present, old name absent, new file present |
| Truncation: truncate, rename, then a new file written and `fdatasync`ed | truncated length under the new name, old name absent, new file present |
| Deleted open segment: delete, create the same name, write, `fdatasync` | the new content |

A rename that replaces a file waits for the next journal commit. On ext4 that commit comes from the timer (5 s by default) or from a sync that needs one. Overwriting preallocated space does not need one, so a steady log append does not shorten the window. A new file's `fdatasync` needs a commit, so on these filesystems each new segment carries the changes made before it.

## Voter-level test

[`PointRaftLogTruncationDiskFaultIT`](../../server/src/test/java/io/github/hisardb/point/PointRaftLogTruncationDiskFaultIT.java) drives a real truncation:
1. A leader alone appends Puts that never commit.
2. The other two voters elect a leader of a newer term, which commits other entries at those indexes.
3. The old leader restarts with its writeback held. It truncates, appends and reports the new entries flushed.
4. Its device then loses power at once.

The log must hold the new leader's entries at every stranded index and every entry the victim reported flushed, and the victim must restart and catch up. [Run 50493496239](https://github.com/hisardb/hisardb/actions/runs/50493496239): 5 of 5 passed on ext4. The runs covered both Ratis paths:
- truncating inside the open segment, for example `log_inprogress_18` (entries 18–38) became `log_18-35` and `log_inprogress_36`;
- deleting the open segment and creating it again under the same name.

The earliest runs of this test failed in the test itself: it read the stranded range from the Raft state file, which lags.

The listing of one run also shows the vote hazard on a real voter: after the cut, `raft-meta.conf.tmp` remained next to the old `raft-meta.conf`.

## The install race

When a task fails with an `IOException` and its end index is below `lastWrittenIndex`, the worker logs "There should be a snapshot installed" and does not fail. A follower install sets `lastWrittenIndex` to the base index (`syncWithSnapshot`). A sync of entries at or below the base that fails during the install is therefore ignored, and ADR 0007's fail stop does not happen.

`onSnapshotInstalled` then closes the open segment if the base covers it, and purges what the base covers. So the file that holds the failed pages is usually deleted; otherwise a power loss leaves a segment the restart's log check refuses. The entries are in the installed base either way, and the next write to a failing device fails stop.

Decision: record this as a limit; no change.

## Options

| Option | What it takes | Assessment |
| --- | --- | --- |
| **A. Patch `hisardb-ratis-server`: sync the directory after each rename, creation and deletion in Raft storage** | `RaftStorageMetadataFileImpl.persist` syncs the directory after the rename, so before the vote reply. `SegmentedRaftLogWorker` syncs the directory after `StartLogSegment` creates a file (before its first entry is acknowledged), after `FinalizeLogSegment`, and after `TruncateLog`, and forces the truncated file. An amendment to ADR 0005: two more patched classes and an upstream issue. | **Recommended.** It closes the measured vote hazard, and makes the segment steps POSIX-correct instead of relying on journal order. The cost is one directory sync per vote or term change, per segment roll (every 32 MiB at the default size) and per truncation. The truncation part also removes the refused starts. `raft-meta.conf` can follow, for consistency. |
| B. Patch only `raft-meta` | `RaftStorageMetadataFileImpl` only | Closes the measured hazard with the smallest patch. The segment steps keep relying on ext4/XFS behavior, which is measured here but not promised. |
| C. Mount the Raft volume with `dirsync` | A deployment rule (a StorageClass `mountOptions` entry) | Not measured here. Safety would depend on how every volume is mounted, which the process cannot check and an orchestrator does not enforce. Rejected as the main fix. It could serve as an interim workaround. |
| D. Persist the vote from HisarDB | — | Not possible without a patch: Ratis writes and reads `raft-meta` itself. |

## Limits

- One kernel (7.0) and one runner type. ext4 with default options and with `fast_commit`; XFS with default options.
- The cut model counts what reached the device mapper as durable. A device that ignores cache flushes is outside it.
- The voter-level truncation test runs on ext4 only. M1-22 added the voter-level test of the vote hazard, `PointRaftMetadataDiskFaultIT`: it lost the vote 5 of 5 times without the patch. It needs the follower to refuse AppendEntries, because the new leader's first entry otherwise commits the journal within milliseconds of the vote.
