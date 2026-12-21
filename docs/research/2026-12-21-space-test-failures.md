# M1-24: why `PointImageSpaceDiskFaultIT` fails on the Linux runner

Backlog task M1-24. December 21–22, 2026. Question: does the leader in
`aLeaderKeepsItsLogBoundedAndReachesLowBeforeCritical` fail to free space (an ADR 0006 or ADR 0009 defect), or is
the test's 180 s bound too short? And why did one copy on the M1-22 branch get `UNAVAILABLE` instead of
`RESOURCE_EXHAUSTED`: is it unrelated to the directory syncs M1-22 added?

**Answers.**
- The leader that never returns to Normal holds a checkpoint image that compaction made the only owner of about
  500 MiB, and it never replaces that image because nothing new is applied after the last Delete. It is stuck, not
  slow: an ADR 0006/0009 liveness defect. A longer bound would not help.
- The new `UNAVAILABLE` is a leader change caused by Ratis's own per-entry log flushes, which took about 300 ms on all
  three voters. No M1-22 step was slow in that window, so this occurrence is not caused by the directory syncs. Those
  syncs do lengthen the log worker's stalls of the same kind, so "unrelated" does not hold in general. The M1-22
  branch's earlier occurrence predates the timing logs and cannot be attributed.

## Method

The patched `SegmentedRaftLogWorker` logs each segment roll with the time spent queued, closing, syncing, renaming and
syncing the directory. It warns about any flush, force, segment creation or wait to queue a task that takes 50 ms or
more. The patched `RaftStorageMetadataFileImpl` warns about a slow term and vote write. Behavior is unchanged
(`ratis-patch/README.md`). The test keeps every voter's whole console. Before the cluster closes, it writes the
victim's files with their sizes and hard-link counts, and copies RocksDB's `LOG`.

All runs are `disk-faults.yml` on the GitHub Linux x86-64 runner, test method
`PointImageSpaceDiskFaultIT#aLeaderKeepsItsLogBoundedAndReachesLowBeforeCritical`, 10 parallel copies:

```
gh workflow run disk-faults.yml -R hisardb/hisardb --ref <branch> \
  -f tests='PointImageSpaceDiskFaultIT#aLeaderKeepsItsLogBoundedAndReachesLowBeforeCritical' \
  -f copies='[1,2,3,4,5,6,7,8,9,10]'
gh run download <run> -R hisardb/hisardb -D <dir>
python3 scripts/research/m1_24_roll_times.py <dir>
```

| Run | Build | Pass | Stuck below Normal | `UNAVAILABLE` |
| --- | --- | --- | --- | --- |
| [50885275041](https://github.com/hisardb/hisardb/actions/runs/50885275041) | `m1-24` at `06441c5` (timing logs) | 6 | 3 (one as a Delete rejected for 180 s) | 1 |
| [50885280622](https://github.com/hisardb/hisardb/actions/runs/50885280622) | `m1-24-nosync` at `45799cd`: the same, with every M1-22 sync skipped (research only) | 8 | 2 | 0 |
| [50892556278](https://github.com/hisardb/hisardb/actions/runs/50892556278) | `m1-24` at `36a3762` (file listing and RocksDB log) | 9 | 1 | 0 |

The disk fault suite on `main` at `6c41f5f` ([run 50889622198](https://github.com/hisardb/hisardb/actions/runs/50889622198))
passed, this test included. The failure is intermittent.

## The leader that stays below Normal

Copy 4 of run 50892556278 (the run with the file listing):

1. The Deletes finish. At 20:39:16.148 the leader publishes a checkpoint image at index 6040, its last applied index.
2. At 20:39:16.857, RocksDB finishes a compaction (job 288) and deletes the table files it replaced. Most of them are
   now linked only from the image.
3. Until the test gives up at 20:42:16, the leader stays at index 6040. Every second, below Normal, it asks for a
   checkpoint. `takeSnapshot` starts none, since nothing was applied after the published base. Ratis logs "Successfully take
   snapshot at index -1", or the same base again every 10 s.
4. At the end the device has 375 MB usable. Normal needs `R + H` = 384 MiB, so the leader stays Low and rejects every
   Put. The image `image-…6040-…` holds 15 files of 502.6 MiB with a link count of 1, which nothing else uses. The
   live store holds about 36 MiB, the Raft log 8 MiB.

The passing copy 1 ends with no file linked only from the image (155 MiB of images, all shared with the store).

So whether the leader recovers depends on timing. It recovers only if the last capture follows the compaction that
frees the deleted values. When the compaction comes later, the image keeps the old files until something is applied
again. At Low only Deletes are admitted, and a client that only retries Puts never sends one. ADR 0006 promises that
the node returns to service by itself once space returns. Here the deleted data's space never returns while the image
that holds it stays current.

The first two runs show the same signature in all five stuck copies: at the end the snapshot index equals the applied
index (6061, 6029, 5636, 6034, 6026), and no checkpoint at a new index follows. They have no file listing, so the image size there is inferred, not measured. In
three of those copies the device also reached 0 usable bytes during the Deletes, and a checkpoint capture failed with
`ENOSPC` (copy 6 of run 50885275041). Compaction output next to images that still hold the old files is the space the
[M1-11 amendment of ADR 0006](../adr/0006-storage-failure-restart-and-disk-full.md) says `R` and `H` do not budget
for. The voter stayed up.

### Options

1. **Recapture at the same index when the image diverged.** While the level is below Normal, `takeSnapshot` may
   capture and publish a new image at the already published index if the current image holds files the live store no
   longer has. The new image releases the old one through the normal retention rules. It needs an ADR 0009 amendment:
   a base republished at an equal index, its pointer swap, and the install and transfer readers that may still hold
   the old image.
2. **A no-op entry.** The leader proposes an empty command when it stays below Normal with nothing new applied. The
   next checkpoint then covers a new index. It adds a replicated command and proposes entries at Low. Followers are
   not helped, since they cannot propose.
3. **Change only the test** (send a Delete before waiting for Normal). This hides the defect and is rejected.

Recommendation: option 1, with a test that holds a compaction behind a capture and checks that the level returns
to Normal without new writes.

## The `UNAVAILABLE`

Copy 1 of run 50885275041. The leader (voter 0, on the small device) stepped down at 19:57:16.058 with
`LOST_MAJORITY_HEARTBEATS`: "Election timeout: 300ms", and for both followers `lastRpcSendTime` was 317–319 ms and
`lastRpcResponseTime` 309–311 ms. In the 1.2 s before:

- voter 0: flushes of 395, 277 and 314 ms (the last ended 2 ms before the step-down);
- voters 1 and 2, on the runner's normal disk: flushes of 319, 198, 318 and 326 ms.

There is no other slow step on any voter in that window, and no M1-22 step of 50 ms or more. The leader's roll of
segment 3606–3621 ran after the step-down (sync 24 ms, directory sync 3 ms). The flush is Ratis's `WriteLog` sync of
each entry (`forceSyncNum` 1, 1 MiB entries). It predates M1-22.

On this runner such flushes are common in both builds, on every voter. Per run of 10 copies, voter 0 had 3885
(syncs on) and 6471 (syncs off) flushes of 50 ms or more: median about 120 ms, p99 about 850 ms, maximum 2.2 s and
3.3 s. A single one can exceed the 150–300 ms election timeout pinned in M1-07. So a leader change in the middle of
this test does not need M1-22's syncs. The test treats it as a failure, because it talks to voter 0 only and expects
`RESOURCE_EXHAUSTED`.

M1-22's syncs make the log worker's stalls longer. On voter 0, a roll takes p99 672 ms and at most 2744 ms with them,
against 233 ms and 970 ms without. The sync after the truncation reaches p99 558 ms and 1789 ms; the directory syncs
reach 1445 ms. A stall of that length delays later entries' flushes in the same way. The roll on the M1-22 branch
(run 50514060809, about 400 ms between "Rolling" and "Rolled") includes the queue wait, the close and the new file
force. It may have been either.

One leader change in 10 copies with the syncs, against none without, does not separate the builds. In the periodic
`RAFT-STATE` samples, the leader's freshest follower response was never older than 128 ms with the syncs, and once
597 ms without.

### Consequences

- The test needs to survive a leader change. On `UNAVAILABLE`, it should make voter 0 leader again (`cluster.lead`)
  and retry with the same mutation ID. Its subject is the space levels of the voter on the small device, not leader
  stability under this disk.
- The leader change itself is a timing question for M1-07: with 1 MiB entries on this disk, a Raft log sync exceeds
  the election timeout. M1-07 measured no leader change under its fsync load, which used smaller entries.

## Limits

- Three runs on one runner type and kernel (7.0.0-1018-aws); loop devices over the runner's disk.
- The image size is measured in one stuck copy; the other four match by log signature only.
- Ten copies per build cannot compare the leader-change rates of the two builds.
