# Which free space keeps ext4 from losing writes (M2-10)

**Question.** In the runs of [M2-08](2026-12-28-space-of-many-voters.md#ext4-can-lose-writes-on-a-nearly-full-volume) ext4 returned pages of zeros for files whose `fsync` had succeeded, on volumes that were nearly full. How much free space must every voter leave so that this cannot happen, also when it takes an image below the reserve or compacts after a replay?

**Answer.** No amount. The loss does not follow from the free space that a program can see: with more than 1.1 GiB free at every moment, 19 of 27 volumes lost synced data. It follows from how ext4 is mounted. Since Linux 7.0 the default options take a path in the kernel that can zero data next to a write that has just ended. With the mount option `dioread_lock` ext4 does not take that path for writes through the page cache: no loss in 9,765 files on 15 volumes that were completely full, and no measurable cost. So the rule has to be a requirement on the volume, not a floor.

## What happens in the kernel

This is read from the source of [Linux 7.0](https://github.com/torvalds/linux/blob/v7.0/fs/ext4/extents.c) and then traced in the runs below.

1. With the default options (`delalloc`, `dioread_nolock`) ext4 gives a file new blocks that are marked as unwritten, and clears the mark of a part when the write of that part has ended. Several writes into one such extent can be under way at the same time.
2. To clear the mark of a part only, ext4 splits the extent. The inode holds four extents. For more it needs a new block.
3. If there is no block, ext4 zeroes *the rest of the extent* on the disk and marks all of it as written (`ext4_split_extent_zeroout`). That is right only if nothing was written to the rest yet. If the write of the next part has ended and only its mark is left to clear, its data is gone. Nothing reports it.
4. If the zeroing is not possible either, the part stays marked as unwritten and reads as zeros. The kernel log says `failed to convert unwritten extents to written extents -- potential data loss!`, but `fsync` returns success. Linux 7.3.11 [reports this form](https://github.com/torvalds/linux/commit/7b42853f32d9) as an error of `fsync`.

Up to 6.19 the extent was split before the write, so that a failure could not touch data. [Commit ea96cb5c4ae3](https://github.com/torvalds/linux/commit/ea96cb5c4ae3) of 7.0 moved the split behind the write. The stable branches 7.0 to 7.3 have it, 6.12 and 6.18 do not. The zeroing in step 3 is still the same on `master` of December 29, 2026. We found no report of it.

**Why much free space does not help.** ext4 counts the blocks of a deleted file as free at once, but it can give them away only after the next commit of its journal, which may be 5 s later. The search for a block in step 2 does not wait for that commit. So a volume can report gigabytes that are not there yet. A database deletes much at once: old tables after a compaction, the old store at a restart, a replaced image. By the source, a lack of memory or a quota starts the same zeroing (`-ENOMEM`, `-EDQUOT`), whatever is free. We did not test that.

## Measurements

[`full_volume_writes.py`](../../scripts/research/full_volume_writes.py) has nothing of HisarDB. 24 threads write files of 7 MiB, let the pages leave the memory and read them again. [`ext4_zeroed_writes.bt`](../../scripts/research/ext4_zeroed_writes.bt) traces when ext4 zeroes, and [`ext4_zeroed_writes.py`](../../scripts/research/ext4_zeroed_writes.py) matches that with the zeros that were found. Each run has three volumes of 4 GiB on loop devices. They are started with, for example:

```
gh workflow run research-probe.yml --ref <branch> -f probe=FullVolume \
  -f 'series=["50 2500 FLOOR_MIB=1024 KEPT=40 PURGE=1 TRACE=1 SYNC=3"]'
```

**The zeros are the ones that ext4 wrote.** In the five traced runs of the first round with the options that lose data ([52468218864](https://github.com/hisardb/hisardb/actions/runs/52468218864)) 40 files came back with zeros. In each of them the zeros begin where a range begins that ext4 zeroed while the file was written. In 32 the zeroed ranges cover all zeros. In 8 they cover the first part, and the rest fits the second form.

**A floor on the free space.** The threads begin a file only if the volume keeps the floor free after it and after all files that are being written. In the last two rows all threads delete all their files at once when there is no more room, and "later" syncs 20 files together some seconds after they were written.

| Floor | When files are synced | Least free that was seen | Volumes with a loss |
| --- | --- | --- | --- |
| none | each file | 0 MiB | 16 of 18 |
| 0 MiB | each file | 32 to 45 MiB | 2 of 3 |
| 32 MiB | each file | 66 to 72 MiB | 1 of 3 |
| 100 MiB | each file | 109 to 122 MiB | 0 of 3 |
| 1,024 MiB, much deleted at once | each file | 1,083 to 1,160 MiB | 0 of 12 |
| 1,024 MiB, much deleted at once | later | 1,102 to 1,215 MiB | **19 of 27** |

A sync commits the journal, which makes the deleted blocks available. That is why the row before the last looks safe. It is not a rule to rely on: the last row differs only in when the program syncs, and there each `fsync` had succeeded before the file was read. At the moment of the zeroing the volumes reported 1.4 to 1.7 GiB.

The last row is the worst case, not what HisarDB does with every file. HisarDB syncs a table or a received file before the next one. The write-ahead log of a store is what fits: RocksDB takes its space before, writes it without a sync, and syncs it at a capture or a flush. The images and tables were not shown to lose data with that much free space.

Most of these losses are both forms together. In 1 of the 27 volumes ext4 had zeroed all that was lost, and nothing reported it: the last kernel message of that machine is 28 s older than the two damaged files. In the 12 volumes with a loss of the second series ([52472908134](https://github.com/hisardb/hisardb/actions/runs/52472908134)) the kernel log also named each damaged file as one whose conversion had failed, the second form. Six volumes of the first series look the same, but their kernel log was not kept. From Linux 7.3.11 on, `fsync` should fail for such a file, and HisarDB would stop. We did not test that kernel. Three volumes that did not take the space of a file before writing it had no loss in the last case.

**Mount options and filesystems.**

| Volume | Kernel | Completely full: files written, volumes, files with zeros | Much deleted at once, synced later: volumes with a loss |
| --- | --- | --- | --- |
| ext4, `dioread_lock` | 7.0 | 9,765 on 15 volumes, 0 | 0 of 6 |
| ext4, `nodelalloc` | 7.0 | 7,463 on 12 volumes, 0 | 0 of 6 |
| XFS | 7.0 | 5,626 on 6 volumes, 0 | 0 of 3 |
| ext4, default options | 6.8 | 2,617 on 3 volumes, 0 | 0 of 6 |
| ext4, `dioread_lock` | 6.8 | 1,254 on 3 volumes, 0 | |

Runs [52468218864](https://github.com/hisardb/hisardb/actions/runs/52468218864), [52468777360](https://github.com/hisardb/hisardb/actions/runs/52468777360), [52469524204](https://github.com/hisardb/hisardb/actions/runs/52469524204), [52470071773](https://github.com/hisardb/hisardb/actions/runs/52470071773) and [52470447296](https://github.com/hisardb/hisardb/actions/runs/52470447296). Both options make `ext4_should_dioread_nolock()` false. ext4 then clears the marks before it writes, so step 3 has no data to destroy. In the traced runs with `dioread_lock` ext4 did zero ranges, up to 393 in one run, all of them on that way before a write.

**What the options cost.** The same machine wrote to three volumes with much free space in turns, three times each, 7.0 ([52469745542](https://github.com/hisardb/hisardb/actions/runs/52469745542)). Files in 13 and 14 s:

| | Default | `dioread_lock` | `nodelalloc` |
| --- | --- | --- | --- |
| Space taken before | 741, 746, 751 | 740, 742, 751 | 672, 676, 677 |
| Not taken before | 800, 800, 810 | 806, 806, 807 | 725, 727, 732 |

`dioread_lock` costs nothing here, `nodelalloc` about 10%. A third machine was too uneven to compare. `dioread_lock` was the default until Linux 5.6. It makes direct reads take a lock, and HisarDB does direct reads only at a start.

**HisarDB itself.** The runs of M2-08 with full volumes, now with `dioread_lock` ([52470219970](https://github.com/hisardb/hisardb/actions/runs/52470219970)). All nodes are killed, the volumes are filled to 299 MiB, and all nodes start again.

| Voters | Values | Runs | Least free on the three nodes | Result |
| --- | --- | --- | --- | --- |
| 48 | 32 KiB | 3 | 199, 286, 260; 250, 166, 204; 191, 195, 188 MiB | All voters served, none missing, all at Normal once the ballast was gone |
| 12 | 1 MiB | 1 | 296, 296, 295 MiB | The same |

With the default options five of six such runs with 48 voters had ended with a damaged table.

## The newest mainline kernel (M2-12)

[`ext4_mainline.sh`](../../scripts/research/ext4_mainline.sh) builds a kernel from the source of the mainline tree, boots it in a virtual machine on a GitHub runner, and runs the same program on three new volumes of 4 GiB for each mount option, with 300 MiB left. A probe on `ext4_issue_zeroout` gives each zeroed range with its stack.

```
gh workflow run research-probe.yml --ref <branch> -f probe=MainlineExt4 \
  -f 'series=["master 70 300 rw,data=ordered dioread_lock rw,data=ordered nodelalloc rw,data=ordered"]'
```

| Kernel | Options | Volumes | Files written | Volumes with a loss | Files with zeros |
| --- | --- | --- | --- | --- | --- |
| master, commit ec4bfec84a86 of December 28, 2026 | default | 18 | 12,688 | **4** | **6** |
| the same | `dioread_lock` | 9 | 6,359 | 0 | 0 |
| the same | `nodelalloc` | 6 | 3,847 | 0 | 0 |
| release 7.4, commit 87b69755cfd3 | default | 9 | 10,808 | **2** | **2** |
| the same | `dioread_lock` | 3 | 3,539 | 0 | 0 |
| the same | `nodelalloc` | 3 | 3,564 | 0 | 0 |

Runs [52507485690](https://github.com/hisardb/hisardb/actions/runs/52507485690) and [52510721914](https://github.com/hisardb/hisardb/actions/runs/52510721914) on master and [52515395767](https://github.com/hisardb/hisardb/actions/runs/52515395767) on 7.4. The commit of master is 22,203 commits after the release of 7.4, and that kernel also calls itself 7.4.0. On December 29, 2026 `fs/ext4/extents.c` of the branch `dev` of the ext4 tree was the same as in this commit, so no fix was waiting there.

**The loss is the same as on 7.0.** The second run on master and the one on 7.4 could match the zeros with what ext4 zeroed, five files:

- 7.4, `table-5-22`: blocks 521 to 929, and exactly these had been zeroed.
- 7.4, `table-11-28`: blocks 1622 to 1653, and exactly these had been zeroed.
- master, `table-21-17`: blocks 1 to 45 came back as zeros. ext4 had zeroed exactly 1 to 45.
- master, `table-13-25`: blocks 1280 to 1484, and exactly these had been zeroed.
- master, `table-16-20`: blocks 623 to 1718. ext4 had zeroed 623 to 650 and 653 to 1718. The two blocks between them were not explained.

The script prints the stack of the first zeroing of each pass. All of them lead from `ext4_convert_unwritten_extents`, so that zeroing came after the write. The kernel log named none of the five files. In the first run on master the probe read the wrong arguments, so its three files are not matched. With `dioread_lock` and `nodelalloc` ext4 zeroed nothing in these runs.

The loss is rarer than on the 7.0 runners, where 16 of 18 volumes lost data. We did not look for the reason. The machine is a virtual one with four processors and its disks are files.

## Fast commits

The maintainer pointed to CVE-2026-157505. ext4 with the feature `fast_commit` can bring a synced block back as zeros after a crash, and exactly with the two options that avoid the loss above. When a write converts part of a reserved extent, ext4 may zero its neighbors and mark them as written too. Fast commits do not record these. A later write to such a neighbor changes no mapping, so its `fsync` records nothing about it, and the replay after a crash still finds it reserved. The repair is [cd169c27f0ab](https://github.com/torvalds/linux/commit/cd169c27f0ab) (6.18.69 and 7.3.10). On December 29, 2026 we did not find its title in the branches 5.10, 5.15, 6.1, 6.6, 6.12 and 7.0 to 7.2. The write-ahead log of RocksDB writes into reserved space, so it can meet this.

[`ext4_fast_commit.sh`](../../scripts/research/ext4_fast_commit.sh) writes and syncs two blocks as the commit message describes, and mounts a copy of the image as it was right after the last `fsync` ([52477928026](https://github.com/hisardb/hisardb/actions/runs/52477928026)). One run for each cell; the result was the same on 7.0.0-1020-azure, 7.0.0-1024-azure and 6.8.0-1077-azure.

| Options | Without fast commits | With fast commits |
| --- | --- | --- |
| default | both blocks kept | both blocks kept |
| `dioread_lock` | both blocks kept | **the second block came back as zeros** |
| `nodelalloc` | both blocks kept | **the second block came back as zeros** |
| `data=journal` | both blocks kept | both blocks kept (ext4 turns fast commits off then) |

So ext4 needs one of the two options and no fast commits.

**How to see them.** Neither `/proc/fs/ext4/<device>/options` nor `mountinfo` showed the feature on these kernels. By the source, the first lists it as `fc_debug_force`, and only if the kernel was built with `CONFIG_EXT4_DEBUG`. The counters in `/proc/fs/ext4/<device>/fc_info` show it once something was synced. The number of ineligible commits is no sign: by the source, 5.10 to 5.16 raise it without fast commits too.

What is synced matters. The same script mounted a volume many times on the kernels 7.0 and 6.8, and made five syncs after each mount ([52482699864](https://github.com/hisardb/hisardb/actions/runs/52482699864) with 50 mounts for each case and kernel, [52483593873](https://github.com/hisardb/hisardb/actions/runs/52483593873) with 30). It counts the mounts after which the number of commits was not 0:

| Five syncs of | Fast commits | Fast commits, default ACL | Fast commits and `inline_data`, without and with the ACL | No fast commits, without and with the ACL |
| --- | --- | --- | --- | --- |
| a new, empty file each | 160 of 160 | **0 of 160** | 60 of 60, **0 of 60** | 0 of 320 |
| one file, the same byte written again | 156 of 160 | 144 of 160 | 120 of 120 | 0 of 320 |
| one file that grows by a byte | 160 of 160 | 160 of 160 | 120 of 120 | 0 of 320 |
| one file that grows by 4 KiB | 60 of 60 | 60 of 60 | 120 of 120 | 0 of 120 |

ext4 makes a full commit for each new file with an ACL, and by the source also with a security label, as SELinux gives. We did not run it with SELinux. The misses in the second row all came from the first run. We think that the same byte written again within one tick of the clock leaves nothing to commit, but did not trace it. The voter uses the last way. It does not depend on how ext4 commits a file that `inline_data` keeps inside its inode.

## Decision

The maintainer approved the requirement on December 29, 2026, with the condition that it covers fast commits. The text is in [ADR 0006](../adr/0006-storage-failure-restart-and-disk-full.md), amendment of M2-10. In short: a voter does not start on ext4 unless the volume is mounted with `dioread_lock` or `nodelalloc` and uses no fast commits, whatever the kernel. The two rules of M2-08 for a node below its reserve stay as they are, because this requirement holds for them too.

Alternatives:

- **A floor that no voter uses.** It would have to be larger than all that can be deleted within one commit of the journal. That is not bounded, and other programs on the volume count too.
- **The same requirement only from Linux 7.0 on.** Fewer operators have to do something. But a distribution may take the change into an older version number, as Red Hat does with filesystem changes, and OpenShift runs on such a kernel. We have not looked at one. And a kernel update would stop voters that ran before.
- **A warning only.** Then acknowledged writes can be lost although the documentation of the guarantee says otherwise.
- **A sync before each decision about free space.** It makes the number honest for a moment, but RocksDB deletes files at any time after it.
- **Direct writes in RocksDB.** They would not cover the Raft log, which Ratis writes through the page cache. Later we learned that they are no protection either, see below.

## Known upstream (December 30, 2026)

From the maintainer; we have not read the thread ourselves. The same fault with the same cause was reported before us: linux-ext4, "[PATCH v3 00/14] ext4: fix endio zeroout corruption by tracking to-be-converted unwritten IOs" (December 20, 2026; a v4 is being prepared). So our [report](2026-12-29-ext4-zeroout-report-draft.md) is not sent. The rule for volumes stays as it is, also after a fix: it holds for every kernel.

**Direct writes are affected too.** The same discussion reports that concurrent direct writes lose data when a quota is used up, even while the disk has free space. HisarDB makes no direct writes today. Whoever considers them for RocksDB or for the Raft log, such as the [direct write of the mark](2026-12-24-torn-log-batch.md), has to look at this first: whether `dioread_lock` covers direct writes is not known to us, and a floor of free space does not help against a quota.

## Limits

- Loop devices and virtual disks on shared machines, kernels 7.0.0-1018-aws, 7.0.0-1020-azure, 7.0.0-1021-aws, 6.8.0-1077-azure and the ones built from source. No disk of its own, no cloud volume, and no kernel of Red Hat. M3-01 and M3-06 can repeat it with the program above.
- "No loss" is a count of files. The source supports it for the zeroing only: with either option that path is not taken for writes through the page cache. It leaves another case with `dioread_lock`, which we read and did not see. If the volume has not one free block, the reserve of ext4 included, writeback drops the data and logs `Data will be lost`. On 6.8 and on 7.0 to 7.2 an `fsync` after that can succeed. The current branches 6.12, 6.18 and 7.3 record the error. `nodelalloc` takes the blocks in `write`, so by the source it does not have this case.
- What `dioread_lock` costs HisarDB itself was not measured, only the program above.
- **How the options can be read.** `/proc/self/mountinfo` shows only what differs from the defaults of the volume. With `dioread_lock` in the superblock (`tune2fs -E mount_opts=`) it shows nothing. `/proc/fs/ext4/<device>/options` shows every option, and a container without rights can read it ([52472908134](https://github.com/hisardb/hisardb/actions/runs/52472908134), Docker, users 0 and 1000). The kernel writes `dioread_lock` as `nodioread_nolock` in both. A volume behind an overlay or a network filesystem does not show what it is made of.
- Linux 7.4 has an option `buffered_iomap` for ext4. By its source it always clears the marks after the write. It was not tested.
