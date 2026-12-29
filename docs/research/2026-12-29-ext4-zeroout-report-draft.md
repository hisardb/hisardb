# Report draft for linux-ext4: the fallback of an extent split can zero data that was just written

**December 29, 2026 · M2-10 and M2-12 · Will not be sent** (maintainer decision, December 30, 2026). The fault was reported before us, with the same cause: linux-ext4, "[PATCH v3 00/14] ext4: fix endio zeroout corruption by tracking to-be-converted unwritten IOs" (December 20, 2026; a v4 is being prepared). Our two web searches had not found it. The text stays as a record of what we saw. The [rule for ext4 volumes](../features/point-reference.md#ext4-volumes) does not change.

## Text

**Subject:** ext4: silent data loss since 7.0: ext4_split_extent_zeroout() at I/O completion zeroes adjacent data that is already on disk

Since ea96cb5c4ae3 ("ext4: don't split extent before submitting I/O") an unwritten extent is split only when the I/O has completed. If the split fails with -ENOSPC, `ext4_split_extent_zeroout()` zeroes everything in the extent except the range of this io_end and marks the whole extent as written.

Another io_end of the same extent may have completed its I/O already and wait for its own conversion. Its data is then overwritten with zeros. Its conversion finds the extent written and succeeds. `fsync()` returns 0, and nothing is logged for it. After the pages leave the page cache, the file reads as zeros from the start of that range.

Before the change the split happened before the I/O was submitted, so the fallback could not hit data.

-ENOSPC does not need a full filesystem. `ext4_new_meta_blocks()` fails while blocks that were freed by an unlink wait for the journal commit, although statfs counts them as available, and this path does not retry after a commit. We saw such a zeroing destroy two synced files with 1.6 GiB available, right after many files had been deleted. By reading, `-ENOMEM` and `-EDQUOT` lead to the same fallback.

This is not the failure that 7b42853f32d9 reports. That one is a conversion that fails, and its data stays behind an unwritten extent. Both can hit the same file. Here the conversions succeed.

**Reproducer:** a Python script that uses only the filesystem: 24 threads write files of 7 MiB in 1 MiB writes after `fallocate(FALLOC_FL_KEEP_SIZE)`, call `fsync()`, drop the pages with `POSIX_FADV_DONTNEED` and compare. ext4 with 4 KiB blocks on a 4 GiB loop device with about 300 MiB left. 7 of 9 volumes had damaged files within a minute on 7.0. A bpftrace script prints each call of `ext4_issue_zeroout()`. In each damaged file the zeros begin at a range that was zeroed from

    ext4_issue_zeroout
    ext4_split_extent
    ext4_split_convert_extents
    ext4_ext_handle_unwritten_extents
    ext4_ext_map_blocks
    ext4_map_create_blocks
    ext4_map_blocks
    ext4_convert_unwritten_extents
    ext4_convert_unwritten_io_end_vec

after `ext4_ext_grow_indepth()` had failed with -ENOSPC.

**Mainline:** reproduced on v7.4 and on master at ec4bfec84a86 (December 28, 2026, 7.5 merge window), built from an x86_64 defconfig, in a VM with virtio disks. With the default options 2 of 9 volumes had damaged files on v7.4 (2 files) and 4 of 18 on master (6 files). We could trace five of these eight files. In four, the zeroed range and the zeros are the same blocks, both files on v7.4 among them. An example from master:

    kworker/u16:2-69  90.630094: ext4_issue_zeroout: ino=16418 lblk=1 len=45

    table-21-17 (ino 16418), fsync() returned 0: blocks 1 to 45 read back as zeros

The stack of the first such call in a run, on v7.4 and on master:

    ext4_issue_zeroout
    ext4_split_convert_extents
    ext4_ext_map_blocks
    ext4_map_create_blocks
    ext4_map_blocks
    ext4_convert_unwritten_extents
    ext4_convert_unwritten_io_end_vec
    ext4_end_io_end
    ext4_end_io_rsv_work

Nothing was logged for these five files. `fs/ext4/extents.c` in the dev branch of the ext4 tree is the same as in this commit.

Not affected in our runs: 6.8, and 7.0, v7.4 and master with `dioread_lock` or `nodelalloc` (21 volumes on v7.4 and master).

**Scripts:** the reproducer:

    https://github.com/hisardb/hisardb/blob/main/scripts/research/full_volume_writes.py

It fills the volume, so it needs a mounted test volume of its own:

    python3 full_volume_writes.py /mnt/test 70 300 1 1

The kernel build and the VM:

    https://github.com/hisardb/hisardb/blob/main/scripts/research/ext4_mainline.sh

## Evidence

[Research note](2026-12-29-nearly-full-ext4.md), [`full_volume_writes.py`](../../scripts/research/full_volume_writes.py), [`ext4_zeroed_writes.bt`](../../scripts/research/ext4_zeroed_writes.bt), run [52468218864](https://github.com/hisardb/hisardb/actions/runs/52468218864): 40 damaged files, in 32 of them the zeroed ranges cover all zeros. With 1.6 GiB available: job 162319330965 of run [52470071773](https://github.com/hisardb/hisardb/actions/runs/52470071773), files `table-12-29` and `table-1-35`. Mainline: [the section in the note](2026-12-29-nearly-full-ext4.md#the-newest-mainline-kernel-m2-12), [`ext4_mainline.sh`](../../scripts/research/ext4_mainline.sh).
