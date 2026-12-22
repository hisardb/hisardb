# A disk fault layer for power-loss cuts and log write failures

**Task.** M1-04a in the [backlog](../BACKLOG.md). **Questions.** Which Linux layer can drop the data a voter has written but not synced, at a cut the test chooses, and make a write of the Raft log fail with a real I/O error? Does it run on the GitHub-hosted `ubuntu-24.04` runners, given that no local Linux host is available?

**Answers.**

* Use **dm-flakey** on a loop device of its own for each voter's storage. A cut suspends the device without syncing the filesystem, swaps in the `drop_writes` table, unmounts, swaps the normal table back and mounts again. Measured on the runner: no sector reached the loop device between the cut and the remount, data that was synced survived, unsynced data and an unsynced rename were lost.
* The same target with `error_writes` gives a real kernel EIO: Java's buffered `FileChannel.write` succeeds and `force` throws `IOException: Input/output error`, again on the next write and force.
* LazyFS was rejected as the primary layer: it passes metadata operations (create, rename, link) straight to the backing filesystem, so it cannot show a missing directory sync, which the checkpoint publication depends on, and it does not implement `fallocate` or inject I/O errors.
* dm-log-writes also loads on the runner. It can enumerate every flush point of a history and remains the option if chosen cuts prove too coarse; it needs a second device and the xfstests replay tool.

## Alternatives

Sources were read on December 8, 2026. Nothing but the probe below ran.

| Layer | What it simulates | Fit |
| --- | --- | --- |
| [LazyFS](https://github.com/dsrhaslab/lazyfs) (tag 0.3.1, May 2026; FUSE 3, user space) | Its own page cache; `lazyfs::clear-cache` drops unsynced file data; crash and torn-write faults on a chosen operation | Used with Jepsen and etcd ([paper](https://www.vldb.org/pvldb/vol17/p3017-ramos.pdf), PVLDB 17(11), 2024). Metadata is persisted by the backing filesystem at once (paper §3.2, limitation in §3.8), `fsyncdir` and `fallocate` are not implemented, there is no EIO injection, and issue #19 (a data race under concurrent operations) is open. |
| [dm-flakey](https://docs.kernel.org/admin-guide/device-mapper/dm-flakey.html) | `drop_writes` ignores writes, `error_writes` fails them, on a block device below the real filesystem | Kernel ext4 decides what survives, data and metadata alike. The cut is "whatever was not written to the device when the table changed", not a single write. Needs root. The pattern is xfstests' `_flakey_drop_and_remount` ([common/dmflakey](https://github.com/kdave/xfstests/blob/master/common/dmflakey)). |
| [dm-log-writes](https://docs.kernel.org/admin-guide/device-mapper/log-writes.html) | Logs completed writes at each flush, replayable to any flush or mark | Exhaustive cut enumeration. Needs a log device and `replay-log` from xfstests. A third party reports out-of-order logging of concurrent flushes on multi-queue devices (unverified upstream). |
| dm-error, `fail_make_request` | All I/O, or a device's requests, fail | Coarser than dm-flakey for this purpose; the runner kernel's `CONFIG_FAIL_MAKE_REQUEST` was not checked. |
| A small full filesystem | `ENOSPC` | A real error, but not EIO, and Ratis preallocates segments, so it may surface elsewhere. |
| LD_PRELOAD, CharybdeFS, ALICE, CrashMonkey | Interposed or user-space errors, or unmaintained research tools | Not a kernel-level error, or not buildable on current kernels. |

## Probe

[`scripts/research/disk_faults/probe.sh`](../../scripts/research/disk_faults/probe.sh) with [`FsProbe.java`](../../scripts/research/disk_faults/FsProbe.java), run by `.github/workflows/disk-fault-probe.yml` on every change to its files (removed after M1-04c, when the disk fault suites covered its checks) (`bash scripts/research/disk_faults/probe.sh <work-directory>` on any Linux host with passwordless sudo). It works only on a 256 MiB image file attached as a loop device, with ext4 on a dm-flakey device over it.

Result of [run 48097692905](https://github.com/hisardb/hisardb/actions/runs/48097692905) (commit a3dc085, December 8, 2026):

* **Host.** Ubuntu 24.04.5, kernel `7.0.0-1018-aws` x86-64, Temurin 25.0.5. `CONFIG_DM_FLAKEY=m` and `CONFIG_DM_LOG_WRITES=m` load with `sudo modprobe`; `dm_dust` is not built. `/dev/fuse` exists. `vm.dirty_expire_centisecs` 3000, `dirty_writeback_centisecs` 500. The runner image lists Azure and AWS kernels, so a later job may run another kernel; the workflow should fail, not skip, if a module is missing.
* **Cut, with `commit=300` and with default mount options.** The program wrote five cases and exited; the cut and the remount took 85 to 97 ms.

  | Case | Observed after the cut |
  | --- | --- |
  | Data forced with `FileChannel.force(true)` | present |
  | Data written, never forced; a later sync committed its creation | name present, content empty |
  | Forced file renamed, then its directory forced | present under the new name |
  | Forced file renamed as the last operation, nothing synced after | rename lost: the old name holds the data |

  Between the suspend and the unmount the loop device's sectors-written counter did not move, while 152 sectors (the unmount's flush) were dropped at the dm device: no write reached the backing image between the cut and the recovery mount. The probe checks the counter on every cut and prints `CUT FAILED` otherwise.
* **Write errors, default mount options.** After a healthy write and force of 1 MiB, the table was switched to `error_writes` under the running program. The next 1 MiB `write` returned normally and `force(true)` threw `java.io.IOException: Input/output error`; a second 4 KiB write and force behaved the same. The kernel logged `I/O error 10 writing to inode 12` and `failed to convert unwritten extents`. Creating a new file and reading the size still worked, the mount stayed `rw` and, after the normal table was restored, `e2fsck -fn` found the filesystem clean.

## Consequences for M1-04

* Each voter's directory goes on its own dm-flakey device, so a cut drops one voter's unsynced writes and leaves the others running, like the loss of one machine. A cut first stops the voter process (SIGKILL), then drops; the next start mounts the same device again and runs the normal restart path.
* The log failure test puts only the Raft log of one voter on a faulty device, so the RocksDB store and the checkpoints keep working while the log fails. ext4 journal writes on that device fail too; a journal commit during the error window can abort the journal and turn later errors into `EROFS`. The test needs only the first failure.
* What survives a dm-flakey cut is a legal outcome of a power loss, not the worst one: writeback may already have written some unsynced data. The worst case for data is forced by cutting soon after the operation (within `dirty_expire_centisecs`) and, for metadata, by mounting with a long journal `commit` interval. Exhaustive enumeration would need dm-log-writes.
* The tests need root and Linux. They run in a separate workflow, as `ci.yml` asks of long failure-injection suites, and fail there rather than skip when the layer is missing. They cannot run on the macOS reference host, so their evidence is Linux CI only.

## Mounting ext4 without a journal before e2fsck

On December 22, 2026 `PointRaftLogTruncationDiskFaultIT` failed once in its case without a journal ([51018428276](https://github.com/hisardb/hisardb/actions/runs/51018428276), a commit that changed only the Ratis log worker). After the power cut the voter's log held every flushed entry. After `e2fsck` only one of its segments was left: nine files, `raft-meta` included, had "deleted/unused" inodes. The lost inodes were 17 and above, which is the second block of the inode table.

The cause is outside HisarDB. An `fsync` without a journal writes the inode and the directory, but not the group descriptor, which keeps counting the new inodes as never used. After the next mount the kernel initializes inode tables in the background, starting at a random time within about five seconds, and zeroes what the descriptor calls unused. The test mounted the filesystem to read the log before it ran `e2fsck`.

[`unchecked_mount.sh`](../../scripts/research/disk_faults/unchecked_mount.sh) shows this without HisarDB: 40 synced files, a power cut, a mount of eight seconds, then `e2fsck`. Run it with `gh workflow run research-probe.yml --ref <branch> -f probe=UncheckedMountProbe -f samples=3`. In [51022684248](https://github.com/hisardb/hisardb/actions/runs/51022684248) (Linux 7.0, e2fsck 1.47.0):

| Mount after the cut | Files left of 40, each of three rounds |
|---|---|
| default options | 5, 5, 5 |
| `init_itable=0` | 5, 5, 5 |
| `noinit_itable` | 40, 40, 40 |
| none: `e2fsck` first | 40, 40, 40 |

The five files that stay have the inodes 12 to 16, in the table's first block, which the kernel does not zero. Two earlier versions of the probe lost nothing: one unmounted after two seconds, the other read the files for the first time after the cut, and the new access times made the unmount write the cached inodes over the zeros.

**Consequence.** After a power loss, run `e2fsck` on such a filesystem before it is mounted. A mount first can destroy synced files, the persisted term and vote among them. The test device now mounts it with `noinit_itable`. Filesystems with a journal were not affected in any run; the probe does not cover them.

## Limits

* One run, one kernel (the AWS variant). The Azure kernel and later images are unchecked until the suite runs on them.
* The probe stopped no Java process at the cut: it exited first. A voter killed with SIGKILL leaves the same dirty pages behind, but this was not run.
* `error_writes` fails every write on the device, not one file's. Failing one file's sectors needs a table of `linear` lines around an `error` line, not needed so far.
