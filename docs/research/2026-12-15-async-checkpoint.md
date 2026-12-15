# Checkpoints off the apply path: Ratis contract, hash passes and file checksums (M1-14)

**Status:** evidence for the proposed [ADR 0009](../adr/0009-checkpoint-off-the-apply-path.md), December 15, 2026; §3 and §4 corrected after the independent review. The maintainer set the scope on December 15, 2026: taking the checkpoint off the apply path is an availability requirement; no durability, corruption detection, publication, purge or follower install guarantee may weaken; confirm that returning the previous published index from `takeSnapshot` until the new base is fully published fits the Ratis contract; cut the five hashing passes to one if the integrity guarantees allow; evaluate safe reuse of hashes of immutable table files and RocksDB file checksums through RocksJava; keep the trigger threshold separate from a real bound on the retained log.

**Motivation** ([M1-11b](2026-12-15-checkpoint-cost.md)). A checkpoint costs 2.7 to 4.5 s per GiB of image on an M2 and 8.1 to 11.7 s on the Linux runner, almost all of it five SHA-256 passes, and it runs on the Ratis updater thread. Apply stops for its whole duration and writes behind it time out after 5 s.

## 1. What freezes the store today

`RocksPointStore.checkpointTo` and `RocksPointStore.apply` are both `synchronized` on the store. The checkpoint's position is the store's own applied marker, read under the same monitor, and RocksDB embeds it in the image. Only RocksDB's `Checkpoint.createCheckpoint` (memtable flush, hard links, copies of the small metadata files) needs the store held. It took 2 to 113 ms in M1-11b, including the flush, at 1 to 16 GiB. The rest of `CheckpointStage.stage` and all of `CheckpointPublisher.publish` read only the hard-linked image. Apply stalls for the whole checkpoint only because Ratis calls `takeSnapshot` on its updater thread. An install already publishes a checkpoint from another thread (`FollowerInstall` calls `publishCheckpoint`), which relies on the store monitor alone.

## 2. The Ratis contract for a lagging snapshot index

Read from the bytecode of `ratis-server-3.2.1.jar` and `ratis-server-api-3.2.1.jar` (`javap -p -c`), and the patched `SegmentedRaftLog` source in `ratis-patch/`. The [M1-02d3b1 note](2026-12-06-ratis-snapshot-purge.md) traced the same path from the 3.2.1 source.

| Step | Behavior | Consequence for a returned index `i` that stays at the previous published base |
| --- | --- | --- |
| `StateMachineUpdater.run` | Loops `waitForCommit`, `applyLog`, `checkAndTakeSnapshot`. | Apply resumes as soon as `takeSnapshot` returns. |
| `shouldTakeSnapshot` | True if a snapshot request is pending; otherwise, with the auto trigger on, true while `applied − snapshotIndex ≥ threshold`. | While `snapshotIndex` lags, Ratis calls `takeSnapshot` after every apply batch. The call must cost nothing while a publication runs. |
| `waitForCommit` | While idle (applied = committed), a pending snapshot request still runs `takeSnapshot`. | A request sent when the publication completes gets the new base reported even if no write arrives. |
| `takeSnapshot` | Waits for dispatched applies, calls `StateMachine.takeSnapshot()`, completes pending snapshot requests with `i`, throws `StateMachineException` if `i > applied` (logged, no purge), runs `cleanupOldSnapshots`. | A published base is always at or below the applied index. A request's success does not mean a new base. This was already the case. |
| `i < 0` | Nothing else happens. | Returning `-1` means no purge and no index change. |
| `i ≥ 0` | `snapshotIndex.updateIncreasingly(i)`, then `raftLog.purge(purgeIndex)`, where `purgeIndex` is `i` with `purge.upto.snapshot.index` (the reference profile, ADR 0003 decision 7) and otherwise the minimum of `i` and the peers' commit indexes. | Nothing past `i` can be purged. |
| `RaftLogIndex.updateIncreasingly` | `getAndSet`, then asserts `old ≤ new`; returns whether the value changed. | An equal index is accepted. A lower one fails the assertion and stops the server, as recorded in M1-02d3b1. |
| `RaftLogBase.purge` | Returns a completed future when `i − purgeIndex < purge.gap`. Otherwise `SegmentedRaftLog.purgeImpl` asks the cache for whole closed segments below `i` and schedules a deletion only if there are any. | Repeating the same `i` deletes nothing new and is cheap. |

**Conclusion.** Returning the latest durably published base index, or `-1` before the first base, from every `takeSnapshot` call while a new base is still being hashed or published fits the contract. Ratis never sees an index that is not published, so it cannot purge past one, and the index never decreases. Ratis needs a later call to learn the new base. The auto trigger keeps calling while the index lags, and a snapshot request covers an idle log. Not verified by a run yet; the acceptance tests of ADR 0009 do that.

## 3. What each of the five hashing passes guarantees

| Pass | Where | What it shows | Reads from |
| --- | --- | --- | --- |
| 1 | `CheckpointStage.stage` → `inventory` | Computes each file's digest for the manifest. It compares against nothing, so it detects nothing by itself. | Disk or page cache |
| 2 | `stage` → `verify`, before the read-only open | The bytes equal the digests after the syncs. | Page cache when the image fits in it, otherwise partly the device |
| 3 | `verify`, after the read-only open | Opening the checkpoint to read the position marker changed no file. | As pass 2 |
| 4, 5 | `publish` → `verify` after the move into `images/` | The stage was not changed between staging and publication, and the image the pointer will name is the one verified. | As pass 2 |

Passes 2 to 5 run seconds to minutes after pass 1. When the image fits in the page cache they read it from there: M1-11b's warm passes ran at the hashing rate, and on the runner only the first pass after a cache drop was slow. They then detect only a change made through the file system between the passes (by this process, RocksDB, the read-only open or another process). When the image is larger than the cache available to the voter, they re-read part of the device. Examples: the 16 GiB store on the 16 GiB M2, or a Kubernetes pod whose page cache counts against its memory limit. Then they can also catch a device error that appeared during that window. Pass 1 rehashes a table file shared with the previous image without comparing it to the earlier digest. A table file corrupted on the device between two checkpoints therefore gets a new digest of the corrupted bytes, and the new manifest certifies them. Only RocksDB's block checksums would catch it on a later read.

Every use of an image already verifies it in full against its manifest: `CheckpointPublisher.open` at each start, `CheckpointRestore` through its pin, `CheckpointTransferService` while it streams, and `CheckpointFetcher` on receipt.

## 4. Reusing the digests of table files

RocksDB never rewrites a table file in place. A checkpoint hard-links the live table files, and a restore hard-links the image's table files into the new generation, so an unchanged table file in two successive images is one inode. While the published image is pinned, its link keeps that inode alive and its inode number cannot be reused. A file in a new stage for which `Files.isSameFile` with a file of the pinned published image is true (same device and inode on Linux and macOS, through `BasicFileAttributes.fileKey`), with equal size, has the same bytes as that file now. Its digest in the published manifest is the digest of those bytes when they were first hashed.

Reusing that digest changes one thing: if the shared inode is corrupted between the two checkpoints, the new manifest keeps the old, correct digest. Today it would record a digest of the corrupted bytes. The next restore, transfer or start then reports the mismatch instead of accepting the image. This catches a corruption the current design would hide. The cost is that it surfaces at the next use. If that use is the verification at start, the voter does not start (ADR 0008 class A); its live store shares the damaged inode anyway. A file that does not match by inode is hashed. Reuse is limited to `*.sst` files with a non-null `fileKey`. Every other file is hashed: the small metadata files RocksDB copies (`MANIFEST-*`, `CURRENT`, `OPTIONS-*`), WAL files (RocksDB may hard-link one into a checkpoint, and WAL recycling rewrites in place), new tables, and tables that a restore copied after a failed link. `CheckpointRestore` links only `.sst` files and copies the rest (`RocksPointStore.java`, restore).

## 5. RocksDB file checksums through RocksJava 9.10.0

[RocksDbFileChecksumProbe](../../scripts/research/RocksDbFileChecksumProbe.java), macOS, December 15, 2026:

```
default FILE /000009.sst checksumBytes=0
default OPTION file_checksum_gen_factory=nullptr
crc32c-from-string FILE /000009.sst checksumBytes=4
crc32c-from-string OPTION file_checksum_gen_factory=FileChecksumGenCrc32cFactory
SETTER_SEARCH done
```

- `DBOptions` has no setter for `file_checksum_gen_factory`. With default options `SstFileMetaData.fileChecksum()` is empty.
- `DBOptions.getDBOptionsFromProps` with `file_checksum_gen_factory=FileChecksumGenCrc32cFactory` enables RocksDB's built-in generator, and every new table then carries a 4-byte whole-file CRC32C computed while RocksDB writes it and recorded in its MANIFEST. Only built-in factories can be named this way; a SHA-256 generator would need native code.
- A CRC32C cannot replace the manifest's SHA-256. It is 32 bits, tables written before the option have none, and it is not bound to the image identity. It can serve as a second, creation-time reference: computed with `java.util.zip.CRC32C` in the same single read and compared with RocksDB's value, it catches a table whose bytes changed between creation and its first checkpoint, which no pass catches today.
- Not checked: the CPU cost of the generator during flushes and compactions, and how a read-only open of the image reports the checksums of its files (`getLiveFilesMetaData` on the read-only instance is the intended source).

## 6. The retained log once apply continues during a checkpoint

Today the stall throttles writes. Without it the leader keeps committing while a publication runs. With trigger `T`, write rate `w` and publication time `C`, the log after the published base peaks at about `T + w·C`. If checkpoints run back to back it peaks at about `2·w·C`. With M1-11b's numbers (60 MiB/s, `C` = 60 s at 16 GiB) that is 3.6 to 7 GiB, far above what the default 1 GiB `R` can replay (about 465 MiB at 2.2 times). If publications keep failing, the log grows until the space levels stop it. So no trigger threshold bounds the replay at a restart. A bound needs admission: the leader must stop admitting bytes once the log after its base reaches a limit. Ratis's pending-request limits (`raft.server.write.byte-limit` 64 MB, `element-limit` 4096 by default, from the 3.2.1 constants) bound what is admitted but not yet in the log.

Reusing digests makes `C` follow the table bytes written since the previous base (flushes and compactions) instead of the whole store. That keeps `w·C` small at any store size, so the bound is rarely reached. How much smaller `C` gets is to be measured.

## 7. Re-measurement after M1-14 (ADR 0009 acceptance test 9)

**Question.** With M1-14, how long does apply stop for a checkpoint? How long does the background publication take, and how much hashing does digest reuse save?

**Method.** `CheckpointCostProbe` ([script](../../scripts/research/CheckpointCostProbe.java)) was extended with a `SEALED` line per sample. The probe:
- runs `CheckpointStage.capture` on the calling thread;
- runs `seal` and `publish` on another thread, as the state machine's publication thread does, with the previous sample's image as the reference;
- keeps applying 1 MiB Puts on the calling thread while that publication runs, at half the load rate it measured on the same machine;
- reports the capture time, the publication time, the bytes hashed and reused, and the mean and maximum apply time of those Puts.

The old synchronous pipeline is still measured once per sample in the same run (`SAMPLE totalMs`), for comparison. Sample 1 of each size has no reference image, so it hashes everything.

The paced write rate is half the load rate: 42, 29 and 25 MiB/s on macOS. With unpaced writes, the 4 GiB Linux run filled the runner's disk ([run 49447294619](https://github.com/sefamertkaya/hisardb/actions/runs/49447294619)).

**macOS** (Apple M2, 8 cores, 16 GiB RAM, APFS, Java 25.0.2, page cache not dropped). Command:

```
java --enable-native-access=ALL-UNNAMED -cp <probe>:server/target/classes:<deps> io.github.sefamertkaya.hisardb.point.CheckpointCostProbe <dir> 1024,4096,16384 3 false
```

| Store | Capture (stops apply) | Background publication | Hashed / reused bytes, samples 2–3 | Apply during publication: mean / max | Old synchronous stall |
| --- | --- | --- | --- | --- | --- |
| 1 GiB | 98–126 ms | 0.2–0.7 s | 0.05–0.77 GB / 0.40–1.16 GB | 4–9 ms / 6–14 ms | 2.8–3.0 s |
| 4 GiB | 127–402 ms | 0.6–5.0 s | 0.84–1.07 GB / 3.96–3.98 GB | 8–26 ms / 14–126 ms | 14.8–20.1 s |
| 16 GiB | 391–1304 ms | 5.5–23.1 s | 4.6–5.6 GB / 13.6–14.4 GB | 39–53 ms / 96–208 ms | 59.9–64.6 s |

Without a publication, a Put took 12, 17 and 20 ms on average while the store loaded (the inverse of the load rate).

**Findings (macOS):**

1. **Apply now stops only for the capture.** That is at most 0.4 s up to 4 GiB and 1.3 s at 16 GiB, against 3 to 65 s before. All of these are below the 5 s submission timeout. The capture is longer than M1-11b's RocksDB checkpoint alone (at most 113 ms), because it also flushes the memtable written since the last flush.
2. **Writes during a publication slow down but do not stall.** The longest Put was 208 ms at 16 GiB. The mean rises at most to about 2.7 times the unloaded mean, because the hashing reads compete for the device.
3. **Reuse cuts the bytes hashed by 1.5 to 23 times after the first checkpoint.** It covers 34% to 96% of the image bytes. What remains is what changed since the previous base: new tables from flushes and compactions. Under these 5% overwrites, compactions rewrite large tables, so the share varies from sample to sample.

**Linux** (GitHub-hosted `ubuntu-latest`, x86-64, 2 vCPUs, Java 25.0.5, [run 49452175632](https://github.com/sefamertkaya/hisardb/actions/runs/49452175632) on commit `d377ef1`, `research-probe.yml` with sizes `1024,4096`, 3 samples, cold pipeline `true`). The paced write rate is 16.9 and 18.9 MiB/s.

| Store | Capture (stops apply) | Background publication | Hashed / reused bytes, samples 2–3 | Apply during publication: mean / max | Old synchronous stall |
| --- | --- | --- | --- | --- | --- |
| 1 GiB | 428–463 ms | 0.05–5.8 s | 0.05–0.78 GB / 0.39–1.23 GB | 4–20 ms / 4–301 ms | 8.9–16.5 s |
| 4 GiB | 167–271 ms | 31.8–83.1 s | 2.68–2.87 GB / 2.25–2.52 GB | 40–51 ms / 487–659 ms | 50.7–70.0 s |

Without a publication, a Put took 30 and 26 ms on average while the store loaded.

**Findings (Linux):**

4. **The capture holds on Linux too.** It stops apply for at most 0.46 s, against 9 to 70 s for the old pipeline. The longest Put during a publication was 659 ms. Both are well below the 5 s submission timeout.
5. **The publication is slow on the runner.** At 4 GiB it took 32 to 45 s with reuse and 83 s without. Reuse covered 44% to 48% of the image there, so it still hashed 2.7 to 2.9 GB. The warm hashing pass of the old pipeline runs at about 1.6 GB/s (`hashPassMs`), but its cold verification reads at about 190 MB/s (`verifyColdMs`). The publication is therefore bound by reading the new tables from the device while writes compete for it, not by SHA-256.
6. **This makes the provisional `D_max` the throughput limit on slow storage.** ADR 0009 estimates that the debt reaches `D_max` at a sustained write rate of about `D_max / (2C)`, where `C` is the publication time. With the provisional default of 204 MiB, that gives:

   | Machine and store | Publication time `C` | Sustained rate before admission holds Puts |
   | --- | --- | --- |
   | Linux runner, 1 GiB | up to 5.8 s | about 18 MiB/s |
   | Linux runner, 4 GiB | 32–83 s | about 1.2–3.2 MiB/s |
   | M2, 4 GiB | up to 5.0 s | about 20 MiB/s |
   | M2, 16 GiB | 5.5–23.1 s | about 4.4–18.5 MiB/s |

   This is an inference from the probe, not a measurement of admission; acceptance test 7 measures it in a cluster. If it holds, a 4 GiB store on a runner-class disk accepts a few MiB/s of sustained Puts. It returns `CHECKPOINT_BACKLOG` above that, where the old pipeline timed out. Three levers decide the final values, and the maintainer chooses among them:
   - a larger `D_max`, which needs a larger `R`;
   - a cheaper publication, for example a reference image kept warm in the page cache or a lower compaction rewrite;
   - accepting this bound as the price of a bounded restart on slow storage.

**Limitations.**
- One machine per platform, three samples per size; page cache not dropped on macOS; the Linux runner is a shared 2-vCPU VM, so its device speed varies between runs.
- The Puts come from the probe's thread, not through Ratis and gRPC.
- The pacing at half the load rate is a choice, not a measured production load.
- Acceptance test 2 also asks for the absence of `DEADLINE_EXCEEDED` in a cluster under sustained Puts. That test is not yet written.
