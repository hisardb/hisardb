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
6. **This makes the provisional `D_max` the throughput limit on slow storage.** *Superseded: section 8 measured the cluster and found no throughput limit from `D_max` (finding 5).* ADR 0009 estimates that the debt reaches `D_max` at a sustained write rate of about `D_max / (2C)`, where `C` is the publication time. With the provisional default of 204 MiB, that gives:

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

## 8. Admission under sustained load, the entry overhead and the restart at the bound (ADR 0009 acceptance tests 2 and 7)

**Question.** Does a cluster under sustained Puts stay free of `DEADLINE_EXCEEDED`? What does the replay debt admission cost in throughput and read availability? What is the real per-entry overhead `h`? Does a restart over a log at the bound stay within `R`? The answers fix the values of `D_max`, `R`, the mark and the trigger (section 9).

### Sustained Puts on three voters (`AdmissionThroughputProbe`)

**Method.** [`AdmissionThroughputProbe`](../../scripts/research/AdmissionThroughputProbe.java) starts three in-process voters on one disk and loads 1 or 4 GiB of distinct keys with random 1 MiB values. Every voter then publishes a checkpoint, so each run starts from a published base. Then, for 120 s:
- four closed-loop writers overwrite random keys, so the store keeps its size;
- one reader issues a linearizable Get every 20 ms;
- a writer rejected with `CHECKPOINT_BACKLOG` waits 50 ms.

The probe samples the leader's debt from its log directory every 250 ms. Each run starts a fresh group, and the repeats alternate the modes:
- `R1024` is the default reserve, with `D_max` = 205 MiB and the mark at 102 MiB;
- `R2048` doubles both;
- `off1024` and `off2048` run without admission. Ratis's entry trigger is set to 102 and 205 entries, the bytes of the matching mark, so each pair differs only in admission.

A Put or Get without a reply within the 5 s submission timeout counts as a timeout, whether the server returns `DEADLINE_EXCEEDED` or the client gives up first.

**Linux runner** (2 vCPUs, Java 25.0.5, [run 49686354701](https://github.com/sefamertkaya/hisardb/actions/runs/49686354701), commit `18d2624`, two repeats per mode, shown as first / second):

| Store | Mode | Accepted MiB/s | Rejected Puts | Timeouts | Put p99 / max (ms) | Debt max (MiB) | Publications | Gets (rejected, timed out) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 GiB | R1024 | 6.3 / 8.7 | 0 / 0 | 0 / 0 | 4036, 4592 / 1452, 2159 | 120 / 196 | 15 / 15 | 192, 259 (0, 0) |
| 1 GiB | off1024 | 8.1 / 8.8 | 0 / 0 | 0 / 0 | 2311, 3161 / 2039, 2814 | 96 / 84 | 21 / 23 | 250, 265 (0, 0) |
| 1 GiB | R2048 | 8.8 / 8.0 | 27 / 0 | 0 / 0 | 1712, 2160 / 1904, 3852 | 408 / 288 | 6 / 7 | 268, 242 (0, 0) |
| 1 GiB | off2048 | 8.7 / 9.0 | 0 / 0 | 0 / 0 | 1483, 2942 / 1695, 1951 | 272 / 272 | 9 / 9 | 264, 274 (0, 0) |
| 4 GiB | R1024 | 8.2 / 8.1 | 0 / 349 | 0 / 0 | 1806, 2804 / 1494, 1948 | 184 / 208 | 13 / 11 | 245, 325 (0, 0) |
| 4 GiB | off1024 | 8.2 / 8.6 | 0 / 0 | 0 / 0 | 2432, 3095 / 1582, 1848 | 256 / 180 | 18 / 19 | 246, 257 (0, 0) |
| 4 GiB | R2048 | 8.4 / 8.6 | 0 / 0 | 0 / 0 | 1876, 2821 / 1806, 2908 | 244 / 396 | 7 / 4 | 252, 257 (0, 0) |
| 4 GiB | off2048 | 8.9 / 8.0 | 0 / 0 | 0 / 0 | 1303, 1742 / 1879, 2503 | 300 / 276 | 10 / 9 | 268, 237 (0, 0) |

**macOS** (Apple M2, 8 cores, APFS, Java 25.0.2, commit `18d2624`, one repeat; `1024,4096 R1024,off1024,R2048,off2048 120 4 1`):

| Store | Mode | Accepted MiB/s | Rejected Puts | Timeouts | Put p99 / max (ms) | Debt max (MiB) | Publications | Gets (rejected, timed out) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 GiB | R1024 | 9.9 | 0 | 0 | 1847 / 2793 | 144 | 18 | 298 (0, 0) |
| 1 GiB | off1024 | 9.7 | 0 | 0 | 1566 / 1669 | 96 | 27 | 296 (0, 0) |
| 1 GiB | R2048 | 10.3 | 0 | 0 | 1877 / 2099 | 236 | 10 | 315 (0, 0) |
| 1 GiB | off2048 | 11.0 | 0 | 0 | 1747 / 2047 | 136 | 15 | 334 (0, 0) |
| 4 GiB | R1024 | 9.3 | 0 | 0 | 2849 / 4059 | 172 | 15 | 286 (0, 0) |
| 4 GiB | off1024 | 9.8 | 0 | 0 | 1908 / 2276 | 132 | 26 | 302 (0, 0) |
| 4 GiB | R2048 | 9.7 | 0 | 0 | 2052 / 2777 | 255 | 10 | 299 (0, 0) |
| 4 GiB | off2048 | 9.0 | 0 | 0 | 2380 / 2870 | 160 | 12 | 281 (0, 0) |

A first version of the probe ([run 49677977786](https://github.com/sefamertkaya/hisardb/actions/runs/49677977786), commit `145f159`, and one macOS run) compared admission with an unmatched entry trigger, started each mode from a different state and ran each mode once. The independent review rejected it as a throughput comparison, and the tables above replace it. Its 12 runs also had no timeout and no rejected Get.

**Findings.**

1. **No `DEADLINE_EXCEEDED` (acceptance test 2).** No Put and no Get timed out in the 24 runs above, nor in the 12 of the first version, at 1 and 4 GiB on both machines. The longest Put took 4.6 s, 0.4 s under the timeout. It came in the first group of the Linux job, on a cold runner; the same mode's repeat took at most 2.2 s. Every other run stayed at or below 4.1 s. These latencies are queueing at a saturated disk: four writers with 1 MiB in flight each, three voters sharing one disk at 8 to 11 MiB/s. Admission does not cause them; the runs without it reach 3.2 s. The margin to the timeout is still thin on this hardware (risk below).
2. **Admission costs no throughput that these runs can resolve.** The matched pairs on Linux, as the mean of two repeats:
   - at 4 GiB, R1024 accepted 8.15 MiB/s and off1024 8.4;
   - at 1 GiB, 7.5 against 8.45, or 8.7 against 8.45 without the cold first group;
   - R2048 against off2048 gave 8.4 against 8.85 at 1 GiB and 8.5 against 8.45 at 4 GiB.

   One mode alone varied by up to 0.9 MiB/s between its repeats (off2048 at 4 GiB, 8.9 and 8.0), so a cost below about 10% is not resolved. On macOS the pairs gave 9.9 against 9.7 and 9.3 against 9.8.
3. **Admission bounds the debt; the matched trigger alone does not.** With the same trigger as R1024's mark, off1024 reached 256 MiB at 4 GiB on Linux, 1.25 times the default `D_max`, and nothing would stop it from growing further. With admission the debt stopped at 208 MiB, within `D_max` plus the sample's two-segment margin, and at 408 MiB under R2048's 410 MiB.
4. **The hold is rare and short at the default.** Admission held Puts in two of the eight Linux runs with it: 349 rejections in one R1024 run at 4 GiB, about 4.4 s of writer waiting in 121 s, and 27 in one R2048 run at 1 GiB. On macOS the debt peaked at 172 MiB under R1024 and never reached a bound.
5. **A larger `D_max` does not buy throughput.** R2048 published half as often as R1024 (4 to 7 publications against 11 to 15) and accepted 8.4 and 8.5 MiB/s, against R1024's 7.5 (8.7 without the cold group) and 8.15 on Linux. A later mark lets each publication cover more changed bytes, so each takes longer. The sustained rate is set by how fast publications absorb changed bytes, not by the bound. This supersedes finding 6 of section 7. That finding inferred 1 to 3 MiB/s at 4 GiB from the single-store publication time, measured under a faster write rate than three voters on one disk sustain.
6. **Reads stayed available.** No Get was rejected or timed out, also while Puts were held. The longest Get took 4.1 s, in the same cold group as the longest Put. Each Get is one log entry. G (16 MiB by default) therefore covers about 240,000 Gets of short keys while Puts are held, at about 70 log bytes each (below).

**Limitations and risk.**
- Two repeats per mode on one Linux runner and one on one Mac. A throughput difference below about 10% is not resolved.
- The three voters share one disk and one JVM, so the per-voter write rate is a third of a deployment's.
- Values are 1 MiB only. Small values are bounded first by the point API's 65,536 retained retry outcomes per 60 s, about 1,100 mutations per second, which no debt bound reaches.
- The writers retry after 50 ms; a client with longer backoff would accept less.
- The probe ran before commit `d55030d` added `F` to the startup check. That commit changes only the check at start, and the default `R` passes it either way, so these runs are unaffected.
- **Risk:** the slowest Put came within 0.4 s of the 5 s submission timeout on a cold, shared, saturated disk. It is queueing, with or without admission, not a hold. A deployment with a disk per voter is expected to queue less, but that is not measured here.

### The per-entry overhead `h`

`PointBackgroundCheckpointIT.thePerEntryOverheadStaysBelowTheProvisionalH` writes Puts through the leader and reads its closed segments: the log bytes after the 8-byte segment header, minus the encoded command bytes of the state machine entries, divided by the commands. The metadata entries Ratis writes between commands count against the commands, as the bound needs. macOS, Java 25.0.2:

| Value | In flight | Commands | Log entries | h |
| --- | --- | --- | --- | --- |
| 16 B | 1 | 524 | 1,048 | 50.0 B |
| 16 B | 64 | 3,287 | 5,207 | 43.8 B |
| 1 KiB | 64 | 3,911 | 6,318 | 47.2 B |
| 64 KiB | 16 | 292 | 504 | 51.3 B |
| 1 MiB | 4 | 32 | 67 | 54.2 B |

The provisional `h` of 256 bytes overestimates the measured 44 to 54 bytes by about five times. In the startup check `4096 × h` is 1 MiB with 256 bytes and 0.2 MiB with 54 bytes, a difference of 0.08% of the default `R`. Between samples the estimate overcounts by about 200 bytes per admitted entry, at most about 0.2 MiB per second at the retry budget's 1,100 mutations per second. The test asserts `h ≤ 256`, so a Ratis change that grows the framing fails it.

### Admission behavior (in-process integration tests)

`PointBackgroundCheckpointIT`, three voters, 16 KB segments, `D_max` 256 KiB and `G` 64 KiB, with publications failing at `MANIFEST_CHECKED`:
- **The mark re-sends its request:** at least three failed publications follow while the mark holds, at the backoff's pace.
- **Reads while Puts are held:** 918 Gets passed between the Put hold at `D_max` and the hold at `D_max + G`. The log after the base stayed within `D_max + G + P + 4096h`.
- **Read rate times hold within `G` (asserted, December 16, 2026):** `readsPassWhileTheirRateTimesTheHoldStaysWithinGAndStopPastIt`, `D_max` 256 KiB and `G` 64 KiB, Puts held at a fresh sample. 100 Gets at 20 per second over 5.0 s reserved 27,100 bytes, under half of `G`, and all passed. Past that, 937 more passed before Gets were held at a fresh sample. The log grew 69,520 bytes over the 1,037 reads, 67 bytes per read against 271 reserved, from 261,298 to 330,818 bytes. That is within `D_max + G` plus the two-segment margin, and above `G` less that margin. Gets passed again once a publication succeeded.
- **Leader change:** with publications failing on every voter, a new leader elected over a log at the bound held its first Put with `CHECKPOINT_BACKLOG`. Its sample was already at the bound before it admitted anything, and it served a Get. Once publications succeeded it admitted Puts again.
- **Deletes at Low:** with the leader's space level Low and its debt above `D_max`, a Put got `STORAGE_SPACE_LOW`. All 117 Deletes of the keys written passed and applied, and a Put passed again once space returned and a checkpoint published. That Deletes at Low free real space is shown on Linux by `PointImageSpaceDiskFaultIT`, with admission off: the child voters of the disk fault harness run without it. Admission changes only which requests are admitted, which this test covers, not how a Delete frees space.
- **Acceptance tests 1c to 1e:**
  - While Ratis answered every snapshot request from its gap check, its snapshot index and purge stayed at the old base. Once Ratis called `takeSnapshot` again, the base reached Ratis with no write and Ratis purged.
  - Snapshot requests completed with the old index while a publication was held and after it failed, and the next publication reached Ratis.
  - Over 12 s of an idle log, with a snapshot request to every voter each second, no voter captured again.
- **The adoption race of acceptance test 3:** `RatisPointStateMachineTest.noCaptureStartsBetweenAnInstallAttemptAndItsAdoption` shows that it cannot happen. An install attempt waits for a pending publication, and from then on neither the trigger, a deposited request nor an outside `checkpointNow` starts a capture. So `adoptPublished` never meets a raced capture, and the crash case the ADR named has no state to start from. A crash during the reload that follows an adoption reaches the same `RELOADING` and `REOPENED` steps as an install. `PointInstallCrashIT` kills at those steps on the fetch path only; no test kills an adopting follower.

### The restart at the bound (`PointReplayDebtDiskFaultIT`)

**Method.** Three child voters run with the leader on a 1 GiB dm-flakey volume of its own. Its first publication, started by the mark, is held at `MANIFEST_CHECKED`, so nothing publishes and Puts fill its log until it rejects one with `CHECKPOINT_BACKLOG`. The leader is then killed with SIGKILL and restarted through the verified restart path.

The restart deletes the held stage and retires the old store generations first. It then checks for `R` (ADR 0006 decision 7), builds a new generation from the base and replays the log after it. The restarted voter records the usable space and the time of its `R` check. A watcher samples the volume's usable space every 20 ms. The restart's peak is the usable space at the check minus the lowest sample between the check and the voter's apply of the committed index. The test asserts that the check saw at least the usable space after the kill, and that the peak is at most `R`. It also prints the lowest usable space in the 15 s after the apply, without asserting it.

The sizes are scaled so that the startup check `2.5 × (D_max + G + P + 4096h + S) + F ≤ R` passes, with `F` = 144.8 MiB (finding 2). Linux runner, [run 49708758981](https://github.com/sefamertkaya/hisardb/actions/runs/49708758981), commit `8e5aafc`:

| Values | R | D_max / G / P / S | Check needs | Puts admitted | Retained log at the hold (bound with 2S) | Freed before the check | Peak after the check | Peak / retained log | Lowest in 15 s after the apply |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 MiB | 448 MiB | 88 / 4 / 16 / 8 MiB | 437.3 MiB | 88 | 92.2 MB (131.1 MB) | 132.6 MB | 214.3 MB | 2.32 | 214.3 MB |
| 128 B | 192 MiB | 9 / 1 / 1 / 1 MiB | 177.3 MiB | 38,308 | 9.4 MB (14.7 MB) | 82.1 MB | 78.2 MB | 8.28 | 85.8 MB |

The three further runs at the same commit peaked at 212.2 to 214.3 MB with 1 MiB values and at 78.1 to 78.3 MB with 128-byte values.

The same cases at the sizes of the one-block `F` ([run 49692398377](https://github.com/sefamertkaya/hisardb/actions/runs/49692398377), commit `d55030d`: `R` 320 and 128 MiB, `D_max` 64 and 9 MiB) peaked at 154.6 MB over a 69.1 MB log and at 78.1 MB over 9.4 MB, also within `R`.

**Findings.**

1. **Admission holds the retained log within the bound.** It reached 70% and 64% of the bound with its two-segment sample margin.
2. **A new store generation costs a fixed `F` before it replays anything.** The first run of this method ([run 49686348575](https://github.com/sefamertkaya/hisardb/actions/runs/49686348575), commit `18d2624`) gave the 128-byte case `R` = 48 MiB, which the check without `F` allowed. It failed: the peak was 78.1 MB over a retained log of 9.4 MB. The same 78.1 MB recurs in every 128-byte run. It is RocksDB's preallocation for the new generation:
   - the WAL in blocks of 1.1 × `write_buffer_size`, 70.4 MiB with the default 64 MiB buffer (`DBImpl::GetWalPreallocateBlockSize`, capped by `max_total_wal_size` and `db_write_buffer_size` when set);
   - the MANIFEST by `manifest_preallocation_size`, 4 MiB by default.

   One block and the MANIFEST are 74.4 MiB, or 78.0 MB. The startup check omitted them. The earlier method compared usable space with its level after the kill. It missed them because the retirement before the check freed more than the preallocation took. Commit `d55030d` added one block and the MANIFEST to the check. The independent review of that commit then found, in the RocksDB 9.10 source, that a memtable switch preallocates a new WAL while the old one keeps its unused block until it is closed (`DBImpl::SwitchMemtable`, and the close in `SyncClosedWals`), and that the four column families share one WAL. A restart can therefore hold two blocks at once. Commit `dd95a7d` counts two blocks: `F` = 2 × 70.4 + 4 = 144.8 MiB at the defaults. The second block is the review's reading of the source and is not observed here.
3. **With `F` counted, the restart stays within `R`.** The 128-byte peak is one block and the MANIFEST plus 0.2 MB. The 1 MiB peak is 78.0 MB plus 136.3 MB, 1.48 times the retained log; with `F` it is 2.32 times the log, below the check's 2.5 times the bound plus `F`. In the first run, the 1 MiB case with a 54.5 MB log peaked at 77.1 MB, about one block alone. A likely explanation, inferred from the sizes and not from file listings: replayed writes fill the preallocated WAL without taking new space, and extra space appears when a memtable flush writes a table file or a switch preallocates a second block before the replay finishes.
4. **After the apply the store keeps growing for a while.** Within 15 s of the apply, usable space fell to 214.3 MB and 85.8 MB below its level at the check. That includes `F`, the replayed values the store keeps (92 MB in the 1 MiB case), compaction and the first publication. ADR 0006 charges these to the store's data and to `H`, not to `R`, so the test does not assert them.
5. **One restart did not reach the commit within 60 s.** In the full suite at commit `dd95a7d` ([run 49703590823](https://github.com/sefamertkaya/hisardb/actions/runs/49703590823)), the restarted 128-byte voter applied up to index 69,503 and did not reach the committed 69,993 within 60 s, so the space assertions were not reached. It did not recur in the four runs at commit `8e5aafc` ([49708758981](https://github.com/sefamertkaya/hisardb/actions/runs/49708758981), [49709279688](https://github.com/sefamertkaya/hisardb/actions/runs/49709279688), [49709765832](https://github.com/sefamertkaya/hisardb/actions/runs/49709765832), [49710351008](https://github.com/sefamertkaya/hisardb/actions/runs/49710351008)), nor in the earlier runs of this test. M1-16 found the cause ([note](2026-12-16-restarted-voter-stall.md)): no stall. The restarted voter replays the whole retained log after it reports ready, one synced RocksDB batch per entry, at about 1,100 to 1,200 entries per second for a log of this size. A fixed 60 s wait was too short. In 30 instrumented runs the replay took 11 to 72 s, three runs exceeded 60 s, and the applied index rose in every sample. The test now waits while the replay progresses.

**Limitations.** One run per case per size. The split of the peak between WAL and table files is inferred, not observed. `F` follows the store's own options; an operator who raises `write_buffer_size` raises `F` with it, and the check follows.

## 9. Proposed final values (for maintainer approval)

**Approved** by the maintainer on December 16, 2026, as proposed below ([ADR 0009](../adr/0009-checkpoint-off-the-apply-path.md#maintainer-decision-december-16-2026)). The read availability condition is now asserted (section 8).

| Setting | Provisional | Proposed | Evidence |
| --- | --- | --- | --- |
| Restart reserve `R` | 1 GiB (ADR 0006) | **1 GiB, unchanged** | Doubling it raised no throughput (section 8, finding 5) and would hold another GiB free on every voter. With `F` the startup check needs 939 of the 1024 MiB at the defaults. |
| `D_max` | `R / 5` = 205 MiB | **`R / 5`, unchanged** | Under load the debt stopped at 208 MiB, within `D_max` plus the sample margin, with no timeout. The restarts at the bound stayed within `R` with `F` counted. The check needs `2.5 × (205 + 16 + 64 + 1 + 32) + 144.8` = 939 MiB. |
| Request mark | `D_max / 2` = 102 MiB | **`D_max / 2`, unchanged** | The mark started the checkpoints in every run with admission. At the default, Puts were held in one of four Linux runs, for about 4.4 s of 121 s. The later mark of `R2048` bought no throughput. An earlier mark is not measured. |
| Read allowance `G` | 16 MiB | **16 MiB, unchanged** | No Get was rejected in any run. 16 MiB covers about 240,000 Gets while Puts are held. |
| Entry overhead `h` | 256 B | **256 B, unchanged** | Measured at 44 to 54 B. The margin costs 0.08% of `R`, and a test fails if the framing outgrows it. |
| New generation `F` | not in the check | **Added to the check**, computed from the store's options: two WAL blocks and the MANIFEST, 144.8 MiB at the defaults | Section 8, restart findings 2 and 3. One block and the MANIFEST were measured; the second block is the review's reading of RocksDB's memtable switch. |
| Checkpoint trigger (M1-11) | 400,000 entries; 256 MiB proposed by M1-11b | **No separate byte threshold.** The request mark is the byte trigger, and Ratis's 400,000-entry trigger stays as the entry ceiling. | In every run with admission, the mark alone started the checkpoints. A 256 MiB threshold would lie above `D_max` and never fire. The startup check bounds the retained log, not the trigger, as the maintainer asked. |

**Consequences.**
- With `D_max = R / 5`, the smallest `R` the check accepts at the defaults rises from 565 MiB to 855 MiB: `R ≥ 2 × (2.5 × (G + P + 4096h + S) + F)`.
- Every restart takes `F` from `R`, also with admission off. ADR 0006 sizes `R` for the replay alone; at the default 1 GiB, `F` fits, but ADR 0006's sizing text should name it.
- The admission switch must stay internal. Without it there is no byte trigger, and the retained log is bounded only by the entry trigger (section 8, finding 3).
- With small values the entry trigger and the retry budget, not `D_max`, bound the replay: 400,000 entries of about 250 bytes is about 95 MiB.
- No documented guarantee is weakened: adding `F` makes the check stricter. The values stay configurable within the startup check.
- **Open risk:** the slowest Put came within 0.4 s of the 5 s timeout on a cold shared runner (section 8, finding 1).
