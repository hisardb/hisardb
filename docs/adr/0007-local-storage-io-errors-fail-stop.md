# ADR 0007 | Local storage I/O errors fail stop

**Status** Accepted. Maintainer decision of December 9, 2026, implemented in M1-04g. Revised by a second maintainer decision on the same day, implemented in M1-04h. The revision makes fail stop the default for every I/O error of a local storage operation, `EROFS` included, unless an exception below applies. It also replaces the classification by the C library's text with RocksDB status codes and JDK exception types. [ADR 0006](0006-storage-failure-restart-and-disk-full.md) keeps its full-disk behavior. Corruption of local data and the fence are proposed separately in [ADR 0008](0008-fenced-voter-by-role-and-evidence.md). Amended on December 22, 2026 (M1-40, maintainer decision): a leader without progress fails stop too, [below](#amendment-a-leader-without-progress-fails-stop-m1-40-december-22-2026).

## Context

Two earlier decisions already fail stop on a storage write failure: [ADR 0005](0005-ratis-append-acknowledgement-patch.md) for a Raft log write, and M1-04c for a RocksDB failure in committed application ([ADR 0006](0006-storage-failure-restart-and-disk-full.md) decision 6). Before this ADR, the other paths that touch the voter's storage each chose their own handling. M1-04c's review listed them:

- a local checkpoint retried after a backoff;
- a failed scan page read fenced the node and left the process running;
- pruning superseded checkpoint images ignored the failure;
- a follower install retried its staging, record and publication after a backoff;
- the install record's retirement retried with the next entry;
- retiring the generation an install replaced only recorded the failure;
- the transfer service answered `INTERNAL` to the requester.

A failed write may leave the page marked clean with the error dropped. A retry can then report success for data that never reached the device; this is the PostgreSQL "fsyncgate" lesson, and the reason M1-04c chose fail stop. A failed read says that the device can no longer return data it holds. A retry hides a failing device. A fence keeps a process up that serves nothing and cannot recover by itself. Only a restart through the verified path rebuilds a store the node can trust: a fresh generation from the published base and the retained Raft log.

The first version of this ADR counted only EIO, recognized by the C library's text (`Input/output error`, or `I/O error` in musl). That left three problems:

- Other errno values that mean a failing device kept the retry. The main one is `EROFS` after ext4 remounts itself read-only.
- The text depends on the C library and on the locale. glibc translates `strerror` under a non-English `LC_MESSAGES`, so a translated text would silently turn a fail stop into a retry.
- Three paths did not act on an error: the free-space sampler, the publisher's close, and a background RocksDB error on an idle node. The revision settles the first two; the third has no timely signal in RocksJava (Consequences).

## Decision

1. **Rule.** An I/O error of a local storage operation fails stop, unless an exception in decision 3 applies. The node fences, prints `HisarDB fail stop: <reason>`, and exits with status 70 (`FailStop`). It never retries the operation and never serves again from that process. The orchestrator restarts it through the verified path of ADR 0006.

   *Amendment (M1-27, December 22, 2026).* A fail stop ends the process through the C library's `_exit`, not through `Runtime.halt`, whose exit handlers wait for a running RocksDB compaction and can hang ([measurements](../research/2026-12-22-bounded-compaction.md#ending-the-process)). Ratis also ends the process by itself: when its gRPC server cannot start, when it cannot persist its term and vote, and after an uncaught exception once Ratis has installed its handler for that. Therefore the node registers `_exit` with glibc's `on_exit` once its store is open, so on Linux every later end of the process skips the handlers registered before. An end while the store is still being opened can wait for a compaction. Java's shutdown hooks still run where they did. A C library without `on_exit`, as on macOS, logs a warning, and there only HisarDB's own fail stops are covered. Both calls need `--enable-native-access` as RocksDB's JNI library does.
2. **Classification without text.** `StorageErrors.classify` gives every failure one kind.

   It looks at each cause chain:
   - A chain that passed through gRPC is `TRANSFER`.
   - A chain with a link that reports a closed, fenced or unavailable component is `STATE`. The failure that fenced it was handled when it arose.
   - Otherwise the chain's origin, its last link, decides:

   | Origin | Kind |
   | --- | --- |
   | `RocksDBException` with status `IOError`, subcode `NoSpace` | `OUT_OF_SPACE` |
   | `RocksDBException` with any other `IOError` subcode, with status `Undefined`, or with no status | `IO_ERROR` |
   | `RocksDBException` with status `Corruption` | `CORRUPTION` |
   | `RocksDBException` with `ShutdownInProgress`, `Busy`, `TryAgain`, `TimedOut` or `Aborted` | `STATE` |
   | `RocksDBException` with any other status | `VALIDATION` |
   | A failure HisarDB raises itself (`StorageErrors.Classified`) | the kind it declares |
   | An interruption or a closed channel (`InterruptedIOException`, `ClosedChannelException`, `FileLockInterruptionException`, `InterruptedException`), or a Ratis `RaftException` | `STATE` |
   | Any other `IOException`, which the JDK's file system code raised, every `FileSystemException` included (`NoSuchFileException`, `AccessDeniedException`, `DirectoryNotEmptyException`, `AtomicMoveNotSupportedException`) | `IO_ERROR`, unless it reports `ENOSPC`: then `OUT_OF_SPACE` |
   | Anything else, such as a runtime exception | `VALIDATION` |

   - **Failures HisarDB raises.** Every failure HisarDB raises on these paths declares its kind:
     - `CheckFailed`: a check of content, identity, limits or invariants;
     - `TransferFailed`: a peer that refused or broke a transfer, or sent data that does not match its manifest;
     - `Inactive`, `UnavailableException`, `ScanRestartRequired`, `CapacityExhausted` and `PublicationRejectedException`: a component that is closed, fenced or full;
     - `SpaceLow` and `VolumeTooSmall`: a refusal for lack of space.

     A plain `IOException` that HisarDB raises only wraps a cause, such as a RocksDB status, an interruption or a parse failure, and that origin decides its kind. An undeclared `IOException` with no cause counts as an I/O error, so a new failure that someone forgets to declare fails stop instead of being retried. The first version of this revision missed the checks in `PointRecoveryWitness` and `WitnessLedger`; an independent review found them, and they are now `CheckFailed`.
   - **Suppressed failures.** A failure takes the most severe kind among its chains, including those of suppressed failures, so an I/O error met while cleaning up after another failure counts. Failures suppressed below a state report are not followed: they belong to the failure that was handled when it arose. A chain cut short by a cycle adds no kind of its own.

   No text is read except one: the JDK reports out of space only as `strerror(ENOSPC)`, `No space left on device` in glibc, musl and macOS. A text that is not recognized, translated for example, makes the failure an I/O error, so the check can only add a fail stop, never remove one.
3. **Explicit exceptions.** Each of these is not an I/O error of the device, or has its own policy:
   - **Out of space** follows ADR 0006:
     - The levels, the `STORAGE_SPACE_LOW` rejection, the restart preflight and the install fetch's space check are unchanged.
     - A checkpoint that runs out of space is still retried after the backoff.
     - Decision 6 of ADR 0006 still fails stop on every RocksDB failure in committed application, out of space included.
   - **Transfers and the network:** a peer that refused, broke or timed out a transfer, or sent an image that does not match its manifest, is `TRANSFER`. An install attempt retries it after a backoff and ends on a term change (ADR 0003). A local write of the fetched image that fails is an I/O error.
   - **Validation:** a HisarDB check that fails is not a device error. Examples are a manifest or digest mismatch, a size limit, a wrong identity or an invariant. The path keeps its handling: a checkpoint retries after the backoff, an install retries, and a scan read or committed application fences.
   - **Corruption reported by RocksDB** (`Corruption`) keeps its path's handling until ADR 0008 is decided. A corrupt block under a scan fences, and in committed application it fails stop through ADR 0006 decision 6.
   - **State:** an interruption, a closed channel, a closing or fenced component, or a RocksDB shutdown is not a device error.
   - **The node's own close.** A failure to release the checkpoint publisher's lock at close is dropped, a Raft log failure during an orderly close only fences, and a fail stop started from another thread (decision 5) does nothing once the node closes itself or has already failed stop. The process is ending, the kernel releases the lock, and the next start verifies the voter.
   - **The read of an image before a group ends** ([ADR 0009](0009-checkpoint-off-the-apply-path.md#amendment-read-the-images-of-the-voters-that-stay-before-a-group-ends-m2b-07-december-30-2026), M2B-07; maintainer decision, December 30, 2026): an I/O error of this read alone does not stop the process. The voter goes on, its image counts as damaged, and the group does not end. If the replaced voter is gone, a stop would take the whole range down, and the start after it would be refused for the same error. Every other read of the same file fails stop as before.
4. **Paths.**

   | Path | Before M1-04g | Now |
   | --- | --- | --- |
   | Raft log write | fail stop (ADR 0005) | unchanged |
   | Committed application and metadata entries (`notifyTermIndexUpdated`) | any RocksDB failure fails stop (M1-04c) | unchanged |
   | Local checkpoint: flush, stage, manifest, pointer | retried after a backoff | an I/O error fails stop; out of space, validation and state failures are retried after the backoff |
   | Pruning superseded checkpoint images | ignored | an I/O error fences the publisher and fails stop; other failures are left to the next prune |
   | Scan page read | fence | an I/O error fails stop; corruption and validation failures fence |
   | Serving a checkpoint transfer (reading the published image) | `INTERNAL` to the requester | an I/O error fails stop; a requester that goes away is not a storage error |
   | Reading the published image before a group ends (M2B-07) | (did not exist) | an I/O error counts as damage of the image, see decision 3; the voter goes on |
   | Follower install: staging the fetched image, writing the install record, publishing | retried after a backoff, unless ambiguous | an I/O error fails stop; transfer, space and validation failures are retried |
   | Install record retirement while applying | retried with the next entry | an I/O error fails stop |
   | Retiring the generation an install replaced | recorded | an I/O error fails stop |
   | Restore of a base, at a start or an install reload: linking a table file | a failed link fell back to a copy | an I/O error of the link stops the restore: the start is refused, and a reload fails stop. Only a link failure that is not an I/O error falls back to a copy: a filesystem without hard links (`UnsupportedOperationException`), or out of space, where the copy then fails too |
   | Background RocksDB flush or compaction | seen only at the next write | unchanged: the next committed entry fails stop through ADR 0006 decision 6 (see Consequences) |
   | Free-space sampler | kept the last level | an I/O error fails stop; the level stays until then |
   | Start: preflight, restore, witness check, ledger, generation retirement | the start stops | unchanged: no retry, the start is refused |

5. **A fail stop under a lock.** Two callers fail stop from a new thread, so that no lock order is added:
   - a prune, which runs under the publisher's monitor and fences the publisher first;
   - the free-space sampler, under its own monitor.

   Every other path calls the fail stop directly.

## Amendment: a leader without progress fails stop (M1-40, December 22, 2026)

**Problem.** The rule above needs an error. A volume that stops answering gives none. Ratis's leader steps down when it loses contact with a majority, not when it stands still, so it leads on, answers nothing, and two healthy voters follow it for good ([measurements](../research/2026-12-22-apply-that-never-returns.md)).

**Decision.** A leader that has work and makes no progress on it for a limit fails stop, with status 70 as for an I/O error. What counts is progress, not how long one operation takes. `LeaderProgressWatch` keeps a clock for each kind:

| Clock | Work | Progress |
| --- | --- | --- |
| Apply | An entry is committed and not applied | The applied index moves |
| Admission | The lock of an admission or of an apply stays taken, for example by a checkpoint capture: one attempt to pass it is still waiting. Or the directory of the Raft log, whose size an admission needs, is not read to the end. Since M1-39 requests do not take the lock of the apply, so with requests their committed entries wait and the apply clock runs as well; this clock also sees it on an idle leader | The lock is passed, or the applied index moves |
| Log | An entry is appended to the Raft log and not flushed | The flushed index moves |

The log has a clock because Ratis never commits past the leader's own flushed index (`RaftLogBase.updateCommitIndex`). A log write that hangs on the leader therefore holds the group even while both followers have the entry.

- **Leaders only.** A follower that stands still holds up nobody, and it catches up when its volume answers. Its clocks start when it leads.
- **The limit** is 30 s (`hisardb.point.leader.stall-limit-ms`). The longest standstill of a healthy leader measured under load was 7.7 s, so the margin is about four times ([measurements](../research/2026-12-22-apply-that-never-returns.md#the-longest-pause-under-load)). That holds only because a checkpoint capture no longer waits for a compaction ([ADR 0009 decision A7](0009-checkpoint-off-the-apply-path.md#a-the-publication-runs-beside-apply)): before, a healthy leader stood still for up to 455 s in a test with three voters in one process, and no useful limit was safe.
- **Time.** The clocks count the watch's own ticks, at most 200 ms each. A process that was suspended or starved is not taken for a stalled one, but a stall on a starved machine is seen later.
- **No lock.** The watching thread reads atomic values only, and a second thread tries what may block. The stop takes no lock before the process ends, and it waits at most 5 seconds for the console, unless the process cannot start a thread to print on.
- **The node's own close.** Decision 3 lets a close pass without a fail stop. A close that hangs while the node still leads is an exception: the watch runs until Ratis has ended the leadership.

**Safety.** The stop is a SIGKILL to the other voters and to the restart. An entry that was committed is in the logs of a majority, and an entry that was not flushed was never acknowledged.

**Consequences.**

- A healthy leader on a volume that is too slow is stopped as well. If every volume stands still for the limit, the leadership moves on, at most once per limit and voter, and each stopped voter pays for a restart.
- On Linux, a process with a thread that waits inside the kernel cannot finish ending. Its other threads are gone, so it sends no heartbeat, but its connections are not reset, and its ports and the lock on the voter's directory stay taken until the volume answers. Clients need deadlines. The lock keeps a second process off the directory. An orchestrator must expect that it can neither kill nor replace the voter on that volume before.
- A voter that is elected while it still verifies an installed base applies nothing meanwhile and is held to the same limit. At about 5 seconds per GiB on a cold cache ([checkpoint cost](../research/2026-12-15-checkpoint-cost.md)), that takes a base of several GiB.
- A device that completes one operation within each limit is never stopped, however slow it is. A scan page that hangs on a read outside the locks holds only its own request.

**Alternatives.** A limit on one apply misses a lock held by other work and the log. Handing the leadership over needs the locks that are stuck. A liveness probe leaves the fault to the deployment.

## Alternatives considered

- **Retry after a backoff,** as the checkpoint did. Rejected: a retry after a failed sync can succeed against pages whose write was lost, and it hides a failing device.
- **Fence and keep the process running,** as the scan read did. Rejected for I/O errors: the node never recovers by itself, while a restart through the verified path can.
- **Count only EIO, by its text,** the first version. Replaced: it missed `EROFS` and `EUCLEAN`, and it depended on the C library and the locale.
- **Read errno through native code.** Precise, but it adds JNI code to the core, and RocksDB's status code and the JDK's types already separate what matters. Out of space is the one case they do not separate, and a missed recognition fails safe.
- **Classify each `IOException` by the class that raised it,** for example from its stack trace. Rejected: fragile, and it would still count HisarDB's own undeclared failures as storage errors. Declaring HisarDB's failures makes the exceptions explicit.
- **A RocksDB event listener or a poll of `rocksdb.background-errors` for background errors.** Tried and dropped: RocksJava drops the main flush reasons before a listener runs, and the counter cannot tell out of space from an I/O error (Consequences).

## Consequences

- A voter whose disk keeps failing exits at every attempt and stays down: its restart refuses to start, or fails stop at the next error. The group keeps serving with the other two voters, and an operator replaces the volume. Correctness comes before availability.
- A leader whose disk fails exits. The group elects a new leader. Every live scan ends, and the client restarts its scan.
- A single bad sector, or ext4 remounting the filesystem read-only, now ends the process at the first local operation that meets it.
- A failure that HisarDB raises without declaring its kind fails stop. A review of new failure sites must check the kind; `StorageErrorsTest` documents the rules.
- A filesystem that refuses hard links with an errno (`EPERM`, `EXDEV`, `EMLINK`) now refuses a restore instead of copying. HisarDB requires hard links on the voter volume, as ext4 and XFS provide.
- Out-of-space recognition outside RocksDB still depends on the JDK's text. The deployment image must pin a locale whose `strerror` is the English text (M3-03). Under another locale, out of space on a JDK file operation fails stop: the restart preflight then refuses the start until space returns.
- A background RocksDB flush or compaction error still waits for the next committed entry, which fails stop through ADR 0006 decision 6, out of space and corruption included. An idle node may serve reads from its memtable and cached blocks until then, and a read that reaches the device fails stop on its own path. RocksJava cannot report these errors in time:
  - `AbstractEventListener` converts the reason before the listener runs, and its `BackgroundErrorReason` knows only flush, compaction, write callback and memtable, in 9.10.0 and in 10.4.2 alike.
  - It throws on the other native reasons, such as a flush that runs with an empty WAL or a manifest write. In a probe, a flush into an unwritable directory reached no listener.
  - The `rocksdb.background-errors` counter cannot tell out of space, which ADR 0006 keeps running, from an I/O error.
- Every `FileSystemException` counts as an I/O error, so does running out of file descriptors (`EMFILE`). A descriptor leak therefore ends in a fail stop and a restart, not in retries. The free-space probe reads `/proc/self/mountinfo` on Linux, so a failure there fails stop too.

## Acceptance tests

- Unit tests:
  - `StorageErrorsTest`: every row of the table, a translated text, gRPC chains, state reports, suppressed failures and a cycle.
  - `RatisPointStateMachineTest`:
    - a read-only filesystem during a checkpoint fails stop, and out of space backs off;
    - a storage failure injected into the `notifyTermIndexUpdated` metadata path fails stop, and another failure fences;
    - a scan read I/O error fails stop, and a corrupt block fences;
    - a free-space probe I/O error fails stop.
  - `CheckpointRestoreTest`: a filesystem without hard links falls back to a copy, and a link that fails with an I/O error stops the restore.
- Linux, on a dm-flakey device: `PointStorageIoErrorDiskFaultIT`.
  - A follower and a leader each meet a write error (EIO) while a requested checkpoint is created, and each fail stop with status 70.
  - A follower's filesystem is remounted read-only by ext4 (`trigger_fs_error` with `errors=remount-ro`), and a requested checkpoint fails stop with status 70 on `EROFS`.
  - A leader meets a read error while it reads a scan continuation page, after the page cache was dropped, and fails stop with status 70.
  - Each repaired voter rebuilds and equals the others.
- A leader without progress (M1-40): `LeaderProgressWatchTest` (the clocks and the threads), `PointLeaderStallIT` (a process for each voter: an apply, a log flush, a checkpoint capture and a lock that never return on a leader, an apply and a log flush that never return on a follower, stalls below the limit, and a close during a stall) and, on Linux, `PointLeaderStallDiskFaultIT` (a suspended device under the log and the store together, and under each alone).
- Earlier suites still pass: `PointStoreFailureDiskFaultIT`, `PointLogFailureDiskFaultIT`, `PointStorageSpaceDiskFaultIT` and `PointInstallDiskFaultIT`.
