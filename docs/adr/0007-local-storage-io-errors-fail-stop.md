# ADR 0007 | Local storage I/O errors fail stop

**Status** Accepted (maintainer decision, December 9, 2026; implemented in M1-04g). It sets one rule for every path that meets an I/O error of the node's own storage. Before this, the rule depended on the path. [ADR 0006](0006-storage-failure-restart-and-disk-full.md) keeps its full-disk behavior, and this ADR does not change it.

## Context

Two earlier decisions already fail stop on a storage write failure. [ADR 0005](0005-ratis-append-acknowledgement-patch.md) does so for a Raft log write. M1-04c does so for a RocksDB failure in committed application ([ADR 0006](0006-storage-failure-restart-and-disk-full.md) decision 6). The other paths that touch the voter's storage each chose their own handling. M1-04c's review listed them as open:

- a local checkpoint retried after a backoff;
- a failed scan page read fenced the node and left the process running;
- pruning superseded checkpoint images ignored the failure;
- a follower install retried its staging, record and publication after a backoff;
- the install record's retirement retried with the next entry;
- retiring the generation an install replaced only recorded the failure;
- the transfer service answered `INTERNAL` to the requester.

An EIO means the device or the filesystem could not complete the operation. After a failed write, Linux may already have marked the page clean and dropped the error, so a retry can report success for data that never reached the device; this is the PostgreSQL "fsyncgate" lesson, and the reason M1-04c chose fail stop. A failed read says that the device can no longer return data it holds. A retry hides a failing device. A fence keeps a process up that serves nothing and cannot recover by itself. Only a restart through the verified path rebuilds a store the node can trust: a fresh generation from the published base and the retained Raft log.

## Decision

1. **Rule.** A verified I/O error of the node's local storage fails stop. The node fences, prints `HisarDB fail stop: <reason>`, and exits with status 70 (`FailStop`). It never retries the operation and never serves again from that process. The orchestrator restarts it through the verified path of ADR 0006.
2. **What counts as verified.** Java exposes no errno. A failure counts only if the failure came from a local file operation or from RocksDB and carries the C library's text for EIO. That text is `Input/output error` in glibc and macOS and `I/O error` in musl. Two kinds of failure qualify:
   - an `IOException` whose message carries the text;
   - a `RocksDBException` whose status is `IOError`, other than the out-of-space subcode, and whose message carries it.

   `StorageErrors` makes this check in one place. It follows causes and suppressed failures, so an EIO met while cleaning up after another failure counts too. Any other failure keeps the handling of its path; this ADR adds no fail stop for it.
3. **Not storage.** A failure whose cause chain passed through gRPC came from a peer or the network, and no message on that chain counts. This covers a refused, interrupted or timed-out transfer, and a peer that reports its own storage error to the requester. Such a failure keeps its retry: an install attempt still retries after a backoff and ends on a term change (ADR 0003).
4. **Out of space follows ADR 0006.** The levels, the `STORAGE_SPACE_LOW` rejection, the restart preflight and the install fetch's space check are unchanged. A checkpoint that runs out of space is still retried after the backoff. Decision 6 of ADR 0006 still fails stop on every RocksDB failure in committed application, out of space included.
5. **Paths.**

   | Path | Before | Now |
   | --- | --- | --- |
   | Raft log write | fail stop (ADR 0005) | unchanged |
   | Committed application and metadata entries (`notifyTermIndexUpdated`) | any RocksDB failure fails stop (M1-04c) | unchanged; the metadata path now has a unit test |
   | Local checkpoint: flush, stage, manifest, pointer | retried after a backoff | EIO fails stop; other failures, out of space included, are retried after the backoff |
   | Pruning superseded checkpoint images | ignored | EIO fences the publisher and fails stop; other failures are left to the next prune |
   | Scan page read | fence | EIO fails stop; a corrupt block or a broken invariant still fences |
   | Serving a checkpoint transfer (reading the published image) | `INTERNAL` to the requester | EIO fails stop; a requester that goes away is not a storage error |
   | Follower install: staging the fetched image, writing the install record, publishing | retried after a backoff, unless ambiguous | EIO fails stop; a transfer failure and a refused fetch for lack of space are retried |
   | Install record retirement while applying | retried with the next entry | EIO fails stop |
   | Retiring the generation an install replaced | recorded | EIO fails stop |
   | Start: preflight, restore, witness check, ledger, generation retirement | the start stops | unchanged: no retry, the start is refused |
   | Restore of a base, at a start or an install reload: linking a table file | a failed link fell back to a copy | EIO stops the restore: the start is refused, and a reload fails stop |

6. **A fail stop under a lock.** A prune runs under the publisher's monitor. It fences the publisher at once, then fails stop from a new thread. That keeps a publisher-then-machine lock order from being added. Every other path calls the fail stop directly.

## Alternatives considered

- **Retry after a backoff,** as the checkpoint did. Rejected: a retry after a failed sync can succeed against pages whose write was lost, and it hides a failing device.
- **Fence and keep the process running,** as the scan read did. Rejected: the node never recovers by itself and needs an operator, while a restart through the verified path can recover it.
- **Read errno through native code.** It would be precise, but it adds JNI code to the core. The text check covers the C libraries that HisarDB runs on.
- **Fail stop on every local `IOException`.** Rejected: out of space has its own policy (ADR 0006). Validation failures, such as a manifest mismatch or a checksum error, are not device errors.
- **Fail stop on a corrupt RocksDB block as well.** Not decided here. A checksum mismatch keeps its fence until a maintainer decides on corruption handling.

## Consequences

- A voter whose disk keeps failing exits at every attempt and stays down: its restart refuses to start, or fails stop at the next error. The group keeps serving with the other two voters, and an operator replaces the volume. Correctness comes before availability.
- A leader whose disk fails exits. The group elects a new leader. Every live scan ends, and the client restarts its scan.
- A single bad sector under a scan or a checkpoint now ends the process, not only the request.
- The check depends on the C library's error text. An image with another C library, or a JDK that reports EIO with another text, needs the list in `StorageErrors` extended. The deployment work (M3) must check the image's text.
- Other errno values that also mean a failing device keep their path's handling. Examples are `EROFS` after ext4 remounts itself read-only, and `EUCLEAN` or `EBADMSG` from the filesystem. They are not EIO.
- Some paths still do not act on an EIO. The free-space sampler keeps the last level when reading the free space fails, and samples again later. The publisher's close drops a failure to release its lock file. A RocksDB flush or compaction that fails in the background on an idle node is seen only at the next write, which then fails stop through committed application.

## Acceptance tests

- Unit tests:
  - `StorageErrorsTest`: what counts, what does not, gRPC chains and suppressed failures.
  - `RatisPointStateMachineTest`:
    - EIO during a checkpoint fails stop, and out of space backs off;
    - a storage failure injected into the `notifyTermIndexUpdated` metadata path fails stop, and another failure fences;
    - a scan read EIO fails stop, and a corrupt block fences.
- Linux, on a dm-flakey device: `PointStorageIoErrorDiskFaultIT`.
  - A follower and a leader each meet a write error while a requested checkpoint is created, and each fail stop with status 70.
  - A leader meets a read error while it reads a scan continuation page, after the page cache was dropped, and fails stop with status 70.
  - Each repaired voter rebuilds and equals the others.
- Earlier suites still pass: `PointStoreFailureDiskFaultIT`, `PointLogFailureDiskFaultIT`, `PointStorageSpaceDiskFaultIT` and `PointInstallDiskFaultIT`.
