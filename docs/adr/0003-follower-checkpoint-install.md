# ADR 0003 | Follower catch-up through an application-managed checkpoint install

**Status** Proposed. It adds an internal peer protocol and an install state machine, but weakens no documented guarantee. The open decisions below need the maintainer before the transfer service accepts requests outside tests. [ADR 0001](0001-baseline.md) remains the accepted baseline. The [follower installation contract](../specifications/durable-recovery.md#follower-installation) is the specification this ADR realizes, and the [lagging follower evidence](../features/point-reference.md#lagging-follower-and-the-purge-bound) is its motivation.

## Context

A voter publishes local checkpoints and Ratis purges the log prefix that a published base covers. A follower that misses more entries than the leader retains cannot catch up through log replication. With the node's current state machine it stalls at its last applied index, safely but permanently ([M1-02e1](../features/point-reference.md#lagging-follower-and-the-purge-bound)). The Ratis default purge bound avoids that while every follower is reachable, and pins the leader's log while one is not.

The profile sets `installSnapshotEnabled` to false, which the Ratis 3.2.1 trace reads as notification mode: the leader sends the follower a notification that names its first retained entry instead of file chunks. The default state machine ignores it. M1-02e3 observed it live ([follower install notification note](../research/2026-12-06-follower-install-notification.md)): the notification arrives with the leader id and first retained entry once the peer interceptor admits the InstallSnapshot RPC, which it did not before. The Ratis 3.2.1 trace ([recovery research](../research/2026-12-06-ratis-recovery-jni.md)) records that file-chunk installation can purge the log before `reinitialize` finishes, which is why the contract prefers the notification path.

## Decision

1. **Stay in notification mode.** The state machine implements `notifyInstallSnapshotFromLeader`. Ratis moves no files. The follower fetches the image itself, so every durability and verification step is the application's.
2. **A peer checkpoint transfer service on the Ratis peer endpoint** (feasible: a service built from Ratis's shaded gRPC types answered an unshaded client on the peer port, and the customizer runs once for all endpoint types). The leader streams its currently published base to a follower: a manifest first, then the files named by it in chunks. The service is added through the Ratis gRPC services customizer, so it shares the Raft peer port and the same trust boundary as Raft traffic. If the customizer cannot host it, the fallback is a second internal port with the same rules, decided in M1-02e3. The leader pins the image for the duration of the stream with the existing publisher pin, so a newer publication cannot delete it.
3. **One install attempt per group, bound to its context.** An attempt records the division instance, the leader and term from the notification, the offered position S and a monotonic attempt number. Every step re-checks that the attempt is still current. A notification during an attempt that has not published attaches to it. A notification after publication returns the published S again, which is truthful because S is then this follower's own base.
4. **Receive, verify, adopt, publish, then answer Ratis.** Completing the future moves the follower's flushed and committed indexes to S before the state machine reloads (observed), so the answer is the point of no return. A failed future is retried at once, about 400 times per second (observed), so a failing attempt retries internally with a bounded backoff and never fails the future promptly.
   1. Receive into a staging directory that is neither the live store nor the published root. Verify the manifest (identity, voter configuration, embedded state binding, format), every file digest, and the offer: `S.index >= F.index - 1` for the first retained entry F, `S` not below this follower's published base or applied prefix, and an equal term when the index is equal. Reject on any conflict.
   2. Fence serving, drain the apply sequence on the updater thread's terms (never wait on the updater from the updater), and repeat the position checks.
   3. Publish the verified stage through the existing `CheckpointPublisher`, so the image reaches the pointer by the same ordered, fenced and recoverable steps as a local checkpoint.
   4. Only then complete the notification future with S. The follower's own log may be purged right after Ratis consumes it, and the base already guards restart.
5. **Reopen from exactly that base.** `reinitialize` builds a new store generation from the published base through the restart path (`CheckpointRestore`), sets the applied position to S and replays the committed suffix. The old generation stays until the new one is verified. The node stays fenced from adoption until the new generation has reached the Ratis commit position and checked its position against Ratis.
6. **Fail stop on ambiguity, layered by scope** (maintainer decision, December 7, 2026). If an attempt is uncertain after publication, the node fences and a fresh instance recovers the division from the published base and the retained log through the verified restart path, as the [specification](../specifications/durable-recovery.md#follower-installation) requires. Uncertain cases include an uncertain or mismatched publication, a failed or unexpected reload, an adoption that was neither answered nor aborted, skipped entries without a published base, a fence or a division close while an answer waits, an answer that Ratis does not consume within a deadline, and an unrecoverable error in the attempt. A timer never reopens the old instance. It only retires it.
   - **M1, one group per process:** the fresh instance is a new process. The node ends the process at once with status 70 (`FailStop.EXIT`, no shutdown hooks, like the SIGKILL of the crash tests) and the orchestrator restarts it. Exit is also the fallback that every later layer keeps.
   - **M2, several groups per process:** retire only the affected division and add a fresh one for the same group in the same process. Ratis 3.2.1 supports this with a group remove that keeps the directory and a group add that recovers it. Its close joins the state machine updater thread without a time limit. That thread does not finish while it cannot advance, for instance while it is paused for a reload or misses log entries, so a remove can block for good. The join is interruptible. The division-level path therefore needs a bounded wait that falls back to exit. This is a prerequisite of multi-group operation (M2-00).
   - Before publication nothing is ambiguous. An attempt that has published nothing ends when the term moves. Ratis 3.2.1 hands no further notification to the state machine while an attempt runs, so otherwise a dead or deposed leader would hold the attempt for good.
7. **Purge profile.** While a follower can stall, the node keeps the Ratis default bound. After the install path is verified, the profile may move the bound to the snapshot index, because a follower that needs the purged prefix then installs instead of stalling. That change is the last step (M1-02e7) and is gated on the crash matrix.

## Alternatives considered

| Alternative | Why not |
| --- | --- |
| Ratis file-chunk installation | The final chunk can trigger a purge before `reinitialize` finishes, so publication cannot be ordered ahead of it, and the files land in Ratis's snapshot directory instead of our publisher root. |
| Never purge below the slowest peer | Already the default bound. A follower that stays down pins the leader's log without limit. |
| Replay the missing prefix from another source | No other source holds a purged prefix. The checkpoint is the only compact form. |
| Reuse a live store that is ahead of the checkpoint | Needs a validated skipped prefix and reconciliation after an uncertain batch. The restart design rebuilds from the immutable base to keep one recovery path. |
| Add the transfer to the client `PointService` | Mixes the client trust boundary with peer traffic. |
| Stay fenced in a running process after an ambiguous install | Leaves the voter missing until an operator acts, so a three-voter group tolerates no further failure meanwhile. The specification asks for recovery in a fresh instance. Kept only for tests that run several voters in one JVM. |
| Retire only the division in M1 | Same recovery as an exit while a process holds one group, with more code and a remove that can block. Deferred to M2, where it keeps the other groups of the process serving. |

## Failure histories that decide acceptance

| History | Required observation |
| --- | --- |
| Leader serves a base, then publishes and purges further during the stream | The stream finishes the pinned image, or fails and restarts the attempt. The follower never mixes files of two images. |
| A chunk, a file or the manifest is corrupted or truncated, or names another group, incarnation or voter set | The attempt fails before adoption. Nothing is published, the live store is untouched. |
| Offer below the follower's published base, or equal index with another term | Rejected. The follower is not rolled back. |
| Kill at each publisher cut during adoption, before and after the callback, during reload and during the purge it allows | Restart recovers from the newest verified base and the retained log, or stays fenced. Data, outcomes, watermark and retry counter equal a healthy voter once caught up. |
| Term or leader change between publication and reload | A stale attempt cannot move the division backward. A new leader whose first entry is not below the one that started the install consumes the answer with its notification and the follower reloads the base. Otherwise no notification consumes it (a leader that still holds the follower's next entry sends appends; one with a lower first entry fails a Ratis precondition) and the node fails stop and restarts from the base. |
| Two notifications, or a notification during a local checkpoint | One attempt and one publisher owner at a time. Local publication and install publication never interleave. |
| Leader dies mid-transfer | The attempt ends on the term change. The next leader's notification starts a new one. |
| Image larger than the configured limit or the free space | Rejected before it is written. |

## Open decisions for the maintainer

- **Peer authentication.** The Raft peer port has no transport authentication in the current profile. A peer that can reach it could request a checkpoint (read of all data) or serve a forged one. The follower verifies identity, digests and position, which stops a mismatched image but not an authentic old one that passes the position check. Deployment (M3) is the place for mutual TLS. Until then the service is enabled only in tests and on trusted networks. Decide whether M1 may ship it enabled by default.
- **Bandwidth and space limits.** Whether a transfer is rate-limited, how much free space an attempt reserves, and the maximum image size (the publisher limit today is 8 GiB).
- **Availability trade of fail stop.** Decided December 7, 2026: layered fail stop (decision 6). Exit in M1. Division-level retirement with exit as its fallback before multi-group operation in M2.

## Planned pieces

| ID | Piece |
| --- | --- |
| M1-02e3 | Done. Observed the notification live and the hosting feasibility. |
| M1-02e4 | Done. The transfer service and client: protocol messages, pinned stream, staged receive and verification. No Ratis integration. |
| M1-02e5 | Done. The install attempt in the state machine and the reload from the published base, happy path with a lagging follower catching up after a purge. `reinitialize` is driven by the updater once the state machine lifecycle is PAUSED ([note](../research/2026-12-06-follower-install-notification.md#answer-to-the-open-question-m1-02e5-december-7-2026)). Implementation deviations: fail stop is a fenced node and a closed division, not a process exit, until the availability question is decided; after the reload the node serves once its applied position reaches the installed base, and reads keep their per-operation consensus fence; the old generation stays on disk. |
| M1-02e6 | Done. The install fault matrix: corrupt images, stale offers, leader and term changes, kills at every cut with the child-process harness, and the M1 layer of the fail stop (process exit). Wrong-identity images are covered by the M1-02e4 client tests only. |
| M1-02e7 | The production purge profile with install, a bounded log under a down follower, and the document updates that close M1-02e. |
