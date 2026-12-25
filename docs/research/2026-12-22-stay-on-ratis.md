# Stay on Ratis with the present patches?

**Question.** The maintainer asked at the M1 closing review whether HisarDB should stay on Apache Ratis with the patches that M1 needed ([M1-EXIT](../BACKLOG.md)). **Status:** decided. The maintainer approved option A and the three conditions of the [recommendation](#recommendation) on December 23, 2026. A change of the library would change the baseline ([ADR 0001](../adr/0001-baseline.md)).

## The load today

Six of Ratis 3.2.1's classes are replaced ([README](../../ratis-patch/README.md), [ADR 0005](../adr/0005-ratis-append-acknowledgement-patch.md)). Together the patches add 468 lines, comments and diagnostics included, and remove 29.

| Fault in 3.2.1 | Task | Class | Upstream (issue numbers as of December 24, 2026) |
| --- | --- | --- | --- |
| A follower acknowledges and commits entries it skipped | M1-05 | `RaftServerImpl` | [RATIS-2877](https://issues.apache.org/jira/browse/RATIS-2877), open |
| A heartbeat commits past the durable log while a truncation waits | M1-05 | `RaftServerImpl` | [RATIS-2878](https://issues.apache.org/jira/browse/RATIS-2878), open |
| A restart cannot evict the cache of closed segments | M1-12 | `SegmentedRaftLog` | [RATIS-2879](https://issues.apache.org/jira/browse/RATIS-2879), open |
| Renames and creations in Raft storage are never synced | M1-22 | three storage classes | [RATIS-2890](https://issues.apache.org/jira/browse/RATIS-2890), open |
| Elections run outside the server's lock | M1-23 | `LeaderElection` | [RATIS-2761](https://issues.apache.org/jira/browse/RATIS-2761), fixed for 3.4.0, not released; the rest is [RATIS-2891](https://issues.apache.org/jira/browse/RATIS-2891), open |
| A follower's writes can run in another order than their checks | M1-25 | `RaftServerImpl` | One part is [RATIS-2644](https://issues.apache.org/jira/browse/RATIS-2644), fixed for 3.4.0, not released; the other two windows are [RATIS-2901](https://issues.apache.org/jira/browse/RATIS-2901), open |
| An install drops log writes that wait in the queue | M1-30 | `SegmentedRaftLogWorker` | [RATIS-2902](https://issues.apache.org/jira/browse/RATIS-2902), open |
| A queued write can contradict committed entries | M1-36 | `RaftServerImpl` | [Drafted](2026-12-23-ratis-queued-append-truncates-committed-jira-draft.md); the maintainer decides on it once [RATIS-2901](https://issues.apache.org/jira/browse/RATIS-2901) has an answer |
| An answer during an install names an entry the leader has not, and the voter stays behind | M1-41 | `RaftServerImpl` | [RATIS-2904](https://issues.apache.org/jira/browse/RATIS-2904), open |

One more fault was found after this decision, on December 23, 2026: parallel or failed writes leave `raft-meta.conf` or `raft-meta` unreadable, and the voter refuses every restart (M1-47; `RaftStorageImpl`, `RaftStorageMetadataFileImpl`; [RATIS-2905](https://issues.apache.org/jira/browse/RATIS-2905), open).

A further one was found the same day: a lost answer can leave a group with two healthy voters standing still ([M1-48](../adr/0005-ratis-append-acknowledgement-patch.md#amendment-a-heartbeat-reports-what-the-follower-holds-m1-48-approved-by-the-maintainer-on-december-23-2026)). Its fix is one more change of a class that HisarDB already patches. Upstream: [RATIS-2903](https://issues.apache.org/jira/browse/RATIS-2903), open.

Later faults, as of December 25, 2026: a new leader counts entries that it has not written (M1-53, [RATIS-2908](https://issues.apache.org/jira/browse/RATIS-2908), open); a truncation that stops halfway (M1-43, [RATIS-2909](https://issues.apache.org/jira/browse/RATIS-2909), open); a close that waits for its own cache eviction (M1-57, [RATIS-2719](https://issues.apache.org/jira/browse/RATIS-2719), fixed for 3.4.0, not released, and only for a caller that does not hold the log's lock); two leaders during a joint change of the voters, which HisarDB never uses ([draft](2026-12-25-ratis-joint-step-new-leader-jira-draft.md)). [RATIS-2906](https://issues.apache.org/jira/browse/RATIS-2906), which others reported, does not touch HisarDB: the patch of M1-51 contains its fix.

HisarDB also works around the unsynced log at a start ([RATIS-2889](https://issues.apache.org/jira/browse/RATIS-2889), M1-19 to M1-31) without a patch.

At least four of these nine faults can lose an acknowledged write or a vote in the wrong combination of failures (the skipped entries of M1-05, M1-22, M1-25, M1-36). M1-36 was found by reading, not by a test. More of this kind may remain, most likely around installs and restarts, where M1's last faults came from.

## The options

**A. Stay on 3.2.1 with the patches.** Nothing changes now. The patches cost work at each upgrade and each new fault is ours to find. The tests that would notice a lost patch exist. They run in CI, except the two for M1-22, which run in the disk fault workflow (each push to `main`).

**B. Move to 3.3.1.** It does not remove one patch: RATIS-2877 was reproduced on it ([measured](2026-12-08-ratis-skipped-append.md)), and RATIS-2761 is fixed only for 3.4.0. Tried without a build on its sources, the patches of three classes apply and three need porting by hand: `RaftServerImpl` (6 of 8 hunks fail), `LeaderElection` (1 of 9) and `RaftStorageImpl` (1 of 2). On the main branch `RaftServerImpl` (7 of 8), `LeaderElection` (4 of 9) and `RaftStorageImpl` (1 of 2) fail.

**C. Another Java library.** SOFAJRaft (1.4.1, June 2026; 5 commits in the last six months) and MicroRaft (0.9, November 2026; 20 commits) are the candidates; Ratis had at least 100 commits in that time. Neither was tested for the faults above, so nothing says they are free of them. All of M1's recovery, install, purge and rebuild work sits on Ratis's log format and snapshot protocol and would be done and tested again.

**D. A Raft implementation of our own.** Full control, and the largest risk: M1's faults show how much of the correctness lies in the details. It would replace known, tested patches with new, untested code.

## Recommendation

**Stay on 3.2.1 with the patches (A)**, with these conditions:

1. **Report every fault upstream.** Done for all but M1-36, which waits for an answer to [RATIS-2901](https://issues.apache.org/jira/browse/RATIS-2901) and the joint change, whose [draft](2026-12-25-ratis-joint-step-new-leader-jira-draft.md) is ready. Each accepted fix removes a patch.
2. **Upgrade once, when it pays:** to the first release that contains the fixes for RATIS-2877 and RATIS-2761, with the full CI, disk fault and randomized install suites, not to 3.3.x before that. Such a release removes only a part of the load: every fault above that it does not fix still needs its patch, ported to the new version.
3. **Look at the decision again** if a further fault that can lose an acknowledged write needs a seventh class, if upstream rejects RATIS-2877 or RATIS-2890, or if M2's many groups per process need changes in Ratis's core. Then compare C and a permanent fork with a prototype, not on paper.

**Evidence limits.** The state of the issues, releases and commit counts was read on December 22, 2026. The commit counts say little about quality. The port to 3.3.1 was judged by whether the patches apply, not by a build or a test.
