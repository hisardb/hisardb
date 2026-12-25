# Replacing a voter of a group (M2B-01)

**Date:** December 25, 2026. **Status:** research for [ADR 0014](../adr/0014-membership-change.md), which is proposed.

**Question.** A voter whose disk is lost for good cannot be replaced today. What does Ratis 3.2.1 offer for it, what stops HisarDB from using it, and which parts have to be built?

**Answer.** Ratis can replace one voter in one change, with joint consensus, and a new leader finishes a change whose first step was committed. In a prototype a leader was stopped inside the change in 20 rounds; every group ended with the new voters, lost no acknowledged entry and survived the loss of another voter. What is missing is on our side: a new identity for the new voter, checks that accept a committed change instead of one fixed set of voters, and a way to find voters that are no longer where the map says.

## What Ratis 3.2.1 does

From the source of the release, `RaftServerImpl`, `LeaderStateImpl`, `VoteContext` and `LeaderElection`:

| Step | Behavior | Meaning for us |
| --- | --- | --- |
| Request | `setConfiguration` runs only on the leader, and is refused while another change is under way or the last one is not committed. The mode `COMPARE_AND_SET` also names the expected voters | One change at a time in a group. A repeated request cannot undo a later change |
| Catching up | The leader sends the log, or a snapshot notification, to the new voter before any entry names it. Only the leader's memory knows about it | A new voter does not count before it has caught up. If the leader ends here, nothing has happened, and the request has to be repeated |
| Joint step | An entry with the old and the new voters. From then on elections and commits need a majority of both | If this entry is committed, every later leader has it and goes on. If it is not, it may disappear again |
| Last step | Once the joint entry is committed, the leader, or a new one, writes the entry with the new voters alone | Raft finishes the change without anyone's help |
| Votes | A voter refuses candidates that are not in its configuration. A server in the state `STARTING` answers no vote request, and it becomes `RUNNING` with the first append after it caught up | A new voter that starts with a configuration **without itself** cannot vote before it has caught up. With one that names it, it could vote with an empty log |
| Removed voter | A leader that is not in the new voters closes its division. A removed follower may never hear of it. It asks for votes, and the leader may answer that it should shut down | HisarDB must take this as a removal, not as a failure that ends the process or is recovered |

`setConfiguration` refuses to replace a majority at once ([RATIS-1912](https://issues.apache.org/jira/browse/RATIS-1912), [RATIS-1930](https://issues.apache.org/jira/browse/RATIS-1930)). One of three is allowed.

**Known defects of Ratis in this area,** read in its issue tracker on December 25, 2026:

- [RATIS-2084](https://issues.apache.org/jira/browse/RATIS-2084), resolved without a fix version: the leader changes after the new voter got its snapshot and before the joint entry is committed. The new leader starts from the beginning and offers a snapshot that the voter already has, which failed there with an exception. We use notifications and install the image ourselves, so the path is another one, but the order has to be tested.
- [RATIS-2060](https://issues.apache.org/jira/browse/RATIS-2060), fixed in 3.1.0: a removed voter shut down the whole server with all its groups.
- [RATIS-2283](https://issues.apache.org/jira/browse/RATIS-2283), fixed in 3.2.0: a restarted log appender blocked the change for good.
- [RATIS-2274](https://issues.apache.org/jira/browse/RATIS-2274), fixed in 3.2.0: a new voter kept an old configuration.
- [RATIS-2661](https://issues.apache.org/jira/browse/RATIS-2661), fixed in 3.3.1 and so **open for us**: a group without a stored configuration cannot leave `STARTING` after a restart. HisarDB writes this file itself before the first start.
- [RATIS-2082](https://issues.apache.org/jira/browse/RATIS-2082), closed: two peers with the same ID and another address count as equal, so a changed address does not count as a change.

The known defect of the simpler protocol that adds or removes one server at a time ([raft-dev](https://groups.google.com/g/raft-dev/c/t4xj6dJTP6E)) does not concern joint consensus.

## Prototype

[`MembershipProbe`](../../scripts/research/MembershipProbe.java) with Ratis 3.2.1, our patched `ratis-server` and no other HisarDB code. Each round starts three voters under writes, removes one with its directory, starts a fourth server with a new ID and an empty log, and repeats the request until the group has the new voters. The leader is stopped at a random moment within the first 20 ms, because the change takes 11 to 47 ms, and starts again after 0.7 s. Then another old voter is stopped for good.

```
java -cp "CLASSES:$(cat cp.txt)" MembershipProbe DIR 9 SEED
```

| Runs | Leader stopped | Rounds | Changed | Acknowledged entries lost | Writes with one of the new three gone |
| --- | --- | --- | --- | --- | --- |
| Seeds 5, 6, 7 | inside the change | 20 | 20 | 0 | 20 of 20 |
| Seeds 5, 6, 7 | after it | 2 | 2 | 0 | 2 of 2 |
| Seeds 1 to 4, stopped within 150 or 400 ms | inside in 3 rounds, otherwise after it | 28 | 28 | 0 | 28 of 28 |

- In 3 rounds the answer to the request was lost although the group had changed. The next request was then refused, because the old voters were no longer the current ones. A caller has to look at the group before it calls this a failure.
- Most interrupted changes took about 7 s. During that time only one of the old voters ran, and the client waits 2 s for each attempt.
- Each run was ended by its time limit of about 100 s, so the number of rounds differs.

**What it does not show:** installs of an image, kills and power losses (the servers were closed in order), disks, several groups, and anything of HisarDB.

## What stops HisarDB today

The checks of M1 compare with one fixed set of voters. Every one of them has to compare with something else:

| Place | Today | Needed |
| --- | --- | --- |
| `VoterGenesis` | names all voters with their addresses | the voter's own ID, the group, and the voters it began with |
| `RatisLogRecovery`, entries and `raft-meta.conf` | every configuration equals the fixed one | every configuration follows from the one before it, beginning with that of the base |
| `RatisLogRecovery.readHardTerm` | the vote names one of the voters | the vote names a well-formed ID: the voter it names may be gone, and its configuration purged |
| `PeerServer.Member.takes` | refuses an append with other voters | refuses one that does not follow from what this voter has |
| `RatisPointStateMachine.notifyConfigurationChanged` | stops for good on other voters | takes a legal change over, and retires a voter that is not in it |
| `CheckpointManifest.Identity` | a digest of the voters | the group without its voters; the voters at the base as content |
| `CheckpointTransferService`, `BaseRebuild`, `FollowerInstall`, `RatisPointNode.others` | serve and ask the fixed voters | the current voters, and the one that joins |
| `LeaderHandover` | the majority of a fixed number, a target from the map | the current voters; no handover during a change |
| `KeyspaceMap` | its digest covers the voters, and every command carries the digest | see decision 2 of the ADR |
| `HostRpcService`, `SnapshotPeers` | find a group's nodes in the map | find them where they are now |

The classes of Ratis that we patch count majorities too (the leader's own share of M1-53, the heartbeats of M1-48, the flush index of M1-22). They have to be read once more for the joint step.
