# Replacing a voter of a group (M2B-01)

**Date:** December 25, 2026. **Status:** research for [ADR 0014](../adr/0014-membership-change.md), which is proposed.

**Question.** A voter whose disk is lost for good cannot be replaced today. Can the membership change of Ratis 3.2.1 do it, and if not, what else can?

**Answer.** Not as it is. When the leader changes in the middle of a change, two leaders can acknowledge different writes. We saw it happen. Repairing this means patching how Ratis elects leaders, in at least five places, and one Ratis server cannot give its groups different voter IDs. The alternative is older than Raft: a group ends with a last entry that names its successor, and a new Raft group with other voters goes on from that state. Each Raft group then keeps its three voters for life, which is what everything since M1 relies on. The price is a pause for each change: about two seconds for the slow steps with a small store, and more with a real disk and load.

## The membership change of Ratis

Ratis writes a joint entry with the old and the new voters, and then one with the new voters alone. A first prototype ([MembershipProbe](../../scripts/research/MembershipProbe.java)) changed one voter in 50 rounds, 23 of them with the leader stopped inside the change, and found nothing. It closed the replaced voter before the change, so it could not find what needs that voter alive, and it compared counts and not the entries. An independent review found the following, with a probe of its own ([JointProbe](../../scripts/research/joint/JointProbe.java)). Ratis 3.2.1 with our patches; a, b and c1 are the voters, and c2 replaces c1.

| Finding | Shown by |
| --- | --- |
| **Two leaders.** A new leader in the joint step writes its start entry with the new voters only (`LeaderStateImpl.StartupLogEntry`). It then commits without the old ones, while b and c1 still elect a leader under the old configuration | Mode A: both sides acknowledged five writes at the same time, and the state machines stayed different afterwards. It depends on the timing: with unchanged Ratis 3.2.1 it came in 3 of 4 rounds; in the fourth the first leader was not elected again. The main branch of Ratis has the same code ([report draft](2026-12-25-ratis-joint-step-new-leader-jira-draft.md)) |
| **No leader.** If the leader is lost in the joint step, c1 closes itself when it stands for election. After a restart neither c1 nor c2 votes | Modes B, BR1 and BR2: no leader within 12 s in 5 of 8, 3 of 3 and 2 of 2 rounds |
| **An empty voter counts.** If the thread that feeds c2 ends with an error, nothing starts it again, and the change succeeds although c2 has nothing | Mode D, with the error forced |
| **A forgotten joint entry.** A follower that receives an earlier part of its log again forgets a joint entry that is still in its log | Mode C. That two leaders follow from it is reasoning, not a test |
| **One ID for a server.** Every division of a Ratis server has the ID of the server. A voter that lost its disk needs a new ID, but the other groups of its node must keep theirs | From the source |

The first finding needs the replaced voter to be alive: a move from a healthy node, or a node that was wrongly believed lost. An operator cannot rule out the second.

## Ending a group and going on in a new one

A stop command ends a replicated state machine and names the configuration of the next one. Lamport, Malkhi and Zhou describe it in [Reconfiguring a State Machine](https://www.microsoft.com/en-us/research/publication/reconfiguring-a-state-machine/) and [Stoppable Paxos](https://lamport.azurewebsites.net/pubs/stoppable.pdf); [SMART](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/eurosys2006.pdf) gives each configuration replicas of its own and runs several groups on shared machines. We found these through search summaries and the abstracts, not by a full reading.

It fits what HisarDB has:

- Reads are entries of the log, so a last entry ends reads as well as writes. No lease could outlive it.
- A voter can already begin from a base and an empty log (M1-09), and a node can already end one division and start another while the others serve (M2-00).
- The retry records are part of the store, so a repeated write is recognized in the next group.
- A checkpoint that follows another one reads only the new tables again (ADR 0009).

**How long is the pause?** [SuccessionPauseProbe](../../scripts/research/SuccessionPauseProbe.java) runs the slow steps with today's code: 1,000 writes after an earlier checkpoint, two voters publish another one, end, recover from it and elect a leader. The third voter is cut off.

| Step | Time from the beginning, six rounds |
| --- | --- |
| Both checkpoints published | 23–235 ms |
| Both voters run again | 1,203–1,467 ms |
| First write acknowledged | 1,752–2,233 ms |

macOS, a disk in memory, 60,000 rows of 1,000 B, one group. More than half is the end of the division and its recovery, and about 0.7 s the election. **This is a lower bound:** the probe recovers the same group, without a new identity, a fetch, a third voter or load.

```
java -cp "CLASSES:$(cat cp.txt)" io.github.hisardb.point.SuccessionPauseProbe DIR 60000 1000 6 \
  hisardb.point.storage.reserve-bytes=1100000000 hisardb.point.storage.headroom-bytes=67108864 \
  hisardb.point.replay-debt.max-bytes=201326592
```

**Does Ratis accept such a group?** The review started a new group with unchanged Ratis 3.2.1, empty logs and a base at term 5, index 100. Two of three voters elected a leader and acknowledged a write after 907 ms. The third began from a later base, caught up and was elected when the leader closed. One run.

**Not shown:** the last entry and the step itself, which do not exist yet; real disks, large stores, and many groups that change one after another.

## Model

[`SuccessionModel`](../../scripts/research/SuccessionModel.java), written by the review and extended with the record of ADR 0014 decision 5. Raft inside a group is abstract. Disks and single directories get lost, answers get lost, two `Succeed` entries compete, and old groups may go on for ever.

**Each rule taken out is found** (4 nodes, one change, terms up to 3, one lost disk, one lost directory):

| Taken out | First violation at step |
| --- | --- |
| A voter that lost its disk stays out | 6 |
| Complete state at the beginning | 7 |
| Nothing is acknowledged after the end | 10 |
| Three voters, named once | 12 |
| The record of the highest number begun | 13 |
| The state is exactly the one at S | 14 |

**With all rules** no violation came up:

| Run | Size |
| --- | --- |
| All states: 4 nodes, one change, two competing entries, one lost disk, one lost directory, terms up to 2 | 27,713,078 states, complete |
| Random walks: 4 nodes, up to 3 changes, 2 lost disks, 2 lost directories | 453,919 runs |
| Random walks: 5 nodes, the same | 426,790 runs |

Two and more changes are therefore covered by chance only, not completely.

**Can one failure stop the range for good?** If only voters of the new group give the state at S, yes: the first such state is four steps from the beginning. If every voter that applied the end gives it, none of the 804,645 states with one failure was stuck. This search is complete for one change with terms up to 2.

**The founding** (decision 4) has a [model of its own](../../scripts/research/succession_founding_model.py), in which IDs and confirmations arrive arbitrarily late. With up to two lost disks (9,871 states) two different sets of voters never start. With three (180,619 states, run by the review) they do only after all three nodes have lost their disks.

**Not in the models:** a power loss inside a step, and a stop between the steps of a voter that fetches its base.

```
javac -d OUT scripts/research/SuccessionModel.java
python3 scripts/research/succession_founding_model.py 2
java -Xmx5g -cp OUT SuccessionModel record notrace groups=2 term=2 losses=1 dirs=1 props=2 limit=60000000
java -cp OUT SuccessionModel record off=MARK notrace groups=2 term=3 losses=1 dirs=1 props=1 limit=14000000
java -cp OUT SuccessionModel record nodes=4 groups=4 term=9 losses=2 dirs=2 props=4 writes=2 random=100 seed=11
java -cp OUT SuccessionModel live fix record notrace groups=2 term=2 losses=1 props=1 limit=3000000
```

## What changes in HisarDB

Found by the review in the code of today:

| Place | What changes |
| --- | --- |
| `Ownership`, `RatisPointHost.add`, `KeyspaceMap.range(UUID)` | The ID of the range and of the Raft group are the same value today, and only the map's voters are accepted |
| `VoterGenesis`, `FirstStart` | The voter ID; a voter is prepared before its group is known; the first term is the one of the base and not 0 |
| `RocksPointStore` | The position stays at S after the end. The identity inside the store must be rewritten for the new group, so hard links alone are not enough |
| `CheckpointPublisher` | A publisher root for each group: at an equal position it keeps the image that it has |
| `WitnessLedger`, `InstallRecord`, `RebuildRecord` | They name no group. The new group starts with fresh ones that hold S alone |
| `RatisLogRecovery.verify` | Accepts a base above an empty log only with an `InstallRecord` for it |
| `CheckpointTransferService` | Serves only voters of its own group, and fetches take every file |
| `HostRpcService`, `SnapshotPeers` | Services and possible leaders are fixed by the map when a node starts |
| `ProcessLimits` | The old and the new voter of a range count once |

No new rule is needed for the outcomes of mutations, which are part of the store and do not name the group; for scan tokens, which are bound to the store and the process; and for peer messages, which name the Raft group.

## Defects of Ratis that were already known

Read in its issue tracker on December 25, 2026. They matter only if we use `setConfiguration`: [RATIS-2084](https://issues.apache.org/jira/browse/RATIS-2084) (the leader changes after the new voter got its snapshot), [RATIS-2661](https://issues.apache.org/jira/browse/RATIS-2661) (a group without a stored configuration stays in `STARTING`), [RATIS-2082](https://issues.apache.org/jira/browse/RATIS-2082) (a changed address does not count as a change). [RATIS-2060](https://issues.apache.org/jira/browse/RATIS-2060), [RATIS-2283](https://issues.apache.org/jira/browse/RATIS-2283) and [RATIS-2274](https://issues.apache.org/jira/browse/RATIS-2274) are fixed in 3.2.1.
