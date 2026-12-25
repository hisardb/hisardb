# Replacing a voter of a group (M2B-01)

**Date:** December 25, 2026. **Status:** research for [ADR 0014](../adr/0014-membership-change.md), which is proposed.

**Question.** A voter whose disk is lost for good cannot be replaced today. Can the membership change of Ratis 3.2.1 do it, and if not, what else can?

**Answer.** Not as it is. When the leader changes in the middle of a change, two leaders can acknowledge different writes. We saw it happen. Repairing this means patching how Ratis elects leaders, in at least five places, and one Ratis server cannot give its groups different voter IDs. The alternative is older than Raft: a group ends with a last entry that names its successor, and a new Raft group with other voters goes on from that state. Each Raft group then keeps its three voters for life, which is what everything since M1 relies on. The price is a pause of about two seconds for each change, measured on a small store.

## The membership change of Ratis

Ratis writes a joint entry with the old and the new voters, and then one with the new voters alone. A first prototype ([MembershipProbe](../../scripts/research/MembershipProbe.java)) changed one voter in 50 rounds, 23 of them with the leader stopped inside the change, and found nothing. It closed the replaced voter before the change, so it could not find what needs that voter alive, and it compared counts and not the entries. An independent review found the following, with a probe of its own ([JointProbe](../../scripts/research/joint/JointProbe.java)). Ratis 3.2.1 with our patches; a, b and c1 are the voters, and c2 replaces c1.

| Finding | Shown by |
| --- | --- |
| **Two leaders.** A new leader in the joint step writes its start entry with the new voters only (`LeaderStateImpl.StartupLogEntry`). It then commits without the old ones, while b and c1 still elect a leader under the old configuration | Mode A: both sides acknowledged five writes at the same time, and the state machines stayed different afterwards. Repeated twice, twice the same. The main branch of Ratis has the same code ([report draft](2026-12-25-ratis-joint-step-new-leader-jira-draft.md)) |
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

macOS, a disk in memory, 60,000 rows of 1,000 B, one group. More than half is the end of the division, and about 0.7 s the election.

```
java -cp "CLASSES:$(cat cp.txt)" io.github.hisardb.point.SuccessionPauseProbe DIR 60000 1000 6 \
  hisardb.point.storage.reserve-bytes=1100000000 hisardb.point.storage.headroom-bytes=67108864 \
  hisardb.point.replay-debt.max-bytes=201326592
```

**Not shown:** the last entry and the new group themselves, which do not exist yet; real disks, large stores, and many groups that change one after another.

## Defects of Ratis that were already known

Read in its issue tracker on December 25, 2026. They matter only if we use `setConfiguration`: [RATIS-2084](https://issues.apache.org/jira/browse/RATIS-2084) (the leader changes after the new voter got its snapshot), [RATIS-2661](https://issues.apache.org/jira/browse/RATIS-2661) (a group without a stored configuration stays in `STARTING`), [RATIS-2082](https://issues.apache.org/jira/browse/RATIS-2082) (a changed address does not count as a change). [RATIS-2060](https://issues.apache.org/jira/browse/RATIS-2060), [RATIS-2283](https://issues.apache.org/jira/browse/RATIS-2283) and [RATIS-2274](https://issues.apache.org/jira/browse/RATIS-2274) are fixed in 3.2.1.
