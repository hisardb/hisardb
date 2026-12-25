# ADR 0014 | Replacing a voter: a new identity, one joint change, and the group's log as the authority

**Status:** proposed on December 25, 2026 (M2B-01). It needs the maintainer's approval, because it changes what [ADR 0012](0012-placement-and-ownership.md) decision 3 fixes. Research and prototype: [note](../research/2026-12-25-membership-change.md).

## What it gives

- A voter whose disk is lost for good is replaced, on the same node or on another one. The group then survives another failure.
- A voter moves from a healthy node to another one. A new node gets voters this way.
- A group always has three voters. Reads and writes go on during the change, as with one voter away.

**Not covered:** a group that lost two disks. Its last voter may lack acknowledged writes, so it cannot be repaired without a possible loss. There is no command that forces it. Also not covered: more or fewer than three voters, and splitting or moving a range between groups.

## Rules that must never break

1. No acknowledged write is lost, and a group never has two majorities that do not know of each other.
2. An ID stands for one voter with one disk. A voter that lost its disk has forgotten its votes and what it acknowledged, so **its ID never comes back**.
3. A voter counts for a majority only after it has caught up.
4. Every voter can start again after a kill or a power loss at any step, and is then a member, a new one that waits, or a removed one. None of these stops the other voters of its process.

## Decisions

### 1. A new voter has an ID of its own

The first three voters of a group keep the ID of their node. A new voter gets `node~place~random`: the node, the place (0 to 2) that it takes over from the old one, and 128 random bits that it draws when it creates its directory. An empty disk therefore always gives a new voter, and no register of used numbers is needed. The place keeps the preferred leader: if the old voter was preferred, the new one is.

### 2. The log of a group decides who its voters are

The keyspace map keeps the ranges, the groups and the first voters. The voters leave its digest, so a change of voters does not change the map, its epoch or the identity in the commands. The current voters are those of the last configuration in the group's Raft log.

This changes ADR 0012 decision 3, "voters and preferred leaders do not change during the life of a cluster". Boundaries and group IDs stay fixed.

| Alternative | Why not |
| --- | --- |
| A new epoch of the whole map for every change | All groups of a cluster would have to move to it together, with old and new epochs under way at once. Raft messages would need the epoch, for which Ratis has no place. The map and the Raft configuration could contradict each other |
| A separate group that holds the placement | Two authorities for the same fact, and one more group that everything depends on. It becomes worth it with moving ranges |

### 3. One replacement is one joint change

The leader replaces one voter with `setConfiguration` of Ratis in the mode `COMPARE_AND_SET`. It lets the new one catch up first, writes the joint entry, and then the new voters. A leader that is to be replaced hands over first, so a leader never removes itself.

| Alternative | Why not |
| --- | --- |
| Add the fourth, then remove the old one | Two changes with four voters between them. With one disk lost, three of the four must be up, so a single further failure stops the group in between. Two steps can also stop halfway |
| Change one server at a time without a joint step | Ratis does not offer it, and it has a known defect |

During the joint step both the old and the new voters need a majority. With one old voter dead, both other old voters must be up, which is so today as well.

### 4. The new voter starts with the old configuration

A node prepares the voter when the leader asks for it: an empty store, the group, its new ID and the **current** voters without itself. With this file Ratis answers no vote request until the leader has brought it up to date. It gets its data as a follower that lags far behind does today ([ADR 0003](0003-follower-checkpoint-install.md)): an image, then the log.

### 5. An operator starts the change, and Raft finishes it

The command names the group, the voter to replace and the new node. It can be repeated without harm:

- Before the joint entry is committed, nothing has happened. The same command starts again and uses the voter that was already prepared.
- After that, every leader finishes the change by itself. The command only reports the result.
- A prepared voter that no group took is deleted only after the leader has confirmed that it is not in the configuration and that no change is under way.

HisarDB does not replace a voter by itself. It cannot tell a node that is away for an hour from one that will not come back, and every replacement copies all data of the group. A controller for Kubernetes can give the same command in M3.

### 6. A removed voter retires and keeps its data

A voter that applies a configuration without itself marks itself as removed, durably, and closes. Its process and its other groups go on. A voter that was away does not hear of it. When it comes back and gets no answer from the group, it asks the current voters, and retires if a leader confirms the removal. An operator deletes the data. Until then it counts for the space of the node and not for its limit of voters.

### 7. Checks compare with the chain of configurations

Where M1 compares with the fixed voters, a voter now accepts exactly these entries after a configuration `C`: `C` again, as every new leader writes it; the joint step from `C` to voters with one replaced; and after a joint step its end. The chain begins with the configuration in the base. Everything else is refused as today. The [note](../research/2026-12-25-membership-change.md#what-stops-hisardb-today) lists each place.

The configuration that an install notification brings may never be committed. It is used as today: it says who may be asked, and never proves that something was committed.

### 8. Where a group is now is a hint

The leader of a group tells all nodes its voters, their addresses and the index of that configuration, after each change and at intervals. A node keeps the newest. A wrong entry costs a retry and never gives a wrong result, because the group that answers checks the range and proves its leadership as before. Clients get the current nodes with the same refusal as today.

## Consequences

- The formats of the map, the genesis and the checkpoint manifest change. No version has been released, so there is no migration.
- While a voter is replaced after a lost disk, the group still cannot survive another failure until the new one has caught up. That takes as long as copying the store.
- A node with 12 voters that is lost needs 12 changes. They run a few at a time, under the limits that installs already have.
- Every upgrade of Ratis has to run the membership tests again.

## How we check it

1. A model of the chain of configurations with stale voters, lost entries and configurations from notifications: never two majorities that do not share a voter.
2. A kill and a power loss after every durable step, for the leader, the new voter, the removed one and a voter that stays. After each, the group has the old or the new voters, and every process starts.
3. The leader changes after the new voter got its image and before the joint entry is committed (the order of RATIS-2084).
4. The long randomized test of M2-03 and the histories of M2-02d, with replacements among their faults.
5. A lost disk under an old ID, a removed voter that returns after many changes, and a prepared voter that nobody took: none of them ever counts.
6. A new node takes voters over from the others under load. The p99 of Put and Get is reported.
7. The patched classes of Ratis are read again for the joint step, and an independent review covers the design and the code.

## Tasks after the approval

| Task | Content |
| --- | --- |
| M2B-02 | The chain of configurations: the model, the formats and the checks of a restart |
| M2B-03 | One replacement in one group: the prepared voter, the joint change, the removed voter |
| M2B-04 | The command, and changes that were interrupted |
| M2B-05 | Finding a group that has moved: routing, clients and scans over several groups |
| M2B-06 | Kills, power losses and long randomized histories with replacements |
| M2B-EXIT | The outcome of the milestone against the [roadmap](../ROADMAP.md) |

## Questions for the maintainer

1. May the voters leave the digest of the map, so that a group's own log decides who they are (decision 2)?
2. Does an operator start every replacement, and nothing by itself (decision 5)?
3. Is it right that there is no command for a group that lost two disks, not even one that states the possible loss?
