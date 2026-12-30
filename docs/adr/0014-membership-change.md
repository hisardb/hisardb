# ADR 0014 | Replacing a voter: a group ends and a successor goes on

**Status:** accepted by the maintainer on December 25, 2026 (M2B-01). It changes [ADR 0012](0012-placement-and-ownership.md) decision 3. Research, model and measurements: [note](../research/2026-12-25-membership-change.md). An independent review went over it in three rounds, the last one over this text; its corrections are included.

## What it gives

- A voter whose disk is lost for good is replaced, on the same node or on another one. The range then survives another failure.
- A voter moves from a healthy node to another one. A new node gets voters this way.
- A range always has three named voters. A change stops its reads and writes for a short time, about as long as the loss of a leader does.

**Not covered:** a range that lost two disks. Its last voter may lack acknowledged writes. There is no command that forces it back into service (maintainer decision). Getting the data out of the last copy, without letting it into a cluster again, belongs to the design of backups in M3. Also not covered: more or fewer than three voters, and splitting ranges.

## The choice

| | A. The joint change of Ratis | B. A successor group (chosen) |
| --- | --- | --- |
| How | The voters of a running group change | The group ends with a last entry, and a new Raft group with other voters goes on from that state |
| Safety | Ratis 3.2.1 can have two leaders that both acknowledge writes. We saw it. A small repair closed that order in our test | Each Raft group keeps three voters for life, so what M1 shows for a running group still holds. How a group begins and ends is new and needs its own proof |
| Changes to Ratis | At least five, in how it elects leaders and stores its configuration, and different IDs for the voters of one server | None beyond the patches that we already carry |
| Changes to HisarDB | Every check that compares with the fixed voters | One command, the step to the successor, the identity of a voter in about ten places, a new first start, and finding the current group |
| During a change | Old and new voters overlap, and no pause is planned | A pause, 2 s at least; two voters until the third one has begun |
| Scans under way | Go on | Start again |

**B is chosen.** Consistency comes before availability in this project. A puts new code into the part of Ratis whose errors lose data, and we would have to carry it alone until Ratis takes it.

## Rules that must never break

1. Once a group has ended, no entry after its end is acknowledged. A late answer to an earlier entry is right.
2. A Raft group has three voters, named once and never changed.
3. A voter takes part in a group only with the complete state that the group began with.
4. A voter that lost its disk, or its directory of a group, never takes part in that group again.

## Decisions

### 1. A range has a line of Raft groups

The range keeps its ID from the map for ever, and clients and commands use only that one. Its first Raft group has the same ID and the number 1. Each later one gets a random ID and the next number.

The map stays as it was at the founding, with its digest and epoch. Its voters are the **first** voters of a range. This is the change of ADR 0012 decision 3: voters and preferred leaders can change during the life of a cluster, but boundaries and range IDs cannot.

### 2. The last entry

`Succeed` is a command in the log of the old group. It names the range, the group that it ends, the new group's ID and number, its three voters and the preferred leader. It takes effect when it is applied, at index S, if all of this holds, and otherwise it changes nothing and says why:

- the group that it ends is this one, and the new number is the next one;
- the three voters are on different nodes;
- exactly two of them are voters of this group, with the same voter IDs.

So a command that was meant for an earlier group cannot replace a second voter by accident. From S on:

- Every later entry, a Get or a marker included, has no effect and is answered with "the group has ended".
- **The store stays at S.** Today every entry moves the position of the store, also those that Ratis writes itself. In a group that has ended only the position in memory moves. Otherwise an image could claim entries of the old group as entries of the new one.
- Only one successor can exist. This never changes again, so any voter that knows it may tell others, and an old answer about it is still right.

### 3. The identity of a voter

A voter draws 128 random bits when its directory for the range is prepared, before anyone names it. `Succeed` names each voter by node **and** by this ID. The ID is stored in the directory of the group and nowhere else, and a voter that stays copies it into the directory of the next group. A node whose voter has another ID cannot join.

In Raft the voter keeps the ID of its node. That is safe, because votes and logs belong to one Raft group.

A copy of a volume that is put back later breaks rule 4, and nothing here detects it. The documentation must say so.

### 4. Founding a range

Today a node with an empty disk can be started as new under its old name, vote again and lose an acknowledged write. Nothing but the operator prevents it. The founding becomes a step of its own:

1. **It is asked for.** A node creates first voters only when the operator asks for the founding. This is a single action and not a setting that stays on, or a restart with new volumes would found the range a second time. Without it, an empty volume never starts a voter.
2. **Every voter is created first, and none starts.** Each draws its ID and learns the IDs of the other two.
3. **The three IDs are fixed.** Each voter stores them durably, once, and never accepts others.
4. **A voter starts** when both others have confirmed that they stored the same three IDs. A confirmation carries the ID of its sender and all three IDs. A voter that has both may pass them on.

Two different sets of voters could start only if all three disks were replaced in between, because a voter that keeps its disk confirms one set only. A voter that lost its disk has a new ID, so the others refuse it, also in the middle of the founding. All three nodes must be up, as today.

**A founding that does not finish.** A voter that waits does not show that none has started: two may already serve while the third one lost its disk. The three may be created again only if none of those that still exist has started, and a voter that has started refuses it. If two have started, the third is replaced like any other.

A node that ever had a voter of a range remembers the range's newest group that it knows of, also after the voter's data is deleted, and refuses to found that range. The founding asks every node of the map that answers, and stops if one of them knows a group of the range.

### 5. The successor begins with the state at S

| Voter | What it does |
| --- | --- |
| Stays | Applies `Succeed`, publishes its base at exactly S under the identity of the new group (tables as hard links, no second copy), with an empty log, no vote and the term of S. Ends the old division and starts the new one |
| New | Has prepared its directory before. Fetches the state, then starts |
| Stays, but missed the end | Asks the other nodes, learns the successor and fetches the state like a new voter |
| Is not named | Its old division goes on, so that a voter that missed the end can still learn it there. It gives its state to voters of its own group that need it |

**Where the state comes from.** Every voter gives the state of the group that it is in, to voters of that group only, also if the next group does not name it. A voter that joins takes the newest group that names it and is offered. If that is an earlier one, it goes on from there: after two changes in a row and one failure, the only voter that has the state may be one that the newest group does not name. (Changed on December 26, 2026, see [below](#implementation-notes).)

**A voter begins a group at most once.** Next to the directories of its groups, a range has one durable record: the highest number that this voter ever began. The order is: the directory appears with one rename, the record is raised, the division starts. The record never goes down. A group with a number at or below it is never created again.

- Each step is durable, the parent directory included, before the next one begins.
- A directory above the record is used as it is. It is never thrown away and fetched again, because the record itself might be what was lost.
- If a directory exists and the record is missing or cannot be read, the voter refuses to start. The founding writes the record with the number 1.
- Whoever deletes the data of a voter leaves the record and the remembered newest group.

The successor serves as soon as two of its voters have begun. Nobody can begin before `Succeed` is committed and applied, so from then on the old group acknowledges nothing.

### 6. The new voter copies first

The new voter copies an image from a voter **that stays**, before `Succeed` is proposed. After S it fetches from the same voter again and takes only the tables that are new, recognized by their digests. Tables of different voters differ, so another source would mean a full copy. The leader proposes `Succeed` only when the new voter has the copy and both staying voters are caught up.

Until the new voter has begun, the range has two voters. For a lost disk that is so already. For a move between healthy nodes it lasts as long as the last tables need. The fetch has to learn this: today it takes every file again, and only for voters of its own group.

### 7. An operator starts it, and it can be repeated

The command names the range, its current group, the voter to replace and the new node.

| Interrupted | Then |
| --- | --- |
| Before `Succeed` is committed | The old group goes on as before. The same command continues with the prepared voter |
| After it is committed | With one more failure at most, nobody is needed. Every voter that stays goes on to the successor, also after a restart |
| The answer is lost | The command first asks for the current group. If the change has happened, it says so |

HisarDB does not replace a voter by itself. It cannot tell a node that is away for an hour from one that will not come back, and each replacement copies all data of the range. Changes of several ranges run one after another on a node.

### 8. What is left of the old group

Until the successor has committed an entry of its own, nothing of the old group is deleted, also not by an operator: one voter may hold the only copy of the state at S. After that:

- a voter that goes on deletes its old directories;
- a voter that is not named ends and keeps its data until an operator deletes it. It counts for the space of the node, but not for its limit of voters.

A voter that was away through several changes asks for the newest group and fetches a base, or ends if that group does not name it.

### 9. Finding the current group

The nodes tell each other for each range the number, the ID and the voters of its newest group. The higher number wins. A node that has no such answer uses the map. This is only a hint: a wrong one costs a retry, because a group that has ended answers nothing, and a node without a voter refuses. Clients keep using the range ID and get the current nodes with the same refusal as today.

**Snapshots over several groups** ([ADR 0013](0013-cross-group-snapshot.md)). A round sends its second marker to the Raft group and the term that it pinned, never to a range, which could reach the successor. If the marker comes after S, the round fails and is tried again. If it comes before S, the hold ended before the successor could answer.

## Implementation notes

- **M2B-02** (decisions 3 and 4): the [founding](../features/point-reference.md#founding-the-ranges). A node only asks the others and writes only its own state, so a confirmation is an answer that names what the sender holds durably. A voter that has begun with the same three IDs stands for both confirmations. That is how they are passed on. The voter ID applies to clusters with a keyspace map; only tests have others. Asking the nodes that are not first voters came with M2B-05.
- **M2B-03a** (decisions 1 and 2): the [end of a group](../features/point-reference.md#the-end-of-a-group). Commands carry the ID of the range, so their form does not depend on the group. Two rules came with the code: the successor's ID is neither the one of its group nor the one of the range, and the preferred leader is one of its voters. The store writes the step in the same batch as the state at S, so an image at S says that the group has ended.
- **M2B-03b** (decision 5): the [directory of the next group](../features/point-reference.md#the-directory-of-the-next-group). `Succeed` also names the address of each voter's node. All voters of a group must have the same ones, so they are decided once and do not depend on what each node was told. The directory keeps the whole step, because the map says nothing about a later group.
- **M2B-03c** (decisions 5 and 8): the [host moves each voter](../features/point-reference.md#going-on-in-the-next-group). Before a voter leaves the old group it waits, at most 30 s, until the others that go on know the end. The decision did not name this case: with a dead third voter, a follower that had not heard that the entry is committed would be left alone in the old group.
- **M2B-03d** (decisions 3, 5 and 8): [voters that join a later group](../features/point-reference.md#joining-a-later-group). A voter asks the other nodes every 500 ms for the newest group of its range while it knows no leader, is prepared, is founded or cannot start. This is a part of decision 9 that came early, because a voter cannot find its next group without it.
- **M2B-04a** (decision 6): the [copy in advance](../features/point-reference.md#copying-the-state-in-advance). The copy is a published base that nothing ever starts from. It has its own turn and its own deadline, so that a copy of hours keeps neither an install nor a compaction off.
- **M2B-04b** (decision 7): the [command](../features/point-reference.md#replacing-a-voter) runs on the node that gets the new voter, because that node prepares, copies and knows when the voter serves. It keeps no record of its own: each run finds out again how far the change is. The leader also asks each address which voter is behind it. The decision did not name this check; without it, an address that belongs to another node by now would end the group and never begin the next one.
- **M2B-04c** (decision 7): the step passes the [limits of a full disk](../features/point-reference.md#a-full-disk) and of the replay debt. In return each voter that stays must have the room to start again.
- **M2B-04d** (decision 8): the [deletion](../features/point-reference.md#deleting-a-voter). A voter says up to which group it has seen a commit of its own, so the operator's node does not have to guess whether an ended voter has the last copy. What stays is the step to the newest group that the node knows of, next to the voters' directories. The record goes with the voter: the next voter there has another ID, so no group that this one was in names it.
- **M2B-05** (decision 9): [finding a range](../features/point-reference.md#finding-a-range). The nodes exchange whole steps, because a step names the voters and their addresses, and a node outside the map is known in no other way.
- **Change to decision 5, approved by the maintainer on December 26, 2026** (M2B-03d): a voter gives the state only to voters of its own group, also if the next group does not name it. A voter that joins takes it from the newest group that offers it and names this voter, and goes through an earlier group if it has to. The text of December 25 said that every voter that applied `Succeed` gives the state for the next group. An [enumeration](../research/2026-12-26-successor-state-sources.md) of one and two steps found no case in which that rule could go on and the new one could not. With one failure and two steps in a row the new one goes on in cases where the old one does not. Three steps in a row were not enumerated.

## Consequences

- Each change stops one range. The slow steps took 1.8 to 2.2 s with a small store in memory. On Linux under load the pause was 2.2 to 4.8 s with 512 MiB and 2 GiB, after a voter that stays no longer read its base before it served ([measurement](../research/2026-12-26-replacement-pause.md), M2B-06). A node with 12 voters that is lost needs 12 changes, each for its own range.
- Scans of the range start again.
- While a voter with a lost disk is replaced, the range cannot survive another failure until the copy is done, as today.
- The Raft group and the range are no longer the same thing in the code. The [note](../research/2026-12-25-membership-change.md#what-changes-in-hisardb) lists the places. No version has been released, so there is no migration.
- A cluster is founded with an explicit step.
- `setConfiguration` of Ratis is never called, so its [defects](../research/2026-12-25-ratis-joint-step-new-leader-jira-draft.md) stay without effect.

## How we check it

1. The models of the [line of groups](../../scripts/research/SuccessionModel.java) and of the [founding](../../scripts/research/succession_founding_model.py) stay in the repository and follow every change of a rule. Each rule taken out must be found. They check the design and not the code.
2. A kill and a power loss after every durable step of decisions 4 and 5, for each kind of voter.
3. The long randomized test of M2-03 and the histories of M2-02d, with replacements among their faults. A write that is repeated across a change is applied once.
4. A replaced disk, a deleted directory, a removed voter that returns after several changes, and two operators who ask for different replacements at once.
5. The pause and the time with two voters, on Linux, with a large store and under load.
6. An independent review of the code.

## Tasks

| Task | Content |
| --- | --- |
| M2B-02 | The founding, the voter ID and the record of the highest number begun |
| M2B-03 | `Succeed`, the store that stays at S, the step to the successor and the start of a new voter |
| M2B-04 | The command, the copy in advance and fetching only new tables |
| M2B-05 | Finding the current group: routing, clients and scans over several groups |
| M2B-06 | Kills, power losses, long randomized histories and the measurements |
| M2B-EXIT | The outcome of the milestone against the [roadmap](../ROADMAP.md) |

## Decided by the maintainer (December 25, 2026)

1. A successor group (B), with a pause for each change.
2. An operator starts every replacement.
3. A cluster is founded with an explicit step. An empty volume never starts a voter by itself.
4. There is no command that forces a range that lost two disks.

## Amendment: a founding that is thrown away (M3-07)

**Status:** accepted by the maintainer on December 30, 2026, together with [ADR 0015](0015-nodes-on-separate-hosts.md) decision 6. Not implemented yet (M3-08).

Decision 4 creates the three voters of a range again only if none of them has started, and decision 5 never lowers the record of the highest group that a voter began. Both protect data. In the founding of a whole cluster no client is served before every node has recorded that all ranges are founded. Until then there is nothing to protect, and a range whose founding met a lost disk could block the cluster for good.

- **Until its node is *finished*,** a founding with a higher number may end and delete voters that have begun, with their record. From *finished* on, decisions 4 and 5 apply as they are.
- **The start term.** Decision 3 calls it safe to use the ID of the node in Raft because votes and logs belong to one Raft group. The voters of a new founding use the group ID again. So each founding starts its groups in a term above any that an earlier one can have reached. Voters then ignore a late message of a deleted leader. How the term is chosen is decided in M3-08.
- `RangeDirectory.requireNotBegun` stays for everything else that deletes.
