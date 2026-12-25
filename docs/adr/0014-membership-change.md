# ADR 0014 | Replacing a voter: a group ends and a successor goes on

**Status:** proposed on December 25, 2026 (M2B-01). It needs the maintainer's approval, because it changes [ADR 0012](0012-placement-and-ownership.md) decision 3. Research and measurements: [note](../research/2026-12-25-membership-change.md).

## What it gives

- A voter whose disk is lost for good is replaced, on the same node or on another one. The range then survives another failure.
- A voter moves from a healthy node to another one. A new node gets voters this way.
- A range always has three voters. A change stops its reads and writes for about as long as the loss of a leader does.

**Not covered:** a range that lost two disks. Its last voter may lack acknowledged writes. Also not covered: more or fewer than three voters, and splitting ranges.

## The choice

| | A. The joint change of Ratis | B. A successor group (proposed) |
| --- | --- | --- |
| How | The voters of a running group change | The group ends with a last entry, and a new Raft group with other voters goes on from that state |
| Safety | Ratis 3.2.1 can have two leaders that both acknowledge writes. We saw it | Each Raft group keeps three voters for life, so M1's rules and tests hold for it unchanged |
| Changes to Ratis | At least five, in how it elects leaders and stores its configuration, and different IDs for the voters of one server | None |
| Changes to HisarDB | Every check that compares with the fixed voters | One command, the step from one group to the next, and finding the current group |
| Pause for each change | None planned | About 2 s in a first measurement |
| Scans under way | Go on | Start again |

**B is proposed.** Consistency comes before availability in this project. A puts new code into the part of Ratis whose errors lose data, and we would have to carry it alone until Ratis takes it.

## Rules that must never break

1. A range has at most one Raft group that can still acknowledge anything.
2. A Raft group has three voters, named once and never changed.
3. A voter takes part in a group only with the complete state that the group began with.
4. A voter that lost its disk never takes part in the same group again.

## Decisions

### 1. A range has a line of Raft groups

The range keeps its ID from the map for ever, and clients and commands use only that one. Its first Raft group has the same ID. Each later one gets a random ID and the next number.

The map stays as it was at the founding, with its digest and epoch. Its voters are the **first** voters of a range. This is the change of ADR 0012 decision 3: voters and preferred leaders can change during the life of a cluster, but boundaries and range IDs cannot.

### 2. The last entry

`Succeed` is a command in the log of the old group. It names the range, the new group's ID and number, its three voters and the preferred leader. The first one that is applied, at index S, ends the group:

- Every later entry, a Get or a marker included, has no effect and is answered with "the group has ended".
- The store records it, so every image from S on contains it.
- Only one successor can exist, because the log has one first `Succeed`.

It is a fact that never changes again. So any voter that knows it may tell others, and an old answer about it is still right.

### 3. Every voter has an ID that its disk keeps

A voter draws 128 random bits when it creates its directory, before anyone names it. `Succeed` names each voter by node **and** by this ID. A node whose voter has another ID, because its disk was replaced, cannot join. It needs another change.

In Raft the voter keeps the ID of its node. That is safe, because votes and logs belong to one Raft group, and a replaced voter only appears in a new one.

**The first voters** have the same weakness today: a node with an empty disk could be started as new under its old name, vote again and lose an acknowledged write. Nothing but the operator prevents it. From now on a first voter is created only if both other voters answer that this range has not begun. If one does not answer, it waits.

### 4. The successor begins with the state at S

| Voter | What it does |
| --- | --- |
| Stays | Applies `Succeed`, publishes its base at exactly S, creates the directory of the new group from it (hard links, no second copy, an empty log, no vote, the term of S), ends the old division and starts the new one |
| New | Has prepared its directory before. Fetches a base of the new group from one of its voters, then starts |
| Stays, but missed the end | Asks the other nodes, learns the successor and fetches a base like a new voter |

A voter creates the directory of a group at most once. It appears with one rename, and a durable mark in the old directory records it. If the mark is there and the directory is not, the voter refuses to start, because a vote may be lost.

The successor serves as soon as two of its voters have begun. Nobody can begin before `Succeed` is committed and applied, so from then on the old group acknowledges nothing.

### 5. The new voter copies first

The leader proposes `Succeed` only after the new voter holds a recent image. After the end it needs only the tables that are new since then, and it recognizes the others by their digests. So a move from a healthy node leaves the range with two voters only for that short time. The fetch has to learn this: today it takes every file again.

### 6. An operator starts it, and it can be repeated

The command names the range, the voter to replace and the new node.

| Interrupted | Then |
| --- | --- |
| Before `Succeed` is committed | The old group goes on as before. The same command continues with the prepared voter |
| After it is committed | Nobody is needed. Every voter that stays goes on to the successor, also after a restart |
| The answer is lost | The command first asks for the current group. If the change has happened, it says so |

HisarDB does not replace a voter by itself. It cannot tell a node that is away for an hour from one that will not come back, and each replacement copies all data of the range. Changes of several ranges run one after another on a node.

### 7. What is left of the old group

A voter that is not named stops and keeps its data until an operator deletes it. It counts for the space of the node, but not for its limit of voters. A voter that goes on deletes the old directory once the successor has committed an entry of its own. A voter that was away through several changes asks for the newest group and fetches a base, or stops if that group does not name it.

### 8. Finding the current group

The nodes tell each other for each range the number, the ID and the voters of its newest group. The higher number wins. A node that has no such answer uses the map. This is only a hint: a wrong one costs a retry, because a group that has ended answers nothing, and a node without a voter refuses. Clients keep using the range ID and get the current nodes with the same refusal as today.

A snapshot over several groups ([ADR 0013](0013-cross-group-snapshot.md)) that meets a change fails and is tried again: its second marker finds the group ended.

## Consequences

- Each change stops one range for about 2 s. A node with 12 voters that is lost needs 12 changes, each for its own range.
- Scans of the range start again.
- While a voter with a lost disk is replaced, the range cannot survive another failure until the copy is done, as today.
- Images, witnesses and the genesis name the Raft group, and the genesis also the voter ID. No version has been released, so there is no migration.
- The defects of Ratis stay without effect, because `setConfiguration` is never called. The [report](../research/2026-12-25-ratis-joint-step-new-leader-jira-draft.md) is for Ratis's own benefit.

## How we check it

1. A model of the line of groups with lost messages, late voters, several changes and voters that lose their disks: never two groups of a range that both acknowledge. Each of the four rules taken out must be found.
2. A kill and a power loss after every durable step of decision 4, for each kind of voter.
3. The long randomized test of M2-03 and the histories of M2-02d, with replacements among their faults. A write that is repeated across a change is applied once.
4. A replaced disk, a deleted directory, a removed voter that returns after several changes, and two operators who ask for different replacements at once.
5. The pause and the time with two voters, on Linux, with a large store and under load.
6. An independent review of the design before the code, and of the code.

## Tasks after the approval

| Task | Content |
| --- | --- |
| M2B-02 | The voter ID, the rule for the first start, and the model |
| M2B-03 | `Succeed`, the step to the successor and the start of a new voter |
| M2B-04 | The command, the copy in advance and fetching only new tables |
| M2B-05 | Finding the current group: routing, clients and scans over several groups |
| M2B-06 | Kills, power losses, long randomized histories and the measurements |
| M2B-EXIT | The outcome of the milestone against the [roadmap](../ROADMAP.md) |

## Questions for the maintainer

1. A successor group (B), with a pause of about two seconds for each change, instead of patching the joint change of Ratis (A)?
2. Does an operator start every replacement, and nothing by itself?
3. Is it right that there is no command for a range that lost two disks, not even one that states the possible loss?
