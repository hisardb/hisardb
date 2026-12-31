# Collections: definitions on demand, and the group number in the key

**Date:** December 31, 2026. **Task:** M3-12. **For:** decisions 2 and 3 of the [first draft of ADR 0016](2026-12-31-collections-draft.md). **The maintainer accepted the recommendation** on December 31, 2026, see [ADR 0016](../adr/0016-collections.md). One point became stricter there: a newer image alone does not end the mark.

**The question of the maintainer:** can each group take the definition of a collection into its own log when it needs it, instead of getting every definition at the creation? How much of the present checks of ownership and recovery does a group number in front of the stored key keep? What do both give as one design, without weakening a guarantee?

## Answer

**Yes, and I recommend both together, instead of my draft.** A group that is down or full no longer holds up creations, and no limit for disk space or the log needs an exception. So decision 3 is not needed any more.

Three things have to be known before the decision:

1. **The group number alone does not keep the check of ownership.** It keeps its form and its code. What the check is worth comes from the definition in the group's own log, against which every read and write is checked when it is applied.
2. **One property of my draft is lost:** that every group can use a collection as soon as its creation is confirmed. [Below](#what-gets-worse) is what that means.
3. **One sentence of [ADR 0012](../adr/0012-placement-and-ownership.md) should change:** a command that fails the new check stops its voter, and not the whole process.

An independent review found a serious mistake in the first version of this note, [described below](#why-the-voter-stops-and-the-command-is-not-just-refused). It then looked at the correction and asked for the mark that is described there. The text about the mark had no further review.

## The design

**Creating.** The first group commits the definition: number, random identity, name, strategy, boundaries, groups. That one commit confirms the creation. Nothing has to be brought to the other groups, so no creation is ever half done, and none waits for the one before.

**First request in another group,** be it a write, a read or a scan:

1. The leader does not find the collection in the state of its own group. Its node takes the definition from any copy: a voter of another group on the same node, or another node. On three nodes each normally has a voter of the first group.
2. The leader commits the definition in its own group. The same one twice changes nothing. Another identity under a known number is refused.
3. **Only when its own group has applied the definition does the leader admit the request.** So in every log the definition stands before the first command that needs it, whoever leads.

**A copy may be old, but never wrong,** if it was applied from a Raft log. A definition never changes. That a collection does *not* exist can only be said by the first group, with a committed read, as in the draft.

**Every request names the incarnation of the cluster and the identity of the collection,** not only its number. An old client can then never reach another collection, also not after a wrong restore.

**The stored key:**

```text
ordered = group, 2 bytes | collection, 4 bytes | key
hashed  = group, 2 bytes | collection, 4 bytes | hash, 2 bytes | length of partition, 2 bytes | partition | sort
```

The number is the place of the range in the map, not the ID of a Raft group, so it stays when a voter is replaced. Clients never see it.

## What the group number keeps

A command in the log carries a **stamp** (map and range that the leader wrote) and a **key**. The stamp is checked at every step. The key is compared with the range of the map when a command is admitted, before a start, in a rebuild and when it is applied.

| What goes wrong | Today | Group number only | Group number, and the definition when a command is applied |
| --- | --- | --- | --- |
| A command of another group or cluster lies in the log | Found by the stamp, before a start too | The same | The same |
| The node sends a key to another group than it computed | Found by the key | Found by the number | Found by both |
| **The node computes the wrong group for a key** | Found: every voter looks into the map | **Not found.** The number is wrong in the same way, and later reads look elsewhere | Found by every voter that computes it right |
| The group does not know the collection | Does not exist today | **Not found** | Found |

So the number says "this key was labeled for this group", and the stamp says nearly the same. **It is not needed for correctness.** What it gives is less change below:

- **`hisardb map create --groups 12` writes an ordinary map** whose boundaries are the numbers, with a mark that its keys belong to collections. The identity of voters and images, founding, replacement and the check of the log before a start keep their formats and their code.
- **The check before a start needs no list of collections.** My draft carries that list along. I had not seen what that costs: the check runs before the store is opened, so the list would have to come out of the image first. The retained log may also begin before the image, and with deletion it then holds commands for collections that are no longer in the list.

**Cost, [measured](../../scripts/research/GroupPrefixProbe.java)** (RocksDB 9.10.0 with its defaults, without HisarDB, one million keys, one run on a Mac): 2 bytes a key in the log, and 0.13 to 0.14 bytes a key in the tables, because neighbors share the beginning.

**What it makes harder:** if ranges ever move between groups, their keys have to be rewritten. Such moves are not planned, and the number is not part of the API.

**A detail to get right:** the first range of a map has no lower end and the last one no upper end. The check has to ask for exactly the group's own number, not only for the interval.

## Why the voter stops, and the command is not just refused

With correct software and an intact state the check when applying never fails, because the leader has made the same check before. The model shows it. A failure means an error in the software or a damaged state.

My first version let such a command pass without effect. **That was wrong.** Two examples from the review, derived from the code and not reproduced:

- The leader's node computes the wrong group. Its own voter makes the same mistake and stores the write, and the client gets OK. The two others skip it. After a change of the leader a confirmed write is gone, without a word.
- One voter has lost a definition. It skips confirmed writes, and answers wrongly once it leads.

So a voter that disagrees has to stop, as today. The question is only how much stops with it:

| | Before a start | When a command is applied |
| --- | --- | --- |
| Today | Only that voter stays down. The others on its node go on | The whole process stops |
| With the new check, as ADR 0012 says now | The definitions are not checked | **The whole process stops,** again at every start, with all other groups of the node |
| **Proposed** | A mark on the disk says that the voter met such a command. It stays down, and the others go on | **Only that voter stops,** and writes the mark |

Stopping one voter exists already, for errors of an install (`failStopDivision`). I/O errors keep stopping the process.

**Why the mark:** the check before a start cannot see such a command. Without a mark the voter would start again and again, and each time take part in its group until it meets the command. In that time it would confirm new entries for a leader that may be the wrong one, and its log would grow without end. The mark holds the index of the command and the version of the software. The voter stays down until its image is newer than the command or the software is another version. So it is as today when the check before a start finds a wrong command.

**What this does not find:** a leader that has lost a definition does not stop. It takes the definition again, which repairs it, but nobody hears that its state was damaged.

**A scan** names no collection in the log. It is checked when it is admitted, which is enough while definitions never change.

**A second protection:** when a store is opened or an image installed, HisarDB checks that every collection that has rows has a definition. That takes one search for each collection.

## Comparison

| | Draft: brought to all groups at the creation | The draft with the group number | **On demand, with the group number** |
| --- | --- | --- | --- |
| **Correctness** | Definition before each command, checked when applied | The same | The same |
| Definitions that differ after a wrong restore | Found at the next creation. **All** creations stop | The same | Found when a group meets another identity. A new collection can then fail in only some of its groups |
| **Availability: creating** | Needs a majority in **every** group, one at a time | The same | Needs the first group |
| **Availability: using a confirmed collection** | **Never needs another group** | The same | The first request in each group needs one reachable copy |
| **Disk and log limits** | **Exception from ADR 0006 and ADR 0009,** with an allowance wherever space is planned: by calculation 120 MiB more reserve on a node with 12 voters | The same | No exception |
| Creating while the first group is full | Goes on, within the allowance | The same | Refused, like every write there |
| **Recovery: check before a start** | Has to carry the list | Code unchanged. It proves the label, not the place | The same |
| Durable formats that change | Map, identity of voters and images, commands, store | Mark in the map, new commands, definitions in the store | Mark in the map, one new command, definitions in the store |
| Install, replacement, founding | The list moves with the state. Tests with a creation in progress | The same | The definitions move with the state |
| Two disks of the first group lost for good | No creation any more. Every group knows every collection | The same | No creation any more. Every group knows the collections that it was asked for |
| **Deletion later** | Every group must hear of it. Late commands need an exception to an invariant | The same | The same |
| **Work** | Large, three parts with high risk | Large, the allowance keeps its high risk | **Medium to large.** Medium risk in the new check and its mark |

On demand **without** the number has the advantages of the last column, but changes as many formats as the draft, and before a start only the stamp would be left. I see no reason to take it.

**Why I would take the last column:** it removes the only step that spans all groups, and with it the allowance, where a mistake keeps a voter from starting. The price is the first request in a group.

**Work that my first estimate left out:** fetching a definition from another node, with a deadline and once for all waiting requests; one proposal for many first requests; keys that are longer than the present 1,024 bytes; and for `OpenScan`, that every group has the definition before the round begins.

## What gets worse

- **The first request in a group needs a copy.** If none can be reached, that group cannot use the collection yet, though it is healthy. Collections that it has already used are never touched by this. On three nodes it takes two failures in the first group: for example one node was behind when the collection was created, another is lost, and the first group's voter on the third does not start.
  - It gets rarer if the first group tells the others once after each creation, without waiting for them. That changes no format, so it can come later. I would leave it out at first.
- **The first request in each group waits for one more commit.** A hashed collection on 12 groups does that 12 times in its life.
- **A group that is short of space refuses the first request, also a read or a delete.** Today only new values are refused at that level. A definition can have 64 KiB, so it has to count like a new value. This concerns only collections that the group never used, so there is nothing in it to read or to delete. The API specification has to say so.
- **A full first group:** at the first level no collection can be created. At the critical level it refuses reads too, as today, and then nobody can say that a collection does not exist.
- **Only the first group knows all collections.** Each group still explains all of its own data, which is what the [salvage of M3-02](../BACKLOG.md) needs. If the first group is lost for good, collections that were never used may be forgotten.
- **A wrong restore is noticed later.** The first group could give a number again, and the new collection would then work in some groups and be refused in others, for good. **So a restore (M3-02) has to collect the definitions of all groups and go on above the highest number that any of them knows.** The draft needs a similar rule, but would notice a mistake sooner.

## Deletion, after the first release

Deletion still has to reach every group before it is confirmed, because any group may have learned the collection. A group without a majority would hold up deletions, but not creations.

**Four things have to be in the first release so that deletion can be added,** instead of six:

1. Requests carry the incarnation and the identity of the collection.
2. A definition that a group takes names the deletions that its copy had applied, as a digest. In the first release that is always the one of "none". Later it keeps a group from learning a deleted collection again from an old copy.
3. A client that gets `COLLECTION_UNKNOWN` asks the first group before it gives up.
4. A new kind of command or strategy is used only when all nodes that hold voters understand it.

**Work that comes with it then:**

- A command can be applied after the deletion of its collection. It must have no effect, and only then: a group has to remember the numbers of the collections that it has deleted. An unknown number still stops the voter.
- A scan has to be checked again when its view is taken, and the check at the opening of a store has to allow rows of deleted collections until they are cleaned up.
- A deletion has to work on a full disk. So the question of an exception from the limits comes back, but for one small entry at a time and not for definitions of 64 KiB.

## The model

[It](../../scripts/research/collection_learning_model.py) tries every order of up to three changes in the first group and two others. Copies can be as old as they like, and messages arrive late and more than once.

| Case | States | Result |
| --- | --- | --- |
| Creations only | 114,830 | No contradiction, and no command ever fails the check. Every group can still learn everything |
| With deletion | 64,051 | The same |
| With deletion, and the first group falls back to an older state, with one other group | 108,290 | No contradiction. From 65,330 states not everything can be completed any more |

Nine rules were left out one at a time: four about definitions, and five for deletion. Each gave a contradiction. Two of the four, the identity and "one definition for a number", matter only after a wrong restore.

**Limits:** no leaders, terms, disks, names or successor groups. A group is one unit, so voters that disagree do not appear; that is how the mistake in the first version got through, and why the mark above is not covered. That a group keeps what it has committed is taken from Raft.

## Alternatives that I looked at and would not take

- **Definitions only in the first group,** and the others trust what their nodes remember. Simpler still. But after a restart a group could not serve its own data while the first group is away, and nothing would check a command when it is applied.
- **Reads without the definition in the group's log:** no data can be there yet, so the answer "no such key" would be right. But a voter that has lost a definition would then give the same answer for data that exists. That was in the first version.
- **The definition in each write.** No group would depend on another, but each write would carry up to 64 KiB.
- **Each name belongs to one group by its hash,** which decides about it. Creations would not depend on a single group. But a limit for all collections and a full list would need all groups, and creations are rare.

## What the maintainer decides

1. Definitions on demand in the log of each group, with the first group deciding which collections exist. It takes the place of decision 2 of the draft. **Decision 3, the exception from the limits, is dropped.**
2. The group number in front of the stored key.
3. The change of ADR 0012: a command that does not fit the definition stops its voter and keeps it down, and does not stop the process. Without this change the design works too, but one wrong entry can then stop all three nodes of the group at every start, with their other groups.
