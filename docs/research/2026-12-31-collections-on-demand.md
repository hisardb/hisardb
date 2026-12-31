# Collections: definitions on demand, and the group number in the key

**Date:** December 31, 2026. **Task:** M3-12. **For:** decisions 2 and 3 of the [draft of ADR 0016](../adr/0016-collections.md), which are open. Nothing here is built.

**The question of the maintainer:** can each group take the definition of a collection into its own log when it needs it, instead of getting every definition at the creation? How much of the present checks of ownership and recovery does a group number in front of the stored key keep? What do both give as one design, without weakening a guarantee?

## Answer

**Yes, and I recommend both together, instead of my draft.** The design is simpler, a group that is down or full no longer holds up creations, and no limit for disk space or the log needs an exception. So decision 3 is not needed any more. Four things belong to it:

1. **The group number alone does not keep the check of ownership.** It keeps its form. What the check is worth comes from the definition in the group's own log, against which every write is checked when it is applied.
2. **A write that fails that check has no effect, and the process goes on.** Today the process stops. This changes a sentence of [ADR 0012](../adr/0012-placement-and-ownership.md) and needs a decision.
3. **Every request names a random identity of the collection,** not only its number.
4. **One property of my draft is lost:** that every group knows a collection once its creation is confirmed. [Below](#what-gets-worse) is what that means.

## The design

**Creating.** The first group commits the definition: number, random identity, name, strategy, boundaries, groups. That one commit confirms the creation. Nothing has to be brought to the other groups, so no creation is ever half done, and none waits for the one before.

**First write in another group.**

1. The leader does not find the collection in the state of its own group. Its node takes the definition from any copy: a voter of another group on the same node, or another node. On three nodes each has a voter of the first group.
2. The leader commits the definition in its own group. The same one twice changes nothing. Another identity under a known number is refused.
3. Only when its own group has applied the definition does the leader admit the write.

**A copy may be old, but never wrong,** if it was applied from a Raft log. A definition never changes. That a collection does *not* exist can only be said by the first group, with a committed read, as in the draft.

**Reads** put nothing into the log. The node needs the definition to see that the key belongs to this group. If the group itself does not have it, no write for that collection was ever applied there, so "no such key" is the right answer.

**The stored key:**

```text
ordered = group, 2 bytes | collection, 4 bytes | key
hashed  = group, 2 bytes | collection, 4 bytes | hash, 2 bytes | length of partition, 2 bytes | partition | sort
```

The number is the place of the range in the map, not the ID of a Raft group, so it stays when a voter is replaced. Clients never see it.

## What the group number keeps

A command in the log is checked today when it is admitted, when it is stored, before a start, in a rebuild and when it is applied. Two things are compared: the **stamp** (map and range that the leader wrote) and the **key** (does it lie in the range of the map).

| What goes wrong | Today | Group number only | Group number, and the definition when the write is applied |
| --- | --- | --- | --- |
| A command of another group or cluster lies in the log | Found by the stamp, before a start too | The same | The same |
| The node sends a key to another group than it computed | Found by the key | Found by the number | Found by both |
| **The node computes the wrong group for a key** | Found: every voter looks into the map | **Not found.** The number is wrong in the same way, and later reads look elsewhere | Found when applied. No effect, and the client gets an error |
| The group does not know the collection | Does not exist today | **Not found** | Found when applied. No effect |

So the number says "this key was labeled for this group", and the stamp says nearly the same. **It is not needed for correctness.** What it gives is this:

- **The layer below stays as it is.** `hisardb map create --groups 12` writes an ordinary map whose boundaries are the numbers. The rest of the map, the identity of voters and images, founding, replacement and the check of the log before a start keep their formats and their code. The only change is a mark in the map that its keys belong to collections.
- **The check before a start needs no list of collections.** My draft carries that list along. I had not seen what that costs: the check runs before the store is opened, so the list would have to come out of the image first. The retained log may also begin before the image, and with deletion it then holds writes for collections that are no longer in the list.

**Cost, [measured](../../scripts/research/GroupPrefixProbe.java)** (RocksDB 9.10.0 with its defaults, without HisarDB, one million keys, one run on a Mac): 2 bytes a key in the log, and 0.13 to 0.14 bytes a key in the tables, because neighbors share the beginning.

**What it makes harder:** if ranges ever move between groups, their keys have to be rewritten. Such moves are not planned, and the number is not part of the API.

**A detail to get right:** the last range of a map has no upper end. The check has to ask for exactly the group's own number, not only for the interval.

## Why a refusal and not a stop

ADR 0012 says that a committed command which fails the check has no effect, and that the process stops. For the stamp, the group number and a malformed command that stays: they are found before a start, and then one voter stays down while the others on its node go on.

A write without a definition can only be found when it is applied. If that stopped the process, one such entry would stop all three nodes of the group, again at every start, with all their other groups. A refusal is safe because every voter comes to the same result from the same log, nothing is stored and nobody is told that it was. There are precedents: an expired mutation, and every command after the end of a group ([ADR 0014](../adr/0014-membership-change.md)).

**Kept:** no key is ever written by a group that does not own it, and no such write is confirmed. **Changed:** the error is reported in the log and in the status instead of by a stop. It takes the place of the exception that deletion would need, because a write that comes after a deletion gets the same refusal.

## Comparison

| | Draft: brought to all groups at the creation | On demand, without the number | **On demand, with the number** |
| --- | --- | --- | --- |
| **Correctness** | Every copy is the beginning of the same list | Each group has a set of definitions that never change. Checked when applied | The same, and the number is checked before a start |
| Definitions that differ after a wrong restore | Found at the next creation. **All** creations stop | Found when a group meets another identity. Only that collection is refused there | The same |
| **Availability: creating** | Needs a majority in **every** group, one at a time | Needs the first group | The same |
| Availability: using a confirmed collection | Never needs another group | The first write in each group needs one reachable copy | The same |
| **Disk and log limits** | **Exception from ADR 0006 and ADR 0009,** with an allowance in every place that plans space: by calculation 120 MiB more reserve on a node with 12 voters | None. A group that refuses a definition would refuse the write too | None |
| Creating while the first group is full | Goes on, within the allowance | Refused, like every write there | The same |
| **Recovery: check before a start** | Has to carry the list | Stamp only. The key is no longer checked | **Unchanged,** stamp and key |
| Durable formats that change | Map, identity of voters and images, commands, store | The same | Mark in the map, one new command, definitions in the store |
| Install, replacement, founding | The list moves with the state. Tests with a creation in progress | The definitions move with the state | The same |
| Two disks of the first group lost | No creation any more. Every group knows every collection | No creation any more. Every group knows the collections it has data of | The same |
| **Deletion later** | Every group must hear of it. An exception to an invariant, and the allowance | Every group must hear of it. No exception to an invariant | The same |
| **Work** | Large, three parts with high risk | Medium to large: every durable format changes | **Medium.** No part with high risk that I can see, but the check when applying is new |
| Existing tests | 47 files build commands for the log and 59 name a map | Most need a new map | Tests of the layer below keep their maps without collections |

The refusal could be used in the draft too. Then its check before a start would also get simpler. The order of all changes, the wait for every group and the allowance would remain.

## What gets worse

- **The first write needs a copy.** A collection is created, one group never got a write for it, and later no node that knows the definition can be reached. Then that group cannot take its first write, though it is healthy. On three nodes this cannot happen while a group has a majority, except in the moment before the first group's voters on those nodes have applied the creation. With more nodes it takes the loss of all three nodes of the first group, and of all others that have learned it.
  - It gets smaller if the first group tells the others once after each creation, without waiting for them. That changes no format, so it can come later. I would leave it out at first.
- **The first write in each group waits for one more commit.** A hashed collection on 12 groups does that 12 times in its life.
- **No single group knows all collections any more** besides the first one. Each group still explains all of its own data, which is what the [salvage of M3-02](../BACKLOG.md) needs. If the first group is lost for good, collections that were never written may be forgotten.
- **A wrong restore is noticed later:** not at the next creation, but when a group meets the other identity.

## Deletion, after the first release

Deletion still has to reach every group before it is confirmed, because any group may have learned the collection. A group without a majority would hold up deletions, but not creations. A group must also not learn a deleted collection again from an old copy: it takes a definition only from a copy that has applied every deletion that the group has.

**Four rules are needed from the first release,** instead of six:

1. Requests carry the identity of the collection.
2. A definition that a group takes names the deletions that its copy had applied, as a digest. In the first release that is always the one of "none".
3. A client that gets `COLLECTION_UNKNOWN` asks the first group before it gives up.
4. A new kind of command or strategy is used only when all nodes that hold voters understand it.

**Open until then:** a deletion has to work on a full disk. So the question of an exception from the limits comes back there, but only for one small entry at a time and not for definitions of 64 KiB.

## The model

[It](../../scripts/research/collection_learning_model.py) tries every order of up to three changes in the first group and two others. Copies can be as old as they like, and messages arrive late and more than once.

| Case | States | Result |
| --- | --- | --- |
| Creations only | 431,192 | No contradiction. Every group can still learn everything |
| With deletion | 228,888 | The same |
| As proposed: a leader waits for its own group, and writes in the log carry only the number | 64,051 | The same |
| As proposed, and the first group falls back to an older state, with one other group | 108,290 | No contradiction. From 65,330 states not everything can be completed any more |

Seven rules were left out one at a time (four of them only matter with deletion). Each gave a contradiction. One came out of the model: comparing deletions by their number is not enough after a wrong restore, so rule 2 above names a digest.

**Limits:** no leaders, terms, disks, names or successor groups. That a group keeps what it has committed, and that an applied entry is a committed one, is taken from Raft. The probe did not measure writes per second.

## Alternatives that I looked at and would not take

- **Definitions only in the first group,** and the others trust what their nodes remember. Simpler still. But after a restart a group could not serve its own data while the first group is away, and nothing would check a write when it is applied.
- **The definition in each write.** No group would depend on another, but each write would carry up to 64 KiB.
- **Each name belongs to one group by its hash,** which decides about it. Creations would not depend on a single group. But a limit for all collections and a full list would need all groups, and creations are rare.

## What the maintainer decides

1. Definitions on demand in the log of each group, with the first group deciding which collections exist. It takes the place of decision 2 of the draft. **Decision 3, the exception from the limits, is dropped.**
2. The group number in front of the stored key.
3. The change of ADR 0012: a write for an unknown collection, or with a key that the definition gives to another group, is refused without effect when it is applied. It does not stop the process. If you want to keep the stop for the second case, that is possible. The price is that one wrong entry then stops all three nodes at every start.
