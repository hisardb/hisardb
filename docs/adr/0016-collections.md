# ADR 0016 | Collections that share a fixed number of data groups

**Status:** accepted by the maintainer on December 31, 2026 (M3-12). Implemented ([guide](../features/collections.md)); [the task](../BACKLOG.md) that is left is M3-17.

It replaces decision 1 of [ADR 0012](0012-placement-and-ownership.md) for applications, and changes what happens when a committed command does not belong to its group (ADR 0012) and decision 1 of [ADR 0008](0008-fenced-voter-by-role-and-evidence.md). The limits for disk space and the log of [ADR 0006](0006-storage-failure-restart-and-disk-full.md) and [ADR 0009](0009-checkpoint-off-the-apply-path.md) stay as they are, without an exception.

**Where the reasons are:** the [first draft](../research/2026-12-31-collections-draft.md) compares the model with one form of key for each cluster, and has the measurements about deletion. The [comparison](../research/2026-12-31-collections-on-demand.md) has the alternatives for the place of the definitions and the group number.

## Decisions

### 1. The model

- A cluster is founded with a fixed number of data groups. Applications create **collections** while it runs. All collections share the groups, and none adds a Raft group or a RocksDB instance.
- A collection has a key space of its own and one strategy, `ordered` or `hashed`. Strategy and boundaries never change.
- `ordered`: all keys in one order. Its ranges, from one up to the number of groups, are given at the creation.
- `hashed`: a key is a partition key and a sort key. The system spreads the partitions, and inside one the keys are in order.
- There is no API without a collection.
- Collections come before the first release. **Deleting one comes after it.**

### 2. Groups and the map

The map stays what it is: ranges, voters, preferred leaders, epoch and digest. Its boundaries are now the **numbers of the groups,** two bytes each, and it has a mark that says so. `hisardb map create --nodes a,b,c --groups 12` writes it. A node refuses a map without the mark, except in tests of the layer below.

The number of groups is for ever, so it is chosen for the final size of the cluster. The documentation recommends four for each node until M3-06 has measured more.

### 3. The stored key

```text
ordered = group, 2 bytes | collection, 4 bytes | key
hashed  = group, 2 bytes | collection, 4 bytes | hash, 2 bytes | length of partition, 2 bytes | partition | sort
```

- **The nodes build it,** and clients never see it. The client computes the hash too, to find the group. A client that computes it wrongly gets `WRONG_GROUP`.
- **The hash** is the first two bytes of SHA-256 of the partition key. Of *N* groups, number *i* (from 0) holds the hashes from ⌊65536·*i*/*N*⌋ to the next such bound. This is a permanent contract, with [test vectors](../../protocol/src/test/resources/io/github/hisardb/v1/group-vectors.tsv).
- A group holds at most one interval of each collection.
- The parts that the application gives have 1,024 bytes at most together. The partition key has at least one byte, the sort key may be empty.
- **The group number does not replace the check of ownership.** It says for which group a key was labeled, not that the label is right.

### 4. Definitions on demand

- **The first group decides which collections exist.** It commits the definition: number, a random identity of 16 bytes, name, strategy, boundaries and groups. That one commit confirms the creation. Names are unique there, and numbers grow and are never used again.
- **Every other group commits the definition in its own log when it gets the first request for the collection,** be it a write, a read or a scan. Its leader admits the request only when its own group has applied the definition.
- The definition may come from any copy that was applied from a Raft log. Such a copy may be old, but never wrong. A group refuses another identity under a number that it knows.
- That a collection does **not** exist can only be said by the first group, with a committed read. `COLLECTION_UNKNOWN` from anywhere else is a hint.
- A creation that times out has an unknown outcome. Asking again with the same name and the same definition returns the collection; with another definition it is refused.
- A definition counts like a new value for the limits of disk space and the log.
- **Starting limits:** 1,000 collections, 64 KiB for a definition, 4 MiB for all. The definition of a hashed collection holds only the number of its groups, because it always uses all of them.

### 5. The API

- Every request carries the incarnation of the cluster and the identity of the collection, reads included.
- `Scan` reads an interval of an ordered collection inside one group, or one inside a partition. `OpenScan` reads over several groups as in [ADR 0013](0013-cross-group-snapshot.md), once every group concerned has the definition.
- A hashed collection can also be read as a whole, in the order of the hash.
- New: `CreateCollection`, `DescribeCollection` and `ListCollections`.
- The identity of a mutation is made from the stored key, which says where the partition ends.

**Details that the implementation fixed (M3-14):**

- **The first group never takes a definition from a copy,** also after it fell back to an older state. So its numbers have no gaps. A creator reads names and numbers in one look, and the group refuses a number that was taken since. That keeps the names unique without a check of the name when the command is applied.
- A request also names the number of the group. So a node that has no voter of the group, or does not lead it, refuses at once and looks for nothing. The route of [ADR 0012](0012-placement-and-ownership.md) stays, and is optional as before.
- If a majority of the voters of the first group say that they do not have a collection, a node answers `COLLECTION_UNKNOWN`. With fewer answers it is `UNAVAILABLE`.
- One node learns at most 16 definitions at once for each group, so a group that hangs does not hold up the others.
- A creation may leave out the groups of an ordered collection. The cluster then takes those that hold the fewest ranges.

**Details of scans (M3-15):**

- **`OpenScan` makes no group learn a definition,** unlike the first version of this decision, which wanted it in every group first. The node that takes the call finds the definition from any copy. A group that does not know the collection gives an empty part. That is exact and not an approximation: a write is applied only after the definition in the same log, so at the moment of the snapshot the group has no row of it. Learning would cost a commit in every group for the first scan of each collection, and a group short of space would refuse the scan. The maintainer approved this change on December 31, 2026.
- **A group that has rows but has lost the definition never passes for an empty one.** If the voter runs, the page with such a row fails with `COLLECTION_REFUSED`, and the node logs an error. A store in that state does not open, so after the next start the group gives no view. This cannot see a group that lost its rows as well; a restore has to prevent that (M3-02).
- A group that knows another collection under the number, or the collection under another number, gives no view, and the scan fails.
- `Scan` names its group and lets it learn the definition, as a `Get` does.
- The parts of an `OpenScan` come in the order of the ranges of the collection. Their groups can be in any order.
- Rows and bounds never show the group, the number or the hash. In a scan of a whole hashed collection each row also has its partition.

### 6. A committed command that does not fit its definition

Every read and write is checked again when it is applied: the group knows the collection, and the definition gives this key to this group. With correct software and an intact state this never fails, because the leader checked the same before.

**If it fails, the voter stops and stays down. The process and the other voters on the node go on.** The command has no effect on this voter and nobody is told that it had one.

**This is the only exception from decision 1 of ADR 0008.** Everything else stops the process as before: a command that does not decode, has the wrong stamp or another group number, a failed check of stored rows while a command is applied, a gap in the log, and every I/O error, also one while this case is handled.

**A mark on the disk keeps the voter down.** Without it the voter would start again and again, take part in its group until it meets the command, confirm new entries for a leader that may be the wrong one, and let its log grow.

| Step | Rule |
| --- | --- |
| **Written** | Before the voter closes, with term and index of the command and the version of the software, and synced with its directory |
| **It cannot be written** | An I/O error stops the process (ADR 0007). A full disk does not: the voter stays down as long as the process lives, and the next process meets the command again and tries to write again |
| **Read** | At each start of the voter, before a rebuild and before it joins its group |
| **Same version** | The voter does not start, whatever its image holds |
| **Another version, newer or older** | It starts. If it meets such a command again, it writes a new mark in the place of the old one. The version before may then try once more, too |
| **Damaged** | The voter does not start |
| **Removed** | By a voter of another version that has a published image at or after the command |
| **Replaced by an operator** (ADR 0014) | The new voter has a directory of its own, without a mark |

**Details that the implementation fixed (M3-13b):**

- The mark lies in the directory of the voter's range and not in that of a group. So it also holds when the range goes on to its next group.
- A stopped voter still hears of later groups. Once its range has gone on without it, the operator can delete it.
- From the command on the voter applies nothing. It closes a moment later, after the mark was synced. Until then it may still confirm entries that are durable in its log, or vote. That breaks nothing, because both concern only the log.
- If a store fails the check at its opening, only that voter does not start, as with every store that cannot be opened.
- The version is the one of the build. Two builds with the same version, for example of a snapshot, cannot be told apart.
- The mark is removed a moment after the image was published, and not in one step with it. A stop between the two keeps the mark, and the next start of that version removes it.

**Is it safe to take part again?** The maintainer asked for this.

- **After a change of the version: yes.** For Raft the voter was only away: its term, vote and log are what they were. For the state, the check only says "go on" or "stop" and never changes what a command does. So two voters that go on have the same state, whatever versions they run. **One condition:** the limits for definitions, their names and the keys decide what a committed command does. So they are part of the replicated state, and a version may change them only with a committed step that all voters of the group understand. If the new version also refuses the command, the voter was in its group for one short time per version.
- **It does not always help.** If two voters stopped because the leader was the wrong one, the command is committed, and every correct version refuses it again. The group then stays unavailable. That is intended: once both have stopped, nothing more is confirmed on top of the mistake. But there is no tool for this case yet. It would need a version that knows this one entry and treats it the same way on all voters, or a recovery of the data. [M3-02](../BACKLOG.md) has to cover it.
- **The check cannot tell who is wrong.** If the leader and one more voter make the same mistake, the only right voter stops, and the group goes on with the mistake. The mark and the log of the stopped voter are then the evidence. So the guide says to keep all three directories, and to leave the other two alone if a corrected version stops again.
- **Because of a newer image alone: no.** For Raft it would be safe. But the image may come from the voter that made the mistake. It would bring the wrong row along, and the voter that had noticed would then confirm it. So an image does not end the mark. *(The comparison said that it would. This is stricter.)*
- **After a change of the version, the leader may send an image that lies after the command,** because its log no longer reaches back. That is the same as for any voter that was away. Usually the voter meets the command again before, because its own log has it. But it can also learn first that it needs an image. So the image itself is checked, see below.

**A store is checked when it is opened and before an image is adopted:** every collection with rows has a definition, and its first and its last row lie in the part of this group. That takes a few searches for each collection. It finds a wrong row outside that part. It does not find a wrong deletion, which leaves no row, nor a hash that does not fit its partition.

## What happens when copies cannot be reached

| What happens | Existing collections | Creating |
| --- | --- | --- |
| The first group changes its leader | Pause only for its own keys | Waits |
| **The first group has no majority** | The other groups go on. A group that never had a request for a collection can still learn it from any copy that is left | Not possible. Nobody can say "does not exist" |
| Another group has no majority | The same for that group | **Goes on** |
| A group is short of space | It refuses new values as today, and the first request for a collection that it never used, also a read or a delete | Goes on, unless it is the first group |
| **No copy of a definition can be reached** | A group that has used the collection goes on. One that never did answers `UNAVAILABLE`. On three nodes that takes two failures in the first group | |
| Two disks of the first group are lost for good | Its data is lost to the cluster, as for any group. The other groups go on with what they have learned | **Never again in this cluster** |
| The first group falls back to an older state, by a wrong restore | No request reaches another collection, because identities differ | A new collection can be refused in some of its groups, for good |

**Asked of M3-02:** a restore collects the definitions of all groups, refuses two identities under one number, and goes on above the highest number that any group knows.

## So that deletion can be added

1. Requests carry the incarnation and the identity of the collection.
2. A definition that a group takes names the deletions that its copy had applied, as a digest. In the first release that is always the digest of none, and anything else is refused.
3. Clients ask the first group after `COLLECTION_UNKNOWN` before they give up.
4. A new kind of command or strategy is used only when all nodes that hold voters understand it.

## Consequences

- **Collections are not isolated.** They share the log, the memtables, the disk and the 65,536 kept outcomes of a group.
- A group takes about 1,000 mutations a second because of these outcomes. An ordered collection with one range cannot get more.
- Bad boundaries stay for ever, but only one collection has to be copied, inside the same cluster.
- Keys that grow in order still go to the last range of an ordered collection.
- Any client with a certificate can create collections, and without deletion a faulty one can use up all 1,000.
- If ranges ever move between groups, their stored keys have to be rewritten.

## How we check it

1. The [model](../../scripts/research/collection_learning_model.py): every order of creations, requests and late messages, and nine rules that are left out one at a time.
2. **The mark,** with a voter whose check is made to fail:
   - Only that voter stops. The process, the other voters on the node and the group go on.
   - It stays down after restarts of the voter and of the process, takes no entry and gives no vote, and its log does not grow.
   - It stays down with a newer image and does not rebuild its image.
   - With another version it catches up and has the same state as the others. If it meets the command again, it stops with a new mark. After going back to the old version the mark is still there, until an image at or after the command was published.
   - A kill or a power loss at each step of writing and removing it. A full disk and an I/O error while it is written. A damaged mark.
   - An operator replaces the voter, on the same node and on another.
   - **All other failures of ADR 0008 still stop the process.** Each has a test.
3. If the leader is the wrong one: both others stop, no confirmed write is dropped, and the group is not available.
4. Creations and first requests with kills, power loss and changes of the leader at each step.
5. Histories of clients over several collections with the same keys, while nodes fail.
6. Test vectors for the hash and the group in Java 17 and in one more language.
7. Independent reviews of the code. The life of the mark is part of the first one.
