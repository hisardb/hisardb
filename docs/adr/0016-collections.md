# ADR 0016 | Collections that share a fixed number of data groups

**Status:** partly accepted, December 31, 2026 (M3-12). **Nothing is built.** The maintainer accepted [points 1, 4 and 5](#what-the-maintainer-decides): collections before the first release, deletion after it, and M3-06 in two parts. **Points 2 and 3 are open.** The maintainer asked for an alternative, and [the comparison](../research/2026-12-31-collections-on-demand.md) recommends it instead of the catalog that decisions 2 and 4 below describe. This text is brought in line after the decision.

If accepted as a whole, it replaces decision 1 of [ADR 0012](0012-placement-and-ownership.md) and the boundaries in its decision 3, and it needs a change of the [product baseline](../PRODUCT.md). It also changes when a request is refused for lack of space ([ADR 0006](0006-storage-failure-restart-and-disk-full.md) decision 4) or for the size of the log ([ADR 0009](0009-checkpoint-off-the-apply-path.md) decision C2), and the check of the log before a start. It takes the place of the [earlier proposal](../research/2026-12-31-partition-keys-and-generated-maps.md) of one form of key for each cluster. An independent review went over it twice. Its findings are included, the last ones without a third look, and what it did not check is [below](#how-we-would-check-it).

## Recommendation

**Take the model, and before the first release.** It is better than one form for each cluster, which I proposed before. Five points decide whether it stays simple:

1. **No Raft group of its own for the catalog.** The first data group decides about collections.
2. **Every data group keeps a whole copy of the catalog.** Reads, writes and scans never ask another group what a collection is.
3. **The nodes build the stored key,** not the client. A client that hashes wrongly is refused and cannot put data in the wrong place.
4. **Deletion comes after the first release.** Six rules in this draft keep it cheap to add.
5. **M3-06 runs after this change,** or it would measure a build that is never released. A short run of the present build comes before, as soon as there are machines.

## What it gives

- A cluster is founded with a number of data groups and the nodes. No boundaries have to be known then.
- An application creates collections while the cluster runs. Each has its own key space. No Raft group and no RocksDB instance is added.
- `ordered`: all keys in one order. The ranges are chosen at the creation, from one up to the number of groups.
- `hashed`: a key is a partition key and a sort key. The system spreads the partitions. Inside one, keys are in order.
- Strategy and boundaries never change. There is no API without a collection.

**Not covered:** deleting, renaming or changing a collection, quotas and rights for single collections, transactions, more data groups in a running cluster.

## Decisions

### 1. Groups and the map

The map names the incarnation, the epoch and the groups with their voters and preferred leaders. It has no boundaries any more. Its digest, the founding, the replacement of voters ([ADR 0014](0014-membership-change.md)) and the certificates stay as they are. `hisardb map create --nodes a,b,c --groups 12` writes the file. A number is now always enough, which answers the second question of M3-12.

**The number of groups is for ever, so it is chosen for the final size of the cluster:**

- At most as many nodes lead as there are groups, and at most three times as many hold data.
- 12 on three nodes gave the highest write rate on fast disks; 48 wrote about half as much, both on modeled disks with four processors for all nodes ([ADR 0012](0012-placement-and-ownership.md#the-limits-12-and-48)). **16 was not measured.** On three nodes 12 also gives each the same number of leaders, and 16 does not.
- A power of two has no advantage today.

Proposal: the number has to be given, and the documentation recommends four for each node of the final size, until M3-06 has measured more.

### 2. The stored key

```text
ordered = collection, 4 bytes | key
hashed  = collection, 4 bytes | hash, 2 bytes | length of partition, 2 bytes | partition | sort
```

All collections of a group lie in the same column family, one after the other. A group holds **at most one interval of each collection**.

- **Hashed:** the hash is the first two bytes of SHA-256 of the partition key. Of *N* groups, number *i* (from 0) holds the hashes from ⌊65536·*i*/*N*⌋ to the next such bound. The same partition key falls into the same group in every hashed collection. Batches over collections could use that later; it is not promised.
- **Ordered:** the definition lists the boundaries and the group of each range. The catalog takes the groups that hold the fewest ranges of ordered collections.
- **Limits:** the parts that the application gives have 1,024 bytes at most together, as today. The partition key has at least one byte, the sort key may be empty.

**Why the nodes build it.** I proposed before that the client does. That was right while the API had only one key field. Now the API changes anyway. The client still computes the hash to find the group, so its form belongs into the specification with [test vectors](../../scripts/research/partition_keys.py). But the node computes it too: a mistake in another language gives `WRONG_GROUP` and never a second copy of a record.

### 3. The API

- Every request carries the **ID** of the collection, never its name. A request has `key`, and for `hashed` also `partition_key`. If the fields do not fit the strategy, the request is refused.
- Every request also carries the **incarnation of the cluster, reads included.** Today only writes do. A cluster restored from a backup can give the same ID to another collection, and a client with an old ID would read the wrong one.
- `Scan` reads an interval of an ordered collection, or one inside a partition. `OpenScan` reads an interval over several groups, as in [ADR 0013](0013-cross-group-snapshot.md).
- **A hashed collection can also be read as a whole,** in the order of the hash: with `Scan` one group after the other, each part in its own moment, or with `OpenScan` in one moment. Without it nobody could find the partitions again, to copy, export or empty the collection. Each row returns both parts of its key, and such a scan can start again behind any of them.
- New: `CreateCollection`, `DescribeCollection` by name or ID, and `ListCollections` in pages. The client library asks once for each name and keeps the answer.
- The identity of a mutation becomes (incarnation, stored key, mutation ID), with a new version of its fingerprint. The stored key says where the partition ends; without that, ("a", "bc") and ("ab", "c") would be the same.

**What can be scanned in one consistent view without `OpenScan`,** which stays off until M3-06 has passed: a partition, always; an ordered collection with one range, as a whole; otherwise a part inside one range.

### 4. The catalog

The catalog is a **list of changes**: 1, 2, 3 and so on. A change creates one collection and holds its whole definition: ID, name, strategy, boundaries and groups. It also names the digest of all changes before it.

1. The client asks any node, which passes the request to the leader of the first group. That group commits the change. Here names are unique. **The ID of a collection is the number of the change that creates it,** so no ID is ever given twice, also after deletions.
2. Its leader brings the change to every other group, each of which commits it. **A group takes only the change that follows its last one, with the right digest of the past.**
3. When all groups have committed it, the first group commits that it is complete. Only then does the client get its answer, and only then may the next change begin. The first group checks that when it applies a change, because its log can hold two proposals at once.

If the leader changes in between, the next one reads from its own state what is not complete and goes on. Every step may be repeated.

Changes go only from node to node, over the peer port, and only once they are committed in the first group.

**A creation that times out has an unknown outcome** and may still complete. Asking again with the same name and the same definition succeeds and returns the collection. The ID and the groups, which the catalog chose, do not count in this comparison. The same name with another definition is refused.

**A collection can be used before its creation is confirmed.** Only a wrong restore can take a creation back, so this does no harm. But a group that has not heard of it yet answers `COLLECTION_UNKNOWN`. Only the first group knows whether the last change is complete; for every change before it the next one is the proof.

**Each group goes only by what it has applied itself.** A node may keep one copy of the definitions in memory for all its groups, but each group has its own number in the list, and admission, routing and apply look no further. After an install the number comes from the new state. Otherwise a node could propose a write in group B because group A already knows the collection. That write would stand before the creation in B's log, stop every node that applies it, and do so again at each start. The first version of this draft had that mistake.

**The check of a key moves.** Today a command is checked against one fixed range wherever it is read. Now the answer depends on the place in the log:

- In service, the check is made when the command is applied, against the list at that place.
- Before a start the log runs ahead of the store, and a collection may have been created in that very part. So the check of the log begins with the list of the store and takes every change along that it passes.

The check before the start must not simply go. It is what makes a wrong entry stop one voter today, while the others on its node go on. Found only while the log is applied, the same entry would stop the whole process, at every start and on all three nodes.

**Who may say that a collection does not exist.** Only the first group, with a committed read. `COLLECTION_UNKNOWN` from another group is a hint, because its leader may be new, behind, or replaced without knowing it. The client then asks the first group. If the collection exists, it tries again.

**Full disks.** A group that is short of space or at the bound of its log refuses commands today. It would then hold up every change for the whole cluster. So changes of the catalog, and the entry that completes them, pass both limits, under two conditions:

- **Each voter keeps a fixed allowance for them:** what the catalog may still grow, with the factors for its log and for a restart. It counts wherever the space for a restart is planned today: in the need of a voter, in the reserve, and in what images and compactions must leave free. By calculation the logs alone take up to 48 MiB for 12 voters and 192 MiB for 48, if no checkpoint succeeds meanwhile, and the reserve grows by 120 or 480 MiB.
- **A group takes a change only while its voter could still start again.** So only a node that is in danger already can hold up creations.

**Why this is correct.** A confirmed collection is committed in every group. A write is proposed only by a leader whose own group has applied the creation. So the creation comes first in that log, and every voter knows it, whoever leads. A committed command for a collection that the group does not know therefore stays what it is in ADR 0012: a broken invariant, which stops the process.

[A model](../../scripts/research/collection_catalog_model.py) tries every order of up to three changes in three groups. Any message can come late, twice, or from a leader that has lost its role.

- With all rules it found no contradiction in 76,931 states, and every state can still complete.
- Each of five rules, taken out alone, gives a contradiction.
- **If the first group falls back to an older state,** for example by a wrong restore, two changes still give no contradiction. But from 13,527 of 24,125 states not all changes can complete any more. The groups then refuse, which is safe, and only a correct restore helps.

The model includes deletion. It has no names, disks, leaders or successor groups; what a group commits is taken as kept.

**The price:** one creation at a time, and every group needs a majority for it. Creating is rare, so this buys a simple rule: each copy is the beginning of the same list.

**Starting limits:** 1,000 collections, 64 KiB for a definition (48 ranges need up to 47 boundaries of 1 KiB) and 4 MiB for all definitions.

## When the catalog cannot be reached, or is lost

| What happens | Reads, writes and scans of existing collections | A new client that knows only the name | Creating |
| --- | --- | --- | --- |
| **The first group changes its leader** | Pause only for the keys in that group, as today | Works | Waits, then goes on |
| **The first group has no majority** | The other groups go on. Its own keys are not available: one of *N* parts of each hashed collection, and the ordered ranges it holds | **Works** from the copies in the other groups. Only for the newest collection the answer says that it may not be complete. "Does not exist" cannot be said | Not possible |
| **Another group has no majority** | The same for that group | Works | Waits for that group. All later creations wait too |
| **A group is short of space or at the bound of its log** | It refuses as today | Works. If it is the first group, "does not exist" cannot be said, because that needs a read there | **Goes on** as long as the voters of the group could start again. Otherwise it waits, as for a group without a majority |
| **One node is cut off** | Clients go to the other two nodes | That node may answer from an old copy: a definition in it is right, a missing one means nothing | Goes on without it |
| **A node has no voter now,** or one of a group that has ended | | It does not answer from an old copy but names another node | |
| **A client has an old copy** | Works. A definition never changes | | |
| **A creation stops halfway,** by a crash at any step | Not touched | May already see the new collection, marked as not complete | The next leader completes it |
| **A voter of the first group is lost for good** | Go on | Works | Works. The voter is replaced as in ADR 0014, and the catalog comes with the state |
| **Two disks of any group are lost for good,** also of the first one | As today: the data of that group is lost to the cluster, the other groups go on | Works | **Never again in this cluster** |
| **The catalog of one group differs from the others,** by an error in the software or a wrong restore | Go on with what the group has | Works, but the copies may disagree | Stops for good. The group refuses every further change, and `hisardb status` names it |
| **Nodes with an old and a new version run together** | Go on | Works | A new kind of change or strategy is refused until every node understands it |

**The catalog cannot be lost alone.** That is the main reason against a group of its own:

- With a catalog group, the loss of two disks could stop all creations while every data group is healthy. It would need a command that rebuilds the catalog and makes sure that the old one never speaks again. Here only the loss of a data group does that, and then data is lost too and the cluster needs its backup.
- On three nodes every group has a voter on every node. There the loss of two disks takes all groups at once, whatever holds the catalog.
- After such a loss every group that is left still has the whole list. So the names and boundaries of all confirmed collections survive with any single group. The [salvage of M3-02](../BACKLOG.md) needs that to make sense of the keys.

**Asked of backups (M3-02):** a restore has to take the longest list of all groups, check that every other one is its beginning, and bring the shorter ones forward. A shorter list in the first group would otherwise block all creations. Once there is deletion, a group that is brought forward also has to drop the data of what the longer list no longer has.

## What it changes, and how hard that is

| Part | Change | Size | Risk |
| --- | --- | --- | --- |
| Map | Without boundaries, and the command that makes it | Small | Low |
| Commands in the log, stored keys, identity of voters and images | A collection in each, one new version. The versions before can go, because nothing was released | Medium | **High:** every durable format changes once more. The crash and power loss tests have to run again |
| Check of ownership | From one fixed range for a group to a list that grows. It moves from reading a command to applying it. The checks of the log before a start and in a rebuild have to carry the list along | Medium | **High** |
| Catalog and creation | New: the list, its way to all groups, going on after a crash | Medium | **Medium to high:** the first step in HisarDB that spans several groups and must complete |
| Scans over several groups | The groups come from the definition and not from the map. The protocol of ADR 0013 stays | Small | Low |
| Install, replacement, founding | The catalog is part of the state and moves with it. After an install a group has to take its number from the new state | Small | Medium. Each needs a test with a creation in progress |
| Limits of space and of the log | The allowance for changes, in every place that plans the space for a restart | Medium | **High:** a mistake keeps a voter from starting |
| Status of a node | Which kinds of changes it understands, for upgrades | Small | Low |
| Client library | Looks up names, finds groups, builds requests | Medium | Low |
| Tests | Of 222 files in the server, 39 build a Put for the log directly and 41 send one. More than half of the 86 that use a voter have a cluster without a map, a mode that only tests have. It goes: they get a map with one group and one collection | **Large,** mostly simple | Low |

**What stays hard to live with:**

- **Collections are not isolated.** They share the log, the memtables, the disk and the 65,536 kept outcomes of a group. One busy collection slows the others, and can use up the outcomes: then other collections get `RETRY_CAPACITY_EXHAUSTED`.
- **A group takes about 1,000 mutations a second** because of these outcomes ([measured earlier](../research/2026-12-18-state-machine-sync.md)). An ordered collection with one range cannot get more than that. It is so for each range today, but collections with one range make it visible.
- **Bad boundaries stay for ever.** But now only one collection has to be copied, inside the same cluster, and not the whole cluster.
- **Keys that grow in order** still go to the last range of an ordered collection.
- **Any client with a certificate can create collections,** because clients have no rights of their own yet. Without deletion, a faulty client can use up all 1,000 for good.
- **More will be asked for:** quotas, rights, expiry times and settings for each collection. None of it is part of this decision.

## Deletion

### In the first release

| Work | Why |
| --- | --- |
| A change `delete` in the same list | Small. The order and the going on are there already |
| Writes that arrive late | A write that was admitted before can be applied after the deletion. It must then have no effect. Today that case stops the process, so an invariant gets an exception. The rule is clear: an ID up to the last number that does not exist was deleted; a higher one is still an error |
| Giving the space back | Moderate work. It has to wait for open scans and fit the limits of our own compaction. See the measurement below |
| Scans that are open | They read their snapshot to its end or are ended. While they run, no space comes back |
| Full disks | Deleting is what an operator does when space is short, so it has to work there. A creation that waits in front of it must not block it. The space counts only after the next checkpoint. Creating and deleting in turn would also write log without end there, so the changes since the last checkpoint need a limit |
| Protection from mistakes | One call destroys a whole collection, and every client with a certificate could make it. It belongs to a command for operators, not to the client API |
| Tests | Each step with crashes, power loss, full disks and a replacement in progress |

**Measured** ([probe](../../scripts/research/DeleteCollectionProbe.java), RocksDB 9.10.0 without HisarDB, one of three collections with 190 MB each, one run for each way on a Mac). One range deletion took about 0.15 ms, an open snapshot still read all rows, and a neighbor was scanned as fast as before. The space came back like this:

| Way | Freed |
| --- | --- |
| Nothing but waiting 5 s after the snapshot closed | 0 |
| An ordinary compaction after the snapshot closed | All 190 MB, in 0.5 s |
| Removing the tables that hold nothing else, after the snapshot closed | 135 MB in 22 ms. Nothing if the collections are small and share all tables (ten with 54 MB each) |
| An ordinary compaction **while the snapshot is open,** and another one afterwards | **Nothing.** The mark of the deletion then lies in the last level, and only a forced compaction of that level freed the space |

The last row is the trap: RocksDB may compact at any time, also during a scan, and our [bounded compaction](0009-checkpoint-off-the-apply-path.md) never starts in the last level. So the server has to remember what it still has to free.

### Added later

The same work, plus one thing: all nodes have to know the new change before the first one is made. A rolling upgrade needs such a gate for every new command anyway (M3-02).

**It stays that cheap only if these six rules hold from the first release:**

1. The ID is the number of the change that created the collection, and requests carry the ID and the incarnation, not the name. Otherwise an old client could reach a new collection with an old name.
2. Changes are numbered, and a group takes them only in order. Otherwise a late creation could bring a deleted collection back. The model shows this.
3. Clients handle `COLLECTION_UNKNOWN` from the start: they ask the first group, and try again only if the collection exists.
4. A node says which kinds of changes it understands, and a kind is used only when all nodes that hold voters understand it. A node that meets an unknown kind stops, and without this check two old nodes of three would stop the cluster.
5. Changes of the catalog pass the limits of space, within the allowance.
6. A group stores the definitions that exist, the number of the last change, and the digest of each change (32 bytes). The first group also keeps the last change as a whole until it is complete, or a deletion could not be sent again after a crash. Older changes are not needed: every group has all but the last one. So a deletion gives its place back, and the limits count only what exists.

**My view: later.** Deleting is less hard than I first thought: an ordinary compaction frees the space if it comes at the right moment. But it brings an exception to an invariant, a duty that has to survive restarts, and tests with full disks, and nothing about it gets more expensive by waiting. Until then an application can delete the keys of a collection, also of a hashed one. Its name and one of the 1,000 places stay taken.

**This would change my view:** applications that create collections all the time, for example one for each customer or each day. They need deletion from the first day.

## Alternatives

### For the whole model

| | A. One form for each cluster (M3-12) | B. Collections, created at runtime (this draft) | C. Collections named at the founding | D. Prefixes that applications agree on |
| --- | --- | --- | --- | --- |
| Ordered and hashed data in one cluster | No | Yes | Yes | By convention |
| Boundaries are needed | At the founding, for all data | When a collection is created | At the founding | At the founding |
| A wrong choice | New cluster | New collection | New cluster | New cluster |
| Small ordered data in one consistent scan without `OpenScan` | Only inside a range of the cluster | Yes, with one range | Yes, with one range | Only inside a range |
| A key in the wrong form | Refused by the nodes | Cannot happen, the nodes build it | Cannot happen | Not noticed |
| New states that can fail | None | A creation in progress | None | None |
| Bytes for each key | 0 or 4 | 4 or 8 | 4 or 8 | Any |
| Durable formats change | Map | Map, log, store | Map, log, store | No |
| Work | Small | Large | Medium | None |

**A** is cheaper and has no new way to fail. Its weakness is that somebody has to know the kind and the boundaries of all data before the first write, for good. That is the decision that people get wrong most easily.

**C** has the same formats as B without the creation at runtime. **It is the way out if the first release must come sooner:** the founding writes the first changes of the list into every group, and the creation can be added later without changing a stored byte. The definitions must not be put into the map for that. I do not recommend starting with it, because creating is not the largest part of the work.

### For the place of the catalog

| | First data group, copies in all (proposed) | A Raft group of its own | Spread over the groups by name | Deployment files or Kubernetes |
| --- | --- | --- | --- | --- |
| Can be lost alone | No | Yes, so it needs a rebuild | No | Yes |
| Cost at rest | None | One more voter on three nodes | None | None |
| Creating needs | All groups | All groups, and the catalog group | All groups for hashed collections | A new deployment |
| Weakness | One busy group also decides about collections | A kind of group that founding, status and replacement must know | Unique IDs and a full list need all groups | Not at runtime from a client |

A group of its own would help only if collections could be created while a data group is down. A hashed collection needs all data groups, so it cannot.

### For the place of the data

- **A column family for each collection** makes deletion easy. But each one has its own memtable: 1,000 collections in 12 groups are 12,000 of them on a node, and the oldest one keeps the write-ahead log alive.
- **The collection's name in the key** instead of an ID costs more bytes and makes it impossible to use a name again safely.
- **Only the groups that hold data know the collection.** Then small collections could be created while another group is down. But a late message could bring back a deleted collection, unless each group kept a record of each deleted one, and no single group would know all collections.

## The first release and M3-06

**Before the first release: yes.** The API and the stored key are the two things that cannot change afterwards without keeping both. Without collections in the first release, every later version would have keys without one, and the second API that you want to avoid. Before the release the old formats can simply go.

**Against it** speaks that the release comes later, and that durable formats that have passed many crash tests change again. I think that is worth it once, and only now. To keep it small: no deletion, no settings for collections, and no catalog group.

**M3-06:**

- The protocol that it measures works on groups and stays. Four more bytes in a key will hardly show, but that is an expectation and not a measurement.
- **The whole measurement should run after this change,** because its numbers are to describe the release.
- **A short run of the present build should come first,** as soon as there are machines. It asks two things that do not depend on collections: whether a snapshot over 12 groups stays below 500 ms at half of the write capacity, and how fast the cluster recovers when the node of a coordinator dies. It would be our first test in a real network. If it fails, we want to know before four large steps are built on top. The price is that you arrange machines twice.
- The whole measurement gets new questions: the number of groups (12 and 16, and 48 if there is time), a hashed collection next to an ordered one, 1,000 collections, and the time to create one while the cluster is under load.
- **`OpenScan` gets less important for daily use, but not for all.** Partitions and ordered collections with one range can be scanned in one view without it. A consistent copy of a large collection still needs it, or a pause of the writes.

## How we would check it

1. The model above, and the same steps against the real classes.
2. Creation with a kill, a power loss and a change of the leader at every step. A confirmed collection is known in every group, and one that is not complete is never reported as complete.
3. Histories of clients over several collections with the same keys, while nodes fail: no key and no retry of one collection shows in another, also at the bounds of the IDs.
4. A voter is replaced, a follower installs an image and a node is away for a long time while collections are created.
5. Every row of the table about the catalog, above all the first group without a majority and a group with a full disk.
6. Test vectors for the hash and the group in Java 17 and in one more language.
7. An independent review of the code. The review of this draft read the code but ran nothing with Ratis, disks or power loss. It did not check the protocol of ADR 0013 against collections beyond the routing. The memory and time that 1,000 collections need are not measured.

## Order of the work, if accepted

0. The short run of M3-06 on the present build, as soon as there are machines. The other steps do not wait for it. If it fails, `OpenScan` changes and with it consistent copies, but not the formats.
1. Map, log and store formats, with the check for each collection.
2. The API, scans and the client library.
3. The catalog and the creation.
4. Failure tests and disk faults, then `hisardb map create` and the documentation.
5. The whole M3-06.

M3-09 (replacement by operators) does not depend on it. M3-01 (the package) needs only the number of groups, and should follow step 1.

## What the maintainer decides

Accepted on December 31, 2026: 1, 4 and 5. Open: 2 and 3, see [the alternative](../research/2026-12-31-collections-on-demand.md#what-the-maintainer-decides).

1. This model before the first release, instead of one form for each cluster.
2. The catalog in the first data group, with a copy in every group.
3. The exception from the limits of ADR 0006 and ADR 0009 for changes of the catalog, with the allowance, and the check of the log that carries the list along.
4. Deletion after the first release, with the six rules from the start.
5. The whole M3-06 after this change, and a short run of the present build before it.
