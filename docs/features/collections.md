# Collections

A cluster is founded with a fixed number of data groups. Programs create **collections** while it runs, and all collections share the groups. Every key belongs to a collection. The decisions are in [ADR 0016](../adr/0016-collections.md), and those about the Java library in [ADR 0017](../adr/0017-java-client.md).

## The two kinds

| | `ordered` | `hashed` |
| --- | --- | --- |
| A key is | One value of 1 to 1,024 bytes | A partition key of at least 1 byte and a sort key, which may be empty. Together 1,024 bytes at most |
| Where it lies | In ranges whose bounds you give at the creation | The hash of the partition key decides |
| In order are | All keys | The keys inside a partition |
| A scan reads | Any interval of keys | An interval inside a partition, or the whole collection |

**The kind, the bounds and the name never change,** and a collection cannot be deleted yet. A cluster holds 1,000 at most, with 64 KiB for the definition of one and 4 MiB for all. Collections are not isolated from each other: they share the log, the memory and the disk of a group.

## In Java

The module `hisardb-client` needs Java 17 or later and no other library: its jar brings its own Protobuf and gRPC, which do not meet those of your program. [Connecting a client](connecting.md) explains the certificates.

```java
try (var cluster = HisarDbClient.open(Map.of("node-a", "a.example:7500", "node-b", "b.example:7500"), tls, incarnation)) {
    var limit = Duration.ofSeconds(10);

    var orders = cluster.createOrdered("orders", List.of(Bytes.utf8("m")), limit);
    orders.put(Key.of(Bytes.utf8("a-17")), Bytes.utf8("two shirts"), limit);

    var users = cluster.createHashed("users", limit);
    Optional<Bytes> name = users.get(Key.of(Bytes.utf8("user-5"), Bytes.utf8("name")), limit);

    try (var rows = users.scan(ScanRange.partition(Bytes.utf8("user-5")).prefix(Bytes.utf8("order-")), limit)) {
        while (rows.hasNext()) {
            Row row = rows.next();
        }
    }
}
```

- `incarnation` is the 16 bytes that the keyspace map of the cluster has. The nodes refuse a request for another cluster.
- **Creating is safe to repeat.** With the same name and the same definition it returns the collection that exists. With another definition it fails with `COLLECTION_EXISTS`.
- The library computes the group of a key, finds its leader and asks again until the time that you give is over. A write keeps its identity, so it happens once at most.
- **If a write fails, look at `outcomeUnknown()`.** If it is true, the write may have happened or may still happen. It covers every time that the same object was sent, also by other threads. For a creation it covers only that call. To be able to go on, make the write with `newPut` or `newDelete` and give the same object to `send` again. That works for 60 seconds after it was made.
- `reason()` has the last reason that a node gave, for programs, or the name of the gRPC status if none gave one.

### Scans

| Range | Reads |
| --- | --- |
| `ScanRange.all()` | The whole collection. An ordered one comes in the order of its keys. A hashed one comes partition by partition, in no useful order of the partitions |
| `ScanRange.all().from(a).to(b)` | An ordered collection from `a` to before `b` |
| `ScanRange.partition(p)` | One partition of a hashed collection. `from`, `to` and `prefix` are then about sort keys |
| `.prefix(x)` | Keys that begin with `x` |
| `.pageRows(n)` | How many rows are fetched at once, 1,000 if you say nothing |

- **All rows are from one moment,** which lies between the first `hasNext()` and its answer. Writes after it do not appear.
- **A range over several groups needs `OpenScan`, which is off by default** until it has been measured on real machines ([M3-06](../BACKLOG.md)). The scan fails with `SNAPSHOTS_DISABLED` then. That concerns a whole hashed collection, and an interval that reaches over a bound of an ordered one. The library does not read the groups one after another in its place, because the rows would be from several moments.
- If a group gets another leader, a node dies, or a limit ends the scan, it fails with `SCAN_RESTART_REQUIRED`. Drop the rows that you have and scan again. If that happens before the first row, the scan begins again by itself.
- The time that you give limits each wait for rows. The nodes end a scan after 10 minutes, whatever its reader does.
- Close a scan that you do not read to the end. It holds old versions of rows on the nodes.

### In your program

- Close the client when the program ends. Everything that waits then fails with `CLIENT_CLOSED`.
- The embedded Netty uses native code for TLS. Java 24 and later print a warning about that unless the program starts with `--enable-native-access=ALL-UNNAMED`, or with the name of the module, `io.github.hisardb.client`.
- The library connects to the nodes directly, also if the program has a proxy for the web.
- It writes its log with `System.Logger`. The embedded Netty uses SLF4J or Log4j if the program has them.

## In another language

Use the stubs of [collections.proto](../../protocol/src/main/proto/hisardb/v1/collections.proto) and [point.proto](../../protocol/src/main/proto/hisardb/v1/point.proto).

1. Create or describe the collection. Only the leader of group 0 answers. Keep the answer: it never changes.
2. Compute the group of each key as `point.proto` says, and put its number into the request, with the ID of the collection and the incarnation of the cluster. The same holds for a `Scan`: its range has to lie in the group that it names. `OpenScan` names none, and any node takes it.
3. Ask any node. `UNAVAILABLE` with the trailer `hisardb-leader` names the node to ask instead.
4. After `COLLECTION_UNKNOWN` ask `DescribeCollection` with the ID before you give up. Only that answer is final.

[Vectors](../../scripts/research/partition_keys.py) for the hash exist, and tests in a second language come with [M3-17](../BACKLOG.md).

## When nodes are away

A group learns a collection with the first request for it, from any copy that it reaches, and keeps it in its own log. After that it needs no other group. Only `OpenScan` makes no group learn anything: one that does not know the collection has no rows of it.

| What happens | Existing collections | Creating |
| --- | --- | --- |
| Group 0 has no majority | The other groups go on. One that never had a request for a collection can still learn it from any copy left | Not possible |
| Another group has no majority | Only its own keys are not served | Goes on |
| A group is short of space | It refuses new values, and the first request for a collection that is new to it, also a read | Goes on, unless it is group 0 |
| No copy of a definition can be reached | A group that has used the collection goes on. Another one answers `COLLECTION_NOT_REACHED` | |

## Evidence

| What | Test |
| --- | --- |
| Creating, describing, listing, both kinds of key, equal keys in several collections, a write that is sent again | `CollectionApiIT` |
| Requests that are wrong: nothing is proposed and no group learns anything | `CollectionApiIT` |
| 100 first requests at once share one entry in the log | `CollectionApiIT` |
| Each row of the table above, and a first group that fell back to an older state | `CollectionApiIT` |
| A creation and a first request while the leader is cut off or its node is closed: before the definition is proposed, once it is committed, and once it is applied | `CollectionApiIT` |
| Six creators race for 25 names while the leader of group 0 changes: one collection for each name, and no gap in the numbers. Requests to another group go on meanwhile | `CollectionApiIT` |
| A new leader that has not applied a creation yet does not say that the collection does not exist | `CollectionApiIT` |
| A group that hangs with 200 first requests does not hold up a first request in another group on the same node | `CollectionApiIT` |
| The limit of 1,000 collections, and a definition for another number of groups | `CollectionApiIT` |
| What the library makes of refusals: when it asks again, and when the outcome stays unknown, also over several calls and threads | `HisarDbClientTest` |
| Creators and first requests while each of three node processes is killed once | `NodeProgramIT` |
| The client and the nodes compute the same group, for up to 65,536 groups | `GroupsTest` |
| A program with nothing but the jar of the library and Java 17, while certificates change | `NodeProgramIT` |
| Random ranges of two collections with the same keys against a model, in ordered ranges whose groups are in another order, in partitions, and as a whole | `CollectionScanIT` |
| A scan stays at its moment, also in a group that learns the collection meanwhile. Groups that never used it have no rows and learn nothing from `OpenScan` | `CollectionScanIT` |
| A group that knows another collection under the number gives no view | `CollectionScanIT`, `DefinitionsTest` |
| A change of the leader, a slow reader, a forgotten scan, a client that leaves, wrong requests | `CollectionScanIT` |
| A group that lost the definition but still has rows never passes for one without rows, neither at once nor after a restart | `CollectionScanIT` |
| Writes over several groups and scans of old and new collections have one order, while nodes die or stand still, the network is cut, voters move and a disk is lost | `SnapshotHistoryStormIT` |
| What the library makes of lost views, pages without an answer and `OpenScan` that is off | `HisarDbScanTest` |
| All rows of a collection after two voters were replaced and nodes restarted | `NodeProgramIT` |
| Get, Put and Delete of the same keys in many collections, also of two in one group, have one order for each collection and key, while collections are created and first used, nodes die or are cut off, voters move and a disk is lost. In the end each store holds its own rows and no other, each group has the definitions that it used, and every acknowledged collection is listed | `PlacementHistoryStormIT` |
| The same with a power loss at every kill, on volumes that drop what was not synced | `PlacementHistoryStormDiskFaultIT` |
| One mutation ID for the same key of two collections: both writes take effect | `CollectionApiIT` |

**What many collections cost:** compared with one, 1,000 took at most about 15 MiB of heap on each node and made a restart less than a second longer; requests were as fast as before ([measurement](../research/2026-12-31-many-collections.md), on one machine with four groups).
