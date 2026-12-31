# Collections

A cluster is founded with a fixed number of data groups. Programs create **collections** while it runs, and all collections share the groups. Every key belongs to a collection. The decisions are in [ADR 0016](../adr/0016-collections.md).

**Scans of collections do not exist yet.** They are the next task ([M3-15](../BACKLOG.md)). Until then a node answers Scan, OpenScan, RenewScan and CloseScan with `UNIMPLEMENTED`.

## The two kinds

| | `ordered` | `hashed` |
| --- | --- | --- |
| A key is | One value of 1 to 1,024 bytes | A partition key of at least 1 byte and a sort key, which may be empty. Together 1,024 bytes at most |
| Where it lies | In ranges whose bounds you give at the creation | The hash of the partition key decides |
| In order are | All keys | The keys inside a partition |

**The kind, the bounds and the name never change,** and a collection cannot be deleted yet. A cluster holds 1,000 at most, with 64 KiB for the definition of one and 4 MiB for all. Collections are not isolated from each other: they share the log, the memory and the disk of a group.

## In Java

The module `hisardb-client` needs Java 17 or later. [Connecting a client](connecting.md) explains the certificates.

```java
try (var nodes = new NodeChannels(Map.of("node-a", "a.example:7500", "node-b", "b.example:7500"), tls)) {
    var cluster = new HisarDbClient(nodes, incarnation);
    var limit = Duration.ofSeconds(10);

    var orders = cluster.createOrdered("orders", List.of(ByteString.copyFromUtf8("m")), limit);
    orders.put(Key.of(ByteString.copyFromUtf8("a-17")), value, limit);

    var users = cluster.createHashed("users", limit);
    Optional<ByteString> name = users.get(Key.of(ByteString.copyFromUtf8("user-5"), ByteString.copyFromUtf8("name")), limit);
}
```

- `incarnation` is the 16 bytes that the keyspace map of the cluster has. The nodes refuse a request for another cluster.
- **Creating is safe to repeat.** With the same name and the same definition it returns the collection that exists. With another definition it fails with `COLLECTION_EXISTS`.
- The library computes the group of a key, finds its leader and asks again until the time that you give is over. A write keeps its identity, so it happens once at most.
- **If a write fails, look at `outcomeUnknown()`.** If it is true, the write may have happened or may still happen. It covers every time that the same object was sent, also by other threads. For a creation it covers only that call. To be able to go on, make the write with `newPut` or `newDelete` and give the same object to `send` again. That works for 60 seconds after it was made.
- `reason()` has the reason of the last node, for programs.

## In another language

Use the stubs of [collections.proto](../../protocol/src/main/proto/hisardb/v1/collections.proto) and [point.proto](../../protocol/src/main/proto/hisardb/v1/point.proto).

1. Create or describe the collection. Only the leader of group 0 answers. Keep the answer: it never changes.
2. Compute the group of each key as `point.proto` says, and put its number into the request, with the ID of the collection and the incarnation of the cluster.
3. Ask any node. `UNAVAILABLE` with the trailer `hisardb-leader` names the node to ask instead.
4. After `COLLECTION_UNKNOWN` ask `DescribeCollection` with the ID before you give up. Only that answer is final.

[Vectors](../../scripts/research/partition_keys.py) for the hash exist, and tests in a second language come with [M3-17](../BACKLOG.md).

## When nodes are away

A group learns a collection with the first request for it, from any copy that it reaches, and keeps it in its own log. After that it needs no other group.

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
| The library in a program with Java 17, while certificates change | `NodeProgramIT` |

**Not covered yet:** a power loss at each step, histories over several collections with faults, and the memory for 1,000 collections ([M3-16](../BACKLOG.md)).
