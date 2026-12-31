# M3-12: partition keys and a map made from a number of ranges

**Status:** not taken. The maintainer chose collections instead ([ADR 0016](../adr/0016-collections.md), December 31, 2026), which use the hash and the test vectors of this note. The text is as it was proposed. Nothing of it is built. The [draft of ADR 0016](../adr/0016-collections.md) compares it with collections and recommends those.

**Question.** May a client hash a part of the key, so that load spreads while the database stays range-based? And may a new cluster make its [keyspace map](../adr/0012-placement-and-ownership.md) from the number of ranges alone? What has to be fixed before the first release?

## Recommendation

1. **A fixed form of the key, "hashed-v1",** made by the client: two bytes of a hash, the partition key, then a sort key. A partition stays in order and in one group.
2. **The map says which form the keys of the cluster have:** `ordered`, as today and by default, or `hashed-v1`. Nodes never change a key, but they refuse one that does not have the form.
3. **A command makes the map:** `hisardb map create` with the nodes, the number of ranges and the kind of keys. It writes an ordinary map file, so writing one by hand stays possible.
4. **The command never makes equal ranges without being told that the keys fit them.** The number alone is enough only with `hashed-v1`.
5. **Decide the form and the map entry before the first release.** Both are permanent for a cluster, and its boundaries are chosen when it is founded.

## Why equal ranges alone are not enough

Twelve equal ranges over the first two bytes, 120,000 keys ([`partition_keys.py`](../../scripts/research/partition_keys.py)):

| Keys as they are | Ranges with keys | Load of the busiest range |
| --- | --- | --- |
| Random bytes, such as a binary UUIDv4 | 12 of 12 | 8.4% |
| UUIDv4 as text | 2 of 12 | 62.6% |
| Lower-case letters | 2 of 12 | 61.5% |
| Decimal numbers as text | 1 of 12 | 100% |
| `user:<n>` | 1 of 12 | 100% |
| Numbers of 8 bytes | 1 of 12 | 100% |
| UUIDv7 | 1 of 12 | 100% |

Even would be 8.3%. So for most real keys the cluster would have one busy group and eleven idle ones, and nobody would notice at the start. With a hashed partition key:

| Partitions of equal load | Ranges with keys | Load of the busiest range, median and worst of 200 samples |
| --- | --- | --- |
| 1 | 1 of 12 | 100% |
| 12 | 8 of 12 | 25.0% and 41.7% |
| 100 | 12 of 12 | 13.0% and 19.0% |
| 1,000 | 12 of 12 | 9.8% and 11.5% |
| 10,000 | 12 of 12 | 8.8% and 9.2% |

**The hash spreads partitions, not the load inside one.** One busy partition still loads one group. An application then has to add a number to the partition key itself and read all these partitions, as [DynamoDB describes it](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-sharding.html).

## 1. Where the hash is made

| | A. By each application, as today | B. By our client, the nodes know nothing | C. By our client, and the map says so | D. By the nodes, with two key fields in the API |
| --- | --- | --- | --- | --- |
| Database stays range-based | Yes | Yes | Yes | Yes, but it has a second kind of key |
| Point API | Unchanged | Unchanged | Unchanged, one more error | New fields in each call |
| A client that uses another form, or none | Writes where others do not look, silently | The same | **Is refused at its first call** | Cannot happen |
| Client in another language | Invents its own | Has to match, and nobody checks | Has to match, and the nodes check it | Needs the hash all the same to find the group, because nodes do not forward |
| Work | None | Small | B, a new version of the map, a check for each call | Largest |

**Recommendation: C.** The mistake that matters is silent: two clients that disagree write the same record to two places. Only something that all clients share can show it. The check costs one hash, about 0.1 µs on an Apple M2 with the simple code of the experiment.

## 2. The form

```text
hashed-v1 = first 2 bytes of SHA-256(partition) | length of partition, 2 bytes, big-endian | partition | sort
```

- The partition key has at least 1 byte. The sort key may be empty. Together they have at most 1,020 bytes, because a key has at most 1,024.
- Both are bytes. How an application makes bytes of texts and numbers is its own matter. Numbers need big-endian order to sort, and texts need one Unicode normalization.
- **A scan inside a partition** is an ordinary scan from `hash | length | partition | from` to the same with `to`. The end of a whole partition is its first 4 + n bytes counted up by one, which always exists because the length never reaches `ffff`.
- **A partition is in one group** if no boundary has more than two bytes, as with a generated map. Its scan is then one of a single group: no `OpenScan` and no waiting for other groups. With other boundaries it is still correct.

| Choice | Taken | Others, and why not |
| --- | --- | --- |
| Hash | SHA-256, cut | **Murmur3 and xxHash** are faster, but nothing here needs that beside a replicated write, and standard libraries often lack them. Cassandra's Murmur3 has [a sign mistake that can never be corrected](https://github.com/apache/cassandra/blob/afbf83d68d22b5106082adc076b26606aa33b58d/src/java/org/apache/cassandra/utils/MurmurHash.java), and drivers have to repeat it. **CRC** has several variants with nearly the same name, which are easily mixed up. SHA-256 is in the API already, for mutations |
| Size | 2 bytes | 65,536 steps are enough for equal ranges: with 48 of them the largest is less than 0.1% larger than the smallest. YugabyteDB also has [two bytes](https://docs.yugabyte.com/latest/architecture/concepts/sharding) in front of the [hashed columns](https://github.com/yugabyte/yugabyte-db/blob/9de58892c20f3a4e0886c97237b40929c1329db7/src/yb/dockv/doc_key.h). More bytes only make each key longer |
| End of the partition key | Its length in front | An end mark with escapes keeps partitions in order among each other, which the hash destroys anyway |
| Version | In the map, not in the key | A byte in each key would not help: another version puts the record elsewhere, so a reader has to know the version before it looks |
| The partition key itself | In the key | Without it two partitions with the same hash would mix, and nobody could read it back |

**What a scan can no longer do:** go over several partitions in the order of their keys. A scan of everything still works and is one snapshot, but in the order of the hash. An ordered table that fits into one group can be one partition.

**What it does not protect against:** somebody who chooses partition keys on purpose can put them all into one group. That needs a secret in the hash, which all clients would have to share. Whoever has a certificate can already write everything.

**Changing it.** The form cannot change in a cluster. Another one is a new cluster and a copy, as with the boundaries today.

**Other languages** get the form in the specification with test vectors, and the nodes tell them at the first call whether they are right. Two programs, in Python and [in Java](../../scripts/research/PartitionKeys.java), gave the same five keys:

| Partition, hexadecimal | Sort, hexadecimal | Key, hexadecimal |
| --- | --- | --- |
| `757365722d31` | | `c6c20006757365722d31` |
| `757365722d31` | `323032362d31322d3331` | `c6c20006757365722d31323032362d31322d3331` |
| `00ff80` | `ff00` | `f742000300ff80ff00` |
| `6dc3bcc59f74657269` | `31` | `a61100096dc3bcc59f7465726931` |
| `61`, 1,000 times | `7a` | in the output of `partition_keys.py vectors` |

## 3. One form for the cluster, or several

| | One form for all keys | A form for each part of the key space |
| --- | --- | --- |
| Map | One word | Parts with a prefix, a form and a number of ranges of their own |
| Ordered and hashed data together | Two clusters, or ordered data as one partition | One cluster |
| Risk | Little | A hashed part shares one prefix, so its boundaries have to be inside it. More to get wrong at the founding |

**Recommendation: one form.** Parts can come later with another version of the map, as a prefix in front of the same form. It does not have to change for that.

## 4. How the map is made

| | A. A command writes the file | B. Each node derives the map from its configuration | C. `hisardb found` makes it and gives it to the nodes |
| --- | --- | --- | --- |
| What an operator does | Runs it once and deploys the file and its digest | Gives a number | Gives a number with the founding |
| Nodes, founding and digest | Unchanged | IDs have to be derived. A changed list of nodes makes another map, and no node starts | A node has to start and wait without a map |
| A mistake shows | In the file, before anything starts | When a node refuses | At the founding |

**Recommendation: A.** The file stays what everything else already trusts, and an operator can look at it or change it before the founding. The [chart of M3-01](../BACKLOG.md) can run the command, so that an installation only needs the number; how is part of that task.

```text
hisardb map create --nodes node-a,node-b,node-c --keys hashed-v1 --ranges 12 --output map.yaml
```

It draws the incarnation and the group IDs, spreads voters and preferred leaders evenly, and prints the digest. Without `--ranges` it takes four for each node, the 12 voters of [ADR 0012](../adr/0012-placement-and-ownership.md). It refuses more than 48 voters on a node and never overwrites a file.

`--keys` has to be given:

| Value | Form in the map | Boundaries |
| --- | --- | --- |
| `hashed-v1` | `hashed-v1` | Equal, from the number |
| `uniform-bytes`, `hex` | `ordered` | Equal over all bytes, or over hexadecimal digits. For keys that are already random. HBase has the [same two](https://github.com/apache/hbase/blob/bb83c56250596a77998bcc3ac2d731eb3f852526/hbase-server/src/main/java/org/apache/hadoop/hbase/util/RegionSplitter.java) |
| `sample:<file>` | `ordered` | Such that a file with typical keys, one on each line, spreads evenly. For ordered keys |

For ordered keys without a sample it says why a number is not enough and makes nothing. **Rejected:** equal ranges as the default with a warning. The table above shows what follows, and boundaries cannot be corrected later.

A sample helps only as long as new keys are spread like it. Keys that grow in order still go to the last range.

## What has to be decided when

| | Before the first release? | Why |
| --- | --- | --- |
| The form `hashed-v1` | **Yes** | A cluster that was founded with other boundaries cannot take it up later without a copy |
| The form in the map, and the check | **Yes** | The map and its digest are permanent, and without the check wrong keys are written silently |
| `hisardb map create` with `hashed-v1` | **Yes** | It is what makes an installation easy |
| `uniform-bytes`, `hex` and `sample` | No | The file can be written by hand |
| Several forms in a cluster | No | Another version of the map can add them |

If nothing of this is wanted before the first release, the database stays usable, and an application can spread its keys itself. The price is that its early clusters keep that form for good.

## What would be built

1. The map: version 2 with `keys`. Version 1 stays valid and means `ordered`.
2. Nodes refuse a Get, Put or Delete whose key does not have the form, with a typed error, before anything is proposed. Bounds of scans are free.
3. `hisardb-client`: `PartitionKey` makes keys and the bounds of a scan, and takes a key apart.
4. The specification with the vectors, and `hisardb map create`.

[ADR 0012](../adr/0012-placement-and-ownership.md) decisions 1 and 3 would get an amendment. That HisarDB never changes a key to spread load stays true for the database.

## Limits of this note

- The shares count keys of equal load. Real load is not equal, and nothing was measured on a cluster.
- 12 ranges only. The time for the hash comes from a loop on one Mac.
- What the other databases do was read in their documentation and source code, not tried.
