# How long a client may read the parts of a scan (M2-06)

**Date:** December 24, 2026. **Status:** the maintainer accepted the recommendation on December 24, 2026, with one condition: scans that follow each other must not put off the return to the preferred leader for ever. The rules that apply are in [ADR 0013](../adr/0013-cross-group-snapshot.md#how-long-a-client-may-read-m2-06). Larger pages wait until M2-02 is complete (M2-07).

**Question.** A scan over several groups pins all groups at one moment ([ADR 0013](../adr/0013-cross-group-snapshot.md)). All its parts must be read within 30 seconds of the pin, and nothing extends that time. How much can a client read in it? What does a longer time cost on the disk, and how can it be bounded?

## Answer

- **30 seconds are too short for a wide scan.** A client that reads the parts in key order, one after another, gets about 140 MB of small rows (100 B) or about 1 GB of 1 KiB rows, under writes and with a round trip of 10 ms. More groups do not add to that. Reading 12 parts at once gave 1.4 to 6 GB in total on one machine with 4 processors.
- **The disk cost follows the bytes written while a snapshot is pinned**, not the time as such. In the peak the tables grew by up to 2.5 times those bytes, on average by up to 1.6 times.
- **Recommendation:** a view ends 30 seconds after the last sign of its client instead of 30 seconds after the pin, and has two hard limits: 10 minutes from the pin, and a limit for the bytes written meanwhile. See [the recommendation](#recommendation).

## What a client can read in 30 seconds

`scripts/research/ScanReadRateProbe.java`, job `ScanViewTime` of the workflow `research-probe.yml`: three nodes and 12 groups in one process on a GitHub runner (Linux x86-64, 4 processors), real pages over gRPC with the largest page allowed. The kernel delays every packet, so client, leader and followers are all one round trip apart. The writers are 24 closed loops. Each cell ran for 8 seconds and is scaled to 30; the rate does not depend on the position in the scan. The numbers are the lowest and the highest of the samples: four for 100 B, three for 16 KiB, two for 1 KiB. Runs [51560679197](https://github.com/hisardb/hisardb/actions/runs/51560679197) and [51561720889](https://github.com/hisardb/hisardb/actions/runs/51561720889).

**Under writes, in MB for 30 seconds:**

| Value | Round trip | One part after another, in total | 12 parts at once, each | 12 parts at once, in total |
| --- | --- | --- | --- | --- |
| 100 B | 2 ms | 219–253 | 140–170 | 1,680–2,040 |
| 100 B | 10 ms | 138–148 | 120–136 | 1,440–1,640 |
| 1 KiB | 2 ms | 1,026–1,042 | 245–390 | 2,940–4,680 |
| 1 KiB | 10 ms | 834–1,078 | 451–499 | 5,410–5,990 |
| 16 KiB | 2 ms | 1,258–1,352 | 484–549 | 5,810–6,590 |
| 16 KiB | 10 ms | 1,110–1,594 | 355–422 | 4,260–5,060 |

- **Every page costs two round trips:** one to the client, and one to a follower for the marker that proves the leadership. With 10 ms a page therefore takes at least 20 ms, whatever is in it.
- **Small rows fill a page badly.** 1,024 rows of 100 B are 121 KB of the 2 MiB that a page may have.
- **Several parts at once** help as long as the nodes have processors left. Here all three nodes, the writers and the clients shared four, so real machines should do better in the last column and not much better in the third.

**With 16,384 rows in a page** (an experiment, 100 B, two samples; the page then has 1.9 MB):

| Load | Round trip 2 ms | Round trip 10 ms |
| --- | --- | --- |
| One part, no writers | 21–23 → 89–90 MB/s | 5.3 → 44 MB/s |
| One part, under writes | 7–8 → 12–14 MB/s | 4.6–4.9 → 17–19 MB/s |
| 12 parts, no writers, in total | 141–171 → 228–230 MB/s | 59–62 → 194–214 MB/s |
| 12 parts, under writes, in total | 56–68 → 63–83 MB/s | 48–55 → 99 MB/s |

Larger pages help most where the network is slow, and little where the processors are busy. They do not solve the question: four to eight times as much is still a limit that a growing group passes.

## What a longer time costs on the disk

`scripts/research/PinnedVersionsProbe.java`, the same workflow: one store with 512 MB of live data in values of 4 KiB, random overwrites at up to 80 MB/s, no Raft. A snapshot stays pinned while a given volume is written. "Sixteen" are snapshots at equal distances, as many scans that begin one after another. What a snapshot retains depends on this volume: 600 MB are 30 s at 20 MB/s or 10 minutes at 1 MB/s. Table files as a multiple of the live data, the range over the samples:

| Written while pinned | Snapshots | Mean | Peak |
| --- | --- | --- | --- |
| – | none | 1.8–1.9 | 2.7–2.9 |
| 0.25 × live data | one | 2.0–2.2 | 2.9–3.3 |
| 0.25 × | sixteen | 2.1–2.2 | 3.1–3.2 |
| 1 × | one | 2.3–2.7 | 3.0–3.6 |
| 1 × | sixteen | 2.8–3.2 | 3.6–4.6 |
| 4 × | one | 2.6–4.8 | 3.6–6.7 |
| 4 × | sixteen | 5.7–8.1 | 6.9–12.8 |

- Against the store without a snapshot, sixteen snapshots added up to **1.6 times** the written bytes on average and up to **2.5 times** in the peak.
- One snapshot needs at most one old version of each row. The store nevertheless grew by up to three times the live data, because compactions give space back late. The size of the live data is therefore no safe bound. The written bytes are.

**What this means for a node,** with the factor of 2.5 for the peak:

| Writes on the node | 30 s (today) | 5 minutes | 10 minutes |
| --- | --- | --- | --- |
| 5 MB/s | 0.4 GB | 3.8 GB | 7.5 GB |
| 20 MB/s | 1.5 GB | 15 GB | 30 GB |
| 60 MB/s | 4.5 GB | 45 GB | 90 GB |

A quiet node can afford 10 minutes easily. A busy one cannot on a small volume. A limit in time alone is therefore either too short for the one or too expensive for the other.

## Alternatives

| Alternative | For | Against |
| --- | --- | --- |
| Keep 30 s, read parts at once and buffer in the client | No change | The client needs memory for all parts but the first; a part of more than some 100 MB still does not fit |
| A longer fixed time, for example 5 minutes | Simple | A client that disappears costs the full time; no bound in bytes |
| Extend with each page that is read | No new call | In key order the later parts are not read yet and expire while the client reads the first |
| **Extend on any sign of the client, with a limit in time and in bytes** | Works for both orders; a client that disappears costs 30 s as today; the disk cost has a bound | One more call; a scan can end early on a busy node with a small volume |
| Extend without a limit | Any scan ends | One client can fill the volume |
| Continue on a newer snapshot | No long pins | Not one snapshot any more; against the promise of the product |
| Keep old versions with timestamps (MVCC) | Snapshots without pins; survives a leader change | Another storage format and a clock for all groups; the same disk cost |

Other systems use the same two mechanisms, as far as search excerpts of their documentation show (the pages were not read in full): TiDB keeps old versions for [10 minutes by default](https://docs.pingcap.com/tidb/dev/garbage-collection-overview/), waits for transactions that run longer, and limits that wait. HBase ends a scanner that shows no sign for a [minute by default](https://docs.cloudera.com/runtime/7.2.18/configuring-hbase/topics/hbase-scanner-heartbeat.html) and lets the client renew it.

## Recommendation

1. **A view ends 30 seconds after the last sign of its client.** Signs are a page of that part and a new call, `RenewScan`, which carries the tokens of the parts that wait for their turn. The client library sends it by itself. It commits nothing in Raft: the time only bounds resources, and the correctness of a page still comes from the marker of that page.
2. **At most 10 minutes from the pin**, configurable. That is 20 times what the tables above show: about 3 GB of small rows or 20 GB of 1 KiB rows in key order, and 29 to 130 GB with 12 parts at once.
3. **A limit in bytes for each node.** Only views older than 30 seconds are subject to it. The bytes written since the oldest of them, added over the groups of the node, may be 4% of the volume. With the factor of 2.5 that costs at most about 10% of the volume. Above it the node ends its oldest extended views until it fits again. On a volume of 1 TB that allows 10 minutes at up to 66 MB/s; on 100 GB at 60 MB/s it allows about 67 seconds.
4. **No extension without free space.** At the level Low (Puts are refused) the extended views end. At Critical all views end, as today.
5. **The first 30 seconds stay as they are.** The extension can only add to what a client has today. A scan that is ended early gets `SCAN_RESTART_REQUIRED` as today, with a detail that names the limit, so that a client does not simply try the same scan again.
6. **A handover to the preferred leader waits for extended views**, for at most their 10 minutes. It would end them for nothing. A handover at the debt bound, a crash and a restart still end them.

**What it does not solve.** A scan over several 100 GB does not fit into 10 minutes either, and a scan loses all its parts when one leader changes. The longer it runs, the likelier that is. Such exports need a way to continue after a leader change, which is not part of M2.

**Separately:** up to 16,384 rows in a page, with the 2 MiB and the 250 ms of a page unchanged. It makes scans of small rows up to eight times as fast on a slow network. Before it is changed, its effect on the Gets and Puts of the group has to be measured. The maintainer put it off until after M2-02.

**Checks if accepted** (M2-02c and M2-02d): a scan in key order over several groups that needs more than 30 seconds; a client that disappears; renewals that arrive late, twice or at a former leader; the limits of time, bytes and space, each with a client that keeps renewing; the peak of the table files under the byte limit on a real run; and a removed limit that a test must notice.

## Limits of the measurements

- All nodes, writers and clients shared one machine with 4 processors, so the totals are low and the shares of network and processor are not those of a real cluster. Real machines follow in M3-06.
- The rows came from memory. Reads from a cold disk are slower.
- In the cells with 16 KiB, 10 ms, 12 parts and writers, 14 and 24 requests failed in two of three samples; the machine was overloaded.
- The disk probe has one value size, evenly spread overwrites and one store without checkpoints. A published image that is replaced late retains tables on top, with or without a longer view.
- Not measured: Gets and Puts of a group while an old snapshot stays pinned, and the size of an image that contains old versions.
