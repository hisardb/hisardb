# Bounding the memory of the Raft logs of a node (M1-52)

**Question.** A node with many groups and small values fills its heap with the positions of log entries, until long collections cost its leaders their terms. Which bound keeps the heap level, and what does it cost?

**Answer.** Count the entries that a checkpoint could remove, over all voters of the process. Above a limit, ask voters for a checkpoint, only as many as needed, first those that hold many entries for a long time. The limit is 1,000,000 entries, a starting value that M3-06 looks at again with large stores. With 12 groups of small values and the final code it kept the live heap at 460 to 530 MB in the median of each phase, where today it reached 1.3 GB and kept growing. The throughput at full speed did not change beyond the noise: 5% higher in the median of this run, 3 to 5% lower in two earlier ones.

## Where the memory goes

Ratis keeps a record for every entry of a log, whether or not the entry itself is in memory. M2-02e measured about 42 MB, plus 296 bytes for each entry in memory, plus 161 bytes for each entry still in the log on disk. The log is cut only after a checkpoint, by default after 400,000 entries **of one group**. Twelve groups may therefore hold 4.8 million entries. The open segment, up to 32 MiB on disk, always stays in memory.

## Alternatives

| Alternative | Why not, or why |
| --- | --- |
| A smaller trigger for each group (50,000 entries) | A single busy group would take eight times as many checkpoints, although there is room |
| **A limit for the whole process** | Chosen. Few groups, or few busy ones, keep today's spacing, once the idle ones have given their room back |
| A compact index in the log segments of Ratis | Removes most of the 161 bytes and needs no more checkpoints, but it is another patch of Ratis. Worth another look if the limit proves too tight |
| A preservation window after a checkpoint | Fewer installs after a short absence, but it holds the memory that the limit is there to free. Ratis counts it in entries, so with large values it could fill the disk |

**Who is asked.** Three rules were built, one after the other:

1. Every voter above an equal share. Groups with the same load then ask all at once.
2. The voters with the most entries, until their entries cover the excess. The checkpoints spread out. But the independent review showed that a group which went idle with fewer entries than the busy one would never give its room back. In its model of 48 groups of which one stays busy, that one took a checkpoint every 56,000 entries for good, against 400,000 without a limit.
3. The voters with the highest product of entries and time since their last base, until their entries cover the excess. This is the rule now. It needs close to the fewest checkpoints for a given limit (within 3% in small models of the review), if every group writes at a steady rate and a checkpoint costs the same for each. In the same situation the busy group gets the room back step by step. In a model of the review its checkpoints first cover 70,000 entries and reach 400,000, its own trigger, after about 11 minutes. From then on the limit does not add any (`LogEntriesTest`).

A voter whose checkpoint is late or fails still counts with what it holds, so the others are not asked in its place until they need more than the limit leaves them.

The segment size also follows the share of the log cache now: a quarter of it, between 4 and 32 MiB. The default log cache falls from 512 to 256 MiB.

## Measurement

`SnapshotAcceptanceProbe` in the mode `memory`: 12 groups on three nodes in processes of their own, a modeled network with a round trip of 2 ms and a modeled disk of 500 µs for each node, a heap of 2 GiB, Puts of 128 bytes over 100,000 keys for each group, on GitHub runners with four processors for everything. Each run has three machines, and every machine runs all three variants in another order: about 20 minutes of writes each. The probe is on the branch `probe-m1-52` and comes to `main` with M2-02e.

- **Run 1** ([51655291703](https://github.com/hisardb/hisardb/actions/runs/51655291703), commit `20371f3`): the first rule. Log cache: 128 MiB for "none" and 250,000, 256 MiB for 1,000,000.
- **Run 2** ([51656014013](https://github.com/hisardb/hisardb/actions/runs/51656014013), commit `03b69d2`): the second rule. Log cache: 512 MiB for "none", which is today's behavior, and 128 MiB for the two limits.
- **Run 3** ([51668421988](https://github.com/hisardb/hisardb/actions/runs/51668421988), commit `b8fe13a`): the **final code**, with the third rule and the segment size that follows the cache. Log cache: 512 MiB for "none" and the proposed 256 MiB for the limits, here 1,000,000 and 500,000.

Only run 3 measures what is proposed. Runs 1 and 2 used earlier rules, and other sizes of the cache and of the segments; they show how far the result depends on them.

The heap is that of one node after a full collection. Medians of the three machines, with the lowest and highest in brackets. Run 3:

| | No limit | **1,000,000** | 500,000 |
| --- | --- | --- | --- |
| Live heap at the end, MB | 1,309 [1,161–1,587] | **531 [503–593]** | 356 [355–368] |
| Most entries of a node at the end, thousands | 3,729 | **997** | 502 |
| Full collections because the heap was full, among the four longest pauses of each node, all machines | 20 | **2** | 4 |
| Longest pause of a machine, s | 4.8 [2.9–5.0] | **0.7 [0.7–0.9]** | 0.6 [0.6–0.8] |
| Puts per second at full speed | 2,431 [2,310–2,690] | **2,552 [2,413–2,672]** | 2,355 [2,234–2,600] |
| Longest Put at full speed, ms | 321 [298–1,810] | **957 [956–1,251]** | 483 [380–1,235] |
| p99 of a Put at 1,200 per second, ms | 114 [23–4,273] | **75 [28–88]** | 29 [22–58] |
| Start of a node after 20 s away, s | 52 [39–58] | **35 [28–40]** | 26 [19–35] |
| Groups that needed an install, of 144 returns | 0 | **2** | 7 |

Runs 1 and 2:

| | Run | No limit | 1,000,000 | 250,000 |
| --- | --- | --- | --- | --- |
| Live heap at the end, MB | 1 | 806 [797–977] | 539 [469–541] | 216 [206–217] |
| | 2 | 1,114 [1,077–1,555] | 374 [324–383] | 243 [211–247] |
| Most entries of a node at the end, thousands | 1 | 3,327 | 852 | 251 |
| | 2 | 3,046 | 974 | 252 |
| Full collections because the heap was full, among the four longest pauses of each node, all machines | 1 | 20 | 2 | 3 |
| | 2 | 19 | 1 | 2 |
| Longest pause of a machine, s | 1 | 3.4 [2.9–3.6] | 0.7 [0.6–1.6] | 1.1 [0.8–4.2] |
| | 2 | 3.4 [3.3–3.9] | 1.2 [0.6–1.7] | 0.7 [0.7–1.0] |
| Puts per second at full speed | 1 | 2,278 [2,257–2,491] | 2,172 [2,095–2,435] | 2,148 [1,959–2,348] |
| | 2 | 2,029 [1,736–2,451] | 1,969 [1,744–2,272] | 1,827 [1,440–1,942] |
| Longest Put at full speed, ms | 1 | 344 [321–2,594] | 2,465 [2,360–3,188] | 1,267 [757–1,507] |
| | 2 | 509 [369–1,458] | 442 [323–603] | 681 [487–683] |
| Start of a node after 20 s away, s | 1 | 54 [46–58] | 38 [30–50] | 25 [15–30] |
| | 2 | 57 [39–70] | 46 [30–61] | 32 [23–44] |
| Groups that needed an install, of 144 returns | 1 | 0 | 8 | 25 |
| | 2 | 0 | 3 | 22 |

"Of 144 returns" are 12 groups, two absences of 20 s and two of 60 s, and three machines.

**What it shows**

- The entries stay at the limit, and the heap stays level with them.
- Collections because of a full heap become rare. They also come right after a restart without a limit, when the node replays the log. The limit does not remove long pauses altogether.
- A restart is faster, because there is less log to replay.
- The first rule had long Puts at full speed when many groups took their checkpoints together. They did not appear with the second rule, but in run 2 the machines hardly reached the limit of 1,000,000 in that phase, so only the variant with 250,000 tests it there.
- The price is an install where a node could have caught up from the log. With 250,000 entries that happened in about one of six returns, with 500,000 in one of 20, and with 1,000,000 in 13 of 432 over the three runs.
- Throughput at 1,000,000 was 5% and 3% lower in runs 1 and 2 and 5% higher in run 3. The ranges overlap each time, so no loss is shown. At 250,000 it was 6 to 10% lower.
- The longest Put at full speed was higher with the limit in run 3, about 1 s against 0.3 s in the median. In run 2 it was not. The checkpoints that the limit adds in this phase are the likely reason; that was not checked.

**Smaller segments with large values.** Closing a segment and starting the next one costs several syncs, so the review asked for this. Every group writes at full speed, 60,000 Puts of 128 bytes, 1,000 of 100 KB or 150 of 1 MB in all. Three machines, three rounds of each segment size on every machine in a changing order ([run 51667655957](https://github.com/hisardb/hisardb/actions/runs/51667655957)). Puts per second, the median of nine rounds, and in brackets the median difference from 32 MiB in the same round:

| Value | 32 MiB | 4 MiB | 1 MiB |
| --- | --- | --- | --- |
| 128 bytes | 2,006 | 1,992 (−4.3%) | 1,824 (−3.1%) |
| 100 KB | 325 | 325 (−2.9%) | 311 (−3.1%) |
| 1 MB | 55 | 55 (−2.8%) | 52 (−3.9%) |

Smaller segments cost 3 to 4% at most in the median. Single rounds differ by −26% to +61%, so even the sign is not certain. The p99 of 4 MiB is not worse than with 32 MiB beyond that noise. 4 MiB is what a node with 48 voters gets; this run had 12.

**What it does not show**

- **Large stores.** A group held at most 100,000 keys, about 15 MB. An install and a checkpoint of a large store cost more.
- **A node that returns.** In every variant, today's included, some Puts waited for more than 20 s while a node came back. All three nodes and the clients share four processors here, and the node that starts replays at full speed. The limit does not cause it and does not remove it. M2-02e has to look at it with its unmet limits.
- "Caught up" means that every group is within 200 entries of another node at one moment. Under load that can be missed by chance, so these times are not in the table.
- **What the limit does not count.** Entries that are committed and not applied yet, because a checkpoint cannot remove them (M1-66). And up to about two segments of each voter, the open one and the one with the base, because Ratis removes only whole closed segments. With the default sizes that is up to about 128 MiB of log with 12 voters and 384 MiB with 48.

## The replies that Ratis kept (M1-65, December 29, 2026)

The log is not the only thing in Ratis that grows with the writes. Ratis 3.2.1 keeps the reply of every write in a cache (`RetryCacheImpl`), on every voter, for 60 seconds and without a limit on their number. About half a KiB each, that was most of the heap in the [memory measurement of M2-11](2026-12-29-follower-catch-up.md#the-memory-of-the-leader).

**Why nothing needs them.** The cache lets a client send the same call again and get the first answer. The answer of a write itself comes from another place, the pending requests. A HisarDB node gives every submission a new call ID, under a client ID that is random for each node object, and never sends one again. A client of HisarDB that repeats a mutation is recognized by the store, by the mutation ID, also after a restart and on another leader. An independent review of the paths in Ratis (a leader that is not ready, a truncated entry, a step-down, an install, a restart) found none in which a missing entry changes a result.

**The change.** `raft.server.retrycache.expirytime` is 0. Guava then keeps nothing. No patch of Ratis is needed, and voters with the old and the new setting can be in one group, because the cache is never sent or stored. In a test in one JVM, 16 threads made 8 million calls in 4.9 s and none got the entry of another.

**The same load as before**: four groups, values of 100 bytes, one node away and then catching up, about 1.4 million entries in the logs, Linux runner, run [52524478706](https://github.com/hisardb/hisardb/actions/runs/52524478706):

| Replies kept | Heap limit | Heap, most | Resident, most | Puts refused because the leader had lost its leadership |
| --- | --- | --- | --- | --- |
| 60 s | 800 MiB | 799 MiB used | 1,351 MiB | 8,000 |
| none | 800 MiB | 629 MiB used | 1,217 MiB | 0 |
| none | 512 MiB | 506 MiB used | 1,016 MiB | 0 |
| none | 1 GiB | 335 MiB live | 1,161 MiB | 0 |

"Used" includes garbage, "live" is after a full collection. With 60 seconds the live heap was 730 and 808 MiB in two runs. One run for each row; the first row repeats what an earlier run had shown (12,000 Puts).

`RepliesAreNotKeptIT` finds no reply on any voter after 200 writes, and again after a restart. Without the change it finds 203.

**What was still without a limit (M1-66).** Ratis also holds each entry in memory, with its value, from the append until it is applied (`TransactionManager`). On a leader the pending requests are limited. On a follower whose apply stands still or is slower than the writes nothing limits it, because the other two voters go on. [`UnappliedMemoryProbeIT`](../../scripts/research/UnappliedMemoryProbeIT.java) held the apply of one follower while 400 values of 1 MB were written. All 400 entries stayed in memory, and the heap of the process with all three voters rose from 335 MiB after the first 100 to 600 MiB. It fell to 312 MiB when the follower had applied them.

## What a follower has not applied (M1-66, December 29, 2026)

**The values.** [`UnappliedMemoryProbeIT`](../../scripts/research/UnappliedMemoryProbeIT.java) holds the apply of one follower while the group writes 400 values of 1 MB. The heap of the process with all three voters, after a full collection, one run each, side by side on the same machine:

| Not applied by the follower | As before | No context at the append |
| --- | --- | --- |
| 100 MB | 335 MiB | 335 MiB |
| 200 MB | 437 MiB | 437 MiB |
| 300 MB | 539 MiB | 440 MiB |
| 400 MB | 639 MiB | 442 MiB |
| all applied afterwards | 248 MiB | 247 MiB |

What stays is the cache of the log, which has a limit. The follower then reads what it applies from its log on disk.

**The records.** About 161 bytes for each entry stay in memory until a checkpoint covers it (measured in M2-02e, not again here). With a limit of 200 and at least 400 Puts while the apply was held, a follower held 204 entries that it had not applied, and 800 without the limit. Each Put takes two entries of the log here, because Ratis logs the commits too. The follower caught up from the log within 0.7 s, and the leader stayed the same.

**The first rule was wrong.** It counted every entry past the applied one. A random history (seed 4) with a limit of 30 entries stopped for good after all voters had been killed: the new leader could commit nothing before a follower took its first entry, and both followers refused it. Now only what the follower knows to be committed counts. With a limit of 5 and batches of 10 entries, the final version passed the seeds 4, 2 and 6, 60 s each, with 263, 290 and 201 refusals.

**How a follower refuses.** The second version answered with the follower's next index. A review found two faults and showed both with a limit of 100. An earlier leader whose log was longer than that of the next one stayed behind 16 s after its apply went on, and would have until the other log had grown past its end. And the leader sent what was refused again without a pause. In the third version the request failed after one second. That repaired both, but Ratis then leaves the stream of the heartbeats open, and the review counted 12 more open calls after each 12 s of refusing. Now the answer comes one second late and claims nothing. The same probe ([`RefusalProbeIT`](../../scripts/research/RefusalProbeIT.java)), with the apply of a follower held and nobody writing:

| Requests with entries to the follower | Second version | Now |
| --- | --- | --- |
| 20 entries of 200 bytes, a second | 333 to 564 | 0 to 8 |
| 4 MB of 100 kB values, a second | 201 to 309 (787 to 1,210 MiB) | 0 to 8 (at most 31 MiB) |

The earlier leader had caught up when the probe looked first, after 4 s. No call stayed open in 8 s of refusing, against 8 in the third version. The leader sends such a follower up to 543 heartbeats a second. That is not new: it sent 480 to 700 a second to a follower whose log sync hung, with the code before this change, until its requests had timed out.

**What a write waits that needs this follower.** The review measured it with [`WaitProbeIT`](../../scripts/research/WaitProbeIT.java) on commit `008a0db`: the apply of a follower was held while the group wrote on, then the third voter was closed, one Put was sent, and the apply went on. The limit was 100 and a request held 20 entries.

| Entries that the follower lacked | The Put |
| --- | --- |
| 0 (limit of 1,000,000) | 0 ms |
| 215 to 217 (three runs) | 0.8 to 2.1 s |
| 951 | 4.2 s |
| 2,014 and 3,082 | timed out after 4.5 s |

While its process is over the limit, a follower takes about one window of requests in each round of up to a second. With the sizes of production that is at most 8 requests of 2,048 entries or 4 MB, so 16,384 entries or 32 MB a second. This rate is calculated, not measured.

**The write rate of a healthy group.** `PointWriteThroughputProbe` on `main` and on this change in turns on the same Linux machine, three voters in one process, the volume in memory, a new process for each round (run [52559543472](https://github.com/hisardb/hisardb/actions/runs/52559543472)). Medians, with the range in brackets:

| Values, Puts in flight | Rounds | `main`, Puts/s | This change, Puts/s | Median of the differences between pairs |
| --- | --- | --- | --- | --- |
| 128 bytes, 256 | 10 | 5,720 (5,102 to 5,938) | 5,527 (5,403 to 5,912) | -2.7% |
| 128 bytes, 256, another machine | 9 | 4,732 (4,363 to 5,033) | 4,727 (4,595 to 4,892) | -0.1% |
| 1 KiB, 256 | 10 | 5,736 (5,500 to 6,020) | 5,691 (5,398 to 6,076) | +0.4% |
| 100 KB, 16 | 10 | 669 (653 to 714) | 672 (600 to 758) | +1.3% |

The ranges overlap each time and the pairs differ in both directions by up to 16%, so no loss is shown. One Put at a time took 2.5 to 4.1 ms in the median, with at most 0.08 ms between the two. The command is `gh workflow run research-probe.yml --ref <branch> -f probe=WriteVariants -f 'series=["main 10 128 300 60000 256"]'`.

**A follower whose log device hangs** collects entries as well, before they reach the log. With the log sync of one follower held in a scratch copy, the heap grew to about 500 MiB within 200 MB of writes and stayed there for the next 400 MB, about 40 s. From the source, the leader gives up a request that has no answer after 3 s and sends one more, so there may be a slow growth that this run was too short to show.

**Limits of these runs.** One machine, macOS, three voters in one process. The limit of 1,000,000 itself was not reached in a test, and no run had many voters behind at once, or one voter that applies in time beside one that stands still.
