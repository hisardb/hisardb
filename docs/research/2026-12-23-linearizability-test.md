# A long randomized linearizability test (M2-03)

**Question.** Does the one-group reference path stay linearizable while load, partitions, leader changes, restarts and power loss come together at random? This was the largest gap in the [M1 guarantees](2026-12-22-m1-guarantees.md#consistency). **Status:** yes, in everything that ran (December 23, 2026): no lost acknowledged write, no old read, no write applied twice, no term with two leaders. The test found one fault of another kind: mutations that get slower with time ([M1-45](../BACKLOG.md)).

## The test

`PointHistoryStormIT` runs three voters, each a process of its own, and six clients. `PointHistoryStormDiskFaultIT` is the same with every voter on a dm-flakey device that drops what the killed voter had not synced.

| Part | What it does |
| --- | --- |
| Clients | Put, Get and Delete on four keys that all share, and on keys of their own. One mutation in four is given up after one attempt. Acknowledged mutations are sent again seconds later, some at the age at which their outcome expires. |
| Own keys | Nobody else writes them, and their client reads them before every write. So no acknowledged write on them is replaced before somebody saw it. |
| Probes | Every voter is asked for the key that was written last, 50 times a second if it does not lead. Only this finds an old leader that still answers. |
| Faults | A leader or follower cut off, a leader that nobody hears but that hears the others, a paused leader, slow syncs, a checkpoint with a purge, and kills of the leader, a follower or all three voters. They can overlap. |
| Clocks | They run, and differ by up to 3 seconds between the voters. |

The seed fixes the schedule and what each client wants to do, not the timing. A failure names its seed and keeps the history and the consoles.

**It fails** if the history of a key has no order, a running voter gives any answer other than unavailable, a deadline or an expired mutation, a term has two leaders, the stores of the voters differ or do not hold what was read last, no mutation is acknowledged for 90 seconds (40 in a run of a minute), or a kind of fault took no effect. A run of 10 minutes or more must also contain an install and a mutation that was sent again after its outcome had expired.

**The checker,** `LinearizableHistory`, checks each key on its own with the search of Wing and Gong and Lowe's memory of visited configurations ([G. Lowe, Testing for linearizability](https://www.cs.ox.ac.uk/people/gavin.lowe/LinearizabiltyTesting/)). A mutation without an answer may happen at any time after its start, or never. Three shortcuts keep the many unanswered mutations of an outage from making the search explode; `LinearizableHistory.search` says why each is safe. The checker gives the same verdict as a search of every order on 40,000 random histories, and in the independent review on another 2.1 million with a search written for it.

## Does it find faults?

[history_mutant.py](../../scripts/research/history_mutant.py) puts a fault into the server.

| Fault | Found, seeds 11 and 12, 100 s each | How it showed |
| --- | --- | --- |
| `stale-read`: a Get is answered from the local store without the log | 2 of 2 | A probe or a client reads the value before the last one |
| `doubled-write`: a Put is applied again when it is sent again | 2 of 2 | An old value comes back |
| `lost-write`: an acknowledged Put is not stored | 2 of 2 | A client does not read its own last write |

Run on an Apple M2 with, in a copy of the repository, `python3 scripts/research/history_mutant.py <fault>` and then `mvn -o verify -pl server -am -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=PointHistoryStormIT -Dfailsafe.failIfNoSpecifiedTests=false -Dhisardb.histories.seeds=11,12 -Dhisardb.histories.seconds=100`.

**A disk that lies.** `PointHistoryStormDiskFaultIT.onlyALogThatIsNotSyncedIsFound` runs the voters with a library that reports a sync of the Raft log without doing it. The power loss then takes entries that were acknowledged. The voter refuses to start, because the check of its log finds something missing, before a history could show a lost write. With the same library but honest syncs the test passes.

## What the review changed

The first version passed, and an independent review (December 23, 2026) showed that it proved less than it seemed:

- The clocks stood still, so no retry outcome expired. After 65,536 mutations, about 20 minutes, the server refused every write as documented, and the test counted each as an unknown outcome and passed. Longer runs of that version are not evidence.
- A lost write whose value nobody had read did not show. About 58% of the acknowledged Puts were in that state. The keys of their own close this.
- Any error counted as an unavailable voter.
- Voters used ports that Linux also gives to outgoing connections. In one run of 25 minutes a connection had the port of a voter that was down, and the voter could not start again. The test clusters now use lower ports.
- A stricter rule then showed that one kind of fault, a leader that is deaf, had never had an effect: the leader gets its answers on connections that it opened itself.

Before the review the test itself had shown two faults of its own: without the probes the old read was missed by two of two seeds, and the first probes gave the leader so much to sync that the group hardly wrote.

## Results

Twelve histories of 25 minutes with power loss on GitHub runners at `bf1e4dc`, six runners, a new seed for each history ([run 51337917438](https://github.com/hisardb/hisardb/actions/runs/51337917438)):

| | |
| --- | --- |
| Operations | 2,072,817: 927,300 reads, 1,134,381 mutations with a known outcome, 11,136 with an unknown one |
| Sent again after the outcome had expired | 448,752 refusals |
| Power loss of all three voters | 604 |
| Power loss of the leader, of a follower | 604, 602 |
| Leader cut off, unheard, paused, each with a new leader | 396, 390, 414 |
| Follower cut off, slow syncs, checkpoints with a purge | 340, 587, 592 |
| Installs | 274 |
| Violations | 0 |

The twelve before them, at `ce60379`, had no violation in 1,563,652 operations either ([run 51326648000](https://github.com/hisardb/hisardb/actions/runs/51326648000)), but their pauses led to M1-45. The full disk fault suite at `82592e8` runs the test for a minute for each seed, with the lying disk and its honest control ([run 51338066987](https://github.com/hisardb/hisardb/actions/runs/51338066987), 121 tests in all). CI runs the variant with kills on every push.


**The pauses.** Most of the longest times without an acknowledged mutation follow a kill of all three voters: the voter with the longest log is elected within seconds and then applies its log from its last checkpoint before it serves.

| | Longest pause of each 25 minutes: least, median, most |
| --- | --- |
| `ce60379` | 20.4 s, 31.7 s, 47.2 s |
| `bf1e4dc`, with M1-45 | 9.6 s, 11.6 s, 12.1 s |

M1-45: each mutation passed every deleted entry of the outcomes that had expired before, in service and in the replay. The versions of the test whose clocks stood still could not show it, because nothing expired.

## What it does not cover

One group, no scans, small values. No partition of a single link, no I/O errors or damaged data during the run, no clock that jumps. Installs happen at random and are few; `PointInstallStormIT` aims at them. The two leaders of a term are looked for in what each voter logged about itself. A simulated power loss on one kernel is not a power cut.
