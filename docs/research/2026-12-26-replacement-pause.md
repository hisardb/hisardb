# What the replacement of a voter costs (M2B-06)

**Question.** How long does a range take no write while a voter is replaced, and how long does it have two voters, with a large state and under load ([ADR 0014](../adr/0014-membership-change.md), how we check it, point 5)?

**How.** `ReplacementPauseProbe` on branch `m2b-06` at f78ec1a, started with `gh workflow run research-probe.yml --ref m2b-06 -f probe=ReplacementPause -f sizes=512,2048 -f puts=300 -f samples=2`, run [51883182415](https://github.com/hisardb/hisardb/actions/runs/51883182415). Four node processes with default settings share one GitHub runner and its disk. One range holds the state in values of 64 KiB, and 300 writes a second of 4 KiB overwrite other keys of it. Two machines for each size, two rounds of three replacements on each.

| State | Copy before the pause | Pause: longest time without an acknowledged write | From the begin of the pause until the new voter serves |
| --- | --- | --- | --- |
| 512 MiB | 4.0 to 8.5 s | 5.7 to 8.6 s | 10.7 to 19.8 s |
| 2 GiB | 11.5 to 14.8 s | 10.0 to 14.5 s | 23.4 to 39.6 s |

The last column leaves out the lost disks, whose range has two voters since the loss. A leader, a follower and a lost disk differ little. In the end all voters had applied the same.

**Result.** The pause grows with the state. ADR 0014 expects one about as long as the loss of a leader does, 2 s at least. That does not hold for these sizes. With 64 MiB on a disk in memory of a Mac it was 1.9 to 2.4 s.

**Limits.** One shared disk makes four nodes slower than four disks would. One of the machines with 512 MiB had a p99 of 397 ms before any replacement, so its numbers say less. With 2 GiB the 30 s that the probe gave a command were not enough: each was repeated once, and that was enough.

## Where the time goes

Run [51947065931](https://github.com/hisardb/hisardb/actions/runs/51947065931) at 99a381b logs each step, one round: the pause was 5.5 to 7.9 s with 512 MiB and 10.6 to 12.3 s with 2 GiB. A voter that stays starts in the next group like after any restart, and reads its whole base four times: 3.1 to 5.6 s to open it and 3.5 to 4.3 s to restore the store with 2 GiB. The state at the end took 0.3 to 1.5 s, the end of the old instance 0.8 to 0.9 s, the rest was the election.

## After the change

The [amendment of ADR 0009](../adr/0009-checkpoint-off-the-apply-path.md) reads an image once for each use, and the base of a voter that stays only after it serves. Two rounds on two machines for each size, at 7f553e2, run [51950127231](https://github.com/hisardb/hisardb/actions/runs/51950127231).

| State | Copy before the pause | Pause | From the begin of the pause until the new voter serves | p99 of a write from 1 s after the pause until 5 s after the new voter serves |
| --- | --- | --- | --- | --- |
| 512 MiB | 3.8 to 7.3 s | 2.4 to 4.7 s | 4.1 to 6.6 s | 10 to 278 ms |
| 2 GiB | 11.9 to 20.7 s | 2.2 to 4.8 s | 4.6 to 9.8 s | 7 to 406 ms |

The pause no longer grows with the state between these sizes. What is left depends on the machine: of the two for each size one had a p99 of 7 ms or less before any replacement and one a p99 of 282 or 293 ms. With 2 GiB the first paused for 2.2 to 3.0 s and the second for 3.3 to 4.8 s. ADR 0014 expected 2 s at least.

Writes are slower around the pause, too. The highest p99 afterwards on a machine that was quiet before was 257 ms, with 512 MiB; the read of the base and the new voter that catches up fall into that time and were not separated. While the state was copied in advance the p99 was up to 60 ms with 512 MiB and 117 ms with 2 GiB on the quiet machines, and up to 444 and 932 ms on the slow ones.

## With the images read before the group ends (M2B-07)

Since M2B-07 both voters that stay read their whole images before the group ends. The state of this measurement is new, and a voter remembers which tables it has read, so without another setting nothing would have been read. The probe therefore lets a read count for 5 s only (`hisardb.point.image-read.max-age-ms`). Three rounds on two machines for each size with 300 writes in a second, at a9cf84a, run [52631777805](https://github.com/hisardb/hisardb/actions/runs/52631777805), 36 replacements:

| State | Read of an image | Before the pause, with the copy and the reads | Pause | p99 of a write from 1 s after the pause until 5 s after the new voter serves |
| --- | --- | --- | --- | --- |
| 512 MiB | 0.4 to 1.0 s | 4.9 to 8.3 s | 2.3 to 5.2 s | 6 to 505 ms |
| 2 GiB | 1.9 to 2.9 s | 11.8 to 17.4 s | 2.2 to 4.3 s | 8 to 1037 ms |

The pause does not grow with the state, and all voters had applied the same at the end of all four jobs. One round at fbedb98, run [52628082493](https://github.com/hisardb/hisardb/actions/runs/52628082493), had a pause of 6.9 s with 2 GiB, on a machine that was slow in the whole run: its writes had a p99 of 8 s while the state was copied. The cause of that one was not examined.

Limits: the images were probably in the page cache, because they had just been written. A read from the disk takes longer, but falls into the time before the pause. Shared runners are not the machines of a deployment; M3-06 measures on those.
