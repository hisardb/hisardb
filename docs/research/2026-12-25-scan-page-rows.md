# More rows in a page of a scan (M2-07)

**Date:** December 25, 2026. **Status:** done. The limit is 16,384 rows.

**Question.** A page of a scan could hold 1,024 rows. Rows of 100 B filled only 121 KB of the 2 MiB that a page may have ([M2-06](2026-12-24-scan-view-time.md)). What do pages of up to 16,384 rows cost the Gets and Puts of the same group?

**Answer.** With scans that never pause, a page of 16,384 rows reads 2.1 to 4.4 times as many rows a second. The p99 of Get and Put did not get worse, except on one noisy machine at 2 ms; their median grew by 0.8 to 1.7 ms, because the processors have more to do. When both sizes read the same number of rows a second, the large page adds a few milliseconds to the p99 on a quiet machine. A client that wants to avoid this asks for fewer rows. The limits of 2 MiB and 250 ms for a page did not change.

## Measurement

[`ScanPageLoadProbe`](../../scripts/research/ScanPageLoadProbe.java), job `ScanPageLoad` of the research workflow, [run 51808968355](https://github.com/hisardb/hisardb/actions/runs/51808968355): three GitHub runners (Linux x86-64, 4 processors), each with three nodes in one process, 100,000 rows of 100 B and 10,000 of 2,000 B. A client sends 300 Gets and 300 Puts a second to the leader, each measured from the time at which it was due. Four readers scan the same group. Every cell ran three times for 20 seconds. No request failed.

The numbers are the medians of the three rounds for machines 1 / 2 / 3. Machine 2 was slower and noisier than the others in every cell, also without scans.

**Scans without a pause:**

| Round trip | Rows in a page | Thousand rows a second | Get p50, ms | Get p99, ms | Put p99, ms |
| --- | --- | --- | --- | --- | --- |
| 0 ms | no scans | — | 1.9 / 2.0 / 1.8 | 2.6 / 72 / 3.8 | 2.6 / 73 / 3.7 |
| 0 ms | 1,024 | 1,131 / 854 / 1,233 | 2.5 / 2.9 / 2.4 | 39 / 135 / 46 | 38 / 135 / 46 |
| 0 ms | 4,096 | 2,560 / 1,421 / 2,635 | 3.2 / 3.6 / 3.1 | 44 / 64 / 36 | 44 / 64 / 35 |
| 0 ms | 16,384 | 3,278 / 1,767 / 3,361 | 3.3 / 3.7 / 3.2 | 27 / 38 / 27 | 27 / 37 / 28 |
| 2 ms | no scans | — | 5.8 / 6.0 / 5.8 | 6.7 / 81 / 70 | 6.7 / 82 / 71 |
| 2 ms | 1,024 | 575 / 500 / 593 | 6.1 / 6.5 / 6.1 | 44 / 70 / 52 | 42 / 71 / 52 |
| 2 ms | 4,096 | 1,538 / 1,213 / 1,635 | 6.6 / 7.3 / 6.7 | 47 / 63 / 45 | 47 / 63 / 45 |
| 2 ms | 16,384 | 2,329 / 1,662 / 2,590 | 7.6 / 8.2 / 7.3 | 39 / 225 / 32 | 39 / 224 / 32 |

**Scans at 200,000 rows a second, all three rounds of each machine:**

| Round trip | Rows in a page | Get p99, ms, machine 1 | Machine 2 | Machine 3 |
| --- | --- | --- | --- | --- |
| 0 ms | 1,024 | 3.1, 10.7, 3.3 | 14.5, 625.6, 75.7 | 13.1, 21.9, 15.0 |
| 0 ms | 16,384 | 18.2, 8.3, 7.6 | 128.4, 54.0, 410.7 | 25.1, 27.2, 9.2 |
| 2 ms | 1,024 | 7.4, 10.9, 7.1 | 408.7, 73.9, 68.1 | 9.1, 279.8, 351.5 |
| 2 ms | 16,384 | 11.8, 241.8, 262.1 | 190.0, 46.5, 33.9 | 13.8, 21.9, 20.4 |

- **One connection for scans and point requests** costs the large page nothing that we can tell from the noise: the p99 of Get is 26 to 90 ms with it, against 36 to 1,016 ms for 1,024 rows. Its median grows by up to 0.6 ms more.
- **Large pages are not new.** 1,024 rows of 2,000 B already fill the 2 MiB. There the p99 of Get is 21 to 664 ms.
- A single page of 16,384 rows takes about 17 to 32 ms in the median, against 3 to 8 ms for 1,024 rows.

## Limits

- Three nodes, the clients and the scans shared four processors and one disk. With 16,384 rows and no pause these were 74 to 95 percent busy, so the higher medians say more about the machine than about a node of its own.
- Single rounds with a p99 of several hundred milliseconds occur in every cell, also without scans. A difference of a few milliseconds is only visible on machine 1.
- Real machines are measured in M3-06.

**An earlier run of the same day is not evidence** ([run 51805192011](https://github.com/hisardb/hisardb/actions/runs/51805192011)): the clock of the probe stood still, so the group refused every Put after 65,536, as documented.
