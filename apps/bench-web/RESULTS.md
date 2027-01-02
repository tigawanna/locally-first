# Results, 23 December 2026

`event-sourced-collection` before and after the changes in the changelog's Unreleased
section. Measured with the app in this folder (see [README.md](./README.md)): production
build, Chromium on Linux, `@tanstack/db` 1.0.0-rc.1.10, one benchmark at a time. "Before" is 0.1.0 plus
the startup recovery fix. The numbers are the library's own cost: the mock server answers
at once.

## In short, at 10,000 rows

|                              |               Before | Default settings | History on demand | History and items on demand |
| ---------------------------- | -------------------: | ---------------: | ----------------: | --------------------------: |
| Reload until first rows show |               828 ms |           715 ms |            340 ms |                      177 ms |
| Memory                       |                53 MB |            49 MB |             31 MB |                       23 MB |
| Push 100 new events          | nothing sent in 30 s |            1.6 s |            0.46 s |                      0.37 s |
| Pull 100 new events          |      34 rows in 30 s |           0.63 s |            0.62 s |                      0.49 s |
| Add 100 rows in one call     |                1.4 s |           0.12 s |            0.26 s |                      0.19 s |
| One insert until on disk     |                47 ms |            40 ms |            143 ms |                      159 ms |
| One update until on disk     |               164 ms |           152 ms |            100 ms |                      117 ms |
| One delete until on disk     |               598 ms |           580 ms |            599 ms |                      149 ms |

Adding 100 rows takes 0.1 s only right after opening. After earlier writes it takes 0.6 s with
the default settings, because TanStack DB reads the collection again.

The first row starts from a pushed history. Changes show on screen in 0.5 to 1.5 ms in
every column.

## Each experiment

| Experiment                                                                  | Result at 10,000 rows                                                                                     | Kept                 |
| --------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------- | -------------------- |
| Write outbox, watermarks and pulled rows in bulk; one update per push batch | Push 100: nothing sent in 30 s → 2.8 s. Add 100 in one call: 1.4 s → 0.11 s. Import 10,000: 98 s → 10.7 s | Yes                  |
| Skip rewriting a row that already shows the confirmed event                 | Push 100: 2.8 → 2.5 s                                                                                     | Yes                  |
| Remove internal indexes no query needs                                      | Push 100: 2.5 → 1.7 s                                                                                     | Yes                  |
| Read unfinished events from memory, not through a query                     | Open with 10,000 waiting events: 909 → 732 ms                                                             | Yes                  |
| `eventHistory: "onDemand"`                                                  | Open 711 → 334 ms, push 100: 1.6 → 0.46 s, but one insert 40 → 143 ms                                     | Yes, off by default  |
| `loading: "onDemand"` with an indexed `where`                               | Open 334 → 152 ms on top of history on demand                                                             | Yes, off by default  |
| `loading: "onDemand"` with `orderBy` and `limit` only                       | First rows **later** than with everything loaded: 811 against 731 ms. SQLite still reads every row        | Documented as a trap |
| Import with 100 rows per call, not 500                                      | Import 10,000: 10.7 → 4.9 s. No gain at 3,000 rows or fewer                                               | Documented           |
| Keep unfinished events loaded with a subscription, not a live query         | 9% more events pushed in 20 s, but needs an internal TanStack option                                      | No                   |
| Add rows one call at a time                                                 | Unchanged, about 25 to 45 ms per row                                                                      | Nothing to change    |

**What did not improve.** Single edits with the default settings gained at most a little. Deleting one row in a large
library still takes about 0.6 s to reach the disk. The remaining cost is in TanStack DB:
after a commit that changes existing rows, or more than 128 rows, the browser tab reads
the whole collection again. Node and React Native do not do this.

## React Native estimate

Node uses the same coordinator as React Native, so the ratios should carry over to a phone.
The milliseconds do not, and none of this was run on a phone. 10,000 pushed rows, median of
7, from `scripts/collection-test-scripts/profile-open-loading.ts` in the package:

|                          | Everything loaded | History on demand | Items on demand |  Both |
| ------------------------ | ----------------: | ----------------: | --------------: | ----: |
| Open                     |            491 ms |            100 ms |          409 ms | 33 ms |
| One insert until on disk |             19 ms |             20 ms |           21 ms | 21 ms |

## A reload right after a large import (fixed)

Reloading the page immediately after importing 10,000 rows in calls of 500 could make the next
open fail with `sqlite3_open_v2`: the old page's SQLite worker still held the file for up to
about 0.1 s. The library now retries the open for up to 5 seconds. With the retry, 5 of 5
opens worked; with only the retry removed, 1 of 2 failed. The measurements below were taken
earlier, when the benchmark did the waiting itself, and count that wait as part of the open.

## All measurements

Every cell is median / p95 (number of samples). Push and pull stop after 30 s.

### open, history unpushed

| Metric              |   Rows |         Before | Default settings | History on demand | History and items on demand |
| ------------------- | -----: | -------------: | ---------------: | ----------------: | --------------------------: |
| reloadToReadyMs     |    100 | 257 / 315 (10) |   199 / 210 (10) |    186 / 194 (10) |              162 / 176 (10) |
| reloadToReadyMs     |  1,000 | 289 / 376 (10) |   243 / 304 (10) |    229 / 237 (10) |              205 / 224 (10) |
| reloadToReadyMs     |  3,000 | 393 / 508 (10) |   342 / 376 (10) |    347 / 372 (10) |              310 / 327 (10) |
| reloadToReadyMs     | 10,000 | 838 / 904 (10) |   732 / 757 (10) |    691 / 807 (10) |              543 / 568 (10) |
| reloadToFirstRowsMs |    100 | 265 / 323 (10) |   205 / 215 (10) |    190 / 198 (10) |              181 / 197 (10) |
| reloadToFirstRowsMs |  1,000 | 294 / 381 (10) |   248 / 309 (10) |    233 / 242 (10) |              224 / 243 (10) |
| reloadToFirstRowsMs |  3,000 | 398 / 513 (10) |   346 / 381 (10) |    352 / 378 (10) |              331 / 347 (10) |
| reloadToFirstRowsMs | 10,000 | 843 / 910 (10) |   736 / 762 (10) |    696 / 811 (10) |              566 / 598 (10) |

### memory, history unpushed

| Metric          |   Rows |          Before | Default settings | History on demand | History and items on demand |
| --------------- | -----: | --------------: | ---------------: | ----------------: | --------------------------: |
| memoryMegabytes |    100 | 22.2 / 22.2 (1) |      22 / 22 (1) |   22.3 / 22.3 (1) |             22.6 / 22.6 (1) |
| memoryMegabytes |  1,000 | 24.8 / 24.8 (1) |  24.4 / 24.4 (1) |   24.7 / 24.7 (1) |             24.3 / 24.3 (1) |
| memoryMegabytes |  3,000 | 31.1 / 31.1 (1) |  29.9 / 29.9 (1) |   30.3 / 30.3 (1) |             28.2 / 28.2 (1) |
| memoryMegabytes | 10,000 | 53.1 / 53.1 (1) |      49 / 49 (1) |   49.6 / 49.6 (1) |             41.5 / 41.5 (1) |

### open, history pushed

| Metric              |   Rows |         Before | Default settings | History on demand | History and items on demand |
| ------------------- | -----: | -------------: | ---------------: | ----------------: | --------------------------: |
| reloadToReadyMs     |    100 | 207 / 248 (10) |   190 / 204 (10) |    178 / 191 (10) |              147 / 163 (10) |
| reloadToReadyMs     |  1,000 | 282 / 368 (10) |   239 / 315 (10) |    199 / 224 (10) |              153 / 193 (10) |
| reloadToReadyMs     |  3,000 | 425 / 469 (10) |   339 / 363 (10) |    221 / 236 (10) |              152 / 159 (10) |
| reloadToReadyMs     | 10,000 | 820 / 902 (10) |   711 / 763 (10) |    334 / 382 (10) |              152 / 162 (10) |
| reloadToFirstRowsMs |    100 | 212 / 253 (10) |   195 / 209 (10) |    183 / 198 (10) |              170 / 183 (10) |
| reloadToFirstRowsMs |  1,000 | 287 / 375 (10) |   243 / 323 (10) |    204 / 229 (10) |              174 / 215 (10) |
| reloadToFirstRowsMs |  3,000 | 430 / 473 (10) |   343 / 372 (10) |    226 / 240 (10) |              176 / 181 (10) |
| reloadToFirstRowsMs | 10,000 | 828 / 907 (10) |   715 / 768 (10) |    340 / 393 (10) |              177 / 189 (10) |

### memory, history pushed

| Metric          |   Rows |          Before | Default settings | History on demand | History and items on demand |
| --------------- | -----: | --------------: | ---------------: | ----------------: | --------------------------: |
| memoryMegabytes |    100 | 22.2 / 22.2 (1) |  22.2 / 22.2 (1) |       22 / 22 (1) |             22.3 / 22.3 (1) |
| memoryMegabytes |  1,000 | 24.8 / 24.8 (1) |  24.5 / 24.5 (1) |       23 / 23 (1) |             21.5 / 21.5 (1) |
| memoryMegabytes |  3,000 | 31.1 / 31.1 (1) |  29.9 / 29.9 (1) |   24.8 / 24.8 (1) |             22.7 / 22.7 (1) |
| memoryMegabytes | 10,000 | 53.1 / 53.1 (1) |      49 / 49 (1) |   31.1 / 31.1 (1) |             22.9 / 22.9 (1) |

### open, history pulled

| Metric              |   Rows |         Before | Default settings | History on demand | History and items on demand |
| ------------------- | -----: | -------------: | ---------------: | ----------------: | --------------------------: |
| reloadToReadyMs     |    100 | 209 / 240 (10) |   202 / 242 (10) |    166 / 189 (10) |              145 / 162 (10) |
| reloadToReadyMs     |  1,000 | 269 / 315 (10) |   233 / 282 (10) |    190 / 203 (10) |              146 / 171 (10) |
| reloadToReadyMs     |  3,000 | 346 / 395 (10) |   306 / 321 (10) |    216 / 229 (10) |              139 / 157 (10) |
| reloadToReadyMs     | 10,000 | 694 / 793 (10) |   608 / 619 (10) |    338 / 360 (10) |              155 / 192 (10) |
| reloadToFirstRowsMs |    100 | 215 / 245 (10) |   208 / 247 (10) |    171 / 193 (10) |              171 / 182 (10) |
| reloadToFirstRowsMs |  1,000 | 275 / 320 (10) |   237 / 287 (10) |    195 / 208 (10) |              168 / 194 (10) |
| reloadToFirstRowsMs |  3,000 | 351 / 399 (10) |   313 / 325 (10) |    220 / 234 (10) |              162 / 187 (10) |
| reloadToFirstRowsMs | 10,000 | 699 / 798 (10) |   615 / 627 (10) |    344 / 376 (10) |              180 / 217 (10) |

### memory, history pulled

| Metric          |   Rows |          Before | Default settings | History on demand | History and items on demand |
| --------------- | -----: | --------------: | ---------------: | ----------------: | --------------------------: |
| memoryMegabytes |    100 | 22.2 / 22.2 (1) |  22.1 / 22.1 (1) |   22.2 / 22.2 (1) |             22.5 / 22.5 (1) |
| memoryMegabytes |  1,000 | 24.2 / 24.2 (1) |  23.8 / 23.8 (1) |   22.9 / 22.9 (1) |             22.6 / 22.6 (1) |
| memoryMegabytes |  3,000 | 29.5 / 29.5 (1) |  28.4 / 28.4 (1) |       25 / 25 (1) |             22.7 / 22.7 (1) |
| memoryMegabytes | 10,000 | 46.6 / 46.6 (1) |  43.3 / 43.3 (1) |   31.2 / 31.2 (1) |                 23 / 23 (1) |

### add 100 rows, one call

| Metric  |   Rows |            Before | Default settings | History on demand | History and items on demand |
| ------- | -----: | ----------------: | ---------------: | ----------------: | --------------------------: |
| totalMs |    100 |     653 / 821 (5) |  88.6 / 99.9 (5) |     123 / 185 (5) |               122 / 154 (5) |
| totalMs |  1,000 |     769 / 847 (5) |   93.8 / 129 (5) |     115 / 184 (5) |               121 / 193 (5) |
| totalMs |  3,000 |   924 / 1,142 (5) |    105 / 217 (5) |     141 / 213 (5) |               144 / 201 (5) |
| totalMs | 10,000 | 1,421 / 2,206 (5) |    117 / 619 (5) |     255 / 329 (5) |               194 / 241 (5) |

### add 100 rows, one by one

| Metric  |   Rows |            Before |  Default settings | History on demand | History and items on demand |
| ------- | -----: | ----------------: | ----------------: | ----------------: | --------------------------: |
| totalMs |    100 | 2,620 / 3,219 (3) | 2,272 / 2,314 (3) | 4,916 / 6,317 (3) |           6,741 / 8,666 (3) |
| totalMs |  1,000 | 2,741 / 2,792 (3) | 2,565 / 3,019 (3) | 5,325 / 6,549 (3) |           7,407 / 9,200 (3) |
| totalMs |  3,000 | 3,459 / 3,568 (3) | 3,146 / 3,837 (3) | 5,900 / 7,314 (3) |           7,756 / 9,823 (3) |
| totalMs | 10,000 | 5,338 / 5,511 (3) | 4,686 / 5,362 (3) | 7,076 / 9,097 (3) |          9,471 / 10,690 (3) |

### one write

| Metric       |   Rows |           Before | Default settings | History on demand | History and items on demand |
| ------------ | -----: | ---------------: | ---------------: | ----------------: | --------------------------: |
| insertUiMs   |    100 |   0.7 / 1.1 (20) |   0.6 / 0.9 (20) |    0.6 / 0.8 (20) |              0.7 / 1.1 (20) |
| insertUiMs   |  1,000 |     0.7 / 1 (20) |   0.7 / 1.2 (20) |      0.6 / 2 (20) |              0.8 / 1.6 (20) |
| insertUiMs   |  3,000 |   0.7 / 1.2 (20) |   0.7 / 2.1 (20) |    0.6 / 1.1 (20) |              0.7 / 1.5 (20) |
| insertUiMs   | 10,000 |   0.7 / 1.4 (20) |   0.7 / 2.1 (20) |    0.7 / 1.2 (20) |              0.7 / 1.1 (20) |
| insertDiskMs |    100 | 26.6 / 30.6 (20) | 22.5 / 25.3 (20) |  74.4 / 92.8 (20) |             96.8 / 124 (20) |
| insertDiskMs |  1,000 | 26.9 / 33.5 (20) | 25.9 / 35.5 (20) |     80 / 155 (20) |              100 / 138 (20) |
| insertDiskMs |  3,000 | 35.3 / 44.2 (20) | 32.9 / 63.9 (20) |   94.5 / 131 (20) |              114 / 130 (20) |
| insertDiskMs | 10,000 | 47.2 / 66.9 (20) |   40 / 72.3 (20) |    143 / 162 (20) |              159 / 177 (20) |
| updateUiMs   |    100 |   0.6 / 0.7 (20) |   0.5 / 0.8 (20) |    0.5 / 0.9 (20) |              0.5 / 1.6 (20) |
| updateUiMs   |  1,000 |   0.5 / 0.6 (20) |   0.5 / 1.4 (20) |    0.5 / 1.3 (20) |              0.5 / 0.9 (20) |
| updateUiMs   |  3,000 |     0.5 / 1 (20) |   0.5 / 0.9 (20) |    0.5 / 0.9 (20) |              0.5 / 0.6 (20) |
| updateUiMs   | 10,000 |   0.5 / 0.8 (20) |   0.5 / 0.9 (20) |    0.5 / 0.8 (20) |              0.5 / 1.1 (20) |
| updateDiskMs |    100 | 42.2 / 57.5 (20) | 39.3 / 47.2 (20) |   77.5 / 113 (20) |             99.5 / 133 (20) |
| updateDiskMs |  1,000 | 52.5 / 64.7 (20) | 50.3 / 75.1 (20) |   82.6 / 131 (20) |              107 / 152 (20) |
| updateDiskMs |  3,000 |  86.5 / 106 (20) |  74.6 / 104 (20) |   82.1 / 109 (20) |              107 / 133 (20) |
| updateDiskMs | 10,000 |   164 / 233 (20) |   152 / 185 (20) |    100 / 132 (20) |              117 / 154 (20) |
| deleteUiMs   |    100 |   0.6 / 0.7 (20) |     0.5 / 1 (20) |    0.5 / 0.7 (20) |              0.8 / 1.2 (20) |
| deleteUiMs   |  1,000 |   0.5 / 0.8 (20) |   0.5 / 0.7 (20) |    0.5 / 1.1 (20) |              0.8 / 2.1 (20) |
| deleteUiMs   |  3,000 |   0.5 / 0.7 (20) |   0.5 / 0.9 (20) |    0.5 / 0.5 (20) |              0.7 / 0.8 (20) |
| deleteUiMs   | 10,000 |   0.5 / 1.2 (20) |     0.5 / 1 (20) |      0.5 / 1 (20) |              0.8 / 1.1 (20) |
| deleteDiskMs |    100 | 56.2 / 63.1 (20) | 54.5 / 62.3 (20) |   90.3 / 122 (20) |             80.8 / 110 (20) |
| deleteDiskMs |  1,000 |  86.4 / 103 (20) |  85.2 / 113 (20) |    126 / 153 (20) |             88.9 / 132 (20) |
| deleteDiskMs |  3,000 |   187 / 220 (20) |   177 / 215 (20) |    209 / 247 (20) |               98 / 128 (20) |
| deleteDiskMs | 10,000 |   598 / 637 (20) |   580 / 615 (20) |    599 / 626 (20) |              149 / 193 (20) |

### push 100 new events

| Metric                 |   Rows |              Before |  Default settings | History on demand | History and items on demand |
| ---------------------- | -----: | ------------------: | ----------------: | ----------------: | --------------------------: |
| totalMs                |    100 |   6,004 / 6,108 (2) |     102 / 106 (2) |     108 / 109 (2) |               102 / 118 (2) |
| totalMs                |  1,000 | 14,372 / 14,743 (2) |     216 / 221 (2) |     129 / 137 (2) |               143 / 153 (2) |
| totalMs                |  3,000 | 30,006 / 30,013 (2) |     453 / 456 (2) |     194 / 204 (2) |               162 / 167 (2) |
| totalMs                | 10,000 | 30,276 / 30,384 (2) | 1,640 / 1,646 (2) |     458 / 496 (2) |               372 / 381 (2) |
| eventsReceivedByServer |    100 |       100 / 100 (2) |     100 / 100 (2) |     100 / 100 (2) |               100 / 100 (2) |
| eventsReceivedByServer |  1,000 |       100 / 100 (2) |     100 / 100 (2) |     100 / 100 (2) |               100 / 100 (2) |
| eventsReceivedByServer |  3,000 |        70 / 100 (2) |     100 / 100 (2) |     100 / 100 (2) |               100 / 100 (2) |
| eventsReceivedByServer | 10,000 |           0 / 0 (2) |     100 / 100 (2) |     100 / 100 (2) |               100 / 100 (2) |

### push every row

| Metric                 |   Rows |              Before |    Default settings |   History on demand | History and items on demand |
| ---------------------- | -----: | ------------------: | ------------------: | ------------------: | --------------------------: |
| totalMs                |    100 |   3,914 / 3,914 (1) |     85.8 / 85.8 (1) |       103 / 103 (1) |               104 / 104 (1) |
| totalMs                |  1,000 | 30,007 / 30,007 (1) |       555 / 555 (1) |       651 / 651 (1) |               662 / 662 (1) |
| totalMs                |  3,000 | 30,000 / 30,000 (1) |   2,501 / 2,501 (1) |   3,343 / 3,343 (1) |           2,901 / 2,901 (1) |
| totalMs                | 10,000 | 30,082 / 30,082 (1) | 23,856 / 23,856 (1) | 30,000 / 30,000 (1) |         28,549 / 28,549 (1) |
| eventsReceivedByServer |    100 |       100 / 100 (1) |       100 / 100 (1) |       100 / 100 (1) |               100 / 100 (1) |
| eventsReceivedByServer |  1,000 |           0 / 0 (1) |   1,000 / 1,000 (1) |   1,000 / 1,000 (1) |           1,000 / 1,000 (1) |
| eventsReceivedByServer |  3,000 |           0 / 0 (1) |   3,000 / 3,000 (1) |   3,000 / 3,000 (1) |           3,000 / 3,000 (1) |
| eventsReceivedByServer | 10,000 |           0 / 0 (1) | 10,000 / 10,000 (1) |   9,500 / 9,500 (1) |         10,000 / 10,000 (1) |

### pull 100 new events

| Metric      |   Rows |              Before | Default settings | History on demand | History and items on demand |
| ----------- | -----: | ------------------: | ---------------: | ----------------: | --------------------------: |
| totalMs     |    100 |   3,779 / 4,092 (2) |    110 / 122 (2) |     116 / 116 (2) |               139 / 143 (2) |
| totalMs     |  1,000 |   8,362 / 8,404 (2) |    155 / 156 (2) |     156 / 158 (2) |               171 / 176 (2) |
| totalMs     |  3,000 | 19,616 / 20,039 (2) |    251 / 256 (2) |     236 / 238 (2) |               246 / 266 (2) |
| totalMs     | 10,000 | 30,016 / 30,031 (2) |    631 / 680 (2) |     621 / 623 (2) |               487 / 492 (2) |
| rowsApplied |    100 |       100 / 100 (2) |    100 / 100 (2) |     100 / 100 (2) |               100 / 100 (2) |
| rowsApplied |  1,000 |       100 / 100 (2) |    100 / 100 (2) |     100 / 100 (2) |               100 / 100 (2) |
| rowsApplied |  3,000 |       100 / 100 (2) |    100 / 100 (2) |     100 / 100 (2) |               100 / 100 (2) |
| rowsApplied | 10,000 |       33.5 / 34 (2) |    100 / 100 (2) |     100 / 100 (2) |               100 / 100 (2) |

### pull every row

| Metric      |   Rows |              Before |    Default settings |   History on demand | History and items on demand |
| ----------- | -----: | ------------------: | ------------------: | ------------------: | --------------------------: |
| totalMs     |    100 |   3,257 / 3,257 (1) |     93.2 / 93.2 (1) |       108 / 108 (1) |               107 / 107 (1) |
| totalMs     |  1,000 | 30,001 / 30,001 (1) |       508 / 508 (1) |       573 / 573 (1) |               587 / 587 (1) |
| totalMs     |  3,000 | 30,000 / 30,000 (1) |   1,780 / 1,780 (1) |   2,053 / 2,053 (1) |           1,998 / 1,998 (1) |
| totalMs     | 10,000 | 30,000 / 30,000 (1) | 12,744 / 12,744 (1) | 12,975 / 12,975 (1) |         11,625 / 11,625 (1) |
| rowsApplied |    100 |       100 / 100 (1) |       100 / 100 (1) |       100 / 100 (1) |               100 / 100 (1) |
| rowsApplied |  1,000 |       644 / 644 (1) |   1,000 / 1,000 (1) |   1,000 / 1,000 (1) |           1,000 / 1,000 (1) |
| rowsApplied |  3,000 |       657 / 657 (1) |   3,000 / 3,000 (1) |   3,000 / 3,000 (1) |           3,000 / 3,000 (1) |
| rowsApplied | 10,000 |       634 / 634 (1) | 10,000 / 10,000 (1) | 10,000 / 10,000 (1) |         10,000 / 10,000 (1) |

### import

| Metric  |   Rows |              Before |    Default settings | Default, 100-row import calls |
| ------- | -----: | ------------------: | ------------------: | ----------------------------: |
| totalMs |    100 |       592 / 925 (3) |     53.9 / 60.1 (3) |                 64.8 / 65 (3) |
| totalMs |  1,000 |   6,139 / 6,504 (3) |       415 / 425 (3) |                 403 / 428 (3) |
| totalMs |  3,000 | 22,414 / 23,117 (3) |   1,381 / 1,412 (3) |             1,516 / 1,684 (3) |
| totalMs | 10,000 | 98,391 / 98,391 (1) | 10,676 / 10,868 (3) |             4,878 / 5,238 (3) |

### first open after import

| Metric              |   Rows |            Before |  Default settings | Default, 100-row import calls |
| ------------------- | -----: | ----------------: | ----------------: | ----------------------------: |
| reloadToReadyMs     |    100 |     262 / 263 (3) |     212 / 213 (3) |                 213 / 215 (3) |
| reloadToReadyMs     |  1,000 |     524 / 569 (3) |     448 / 478 (3) |                 446 / 507 (3) |
| reloadToReadyMs     |  3,000 | 1,088 / 1,119 (3) |     888 / 905 (3) |               949 / 1,006 (3) |
| reloadToReadyMs     | 10,000 | 2,920 / 2,920 (1) | 2,555 / 2,579 (3) |             2,523 / 2,554 (3) |
| reloadToFirstRowsMs |    100 |     268 / 279 (3) |     217 / 229 (3) |                 218 / 232 (3) |
| reloadToFirstRowsMs |  1,000 |     529 / 574 (3) |     453 / 482 (3) |                 450 / 511 (3) |
| reloadToFirstRowsMs |  3,000 | 1,093 / 1,123 (3) |     892 / 910 (3) |               953 / 1,011 (3) |
| reloadToFirstRowsMs | 10,000 | 2,946 / 2,946 (1) | 2,561 / 2,584 (3) |             2,528 / 2,559 (3) |
