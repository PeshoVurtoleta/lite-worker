<!-- The output of bench/compare/report.mjs on the logs of 2026-12-17, word for word: beside Comlink, ringbuf.js and sabcom. Summary and provenance: ../RESULTS.md -->

# 1. A steady stream of small records

## Chromium (Playwright) 151.0.7922.34, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 6208a455, runs: 3, rounds in each: 5, 300 ms of sending, burn table chromium. Each range is the lowest and highest run median.

Packages: ringbuf.js 0.4.0 (7e7d18cf; rb, rb-batch), sabcom 0.1.232 (c6689a59; sab, sab-batch).

Read with the tables:

- An unbounded arm's records/s mixes the time it is being sent to with the time after its producer stopped. That favours postMessage.
- In SC an unbounded producer has stopped long before the end, while a mailbox producer keeps trying again on FULL; its CPU includes that.
- A record on a mailbox lane is only valid inside the callback. A consumer that keeps it pays for a copy that a postMessage consumer does not pay for.
- The winner on full-size records can depend on how much of a record the consumer reads: every word in a "-full" cell, 1 word of 16 (one per 64 bytes) in the "-full-light" cell after it. Quote the two together, never one alone.
- In the "-light" cells 15 of 16 words of a record are written but not checked.
- Writing the payload, and in the "-full" cells reading it, is a large part of the cost of a full-size record, for every arm.
- pm-clone-window's producer polls for acknowledgements; its user would wake on them. In Firefox this understates the arm.
- Long frames of bounded arms include the harness's retry loop.
- records/s of a flat-out shared lane depends on how often its consumer runs dry: a slightly slower consumer can make the lane faster.
- The longest pause of the producer is the largest of a run's rounds, not their median. For an unbounded arm it includes the time after its cap.
- FR: a part of the CPU per record is the two 4 ms loops, which the idle row shows. Nothing is subtracted, so the ratios there are pulled towards 1.

| Run | Log | Started | HEAD | load1 start, end | Host |
|---|---|---|---|---|---|
| 1 | run-2026-12-17T18-19-13-690Z-ChromiumPlaywright.jsonl | 2026-12-17T18:19:13.690Z | 8eae805 | 1.11, 1.92 | quiet |
| 2 | run-2026-12-17T18-25-09-475Z-ChromiumPlaywright.jsonl | 2026-12-17T18:25:09.475Z | 8eae805 | 1.32, 1.53 | quiet |
| 3 | run-2026-12-17T18-31-05-183Z-ChromiumPlaywright.jsonl | 2026-12-17T18:31:05.183Z | 8eae805 | 1.21, 1.76 | quiet |

### F1, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.01, slow control 0.66 .. 0.66

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 55.0M .. 55.7M |  |  |
| mb-transfer | 396K .. 407K | 0.0072 .. 0.0074 | mb-shared ahead |
| pm-clone | 958K .. 976K | 0.017 .. 0.018 | mailbox ahead |
| pm-batch | 105M .. 108M | 1.89 .. 1.94 | postMessage ahead |
| rb | 25.7M .. 26.4M | 0.47 .. 0.48 | mailbox ahead |
| rb-batch | 161M .. 162M | 2.90 .. 2.94 | rb-batch ahead |
| sab | 3.17M .. 3.24M | 0.057 .. 0.059 | mailbox ahead |
| sab-batch | 79.1M .. 81.5M | 1.45 .. 1.48 | sab-batch ahead |
| comlink | not its job (it makes calls) |  |  |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-batch | rb | rb-batch | sab | sab-batch |
|---|---|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.4 ms .. 10.4 ms | 10.4 ms .. 10.4 ms | 10.7 ms .. 11.1 ms | 10.4 ms .. 10.6 ms | 10.4 ms .. 12.1 ms | 10.4 ms .. 10.4 ms | 10.4 ms .. 10.4 ms | 10.3 ms .. 10.4 ms | 10.3 ms .. 10.3 ms |
| longest pause of the producer, worst round | 0.1 ms .. 0.1 ms | 1.1 ms .. 1.1 ms | 4.3 ms .. 6.7 ms | 2.5 ms .. 4.1 ms | 2.6 ms .. 2.7 ms | 1.3 ms .. 1.4 ms | 0.7 ms .. 0.7 ms | 0.6 ms .. 3.9 ms | 1.1 ms .. 1.7 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.2 ms .. 0.3 ms

### F1, worker -> main

**records/s** (primary) -- A/A copy 0.98 .. 1.00, slow control 0.64 .. 0.64

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 56.9M .. 57.6M |  |  |
| mb-transfer | 368K .. 372K | 0.0064 .. 0.0065 | mb-shared ahead |
| pm-clone | 710K .. 728K | 0.012 .. 0.013 | mailbox ahead |
| pm-batch | 102M .. 103M | 1.77 .. 1.83 | postMessage ahead |
| rb | 25.8M .. 26.9M | 0.45 .. 0.47 | mailbox ahead |
| rb-batch | 138M .. 170M | 2.41 .. 2.97 | rb-batch ahead |
| sab | 2.77M .. 2.83M | 0.048 .. 0.050 | mailbox ahead |
| sab-batch | 130M .. 132M | 2.27 .. 2.31 | sab-batch ahead |
| comlink | not its job (it makes calls) |  |  |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-batch | rb | rb-batch | sab | sab-batch |
|---|---|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 9 .. 9 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.4 ms .. 10.4 ms | 10.4 ms .. 10.4 ms | 10.9 ms .. 12.4 ms | 100.1 ms .. 104.3 ms | 11.5 ms .. 11.9 ms | 10.3 ms .. 10.3 ms | 10.4 ms .. 13.6 ms | 10.4 ms .. 10.5 ms | 10.4 ms .. 10.4 ms |
| longest pause of the producer, worst round | 0.6 ms .. 0.8 ms | 0.5 ms .. 0.9 ms | 5.1 ms .. 5.5 ms | 2.3 ms .. 4.7 ms | 1.9 ms .. 2.4 ms | 0.3 ms .. 1.3 ms | 0.7 ms .. 0.8 ms | 0.4 ms .. 0.4 ms | 1.4 ms .. 1.5 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.4 ms .. 3.3 ms

### FR, main -> worker

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 251K .. 252K | kept up |
| mb-transfer | 251K .. 252K | kept up |
| pm-clone | 244K .. 246K | kept up |
| pm-batch | 252K .. 254K | kept up |
| rb | 250K .. 256K | kept up |
| rb-batch | 249K .. 256K | kept up |
| sab | 249K .. 252K | kept up |
| sab-batch | 252K .. 254K | kept up |
| comlink | not its job (it makes calls) |  |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-batch | idle | rb | rb-batch | sab | sab-batch |
|---|---|---|---|---|---|---|---|---|---|---|
| long frames per run (primary) | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.4 ms .. 10.4 ms | 10.3 ms .. 10.4 ms | 10.9 ms .. 12.1 ms | 10.7 ms .. 10.8 ms | 10.3 ms .. 10.4 ms | 10.4 ms .. 10.4 ms | 10.4 ms .. 10.4 ms | 10.3 ms .. 10.4 ms | 10.9 ms .. 11.1 ms | 10.4 ms .. 10.4 ms |

### FR, worker -> main

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 247K .. 255K | kept up |
| mb-transfer | 255K .. 256K | kept up |
| pm-clone | 253K .. 254K | kept up |
| pm-batch | 250K .. 252K | kept up |
| rb | 253K .. 254K | kept up |
| rb-batch | 247K .. 256K | kept up |
| sab | 251K .. 252K | kept up |
| sab-batch | 251K .. 254K | kept up |
| comlink | not its job (it makes calls) |  |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-batch | idle | rb | rb-batch | sab | sab-batch |
|---|---|---|---|---|---|---|---|---|---|---|
| long frames per run (primary) | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.4 ms .. 10.4 ms | 10.4 ms .. 10.4 ms | 12.0 ms .. 12.1 ms | 11.3 ms .. 12.4 ms | 10.3 ms .. 10.3 ms | 10.3 ms .. 10.4 ms | 10.4 ms .. 10.5 ms | 10.4 ms .. 10.4 ms | 10.4 ms .. 10.9 ms | 10.4 ms .. 10.4 ms |

## Firefox (Playwright) 153.0, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 6208a455, runs: 3, rounds in each: 5, 300 ms of sending, burn table firefox. Each range is the lowest and highest run median.

Packages: ringbuf.js 0.4.0 (7e7d18cf; rb, rb-batch), sabcom 0.1.232 (c6689a59; sab, sab-batch).

Read with the tables:

- An unbounded arm's records/s mixes the time it is being sent to with the time after its producer stopped. That favours postMessage.
- In SC an unbounded producer has stopped long before the end, while a mailbox producer keeps trying again on FULL; its CPU includes that.
- A record on a mailbox lane is only valid inside the callback. A consumer that keeps it pays for a copy that a postMessage consumer does not pay for.
- The winner on full-size records can depend on how much of a record the consumer reads: every word in a "-full" cell, 1 word of 16 (one per 64 bytes) in the "-full-light" cell after it. Quote the two together, never one alone.
- In the "-light" cells 15 of 16 words of a record are written but not checked.
- Writing the payload, and in the "-full" cells reading it, is a large part of the cost of a full-size record, for every arm.
- pm-clone-window's producer polls for acknowledgements; its user would wake on them. In Firefox this understates the arm.
- Long frames of bounded arms include the harness's retry loop.
- records/s of a flat-out shared lane depends on how often its consumer runs dry: a slightly slower consumer can make the lane faster.
- The longest pause of the producer is the largest of a run's rounds, not their median. For an unbounded arm it includes the time after its cap.
- FR: a part of the CPU per record is the two 4 ms loops, which the idle row shows. Nothing is subtracted, so the ratios there are pulled towards 1.

| Run | Log | Started | HEAD | load1 start, end | Host |
|---|---|---|---|---|---|
| 1 | run-2026-12-17T18-20-57-044Z-FirefoxPlaywright.jsonl | 2026-12-17T18:20:57.044Z | 8eae805 | 1.92, 1.67 | quiet |
| 2 | run-2026-12-17T18-26-52-711Z-FirefoxPlaywright.jsonl | 2026-12-17T18:26:52.711Z | 8eae805 | 1.53, 1.10 | quiet |
| 3 | run-2026-12-17T18-32-48-502Z-FirefoxPlaywright.jsonl | 2026-12-17T18:32:48.502Z | 8eae805 | 1.69, 1.73 | quiet |

### F1, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.01, slow control 0.66 .. 0.66

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 36.8M .. 37.3M |  |  |
| mb-transfer | 143K .. 145K | 0.0039 .. 0.0039 | mb-shared ahead |
| pm-clone | 524K .. 533K | 0.014 .. 0.014 | mailbox ahead |
| pm-batch | 53.8M .. 54.4M | 1.45 .. 1.47 | postMessage ahead |
| rb | 22.1M .. 22.7M | 0.60 .. 0.61 | mailbox ahead |
| rb-batch | 81.7M .. 82.6M | 2.20 .. 2.23 | rb-batch ahead |
| sab | 92.4K .. 93.6K | 0.0025 .. 0.0026 | mailbox ahead |
| sab-batch | 17.5M .. 17.6M | 0.47 .. 0.48 | mailbox ahead |
| comlink | not its job (it makes calls) |  |  |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-batch | rb | rb-batch | sab | sab-batch |
|---|---|---|---|---|---|---|---|---|---|
| long frames per run | 1 .. 2 | 1 .. 2 | 2 .. 3 | 1 .. 2 | 0 .. 2 | 2 .. 3 | 1 .. 2 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 52.9 ms .. 64.6 ms | 50.2 ms .. 63.1 ms | 64.5 ms .. 66.0 ms | 50.3 ms .. 54.2 ms | 50.0 ms .. 64.0 ms | 64.0 ms .. 66.0 ms | 51.0 ms .. 66.0 ms | 33.5 ms .. 43.3 ms | 33.1 ms .. 34.6 ms |
| longest pause of the producer, worst round | 1.0 ms .. 9.3 ms | 0.6 ms .. 0.6 ms | 10.4 ms .. 11.0 ms | 2.1 ms .. 2.2 ms | 0.8 ms .. 4.1 ms | 0.8 ms .. 0.9 ms | 0.3 ms .. 2.1 ms | 3.8 ms .. 3.8 ms | 0.7 ms .. 6.5 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.1 ms .. 7.8 ms

### F1, worker -> main

**records/s** (primary) -- A/A copy 0.99 .. 1.00, slow control 0.64 .. 0.66

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 36.5M .. 36.8M |  |  |
| mb-transfer | 138K .. 141K | 0.0038 .. 0.0039 | mb-shared ahead |
| pm-clone | 459K .. 468K | 0.013 .. 0.013 | mailbox ahead |
| pm-batch | 52.9M .. 53.6M | 1.45 .. 1.46 | postMessage ahead |
| rb | 22.8M .. 23.8M | 0.62 .. 0.64 | mailbox ahead |
| rb-batch | 81.2M .. 81.3M | 2.21 .. 2.23 | rb-batch ahead |
| sab | 99.6K .. 101K | 0.0027 .. 0.0028 | mailbox ahead |
| sab-batch | 18.1M .. 18.4M | 0.49 .. 0.50 | mailbox ahead |
| comlink | not its job (it makes calls) |  |  |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-batch | rb | rb-batch | sab | sab-batch |
|---|---|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 1 .. 2 | 0 .. 0 | 0 .. 1 | 2 .. 4 | 3 .. 4 | 1 .. 2 | 0 .. 0 |
| longest frame gap | 24.0 ms .. 24.0 ms | 22.5 ms .. 24.0 ms | 53.5 ms .. 67.3 ms | 26.8 ms .. 30.7 ms | 48.0 ms .. 51.0 ms | 66.0 ms .. 82.6 ms | 71.0 ms .. 75.1 ms | 50.9 ms .. 51.2 ms | 42.2 ms .. 43.5 ms |
| longest pause of the producer, worst round | 0.6 ms .. 3.6 ms | 0.7 ms .. 4.8 ms | 9.0 ms .. 17.4 ms | 14.4 ms .. 18.2 ms | 25.4 ms .. 32.3 ms | 0.6 ms .. 10.6 ms | 2.2 ms .. 2.7 ms | 2.7 ms .. 5.1 ms | 3.6 ms .. 5.1 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.7 ms .. 5.4 ms

### FR, main -> worker

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 250K .. 253K | kept up |
| mb-transfer | 252K .. 255K | kept up |
| pm-clone | 250K .. 251K | kept up |
| pm-batch | 251K .. 253K | kept up |
| rb | 247K .. 251K | kept up |
| rb-batch | 253K .. 262K | kept up |
| sab | 87.2K .. 88.7K | did not keep up (37.2% of the records due were there in time) |
| sab-batch | 251K .. 252K | kept up |
| comlink | not its job (it makes calls) |  |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-batch | idle | rb | rb-batch | sab | sab-batch |
|---|---|---|---|---|---|---|---|---|---|---|
| long frames per run (primary) | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 4 .. 4 | 0 .. 0 |
| longest frame gap | 22.9 ms .. 24.2 ms | 24.0 ms .. 25.5 ms | 23.7 ms .. 24.2 ms | 22.6 ms .. 22.8 ms | 24.0 ms .. 24.0 ms | 24.0 ms .. 25.5 ms | 22.6 ms .. 23.9 ms | 20.5 ms .. 24.0 ms | 491.7 ms .. 520.5 ms | 23.6 ms .. 23.9 ms |

### FR, worker -> main

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 253K .. 256K | kept up |
| mb-transfer | 255K .. 257K | kept up |
| pm-clone | 254K .. 254K | kept up |
| pm-batch | 249K .. 253K | kept up |
| rb | 254K .. 258K | kept up |
| rb-batch | 256K .. 258K | kept up |
| sab | 100K .. 101K | did not keep up (44% of the records due were there in time) |
| sab-batch | 252K .. 255K | kept up |
| comlink | not its job (it makes calls) |  |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-batch | idle | rb | rb-batch | sab | sab-batch |
|---|---|---|---|---|---|---|---|---|---|---|
| long frames per run (primary) | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 2 .. 3 | 0 .. 0 |
| longest frame gap | 22.5 ms .. 24.2 ms | 24.0 ms .. 24.0 ms | 22.6 ms .. 25.7 ms | 22.6 ms .. 24.0 ms | 24.0 ms .. 24.2 ms | 24.0 ms .. 24.5 ms | 24.0 ms .. 24.1 ms | 22.6 ms .. 24.0 ms | 51.0 ms .. 61.0 ms | 23.6 ms .. 25.6 ms |

## Node v26.8.2, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 6208a455, runs: 3, rounds in each: 7, 300 ms of sending, burn table node. Each range is the lowest and highest run median.

Packages: ringbuf.js 0.4.0 (7e7d18cf; rb, rb-batch), sabcom 0.1.232 (c6689a59; sab, sab-batch, sab-sync, sab-sync-batch).

Read with the tables:

- An unbounded arm's records/s mixes the time it is being sent to with the time after its producer stopped. That favours postMessage.
- In SC an unbounded producer has stopped long before the end, while a mailbox producer keeps trying again on FULL; its CPU includes that.
- A record on a mailbox lane is only valid inside the callback. A consumer that keeps it pays for a copy that a postMessage consumer does not pay for.
- The winner on full-size records can depend on how much of a record the consumer reads: every word in a "-full" cell, 1 word of 16 (one per 64 bytes) in the "-full-light" cell after it. Quote the two together, never one alone.
- In the "-light" cells 15 of 16 words of a record are written but not checked.
- Writing the payload, and in the "-full" cells reading it, is a large part of the cost of a full-size record, for every arm.
- pm-clone-window's producer polls for acknowledgements; its user would wake on them. In Firefox this understates the arm.
- Long frames of bounded arms include the harness's retry loop.
- records/s of a flat-out shared lane depends on how often its consumer runs dry: a slightly slower consumer can make the lane faster.
- The longest pause of the producer is the largest of a run's rounds, not their median. For an unbounded arm it includes the time after its cap.
- FR: a part of the CPU per record is the two 4 ms loops, which the idle row shows. Nothing is subtracted, so the ratios there are pulled towards 1.

| Run | Log | Started | HEAD | load1 start, end | Host |
|---|---|---|---|---|---|
| 1 | run-2026-12-17T18-16-51-053Z.jsonl | 2026-12-17T18:16:51.068Z | 8eae805 | 1.38, 1.11 | quiet |
| 2 | run-2026-12-17T18-22-46-787Z.jsonl | 2026-12-17T18:22:46.799Z | 8eae805 | 1.67, 1.32 | quiet |
| 3 | run-2026-12-17T18-28-42-265Z.jsonl | 2026-12-17T18:28:42.277Z | 8eae805 | 1.10, 1.21 | quiet |

### F1, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.64 .. 0.65

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 29.5M .. 29.8M |  |  |
| mb-transfer | 542K .. 545K | 0.018 .. 0.019 | mb-shared ahead |
| pm-clone | 2.31M .. 2.55M | 0.078 .. 0.085 | mailbox ahead |
| pm-batch | 57.1M .. 57.3M | 1.93 .. 1.94 | postMessage ahead |
| rb | 21.8M .. 22.1M | 0.73 .. 0.75 | mailbox ahead |
| rb-batch | 60.6M .. 60.9M | 2.03 .. 2.06 | rb-batch ahead |
| sab | 2.74M .. 2.76M | 0.092 .. 0.093 | mailbox ahead |
| sab-batch | 45.5M .. 45.7M | 1.53 .. 1.54 | sab-batch ahead |
| sab-sync | 7.55M .. 7.65M | 0.26 .. 0.26 | mailbox ahead |
| sab-sync-batch | 56.8M .. 56.9M | 1.90 .. 1.92 | sab-sync-batch ahead |
| comlink | not its job (it makes calls) |  |  |

**CPU per record, whole process** -- A/A copy 1.00 .. 1.01, slow control 1.88 .. 1.90

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 52.9 ns .. 53.4 ns |  |  |
| mb-transfer | 3.89 us .. 3.95 us | 72.63 .. 73.86 | mb-shared ahead |
| pm-clone | 692 ns .. 758 ns | 13.09 .. 14.17 | mailbox ahead |
| pm-batch | 15.4 ns .. 15.6 ns | 0.29 .. 0.29 | postMessage ahead |
| rb | 52.2 ns .. 53.7 ns | 0.98 .. 1.00 | no clear difference |
| rb-batch | 13.2 ns .. 13.3 ns | 0.25 .. 0.25 | rb-batch ahead |
| sab | 655 ns .. 662 ns | 12.42 .. 12.46 | mailbox ahead |
| sab-batch | 21.9 ns .. 22.0 ns | 0.41 .. 0.42 | sab-batch ahead |
| sab-sync | 256 ns .. 258 ns | 4.77 .. 4.81 | mailbox ahead |
| sab-sync-batch | 15.2 ns .. 15.3 ns | 0.28 .. 0.29 | sab-sync-batch ahead |
| comlink | not its job (it makes calls) |  |  |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-batch | rb | rb-batch | sab | sab-batch | sab-sync | sab-sync-batch |
|---|---|---|---|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 23.1 ns .. 23.4 ns | 23.2 ns .. 23.4 ns | 1.85 us .. 1.87 us | 231 ns .. 268 ns | 7.31 ns .. 7.39 ns | 35.0 ns .. 35.6 ns | 5.82 ns .. 5.85 ns | 371 ns .. 372 ns | 11.8 ns .. 11.8 ns | 123 ns .. 124 ns | 7.28 ns .. 7.30 ns |
| CPU per record, consumer thread | 27.1 ns .. 27.3 ns | 27.0 ns .. 27.5 ns | 1.79 us .. 1.81 us | 407 ns .. 436 ns | 6.71 ns .. 6.77 ns | 13.4 ns .. 14.2 ns | 5.70 ns .. 5.75 ns | 224 ns .. 227 ns | 7.03 ns .. 7.10 ns | 120 ns .. 121 ns | 6.15 ns .. 6.16 ns |
| GC events per million records, producer, minor | 0.337 .. 0.340 | 0.340 .. 0.342 | 409 .. 412 | 0.828 .. 1.05 | 0.891 .. 0.894 | 0.306 .. 0.310 | 0.278 .. 0.279 | 1014 .. 1017 | 6.00 .. 6.03 | 61.0 .. 61.1 | 0.539 .. 0.596 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 2.8 B .. 2.8 B | 2.8 B .. 2.9 B | 915.5 B .. 937.1 B | 15.7 B .. 20.3 B | 2.8 B .. 2.8 B | 3.2 B .. 3.7 B | 1.4 B .. 1.5 B | 2282.2 B .. 2389.1 B | 12.5 B .. 13.1 B | 116.4 B .. 122.9 B | 2.2 B .. 2.3 B |
| GC events per million records, consumer, minor | 4.24 .. 4.30 | 4.25 .. 4.30 | 247 .. 250 | 83.1 .. 83.2 | 1.01 .. 1.03 | 0.622 .. 0.743 | 0.222 .. 0.224 | 60.7 .. 61.0 | 0.373 .. 0.374 | 47.2 .. 60.8 | 0.359 .. 0.359 |
| GC events per million records, consumer, major | 0.113 .. 0.114 | 0.113 .. 0.114 | 6.12 .. 6.19 | 0.828 .. 1.05 | 0.0594 .. 0.0596 | 0.153 .. 0.155 | 0.0556 .. 0.0558 | 1.24 .. 1.24 | 0.0746 .. 0.0749 | 0.443 .. 0.448 | 0.0598 .. 0.0599 |
| GC events per million records, consumer, incremental | 0.113 .. 0.114 | 0.113 .. 0.114 | 6.10 .. 6.19 | 0.828 .. 1.05 | 0.0594 .. 0.0595 | 0.153 .. 0.155 | 0.0556 .. 0.0558 | 1.24 .. 1.24 | 0.0746 .. 0.0747 | 0.443 .. 0.448 | 0.0598 .. 0.0599 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 15.8 B .. 16.1 B | 16.0 B .. 16.3 B | 987.1 B .. 987.6 B | 353.4 B .. 356.5 B | 2.6 B .. 2.6 B | 3.7 B .. 3.8 B | 1.4 B .. 1.5 B | 123.8 B .. 125.6 B | 1.5 B .. 1.6 B | 114.0 B .. 115.1 B | 1.4 B .. 1.4 B |
| refusals per run | 117 .. 120 | 113 .. 129 | 205 .. 224 | 0 .. 0 | 0 .. 0 | 37 .. 48 | 178 .. 218 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 1024 .. 1024 | 1024 .. 1024 | 1024 .. 1024 | 367616 .. 553728 | 23552 .. 25344 | 1024 .. 1024 | 1536 .. 1536 | 256 .. 256 | 2048 .. 2048 | 256 .. 256 | 1792 .. 2048 |
| growth of peak memory | 12.6 MB .. 12.8 MB | 12.5 MB .. 12.7 MB | 14.7 MB .. 15.3 MB | 122.2 MB .. 167.1 MB | 25.1 MB .. 27.0 MB | 8.9 MB .. 9.0 MB | 8.8 MB .. 8.9 MB | 15.5 MB .. 15.9 MB | 15.5 MB .. 16.3 MB | 9.1 MB .. 11.7 MB | 14.7 MB .. 15.4 MB |
| longest pause of the producer, worst round | 0.7 ms .. 1.2 ms | 1.2 ms .. 1.3 ms | 1.7 ms .. 2.2 ms | 0.4 ms .. 0.8 ms | 0.4 ms .. 0.7 ms | 0.6 ms .. 0.8 ms | 0.7 ms .. 1.4 ms | 0.7 ms .. 1.0 ms | 0.7 ms .. 2.5 ms | 0.9 ms .. 1.8 ms | 0.7 ms .. 1.6 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.5 ms .. 1.3 ms

### F1, worker -> main

**records/s** (primary) -- A/A copy 0.99 .. 1.00, slow control 0.65 .. 0.66

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 29.3M .. 29.5M |  |  |
| mb-transfer | 452K .. 457K | 0.015 .. 0.016 | mb-shared ahead |
| pm-clone | 1.86M .. 1.89M | 0.063 .. 0.065 | mailbox ahead |
| pm-batch | 56.7M .. 57.1M | 1.93 .. 1.94 | postMessage ahead |
| rb | 21.6M .. 22.5M | 0.74 .. 0.76 | mailbox ahead |
| rb-batch | 60.6M .. 60.7M | 2.06 .. 2.07 | rb-batch ahead |
| sab | 2.53M .. 2.54M | 0.086 .. 0.087 | mailbox ahead |
| sab-batch | 52.7M .. 52.8M | 1.78 .. 1.80 | sab-batch ahead |
| comlink | not its job (it makes calls) |  |  |

**CPU per record, whole process** -- A/A copy 0.99 .. 1.00, slow control 1.89 .. 1.90

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 54.0 ns .. 54.7 ns |  |  |
| mb-transfer | 4.58 us .. 4.64 us | 84.48 .. 85.49 | mb-shared ahead |
| pm-clone | 834 ns .. 847 ns | 15.06 .. 15.49 | mailbox ahead |
| pm-batch | 15.9 ns .. 16.2 ns | 0.30 .. 0.30 | postMessage ahead |
| rb | 51.2 ns .. 58.1 ns | 0.95 .. 1.07 | no clear difference |
| rb-batch | 13.3 ns .. 13.3 ns | 0.24 .. 0.25 | rb-batch ahead |
| sab | 708 ns .. 713 ns | 12.94 .. 13.23 | mailbox ahead |
| sab-batch | 18.8 ns .. 19.0 ns | 0.34 .. 0.35 | sab-batch ahead |
| comlink | not its job (it makes calls) |  |  |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-batch | rb | rb-batch | sab | sab-batch |
|---|---|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 23.5 ns .. 23.8 ns | 23.5 ns .. 23.7 ns | 2.10 us .. 2.12 us | 243 ns .. 248 ns | 7.31 ns .. 7.55 ns | 34.5 ns .. 36.0 ns | 5.92 ns .. 5.94 ns | 245 ns .. 247 ns | 7.05 ns .. 7.16 ns |
| CPU per record, consumer thread | 27.5 ns .. 27.7 ns | 27.3 ns .. 27.5 ns | 2.16 us .. 2.18 us | 543 ns .. 553 ns | 7.06 ns .. 7.20 ns | 13.2 ns .. 18.2 ns | 5.66 ns .. 5.67 ns | 401 ns .. 404 ns | 9.30 ns .. 9.40 ns |
| GC events per million records, producer, minor | 0.229 .. 0.230 | 0.229 .. 0.230 | 255 .. 257 | 0.909 .. 0.941 | 0.889 .. 0.896 | 0.151 .. 0.156 | 0.223 .. 0.225 | 60.8 .. 61.3 | 0.568 .. 0.568 |
| GC events per million records, producer, major | 0.114 .. 0.115 | 0.114 .. 0.115 | 7.25 .. 7.34 | 0 .. 0.819 | 0.0593 .. 0.0601 | 0.151 .. 0.156 | 0.0557 .. 0.0559 | 1.34 .. 1.35 | 0.0631 .. 0.0632 |
| GC events per million records, producer, incremental | 0.114 .. 0.115 | 0.114 .. 0.115 | 7.25 .. 7.34 | 0 .. 0.819 | 0.0593 .. 0.0601 | 0.151 .. 0.156 | 0.0557 .. 0.0559 | 1.34 .. 1.35 | 0.0631 .. 0.0632 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 2.3 B .. 2.4 B | 2.3 B .. 2.4 B | 1016.0 B .. 1024.7 B | 21.6 B .. 24.6 B | 2.6 B .. 2.7 B | 3.4 B .. 3.6 B | 1.5 B .. 1.6 B | 127.6 B .. 128.8 B | 2.2 B .. 2.2 B |
| GC events per million records, consumer, minor | 8.51 .. 8.68 | 8.63 .. 8.74 | 485 .. 488 | 165 .. 165 | 1.08 .. 1.09 | 0.895 .. 0.936 | 0.334 .. 0.336 | 1085 .. 1086 | 5.59 .. 5.62 |
| GC events per million records, consumer, major | 0.114 .. 0.115 | 0.114 .. 0.115 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0.0630 .. 0.0631 |
| GC events per million records, consumer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 17.5 B .. 17.8 B | 17.6 B .. 17.9 B | 994.8 B .. 1001.3 B | 353.9 B .. 354.6 B | 2.8 B .. 2.8 B | 3.3 B .. 3.6 B | 1.2 B .. 1.4 B | 2333.4 B .. 2369.5 B | 11.5 B .. 11.5 B |
| refusals per run | 168 .. 178 | 165 .. 178 | 19603 .. 21458 | 0 .. 0 | 0 .. 0 | 10 .. 15 | 190 .. 238 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 1024 .. 1024 | 1024 .. 1024 | 1024 .. 1024 | 634368 .. 668416 | 8192 .. 19712 | 1024 .. 1024 | 1536 .. 1536 | 256 .. 256 | 2048 .. 2048 |
| growth of peak memory | 9.3 MB .. 9.4 MB | 9.4 MB .. 9.7 MB | 14.2 MB .. 14.3 MB | 165.0 MB .. 173.9 MB | 23.3 MB .. 30.2 MB | 7.2 MB .. 7.5 MB | 7.7 MB .. 8.0 MB | 10.2 MB .. 10.3 MB | 14.0 MB .. 14.5 MB |
| longest pause of the producer, worst round | 1.2 ms .. 1.4 ms | 1.0 ms .. 1.6 ms | 2.0 ms .. 2.2 ms | 0.2 ms .. 0.4 ms | 0.8 ms .. 1.0 ms | 0.8 ms .. 0.9 ms | 1.0 ms .. 1.1 ms | 0.7 ms .. 1.4 ms | 1.1 ms .. 1.4 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.0 ms .. 1.2 ms

### FR, main -> worker

**CPU per record, whole process** (primary) -- A/A copy 0.95 .. 1.02, slow control 1.62 .. 1.74

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 354 ns .. 368 ns |  |  |
| mb-transfer | 2.98 us .. 3.02 us | 8.19 .. 8.60 | mb-shared ahead |
| pm-clone | 1.77 us .. 1.80 us | 4.76 .. 4.95 | mailbox ahead |
| pm-batch | 368 ns .. 459 ns | 1.06 .. 1.22 | no clear difference |
| idle | 109 ns .. 112 ns | none: it sends nothing; per record due |  |
| rb | 464 ns .. 490 ns | 1.29 .. 1.38 | mailbox ahead |
| rb-batch | 380 ns .. 385 ns | 1.03 .. 1.08 | no clear difference |
| sab | 1.88 us .. 1.97 us | 5.18 .. 5.28 | mailbox ahead |
| sab-batch | 414 ns .. 428 ns | 1.13 .. 1.21 | mailbox ahead |
| sab-sync | 1.16 us .. 1.18 us | 3.15 .. 3.38 | mailbox ahead |
| sab-sync-batch | 279 ns .. 287 ns | 0.79 .. 0.80 | sab-sync-batch ahead |
| comlink | not its job (it makes calls) |  |  |

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 253K .. 255K | kept up |
| mb-transfer | 251K .. 254K | kept up |
| pm-clone | 249K .. 251K | kept up |
| pm-batch | 251K .. 254K | kept up |
| rb | 252K .. 253K | kept up |
| rb-batch | 251K .. 252K | kept up |
| sab | 249K .. 253K | kept up |
| sab-batch | 251K .. 253K | kept up |
| sab-sync | 250K .. 251K | kept up |
| sab-sync-batch | 252K .. 253K | kept up |
| comlink | not its job (it makes calls) |  |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-batch | idle | rb | rb-batch | sab | sab-batch | sab-sync | sab-sync-batch |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 116 ns .. 120 ns | 118 ns .. 121 ns | 1.10 us .. 1.15 us | 533 ns .. 563 ns | 87.8 ns .. 91.5 ns | 45.8 ns .. 47.1 ns | 170 ns .. 176 ns | 80.9 ns .. 83.3 ns | 813 ns .. 842 ns | 106 ns .. 107 ns | 416 ns .. 426 ns | 85.8 ns .. 91.3 ns |
| CPU per record, consumer thread | 94.8 ns .. 98.5 ns | 95.6 ns .. 99.6 ns | 1.46 us .. 1.48 us | 947 ns .. 957 ns | 101 ns .. 122 ns | 50.1 ns .. 53.4 ns | 83.7 ns .. 90.7 ns | 81.6 ns .. 86.1 ns | 517 ns .. 544 ns | 65.8 ns .. 66.3 ns | 398 ns .. 406 ns | 68.8 ns .. 72.3 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 160 .. 160 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 1080 .. 1080 | 0 .. 0 | 53.3 .. 53.3 | 0 .. 0 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 74.3 B .. 76.3 B | 72.0 B .. 80.3 B | 422.3 B .. 433.3 B | 67.9 B .. 73.1 B | 58.5 B .. 64.6 B | 21.7 B .. 22.9 B | 75.5 B .. 100.1 B | 74.0 B .. 81.1 B | 2343.9 B .. 2410.3 B | 67.8 B .. 79.0 B | 178.4 B .. 180.4 B | 60.0 B .. 69.4 B |
| GC events per million records, consumer, minor | 0 .. 0 | 0 .. 0 | 200 .. 200 | 200 .. 200 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 53.3 .. 66.7 | 0 .. 0 | 66.7 .. 66.7 | 0 .. 0 |
| GC events per million records, consumer, major | 0 .. 0 | 0 .. 0 | 13.3 .. 13.3 | 13.3 .. 13.3 | 0 .. 13.3 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 13.3 .. 13.3 | 0 .. 0 | 13.3 .. 13.3 | 0 .. 0 |
| GC events per million records, consumer, incremental | 0 .. 0 | 0 .. 0 | 13.3 .. 13.3 | 13.3 .. 13.3 | 0 .. 13.3 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 13.3 .. 13.3 | 0 .. 0 | 13.3 .. 13.3 | 0 .. 0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 81.0 B .. 88.2 B | 81.0 B .. 92.2 B | 855.6 B .. 869.5 B | 477.6 B .. 484.5 B | 97.8 B .. 109.6 B | 43.1 B .. 45.9 B | 93.9 B .. 113.2 B | 90.6 B .. 96.5 B | 218.6 B .. 233.9 B | 51.7 B .. 57.2 B | 211.6 B .. 217.4 B | 54.6 B .. 56.1 B |
| refusals per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 2048 .. 2048 | 2048 .. 2048 | 2048 .. 2048 | 1280 .. 1280 | 1536 .. 1792 | 0 .. 0 | 2048 .. 2048 | 2048 .. 2560 | 256 .. 256 | 1536 .. 1792 | 256 .. 256 | 1792 .. 2048 |
| growth of peak memory | 3.8 MB .. 3.9 MB | 3.7 MB .. 3.8 MB | 13.8 MB .. 14.1 MB | 7.5 MB .. 7.6 MB | 5.3 MB .. 5.8 MB | 0.2 MB .. 0.2 MB | 4.3 MB .. 4.4 MB | 4.5 MB .. 4.6 MB | 9.9 MB .. 10.1 MB | 5.8 MB .. 5.8 MB | 8.3 MB .. 8.3 MB | 3.9 MB .. 3.9 MB |

### FR, worker -> main

**CPU per record, whole process** (primary) -- A/A copy 0.98 .. 1.02, slow control 1.71 .. 1.74

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 357 ns .. 363 ns |  |  |
| mb-transfer | 2.99 us .. 3.06 us | 8.38 .. 8.55 | mb-shared ahead |
| pm-clone | 1.79 us .. 1.81 us | 4.90 .. 5.02 | mailbox ahead |
| pm-batch | 352 ns .. 359 ns | 0.97 .. 0.99 | no clear difference |
| idle | 108 ns .. 115 ns | none: it sends nothing; per record due |  |
| rb | 461 ns .. 486 ns | 1.29 .. 1.34 | mailbox ahead |
| rb-batch | 372 ns .. 379 ns | 1.03 .. 1.06 | no clear difference |
| sab | 1.83 us .. 1.85 us | 5.05 .. 5.14 | mailbox ahead |
| sab-batch | 326 ns .. 331 ns | 0.91 .. 0.94 | no clear difference |
| comlink | not its job (it makes calls) |  |  |

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 253K .. 254K | kept up |
| mb-transfer | 251K .. 253K | kept up |
| pm-clone | 249K .. 251K | kept up |
| pm-batch | 251K .. 253K | kept up |
| rb | 249K .. 255K | kept up |
| rb-batch | 252K .. 255K | kept up |
| sab | 250K .. 253K | kept up |
| sab-batch | 251K .. 253K | kept up |
| comlink | not its job (it makes calls) |  |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-batch | idle | rb | rb-batch | sab | sab-batch |
|---|---|---|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 122 ns .. 125 ns | 123 ns .. 127 ns | 1.05 us .. 1.08 us | 475 ns .. 481 ns | 91.9 ns .. 92.2 ns | 49.8 ns .. 51.7 ns | 171 ns .. 177 ns | 82.3 ns .. 84.7 ns | 514 ns .. 525 ns | 85.1 ns .. 90.4 ns |
| CPU per record, consumer thread | 94.1 ns .. 95.9 ns | 94.4 ns .. 96.9 ns | 1.53 us .. 1.59 us | 1.09 us .. 1.10 us | 91.2 ns .. 94.1 ns | 47.8 ns .. 48.3 ns | 82.4 ns .. 87.9 ns | 78.8 ns .. 80.4 ns | 811 ns .. 831 ns | 116 ns .. 120 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 80 .. 80 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 66.7 .. 66.7 | 0 .. 0 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 13.3 .. 13.3 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 13.3 .. 13.3 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 13.3 .. 13.3 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 13.3 .. 13.3 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 86.9 B .. 97.4 B | 85.3 B .. 94.8 B | 401.0 B .. 409.3 B | 73.7 B .. 82.2 B | 84.9 B .. 90.4 B | 42.2 B .. 45.7 B | 111.3 B .. 116.6 B | 108.2 B .. 119.3 B | 221.6 B .. 222.4 B | 89.6 B .. 93.4 B |
| GC events per million records, consumer, minor | 0 .. 0 | 0 .. 0 | 360 .. 373 | 200 .. 200 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 1093 .. 1093 | 0 .. 0 |
| GC events per million records, consumer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 69.1 B .. 82.9 B | 81.5 B .. 89.3 B | 873.5 B .. 908.6 B | 508.0 B .. 512.3 B | 93.7 B .. 96.3 B | 31.1 B .. 31.4 B | 89.0 B .. 100.6 B | 80.4 B .. 97.1 B | 2346.0 B .. 2371.8 B | 78.9 B .. 81.5 B |
| refusals per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 2048 .. 2048 | 2048 .. 2048 | 2048 .. 2048 | 1536 .. 1536 | 1792 .. 2048 | 0 .. 0 | 2048 .. 2048 | 2048 .. 2560 | 256 .. 256 | 2048 .. 2048 |
| growth of peak memory | 4.0 MB .. 4.0 MB | 4.0 MB .. 4.1 MB | 14.8 MB .. 14.9 MB | 7.0 MB .. 7.1 MB | 5.2 MB .. 5.2 MB | 0.2 MB .. 0.3 MB | 4.3 MB .. 4.3 MB | 4.5 MB .. 4.5 MB | 9.4 MB .. 10.2 MB | 4.2 MB .. 4.3 MB |

Read with the tables of scenario 1:

- ringbuf.js has no wake-up, so rb's consumer polls: its CPU per record includes empty polls, and its user pays them while nothing arrives.
- A mailbox lane has no batch push: rb-batch and sab-batch have no counterpart on it.
- Where sabcom's error is a "Write timeout": a known possible cause is a wake-up that sabcom 0.1.232 can lose (a writer then waits on a ring that is already empty); a reader that stopped gives the same text.
- In FR rb's consumer pops in the application's own 4 ms loop, as the mailbox drains there; sabcom's consumer wakes by itself in both cells, as its API does.
- sab-sync and sab-sync-batch call writeSync() on the main thread. Node allows that; a browser's main thread can only use sab and sab-batch.
- Bytes per record contain the harness's own loop and V8's warm-up, in every arm.
- "Lossless" is said of a mailbox lane only, and holds while both ends live: at an abrupt end of the consumer up to CAP records per path, 2 x CAP around a switch to messages, can be accepted and never delivered; what was delivered is always a prefix.
- A scenario that is not what a library is made for is no defeat of that library.

# 2. One occasional call with a reply

## Chromium (Playwright) 151.0.7922.34, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 6208a455.

| Run | Log | Started | HEAD | load1 | Host |
|---|---|---|---|---|---|
| 1 | run-2026-12-17T18-34-38-635Z-s2-ChromiumPlaywright.jsonl | 2026-12-17T18:34:38.635Z | 8eae805 | 1.67 | quiet |
| 2 | run-2026-12-17T18-36-37-415Z-s2-ChromiumPlaywright.jsonl | 2026-12-17T18:36:37.415Z | 8eae805 | 1.13 | quiet |
| 3 | run-2026-12-17T18-38-36-859Z-s2-ChromiumPlaywright.jsonl | 2026-12-17T18:38:36.859Z | 8eae805 | 1.06 | quiet |

Rounds in each run: 5. Each range is the lowest and highest run value. A/A copy 1.00 .. 1.00, slow control 2.00 .. 2.00

| Arm | Median, call to reply | 95th percentile | Ratio to lw-call | Reading | Lines of code |
|---|---|---|---|---|---|
| lw-call | 80.0 us .. 80.0 us | 95.0 us .. 100 us | 1 | the reference | 8 + 0 = 8 |
| comlink | 110 us .. 110 us | 135 us .. 140 us | 1.37 .. 1.38 | lw-call ahead | 6 + 3 = 9 |
| pm-call | 75.0 us .. 75.0 us | 90.0 us .. 90.0 us | 0.94 .. 0.94 | no clear difference | 15 + 4 = 19 |
| sab-call | 65.0 us .. 65.0 us | 85.0 us .. 85.0 us | 0.81 .. 0.81 | no clear difference | 10 + 9 = 19 |
| ringbuf.js | not its job (it moves records, it makes no calls) | not its job | not its job | not its job | not its job |
| the mailbox | not its job (it moves records, it makes no calls) | not its job | not its job | not its job | not its job |

## Firefox (Playwright) 153.0, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 6208a455.

| Run | Log | Started | HEAD | load1 | Host |
|---|---|---|---|---|---|
| 1 | run-2026-12-17T18-35-33-511Z-s2-FirefoxPlaywright.jsonl | 2026-12-17T18:35:33.511Z | 8eae805 | 1.28 | quiet |
| 2 | run-2026-12-17T18-37-32-246Z-s2-FirefoxPlaywright.jsonl | 2026-12-17T18:37:32.246Z | 8eae805 | 1.28 | quiet |
| 3 | run-2026-12-17T18-39-31-707Z-s2-FirefoxPlaywright.jsonl | 2026-12-17T18:39:31.707Z | 8eae805 | 1.01 | quiet |

Rounds in each run: 5. Each range is the lowest and highest run value. A/A copy 1.00 .. 1.20, slow control 2.60 .. 2.80

| Arm | Median, call to reply | 95th percentile | Ratio to lw-call | Reading | Lines of code |
|---|---|---|---|---|---|
| lw-call | 100 us .. 100 us | 140 us .. 160 us | 1 | the reference | 8 + 0 = 8 |
| comlink | 160 us .. 180 us | 220 us .. 240 us | 1.60 .. 1.80 | lw-call ahead | 6 + 3 = 9 |
| pm-call | 100 us .. 100 us | 120 us .. 240 us | 1.00 .. 1.00 | no clear difference | 15 + 4 = 19 |
| sab-call | 120 us .. 120 us | 160 us .. 160 us | 1.20 .. 1.20 | no clear difference | 10 + 9 = 19 |
| ringbuf.js | not its job (it moves records, it makes no calls) | not its job | not its job | not its job | not its job |
| the mailbox | not its job (it moves records, it makes no calls) | not its job | not its job | not its job | not its job |

Read with the tables of scenario 2:

- The ratio is to lw-call within a run: the median of the ratios round by round. "ahead" needs every run outside 0.80 to 1.25, the band the A/A copy must stay in.
- Lines of code: page + worker, without blank and comment lines, imports included, in the files the run used. With one file for both threads all of them count for the page.
- One call at a time, one every 5 ms: this says nothing about many calls at once.
- Where sabcom's error is a "Write timeout": a known possible cause is a wake-up that sabcom 0.1.232 can lose (a writer then waits on a ring that is already empty); a reader that stopped gives the same text.
- A scenario that is not what a library is made for is no defeat of that library.

# 3. The consumer stalls, the producer does not

## Chromium (Playwright) 151.0.7922.34, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 6208a455. Counts, not timings: the host need not be quiet.

| Run | Log | Started | HEAD | load1 | Host |
|---|---|---|---|---|---|
| log 1 | run-2026-12-17T18-42-50-549Z-s3-ChromiumPlaywright.jsonl | 2026-12-17T18:42:50.549Z | 8eae805 | 1.20 | quiet |

| Arm | Runs | Taken before the first refusal | How the producer was told | Taken during the stall | Still pending | Delivered | Taken, never delivered | Twice | Damaged | In order |
|---|---|---|---|---|---|---|---|---|---|---|
| mb-shared | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes |
| mb-transfer | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes |
| pm-clone | 3 | never refused | not told | 1,000,000 | 0 | 1,000,000 | 0 | 0 | 0 | yes |
| rb | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes |
| sab | 3 | 256 | rejected promise: `Write timeout waiting for channel space` | 256 | 1 | 257 | 0 | 0 | 0 | yes |
| comlink | 3 | never refused | not told | 0 | 1 | 1 | 0 | 0 | 0 | yes |

## Firefox (Playwright) 153.0, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 6208a455. Counts, not timings: the host need not be quiet.

| Run | Log | Started | HEAD | load1 | Host |
|---|---|---|---|---|---|
| log 1 | run-2026-12-17T18-49-43-359Z-s3-FirefoxPlaywright.jsonl | 2026-12-17T18:49:43.359Z | 8eae805 | 1.04 | quiet |

| Arm | Runs | Taken before the first refusal | How the producer was told | Taken during the stall | Still pending | Delivered | Taken, never delivered | Twice | Damaged | In order |
|---|---|---|---|---|---|---|---|---|---|---|
| mb-shared | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes |
| mb-transfer | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes |
| pm-clone | 3 | never refused | not told | 1,000,000 | 0 | 1,000,000 | 0 | 0 | 0 | yes |
| rb | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes |
| sab | 3 | 256 | rejected promise: `Write timeout waiting for channel space` | 256 | 1 | 257 | 0 | 0 | 0 | yes |
| comlink | 3 | never refused | not told | 0 | 1 | 1 | 0 | 0 | 0 | yes |

## Node v26.8.2, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 6208a455. Counts, not timings: the host need not be quiet.

| Run | Log | Started | HEAD | load1 | Host |
|---|---|---|---|---|---|
| log 1 | run-2026-12-17T18-40-35-924Z-s3-Node.jsonl | 2026-12-17T18:40:35.936Z | 8eae805 | 1.45 | quiet |

| Arm | Runs | Taken before the first refusal | How the producer was told | Taken during the stall | Still pending | Delivered | Taken, never delivered | Twice | Damaged | In order | Growth of RSS | V8 heap | external |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| mb-shared | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes | under 8 MB | under 8 MB | under 8 MB |
| mb-transfer | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes | under 8 MB | under 8 MB | under 8 MB |
| pm-clone | 3 | never refused | not told | 1,000,000 | 0 | 1,000,000 | 0 | 0 | 0 | yes | 249.7 MB .. 249.8 MB | under 8 MB | under 8 MB |
| rb | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes | under 8 MB | under 8 MB | under 8 MB |
| sab | 3 | 256 | rejected promise: `Write timeout waiting for channel space` | 256 | 1 | 257 | 0 | 0 | 0 | yes | under 8 MB | under 8 MB | under 8 MB |
| comlink | 3 | never refused | not told | 0 | 1 | 1 | 0 | 0 | 0 | yes | under 8 MB | under 8 MB | under 8 MB |

Read with the tables of scenario 3:

- The worker is blocked for 6 s and then reads on. A single number: the same in every run; else the lowest and the highest.
- comlink awaits one call per record. Such a call is never refused: it stays pending, and nobody is told.
- "never refused": nothing holds the producer back, and what it sent waits in memory.
- The 6 s are more than sabcom's default timeout of 5 s, so that its own way of telling the producer is seen.
- Memory: the highest sample of the main thread's loop during the stall less the one before it. The producer's own loop is in every number: an arm that refuses every record reads the same growth as mb-shared and rb, an open call almost none. Small values are not a library's and do not compare; memory allocated before the stall is not counted. So a growth below 8 MB reads "under 8 MB"; the numbers are in the log and in --json.
- ringbuf.js has no wake-up, so rb's consumer polls: its CPU per record includes empty polls, and its user pays them while nothing arrives.
- Where sabcom's error is a "Write timeout": a known possible cause is a wake-up that sabcom 0.1.232 can lose (a writer then waits on a ring that is already empty); a reader that stopped gives the same text.
- "Lossless" is said of a mailbox lane only, and holds while both ends live: at an abrupt end of the consumer up to CAP records per path, 2 x CAP around a switch to messages, can be accepted and never delivered; what was delivered is always a prefix.
- A scenario that is not what a library is made for is no defeat of that library.

# 4. The worker ends mid-stream

## Chromium (Playwright) 151.0.7922.34, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 6208a455. Counts, not timings: the host need not be quiet.

| Run | Log | Started | HEAD | load1 | Host |
|---|---|---|---|---|---|
| log 1 | run-2026-12-17T18-45-01-991Z-s4-ChromiumPlaywright.jsonl | 2026-12-17T18:45:01.991Z | 8eae805 | 1.69 | quiet |

| Arm | Way | Runs | Taken | Delivered by the first worker | by the second | Lost | Twice | Damaged | In order | What told the producer | The same channel again | Error |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| mb-shared | a: terminate(), a new worker | 3 | 40,000 | 19,000 .. 19,239 | 20,000 | 761 .. 1,000 | 0 | 0 | yes | return value: `push() returned 4 (mailbox.RETIRED)` | new channel | none |
| mb-shared | b: close(), no new worker | 3 | 36,384 | 20,000 | 0 | 16,384 | 0 | 0 | yes | not told: `only "no room", from 36,384 taken on` | not tried | none |
| mb-transfer | a: terminate(), a new worker | 3 | 40,000 | 19,000 | 20,000 | 1,000 | 0 | 0 | yes | return value: `push() returned 4 (mailbox.RETIRED)` | new channel | none |
| mb-transfer | b: close(), no new worker | 3 | 36,384 | 20,000 | 0 | 16,384 | 0 | 0 | yes | not told: `only "no room", from 36,384 taken on` | not tried | none |
| pm-clone | a: terminate(), a new worker | 3 | 40,000 | 20,000 | 20,000 | 0 | 0 | 0 | yes | not told | new channel | none |
| pm-clone | b: close(), no new worker | 3 | 40,000 | 20,000 | 0 | 20,000 | 0 | 0 | yes | not told | not tried | none |
| rb | a: terminate(), a new worker | 3 | 40,000 | 19,000 | 21,000 | 0 | 0 | 0 | yes | not told | yes | none |
| rb | b: close(), no new worker | 3 | 36,384 .. 37,384 | 20,000 .. 21,000 | 0 | 16,384 | 0 | 0 | yes | not told: `only "no room", from 36,384 taken on` in 2 of 3 runs; not told: `only "no room", from 37,384 taken on` in 1 of 3 runs | not tried | none |
| sab | a: terminate(), a new worker | 3 | 40,000 | 20,000 | 20,000 | 0 | 0 | 0 | yes | not told | new channel: `the old buffer in the new worker: SharedArrayBuffer channel already claimed by two endpoints` | none |
| sab | b: close(), no new worker | 3 | 20,735 | 20,480 | 0 | 255 | 0 | 0 | yes | rejected promise: `Write timeout waiting for channel space` | not tried | none |
| comlink | a: terminate(), a new worker | 3 | 40,000 | 20,000 | 20,000 | 0 | 0 | 0 | yes | not told | new channel | none |
| comlink | b: close(), no new worker | 3 | 20,000 | 20,000 | 0 | 0 | 0 | 0 | yes | not told: `one call is open and stays open` | not tried | none |

## Firefox (Playwright) 153.0, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 6208a455. Counts, not timings: the host need not be quiet.

| Run | Log | Started | HEAD | load1 | Host |
|---|---|---|---|---|---|
| log 1 | run-2026-12-17T18-51-57-907Z-s4-FirefoxPlaywright.jsonl | 2026-12-17T18:51:57.907Z | 8eae805 | 1.12 | quiet |

| Arm | Way | Runs | Taken | Delivered by the first worker | by the second | Lost | Twice | Damaged | In order | What told the producer | The same channel again | Error |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| mb-shared | a: terminate(), a new worker | 3 | 40,000 | 19,000 .. 19,114 | 20,000 | 886 .. 1,000 | 0 | 0 | yes | return value: `push() returned 4 (mailbox.RETIRED)` | new channel | none |
| mb-shared | b: close(), no new worker | 3 | 36,384 .. 36,399 | 20,000 .. 20,015 | 0 | 16,384 | 0 | 0 | yes | not told: `only "no room", from 36,384 taken on` in 2 of 3 runs; not told: `only "no room", from 36,399 taken on` in 1 of 3 runs | not tried | none |
| mb-transfer | a: terminate(), a new worker | 3 | 40,000 | 19,000 | 20,000 | 1,000 | 0 | 0 | yes | return value: `push() returned 4 (mailbox.RETIRED)` | new channel | none |
| mb-transfer | b: close(), no new worker | 3 | 36,384 | 20,000 | 0 | 16,384 | 0 | 0 | yes | not told: `only "no room", from 36,384 taken on` | not tried | none |
| pm-clone | a: terminate(), a new worker | 3 | 40,000 | 19,198 .. 19,221 | 20,000 | 779 .. 802 | 0 | 0 | yes | not told | new channel | none |
| pm-clone | b: close(), no new worker | 3 | 40,000 | 20,000 | 0 | 20,000 | 0 | 0 | yes | not told | not tried | none |
| rb | a: terminate(), a new worker | 3 | 40,000 | 20,000 | 20,000 | 0 | 0 | 0 | yes | not told | yes | none |
| rb | b: close(), no new worker | 3 | 36,384 | 20,000 | 0 | 16,384 | 0 | 0 | yes | not told: `only "no room", from 36,384 taken on` | not tried | none |
| sab | a: terminate(), a new worker | 3 | 40,000 | 20,000 | 20,000 | 0 | 0 | 0 | yes | not told | new channel: `the old buffer in the new worker: SharedArrayBuffer channel already claimed by two endpoints` | none |
| sab | b: close(), no new worker | 3 | 20,735 | 20,480 | 0 | 255 | 0 | 0 | yes | rejected promise: `Write timeout waiting for channel space` | not tried | none |
| comlink | a: terminate(), a new worker | 3 | 40,000 | 20,000 | 20,000 | 0 | 0 | 0 | yes | not told | new channel | none |
| comlink | b: close(), no new worker | 3 | 20,000 | 20,000 | 0 | 0 | 0 | 0 | yes | not told: `one call is open and stays open` | not tried | none |

Read with the tables of scenario 4:

- Way a: the owner calls terminate() and starts a new worker at once. Way b: the worker calls close() on itself and tells nobody; no new one is started.
- Way a: the mailbox is drained every 4 ms, so up to one such step more can be lost with it; ringbuf.js is drained the same way, but its new worker reads on in the same ring. postMessage, sabcom and Comlink wake by themselves.
- Way a: whether the producer is told rests on one record, offered after terminate().
- Error: what a library's own call threw or rejected with, or its worker threw, before the worker's end or after the new worker's start. The producer stops there and nothing is run again; on a mailbox arm it is a finding about the engine.
- Lost: taken and never delivered, counted by record id. An id that both workers got counts for the first, and as twice. A damaged record counts as lost as well, because its id cannot be trusted. A ring in shared memory keeps its read position there, so a new worker can read on.
- "Lossless" is said of a mailbox lane only, and holds while both ends live: at an abrupt end of the consumer up to CAP records per path, 2 x CAP around a switch to messages, can be accepted and never delivered; what was delivered is always a prefix. CAP is 16,384 here, and mb-shared and mb-transfer never switch: one path, so more than CAP lost would be a finding.
- The producer's end of a lane cannot know that a thread has died without teardown; "not told" is said of every arm alike.
- ringbuf.js has no wake-up, so rb's consumer polls: its CPU per record includes empty polls, and its user pays them while nothing arrives.
- Where sabcom's error is a "Write timeout": a known possible cause is a wake-up that sabcom 0.1.232 can lose (a writer then waits on a ring that is already empty); a reader that stopped gives the same text.
- A scenario that is not what a library is made for is no defeat of that library.

# 5. A page without COOP and COEP

## Chromium (Playwright) 151.0.7922.34, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 6208a455. Counts, not timings: the host need not be quiet.

| Run | Log | Started | HEAD | load1 | Host |
|---|---|---|---|---|---|
| log 1 | run-2026-12-17T18-49-01-796Z-s5-ChromiumPlaywright.jsonl | 2026-12-17T18:49:01.796Z | 8eae805 | 1.17 | quiet |
| log 2 | run-2026-12-17T18-49-23-864Z-s5-plain-ChromiumPlaywright.jsonl | 2026-12-17T18:49:23.864Z | 8eae805 | 1.06 | quiet |

| Arm | Page | Runs | Result | Arrived | Twice | Damaged | In order | lite-worker's mode | Error |
|---|---|---|---|---|---|---|---|---|---|
| mb-auto | with the headers | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | shared | none |
| mb-auto | without them | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | transfer | none |
| mb-shared | with the headers | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | shared | none |
| mb-shared | without them | 3 | refuses | 0 of 1,000 | 0 | 0 | yes | does not say | `lite-worker: mailbox mode 'shared' needs SharedArrayBuffer (unavailable here)` |
| mb-transfer | with the headers | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | transfer | none |
| mb-transfer | without them | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | transfer | none |
| pm-clone | with the headers | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | does not say | none |
| pm-clone | without them | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | does not say | none |
| rb | with the headers | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | does not say | none |
| rb | without them | 3 | refuses | 0 of 1,000 | 0 | 0 | yes | does not say | `SharedArrayBuffer is not defined` |
| sab | with the headers | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | does not say | none |
| sab | without them | 3 | refuses | 0 of 1,000 | 0 | 0 | yes | does not say | `SharedArrayBuffer is not defined` |
| comlink | with the headers | 3 | works | 100 of 100 | 0 | 0 | yes | does not say | none |
| comlink | without them | 3 | works | 100 of 100 | 0 | 0 | yes | does not say | none |
| lw-call | with the headers | 3 | works | 100 of 100 | 0 | 0 | yes | does not say | none |
| lw-call | without them | 3 | works | 100 of 100 | 0 | 0 | yes | does not say | none |

## Firefox (Playwright) 153.0, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 6208a455. Counts, not timings: the host need not be quiet.

| Run | Log | Started | HEAD | load1 | Host |
|---|---|---|---|---|---|
| log 1 | run-2026-12-17T18-56-05-735Z-s5-FirefoxPlaywright.jsonl | 2026-12-17T18:56:05.735Z | 8eae805 | 1.59 | quiet |
| log 2 | run-2026-12-17T18-56-29-758Z-s5-plain-FirefoxPlaywright.jsonl | 2026-12-17T18:56:29.758Z | 8eae805 | 1.64 | quiet |

| Arm | Page | Runs | Result | Arrived | Twice | Damaged | In order | lite-worker's mode | Error |
|---|---|---|---|---|---|---|---|---|---|
| mb-auto | with the headers | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | shared | none |
| mb-auto | without them | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | transfer | none |
| mb-shared | with the headers | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | shared | none |
| mb-shared | without them | 3 | refuses | 0 of 1,000 | 0 | 0 | yes | does not say | `lite-worker: mailbox mode 'shared' needs SharedArrayBuffer (unavailable here)` |
| mb-transfer | with the headers | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | transfer | none |
| mb-transfer | without them | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | transfer | none |
| pm-clone | with the headers | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | does not say | none |
| pm-clone | without them | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | does not say | none |
| rb | with the headers | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | does not say | none |
| rb | without them | 3 | refuses | 0 of 1,000 | 0 | 0 | yes | does not say | `SharedArrayBuffer is not defined` |
| sab | with the headers | 3 | works | 1,000 of 1,000 | 0 | 0 | yes | does not say | none |
| sab | without them | 3 | refuses | 0 of 1,000 | 0 | 0 | yes | does not say | `SharedArrayBuffer is not defined` |
| comlink | with the headers | 3 | works | 100 of 100 | 0 | 0 | yes | does not say | none |
| comlink | without them | 3 | works | 100 of 100 | 0 | 0 | yes | does not say | none |
| lw-call | with the headers | 3 | works | 100 of 100 | 0 | 0 | yes | does not say | none |
| lw-call | without them | 3 | works | 100 of 100 | 0 | 0 | yes | does not say | none |

Read with the tables of scenario 5:

- works: everything arrived, whole, once and in order, and every call and write was answered, in every run. refuses: an error, quoted. breaks: no error, and not everything went like that within 10 s.
- mb-auto is lite-worker's default; mb-shared insists on shared memory, mb-transfer never uses it. lw-call and comlink make 100 calls, the others move 1,000 records.
- Where sabcom's error is a "Write timeout": a known possible cause is a wake-up that sabcom 0.1.232 can lose (a writer then waits on a ring that is already empty); a reader that stopped gives the same text.
- "Lossless" is said of a mailbox lane only, and holds while both ends live: at an abrupt end of the consumer up to CAP records per path, 2 x CAP around a switch to messages, can be accepted and never delivered; what was delivered is always a prefix.
- A scenario that is not what a library is made for is no defeat of that library.

# 6. Cost to adopt

Cost to adopt has no log: `node bench/compare/size.mjs --engine <abs> --libs <abs> --esbuild <abs>` prints its table. Comlink, ringbuf.js and sabcom ship an ESM build and a CommonJS or UMD build, lite-worker an ESM one only; the sizes are of the ESM build of each.

