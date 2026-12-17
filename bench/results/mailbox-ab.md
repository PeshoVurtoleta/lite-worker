<!-- The output of bench/mailbox-ab/report.mjs on the logs of 2026-12-17 (UTC), word for word: the mailbox against postMessage. Safari and Google Chrome were run by hand (headed), the other hosts by Playwright. Summary and provenance: ../RESULTS.md -->

## Google Chrome 159.0.8154.107, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 1d711a7b, runs: 3, rounds in each: 5, 300 ms of sending, burn table chromium. Each range is the lowest and highest run median.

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
| 1 | run-2026-12-17T22-51-31-609Z-GoogleChrome.jsonl | 2026-12-17T22:51:31.609Z | c812a5f | 1.79, 2.40 | quiet |
| 2 | run-2026-12-17T22-57-01-870Z-GoogleChrome.jsonl | 2026-12-17T22:57:01.870Z | c812a5f | 2.21, 1.61 | quiet |
| 3 | run-2026-12-17T23-02-38-303Z-GoogleChrome.jsonl | 2026-12-17T23:02:38.303Z | c812a5f | 1.51, 1.83 | quiet |

### F1, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.01, slow control 0.59 .. 0.59

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 53.0M .. 53.2M |  |  |
| mb-transfer | 361K .. 364K | 0.0068 .. 0.0069 | mb-shared ahead |
| pm-clone | 880K .. 906K | 0.017 .. 0.017 | mailbox ahead |
| pm-transfer | 716K .. 721K | 0.013 .. 0.014 | mailbox ahead |
| pm-batch | 102M .. 104M | 1.94 .. 1.96 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 9.4 ms .. 9.4 ms | 9.4 ms .. 9.4 ms | 10.4 ms .. 10.5 ms | 9.4 ms .. 9.5 ms | 27.9 ms .. 35.8 ms | 9.3 ms .. 9.4 ms |
| longest pause of the producer, worst round | 0.1 ms .. 0.1 ms | 0.1 ms .. 0.2 ms | 6.2 ms .. 10.5 ms | 1.0 ms .. 4.7 ms | 32.4 ms .. 34.0 ms | 3.3 ms .. 30.4 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.2 ms .. 0.2 ms

### F1, worker -> main

**records/s** (primary) -- A/A copy 0.99 .. 1.02, slow control 0.56 .. 0.58

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 54.8M .. 56.2M |  |  |
| mb-transfer | 338K .. 339K | 0.0060 .. 0.0062 | mb-shared ahead |
| pm-clone | 582K .. 625K | 0.010 .. 0.011 | mailbox ahead |
| pm-transfer | 581K .. 591K | 0.010 .. 0.011 | mailbox ahead |
| pm-batch | 94.2M .. 97.4M | 1.70 .. 1.78 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 9 .. 10 | 3 .. 3 | 0 .. 0 |
| longest frame gap | 9.3 ms .. 9.4 ms | 9.3 ms .. 9.4 ms | 12.1 ms .. 13.7 ms | 106.7 ms .. 109.5 ms | 100.1 ms .. 100.1 ms | 11.6 ms .. 20.7 ms |
| longest pause of the producer, worst round | 5.2 ms .. 5.3 ms | 0.3 ms .. 0.4 ms | 9.1 ms .. 14.4 ms | 3.5 ms .. 4.6 ms | 6.7 ms .. 7.0 ms | 3.6 ms .. 3.8 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.8 ms .. 2.5 ms

### F2, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.01, slow control 0.57 .. 0.58

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 54.1M .. 54.5M |  |  |
| mb-transfer | 359K .. 365K | 0.0066 .. 0.0068 | mb-shared ahead |
| pm-clone | 889K .. 895K | 0.016 .. 0.017 | mailbox ahead |
| pm-transfer | 710K .. 713K | 0.013 .. 0.013 | mailbox ahead |
| pm-batch | 95.6M .. 96.6M | 1.75 .. 1.76 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 9.4 ms .. 9.4 ms | 9.3 ms .. 9.4 ms | 10.2 ms .. 11.9 ms | 9.4 ms .. 9.6 ms | 29.3 ms .. 33.8 ms | 9.3 ms .. 9.4 ms |
| longest pause of the producer, worst round | 0.1 ms .. 0.6 ms | 0.1 ms .. 0.1 ms | 6.2 ms .. 10.9 ms | 0.3 ms .. 5.3 ms | 30.6 ms .. 32.2 ms | 3.5 ms .. 4.1 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.2 ms .. 0.3 ms

### F2, worker -> main

**records/s** (primary) -- A/A copy 0.99 .. 1.00, slow control 0.56 .. 0.57

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 55.6M .. 56.5M |  |  |
| mb-transfer | 335K .. 338K | 0.0060 .. 0.0062 | mb-shared ahead |
| pm-clone | 600K .. 614K | 0.011 .. 0.011 | mailbox ahead |
| pm-transfer | 592K .. 621K | 0.011 .. 0.011 | mailbox ahead |
| pm-batch | 81.0M .. 81.6M | 1.42 .. 1.57 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 9 .. 10 | 3 .. 3 | 0 .. 0 |
| longest frame gap | 9.4 ms .. 9.4 ms | 9.3 ms .. 9.4 ms | 11.5 ms .. 12.8 ms | 110.6 ms .. 111.2 ms | 89.7 ms .. 100.1 ms | 17.2 ms .. 41.5 ms |
| longest pause of the producer, worst round | 15.5 ms .. 16.6 ms | 0.4 ms .. 0.4 ms | 13.4 ms .. 17.1 ms | 4.6 ms .. 4.7 ms | 6.2 ms .. 6.8 ms | 3.6 ms .. 3.8 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.6 ms .. 3.2 ms

### S64-4K-full, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.57 .. 0.58

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.42M .. 1.42M |  |  |
| mb-transfer | 224K .. 228K | 0.16 .. 0.16 | mb-shared ahead |
| pm-clone | 434K .. 446K | 0.30 .. 0.31 | mailbox ahead |
| pm-clone-window | 483K .. 496K | 0.34 .. 0.35 | mailbox ahead |
| pm-transfer | 498K .. 519K | 0.35 .. 0.37 | mailbox ahead |
| pm-batch | 1.85M .. 1.88M | 1.30 .. 1.32 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 9.4 ms .. 9.6 ms | 9.4 ms .. 9.5 ms | 9.4 ms .. 9.5 ms | 9.4 ms .. 9.7 ms | 10.0 ms .. 10.5 ms | 9.5 ms .. 9.7 ms | 9.3 ms .. 9.4 ms |
| longest pause of the producer, worst round | 0.2 ms .. 0.3 ms | 0.2 ms .. 0.3 ms | 4.3 ms .. 4.5 ms | 9.2 ms .. 12.0 ms | 3.6 ms .. 3.8 ms | 0.2 ms .. 1.1 ms | 158.1 ms .. 159.7 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.3 ms .. 0.4 ms

### S64-4K-full-light, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.69 .. 0.70

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.13M .. 1.15M |  |  |
| mb-transfer | 225K .. 225K | 0.20 .. 0.20 | mb-shared ahead |
| pm-clone | 507K .. 512K | 0.45 .. 0.46 | mailbox ahead |
| pm-clone-window | 565K .. 581K | 0.50 .. 0.51 | mailbox ahead |
| pm-transfer | 616K .. 664K | 0.55 .. 0.59 | mailbox ahead |
| pm-batch | 1.58M .. 1.63M | 1.40 .. 1.45 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 9.9 ms .. 9.9 ms | 9.3 ms .. 10.0 ms | 9.4 ms .. 10.0 ms | 9.4 ms .. 9.9 ms | 9.3 ms .. 10.0 ms | 10.0 ms .. 10.4 ms | 9.5 ms .. 9.6 ms |
| longest pause of the producer, worst round | 0.2 ms .. 0.2 ms | 0.2 ms .. 0.8 ms | 3.3 ms .. 4.8 ms | 5.3 ms .. 10.6 ms | 3.4 ms .. 3.8 ms | 0.5 ms .. 1.9 ms | 138.4 ms .. 170.4 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.3 ms .. 0.3 ms

### S64-4K-full, worker -> main

**records/s** (primary) -- A/A copy 0.98 .. 0.99, slow control 0.57 .. 0.59

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.42M .. 1.42M |  |  |
| mb-transfer | 219K .. 225K | 0.15 .. 0.16 | mb-shared ahead |
| pm-clone | 355K .. 366K | 0.25 .. 0.26 | mailbox ahead |
| pm-clone-window | 348K .. 355K | 0.25 .. 0.25 | mailbox ahead |
| pm-transfer | 431K .. 449K | 0.31 .. 0.32 | mailbox ahead |
| pm-batch | 1.11M .. 1.62M | 0.78 .. 1.16 | no clear difference |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 6 .. 6 | 0 .. 0 | 1 .. 1 | 0 .. 1 |
| longest frame gap | 9.3 ms .. 9.4 ms | 9.3 ms .. 9.4 ms | 11.0 ms .. 12.3 ms | 100.2 ms .. 100.5 ms | 11.3 ms .. 11.7 ms | 54.6 ms .. 58.3 ms | 10.8 ms .. 53.4 ms |
| longest pause of the producer, worst round | 0.3 ms .. 5.0 ms | 5.0 ms .. 5.0 ms | 5.3 ms .. 12.1 ms | 1.4 ms .. 1.5 ms | 10.9 ms .. 13.3 ms | 3.9 ms .. 4.2 ms | 139.2 ms .. 148.7 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.1 ms .. 5.6 ms

### S64-4K-full-light, worker -> main

**records/s** (primary) -- A/A copy 0.99 .. 1.00, slow control 0.71 .. 0.73

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.11M .. 1.12M |  |  |
| mb-transfer | 217K .. 220K | 0.19 .. 0.20 | mb-shared ahead |
| pm-clone | 408K .. 418K | 0.37 .. 0.38 | mailbox ahead |
| pm-clone-window | 393K .. 413K | 0.35 .. 0.37 | mailbox ahead |
| pm-transfer | 498K .. 509K | 0.45 .. 0.46 | mailbox ahead |
| pm-batch | 1.48M .. 1.53M | 1.33 .. 1.37 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 5 .. 6 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 9.3 ms .. 9.4 ms | 9.3 ms .. 9.4 ms | 10.9 ms .. 11.9 ms | 100.1 ms .. 100.3 ms | 11.4 ms .. 12.3 ms | 17.5 ms .. 19.6 ms | 9.4 ms .. 22.6 ms |
| longest pause of the producer, worst round | 0.4 ms .. 0.4 ms | 3.6 ms .. 5.0 ms | 6.2 ms .. 8.0 ms | 1.0 ms .. 1.5 ms | 11.8 ms .. 19.2 ms | 4.0 ms .. 4.9 ms | 122.6 ms .. 134.5 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.1 ms .. 3.8 ms

### S64-16K-full, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.65 .. 0.67

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 336K .. 338K |  |  |
| mb-transfer | 117K .. 120K | 0.35 .. 0.36 | mb-shared ahead |
| pm-clone | 208K .. 229K | 0.62 .. 0.68 | mailbox ahead |
| pm-clone-window | 238K .. 247K | 0.71 .. 0.73 | mailbox ahead |
| pm-transfer | 312K .. 320K | 0.93 .. 0.95 | no clear difference |
| pm-batch | 567K .. 581K | 1.68 .. 1.73 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.6 ms .. 11.8 ms | 10.9 ms .. 11.8 ms | 9.5 ms .. 9.7 ms | 10.1 ms .. 10.8 ms | 9.4 ms .. 9.4 ms | 10.5 ms .. 10.9 ms | 9.5 ms .. 9.8 ms |
| longest pause of the producer, worst round | 0.4 ms .. 0.4 ms | 0.4 ms .. 0.4 ms | 5.2 ms .. 5.7 ms | 126.5 ms .. 132.5 ms | 2.3 ms .. 4.8 ms | 95.4 ms .. 107.0 ms | 185.5 ms .. 191.7 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.7 ms .. 0.8 ms

### S64-16K-full-light, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.68 .. 0.70

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 278K .. 281K |  |  |
| mb-transfer | 116K .. 118K | 0.41 .. 0.42 | mb-shared ahead |
| pm-clone | 311K .. 318K | 1.12 .. 1.13 | postMessage ahead |
| pm-clone-window | 268K .. 275K | 0.96 .. 0.99 | no clear difference |
| pm-transfer | 324K .. 374K | 1.15 .. 1.35 | postMessage ahead |
| pm-batch | 528K .. 567K | 1.88 .. 2.04 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 11.8 ms .. 11.9 ms | 11.7 ms .. 11.9 ms | 9.5 ms .. 10.2 ms | 9.9 ms .. 10.0 ms | 9.4 ms .. 9.4 ms | 10.5 ms .. 10.9 ms | 9.8 ms .. 10.1 ms |
| longest pause of the producer, worst round | 0.4 ms .. 0.4 ms | 0.4 ms .. 0.5 ms | 4.3 ms .. 5.3 ms | 135.2 ms .. 138.3 ms | 2.0 ms .. 3.9 ms | 124.5 ms .. 126.8 ms | 200.9 ms .. 204.3 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.7 ms .. 0.8 ms

### S64-16K-full, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.01, slow control 0.63 .. 0.66

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 341K .. 344K |  |  |
| mb-transfer | 111K .. 116K | 0.33 .. 0.34 | mb-shared ahead |
| pm-clone | 195K .. 197K | 0.57 .. 0.58 | mailbox ahead |
| pm-clone-window | 202K .. 205K | 0.59 .. 0.61 | mailbox ahead |
| pm-transfer | 274K .. 283K | 0.80 .. 0.82 | mailbox ahead |
| pm-batch | 403K .. 545K | 1.16 .. 1.64 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 2 .. 3 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 9.4 ms .. 9.4 ms | 9.4 ms .. 9.4 ms | 10.0 ms .. 10.3 ms | 100.1 ms .. 100.1 ms | 12.4 ms .. 13.7 ms | 12.8 ms .. 13.5 ms | 12.4 ms .. 37.3 ms |
| longest pause of the producer, worst round | 3.4 ms .. 5.3 ms | 0.6 ms .. 4.9 ms | 5.8 ms .. 8.5 ms | 119.0 ms .. 128.6 ms | 6.5 ms .. 13.7 ms | 70.0 ms .. 78.8 ms | 178.2 ms .. 183.7 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 3.0 ms .. 6.3 ms

### S64-16K-full-light, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.70 .. 0.71

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 284K .. 288K |  |  |
| mb-transfer | 114K .. 115K | 0.40 .. 0.40 | mb-shared ahead |
| pm-clone | 254K .. 261K | 0.88 .. 0.91 | no clear difference |
| pm-clone-window | 262K .. 282K | 0.92 .. 0.98 | no clear difference |
| pm-transfer | 247K .. 266K | 0.88 .. 0.92 | no clear difference |
| pm-batch | 482K .. 487K | 1.67 .. 1.71 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 2 .. 2 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 9.3 ms .. 9.4 ms | 9.3 ms .. 9.4 ms | 10.0 ms .. 11.2 ms | 64.1 ms .. 72.9 ms | 10.3 ms .. 14.1 ms | 10.3 ms .. 10.5 ms | 9.3 ms .. 9.6 ms |
| longest pause of the producer, worst round | 0.6 ms .. 6.1 ms | 0.7 ms .. 5.2 ms | 3.6 ms .. 6.3 ms | 123.2 ms .. 125.3 ms | 8.1 ms .. 11.4 ms | 42.3 ms .. 54.0 ms | 164.5 ms .. 171.2 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.9 ms .. 2.3 ms

### SC, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.65 .. 0.66

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 456K .. 456K |  |  |
| mb-transfer | 195K .. 196K | 0.43 .. 0.43 | mb-shared ahead |
| pm-clone | 318K .. 330K | 0.70 .. 0.72 | mailbox ahead |
| pm-transfer | 308K .. 316K | 0.68 .. 0.69 | mailbox ahead |
| pm-batch | 507K .. 509K | 1.11 .. 1.12 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.8 ms .. 11.9 ms | 10.7 ms .. 11.1 ms | 11.6 ms .. 12.7 ms | 9.4 ms .. 9.8 ms | 35.7 ms .. 39.5 ms | 9.4 ms .. 9.4 ms |
| longest pause of the producer, worst round | 2.8 ms .. 5.4 ms | 2.6 ms .. 5.5 ms | 6.6 ms .. 7.3 ms | 0.3 ms .. 0.4 ms | 8.3 ms .. 12.0 ms | 288.7 ms .. 288.9 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 2.5 ms .. 3.8 ms

### SC, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.66 .. 0.67

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 446K .. 448K |  |  |
| mb-transfer | 184K .. 186K | 0.41 .. 0.42 | mb-shared ahead |
| pm-clone | 269K .. 276K | 0.60 .. 0.61 | mailbox ahead |
| pm-transfer | 264K .. 271K | 0.59 .. 0.61 | mailbox ahead |
| pm-batch | 506K .. 509K | 1.13 .. 1.14 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 25 .. 26 | 10 .. 10 | 21 .. 21 |
| longest frame gap | 10.2 ms .. 11.3 ms | 9.7 ms .. 10.6 ms | 13.3 ms .. 14.1 ms | 100.2 ms .. 120.4 ms | 100.1 ms .. 101.4 ms | 100.5 ms .. 100.5 ms |
| longest pause of the producer, worst round | 5.5 ms .. 6.0 ms | 5.7 ms .. 7.2 ms | 12.5 ms .. 25.8 ms | 0.4 ms .. 0.9 ms | 6.5 ms .. 7.1 ms | 288.4 ms .. 288.5 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 5.8 ms .. 6.3 ms

### FR, main -> worker

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 252K .. 255K | kept up |
| mb-transfer | 249K .. 253K | kept up |
| pm-clone | 251K .. 252K | kept up |
| pm-transfer | 250K .. 252K | kept up |
| pm-batch | 251K .. 252K | kept up |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch | idle |
|---|---|---|---|---|---|---|---|
| long frames per run (primary) | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 9.4 ms .. 9.4 ms | 9.4 ms .. 9.4 ms | 10.4 ms .. 11.3 ms | 9.4 ms .. 10.0 ms | 10.8 ms .. 11.0 ms | 9.3 ms .. 9.4 ms | 9.4 ms .. 9.4 ms |

### FR, worker -> main

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 247K .. 256K | kept up |
| mb-transfer | 250K .. 255K | kept up |
| pm-clone | 250K .. 251K | kept up |
| pm-transfer | 250K .. 253K | kept up |
| pm-batch | 250K .. 254K | kept up |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch | idle |
|---|---|---|---|---|---|---|---|
| long frames per run (primary) | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 9.3 ms .. 9.4 ms | 9.3 ms .. 9.4 ms | 11.1 ms .. 11.3 ms | 11.2 ms .. 11.8 ms | 10.2 ms .. 11.1 ms | 9.4 ms .. 9.4 ms | 9.4 ms .. 9.4 ms |

## Chromium (Playwright) 151.0.7922.34, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 1d711a7b, runs: 3, rounds in each: 5, 300 ms of sending, burn table chromium. Each range is the lowest and highest run median.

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
| 1 | run-2026-12-17T17-17-53-051Z-ChromiumPlaywright.jsonl | 2026-12-17T17:17:53.051Z | 8eae805 | 1.41, 2.63 | quiet |
| 2 | run-2026-12-17T17-42-13-131Z-ChromiumPlaywright.jsonl | 2026-12-17T17:42:13.131Z | 8eae805 | 1.59, 1.55 | quiet |
| 3 | run-2026-12-17T18-06-05-834Z-ChromiumPlaywright.jsonl | 2026-12-17T18:06:05.834Z | 8eae805 | 1.69, 1.85 | quiet |

### F1, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.01, slow control 0.65 .. 0.67

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 53.8M .. 55.3M |  |  |
| mb-transfer | 396K .. 406K | 0.0072 .. 0.0073 | mb-shared ahead |
| pm-clone | 958K .. 959K | 0.017 .. 0.018 | mailbox ahead |
| pm-transfer | 760K .. 777K | 0.014 .. 0.014 | mailbox ahead |
| pm-batch | 106M .. 107M | 1.93 .. 1.98 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.4 ms .. 10.4 ms | 10.4 ms .. 10.4 ms | 10.5 ms .. 11.2 ms | 10.5 ms .. 10.6 ms | 10.4 ms .. 10.9 ms | 10.4 ms .. 12.1 ms |
| longest pause of the producer, worst round | 0.1 ms .. 0.2 ms | 1.0 ms .. 1.7 ms | 4.3 ms .. 5.9 ms | 0.9 ms .. 5.2 ms | 18.7 ms .. 20.0 ms | 0.1 ms .. 0.2 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.3 ms .. 0.3 ms

### F1, worker -> main

**records/s** (primary) -- A/A copy 0.98 .. 1.03, slow control 0.64 .. 0.67

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 54.6M .. 56.9M |  |  |
| mb-transfer | 366K .. 370K | 0.0065 .. 0.0067 | mb-shared ahead |
| pm-clone | 714K .. 727K | 0.013 .. 0.013 | mailbox ahead |
| pm-transfer | 625K .. 639K | 0.011 .. 0.012 | mailbox ahead |
| pm-batch | 102M .. 104M | 1.81 .. 1.90 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 9 .. 9 | 2 .. 3 | 0 .. 0 |
| longest frame gap | 10.4 ms .. 10.4 ms | 10.4 ms .. 10.4 ms | 11.1 ms .. 12.1 ms | 100.2 ms .. 103.0 ms | 90.0 ms .. 94.8 ms | 12.1 ms .. 13.3 ms |
| longest pause of the producer, worst round | 0.4 ms .. 5.2 ms | 0.3 ms .. 0.5 ms | 4.2 ms .. 4.5 ms | 2.4 ms .. 3.3 ms | 3.7 ms .. 4.0 ms | 3.2 ms .. 4.7 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.4 ms .. 2.8 ms

### F2, main -> worker

**records/s** (primary) -- A/A copy 0.98 .. 1.00, slow control 0.65 .. 0.67

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 54.0M .. 55.3M |  |  |
| mb-transfer | 391K .. 400K | 0.0072 .. 0.0072 | mb-shared ahead |
| pm-clone | 968K .. 986K | 0.018 .. 0.018 | mailbox ahead |
| pm-transfer | 749K .. 766K | 0.014 .. 0.014 | mailbox ahead |
| pm-batch | 92.8M .. 94.2M | 1.67 .. 1.72 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.4 ms .. 10.4 ms | 10.4 ms .. 10.4 ms | 11.0 ms .. 11.5 ms | 10.4 ms .. 10.6 ms | 38.3 ms .. 42.1 ms | 10.3 ms .. 10.4 ms |
| longest pause of the producer, worst round | 0.1 ms .. 0.2 ms | 0.1 ms .. 0.2 ms | 5.0 ms .. 5.5 ms | 0.4 ms .. 4.9 ms | 6.3 ms .. 12.6 ms | 0.1 ms .. 0.1 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.2 ms .. 0.3 ms

### F2, worker -> main

**records/s** (primary) -- A/A copy 0.98 .. 1.00, slow control 0.64 .. 0.65

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 56.2M .. 56.6M |  |  |
| mb-transfer | 370K .. 379K | 0.0066 .. 0.0067 | mb-shared ahead |
| pm-clone | 719K .. 734K | 0.013 .. 0.013 | mailbox ahead |
| pm-transfer | 621K .. 637K | 0.011 .. 0.011 | mailbox ahead |
| pm-batch | 88.1M .. 91.8M | 1.55 .. 1.63 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 9 .. 9 | 3 .. 3 | 0 .. 0 |
| longest frame gap | 10.4 ms .. 10.4 ms | 10.4 ms .. 10.4 ms | 11.3 ms .. 11.9 ms | 100.1 ms .. 100.2 ms | 95.6 ms .. 100.1 ms | 12.0 ms .. 12.4 ms |
| longest pause of the producer, worst round | 0.4 ms .. 0.6 ms | 0.8 ms .. 3.4 ms | 4.1 ms .. 4.6 ms | 2.5 ms .. 4.3 ms | 3.3 ms .. 3.5 ms | 1.8 ms .. 2.1 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.4 ms .. 0.4 ms

### S64-4K-full, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.53 .. 0.55

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.68M .. 1.69M |  |  |
| mb-transfer | 236K .. 241K | 0.14 .. 0.14 | mb-shared ahead |
| pm-clone | 434K .. 451K | 0.26 .. 0.27 | mailbox ahead |
| pm-clone-window | 506K .. 508K | 0.30 .. 0.30 | mailbox ahead |
| pm-transfer | 554K .. 568K | 0.33 .. 0.34 | mailbox ahead |
| pm-batch | 1.56M .. 1.77M | 0.93 .. 1.05 | no clear difference |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.4 ms .. 10.9 ms | 10.4 ms .. 10.9 ms | 10.4 ms .. 10.5 ms | 10.4 ms .. 10.9 ms | 10.4 ms .. 11.8 ms | 10.8 ms .. 11.2 ms | 10.4 ms .. 10.5 ms |
| longest pause of the producer, worst round | 0.7 ms .. 0.8 ms | 0.7 ms .. 0.9 ms | 2.6 ms .. 4.5 ms | 23.7 ms .. 28.8 ms | 5.4 ms .. 6.0 ms | 0.2 ms .. 0.3 ms | 145.2 ms .. 155.1 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.4 ms .. 0.4 ms

### S64-4K-full-light, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.68 .. 0.68

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.31M .. 1.32M |  |  |
| mb-transfer | 236K .. 241K | 0.18 .. 0.18 | mb-shared ahead |
| pm-clone | 507K .. 514K | 0.39 .. 0.39 | mailbox ahead |
| pm-clone-window | 601K .. 612K | 0.46 .. 0.46 | mailbox ahead |
| pm-transfer | 629K .. 643K | 0.47 .. 0.49 | mailbox ahead |
| pm-batch | 1.58M .. 1.67M | 1.20 .. 1.26 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.9 ms .. 11.0 ms | 10.8 ms .. 10.9 ms | 10.4 ms .. 11.3 ms | 10.4 ms .. 10.8 ms | 10.3 ms .. 10.5 ms | 10.4 ms .. 10.8 ms | 10.4 ms .. 10.6 ms |
| longest pause of the producer, worst round | 0.3 ms .. 0.4 ms | 0.2 ms .. 0.2 ms | 5.0 ms .. 5.3 ms | 25.7 ms .. 27.3 ms | 5.4 ms .. 5.6 ms | 0.2 ms .. 2.3 ms | 131.6 ms .. 141.0 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.8 ms .. 0.9 ms

### S64-4K-full, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.53 .. 0.54

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.68M .. 1.68M |  |  |
| mb-transfer | 229K .. 233K | 0.14 .. 0.14 | mb-shared ahead |
| pm-clone | 355K .. 364K | 0.21 .. 0.22 | mailbox ahead |
| pm-clone-window | 376K .. 382K | 0.22 .. 0.23 | mailbox ahead |
| pm-transfer | 459K .. 468K | 0.27 .. 0.28 | mailbox ahead |
| pm-batch | 1.72M .. 1.81M | 1.02 .. 1.08 | no clear difference |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 7 .. 7 | 0 .. 0 | 1 .. 2 | 0 .. 0 |
| longest frame gap | 10.4 ms .. 10.4 ms | 10.3 ms .. 10.4 ms | 11.7 ms .. 12.6 ms | 100.1 ms .. 102.1 ms | 10.3 ms .. 11.5 ms | 56.6 ms .. 64.4 ms | 12.0 ms .. 14.6 ms |
| longest pause of the producer, worst round | 0.8 ms .. 1.3 ms | 0.7 ms .. 3.4 ms | 4.6 ms .. 5.2 ms | 1.6 ms .. 10.8 ms | 4.2 ms .. 8.0 ms | 1.0 ms .. 1.4 ms | 146.0 ms .. 153.4 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.6 ms .. 5.2 ms

### S64-4K-full-light, worker -> main

**records/s** (primary) -- A/A copy 0.93 .. 0.96, slow control 0.64 .. 0.66

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.34M .. 1.37M |  |  |
| mb-transfer | 225K .. 239K | 0.17 .. 0.18 | mb-shared ahead |
| pm-clone | 407K .. 412K | 0.30 .. 0.30 | mailbox ahead |
| pm-clone-window | 423K .. 433K | 0.31 .. 0.32 | mailbox ahead |
| pm-transfer | 536K .. 542K | 0.39 .. 0.41 | mailbox ahead |
| pm-batch | 1.58M .. 1.66M | 1.17 .. 1.22 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 6 .. 6 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.4 ms .. 10.4 ms | 10.4 ms .. 10.4 ms | 10.6 ms .. 11.3 ms | 100.1 ms .. 100.8 ms | 11.9 ms .. 12.3 ms | 15.9 ms .. 21.5 ms | 10.8 ms .. 12.5 ms |
| longest pause of the producer, worst round | 1.0 ms .. 5.3 ms | 0.9 ms .. 1.2 ms | 4.2 ms .. 4.3 ms | 1.3 ms .. 5.6 ms | 5.0 ms .. 6.7 ms | 1.2 ms .. 1.4 ms | 133.6 ms .. 141.0 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.1 ms .. 5.1 ms

### S64-16K-full, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.01, slow control 0.56 .. 0.68

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 366K .. 422K |  |  |
| mb-transfer | 124K .. 128K | 0.31 .. 0.35 | mb-shared ahead |
| pm-clone | 230K .. 237K | 0.59 .. 0.63 | mailbox ahead |
| pm-clone-window | 252K .. 258K | 0.68 .. 0.72 | mailbox ahead |
| pm-transfer | 312K .. 328K | 0.80 .. 0.89 | mailbox ahead |
| pm-batch | 510K .. 536K | 1.31 .. 1.39 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 12.1 ms .. 13.1 ms | 12.0 ms .. 13.2 ms | 10.6 ms .. 10.6 ms | 10.4 ms .. 10.7 ms | 10.4 ms .. 10.6 ms | 10.6 ms .. 12.1 ms | 10.4 ms .. 10.7 ms |
| longest pause of the producer, worst round | 0.5 ms .. 0.5 ms | 0.5 ms .. 0.5 ms | 2.0 ms .. 3.9 ms | 131.4 ms .. 137.7 ms | 4.2 ms .. 6.3 ms | 93.9 ms .. 100.4 ms | 181.1 ms .. 186.7 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.8 ms .. 0.8 ms

### S64-16K-full-light, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.00, slow control 0.63 .. 0.78

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 287K .. 346K |  |  |
| mb-transfer | 117K .. 121K | 0.35 .. 0.41 | mb-shared ahead |
| pm-clone | 308K .. 313K | 0.92 .. 1.07 | no clear difference |
| pm-clone-window | 273K .. 281K | 0.81 .. 0.95 | no clear difference |
| pm-transfer | 295K .. 303K | 0.89 .. 1.02 | no clear difference |
| pm-batch | 533K .. 553K | 1.62 .. 1.85 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 12.0 ms .. 14.4 ms | 12.0 ms .. 12.1 ms | 10.6 ms .. 10.7 ms | 10.3 ms .. 10.9 ms | 10.4 ms .. 10.4 ms | 11.8 ms .. 12.0 ms | 10.5 ms .. 11.5 ms |
| longest pause of the producer, worst round | 0.5 ms .. 0.5 ms | 0.5 ms .. 0.5 ms | 1.8 ms .. 4.4 ms | 127.3 ms .. 131.2 ms | 4.5 ms .. 5.0 ms | 72.7 ms .. 82.8 ms | 176.4 ms .. 179.8 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.8 ms .. 0.9 ms

### S64-16K-full, worker -> main

**records/s** (primary) -- A/A copy 0.99 .. 1.00, slow control 0.49 .. 0.60

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 430K .. 432K |  |  |
| mb-transfer | 122K .. 124K | 0.29 .. 0.29 | mb-shared ahead |
| pm-clone | 207K .. 211K | 0.48 .. 0.49 | mailbox ahead |
| pm-clone-window | 215K .. 223K | 0.51 .. 0.52 | mailbox ahead |
| pm-transfer | 298K .. 306K | 0.69 .. 0.71 | mailbox ahead |
| pm-batch | 533K .. 581K | 1.24 .. 1.34 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 2 .. 3 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.4 ms .. 10.4 ms | 10.4 ms .. 10.4 ms | 10.7 ms .. 10.8 ms | 100.1 ms .. 100.2 ms | 10.3 ms .. 10.9 ms | 12.3 ms .. 13.1 ms | 11.3 ms .. 12.1 ms |
| longest pause of the producer, worst round | 0.6 ms .. 4.6 ms | 4.6 ms .. 5.7 ms | 2.2 ms .. 3.5 ms | 134.5 ms .. 139.7 ms | 2.7 ms .. 7.3 ms | 80.7 ms .. 87.3 ms | 183.3 ms .. 188.1 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 3.7 ms .. 4.7 ms

### S64-16K-full-light, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.53 .. 0.66

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 353K .. 358K |  |  |
| mb-transfer | 119K .. 120K | 0.33 .. 0.34 | mb-shared ahead |
| pm-clone | 257K .. 262K | 0.73 .. 0.73 | mailbox ahead |
| pm-clone-window | 269K .. 277K | 0.76 .. 0.79 | mailbox ahead |
| pm-transfer | 275K .. 276K | 0.76 .. 0.78 | mailbox ahead |
| pm-batch | 534K .. 555K | 1.51 .. 1.55 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 1 .. 1 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.3 ms .. 10.4 ms | 10.3 ms .. 10.4 ms | 10.6 ms .. 11.6 ms | 72.2 ms .. 78.3 ms | 10.6 ms .. 11.1 ms | 13.4 ms .. 15.3 ms | 10.3 ms .. 11.1 ms |
| longest pause of the producer, worst round | 0.6 ms .. 4.3 ms | 4.2 ms .. 4.7 ms | 2.3 ms .. 2.8 ms | 131.3 ms .. 138.7 ms | 5.0 ms .. 5.4 ms | 57.1 ms .. 60.6 ms | 176.8 ms .. 178.7 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.9 ms .. 0.9 ms

### SC, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.65 .. 0.66

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 455K .. 456K |  |  |
| mb-transfer | 203K .. 204K | 0.44 .. 0.45 | mb-shared ahead |
| pm-clone | 330K .. 337K | 0.72 .. 0.75 | mailbox ahead |
| pm-transfer | 320K .. 328K | 0.70 .. 0.72 | mailbox ahead |
| pm-batch | 509K .. 509K | 1.12 .. 1.12 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.3 ms .. 10.4 ms | 10.4 ms .. 12.3 ms | 10.3 ms .. 13.4 ms | 10.4 ms .. 10.6 ms | 10.8 ms .. 41.7 ms | 10.4 ms .. 10.4 ms |
| longest pause of the producer, worst round | 2.9 ms .. 5.1 ms | 3.3 ms .. 4.4 ms | 3.8 ms .. 7.5 ms | 0.7 ms .. 1.4 ms | 15.1 ms .. 23.0 ms | 288.1 ms .. 288.4 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 2.4 ms .. 3.1 ms

### SC, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.66 .. 0.67

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 455K .. 455K |  |  |
| mb-transfer | 201K .. 203K | 0.44 .. 0.45 | mb-shared ahead |
| pm-clone | 289K .. 299K | 0.64 .. 0.66 | mailbox ahead |
| pm-transfer | 283K .. 290K | 0.62 .. 0.64 | mailbox ahead |
| pm-batch | 509K .. 509K | 1.12 .. 1.12 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 25 .. 26 | 10 .. 10 | 21 .. 21 |
| longest frame gap | 11.3 ms .. 11.3 ms | 11.3 ms .. 11.3 ms | 11.5 ms .. 13.7 ms | 100.1 ms .. 100.2 ms | 100.1 ms .. 100.1 ms | 100.5 ms .. 100.5 ms |
| longest pause of the producer, worst round | 1.8 ms .. 2.0 ms | 1.9 ms .. 2.0 ms | 3.8 ms .. 4.1 ms | 0.3 ms .. 5.6 ms | 3.6 ms .. 3.9 ms | 288.5 ms .. 288.9 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 2.5 ms .. 5.9 ms

### FR, main -> worker

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 250K .. 254K | kept up |
| mb-transfer | 248K .. 253K | kept up |
| pm-clone | 244K .. 247K | kept up |
| pm-transfer | 250K .. 252K | kept up |
| pm-batch | 251K .. 252K | kept up |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch | idle |
|---|---|---|---|---|---|---|---|
| long frames per run (primary) | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.3 ms .. 10.4 ms | 10.3 ms .. 10.4 ms | 11.9 ms .. 12.3 ms | 10.4 ms .. 10.7 ms | 10.6 ms .. 11.6 ms | 10.3 ms .. 10.4 ms | 10.3 ms .. 10.4 ms |

### FR, worker -> main

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 253K .. 255K | kept up |
| mb-transfer | 249K .. 258K | kept up |
| pm-clone | 251K .. 254K | kept up |
| pm-transfer | 251K .. 252K | kept up |
| pm-batch | 251K .. 252K | kept up |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch | idle |
|---|---|---|---|---|---|---|---|
| long frames per run (primary) | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 10.3 ms .. 10.4 ms | 10.4 ms .. 10.4 ms | 11.9 ms .. 12.1 ms | 11.5 ms .. 12.6 ms | 10.7 ms .. 12.2 ms | 10.4 ms .. 10.4 ms | 10.3 ms .. 10.4 ms |

## Firefox (Playwright) 153.0, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 1d711a7b, runs: 3, rounds in each: 5, 300 ms of sending, burn table firefox. Each range is the lowest and highest run median.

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
| 1 | run-2026-12-17T17-23-41-059Z-FirefoxPlaywright.jsonl | 2026-12-17T17:23:41.059Z | 8eae805 | 2.23, 1.44 | quiet |
| 2 | run-2026-12-17T17-47-34-069Z-FirefoxPlaywright.jsonl | 2026-12-17T17:47:34.069Z | 8eae805 | 1.55, 1.83 | quiet |
| 3 | run-2026-12-17T18-11-28-004Z-FirefoxPlaywright.jsonl | 2026-12-17T18:11:28.004Z | 8eae805 | 1.85, 1.38 | quiet |

### F1, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.02, slow control 0.66 .. 0.67

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 36.6M .. 37.1M |  |  |
| mb-transfer | 141K .. 143K | 0.0038 .. 0.0039 | mb-shared ahead |
| pm-clone | 527K .. 529K | 0.014 .. 0.014 | mailbox ahead |
| pm-transfer | 482K .. 487K | 0.013 .. 0.013 | mailbox ahead |
| pm-batch | 53.7M .. 54.1M | 1.45 .. 1.48 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 2 .. 3 | 1 .. 3 | 1 .. 2 | 0 .. 2 | 1 .. 2 | 1 .. 3 |
| longest frame gap | 60.4 ms .. 66.0 ms | 52.6 ms .. 63.6 ms | 56.5 ms .. 62.7 ms | 49.5 ms .. 64.6 ms | 50.4 ms .. 62.6 ms | 50.4 ms .. 65.3 ms |
| longest pause of the producer, worst round | 1.1 ms .. 13.8 ms | 0.6 ms .. 0.6 ms | 9.7 ms .. 14.1 ms | 2.1 ms .. 4.1 ms | 0.7 ms .. 5.3 ms | 1.3 ms .. 3.0 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.1 ms .. 8.6 ms

### F1, worker -> main

**records/s** (primary) -- A/A copy 0.99 .. 1.02, slow control 0.66 .. 0.67

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 35.9M .. 36.3M |  |  |
| mb-transfer | 138K .. 140K | 0.0038 .. 0.0039 | mb-shared ahead |
| pm-clone | 458K .. 469K | 0.013 .. 0.013 | mailbox ahead |
| pm-transfer | 475K .. 482K | 0.013 .. 0.013 | mailbox ahead |
| pm-batch | 51.6M .. 52.2M | 1.43 .. 1.44 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 2 .. 3 | 0 .. 0 | 0 .. 0 | 0 .. 1 |
| longest frame gap | 23.6 ms .. 25.5 ms | 22.6 ms .. 24.0 ms | 64.0 ms .. 68.3 ms | 27.3 ms .. 31.5 ms | 27.3 ms .. 32.4 ms | 42.2 ms .. 53.3 ms |
| longest pause of the producer, worst round | 3.6 ms .. 5.5 ms | 0.7 ms .. 1.0 ms | 16.6 ms .. 17.1 ms | 18.2 ms .. 20.3 ms | 16.8 ms .. 21.4 ms | 27.7 ms .. 35.4 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.7 ms .. 0.7 ms

### F2, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.60 .. 0.61

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 28.5M .. 28.8M |  |  |
| mb-transfer | 141K .. 142K | 0.0049 .. 0.0052 | mb-shared ahead |
| pm-clone | 519K .. 523K | 0.018 .. 0.018 | mailbox ahead |
| pm-transfer | 479K .. 487K | 0.017 .. 0.017 | mailbox ahead |
| pm-batch | 33.3M .. 33.3M | 1.16 .. 1.17 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 1 .. 2 | 2 .. 2 | 2 .. 2 | 0 .. 2 | 2 .. 3 | 1 .. 3 |
| longest frame gap | 66.1 ms .. 67.5 ms | 63.3 ms .. 66.0 ms | 64.2 ms .. 66.1 ms | 49.8 ms .. 66.1 ms | 65.3 ms .. 66.1 ms | 50.9 ms .. 66.1 ms |
| longest pause of the producer, worst round | 1.1 ms .. 25.9 ms | 0.6 ms .. 10.2 ms | 10.2 ms .. 13.7 ms | 0.3 ms .. 2.9 ms | 0.8 ms .. 6.2 ms | 0.7 ms .. 5.4 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.3 ms .. 0.6 ms

### F2, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.01, slow control 0.61 .. 0.61

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 27.5M .. 27.6M |  |  |
| mb-transfer | 137K .. 141K | 0.0050 .. 0.0051 | mb-shared ahead |
| pm-clone | 458K .. 472K | 0.017 .. 0.017 | mailbox ahead |
| pm-transfer | 470K .. 484K | 0.017 .. 0.017 | mailbox ahead |
| pm-batch | 31.7M .. 32.7M | 1.15 .. 1.18 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 1 .. 2 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 22.6 ms .. 24.0 ms | 22.5 ms .. 24.0 ms | 52.6 ms .. 64.6 ms | 26.0 ms .. 31.6 ms | 26.6 ms .. 30.7 ms | 37.3 ms .. 46.5 ms |
| longest pause of the producer, worst round | 0.7 ms .. 0.7 ms | 0.7 ms .. 0.7 ms | 13.6 ms .. 16.2 ms | 17.4 ms .. 18.2 ms | 17.5 ms .. 20.9 ms | 44.8 ms .. 57.0 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.7 ms .. 3.9 ms

### S64-4K-full, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.03, slow control 0.68 .. 0.71

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.15M .. 1.18M |  |  |
| mb-transfer | 107K .. 110K | 0.091 .. 0.095 | mb-shared ahead |
| pm-clone | 282K .. 290K | 0.24 .. 0.25 | mailbox ahead |
| pm-clone-window | 260K .. 271K | 0.22 .. 0.23 | mailbox ahead |
| pm-transfer | 325K .. 326K | 0.27 .. 0.28 | mailbox ahead |
| pm-batch | 996K .. 1.01M | 0.85 .. 0.87 | mailbox ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 2 .. 3 | 2 .. 2 | 2 .. 2 | 0 .. 2 | 2 .. 3 | 2 .. 3 | 0 .. 0 |
| longest frame gap | 64.5 ms .. 66.1 ms | 65.9 ms .. 66.5 ms | 53.7 ms .. 67.4 ms | 49.9 ms .. 65.0 ms | 65.3 ms .. 67.2 ms | 53.5 ms .. 66.7 ms | 32.3 ms .. 33.8 ms |
| longest pause of the producer, worst round | 0.3 ms .. 12.7 ms | 0.3 ms .. 0.6 ms | 12.9 ms .. 14.9 ms | 14.8 ms .. 25.2 ms | 5.8 ms .. 5.9 ms | 4.3 ms .. 5.1 ms | 192.8 ms .. 195.7 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.6 ms .. 0.6 ms

### S64-4K-full-light, main -> worker

**records/s** (primary) -- A/A copy 0.98 .. 1.00, slow control 0.63 .. 0.64

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.47M .. 1.48M |  |  |
| mb-transfer | 102K .. 106K | 0.069 .. 0.072 | mb-shared ahead |
| pm-clone | 340K .. 350K | 0.23 .. 0.24 | mailbox ahead |
| pm-clone-window | 302K .. 320K | 0.21 .. 0.22 | mailbox ahead |
| pm-transfer | 392K .. 401K | 0.27 .. 0.27 | mailbox ahead |
| pm-batch | 2.23M .. 2.27M | 1.51 .. 1.54 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 2 .. 3 | 2 .. 3 | 2 .. 2 | 0 .. 3 | 2 .. 3 | 2 .. 3 | 0 .. 0 |
| longest frame gap | 64.3 ms .. 65.7 ms | 54.4 ms .. 67.0 ms | 55.7 ms .. 64.8 ms | 49.7 ms .. 63.5 ms | 64.6 ms .. 66.0 ms | 50.4 ms .. 64.1 ms | 32.8 ms .. 33.8 ms |
| longest pause of the producer, worst round | 0.6 ms .. 2.9 ms | 0.6 ms .. 8.3 ms | 13.1 ms .. 13.3 ms | 5.2 ms .. 14.1 ms | 6.3 ms .. 14.4 ms | 0.3 ms .. 1.5 ms | 189.3 ms .. 189.9 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.2 ms .. 0.3 ms

### S64-4K-full, worker -> main

**records/s** (primary) -- A/A copy 1.01 .. 1.03, slow control 0.69 .. 0.71

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.14M .. 1.15M |  |  |
| mb-transfer | 106K .. 108K | 0.092 .. 0.095 | mb-shared ahead |
| pm-clone | 277K .. 283K | 0.24 .. 0.25 | mailbox ahead |
| pm-clone-window | 230K .. 231K | 0.20 .. 0.20 | mailbox ahead |
| pm-transfer | 333K .. 335K | 0.29 .. 0.29 | mailbox ahead |
| pm-batch | 1.03M .. 1.06M | 0.91 .. 0.93 | no clear difference |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 1 |
| longest frame gap | 23.0 ms .. 33.0 ms | 24.0 ms .. 30.4 ms | 31.3 ms .. 33.1 ms | 30.4 ms .. 34.3 ms | 22.5 ms .. 25.1 ms | 33.0 ms .. 34.4 ms | 42.4 ms .. 53.0 ms |
| longest pause of the producer, worst round | 0.7 ms .. 2.8 ms | 0.8 ms .. 5.8 ms | 8.3 ms .. 13.0 ms | 25.3 ms .. 27.8 ms | 6.1 ms .. 12.7 ms | 23.8 ms .. 24.7 ms | 124.1 ms .. 126.0 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.7 ms .. 1.5 ms

### S64-4K-full-light, worker -> main

**records/s** (primary) -- A/A copy 0.93 .. 1.00, slow control 0.64 .. 0.65

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.45M .. 1.48M |  |  |
| mb-transfer | 116K .. 117K | 0.079 .. 0.081 | mb-shared ahead |
| pm-clone | 330K .. 334K | 0.22 .. 0.23 | mailbox ahead |
| pm-clone-window | 268K .. 275K | 0.18 .. 0.19 | mailbox ahead |
| pm-transfer | 381K .. 395K | 0.26 .. 0.27 | mailbox ahead |
| pm-batch | 2.38M .. 2.45M | 1.62 .. 1.72 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 24.0 ms .. 28.0 ms | 24.0 ms .. 28.6 ms | 32.5 ms .. 33.6 ms | 29.5 ms .. 34.5 ms | 23.9 ms .. 25.5 ms | 31.3 ms .. 32.9 ms | 24.0 ms .. 31.6 ms |
| longest pause of the producer, worst round | 1.1 ms .. 4.6 ms | 1.2 ms .. 5.4 ms | 12.9 ms .. 15.1 ms | 24.2 ms .. 32.6 ms | 6.3 ms .. 17.5 ms | 22.7 ms .. 31.9 ms | 196.2 ms .. 201.0 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.4 ms .. 1.2 ms

### S64-16K-full, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.01, slow control 0.63 .. 0.64

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 362K .. 365K |  |  |
| mb-transfer | 74.2K .. 77.8K | 0.20 .. 0.22 | mb-shared ahead |
| pm-clone | 138K .. 140K | 0.38 .. 0.39 | mailbox ahead |
| pm-clone-window | 138K .. 141K | 0.39 .. 0.40 | mailbox ahead |
| pm-transfer | 183K .. 187K | 0.50 .. 0.52 | mailbox ahead |
| pm-batch | 297K .. 302K | 0.82 .. 0.85 | mailbox ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 2 .. 2 | 1 .. 3 | 1 .. 3 | 0 .. 0 | 2 .. 2 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 63.2 ms .. 65.9 ms | 52.5 ms .. 67.2 ms | 61.7 ms .. 65.0 ms | 34.8 ms .. 49.5 ms | 63.4 ms .. 67.0 ms | 33.5 ms .. 40.4 ms | 24.0 ms .. 30.0 ms |
| longest pause of the producer, worst round | 0.3 ms .. 6.1 ms | 0.4 ms .. 4.1 ms | 11.5 ms .. 18.7 ms | 160.1 ms .. 165.6 ms | 6.2 ms .. 19.2 ms | 172.7 ms .. 174.5 ms | 222.6 ms .. 224.8 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.5 ms .. 1.2 ms

### S64-16K-full-light, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.00, slow control 0.63 .. 0.64

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 376K .. 377K |  |  |
| mb-transfer | 68.2K .. 73.3K | 0.18 .. 0.19 | mb-shared ahead |
| pm-clone | 212K .. 223K | 0.57 .. 0.59 | mailbox ahead |
| pm-clone-window | 216K .. 234K | 0.57 .. 0.62 | mailbox ahead |
| pm-transfer | 322K .. 332K | 0.85 .. 0.88 | mailbox ahead |
| pm-batch | 757K .. 794K | 2.01 .. 2.12 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 2 .. 3 | 2 .. 3 | 2 .. 2 | 0 .. 0 | 2 .. 3 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 59.1 ms .. 64.7 ms | 64.5 ms .. 64.7 ms | 55.6 ms .. 69.9 ms | 36.3 ms .. 45.5 ms | 59.4 ms .. 68.2 ms | 34.6 ms .. 34.9 ms | 30.0 ms .. 33.5 ms |
| longest pause of the producer, worst round | 0.4 ms .. 3.6 ms | 0.4 ms .. 8.8 ms | 7.1 ms .. 9.9 ms | 156.5 ms .. 160.8 ms | 4.9 ms .. 17.5 ms | 175.4 ms .. 176.6 ms | 222.9 ms .. 235.5 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.5 ms .. 0.5 ms

### S64-16K-full, worker -> main

**records/s** (primary) -- A/A copy 0.98 .. 1.08, slow control 0.61 .. 0.63

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 336K .. 362K |  |  |
| mb-transfer | 79.9K .. 82.2K | 0.21 .. 0.24 | mb-shared ahead |
| pm-clone | 143K .. 147K | 0.39 .. 0.44 | mailbox ahead |
| pm-clone-window | 123K .. 134K | 0.34 .. 0.39 | mailbox ahead |
| pm-transfer | 184K .. 195K | 0.51 .. 0.55 | mailbox ahead |
| pm-batch | 316K .. 327K | 0.87 .. 0.97 | no clear difference |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 2 | 0 .. 1 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 1 |
| longest frame gap | 49.8 ms .. 55.5 ms | 34.9 ms .. 51.2 ms | 28.2 ms .. 33.5 ms | 36.4 ms .. 48.3 ms | 24.8 ms .. 25.5 ms | 33.0 ms .. 34.5 ms | 48.0 ms .. 51.0 ms |
| longest pause of the producer, worst round | 0.7 ms .. 0.7 ms | 0.7 ms .. 0.7 ms | 11.4 ms .. 15.8 ms | 42.4 ms .. 46.6 ms | 6.5 ms .. 13.3 ms | 34.1 ms .. 39.6 ms | 225.7 ms .. 231.2 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.7 ms .. 0.7 ms

### S64-16K-full-light, worker -> main

**records/s** (primary) -- A/A copy 1.01 .. 1.01, slow control 0.63 .. 0.64

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 371K .. 377K |  |  |
| mb-transfer | 99.9K .. 103K | 0.27 .. 0.28 | mb-shared ahead |
| pm-clone | 205K .. 219K | 0.55 .. 0.58 | mailbox ahead |
| pm-clone-window | 198K .. 199K | 0.52 .. 0.53 | mailbox ahead |
| pm-transfer | 316K .. 325K | 0.83 .. 0.88 | mailbox ahead |
| pm-batch | 824K .. 884K | 2.21 .. 2.44 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 24.0 ms .. 24.0 ms | 22.5 ms .. 24.0 ms | 27.2 ms .. 32.8 ms | 34.6 ms .. 43.7 ms | 23.4 ms .. 24.0 ms | 32.7 ms .. 33.1 ms | 20.9 ms .. 24.1 ms |
| longest pause of the producer, worst round | 1.0 ms .. 1.1 ms | 0.7 ms .. 0.8 ms | 8.4 ms .. 11.8 ms | 34.1 ms .. 39.8 ms | 6.7 ms .. 7.6 ms | 109.9 ms .. 114.1 ms | 223.9 ms .. 227.1 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.1 ms .. 5.2 ms

### SC, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.65 .. 0.65

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 451K .. 451K |  |  |
| mb-transfer | 111K .. 112K | 0.25 .. 0.25 | mb-shared ahead |
| pm-clone | 245K .. 246K | 0.54 .. 0.54 | mailbox ahead |
| pm-transfer | 245K .. 245K | 0.54 .. 0.54 | mailbox ahead |
| pm-batch | 457K .. 458K | 1.01 .. 1.02 | no clear difference |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 1 .. 2 | 1 .. 3 | 2 .. 2 | 0 .. 0 | 0 .. 2 | 0 .. 0 |
| longest frame gap | 51.9 ms .. 66.0 ms | 51.0 ms .. 66.2 ms | 55.8 ms .. 69.7 ms | 49.7 ms .. 49.8 ms | 49.4 ms .. 66.0 ms | 25.5 ms .. 25.5 ms |
| longest pause of the producer, worst round | 2.3 ms .. 44.7 ms | 1.5 ms .. 2.2 ms | 12.9 ms .. 15.2 ms | 0.3 ms .. 2.1 ms | 1.1 ms .. 4.5 ms | 284.5 ms .. 285.1 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 2.7 ms .. 15.0 ms

### SC, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.65 .. 0.65

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 451K .. 452K |  |  |
| mb-transfer | 106K .. 107K | 0.24 .. 0.24 | mb-shared ahead |
| pm-clone | 239K .. 240K | 0.53 .. 0.53 | mailbox ahead |
| pm-transfer | 239K .. 240K | 0.53 .. 0.53 | mailbox ahead |
| pm-batch | 456K .. 457K | 1.01 .. 1.01 | no clear difference |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 1 .. 2 | 2 .. 2 | 2 .. 2 | 0 .. 0 | 0 .. 0 | 26 .. 27 |
| longest frame gap | 50.1 ms .. 54.1 ms | 63.8 ms .. 65.6 ms | 54.2 ms .. 66.0 ms | 33.0 ms .. 33.0 ms | 30.1 ms .. 33.5 ms | 84.3 ms .. 84.9 ms |
| longest pause of the producer, worst round | 1.2 ms .. 4.7 ms | 1.2 ms .. 1.3 ms | 8.6 ms .. 9.9 ms | 24.7 ms .. 28.3 ms | 26.3 ms .. 31.7 ms | 283.0 ms .. 283.4 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.5 ms .. 2.1 ms

### FR, main -> worker

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 250K .. 252K | kept up |
| mb-transfer | 254K .. 254K | kept up |
| pm-clone | 250K .. 253K | kept up |
| pm-transfer | 252K .. 252K | kept up |
| pm-batch | 250K .. 253K | kept up |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch | idle |
|---|---|---|---|---|---|---|---|
| long frames per run (primary) | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 22.6 ms .. 25.3 ms | 23.8 ms .. 24.0 ms | 22.5 ms .. 24.8 ms | 22.6 ms .. 24.0 ms | 22.6 ms .. 24.1 ms | 24.0 ms .. 24.0 ms | 22.7 ms .. 24.1 ms |

### FR, worker -> main

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 252K .. 256K | kept up |
| mb-transfer | 254K .. 256K | kept up |
| pm-clone | 254K .. 255K | kept up |
| pm-transfer | 253K .. 254K | kept up |
| pm-batch | 248K .. 253K | kept up |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch | idle |
|---|---|---|---|---|---|---|---|
| long frames per run (primary) | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 23.9 ms .. 24.1 ms | 22.6 ms .. 24.0 ms | 24.0 ms .. 25.0 ms | 22.5 ms .. 24.0 ms | 22.6 ms .. 23.9 ms | 22.6 ms .. 24.2 ms | 24.0 ms .. 24.0 ms |

## Node v26.8.2, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 1d711a7b, runs: 3, rounds in each: 7, 300 ms of sending, burn table node. Each range is the lowest and highest run median.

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
| 1 | run-2026-12-17T17-04-44-563Z.jsonl | 2026-12-17T17:04:44.574Z | 8eae805 | 2.09, 1.41 | quiet |
| 2 | run-2026-12-17T17-29-03-117Z.jsonl | 2026-12-17T17:29:03.127Z | 8eae805 | 1.44, 1.59 | quiet |
| 3 | run-2026-12-17T17-52-56-773Z.jsonl | 2026-12-17T17:52:56.783Z | 8eae805 | 1.83, 1.69 | quiet |

### F1, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.64 .. 0.65

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 29.4M .. 29.6M |  |  |
| mb-transfer | 540K .. 551K | 0.018 .. 0.019 | mb-shared ahead |
| pm-clone | 2.25M .. 2.44M | 0.076 .. 0.083 | mailbox ahead |
| pm-transfer | 1.24M .. 1.43M | 0.042 .. 0.048 | mailbox ahead |
| pm-batch | 57.1M .. 57.7M | 1.95 .. 1.95 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 0.99 .. 1.02, slow control 1.87 .. 1.90

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 53.2 ns .. 53.4 ns |  |  |
| mb-transfer | 3.89 us .. 3.92 us | 72.81 .. 73.81 | mb-shared ahead |
| pm-clone | 715 ns .. 787 ns | 13.46 .. 14.44 | mailbox ahead |
| pm-transfer | 1.40 us .. 1.52 us | 26.16 .. 28.53 | mailbox ahead |
| pm-batch | 15.3 ns .. 15.7 ns | 0.28 .. 0.29 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| CPU per record, producer thread | 23.4 ns .. 23.6 ns | 23.1 ns .. 23.4 ns | 1.84 us .. 1.86 us | 239 ns .. 278 ns | 669 ns .. 729 ns | 7.28 ns .. 7.34 ns |
| CPU per record, consumer thread | 27.2 ns .. 27.3 ns | 26.9 ns .. 27.8 ns | 1.78 us .. 1.79 us | 422 ns .. 451 ns | 646 ns .. 700 ns | 6.65 ns .. 6.85 ns |
| GC events per million records, producer, minor | 0.241 .. 0.340 | 0.234 .. 0.332 | 409 .. 411 | 0.868 .. 1.11 | 164 .. 164 | 0.887 .. 0.893 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 2.7 B .. 3.0 B | 2.7 B .. 2.9 B | 946.5 B .. 951.9 B | 16.6 B .. 21.4 B | 362.2 B .. 364.8 B | 2.8 B .. 2.9 B |
| GC events per million records, consumer, minor | 4.27 .. 4.33 | 4.26 .. 4.31 | 248 .. 251 | 83.2 .. 84.5 | 136 .. 144 | 1.01 .. 1.06 |
| GC events per million records, consumer, major | 0.114 .. 0.114 | 0.113 .. 0.114 | 6.10 .. 6.23 | 0.868 .. 1.11 | 2.30 .. 2.65 | 0.0591 .. 0.0596 |
| GC events per million records, consumer, incremental | 0.114 .. 0.114 | 0.113 .. 0.114 | 6.10 .. 6.23 | 0.868 .. 1.11 | 2.30 .. 2.65 | 0.0591 .. 0.0595 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 16.1 B .. 16.5 B | 16.0 B .. 16.4 B | 982.0 B .. 984.1 B | 354.2 B .. 356.4 B | 482.6 B .. 486.4 B | 2.6 B .. 2.6 B |
| refusals per run | 117 .. 122 | 112 .. 123 | 206 .. 210 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 1024 .. 1024 | 1024 .. 1024 | 1024 .. 1024 | 342016 .. 519680 | 1792 .. 2304 | 22528 .. 26624 |
| growth of peak memory | 12.5 MB .. 12.7 MB | 12.6 MB .. 12.9 MB | 14.6 MB .. 15.1 MB | 124.0 MB .. 157.3 MB | 13.5 MB .. 14.3 MB | 23.9 MB .. 27.0 MB |
| longest pause of the producer, worst round | 1.3 ms .. 1.6 ms | 0.7 ms .. 1.4 ms | 1.7 ms .. 2.1 ms | 0.4 ms .. 0.6 ms | 0.5 ms .. 0.8 ms | 0.4 ms .. 1.1 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.2 ms .. 1.8 ms

### F1, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.65 .. 0.65

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 29.3M .. 29.5M |  |  |
| mb-transfer | 457K .. 459K | 0.016 .. 0.016 | mb-shared ahead |
| pm-clone | 1.95M .. 1.98M | 0.066 .. 0.067 | mailbox ahead |
| pm-transfer | 1.52M .. 1.55M | 0.052 .. 0.053 | mailbox ahead |
| pm-batch | 56.4M .. 57.1M | 1.91 .. 1.93 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.00 .. 1.01, slow control 1.89 .. 1.92

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 53.8 ns .. 54.1 ns |  |  |
| mb-transfer | 4.60 us .. 4.61 us | 84.56 .. 85.59 | mb-shared ahead |
| pm-clone | 791 ns .. 803 ns | 14.66 .. 15.07 | mailbox ahead |
| pm-transfer | 1.32 us .. 1.35 us | 24.45 .. 25.13 | mailbox ahead |
| pm-batch | 16.0 ns .. 16.2 ns | 0.30 .. 0.30 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| CPU per record, producer thread | 23.4 ns .. 23.6 ns | 23.5 ns .. 23.9 ns | 2.10 us .. 2.11 us | 223 ns .. 234 ns | 584 ns .. 600 ns | 7.36 ns .. 7.48 ns |
| CPU per record, consumer thread | 27.1 ns .. 27.4 ns | 27.6 ns .. 27.8 ns | 2.16 us .. 2.17 us | 519 ns .. 528 ns | 654 ns .. 669 ns | 7.07 ns .. 7.24 ns |
| GC events per million records, producer, minor | 0.228 .. 0.230 | 0.228 .. 0.231 | 252 .. 256 | 0.797 .. 0.825 | 81.0 .. 81.5 | 0.890 .. 0.899 |
| GC events per million records, producer, major | 0.114 .. 0.115 | 0.114 .. 0.116 | 7.28 .. 7.30 | 0.783 .. 0.825 | 1.99 .. 2.03 | 0.0595 .. 0.0600 |
| GC events per million records, producer, incremental | 0.114 .. 0.115 | 0.114 .. 0.116 | 7.14 .. 7.30 | 0.783 .. 0.817 | 1.99 .. 2.03 | 0.0595 .. 0.0600 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 2.3 B .. 2.4 B | 2.3 B .. 2.4 B | 1019.1 B .. 1039.5 B | 19.6 B .. 21.4 B | 321.4 B .. 322.5 B | 2.6 B .. 2.6 B |
| GC events per million records, consumer, minor | 8.55 .. 8.68 | 8.61 .. 8.77 | 488 .. 488 | 165 .. 165 | 217 .. 218 | 1.07 .. 1.08 |
| GC events per million records, consumer, major | 0.114 .. 0.115 | 0.114 .. 0.116 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 17.5 B .. 17.8 B | 17.6 B .. 18.0 B | 995.6 B .. 998.0 B | 352.9 B .. 353.3 B | 475.4 B .. 481.1 B | 2.8 B .. 2.9 B |
| refusals per run | 164 .. 175 | 169 .. 189 | 18273 .. 21666 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 1024 .. 1024 | 1024 .. 1024 | 1024 .. 1024 | 663552 .. 735232 | 57088 .. 62464 | 9216 .. 13056 |
| growth of peak memory | 9.4 MB .. 9.5 MB | 9.4 MB .. 9.6 MB | 14.1 MB .. 14.3 MB | 171.8 MB .. 190.6 MB | 34.4 MB .. 36.3 MB | 23.2 MB .. 27.5 MB |
| longest pause of the producer, worst round | 1.1 ms .. 1.6 ms | 1.0 ms .. 1.7 ms | 1.9 ms .. 3.8 ms | 0.4 ms .. 1.8 ms | 0.9 ms .. 1.3 ms | 0.9 ms .. 1.6 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.5 ms .. 1.7 ms

### F2, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.00, slow control 0.64 .. 0.65

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 29.3M .. 29.5M |  |  |
| mb-transfer | 543K .. 551K | 0.018 .. 0.019 | mb-shared ahead |
| pm-clone | 2.34M .. 2.53M | 0.081 .. 0.086 | mailbox ahead |
| pm-transfer | 1.25M .. 1.39M | 0.042 .. 0.047 | mailbox ahead |
| pm-batch | 52.2M .. 53.3M | 1.79 .. 1.81 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.00 .. 1.00, slow control 1.85 .. 1.88

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 54.2 ns .. 54.6 ns |  |  |
| mb-transfer | 3.89 us .. 3.92 us | 71.64 .. 71.96 | mb-shared ahead |
| pm-clone | 692 ns .. 749 ns | 12.94 .. 13.79 | mailbox ahead |
| pm-transfer | 1.42 us .. 1.52 us | 26.15 .. 27.99 | mailbox ahead |
| pm-batch | 17.8 ns .. 18.4 ns | 0.33 .. 0.33 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| CPU per record, producer thread | 23.5 ns .. 23.6 ns | 23.6 ns .. 23.7 ns | 1.84 us .. 1.86 us | 233 ns .. 267 ns | 683 ns .. 736 ns | 8.35 ns .. 8.74 ns |
| CPU per record, consumer thread | 27.9 ns .. 28.1 ns | 27.8 ns .. 28.3 ns | 1.79 us .. 1.81 us | 406 ns .. 434 ns | 649 ns .. 708 ns | 7.98 ns .. 8.21 ns |
| GC events per million records, producer, minor | 0.343 .. 0.345 | 0.344 .. 0.345 | 411 .. 414 | 0.831 .. 1.05 | 164 .. 164 | 0.892 .. 0.908 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 2.8 B .. 3.0 B | 2.6 B .. 2.8 B | 920.5 B .. 946.7 B | 16.8 B .. 18.0 B | 400.3 B .. 401.3 B | 2.8 B .. 2.9 B |
| GC events per million records, consumer, minor | 4.23 .. 4.33 | 4.20 .. 4.28 | 250 .. 251 | 83.0 .. 85.4 | 137 .. 142 | 1.02 .. 1.04 |
| GC events per million records, consumer, major | 0.114 .. 0.115 | 0.115 .. 0.115 | 6.09 .. 6.16 | 0.826 .. 0.844 | 2.44 .. 2.57 | 0.0637 .. 0.0649 |
| GC events per million records, consumer, incremental | 0.114 .. 0.115 | 0.115 .. 0.115 | 6.09 .. 6.16 | 0.826 .. 0.844 | 2.44 .. 2.57 | 0.0633 .. 0.0639 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 15.8 B .. 16.1 B | 15.8 B .. 16.1 B | 983.7 B .. 992.7 B | 353.4 B .. 355.5 B | 486.4 B .. 487.8 B | 2.6 B .. 2.7 B |
| refusals per run | 112 .. 133 | 113 .. 122 | 200 .. 222 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 1024 .. 1024 | 1024 .. 1024 | 1024 .. 1024 | 373504 .. 549632 | 1792 .. 2048 | 22528 .. 27648 |
| growth of peak memory | 12.6 MB .. 12.8 MB | 12.7 MB .. 12.9 MB | 15.0 MB .. 15.2 MB | 130.5 MB .. 177.7 MB | 13.7 MB .. 14.5 MB | 39.0 MB .. 39.4 MB |
| longest pause of the producer, worst round | 0.6 ms .. 1.2 ms | 0.7 ms .. 1.1 ms | 1.7 ms .. 2.0 ms | 0.4 ms .. 0.6 ms | 0.5 ms .. 0.7 ms | 0.2 ms .. 0.3 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.0 ms .. 1.1 ms

### F2, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.65 .. 0.65

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 29.0M .. 29.2M |  |  |
| mb-transfer | 456K .. 464K | 0.016 .. 0.016 | mb-shared ahead |
| pm-clone | 1.89M .. 1.97M | 0.064 .. 0.068 | mailbox ahead |
| pm-transfer | 1.49M .. 1.53M | 0.051 .. 0.053 | mailbox ahead |
| pm-batch | 52.7M .. 53.6M | 1.79 .. 1.85 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.00 .. 1.01, slow control 1.86 .. 1.87

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 54.9 ns .. 55.4 ns |  |  |
| mb-transfer | 4.55 us .. 4.61 us | 82.51 .. 83.09 | mb-shared ahead |
| pm-clone | 793 ns .. 840 ns | 14.63 .. 15.29 | mailbox ahead |
| pm-transfer | 1.34 us .. 1.35 us | 24.10 .. 24.47 | mailbox ahead |
| pm-batch | 18.1 ns .. 18.8 ns | 0.33 .. 0.34 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| CPU per record, producer thread | 23.8 ns .. 24.0 ns | 23.8 ns .. 24.2 ns | 2.08 us .. 2.10 us | 228 ns .. 249 ns | 589 ns .. 604 ns | 8.28 ns .. 8.65 ns |
| CPU per record, consumer thread | 28.2 ns .. 28.5 ns | 27.8 ns .. 28.5 ns | 2.14 us .. 2.17 us | 522 ns .. 546 ns | 659 ns .. 666 ns | 8.25 ns .. 8.45 ns |
| GC events per million records, producer, minor | 0.231 .. 0.232 | 0.230 .. 0.234 | 258 .. 263 | 0.825 .. 0.948 | 88.1 .. 88.8 | 0.885 .. 0.899 |
| GC events per million records, producer, major | 0.115 .. 0.116 | 0.115 .. 0.117 | 7.17 .. 7.28 | 0.791 .. 0.937 | 2.00 .. 2.04 | 0.0632 .. 0.0642 |
| GC events per million records, producer, incremental | 0.115 .. 0.116 | 0.115 .. 0.117 | 7.17 .. 7.28 | 0.791 .. 0.937 | 2.00 .. 2.04 | 0.0632 .. 0.0642 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 2.3 B .. 2.4 B | 2.3 B .. 2.3 B | 1038.3 B .. 1054.1 B | 21.6 B .. 24.0 B | 348.7 B .. 349.3 B | 2.5 B .. 2.7 B |
| GC events per million records, consumer, minor | 8.56 .. 8.71 | 8.40 .. 8.64 | 487 .. 490 | 165 .. 165 | 217 .. 218 | 1.09 .. 1.13 |
| GC events per million records, consumer, major | 0.115 .. 0.116 | 0.115 .. 0.117 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 17.6 B .. 17.9 B | 17.2 B .. 17.6 B | 986.5 B .. 1047.6 B | 353.1 B .. 354.3 B | 476.2 B .. 480.1 B | 2.8 B .. 2.9 B |
| refusals per run | 167 .. 186 | 169 .. 184 | 19263 .. 21028 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 1024 .. 1024 | 1024 .. 1024 | 1024 .. 1024 | 623104 .. 702464 | 54272 .. 66560 | 11008 .. 14080 |
| growth of peak memory | 9.6 MB .. 9.8 MB | 9.4 MB .. 10.2 MB | 14.2 MB .. 14.7 MB | 163.1 MB .. 182.5 MB | 33.8 MB .. 38.5 MB | 37.5 MB .. 37.7 MB |
| longest pause of the producer, worst round | 1.0 ms .. 1.7 ms | 1.0 ms .. 1.7 ms | 2.5 ms .. 3.4 ms | 0.4 ms .. 1.5 ms | 0.8 ms .. 0.9 ms | 0.7 ms .. 1.2 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.1 ms .. 1.4 ms

### S64-4K-8, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.00, slow control 0.63 .. 0.63

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 5.61M .. 5.65M |  |  |
| mb-transfer | 505K .. 509K | 0.090 .. 0.091 | mb-shared ahead |
| pm-clone | 2.26M .. 2.38M | 0.40 .. 0.42 | mailbox ahead |
| pm-transfer | 1.21M .. 1.39M | 0.21 .. 0.25 | mailbox ahead |
| pm-batch | 47.7M .. 48.3M | 8.45 .. 8.58 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.01 .. 1.02, slow control 4.17 .. 4.19

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 140 ns .. 141 ns |  |  |
| mb-transfer | 4.20 us .. 4.23 us | 29.73 .. 30.20 | mb-shared ahead |
| pm-clone | 740 ns .. 771 ns | 5.31 .. 5.48 | mailbox ahead |
| pm-transfer | 1.43 us .. 1.57 us | 10.21 .. 11.08 | mailbox ahead |
| pm-batch | 22.2 ns .. 22.4 ns | 0.16 .. 0.16 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| CPU per record, producer thread | 63.1 ns .. 63.5 ns | 63.3 ns .. 63.9 ns | 1.99 us .. 2.01 us | 263 ns .. 273 ns | 681 ns .. 756 ns | 10.4 ns .. 10.7 ns |
| CPU per record, consumer thread | 60.2 ns .. 60.7 ns | 61.6 ns .. 62.5 ns | 1.92 us .. 1.95 us | 424 ns .. 443 ns | 659 ns .. 723 ns | 9.95 ns .. 10.0 ns |
| GC events per million records, producer, minor | 2.98 .. 3.00 | 3.00 .. 3.05 | 504 .. 507 | 0 .. 0 | 162 .. 164 | 0.919 .. 0.930 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 17.2 B .. 19.0 B | 17.1 B .. 18.0 B | 1019.3 B .. 1049.3 B | 17.4 B .. 20.9 B | 392.9 B .. 397.3 B | 3.1 B .. 3.1 B |
| GC events per million records, consumer, minor | 4.15 .. 6.73 | 4.22 .. 6.72 | 261 .. 267 | 81.9 .. 82.3 | 135 .. 136 | 1.01 .. 1.07 |
| GC events per million records, consumer, major | 0.596 .. 0.599 | 0.599 .. 0.609 | 6.67 .. 6.71 | 1.01 .. 1.07 | 2.38 .. 2.73 | 0.0709 .. 0.0716 |
| GC events per million records, consumer, incremental | 0.596 .. 0.599 | 0.598 .. 0.609 | 6.67 .. 6.71 | 1.01 .. 1.07 | 2.38 .. 2.73 | 0.0709 .. 0.0716 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 23.3 B .. 23.9 B | 23.3 B .. 23.6 B | 1005.1 B .. 1010.1 B | 352.7 B .. 354.4 B | 481.7 B .. 484.3 B | 2.8 B .. 2.9 B |
| refusals per run | 17657 .. 17748 | 17408 .. 17633 | 2816 .. 2962 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 64 .. 64 | 64 .. 64 | 64 .. 64 | 357744 .. 393424 | 1152 .. 1712 | 17408 .. 20992 |
| growth of peak memory | 12.2 MB .. 14.5 MB | 12.1 MB .. 14.5 MB | 14.2 MB .. 14.5 MB | 102.9 MB .. 111.5 MB | 14.0 MB .. 14.6 MB | 48.7 MB .. 48.9 MB |
| longest pause of the producer, worst round | 1.0 ms .. 1.3 ms | 1.2 ms .. 2.4 ms | 0.6 ms .. 1.5 ms | 0.1 ms .. 0.1 ms | 0.3 ms .. 0.4 ms | 0.2 ms .. 0.2 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.8 ms .. 2.1 ms, mb-shared-pad 0.7 ms .. 1.2 ms

### S64-4K-8, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.01, slow control 0.63 .. 0.64

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 5.56M .. 5.65M |  |  |
| mb-transfer | 442K .. 447K | 0.078 .. 0.080 | mb-shared ahead |
| pm-clone | 1.95M .. 1.97M | 0.35 .. 0.35 | mailbox ahead |
| pm-transfer | 1.47M .. 1.54M | 0.26 .. 0.27 | mailbox ahead |
| pm-batch | 48.1M .. 48.3M | 8.48 .. 8.60 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 0.99 .. 1.01, slow control 4.05 .. 4.16

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 143 ns .. 147 ns |  |  |
| mb-transfer | 4.74 us .. 4.78 us | 32.76 .. 33.64 | mb-shared ahead |
| pm-clone | 799 ns .. 805 ns | 5.59 .. 5.63 | mailbox ahead |
| pm-transfer | 1.34 us .. 1.35 us | 9.00 .. 9.54 | mailbox ahead |
| pm-batch | 22.3 ns .. 22.4 ns | 0.15 .. 0.16 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| CPU per record, producer thread | 63.8 ns .. 64.9 ns | 63.6 ns .. 64.1 ns | 2.16 us .. 2.19 us | 228 ns .. 237 ns | 596 ns .. 609 ns | 10.4 ns .. 10.4 ns |
| CPU per record, consumer thread | 60.3 ns .. 61.0 ns | 60.4 ns .. 61.4 ns | 2.23 us .. 2.25 us | 524 ns .. 529 ns | 656 ns .. 670 ns | 10.1 ns .. 10.1 ns |
| GC events per million records, producer, minor | 2.99 .. 3.02 | 3.00 .. 3.02 | 534 .. 540 | 0.824 .. 0.865 | 88.2 .. 88.6 | 0.917 .. 0.919 |
| GC events per million records, producer, major | 0.597 .. 0.604 | 0.600 .. 0.604 | 7.55 .. 7.61 | 0.805 .. 0.809 | 2.01 .. 2.09 | 0.0705 .. 0.0707 |
| GC events per million records, producer, incremental | 0.597 .. 0.604 | 0.600 .. 0.604 | 7.53 .. 7.61 | 0.805 .. 0.809 | 2.01 .. 2.09 | 0.0705 .. 0.0707 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 15.5 B .. 16.5 B | 14.7 B .. 16.2 B | 1124.8 B .. 1130.3 B | 20.5 B .. 22.2 B | 348.2 B .. 354.6 B | 2.7 B .. 2.8 B |
| GC events per million records, consumer, minor | 7.24 .. 7.31 | 7.27 .. 7.37 | 493 .. 498 | 165 .. 165 | 218 .. 218 | 1.12 .. 1.13 |
| GC events per million records, consumer, major | 0.597 .. 0.604 | 0.600 .. 0.604 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 22.7 B .. 23.5 B | 23.3 B .. 24.2 B | 1037.8 B .. 1067.3 B | 352.3 B .. 353.2 B | 478.1 B .. 479.0 B | 3.1 B .. 3.1 B |
| refusals per run | 17586 .. 17768 | 17580 .. 17670 | 20768 .. 24755 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 64 .. 64 | 64 .. 64 | 64 .. 64 | 652432 .. 707088 | 51968 .. 57680 | 7664 .. 7888 |
| growth of peak memory | 11.1 MB .. 11.5 MB | 11.3 MB .. 11.5 MB | 10.7 MB .. 11.0 MB | 169.7 MB .. 183.8 MB | 33.3 MB .. 35.5 MB | 47.4 MB .. 47.5 MB |
| longest pause of the producer, worst round | 1.1 ms .. 1.1 ms | 1.1 ms .. 1.9 ms | 1.7 ms .. 1.8 ms | 0.1 ms .. 0.5 ms | 0.7 ms .. 1.0 ms | 0.6 ms .. 1.3 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.1 ms .. 1.3 ms, mb-shared-pad 1.1 ms .. 1.1 ms

### S64-4K-full, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.51 .. 0.52

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.67M .. 1.67M |  |  |
| mb-transfer | 352K .. 355K | 0.21 .. 0.21 | mb-shared ahead |
| pm-clone | 932K .. 967K | 0.56 .. 0.58 | mailbox ahead |
| pm-clone-window | 1.05M .. 1.07M | 0.62 .. 0.64 | mailbox ahead |
| pm-transfer | 806K .. 840K | 0.48 .. 0.50 | mailbox ahead |
| pm-batch | 2.25M .. 2.30M | 1.35 .. 1.37 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 0.99 .. 1.02, slow control 1.88 .. 1.91

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.30 us .. 1.31 us |  |  |
| mb-transfer | 5.67 us .. 5.76 us | 4.34 .. 4.39 | mb-shared ahead |
| pm-clone | 1.95 us .. 2.00 us | 1.49 .. 1.54 | mailbox ahead |
| pm-clone-window | 1.82 us .. 1.87 us | 1.39 .. 1.44 | mailbox ahead |
| pm-transfer | 2.39 us .. 2.43 us | 1.84 .. 1.85 | mailbox ahead |
| pm-batch | 1.10 us .. 1.11 us | 0.84 .. 0.85 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 631 ns .. 636 ns | 631 ns .. 640 ns | 2.85 us .. 2.88 us | 747 ns .. 752 ns | 753 ns .. 760 ns | 1.17 us .. 1.20 us | 444 ns .. 451 ns |
| CPU per record, consumer thread | 618 ns .. 622 ns | 623 ns .. 625 ns | 2.40 us .. 2.43 us | 1.05 us .. 1.07 us | 950 ns .. 968 ns | 1.09 us .. 1.10 us | 440 ns .. 443 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 468 .. 470 | 0 .. 0 | 12.7 .. 13.2 | 139 .. 141 | 7.63 .. 7.63 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 30.0 B .. 34.1 B | 31.7 B .. 35.4 B | 1016.8 B .. 1032.9 B | 33.0 B .. 34.4 B | 96.8 B .. 98.4 B | 342.4 B .. 346.4 B | 41.9 B .. 43.0 B |
| GC events per million records, consumer, minor | 51.6 .. 54.3 | 54.0 .. 54.0 | 271 .. 526 | 91.6 .. 160 | 195 .. 197 | 266 .. 270 | 0 .. 0 |
| GC events per million records, consumer, major | 2.13 .. 2.15 | 2.13 .. 2.16 | 9.55 .. 9.68 | 3.81 .. 7.63 | 3.16 .. 3.37 | 3.95 .. 4.19 | 42.0 .. 45.8 |
| GC events per million records, consumer, incremental | 2.13 .. 2.15 | 2.13 .. 2.16 | 9.41 .. 9.68 | 3.81 .. 3.81 | 0 .. 3.29 | 0 .. 0 | 42.0 .. 45.8 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 151.9 B .. 160.9 B | 154.1 B .. 160.4 B | 1029.6 B .. 1078.9 B | 384.3 B .. 385.7 B | 395.1 B .. 399.6 B | 523.3 B .. 525.4 B | 72.4 B .. 73.5 B |
| refusals per run | 59 .. 69 | 50 .. 56 | 1679 .. 1695 | 0 .. 0 | 10493 .. 10557 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 64 .. 64 | 64 .. 64 | 64 .. 64 | 80032 .. 82368 | 64 .. 64 | 1568 .. 2496 | 2464 .. 2656 |
| growth of peak memory | 21.6 MB .. 21.8 MB | 21.6 MB .. 21.9 MB | 33.2 MB .. 44.1 MB | 458.6 MB .. 497.1 MB | 36.1 MB .. 49.4 MB | 31.9 MB .. 35.0 MB | 181.3 MB .. 199.9 MB |
| longest pause of the producer, worst round | 0.6 ms .. 0.7 ms | 0.6 ms .. 1.9 ms | 1.1 ms .. 2.8 ms | 102.4 ms .. 105.6 ms | 1.6 ms .. 2.0 ms | 0.5 ms .. 9.4 ms | 182.0 ms .. 183.6 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.7 ms .. 0.8 ms, mb-shared-pad 0.7 ms .. 1.9 ms

### S64-4K-full-light, main -> worker

**records/s** (primary) -- A/A copy 0.98 .. 1.01, slow control 0.66 .. 0.66

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.30M .. 1.31M |  |  |
| mb-transfer | 360K .. 362K | 0.28 .. 0.28 | mb-shared ahead |
| pm-clone | 1.22M .. 1.30M | 0.93 .. 0.99 | no clear difference |
| pm-clone-window | 1.18M .. 1.20M | 0.90 .. 0.91 | no clear difference |
| pm-transfer | 816K .. 833K | 0.62 .. 0.63 | mailbox ahead |
| pm-batch | 2.16M .. 2.21M | 1.66 .. 1.69 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 0.99 .. 1.01, slow control 1.64 .. 1.65

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.49 us .. 1.52 us |  |  |
| mb-transfer | 5.27 us .. 5.28 us | 3.46 .. 3.54 | mb-shared ahead |
| pm-clone | 1.65 us .. 1.70 us | 1.07 .. 1.15 | no clear difference |
| pm-clone-window | 1.72 us .. 1.74 us | 1.14 .. 1.15 | mailbox ahead |
| pm-transfer | 2.25 us .. 2.30 us | 1.52 .. 1.54 | mailbox ahead |
| pm-batch | 946 ns .. 962 ns | 0.63 .. 0.64 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 811 ns .. 818 ns | 813 ns .. 818 ns | 2.80 us .. 2.81 us | 739 ns .. 761 ns | 800 ns .. 810 ns | 1.18 us .. 1.20 us | 464 ns .. 471 ns |
| CPU per record, consumer thread | 612 ns .. 623 ns | 618 ns .. 626 ns | 2.07 us .. 2.09 us | 789 ns .. 818 ns | 802 ns .. 806 ns | 947 ns .. 964 ns | 239 ns .. 242 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 470 .. 472 | 0 .. 0 | 8.85 .. 11.0 | 140 .. 140 | 7.63 .. 7.63 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 32.1 B .. 37.9 B | 37.8 B .. 40.6 B | 1020.8 B .. 1087.0 B | 28.1 B .. 29.9 B | 82.5 B .. 84.3 B | 334.0 B .. 338.9 B | 42.7 B .. 43.4 B |
| GC events per million records, consumer, minor | 57.6 .. 57.8 | 56.8 .. 58.6 | 528 .. 534 | 168 .. 168 | 202 .. 204 | 270 .. 271 | 0 .. 0 |
| GC events per million records, consumer, major | 2.73 .. 2.76 | 2.74 .. 2.77 | 9.42 .. 9.45 | 3.81 .. 3.81 | 2.90 .. 2.96 | 4.10 .. 4.16 | 53.4 .. 53.4 |
| GC events per million records, consumer, incremental | 2.73 .. 2.75 | 2.74 .. 2.76 | 0 .. 0 | 0 .. 3.81 | 0 .. 2.85 | 0 .. 0 | 53.4 .. 53.4 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 177.4 B .. 180.1 B | 177.2 B .. 179.7 B | 1068.2 B .. 1083.8 B | 376.7 B .. 387.5 B | 396.4 B .. 400.0 B | 526.0 B .. 528.8 B | 67.7 B .. 70.0 B |
| refusals per run | 39 .. 47 | 46 .. 53 | 1758 .. 1783 | 0 .. 0 | 8433 .. 9047 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 64 .. 64 | 64 .. 64 | 64 .. 64 | 11680 .. 18880 | 64 .. 64 | 1328 .. 1552 | 1840 .. 3312 |
| growth of peak memory | 21.3 MB .. 21.6 MB | 21.6 MB .. 21.8 MB | 31.3 MB .. 31.8 MB | 97.0 MB .. 136.7 MB | 37.1 MB .. 50.9 MB | 28.5 MB .. 36.2 MB | 120.3 MB .. 124.3 MB |
| longest pause of the producer, worst round | 0.6 ms .. 1.7 ms | 0.5 ms .. 1.5 ms | 2.1 ms .. 2.3 ms | 104.8 ms .. 110.2 ms | 1.6 ms .. 1.8 ms | 0.5 ms .. 1.1 ms | 175.4 ms .. 178.2 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.4 ms .. 2.8 ms

### S64-4K-full, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.51 .. 0.51

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.66M .. 1.67M |  |  |
| mb-transfer | 364K .. 371K | 0.22 .. 0.22 | mb-shared ahead |
| pm-clone | 841K .. 867K | 0.51 .. 0.52 | mailbox ahead |
| pm-clone-window | 921K .. 951K | 0.56 .. 0.57 | mailbox ahead |
| pm-transfer | 898K .. 924K | 0.53 .. 0.56 | mailbox ahead |
| pm-batch | 2.22M .. 2.27M | 1.34 .. 1.37 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 0.98 .. 1.00, slow control 1.88 .. 1.93

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.33 us .. 1.34 us |  |  |
| mb-transfer | 5.65 us .. 5.76 us | 4.25 .. 4.31 | mb-shared ahead |
| pm-clone | 2.04 us .. 2.08 us | 1.53 .. 1.57 | mailbox ahead |
| pm-clone-window | 1.94 us .. 1.99 us | 1.46 .. 1.51 | mailbox ahead |
| pm-transfer | 2.26 us .. 2.32 us | 1.70 .. 1.79 | mailbox ahead |
| pm-batch | 1.08 us .. 1.10 us | 0.82 .. 0.83 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 640 ns .. 643 ns | 611 ns .. 639 ns | 2.74 us .. 2.81 us | 752 ns .. 780 ns | 740 ns .. 770 ns | 1.07 us .. 1.11 us | 446 ns .. 458 ns |
| CPU per record, consumer thread | 624 ns .. 625 ns | 602 ns .. 625 ns | 2.52 us .. 2.54 us | 1.17 us .. 1.19 us | 1.07 us .. 1.09 us | 1.06 us .. 1.09 us | 444 ns .. 456 ns |
| GC events per million records, producer, minor | 0 .. 2.16 | 0 .. 2.16 | 240 .. 461 | 0 .. 0 | 7.23 .. 11.0 | 133 .. 137 | 7.63 .. 7.63 |
| GC events per million records, producer, major | 2.05 .. 2.16 | 2.04 .. 2.15 | 9.19 .. 9.43 | 0 .. 0 | 3.59 .. 3.70 | 3.81 .. 3.81 | 3.81 .. 3.81 |
| GC events per million records, producer, incremental | 2.05 .. 2.16 | 0 .. 2.15 | 0 .. 9.26 | 0 .. 0 | 3.59 .. 3.70 | 3.81 .. 3.81 | 3.81 .. 3.81 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 44.1 B .. 47.8 B | 42.1 B .. 44.4 B | 938.2 B .. 1008.3 B | 42.6 B .. 45.1 B | 85.2 B .. 88.6 B | 319.3 B .. 320.4 B | 48.3 B .. 53.0 B |
| GC events per million records, consumer, minor | 52.4 .. 54.0 | 51.9 .. 53.4 | 543 .. 545 | 168 .. 168 | 199 .. 200 | 267 .. 267 | 0 .. 0 |
| GC events per million records, consumer, major | 4.32 .. 4.34 | 4.15 .. 4.33 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 38.1 .. 45.8 |
| GC events per million records, consumer, incremental | 2.16 .. 2.17 | 2.07 .. 2.17 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 38.1 .. 45.8 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 152.8 B .. 156.7 B | 152.7 B .. 155.8 B | 1122.2 B .. 1192.5 B | 391.2 B .. 395.1 B | 444.7 B .. 451.6 B | 565.8 B .. 567.9 B | 74.1 B .. 79.7 B |
| refusals per run | 105 .. 121 | 123 .. 136 | 1719 .. 1762 | 0 .. 0 | 9851 .. 10392 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 64 .. 64 | 64 .. 64 | 64 .. 64 | 96416 .. 97888 | 64 .. 64 | 656 .. 688 | 2640 .. 3408 |
| growth of peak memory | 18.2 MB .. 18.8 MB | 18.3 MB .. 18.6 MB | 40.8 MB .. 58.9 MB | 542.0 MB .. 554.6 MB | 31.5 MB .. 32.8 MB | 29.2 MB .. 34.8 MB | 197.8 MB .. 221.1 MB |
| longest pause of the producer, worst round | 1.5 ms .. 1.7 ms | 1.4 ms .. 2.0 ms | 2.3 ms .. 2.8 ms | 99.6 ms .. 102.1 ms | 1.2 ms .. 1.4 ms | 17.6 ms .. 19.1 ms | 181.5 ms .. 182.0 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.3 ms .. 1.4 ms, mb-shared-pad 1.2 ms .. 2.1 ms

### S64-4K-full-light, worker -> main

**records/s** (primary) -- A/A copy 0.98 .. 1.00, slow control 0.65 .. 0.66

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.31M .. 1.31M |  |  |
| mb-transfer | 370K .. 373K | 0.28 .. 0.28 | mb-shared ahead |
| pm-clone | 1.10M .. 1.13M | 0.82 .. 0.87 | mailbox ahead |
| pm-clone-window | 1.21M .. 1.26M | 0.93 .. 0.97 | no clear difference |
| pm-transfer | 836K .. 841K | 0.63 .. 0.64 | mailbox ahead |
| pm-batch | 2.15M .. 2.21M | 1.61 .. 1.69 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.00 .. 1.02, slow control 1.67 .. 1.68

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.48 us .. 1.51 us |  |  |
| mb-transfer | 5.31 us .. 5.37 us | 3.55 .. 3.57 | mb-shared ahead |
| pm-clone | 1.74 us .. 1.79 us | 1.16 .. 1.19 | mailbox ahead |
| pm-clone-window | 1.67 us .. 1.72 us | 1.11 .. 1.14 | mailbox ahead |
| pm-transfer | 2.32 us .. 2.35 us | 1.55 .. 1.57 | mailbox ahead |
| pm-batch | 941 ns .. 950 ns | 0.63 .. 0.64 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 804 ns .. 811 ns | 814 ns .. 825 ns | 2.73 us .. 2.75 us | 742 ns .. 755 ns | 748 ns .. 769 ns | 1.17 us .. 1.19 us | 463 ns .. 474 ns |
| CPU per record, consumer thread | 607 ns .. 614 ns | 613 ns .. 619 ns | 2.20 us .. 2.24 us | 892 ns .. 912 ns | 803 ns .. 827 ns | 1.01 us .. 1.02 us | 246 ns .. 250 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 459 .. 460 | 0 .. 0 | 8.07 .. 8.45 | 136 .. 137 | 7.63 .. 7.63 |
| GC events per million records, producer, major | 0 .. 2.73 | 0 .. 2.76 | 9.17 .. 9.25 | 0 .. 0 | 2.69 .. 2.82 | 4.00 .. 4.02 | 3.81 .. 3.81 |
| GC events per million records, producer, incremental | 0 .. 2.73 | 0 .. 2.76 | 0 .. 0 | 0 .. 0 | 2.69 .. 2.82 | 4.00 .. 4.02 | 3.81 .. 3.81 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 49.6 B .. 51.2 B | 48.3 B .. 52.7 B | 987.0 B .. 1002.5 B | 38.4 B .. 40.2 B | 73.1 B .. 74.2 B | 320.3 B .. 324.1 B | 51.0 B .. 52.7 B |
| GC events per million records, consumer, minor | 54.7 .. 58.3 | 55.2 .. 57.8 | 546 .. 549 | 168 .. 168 | 199 .. 199 | 274 .. 275 | 0 .. 0 |
| GC events per million records, consumer, major | 2.71 .. 5.42 | 2.77 .. 5.52 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 53.4 .. 53.4 |
| GC events per million records, consumer, incremental | 2.71 .. 2.78 | 2.76 .. 2.79 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 53.4 .. 53.4 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 171.7 B .. 176.2 B | 172.7 B .. 179.0 B | 1094.9 B .. 1129.2 B | 394.2 B .. 395.2 B | 417.9 B .. 432.3 B | 581.7 B .. 588.3 B | 80.6 B .. 83.9 B |
| refusals per run | 59 .. 78 | 65 .. 77 | 1714 .. 1728 | 0 .. 0 | 11620 .. 12144 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 64 .. 64 | 64 .. 64 | 64 .. 64 | 43024 .. 44384 | 64 .. 64 | 144 .. 176 | 1600 .. 2080 |
| growth of peak memory | 20.6 MB .. 21.3 MB | 19.8 MB .. 21.1 MB | 33.5 MB .. 41.9 MB | 256.7 MB .. 267.5 MB | 32.5 MB .. 34.8 MB | 26.8 MB .. 30.1 MB | 120.0 MB .. 126.2 MB |
| longest pause of the producer, worst round | 0.8 ms .. 1.3 ms | 0.9 ms .. 1.1 ms | 2.3 ms .. 3.0 ms | 102.3 ms .. 108.6 ms | 1.1 ms .. 5.2 ms | 0.6 ms .. 1.5 ms | 175.1 ms .. 177.5 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.2 ms .. 1.2 ms

### S64-16K-8, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.01, slow control 0.64 .. 0.64

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 5.53M .. 5.57M |  |  |
| mb-transfer | 502K .. 509K | 0.090 .. 0.092 | mb-shared ahead |
| pm-clone | 2.28M .. 2.53M | 0.42 .. 0.45 | mailbox ahead |
| pm-transfer | 1.27M .. 1.31M | 0.23 .. 0.24 | mailbox ahead |
| pm-batch | 47.8M .. 48.3M | 8.63 .. 8.66 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 0.99 .. 1.02, slow control 4.17 .. 4.24

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 139 ns .. 141 ns |  |  |
| mb-transfer | 4.22 us .. 4.26 us | 29.66 .. 30.52 | mb-shared ahead |
| pm-clone | 694 ns .. 769 ns | 5.00 .. 5.45 | mailbox ahead |
| pm-transfer | 1.49 us .. 1.53 us | 10.46 .. 10.82 | mailbox ahead |
| pm-batch | 22.1 ns .. 22.5 ns | 0.16 .. 0.16 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| CPU per record, producer thread | 62.6 ns .. 63.7 ns | 62.9 ns .. 63.3 ns | 1.99 us .. 2.01 us | 233 ns .. 273 ns | 713 ns .. 734 ns | 10.5 ns .. 10.7 ns |
| CPU per record, consumer thread | 58.4 ns .. 59.4 ns | 58.6 ns .. 58.8 ns | 1.94 us .. 1.96 us | 408 ns .. 442 ns | 684 ns .. 705 ns | 9.94 ns .. 10.1 ns |
| GC events per million records, producer, minor | 3.03 .. 3.05 | 3.02 .. 3.03 | 504 .. 506 | 0 .. 0.826 | 163 .. 164 | 0.919 .. 0.930 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 17.6 B .. 18.7 B | 17.3 B .. 18.3 B | 1035.2 B .. 1049.6 B | 16.8 B .. 19.2 B | 384.1 B .. 388.7 B | 3.1 B .. 3.1 B |
| GC events per million records, consumer, minor | 3.60 .. 3.66 | 3.08 .. 6.05 | 263 .. 514 | 82.0 .. 82.2 | 135 .. 136 | 0.999 .. 1.05 |
| GC events per million records, consumer, major | 0.607 .. 0.610 | 0.605 .. 0.607 | 6.66 .. 6.75 | 0.830 .. 1.07 | 2.52 .. 2.58 | 0.0708 .. 0.0716 |
| GC events per million records, consumer, incremental | 0.607 .. 0.610 | 0.605 .. 0.607 | 6.66 .. 6.75 | 0.830 .. 1.07 | 2.52 .. 2.58 | 0.0708 .. 0.0716 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 20.7 B .. 21.1 B | 20.5 B .. 21.5 B | 1011.1 B .. 1025.4 B | 351.5 B .. 353.4 B | 481.2 B .. 482.5 B | 2.8 B .. 2.9 B |
| refusals per run | 17939 .. 18011 | 17941 .. 18016 | 2912 .. 2972 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 64 .. 64 | 64 .. 64 | 64 .. 64 | 363728 .. 542560 | 1504 .. 1664 | 18432 .. 21504 |
| growth of peak memory | 14.8 MB .. 15.2 MB | 12.5 MB .. 15.2 MB | 10.3 MB .. 14.6 MB | 103.7 MB .. 149.1 MB | 14.3 MB .. 14.5 MB | 48.8 MB .. 49.0 MB |
| longest pause of the producer, worst round | 1.1 ms .. 1.3 ms | 0.7 ms .. 1.2 ms | 0.6 ms .. 1.7 ms | 0.1 ms .. 0.3 ms | 0.3 ms .. 0.4 ms | 0.2 ms .. 0.2 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.6 ms .. 2.2 ms, mb-shared-pad 0.8 ms .. 1.3 ms

### S64-16K-8, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.64 .. 0.65

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 5.53M .. 5.54M |  |  |
| mb-transfer | 439K .. 447K | 0.079 .. 0.081 | mb-shared ahead |
| pm-clone | 1.85M .. 1.94M | 0.34 .. 0.35 | mailbox ahead |
| pm-transfer | 1.52M .. 1.53M | 0.27 .. 0.27 | mailbox ahead |
| pm-batch | 47.9M .. 48.4M | 8.71 .. 8.76 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.00 .. 1.02, slow control 4.18 .. 4.21

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 140 ns .. 142 ns |  |  |
| mb-transfer | 4.75 us .. 4.81 us | 33.44 .. 33.82 | mb-shared ahead |
| pm-clone | 813 ns .. 860 ns | 5.75 .. 5.84 | mailbox ahead |
| pm-transfer | 1.34 us .. 1.36 us | 9.53 .. 9.57 | mailbox ahead |
| pm-batch | 22.3 ns .. 22.4 ns | 0.16 .. 0.16 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| CPU per record, producer thread | 63.5 ns .. 63.7 ns | 63.6 ns .. 63.9 ns | 2.18 us .. 2.20 us | 238 ns .. 254 ns | 591 ns .. 607 ns | 10.5 ns .. 10.5 ns |
| CPU per record, consumer thread | 58.1 ns .. 58.2 ns | 58.2 ns .. 58.5 ns | 2.23 us .. 2.26 us | 532 ns .. 556 ns | 664 ns .. 666 ns | 10.1 ns .. 10.1 ns |
| GC events per million records, producer, minor | 3.04 .. 3.04 | 3.00 .. 3.04 | 533 .. 537 | 0.860 .. 0.975 | 88.2 .. 89.0 | 0.916 .. 0.922 |
| GC events per million records, producer, major | 0.608 .. 0.609 | 0.608 .. 0.609 | 7.56 .. 7.70 | 0 .. 0.791 | 2.02 .. 2.05 | 0.0705 .. 0.0709 |
| GC events per million records, producer, incremental | 0.608 .. 0.609 | 0.608 .. 0.609 | 7.56 .. 7.70 | 0 .. 0.791 | 2.02 .. 2.05 | 0.0705 .. 0.0709 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 16.3 B .. 17.3 B | 15.8 B .. 16.8 B | 1120.9 B .. 1127.7 B | 22.0 B .. 22.5 B | 348.6 B .. 349.5 B | 2.7 B .. 2.8 B |
| GC events per million records, consumer, minor | 6.09 .. 6.26 | 6.08 .. 6.09 | 495 .. 497 | 165 .. 165 | 217 .. 218 | 1.11 .. 1.13 |
| GC events per million records, consumer, major | 0.608 .. 0.609 | 0.608 .. 0.609 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 20.1 B .. 21.0 B | 20.4 B .. 21.4 B | 1021.4 B .. 1051.4 B | 352.6 B .. 353.8 B | 475.6 B .. 478.4 B | 3.0 B .. 3.1 B |
| refusals per run | 17939 .. 17987 | 17934 .. 17962 | 18660 .. 20606 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 64 .. 64 | 64 .. 64 | 64 .. 64 | 603232 .. 660768 | 54272 .. 62192 | 6896 .. 9136 |
| growth of peak memory | 11.8 MB .. 12.0 MB | 12.2 MB .. 12.4 MB | 10.8 MB .. 11.0 MB | 157.6 MB .. 172.4 MB | 34.4 MB .. 37.0 MB | 47.4 MB .. 47.5 MB |
| longest pause of the producer, worst round | 1.0 ms .. 1.1 ms | 1.4 ms .. 1.8 ms | 0.7 ms .. 1.8 ms | 0.1 ms .. 0.5 ms | 0.7 ms .. 1.2 ms | 0.5 ms .. 1.4 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.1 ms .. 1.4 ms, mb-shared-pad 1.4 ms .. 1.6 ms

### S64-16K-full, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.57 .. 0.57

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 458K .. 459K |  |  |
| mb-transfer | 182K .. 183K | 0.40 .. 0.40 | mb-shared ahead |
| pm-clone | 349K .. 361K | 0.77 .. 0.79 | mailbox ahead |
| pm-clone-window | 447K .. 449K | 0.98 .. 0.98 | no clear difference |
| pm-transfer | 419K .. 423K | 0.92 .. 0.92 | no clear difference |
| pm-batch | 676K .. 682K | 1.49 .. 1.50 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 0.99 .. 1.01, slow control 1.76 .. 1.80

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 4.65 us .. 4.68 us |  |  |
| mb-transfer | 10.5 us .. 10.5 us | 2.23 .. 2.24 | mb-shared ahead |
| pm-clone | 5.63 us .. 5.71 us | 1.21 .. 1.21 | mailbox ahead |
| pm-clone-window | 4.92 us .. 4.93 us | 1.05 .. 1.06 | no clear difference |
| pm-transfer | 4.89 us .. 4.98 us | 1.04 .. 1.05 | no clear difference |
| pm-batch | 3.67 us .. 3.72 us | 0.79 .. 0.79 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 2.25 us .. 2.26 us | 2.25 us .. 2.26 us | 5.56 us .. 5.59 us | 1.99 us .. 2.00 us | 1.79 us .. 1.80 us | 2.40 us .. 2.42 us | 1.49 us .. 1.52 us |
| CPU per record, consumer thread | 2.21 us .. 2.22 us | 2.21 us .. 2.22 us | 4.22 us .. 4.22 us | 2.84 us .. 2.92 us | 2.24 us .. 2.25 us | 2.18 us .. 2.20 us | 1.51 us .. 1.55 us |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 482 .. 484 | 0 .. 0 | 23.0 .. 23.1 | 137 .. 137 | 0 .. 0 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 47.4 B .. 60.0 B | 45.2 B .. 56.3 B | 1213.2 B .. 1278.9 B | 70.8 B .. 77.5 B | 224.1 B .. 227.0 B | 382.1 B .. 389.8 B | 61.9 B .. 71.5 B |
| GC events per million records, consumer, minor | 186 .. 191 | 186 .. 188 | 531 .. 539 | 107 .. 122 | 199 .. 205 | 259 .. 259 | 0 .. 0 |
| GC events per million records, consumer, major | 7.51 .. 7.57 | 7.51 .. 7.52 | 18.5 .. 18.6 | 107 .. 107 | 206 .. 215 | 15.3 .. 15.3 | 107 .. 122 |
| GC events per million records, consumer, incremental | 7.51 .. 7.52 | 7.51 .. 7.52 | 0 .. 18.5 | 91.6 .. 107 | 203 .. 210 | 0 .. 15.3 | 91.6 .. 122 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 551.7 B .. 567.8 B | 553.7 B .. 562.4 B | 1244.1 B .. 1274.4 B | 547.3 B .. 553.0 B | 518.3 B .. 523.9 B | 647.1 B .. 662.9 B | 187.2 B .. 201.5 B |
| refusals per run | 12 .. 13 | 12 .. 14 | 860 .. 932 | 0 .. 0 | 7952 .. 8432 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 64 .. 64 | 64 .. 64 | 64 .. 64 | 21248 .. 22208 | 64 .. 64 | 528 .. 896 | 2256 .. 3600 |
| growth of peak memory | 21.9 MB .. 22.1 MB | 22.2 MB .. 22.4 MB | 74.8 MB .. 78.1 MB | 774.3 MB .. 792.2 MB | 91.8 MB .. 92.6 MB | 68.1 MB .. 75.1 MB | 402.5 MB .. 427.2 MB |
| longest pause of the producer, worst round | 1.4 ms .. 1.6 ms | 0.5 ms .. 0.5 ms | 1.6 ms .. 1.8 ms | 171.0 ms .. 173.0 ms | 1.4 ms .. 1.9 ms | 143.6 ms .. 152.0 ms | 204.0 ms .. 207.4 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.8 ms .. 2.5 ms, mb-shared-pad 0.6 ms .. 1.5 ms

### S64-16K-full-light, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.01, slow control 0.63 .. 0.74

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 317K .. 364K |  |  |
| mb-transfer | 171K .. 172K | 0.47 .. 0.54 | mb-shared ahead |
| pm-clone | 597K .. 615K | 1.65 .. 1.92 | postMessage ahead |
| pm-clone-window | 492K .. 498K | 1.33 .. 1.57 | postMessage ahead |
| pm-transfer | 379K .. 387K | 1.04 .. 1.23 | no clear difference |
| pm-batch | 702K .. 711K | 1.91 .. 2.20 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 0.99 .. 1.02, slow control 1.51 .. 1.75

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 4.88 us .. 5.73 us |  |  |
| mb-transfer | 10.5 us .. 10.5 us | 1.84 .. 2.13 | mb-shared ahead |
| pm-clone | 4.32 us .. 4.39 us | 0.77 .. 0.89 | postMessage ahead |
| pm-clone-window | 4.50 us .. 4.52 us | 0.79 .. 0.93 | no clear difference |
| pm-transfer | 4.69 us .. 4.81 us | 0.81 .. 0.99 | no clear difference |
| pm-batch | 3.07 us .. 3.10 us | 0.54 .. 0.64 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 2.82 us .. 3.46 us | 2.84 us .. 3.39 us | 5.88 us .. 5.92 us | 1.71 us .. 1.72 us | 1.87 us .. 1.90 us | 2.62 us .. 2.67 us | 1.47 us .. 1.49 us |
| CPU per record, consumer thread | 1.81 us .. 2.02 us | 1.80 us .. 1.94 us | 3.82 us .. 3.84 us | 1.57 us .. 1.60 us | 1.65 us .. 1.65 us | 1.70 us .. 1.73 us | 662 ns .. 664 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 476 .. 487 | 0 .. 0 | 13.6 .. 13.7 | 137 .. 137 | 0 .. 0 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 70.3 B .. 87.2 B | 66.9 B .. 82.7 B | 1248.3 B .. 1292.7 B | 57.0 B .. 57.7 B | 179.7 B .. 188.5 B | 379.4 B .. 385.8 B | 71.6 B .. 73.9 B |
| GC events per million records, consumer, minor | 130 .. 138 | 131 .. 135 | 532 .. 533 | 183 .. 183 | 223 .. 228 | 259 .. 259 | 0 .. 0 |
| GC events per million records, consumer, major | 11.1 .. 11.5 | 9.44 .. 11.5 | 19.6 .. 19.7 | 198 .. 198 | 232 .. 235 | 15.3 .. 30.5 | 198 .. 214 |
| GC events per million records, consumer, incremental | 9.42 .. 11.5 | 9.44 .. 11.3 | 0 .. 0 | 168 .. 183 | 223 .. 228 | 15.3 .. 15.3 | 198 .. 214 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 457.7 B .. 497.5 B | 450.3 B .. 483.5 B | 1210.3 B .. 1237.2 B | 538.4 B .. 542.3 B | 500.2 B .. 507.9 B | 643.1 B .. 646.3 B | 193.2 B .. 205.4 B |
| refusals per run | 12 .. 15 | 10 .. 14 | 890 .. 896 | 0 .. 0 | 4374 .. 4656 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 64 .. 64 | 64 .. 64 | 64 .. 64 | 2064 .. 2320 | 64 .. 64 | 528 .. 592 | 416 .. 496 |
| growth of peak memory | 16.5 MB .. 16.9 MB | 16.4 MB .. 17.1 MB | 74.1 MB .. 74.2 MB | 143.5 MB .. 148.5 MB | 80.7 MB .. 81.2 MB | 75.2 MB .. 76.7 MB | 108.0 MB .. 118.0 MB |
| longest pause of the producer, worst round | 1.1 ms .. 1.5 ms | 0.8 ms .. 1.5 ms | 1.9 ms .. 2.2 ms | 187.4 ms .. 188.6 ms | 1.9 ms .. 2.1 ms | 128.7 ms .. 131.1 ms | 203.0 ms .. 204.7 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.0 ms .. 2.1 ms

### S64-16K-full, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.52 .. 0.56

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 458K .. 459K |  |  |
| mb-transfer | 187K .. 189K | 0.41 .. 0.41 | mb-shared ahead |
| pm-clone | 340K .. 346K | 0.74 .. 0.75 | mailbox ahead |
| pm-clone-window | 425K .. 427K | 0.92 .. 0.93 | no clear difference |
| pm-transfer | 421K .. 423K | 0.92 .. 0.92 | no clear difference |
| pm-batch | 596K .. 660K | 1.31 .. 1.41 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.00 .. 1.00, slow control 1.75 .. 1.83

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 4.79 us .. 4.80 us |  |  |
| mb-transfer | 10.4 us .. 10.5 us | 2.16 .. 2.19 | mb-shared ahead |
| pm-clone | 5.59 us .. 5.65 us | 1.16 .. 1.18 | mailbox ahead |
| pm-clone-window | 4.97 us .. 4.99 us | 1.03 .. 1.04 | no clear difference |
| pm-transfer | 5.07 us .. 5.08 us | 1.06 .. 1.06 | no clear difference |
| pm-batch | 3.77 us .. 3.89 us | 0.79 .. 0.81 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 2.30 us .. 2.30 us | 2.28 us .. 2.30 us | 5.39 us .. 5.46 us | 1.98 us .. 2.00 us | 1.81 us .. 1.81 us | 2.41 us .. 2.42 us | 1.57 us .. 1.60 us |
| CPU per record, consumer thread | 2.23 us .. 2.24 us | 2.23 us .. 2.24 us | 4.31 us .. 4.34 us | 2.90 us .. 2.97 us | 2.38 us .. 2.39 us | 2.25 us .. 2.25 us | 1.57 us .. 1.69 us |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 451 .. 457 | 0 .. 0 | 16.1 .. 16.4 | 137 .. 137 | 15.3 .. 15.3 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 17.9 .. 18.2 | 0 .. 0 | 8.07 .. 8.14 | 15.3 .. 15.3 | 15.3 .. 15.3 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 8.07 .. 8.14 | 15.3 .. 15.3 | 15.3 .. 15.3 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 93.1 B .. 101.8 B | 93.0 B .. 95.0 B | 1183.6 B .. 1191.2 B | 103.9 B .. 112.2 B | 190.8 B .. 207.1 B | 396.5 B .. 401.8 B | 127.7 B .. 131.4 B |
| GC events per million records, consumer, minor | 190 .. 192 | 184 .. 191 | 559 .. 564 | 122 .. 137 | 195 .. 201 | 275 .. 275 | 0 .. 0 |
| GC events per million records, consumer, major | 15.3 .. 15.4 | 15.2 .. 15.4 | 0 .. 0 | 76.3 .. 91.6 | 199 .. 208 | 15.3 .. 15.3 | 107 .. 107 |
| GC events per million records, consumer, incremental | 7.66 .. 7.69 | 7.62 .. 7.68 | 0 .. 0 | 76.3 .. 91.6 | 195 .. 202 | 15.3 .. 15.3 | 107 .. 107 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 559.7 B .. 566.7 B | 544.5 B .. 563.3 B | 1339.0 B .. 1361.0 B | 552.0 B .. 561.2 B | 519.8 B .. 525.2 B | 680.5 B .. 687.6 B | 157.3 B .. 180.5 B |
| refusals per run | 79 .. 91 | 77 .. 84 | 869 .. 873 | 0 .. 0 | 9071 .. 9213 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 64 .. 64 | 64 .. 64 | 48 .. 48 | 21584 .. 21808 | 64 .. 64 | 416 .. 416 | 2256 .. 4848 |
| growth of peak memory | 18.1 MB .. 18.3 MB | 18.1 MB .. 18.2 MB | 73.4 MB .. 74.5 MB | 686.4 MB .. 742.7 MB | 93.7 MB .. 93.8 MB | 75.2 MB .. 76.5 MB | 445.2 MB .. 565.2 MB |
| longest pause of the producer, worst round | 1.1 ms .. 1.5 ms | 1.4 ms .. 1.6 ms | 1.9 ms .. 2.7 ms | 171.1 ms .. 173.2 ms | 1.3 ms .. 2.0 ms | 143.8 ms .. 151.5 ms | 204.7 ms .. 206.1 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.2 ms .. 1.4 ms, mb-shared-pad 1.2 ms .. 1.4 ms

### S64-16K-full-light, worker -> main

**records/s** (primary) -- A/A copy 0.99 .. 1.00, slow control 0.60 .. 0.61

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 369K .. 371K |  |  |
| mb-transfer | 177K .. 178K | 0.48 .. 0.48 | mb-shared ahead |
| pm-clone | 581K .. 584K | 1.53 .. 1.58 | postMessage ahead |
| pm-clone-window | 501K .. 502K | 1.35 .. 1.37 | postMessage ahead |
| pm-transfer | 384K .. 387K | 1.03 .. 1.04 | no clear difference |
| pm-batch | 698K .. 710K | 1.89 .. 1.92 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.00 .. 1.00, slow control 1.81 .. 1.85

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 4.82 us .. 4.88 us |  |  |
| mb-transfer | 10.3 us .. 10.4 us | 2.11 .. 2.13 | mb-shared ahead |
| pm-clone | 4.33 us .. 4.40 us | 0.88 .. 0.90 | postMessage ahead |
| pm-clone-window | 4.37 us .. 4.43 us | 0.90 .. 0.91 | no clear difference |
| pm-transfer | 4.91 us .. 4.94 us | 1.02 .. 1.03 | no clear difference |
| pm-batch | 3.00 us .. 3.05 us | 0.62 .. 0.63 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 2.82 us .. 2.83 us | 2.83 us .. 2.85 us | 5.71 us .. 5.74 us | 1.71 us .. 1.73 us | 1.84 us .. 1.86 us | 2.64 us .. 2.66 us | 1.49 us .. 1.51 us |
| CPU per record, consumer thread | 1.74 us .. 1.76 us | 1.74 us .. 1.77 us | 3.82 us .. 3.86 us | 1.71 us .. 1.75 us | 1.69 us .. 1.70 us | 1.85 us .. 1.86 us | 649 ns .. 653 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 456 .. 459 | 0 .. 0 | 6.79 .. 13.3 | 137 .. 137 | 15.3 .. 15.3 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 19.0 .. 19.1 | 0 .. 0 | 6.68 .. 6.72 | 15.3 .. 15.3 | 15.3 .. 15.3 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 6.68 .. 6.72 | 15.3 .. 15.3 | 15.3 .. 15.3 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 104.8 B .. 107.9 B | 101.2 B .. 104.1 B | 1214.2 B .. 1224.8 B | 84.1 B .. 94.5 B | 151.9 B .. 163.7 B | 394.2 B .. 398.6 B | 137.6 B .. 137.9 B |
| GC events per million records, consumer, minor | 131 .. 131 | 131 .. 132 | 568 .. 570 | 168 .. 183 | 221 .. 222 | 259 .. 275 | 0 .. 0 |
| GC events per million records, consumer, major | 9.38 .. 9.54 | 9.43 .. 9.48 | 0 .. 0 | 153 .. 168 | 230 .. 231 | 15.3 .. 15.3 | 214 .. 214 |
| GC events per million records, consumer, incremental | 9.27 .. 9.38 | 9.42 .. 9.48 | 0 .. 0 | 153 .. 168 | 217 .. 228 | 15.3 .. 15.3 | 198 .. 214 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 435.4 B .. 445.3 B | 425.5 B .. 435.9 B | 1294.1 B .. 1305.2 B | 539.0 B .. 540.7 B | 503.2 B .. 512.0 B | 654.4 B .. 669.3 B | 167.9 B .. 177.9 B |
| refusals per run | 19 .. 43 | 18 .. 20 | 818 .. 823 | 0 .. 0 | 4817 .. 4998 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 64 .. 64 | 64 .. 64 | 48 .. 48 | 2352 .. 3024 | 64 .. 64 | 224 .. 304 | 416 .. 864 |
| growth of peak memory | 16.6 MB .. 16.9 MB | 16.8 MB .. 17.0 MB | 73.7 MB .. 73.9 MB | 158.0 MB .. 185.2 MB | 80.8 MB .. 81.2 MB | 72.6 MB .. 73.7 MB | 102.2 MB .. 104.0 MB |
| longest pause of the producer, worst round | 1.1 ms .. 1.2 ms | 1.2 ms .. 1.6 ms | 2.0 ms .. 2.2 ms | 189.1 ms .. 191.6 ms | 1.6 ms .. 1.9 ms | 127.3 ms .. 130.8 ms | 203.5 ms .. 205.1 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.9 ms .. 1.2 ms

### S1024-4K-8, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.01, slow control 0.62 .. 0.63

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 26.3M .. 26.4M |  |  |
| mb-transfer | 528K .. 535K | 0.020 .. 0.020 | mb-shared ahead |
| pm-clone | 2.24M .. 2.48M | 0.085 .. 0.090 | mailbox ahead |
| pm-transfer | 1.20M .. 1.49M | 0.046 .. 0.055 | mailbox ahead |
| pm-batch | 47.5M .. 48.1M | 1.79 .. 1.83 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 0.98 .. 1.01, slow control 1.89 .. 1.90

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 61.7 ns .. 63.9 ns |  |  |
| mb-transfer | 4.03 us .. 4.06 us | 63.63 .. 65.36 | mb-shared ahead |
| pm-clone | 706 ns .. 782 ns | 11.75 .. 12.25 | mailbox ahead |
| pm-transfer | 1.38 us .. 1.55 us | 22.29 .. 24.38 | mailbox ahead |
| pm-batch | 22.2 ns .. 22.6 ns | 0.35 .. 0.36 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| CPU per record, producer thread | 27.7 ns .. 27.8 ns | 27.7 ns .. 28.0 ns | 1.90 us .. 1.91 us | 236 ns .. 278 ns | 655 ns .. 748 ns | 10.5 ns .. 10.7 ns |
| CPU per record, consumer thread | 29.9 ns .. 32.1 ns | 30.9 ns .. 31.3 ns | 1.85 us .. 1.88 us | 417 ns .. 447 ns | 640 ns .. 715 ns | 9.95 ns .. 10.1 ns |
| GC events per million records, producer, minor | 0.378 .. 0.385 | 0.381 .. 0.387 | 428 .. 430 | 0 .. 0.831 | 162 .. 164 | 0.922 .. 0.932 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 3.0 B .. 3.4 B | 3.0 B .. 3.3 B | 970.5 B .. 996.7 B | 18.8 B .. 21.5 B | 388.8 B .. 397.3 B | 3.1 B .. 3.1 B |
| GC events per million records, consumer, minor | 4.55 .. 7.40 | 4.23 .. 7.59 | 248 .. 249 | 81.8 .. 82.1 | 135 .. 151 | 1.03 .. 1.06 |
| GC events per million records, consumer, major | 0.128 .. 0.129 | 0.128 .. 0.129 | 6.29 .. 6.35 | 0.846 .. 1.10 | 2.24 .. 2.73 | 0.0710 .. 0.0719 |
| GC events per million records, consumer, incremental | 0.128 .. 0.129 | 0.128 .. 0.129 | 6.29 .. 6.35 | 0.846 .. 1.10 | 2.24 .. 2.73 | 0.0710 .. 0.0719 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 15.1 B .. 17.4 B | 15.7 B .. 17.0 B | 978.8 B .. 985.4 B | 351.8 B .. 353.0 B | 480.1 B .. 491.9 B | 2.7 B .. 2.9 B |
| refusals per run | 94 .. 106 | 94 .. 101 | 220 .. 234 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 1024 .. 1024 | 1024 .. 1024 | 1024 .. 1024 | 345136 .. 524208 | 1616 .. 1952 | 18672 .. 22016 |
| growth of peak memory | 16.2 MB .. 17.9 MB | 16.1 MB .. 18.3 MB | 15.3 MB .. 15.5 MB | 99.9 MB .. 143.0 MB | 14.0 MB .. 14.6 MB | 48.8 MB .. 49.0 MB |
| longest pause of the producer, worst round | 0.6 ms .. 1.1 ms | 0.5 ms .. 0.6 ms | 1.7 ms .. 2.0 ms | 0.1 ms .. 0.3 ms | 0.3 ms .. 0.4 ms | 0.2 ms .. 0.2 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.5 ms .. 0.6 ms, mb-shared-pad 0.5 ms .. 1.2 ms

### S1024-4K-8, worker -> main

**records/s** (primary) -- A/A copy 0.99 .. 1.00, slow control 0.62 .. 0.62

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 25.9M .. 26.2M |  |  |
| mb-transfer | 435K .. 449K | 0.017 .. 0.017 | mb-shared ahead |
| pm-clone | 1.84M .. 1.87M | 0.071 .. 0.072 | mailbox ahead |
| pm-transfer | 1.51M .. 1.54M | 0.058 .. 0.059 | mailbox ahead |
| pm-batch | 47.9M .. 48.2M | 1.83 .. 1.85 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.01 .. 1.02, slow control 1.94 .. 1.98

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 63.1 ns .. 63.8 ns |  |  |
| mb-transfer | 4.71 us .. 4.83 us | 74.85 .. 75.01 | mb-shared ahead |
| pm-clone | 845 ns .. 856 ns | 13.00 .. 13.64 | mailbox ahead |
| pm-transfer | 1.34 us .. 1.35 us | 21.04 .. 21.30 | mailbox ahead |
| pm-batch | 22.4 ns .. 22.6 ns | 0.35 .. 0.36 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| CPU per record, producer thread | 28.2 ns .. 28.4 ns | 28.3 ns .. 28.5 ns | 2.15 us .. 2.20 us | 255 ns .. 256 ns | 593 ns .. 603 ns | 10.5 ns .. 10.5 ns |
| CPU per record, consumer thread | 30.5 ns .. 31.4 ns | 31.1 ns .. 31.5 ns | 2.22 us .. 2.28 us | 551 ns .. 558 ns | 660 ns .. 670 ns | 10.1 ns .. 10.2 ns |
| GC events per million records, producer, minor | 0.261 .. 0.261 | 0.260 .. 0.262 | 261 .. 265 | 0.978 .. 0.984 | 88.6 .. 88.8 | 0.919 .. 0.922 |
| GC events per million records, producer, major | 0.130 .. 0.131 | 0.130 .. 0.131 | 7.42 .. 7.65 | 0 .. 0.809 | 2.01 .. 2.03 | 0.0707 .. 0.0710 |
| GC events per million records, producer, incremental | 0.130 .. 0.131 | 0.130 .. 0.131 | 7.42 .. 7.65 | 0 .. 0.809 | 2.01 .. 2.03 | 0.0707 .. 0.0710 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 2.6 B .. 2.8 B | 2.8 B .. 2.9 B | 1061.9 B .. 1068.8 B | 21.1 B .. 24.6 B | 348.6 B .. 350.9 B | 2.7 B .. 2.8 B |
| GC events per million records, consumer, minor | 7.72 .. 8.45 | 8.19 .. 8.44 | 487 .. 490 | 164 .. 165 | 217 .. 218 | 1.13 .. 1.13 |
| GC events per million records, consumer, major | 0.130 .. 0.131 | 0.130 .. 0.131 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 16.8 B .. 18.0 B | 17.3 B .. 17.8 B | 1082.9 B .. 1095.7 B | 354.0 B .. 354.4 B | 473.9 B .. 478.6 B | 3.0 B .. 3.1 B |
| refusals per run | 122 .. 145 | 131 .. 141 | 21489 .. 22541 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 1024 .. 1024 | 1024 .. 1024 | 1024 .. 1024 | 598896 .. 600736 | 55632 .. 61136 | 8192 .. 14832 |
| growth of peak memory | 15.3 MB .. 16.5 MB | 14.9 MB .. 16.0 MB | 14.5 MB .. 14.7 MB | 156.7 MB .. 157.6 MB | 34.4 MB .. 37.0 MB | 47.4 MB .. 47.5 MB |
| longest pause of the producer, worst round | 1.1 ms .. 1.5 ms | 1.1 ms .. 1.7 ms | 1.8 ms .. 2.3 ms | 0.1 ms .. 0.2 ms | 0.7 ms .. 1.0 ms | 0.5 ms .. 1.0 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.0 ms .. 1.2 ms, mb-shared-pad 1.2 ms .. 1.7 ms

### S1024-4K-full, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.51 .. 0.52

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.67M .. 1.67M |  |  |
| mb-transfer | 371K .. 373K | 0.22 .. 0.22 | mb-shared ahead |
| pm-clone | 937K .. 952K | 0.56 .. 0.57 | mailbox ahead |
| pm-clone-window | 1.02M .. 1.05M | 0.61 .. 0.62 | mailbox ahead |
| pm-transfer | 812K .. 835K | 0.49 .. 0.50 | mailbox ahead |
| pm-batch | 2.25M .. 2.28M | 1.35 .. 1.37 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.00 .. 1.01, slow control 1.98 .. 1.99

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.24 us .. 1.24 us |  |  |
| mb-transfer | 5.37 us .. 5.41 us | 4.29 .. 4.34 | mb-shared ahead |
| pm-clone | 1.96 us .. 1.98 us | 1.57 .. 1.59 | mailbox ahead |
| pm-clone-window | 1.88 us .. 1.90 us | 1.50 .. 1.52 | mailbox ahead |
| pm-transfer | 2.37 us .. 2.40 us | 1.92 .. 1.93 | mailbox ahead |
| pm-batch | 1.09 us .. 1.10 us | 0.87 .. 0.88 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 598 ns .. 600 ns | 599 ns .. 600 ns | 2.74 us .. 2.74 us | 751 ns .. 771 ns | 757 ns .. 772 ns | 1.16 us .. 1.19 us | 447 ns .. 449 ns |
| CPU per record, consumer thread | 591 ns .. 592 ns | 592 ns .. 593 ns | 2.22 us .. 2.25 us | 1.06 us .. 1.07 us | 974 ns .. 992 ns | 1.08 us .. 1.10 us | 440 ns .. 444 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 409 .. 411 | 0 .. 0 | 13.2 .. 13.6 | 138 .. 141 | 7.63 .. 7.63 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 24.3 B .. 31.9 B | 24.8 B .. 28.7 B | 923.5 B .. 958.0 B | 33.1 B .. 34.0 B | 100.0 B .. 101.0 B | 334.0 B .. 347.8 B | 40.4 B .. 41.9 B |
| GC events per million records, consumer, minor | 50.4 .. 50.5 | 50.0 .. 50.5 | 246 .. 442 | 160 .. 164 | 151 .. 196 | 269 .. 270 | 0 .. 0 |
| GC events per million records, consumer, major | 2.02 .. 2.02 | 2.02 .. 2.02 | 9.09 .. 9.11 | 3.81 .. 3.81 | 3.37 .. 6.41 | 4.02 .. 4.09 | 42.0 .. 42.0 |
| GC events per million records, consumer, incremental | 2.02 .. 2.02 | 2.02 .. 2.02 | 9.02 .. 9.09 | 0 .. 3.81 | 3.28 .. 3.35 | 0 .. 0 | 42.0 .. 42.0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 145.3 B .. 147.5 B | 144.9 B .. 147.7 B | 1036.7 B .. 1050.7 B | 378.3 B .. 385.9 B | 398.4 B .. 400.2 B | 523.5 B .. 524.5 B | 68.9 B .. 71.0 B |
| refusals per run | 0 .. 0 | 0 .. 0 | 107 .. 110 | 0 .. 0 | 10490 .. 10594 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 592 .. 608 | 560 .. 640 | 336 .. 448 | 77632 .. 81392 | 64 .. 64 | 2048 .. 2576 | 3168 .. 3520 |
| growth of peak memory | 25.3 MB .. 25.5 MB | 25.2 MB .. 25.4 MB | 48.5 MB .. 52.8 MB | 451.0 MB .. 482.2 MB | 49.1 MB .. 57.4 MB | 33.7 MB .. 40.8 MB | 197.2 MB .. 218.3 MB |
| longest pause of the producer, worst round | 0.3 ms .. 0.6 ms | 0.3 ms .. 0.8 ms | 1.4 ms .. 2.1 ms | 101.0 ms .. 104.3 ms | 1.6 ms .. 2.0 ms | 0.7 ms .. 1.4 ms | 182.1 ms .. 184.8 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.4 ms .. 0.9 ms, mb-shared-pad 0.3 ms .. 0.8 ms

### S1024-4K-full-light, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.00, slow control 0.65 .. 0.66

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.30M .. 1.31M |  |  |
| mb-transfer | 367K .. 372K | 0.28 .. 0.28 | mb-shared ahead |
| pm-clone | 1.22M .. 1.29M | 0.95 .. 1.00 | no clear difference |
| pm-clone-window | 1.20M .. 1.23M | 0.90 .. 0.94 | no clear difference |
| pm-transfer | 804K .. 814K | 0.62 .. 0.63 | mailbox ahead |
| pm-batch | 2.15M .. 2.19M | 1.61 .. 1.69 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.00 .. 1.02, slow control 1.75 .. 1.78

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.41 us .. 1.42 us |  |  |
| mb-transfer | 5.12 us .. 5.13 us | 3.61 .. 3.66 | mb-shared ahead |
| pm-clone | 1.64 us .. 1.70 us | 1.16 .. 1.20 | mailbox ahead |
| pm-clone-window | 1.71 us .. 1.73 us | 1.20 .. 1.23 | mailbox ahead |
| pm-transfer | 2.30 us .. 2.34 us | 1.63 .. 1.66 | mailbox ahead |
| pm-batch | 952 ns .. 961 ns | 0.66 .. 0.69 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 766 ns .. 770 ns | 760 ns .. 782 ns | 2.74 us .. 2.76 us | 739 ns .. 771 ns | 787 ns .. 802 ns | 1.21 us .. 1.23 us | 463 ns .. 473 ns |
| CPU per record, consumer thread | 580 ns .. 584 ns | 579 ns .. 592 ns | 2.00 us .. 2.01 us | 785 ns .. 814 ns | 794 ns .. 806 ns | 971 ns .. 975 ns | 241 ns .. 242 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 405 .. 407 | 0 .. 0 | 10.9 .. 11.2 | 139 .. 140 | 7.63 .. 7.63 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 26.0 B .. 29.1 B | 23.6 B .. 30.3 B | 956.1 B .. 966.9 B | 27.5 B .. 27.5 B | 82.5 B .. 83.3 B | 334.0 B .. 338.8 B | 42.5 B .. 42.8 B |
| GC events per million records, consumer, minor | 53.9 .. 54.8 | 52.6 .. 53.4 | 509 .. 522 | 168 .. 168 | 201 .. 204 | 269 .. 271 | 0 .. 0 |
| GC events per million records, consumer, major | 2.58 .. 2.60 | 2.59 .. 2.63 | 9.10 .. 9.14 | 3.81 .. 3.81 | 2.86 .. 2.99 | 4.10 .. 4.17 | 53.4 .. 53.4 |
| GC events per million records, consumer, incremental | 2.58 .. 2.59 | 2.56 .. 2.63 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 4.07 | 53.4 .. 53.4 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 163.0 B .. 166.6 B | 163.4 B .. 166.6 B | 1044.3 B .. 1048.8 B | 382.8 B .. 386.0 B | 398.8 B .. 402.7 B | 522.3 B .. 525.6 B | 69.8 B .. 73.3 B |
| refusals per run | 0 .. 0 | 0 .. 0 | 44 .. 48 | 0 .. 0 | 8915 .. 9316 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 512 .. 960 | 528 .. 672 | 592 .. 688 | 10304 .. 13488 | 64 .. 64 | 544 .. 1424 | 1680 .. 2352 |
| growth of peak memory | 25.3 MB .. 26.4 MB | 25.4 MB .. 26.1 MB | 40.9 MB .. 41.4 MB | 90.0 MB .. 125.2 MB | 41.6 MB .. 47.2 MB | 28.5 MB .. 37.0 MB | 120.5 MB .. 124.9 MB |
| longest pause of the producer, worst round | 0.3 ms .. 0.8 ms | 0.4 ms .. 1.1 ms | 1.3 ms .. 1.6 ms | 104.4 ms .. 109.4 ms | 1.5 ms .. 2.6 ms | 1.1 ms .. 1.7 ms | 175.3 ms .. 177.3 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.4 ms .. 0.6 ms

### S1024-4K-full, worker -> main

**records/s** (primary) -- A/A copy 0.99 .. 0.99, slow control 0.52 .. 0.53

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.62M .. 1.64M |  |  |
| mb-transfer | 388K .. 393K | 0.24 .. 0.24 | mb-shared ahead |
| pm-clone | 833K .. 867K | 0.52 .. 0.53 | mailbox ahead |
| pm-clone-window | 927K .. 936K | 0.56 .. 0.57 | mailbox ahead |
| pm-transfer | 863K .. 922K | 0.54 .. 0.57 | mailbox ahead |
| pm-batch | 2.24M .. 2.27M | 1.37 .. 1.39 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.00 .. 1.02, slow control 1.84 .. 1.88

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.34 us .. 1.35 us |  |  |
| mb-transfer | 5.34 us .. 5.38 us | 3.96 .. 4.01 | mb-shared ahead |
| pm-clone | 2.04 us .. 2.07 us | 1.54 .. 1.56 | mailbox ahead |
| pm-clone-window | 1.96 us .. 1.98 us | 1.46 .. 1.49 | mailbox ahead |
| pm-transfer | 2.30 us .. 2.39 us | 1.71 .. 1.76 | mailbox ahead |
| pm-batch | 1.09 us .. 1.10 us | 0.81 .. 0.82 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 638 ns .. 644 ns | 641 ns .. 652 ns | 2.62 us .. 2.63 us | 755 ns .. 763 ns | 745 ns .. 763 ns | 1.09 us .. 1.14 us | 447 ns .. 454 ns |
| CPU per record, consumer thread | 621 ns .. 626 ns | 622 ns .. 630 ns | 2.34 us .. 2.37 us | 1.16 us .. 1.19 us | 1.09 us .. 1.10 us | 1.07 us .. 1.12 us | 445 ns .. 447 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 393 .. 395 | 0 .. 0 | 7.36 .. 11.0 | 114 .. 137 | 7.63 .. 7.63 |
| GC events per million records, producer, major | 0 .. 2.17 | 0 .. 2.18 | 8.69 .. 8.70 | 0 .. 0 | 3.65 .. 3.68 | 3.81 .. 3.89 | 3.81 .. 3.81 |
| GC events per million records, producer, incremental | 0 .. 2.17 | 0 .. 2.18 | 0 .. 0 | 0 .. 0 | 3.65 .. 3.68 | 3.81 .. 3.89 | 3.81 .. 3.81 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 37.8 B .. 41.0 B | 38.3 B .. 38.5 B | 912.3 B .. 917.1 B | 43.0 B .. 45.1 B | 89.8 B .. 94.1 B | 315.2 B .. 320.5 B | 51.3 B .. 52.4 B |
| GC events per million records, consumer, minor | 52.3 .. 53.4 | 52.4 .. 52.4 | 500 .. 500 | 168 .. 168 | 200 .. 201 | 271 .. 271 | 0 .. 0 |
| GC events per million records, consumer, major | 4.29 .. 4.34 | 4.32 .. 4.39 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 42.0 .. 42.0 |
| GC events per million records, consumer, incremental | 2.14 .. 2.17 | 2.16 .. 2.20 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 42.0 .. 42.0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 152.7 B .. 155.8 B | 153.8 B .. 154.6 B | 1059.0 B .. 1119.9 B | 388.9 B .. 394.4 B | 438.9 B .. 447.2 B | 562.1 B .. 580.7 B | 76.5 B .. 80.6 B |
| refusals per run | 24 .. 30 | 17 .. 24 | 114 .. 114 | 0 .. 0 | 10223 .. 10486 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 1024 .. 1024 | 1024 .. 1024 | 304 .. 352 | 96240 .. 96720 | 64 .. 64 | 672 .. 688 | 2656 .. 3056 |
| growth of peak memory | 22.1 MB .. 22.4 MB | 22.1 MB .. 22.2 MB | 37.1 MB .. 47.1 MB | 538.9 MB .. 554.2 MB | 32.1 MB .. 32.4 MB | 29.3 MB .. 41.3 MB | 208.8 MB .. 212.9 MB |
| longest pause of the producer, worst round | 0.8 ms .. 1.5 ms | 0.7 ms .. 1.5 ms | 3.6 ms .. 3.7 ms | 98.0 ms .. 104.3 ms | 1.2 ms .. 1.2 ms | 8.1 ms .. 26.0 ms | 181.6 ms .. 184.0 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.5 ms .. 1.6 ms, mb-shared-pad 0.8 ms .. 1.3 ms

### S1024-4K-full-light, worker -> main

**records/s** (primary) -- A/A copy 0.99 .. 1.03, slow control 0.67 .. 0.69

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.25M .. 1.27M |  |  |
| mb-transfer | 393K .. 395K | 0.31 .. 0.31 | mb-shared ahead |
| pm-clone | 1.07M .. 1.11M | 0.85 .. 0.88 | mailbox ahead |
| pm-clone-window | 1.20M .. 1.26M | 0.96 .. 0.97 | no clear difference |
| pm-transfer | 835K .. 842K | 0.65 .. 0.67 | mailbox ahead |
| pm-batch | 2.16M .. 2.20M | 1.70 .. 1.76 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 0.99 .. 1.02, slow control 1.66 .. 1.68

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.52 us .. 1.53 us |  |  |
| mb-transfer | 5.03 us .. 5.06 us | 3.28 .. 3.34 | mb-shared ahead |
| pm-clone | 1.76 us .. 1.80 us | 1.16 .. 1.19 | mailbox ahead |
| pm-clone-window | 1.68 us .. 1.72 us | 1.12 .. 1.13 | mailbox ahead |
| pm-transfer | 2.32 us .. 2.36 us | 1.52 .. 1.59 | mailbox ahead |
| pm-batch | 939 ns .. 950 ns | 0.61 .. 0.63 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 818 ns .. 826 ns | 815 ns .. 817 ns | 2.60 us .. 2.62 us | 744 ns .. 772 ns | 744 ns .. 773 ns | 1.17 us .. 1.19 us | 465 ns .. 473 ns |
| CPU per record, consumer thread | 616 ns .. 621 ns | 615 ns .. 621 ns | 2.05 us .. 2.06 us | 899 ns .. 923 ns | 810 ns .. 828 ns | 1.01 us .. 1.03 us | 245 ns .. 247 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 390 .. 395 | 0 .. 0 | 8.17 .. 8.49 | 121 .. 136 | 7.63 .. 7.63 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 8.63 .. 8.69 | 0 .. 0 | 2.72 .. 2.83 | 4.00 .. 4.02 | 3.81 .. 3.81 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 2.72 .. 2.83 | 4.00 .. 4.02 | 3.81 .. 3.81 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 40.2 B .. 45.6 B | 43.0 B .. 45.6 B | 917.6 B .. 936.8 B | 38.5 B .. 39.5 B | 70.9 B .. 75.2 B | 319.3 B .. 323.9 B | 50.7 B .. 52.0 B |
| GC events per million records, consumer, minor | 55.3 .. 56.3 | 56.5 .. 58.6 | 496 .. 499 | 168 .. 168 | 198 .. 199 | 274 .. 275 | 0 .. 0 |
| GC events per million records, consumer, major | 5.11 .. 5.56 | 5.44 .. 5.49 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 53.4 .. 53.4 |
| GC events per million records, consumer, incremental | 2.76 .. 2.78 | 2.74 .. 2.75 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 53.4 .. 53.4 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 170.7 B .. 176.9 B | 175.3 B .. 179.2 B | 1127.4 B .. 1165.2 B | 391.7 B .. 397.1 B | 430.5 B .. 436.8 B | 586.6 B .. 591.0 B | 81.4 B .. 83.6 B |
| refusals per run | 10 .. 29 | 20 .. 26 | 101 .. 109 | 0 .. 0 | 11504 .. 12048 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 1024 .. 1024 | 1024 .. 1024 | 224 .. 240 | 41664 .. 42272 | 64 .. 64 | 160 .. 192 | 1600 .. 1888 |
| growth of peak memory | 21.5 MB .. 21.8 MB | 21.1 MB .. 21.4 MB | 38.2 MB .. 47.0 MB | 255.3 MB .. 264.2 MB | 32.8 MB .. 35.1 MB | 26.9 MB .. 28.8 MB | 121.8 MB .. 122.0 MB |
| longest pause of the producer, worst round | 0.9 ms .. 1.4 ms | 0.8 ms .. 1.4 ms | 2.9 ms .. 3.0 ms | 99.3 ms .. 101.5 ms | 0.9 ms .. 1.4 ms | 0.7 ms .. 1.2 ms | 175.4 ms .. 176.7 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.4 ms .. 0.4 ms

### S1024-16K-8, main -> worker

**records/s** (primary) -- A/A copy 0.98 .. 1.02, slow control 0.64 .. 0.66

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 22.0M .. 22.5M |  |  |
| mb-transfer | 523K .. 530K | 0.024 .. 0.024 | mb-shared ahead |
| pm-clone | 2.24M .. 2.45M | 0.099 .. 0.11 | mailbox ahead |
| pm-transfer | 1.23M .. 1.35M | 0.055 .. 0.060 | mailbox ahead |
| pm-batch | 47.4M .. 48.0M | 2.11 .. 2.16 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 0.98 .. 1.02, slow control 1.80 .. 1.85

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 73.1 ns .. 74.8 ns |  |  |
| mb-transfer | 4.03 us .. 4.10 us | 53.78 .. 55.52 | mb-shared ahead |
| pm-clone | 713 ns .. 783 ns | 9.62 .. 10.77 | mailbox ahead |
| pm-transfer | 1.45 us .. 1.50 us | 19.24 .. 20.51 | mailbox ahead |
| pm-batch | 22.3 ns .. 22.6 ns | 0.30 .. 0.31 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| CPU per record, producer thread | 34.4 ns .. 35.4 ns | 34.3 ns .. 35.0 ns | 1.90 us .. 1.93 us | 239 ns .. 278 ns | 690 ns .. 724 ns | 10.5 ns .. 10.7 ns |
| CPU per record, consumer thread | 33.9 ns .. 35.0 ns | 34.1 ns .. 34.5 ns | 1.85 us .. 1.90 us | 421 ns .. 448 ns | 663 ns .. 691 ns | 9.97 ns .. 10.2 ns |
| GC events per million records, producer, minor | 0.301 .. 0.308 | 0.301 .. 0.305 | 427 .. 434 | 0 .. 0.837 | 163 .. 164 | 0.925 .. 0.926 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 3.7 B .. 3.9 B | 3.5 B .. 3.8 B | 967.9 B .. 977.7 B | 18.0 B .. 21.0 B | 388.3 B .. 394.7 B | 3.1 B .. 3.1 B |
| GC events per million records, consumer, minor | 3.02 .. 3.14 | 3.01 .. 3.08 | 247 .. 249 | 81.9 .. 82.2 | 133 .. 136 | 1.01 .. 1.06 |
| GC events per million records, consumer, major | 0.151 .. 0.154 | 0.151 .. 0.153 | 6.32 .. 6.40 | 0.859 .. 1.09 | 2.41 .. 2.66 | 0.0712 .. 0.0720 |
| GC events per million records, consumer, incremental | 0.151 .. 0.154 | 0.151 .. 0.153 | 6.32 .. 6.40 | 0.859 .. 1.09 | 2.41 .. 2.66 | 0.0712 .. 0.0720 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 13.1 B .. 13.5 B | 13.2 B .. 13.5 B | 981.2 B .. 987.8 B | 352.5 B .. 353.9 B | 481.0 B .. 484.7 B | 2.8 B .. 2.9 B |
| refusals per run | 46 .. 71 | 50 .. 58 | 252 .. 280 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 1024 .. 1024 | 1024 .. 1024 | 1024 .. 1024 | 358736 .. 524960 | 1296 .. 2144 | 18432 .. 20480 |
| growth of peak memory | 37.2 MB .. 37.3 MB | 37.5 MB .. 37.9 MB | 15.2 MB .. 15.4 MB | 102.1 MB .. 144.8 MB | 14.3 MB .. 15.0 MB | 48.7 MB .. 49.1 MB |
| longest pause of the producer, worst round | 0.6 ms .. 1.2 ms | 1.0 ms .. 1.2 ms | 1.9 ms .. 2.1 ms | 0.1 ms .. 0.3 ms | 0.3 ms .. 0.4 ms | 0.2 ms .. 0.3 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.5 ms .. 1.0 ms, mb-shared-pad 0.7 ms .. 1.0 ms

### S1024-16K-8, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.65 .. 0.66

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 22.1M .. 22.3M |  |  |
| mb-transfer | 436K .. 441K | 0.020 .. 0.020 | mb-shared ahead |
| pm-clone | 1.94M .. 1.96M | 0.087 .. 0.089 | mailbox ahead |
| pm-transfer | 1.50M .. 1.54M | 0.067 .. 0.070 | mailbox ahead |
| pm-batch | 47.5M .. 48.1M | 2.16 .. 2.18 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.01 .. 1.01, slow control 1.84 .. 1.86

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 75.1 ns .. 75.9 ns |  |  |
| mb-transfer | 4.76 us .. 4.83 us | 63.06 .. 63.76 | mb-shared ahead |
| pm-clone | 804 ns .. 813 ns | 10.65 .. 11.01 | mailbox ahead |
| pm-transfer | 1.34 us .. 1.35 us | 17.62 .. 18.04 | mailbox ahead |
| pm-batch | 22.3 ns .. 22.6 ns | 0.30 .. 0.30 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| CPU per record, producer thread | 35.0 ns .. 35.5 ns | 35.5 ns .. 36.0 ns | 2.17 us .. 2.21 us | 232 ns .. 241 ns | 592 ns .. 601 ns | 10.4 ns .. 10.7 ns |
| CPU per record, consumer thread | 34.7 ns .. 35.1 ns | 35.1 ns .. 35.4 ns | 2.24 us .. 2.27 us | 528 ns .. 532 ns | 656 ns .. 670 ns | 10.1 ns .. 10.2 ns |
| GC events per million records, producer, minor | 0.305 .. 0.309 | 0.162 .. 0.303 | 262 .. 264 | 0.836 .. 0.880 | 88.2 .. 89.1 | 0.920 .. 0.929 |
| GC events per million records, producer, major | 0.153 .. 0.154 | 0.154 .. 0.156 | 7.54 .. 7.62 | 0.804 .. 0.835 | 2.00 .. 2.06 | 0.0707 .. 0.0715 |
| GC events per million records, producer, incremental | 0.153 .. 0.154 | 0.153 .. 0.155 | 7.54 .. 7.62 | 0.804 .. 0.835 | 2.00 .. 2.06 | 0.0707 .. 0.0715 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 3.2 B .. 3.5 B | 3.1 B .. 3.2 B | 1069.3 B .. 1073.5 B | 20.7 B .. 22.6 B | 348.4 B .. 352.1 B | 2.8 B .. 2.8 B |
| GC events per million records, consumer, minor | 5.81 .. 5.97 | 5.89 .. 6.01 | 487 .. 490 | 165 .. 165 | 217 .. 218 | 1.08 .. 1.12 |
| GC events per million records, consumer, major | 0.306 .. 0.309 | 0.309 .. 0.312 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, incremental | 0.153 .. 0.154 | 0.154 .. 0.156 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 14.1 B .. 14.4 B | 14.3 B .. 14.4 B | 1087.0 B .. 1106.5 B | 352.6 B .. 353.1 B | 476.0 B .. 480.4 B | 3.0 B .. 3.1 B |
| refusals per run | 86 .. 114 | 90 .. 94 | 22607 .. 24333 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 1024 .. 1024 | 1024 .. 1024 | 1024 .. 1024 | 633696 .. 688576 | 56592 .. 59024 | 6912 .. 13552 |
| growth of peak memory | 33.8 MB .. 34.2 MB | 34.0 MB .. 35.0 MB | 14.3 MB .. 14.6 MB | 165.2 MB .. 178.8 MB | 35.1 MB .. 36.1 MB | 47.4 MB .. 47.4 MB |
| longest pause of the producer, worst round | 1.0 ms .. 1.6 ms | 1.2 ms .. 1.9 ms | 1.8 ms .. 2.0 ms | 0.1 ms .. 0.5 ms | 1.1 ms .. 1.5 ms | 0.6 ms .. 1.4 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.1 ms .. 1.3 ms, mb-shared-pad 1.1 ms .. 1.3 ms

### S1024-16K-full, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.58 .. 0.59

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 456K .. 457K |  |  |
| mb-transfer | 185K .. 185K | 0.41 .. 0.41 | mb-shared ahead |
| pm-clone | 351K .. 362K | 0.77 .. 0.80 | mailbox ahead |
| pm-clone-window | 446K .. 450K | 0.98 .. 0.99 | no clear difference |
| pm-transfer | 420K .. 424K | 0.93 .. 0.93 | no clear difference |
| pm-batch | 660K .. 682K | 1.45 .. 1.51 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.00 .. 1.00, slow control 1.73 .. 1.76

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 4.65 us .. 4.65 us |  |  |
| mb-transfer | 10.4 us .. 10.4 us | 2.21 .. 2.22 | mb-shared ahead |
| pm-clone | 5.59 us .. 5.72 us | 1.20 .. 1.23 | mailbox ahead |
| pm-clone-window | 4.92 us .. 4.94 us | 1.05 .. 1.06 | no clear difference |
| pm-transfer | 4.87 us .. 4.90 us | 1.04 .. 1.06 | no clear difference |
| pm-batch | 3.65 us .. 3.70 us | 0.77 .. 0.80 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 2.26 us .. 2.26 us | 2.25 us .. 2.26 us | 5.49 us .. 5.51 us | 2.00 us .. 2.01 us | 1.80 us .. 1.81 us | 2.39 us .. 2.41 us | 1.51 us .. 1.51 us |
| CPU per record, consumer thread | 2.22 us .. 2.22 us | 2.22 us .. 2.22 us | 4.18 us .. 4.20 us | 2.84 us .. 2.90 us | 2.24 us .. 2.26 us | 2.18 us .. 2.19 us | 1.53 us .. 1.57 us |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 416 .. 416 | 0 .. 0 | 23.0 .. 23.2 | 137 .. 137 | 0 .. 0 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 38.6 B .. 51.0 B | 40.6 B .. 49.5 B | 1049.0 B .. 1117.1 B | 70.7 B .. 77.5 B | 216.8 B .. 222.5 B | 372.3 B .. 389.8 B | 62.2 B .. 71.4 B |
| GC events per million records, consumer, minor | 98.4 .. 194 | 188 .. 192 | 533 .. 543 | 107 .. 122 | 199 .. 208 | 259 .. 259 | 0 .. 0 |
| GC events per million records, consumer, major | 7.51 .. 7.51 | 7.51 .. 7.51 | 18.1 .. 18.1 | 91.6 .. 107 | 208 .. 216 | 15.3 .. 15.3 | 107 .. 122 |
| GC events per million records, consumer, incremental | 7.51 .. 7.51 | 7.51 .. 7.51 | 0 .. 17.5 | 91.6 .. 107 | 200 .. 208 | 0 .. 0 | 107 .. 122 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 530.0 B .. 567.1 B | 557.5 B .. 567.1 B | 1226.3 B .. 1232.6 B | 534.1 B .. 563.2 B | 507.8 B .. 514.9 B | 645.1 B .. 667.0 B | 199.1 B .. 210.2 B |
| refusals per run | 0 .. 0 | 0 .. 0 | 14 .. 15 | 0 .. 0 | 8004 .. 8153 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 80 .. 112 | 96 .. 96 | 160 .. 320 | 21168 .. 21616 | 64 .. 64 | 880 .. 976 | 2464 .. 3344 |
| growth of peak memory | 37.8 MB .. 39.6 MB | 37.5 MB .. 37.8 MB | 94.1 MB .. 96.9 MB | 776.6 MB .. 788.0 MB | 92.2 MB .. 92.7 MB | 67.1 MB .. 71.1 MB | 393.7 MB .. 432.1 MB |
| longest pause of the producer, worst round | 0.5 ms .. 0.6 ms | 0.5 ms .. 0.6 ms | 1.4 ms .. 1.4 ms | 170.9 ms .. 172.0 ms | 1.7 ms .. 1.9 ms | 144.4 ms .. 148.7 ms | 203.7 ms .. 205.2 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.8 ms .. 0.8 ms, mb-shared-pad 0.6 ms .. 0.6 ms

### S1024-16K-full-light, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.01, slow control 0.65 .. 0.67

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 360K .. 363K |  |  |
| mb-transfer | 174K .. 176K | 0.48 .. 0.49 | mb-shared ahead |
| pm-clone | 587K .. 600K | 1.65 .. 1.66 | postMessage ahead |
| pm-clone-window | 487K .. 492K | 1.35 .. 1.37 | postMessage ahead |
| pm-transfer | 373K .. 385K | 1.03 .. 1.07 | no clear difference |
| pm-batch | 696K .. 712K | 1.92 .. 1.97 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 0.99 .. 1.00, slow control 1.69 .. 1.72

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 4.87 us .. 4.92 us |  |  |
| mb-transfer | 10.3 us .. 10.4 us | 2.09 .. 2.13 | mb-shared ahead |
| pm-clone | 4.31 us .. 4.45 us | 0.88 .. 0.91 | no clear difference |
| pm-clone-window | 4.52 us .. 4.56 us | 0.92 .. 0.94 | no clear difference |
| pm-transfer | 4.69 us .. 4.78 us | 0.96 .. 0.99 | no clear difference |
| pm-batch | 3.03 us .. 3.07 us | 0.62 .. 0.63 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 2.82 us .. 2.83 us | 2.80 us .. 2.85 us | 5.80 us .. 5.86 us | 1.72 us .. 1.74 us | 1.91 us .. 1.92 us | 2.64 us .. 2.71 us | 1.46 us .. 1.50 us |
| CPU per record, consumer thread | 1.84 us .. 1.86 us | 1.82 us .. 1.83 us | 3.71 us .. 3.75 us | 1.55 us .. 1.59 us | 1.67 us .. 1.68 us | 1.70 us .. 1.73 us | 651 ns .. 662 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 410 .. 421 | 0 .. 0 | 13.7 .. 13.8 | 137 .. 137 | 0 .. 0 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 54.8 B .. 61.8 B | 54.2 B .. 61.0 B | 1080.5 B .. 1129.3 B | 55.6 B .. 57.0 B | 185.0 B .. 187.8 B | 382.1 B .. 388.3 B | 71.3 B .. 71.9 B |
| GC events per million records, consumer, minor | 134 .. 141 | 134 .. 141 | 536 .. 536 | 183 .. 183 | 220 .. 224 | 259 .. 275 | 0 .. 0 |
| GC events per million records, consumer, major | 9.39 .. 9.39 | 9.30 .. 9.48 | 19.2 .. 19.2 | 198 .. 198 | 227 .. 231 | 15.3 .. 15.3 | 198 .. 214 |
| GC events per million records, consumer, incremental | 9.39 .. 9.39 | 9.30 .. 9.48 | 0 .. 0 | 168 .. 183 | 220 .. 224 | 15.3 .. 15.3 | 198 .. 198 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 467.7 B .. 479.1 B | 463.2 B .. 472.1 B | 1221.1 B .. 1234.5 B | 538.3 B .. 546.4 B | 506.4 B .. 513.7 B | 640.4 B .. 656.6 B | 197.1 B .. 210.2 B |
| refusals per run | 0 .. 0 | 0 .. 0 | 3 .. 6 | 0 .. 0 | 4389 .. 4459 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 128 .. 128 | 128 .. 144 | 272 .. 320 | 2112 .. 2304 | 64 .. 64 | 304 .. 336 | 400 .. 448 |
| growth of peak memory | 33.0 MB .. 33.5 MB | 33.1 MB .. 33.4 MB | 93.2 MB .. 94.2 MB | 145.5 MB .. 147.3 MB | 80.8 MB .. 82.2 MB | 76.2 MB .. 76.7 MB | 108.2 MB .. 108.5 MB |
| longest pause of the producer, worst round | 0.5 ms .. 1.5 ms | 0.5 ms .. 0.5 ms | 1.3 ms .. 1.4 ms | 187.4 ms .. 189.2 ms | 1.7 ms .. 2.6 ms | 127.1 ms .. 129.9 ms | 203.6 ms .. 205.0 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.7 ms .. 0.8 ms

### S1024-16K-full, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.58 .. 0.58

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 456K .. 457K |  |  |
| mb-transfer | 187K .. 193K | 0.41 .. 0.42 | mb-shared ahead |
| pm-clone | 340K .. 349K | 0.74 .. 0.76 | mailbox ahead |
| pm-clone-window | 421K .. 423K | 0.92 .. 0.93 | no clear difference |
| pm-transfer | 422K .. 422K | 0.92 .. 0.93 | no clear difference |
| pm-batch | 627K .. 660K | 1.37 .. 1.45 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.00 .. 1.00, slow control 1.72 .. 1.74

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 4.67 us .. 4.69 us |  |  |
| mb-transfer | 10.3 us .. 10.5 us | 2.20 .. 2.25 | mb-shared ahead |
| pm-clone | 5.55 us .. 5.69 us | 1.19 .. 1.22 | mailbox ahead |
| pm-clone-window | 4.99 us .. 5.01 us | 1.07 .. 1.07 | no clear difference |
| pm-transfer | 5.07 us .. 5.08 us | 1.08 .. 1.09 | no clear difference |
| pm-batch | 3.72 us .. 3.82 us | 0.79 .. 0.82 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 2.26 us .. 2.26 us | 2.25 us .. 2.26 us | 5.36 us .. 5.48 us | 2.00 us .. 2.00 us | 1.82 us .. 1.82 us | 2.40 us .. 2.41 us | 1.55 us .. 1.60 us |
| CPU per record, consumer thread | 2.21 us .. 2.21 us | 2.21 us .. 2.21 us | 4.28 us .. 4.31 us | 2.93 us .. 2.98 us | 2.38 us .. 2.40 us | 2.25 us .. 2.27 us | 1.56 us .. 1.62 us |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 380 .. 384 | 0 .. 0 | 16.4 .. 16.6 | 137 .. 137 | 15.3 .. 15.3 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 17.5 .. 18.1 | 0 .. 0 | 8.11 .. 8.17 | 15.3 .. 15.3 | 15.3 .. 15.3 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 17.8 | 0 .. 0 | 8.11 .. 8.17 | 15.3 .. 15.3 | 15.3 .. 15.3 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 66.8 B .. 70.7 B | 71.4 B .. 72.9 B | 1048.7 B .. 1086.1 B | 104.8 B .. 107.5 B | 186.7 B .. 198.5 B | 393.8 B .. 396.3 B | 125.8 B .. 133.8 B |
| GC events per million records, consumer, minor | 186 .. 188 | 182 .. 188 | 553 .. 558 | 122 .. 137 | 199 .. 204 | 259 .. 275 | 0 .. 0 |
| GC events per million records, consumer, major | 15.0 .. 15.0 | 15.0 .. 15.0 | 0 .. 0 | 76.3 .. 91.6 | 197 .. 206 | 15.3 .. 15.3 | 107 .. 122 |
| GC events per million records, consumer, incremental | 7.51 .. 7.51 | 7.51 .. 7.51 | 0 .. 0 | 76.3 .. 91.6 | 195 .. 203 | 15.3 .. 15.3 | 107 .. 122 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 542.4 B .. 565.2 B | 551.3 B .. 555.4 B | 1279.0 B .. 1353.0 B | 546.8 B .. 559.6 B | 518.1 B .. 519.7 B | 679.6 B .. 681.1 B | 158.1 B .. 173.9 B |
| refusals per run | 0 .. 0 | 0 .. 0 | 16 .. 17 | 0 .. 0 | 9044 .. 9127 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 544 .. 560 | 560 .. 560 | 64 .. 80 | 21088 .. 21872 | 64 .. 64 | 416 .. 432 | 3184 .. 4432 |
| growth of peak memory | 33.0 MB .. 33.1 MB | 32.9 MB .. 33.0 MB | 90.6 MB .. 96.8 MB | 720.6 MB .. 746.3 MB | 93.0 MB .. 93.6 MB | 70.7 MB .. 76.8 MB | 397.7 MB .. 497.6 MB |
| longest pause of the producer, worst round | 0.6 ms .. 0.6 ms | 0.6 ms .. 0.6 ms | 2.7 ms .. 2.9 ms | 170.0 ms .. 172.1 ms | 1.6 ms .. 2.1 ms | 143.4 ms .. 146.9 ms | 203.8 ms .. 206.6 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.7 ms .. 2.2 ms, mb-shared-pad 0.6 ms .. 0.8 ms

### S1024-16K-full-light, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.65 .. 0.65

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 363K .. 364K |  |  |
| mb-transfer | 180K .. 180K | 0.49 .. 0.49 | mb-shared ahead |
| pm-clone | 578K .. 594K | 1.61 .. 1.65 | postMessage ahead |
| pm-clone-window | 503K .. 508K | 1.39 .. 1.40 | postMessage ahead |
| pm-transfer | 378K .. 387K | 1.04 .. 1.07 | no clear difference |
| pm-batch | 696K .. 710K | 1.91 .. 1.96 | postMessage ahead |

**CPU per record, whole process** -- A/A copy 1.00 .. 1.00, slow control 1.68 .. 1.71

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 4.84 us .. 4.90 us |  |  |
| mb-transfer | 10.3 us .. 10.4 us | 2.11 .. 2.13 | mb-shared ahead |
| pm-clone | 4.25 us .. 4.29 us | 0.86 .. 0.89 | postMessage ahead |
| pm-clone-window | 4.40 us .. 4.44 us | 0.89 .. 0.91 | no clear difference |
| pm-transfer | 4.91 us .. 5.01 us | 1.00 .. 1.04 | no clear difference |
| pm-batch | 3.01 us .. 3.04 us | 0.62 .. 0.63 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 2.81 us .. 2.83 us | 2.83 us .. 2.86 us | 5.69 us .. 5.71 us | 1.71 us .. 1.73 us | 1.84 us .. 1.85 us | 2.64 us .. 2.69 us | 1.49 us .. 1.51 us |
| CPU per record, consumer thread | 1.80 us .. 1.86 us | 1.81 us .. 1.85 us | 3.80 us .. 3.82 us | 1.67 us .. 1.72 us | 1.69 us .. 1.70 us | 1.84 us .. 1.90 us | 647 ns .. 648 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 394 .. 394 | 0 .. 0 | 6.80 .. 13.1 | 137 .. 137 | 15.3 .. 15.3 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 18.8 .. 18.8 | 0 .. 0 | 6.62 .. 6.69 | 15.3 .. 15.3 | 15.3 .. 15.3 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 6.62 .. 6.69 | 15.3 .. 15.3 | 15.3 .. 15.3 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 82.1 B .. 84.0 B | 76.8 B .. 85.1 B | 1022.9 B .. 1055.2 B | 86.5 B .. 95.0 B | 150.6 B .. 161.5 B | 391.0 B .. 403.2 B | 126.5 B .. 135.2 B |
| GC events per million records, consumer, minor | 138 .. 141 | 138 .. 141 | 563 .. 564 | 183 .. 183 | 223 .. 224 | 275 .. 275 | 0 .. 0 |
| GC events per million records, consumer, major | 9.30 .. 9.39 | 9.39 .. 9.48 | 0 .. 0 | 153 .. 168 | 230 .. 232 | 15.3 .. 15.3 | 214 .. 214 |
| GC events per million records, consumer, incremental | 9.30 .. 9.39 | 9.39 .. 9.48 | 0 .. 0 | 153 .. 168 | 225 .. 229 | 15.3 .. 15.3 | 214 .. 214 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 449.8 B .. 474.4 B | 453.9 B .. 471.0 B | 1292.6 B .. 1322.9 B | 530.7 B .. 533.5 B | 506.3 B .. 513.7 B | 658.2 B .. 674.5 B | 183.8 B .. 189.2 B |
| refusals per run | 0 .. 0 | 0 .. 0 | 4 .. 6 | 0 .. 0 | 4837 .. 4948 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 192 .. 224 | 192 .. 208 | 48 .. 48 | 1760 .. 2240 | 64 .. 64 | 224 .. 288 | 368 .. 480 |
| growth of peak memory | 32.1 MB .. 32.3 MB | 32.1 MB .. 32.5 MB | 87.7 MB .. 88.6 MB | 138.4 MB .. 149.3 MB | 81.4 MB .. 81.5 MB | 73.1 MB .. 74.3 MB | 101.6 MB .. 106.1 MB |
| longest pause of the producer, worst round | 0.6 ms .. 0.9 ms | 0.6 ms .. 1.2 ms | 2.9 ms .. 3.2 ms | 187.9 ms .. 190.2 ms | 1.1 ms .. 1.4 ms | 126.9 ms .. 129.6 ms | 203.0 ms .. 204.9 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.8 ms .. 0.8 ms

### SC, main -> worker

**records/s** (primary) -- A/A copy 0.98 .. 1.04, slow control 0.65 .. 0.68

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 459K .. 495K |  |  |
| mb-transfer | 224K .. 226K | 0.46 .. 0.48 | mb-shared ahead |
| pm-clone | 432K .. 441K | 0.88 .. 0.93 | no clear difference |
| pm-transfer | 431K .. 440K | 0.89 .. 0.94 | no clear difference |
| pm-batch | 510K .. 510K | 1.03 .. 1.11 | no clear difference |

**CPU per record, whole process** -- A/A copy 0.97 .. 1.02, slow control 1.95 .. 2.01

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 2.47 us .. 2.61 us |  |  |
| mb-transfer | 8.51 us .. 8.69 us | 3.31 .. 3.47 | mb-shared ahead |
| pm-clone | 2.57 us .. 2.59 us | 1.01 .. 1.05 | no clear difference |
| pm-transfer | 2.83 us .. 2.85 us | 1.11 .. 1.15 | mailbox ahead |
| pm-batch | 2.00 us .. 2.01 us | 0.77 .. 0.81 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| CPU per record, producer thread | 293 ns .. 313 ns | 289 ns .. 294 ns | 3.41 us .. 3.48 us | 205 ns .. 210 ns | 413 ns .. 416 ns | 20.7 ns .. 21.5 ns |
| CPU per record, consumer thread | 2.04 us .. 2.17 us | 2.03 us .. 2.06 us | 4.48 us .. 4.55 us | 2.31 us .. 2.35 us | 2.34 us .. 2.38 us | 1.96 us .. 1.97 us |
| GC events per million records, producer, minor | 40.9 .. 43.0 | 40.3 .. 40.9 | 690 .. 693 | 1.91 .. 1.91 | 164 .. 165 | 1.91 .. 1.91 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 214.2 B .. 219.8 B | 201.1 B .. 211.0 B | 1536.4 B .. 1649.9 B | 28.3 B .. 32.2 B | 361.5 B .. 367.5 B | 30.1 B .. 31.6 B |
| GC events per million records, consumer, minor | 0 .. 0 | 0 .. 0 | 470 .. 480 | 104 .. 165 | 116 .. 214 | 0.954 .. 0.954 |
| GC events per million records, consumer, major | 0 .. 0 | 0 .. 0 | 14.7 .. 15.0 | 0.954 .. 0.954 | 1.37 .. 1.38 | 0 .. 0.954 |
| GC events per million records, consumer, incremental | 0 .. 0 | 0 .. 0 | 14.7 .. 15.0 | 0.954 .. 0.954 | 1.37 .. 1.38 | 0 .. 0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 54.9 B .. 61.8 B | 56.9 B .. 57.1 B | 1082.7 B .. 1106.9 B | 356.5 B .. 356.8 B | 465.1 B .. 466.0 B | 9.7 B .. 10.5 B |
| refusals per run | 24191 .. 24643 | 24379 .. 24711 | 61810 .. 62888 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 1024 .. 1024 | 1024 .. 1024 | 1024 .. 1024 | 969216 .. 970752 | 618240 .. 621824 | 1039872 .. 1040128 |
| growth of peak memory | 6.1 MB .. 6.1 MB | 6.0 MB .. 6.2 MB | 10.1 MB .. 10.5 MB | 247.5 MB .. 260.3 MB | 237.6 MB .. 251.2 MB | 24.7 MB .. 25.6 MB |
| longest pause of the producer, worst round | 2.1 ms .. 2.1 ms | 2.0 ms .. 2.2 ms | 2.9 ms .. 4.1 ms | 74.5 ms .. 96.0 ms | 0.4 ms .. 0.5 ms | 280.0 ms .. 280.0 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.5 ms .. 1.8 ms

### SC, worker -> main

**records/s** (primary) -- A/A copy 1.01 .. 1.02, slow control 0.65 .. 0.67

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 468K .. 477K |  |  |
| mb-transfer | 219K .. 223K | 0.46 .. 0.47 | mb-shared ahead |
| pm-clone | 409K .. 417K | 0.86 .. 0.87 | mailbox ahead |
| pm-transfer | 412K .. 419K | 0.87 .. 0.87 | mailbox ahead |
| pm-batch | 510K .. 510K | 1.06 .. 1.09 | no clear difference |

**CPU per record, whole process** -- A/A copy 0.97 .. 0.99, slow control 1.94 .. 1.99

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 2.56 us .. 2.61 us |  |  |
| mb-transfer | 8.55 us .. 8.71 us | 3.33 .. 3.40 | mb-shared ahead |
| pm-clone | 2.68 us .. 2.72 us | 1.04 .. 1.07 | no clear difference |
| pm-transfer | 2.95 us .. 2.99 us | 1.15 .. 1.16 | mailbox ahead |
| pm-batch | 2.00 us .. 2.01 us | 0.77 .. 0.79 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| CPU per record, producer thread | 308 ns .. 319 ns | 308 ns .. 320 ns | 3.36 us .. 3.45 us | 197 ns .. 210 ns | 415 ns .. 417 ns | 22.0 ns .. 22.3 ns |
| CPU per record, consumer thread | 2.10 us .. 2.13 us | 2.07 us .. 2.11 us | 4.57 us .. 4.66 us | 2.43 us .. 2.47 us | 2.46 us .. 2.50 us | 1.96 us .. 1.97 us |
| GC events per million records, producer, minor | 41.7 .. 42.4 | 41.2 .. 41.9 | 342 .. 344 | 0.954 .. 1.91 | 81.5 .. 81.7 | 1.91 .. 1.91 |
| GC events per million records, producer, major | 6.95 .. 7.06 | 6.86 .. 6.98 | 15.0 .. 15.3 | 0.954 .. 0.954 | 1.38 .. 1.38 | 0.954 .. 0.954 |
| GC events per million records, producer, incremental | 6.95 .. 7.06 | 6.86 .. 6.98 | 15.0 .. 15.3 | 0.954 .. 0.954 | 1.38 .. 1.38 | 0.954 .. 0.954 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 190.7 B .. 198.3 B | 199.3 B .. 204.2 B | 1363.2 B .. 1378.0 B | 29.9 B .. 30.9 B | 324.5 B .. 325.2 B | 24.0 B .. 25.1 B |
| GC events per million records, consumer, minor | 0 .. 0 | 0 .. 0 | 481 .. 482 | 165 .. 165 | 214 .. 215 | 0.954 .. 0.954 |
| GC events per million records, consumer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 33.1 B .. 50.7 B | 35.8 B .. 37.4 B | 1083.8 B .. 1094.7 B | 356.2 B .. 357.2 B | 464.4 B .. 465.7 B | 11.7 B .. 12.3 B |
| refusals per run | 24365 .. 24500 | 24376 .. 24594 | 62619 .. 63643 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 1024 .. 1024 | 1024 .. 1024 | 1024 .. 1024 | 972800 .. 975616 | 620288 .. 623616 | 1039616 .. 1039872 |
| growth of peak memory | 6.3 MB .. 6.6 MB | 6.4 MB .. 6.5 MB | 13.9 MB .. 14.4 MB | 248.9 MB .. 249.5 MB | 242.0 MB .. 243.3 MB | 25.4 MB .. 25.5 MB |
| longest pause of the producer, worst round | 2.1 ms .. 2.1 ms | 2.0 ms .. 2.1 ms | 2.5 ms .. 2.7 ms | 94.5 ms .. 97.2 ms | 0.8 ms .. 1.0 ms | 279.7 ms .. 280.0 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 2.4 ms .. 2.8 ms

### FR, main -> worker

**CPU per record, whole process** (primary) -- A/A copy 0.98 .. 1.02, slow control 1.64 .. 1.75

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 351 ns .. 358 ns |  |  |
| mb-transfer | 2.94 us .. 2.99 us | 8.24 .. 8.41 | mb-shared ahead |
| pm-clone | 1.76 us .. 1.80 us | 5.02 .. 5.27 | mailbox ahead |
| pm-transfer | 2.68 us .. 2.72 us | 7.48 .. 7.70 | mailbox ahead |
| pm-batch | 437 ns .. 444 ns | 1.20 .. 1.25 | mailbox ahead |
| idle | 111 ns .. 111 ns | none: it sends nothing; per record due |  |

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 253K .. 254K | kept up |
| mb-transfer | 253K .. 254K | kept up |
| pm-clone | 250K .. 251K | kept up |
| pm-transfer | 251K .. 253K | kept up |
| pm-batch | 252K .. 253K | kept up |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch | idle |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 119 ns .. 120 ns | 114 ns .. 122 ns | 1.10 us .. 1.12 us | 537 ns .. 554 ns | 1.20 us .. 1.21 us | 88.1 ns .. 89.2 ns | 47.3 ns .. 47.8 ns |
| CPU per record, consumer thread | 96.2 ns .. 99.8 ns | 96.4 ns .. 98.3 ns | 1.43 us .. 1.48 us | 941 ns .. 966 ns | 1.19 us .. 1.21 us | 114 ns .. 120 ns | 49.7 ns .. 52.0 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 160 .. 160 | 0 .. 0 | 160 .. 160 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 68.9 B .. 82.9 B | 80.2 B .. 80.4 B | 421.5 B .. 426.3 B | 68.1 B .. 73.2 B | 412.9 B .. 420.3 B | 63.7 B .. 66.5 B | 20.6 B .. 22.9 B |
| GC events per million records, consumer, minor | 0 .. 0 | 0 .. 0 | 200 .. 347 | 200 .. 200 | 267 .. 267 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, major | 0 .. 0 | 0 .. 0 | 13.3 .. 13.3 | 13.3 .. 13.3 | 13.3 .. 13.3 | 13.3 .. 13.3 | 0 .. 0 |
| GC events per million records, consumer, incremental | 0 .. 0 | 0 .. 0 | 13.3 .. 13.3 | 13.3 .. 13.3 | 13.3 .. 13.3 | 13.3 .. 13.3 | 0 .. 0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 79.1 B .. 90.5 B | 85.8 B .. 91.2 B | 864.3 B .. 877.2 B | 469.8 B .. 474.1 B | 605.2 B .. 614.9 B | 102.8 B .. 115.7 B | 42.9 B .. 46.2 B |
| refusals per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 2048 .. 2048 | 2048 .. 2048 | 2048 .. 2048 | 1024 .. 1280 | 256 .. 1024 | 1792 .. 1792 | 0 .. 0 |
| growth of peak memory | 3.8 MB .. 3.9 MB | 3.8 MB .. 3.9 MB | 10.8 MB .. 14.0 MB | 7.4 MB .. 7.6 MB | 9.4 MB .. 9.5 MB | 5.6 MB .. 5.7 MB | 0.2 MB .. 0.2 MB |

### FR, worker -> main

**CPU per record, whole process** (primary) -- A/A copy 0.97 .. 1.02, slow control 1.71 .. 1.74

| Arm | CPU per record, whole process | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 353 ns .. 356 ns |  |  |
| mb-transfer | 3.06 us .. 3.11 us | 8.46 .. 8.95 | mb-shared ahead |
| pm-clone | 1.80 us .. 1.84 us | 5.12 .. 5.16 | mailbox ahead |
| pm-transfer | 2.57 us .. 2.61 us | 7.28 .. 7.49 | mailbox ahead |
| pm-batch | 359 ns .. 373 ns | 1.03 .. 1.06 | no clear difference |
| idle | 114 ns .. 114 ns | none: it sends nothing; per record due |  |

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 253K .. 253K | kept up |
| mb-transfer | 251K .. 252K | kept up |
| pm-clone | 250K .. 251K | kept up |
| pm-transfer | 250K .. 251K | kept up |
| pm-batch | 251K .. 252K | kept up |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch | idle |
|---|---|---|---|---|---|---|---|
| CPU per record, producer thread | 119 ns .. 121 ns | 119 ns .. 125 ns | 1.08 us .. 1.11 us | 478 ns .. 499 ns | 1.07 us .. 1.08 us | 92.5 ns .. 94.9 ns | 50.8 ns .. 51.5 ns |
| CPU per record, consumer thread | 94.0 ns .. 96.1 ns | 92.5 ns .. 98.4 ns | 1.58 us .. 1.61 us | 1.09 us .. 1.11 us | 1.17 us .. 1.20 us | 94.7 ns .. 98.3 ns | 49.3 ns .. 50.0 ns |
| GC events per million records, producer, minor | 0 .. 0 | 0 .. 0 | 80 .. 80 | 0 .. 0 | 147 .. 147 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, major | 0 .. 0 | 0 .. 0 | 13.3 .. 13.3 | 0 .. 0 | 13.3 .. 13.3 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, incremental | 0 .. 0 | 0 .. 0 | 13.3 .. 13.3 | 0 .. 0 | 13.3 .. 13.3 | 0 .. 0 | 0 .. 0 |
| GC events per million records, producer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, producer | 84.0 B .. 92.0 B | 89.8 B .. 91.0 B | 396.6 B .. 406.4 B | 78.4 B .. 80.6 B | 405.0 B .. 408.2 B | 93.8 B .. 94.4 B | 44.7 B .. 45.9 B |
| GC events per million records, consumer, minor | 0 .. 0 | 0 .. 0 | 360 .. 373 | 200 .. 200 | 253 .. 253 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, major | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, incremental | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| GC events per million records, consumer, weakcb | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| bytes allocated per record, consumer | 74.8 B .. 86.8 B | 74.8 B .. 89.3 B | 901.8 B .. 917.1 B | 499.1 B .. 511.0 B | 630.1 B .. 654.8 B | 91.4 B .. 97.3 B | 28.6 B .. 34.7 B |
| refusals per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| largest backlog, records | 2048 .. 2048 | 2048 .. 2048 | 2048 .. 2048 | 1280 .. 1536 | 768 .. 768 | 1792 .. 2048 | 0 .. 0 |
| growth of peak memory | 4.0 MB .. 4.1 MB | 4.0 MB .. 4.1 MB | 14.7 MB .. 14.9 MB | 7.0 MB .. 7.1 MB | 9.8 MB .. 9.9 MB | 5.1 MB .. 5.1 MB | 0.2 MB .. 0.2 MB |

### P4: a slot of a power of two against the same slot + 128 bytes

| Cell | Direction | mb-shared-pad / mb-shared, records/s | Verdict |
|---|---|---|---|
| S64-4K-8 | main -> worker | 1.00 .. 1.02 | does not matter |
| S64-4K-8 | worker -> main | 1.01 .. 1.02 | does not matter |
| S64-4K-full | main -> worker | 1.00 .. 1.00 | does not matter |
| S64-4K-full | worker -> main | 1.00 .. 1.00 | does not matter |
| S64-16K-8 | main -> worker | 1.02 .. 1.03 | does not matter |
| S64-16K-8 | worker -> main | 1.02 .. 1.03 | does not matter |
| S64-16K-full | main -> worker | 1.00 .. 1.01 | does not matter |
| S64-16K-full | worker -> main | 1.00 .. 1.00 | does not matter |
| S1024-4K-8 | main -> worker | 0.99 .. 0.99 | does not matter |
| S1024-4K-8 | worker -> main | 0.98 .. 1.00 | does not matter |
| S1024-4K-full | main -> worker | 1.00 .. 1.00 | does not matter |
| S1024-4K-full | worker -> main | 0.99 .. 0.99 | does not matter |
| S1024-16K-8 | main -> worker | 1.20 .. 1.21 | matters |
| S1024-16K-8 | worker -> main | 1.19 .. 1.21 | matters |
| S1024-16K-full | main -> worker | 1.00 .. 1.01 | does not matter |
| S1024-16K-full | worker -> main | 1.00 .. 1.00 | does not matter |

The "-light" cells have no row here: mb-shared-pad does not run in them.

## Safari 27.2, Apple M4 Pro, Darwin 27.2.0

Engine 6e2f80b2, harness 1d711a7b, runs: 3, rounds in each: 5, 300 ms of sending, burn table chromium. Each range is the lowest and highest run median.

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
| 1 | run-2026-12-17T22-32-49-193Z-Safari.jsonl | 2026-12-17T22:32:49.193Z | c812a5f | 4.11, 2.04 | quiet |
| 2 | run-2026-12-17T22-39-21-212Z-Safari.jsonl | 2026-12-17T22:39:21.212Z | c812a5f | 2.23, 2.53 | quiet |
| 3 | run-2026-12-17T22-44-56-514Z-Safari.jsonl | 2026-12-17T22:44:56.514Z | c812a5f | 2.59, 1.95 | quiet |

### F1, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.04, slow control 0.80 .. 0.86

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 26.6M .. 27.8M |  |  |
| mb-transfer | 396K .. 406K | 0.014 .. 0.015 | mb-shared ahead |
| pm-clone | 1.29M .. 1.33M | 0.048 .. 0.049 | mailbox ahead |
| pm-transfer | 1.16M .. 1.22M | 0.043 .. 0.045 | mailbox ahead |
| pm-batch | 36.5M .. 37.0M | 1.30 .. 1.39 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 17.3 ms .. 17.6 ms | 17.1 ms .. 17.4 ms | 16.9 ms .. 17.1 ms | 17.3 ms .. 17.6 ms | 17.3 ms .. 17.5 ms | 17.4 ms .. 17.5 ms |
| longest pause of the producer, worst round | 2.1 ms .. 6.1 ms | 0.4 ms .. 3.7 ms | 4.3 ms .. 9.8 ms | 0.6 ms .. 6.7 ms | 0.4 ms .. 13.1 ms | 1.8 ms .. 3.4 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.4 ms .. 4.2 ms

### F1, worker -> main

**records/s** (primary) -- A/A copy 0.98 .. 1.03, slow control 0.40 .. 0.43

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 52.8M .. 57.4M |  |  |
| mb-transfer | 549K .. 558K | 0.0095 .. 0.010 | mb-shared ahead |
| pm-clone | 1.33M .. 1.36M | 0.023 .. 0.026 | mailbox ahead |
| pm-transfer | 1.51M .. 1.53M | 0.026 .. 0.030 | mailbox ahead |
| pm-batch | 96.5M .. 98.7M | 1.72 .. 1.84 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 1 .. 1 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 16.8 ms .. 17.3 ms | 16.9 ms .. 17.5 ms | 18.2 ms .. 18.8 ms | 65.8 ms .. 73.2 ms | 36.5 ms .. 36.6 ms | 32.8 ms .. 33.0 ms |
| longest pause of the producer, worst round | 0.5 ms .. 1.5 ms | 1.4 ms .. 1.6 ms | 4.1 ms .. 4.3 ms | 0.3 ms .. 3.2 ms | 4.5 ms .. 4.6 ms | 0.7 ms .. 0.8 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.5 ms .. 1.1 ms

### F2, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.01, slow control 0.84 .. 0.86

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 26.5M .. 26.6M |  |  |
| mb-transfer | 401K .. 416K | 0.015 .. 0.016 | mb-shared ahead |
| pm-clone | 1.29M .. 1.32M | 0.049 .. 0.050 | mailbox ahead |
| pm-transfer | 1.17M .. 1.20M | 0.044 .. 0.046 | mailbox ahead |
| pm-batch | 34.0M .. 34.5M | 1.28 .. 1.30 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 16.7 ms .. 17.4 ms | 17.1 ms .. 17.2 ms | 16.7 ms .. 17.2 ms | 17.3 ms .. 17.5 ms | 17.1 ms .. 17.2 ms | 17.2 ms .. 17.5 ms |
| longest pause of the producer, worst round | 0.5 ms .. 8.1 ms | 0.6 ms .. 1.6 ms | 4.4 ms .. 5.0 ms | 0.3 ms .. 0.4 ms | 0.4 ms .. 0.6 ms | 1.2 ms .. 1.3 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.5 ms .. 5.5 ms

### F2, worker -> main

**records/s** (primary) -- A/A copy 0.97 .. 1.01, slow control 0.78 .. 0.86

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 26.9M .. 30.3M |  |  |
| mb-transfer | 532K .. 555K | 0.018 .. 0.021 | mb-shared ahead |
| pm-clone | 1.31M .. 1.33M | 0.043 .. 0.051 | mailbox ahead |
| pm-transfer | 1.48M .. 1.49M | 0.049 .. 0.057 | mailbox ahead |
| pm-batch | 56.4M .. 60.5M | 1.95 .. 2.07 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 1 .. 1 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 17.2 ms .. 17.4 ms | 16.9 ms .. 17.3 ms | 18.5 ms .. 19.0 ms | 66.4 ms .. 70.5 ms | 36.3 ms .. 36.5 ms | 39.9 ms .. 40.3 ms |
| longest pause of the producer, worst round | 1.4 ms .. 1.6 ms | 0.6 ms .. 1.3 ms | 4.2 ms .. 12.8 ms | 0.3 ms .. 1.0 ms | 4.1 ms .. 4.2 ms | 0.7 ms .. 0.8 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.6 ms .. 1.4 ms

### S64-4K-full, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.03, slow control 0.50 .. 0.53

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.56M .. 1.62M |  |  |
| mb-transfer | 288K .. 294K | 0.18 .. 0.18 | mb-shared ahead |
| pm-clone | 650K .. 659K | 0.41 .. 0.42 | mailbox ahead |
| pm-clone-window | 543K .. 547K | 0.34 .. 0.35 | mailbox ahead |
| pm-transfer | 759K .. 784K | 0.47 .. 0.50 | mailbox ahead |
| pm-batch | 1.76M .. 2.03M | 1.13 .. 1.27 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 16.8 ms .. 17.2 ms | 17.0 ms .. 17.3 ms | 17.4 ms .. 18.4 ms | 17.3 ms .. 17.6 ms | 16.7 ms .. 17.4 ms | 17.6 ms .. 18.4 ms | 17.3 ms .. 17.4 ms |
| longest pause of the producer, worst round | 0.6 ms .. 5.5 ms | 0.5 ms .. 4.4 ms | 2.9 ms .. 3.0 ms | 124.9 ms .. 130.8 ms | 1.4 ms .. 1.9 ms | 45.3 ms .. 53.9 ms | 212.4 ms .. 214.6 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.6 ms .. 0.7 ms

### S64-4K-full-light, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.00, slow control 0.41 .. 0.42

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 1.99M .. 2.05M |  |  |
| mb-transfer | 305K .. 305K | 0.15 .. 0.15 | mb-shared ahead |
| pm-clone | 961K .. 981K | 0.47 .. 0.49 | mailbox ahead |
| pm-clone-window | 745K .. 759K | 0.37 .. 0.37 | mailbox ahead |
| pm-transfer | 991K .. 1.03M | 0.48 .. 0.51 | mailbox ahead |
| pm-batch | 3.95M .. 4.07M | 1.93 .. 1.99 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 17.1 ms .. 17.2 ms | 17.5 ms .. 17.6 ms | 17.3 ms .. 17.4 ms | 17.2 ms .. 17.5 ms | 17.2 ms .. 17.4 ms | 17.4 ms .. 18.5 ms | 16.8 ms .. 17.3 ms |
| longest pause of the producer, worst round | 0.5 ms .. 2.5 ms | 0.4 ms .. 0.7 ms | 3.2 ms .. 3.7 ms | 133.5 ms .. 137.4 ms | 1.3 ms .. 1.3 ms | 51.2 ms .. 64.1 ms | 240.2 ms .. 241.9 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.4 ms .. 2.5 ms

### S64-4K-full, worker -> main

**records/s** (primary) -- A/A copy 0.99 .. 1.00, slow control 0.69 .. 0.71

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 784K .. 813K |  |  |
| mb-transfer | 268K .. 277K | 0.33 .. 0.35 | mb-shared ahead |
| pm-clone | 491K .. 500K | 0.61 .. 0.64 | mailbox ahead |
| pm-clone-window | 421K .. 433K | 0.53 .. 0.54 | mailbox ahead |
| pm-transfer | 487K .. 526K | 0.60 .. 0.66 | mailbox ahead |
| pm-batch | 843K .. 871K | 1.06 .. 1.11 | no clear difference |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 16.8 ms .. 16.9 ms | 16.8 ms .. 17.1 ms | 16.9 ms .. 17.4 ms | 39.5 ms .. 47.0 ms | 16.9 ms .. 17.4 ms | 40.6 ms .. 41.3 ms | 45.2 ms .. 47.2 ms |
| longest pause of the producer, worst round | 0.7 ms .. 2.2 ms | 1.8 ms .. 2.4 ms | 4.6 ms .. 4.9 ms | 138.2 ms .. 145.6 ms | 4.6 ms .. 8.7 ms | 54.9 ms .. 73.2 ms | 202.2 ms .. 215.2 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.6 ms .. 1.5 ms

### S64-4K-full-light, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.01, slow control 0.42 .. 0.45

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 2.02M .. 2.18M |  |  |
| mb-transfer | 271K .. 283K | 0.13 .. 0.13 | mb-shared ahead |
| pm-clone | 983K .. 1.01M | 0.45 .. 0.49 | mailbox ahead |
| pm-clone-window | 687K .. 743K | 0.34 .. 0.34 | mailbox ahead |
| pm-transfer | 1.06M .. 1.08M | 0.49 .. 0.52 | mailbox ahead |
| pm-batch | 3.44M .. 3.54M | 1.61 .. 1.65 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 17.3 ms .. 17.4 ms | 17.0 ms .. 17.3 ms | 17.4 ms .. 19.8 ms | 36.0 ms .. 37.6 ms | 17.3 ms .. 19.9 ms | 34.3 ms .. 34.7 ms | 17.4 ms .. 17.4 ms |
| longest pause of the producer, worst round | 0.5 ms .. 2.9 ms | 0.5 ms .. 0.6 ms | 5.0 ms .. 5.6 ms | 148.1 ms .. 150.7 ms | 4.5 ms .. 8.6 ms | 82.4 ms .. 85.8 ms | 206.7 ms .. 208.5 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.6 ms .. 0.8 ms

### S64-16K-full, main -> worker

**records/s** (primary) -- A/A copy 0.98 .. 1.02, slow control 0.43 .. 0.46

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 568K .. 596K |  |  |
| mb-transfer | 183K .. 185K | 0.31 .. 0.33 | mb-shared ahead |
| pm-clone | 282K .. 290K | 0.47 .. 0.50 | mailbox ahead |
| pm-clone-window | 278K .. 279K | 0.47 .. 0.48 | mailbox ahead |
| pm-transfer | 352K .. 357K | 0.59 .. 0.63 | mailbox ahead |
| pm-batch | 559K .. 576K | 0.95 .. 1.01 | no clear difference |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 17.9 ms .. 18.2 ms | 17.2 ms .. 17.6 ms | 17.2 ms .. 17.9 ms | 17.4 ms .. 17.5 ms | 17.2 ms .. 17.4 ms | 17.8 ms .. 19.0 ms | 17.3 ms .. 17.5 ms |
| longest pause of the producer, worst round | 0.7 ms .. 1.1 ms | 0.6 ms .. 0.6 ms | 1.8 ms .. 5.7 ms | 209.4 ms .. 211.7 ms | 1.1 ms .. 1.2 ms | 178.8 ms .. 181.6 ms | 237.4 ms .. 238.3 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.7 ms .. 0.8 ms

### S64-16K-full-light, main -> worker

**records/s** (primary) -- A/A copy 0.99 .. 1.01, slow control 0.50 .. 0.52

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 458K .. 476K |  |  |
| mb-transfer | 164K .. 170K | 0.35 .. 0.36 | mb-shared ahead |
| pm-clone | 582K .. 594K | 1.25 .. 1.29 | postMessage ahead |
| pm-clone-window | 497K .. 506K | 1.06 .. 1.08 | no clear difference |
| pm-transfer | 619K .. 623K | 1.30 .. 1.36 | postMessage ahead |
| pm-batch | 1.72M .. 1.79M | 3.67 .. 3.97 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 18.0 ms .. 18.4 ms | 18.0 ms .. 18.8 ms | 17.2 ms .. 18.0 ms | 17.4 ms .. 17.5 ms | 17.4 ms .. 17.5 ms | 17.3 ms .. 18.0 ms | 16.7 ms .. 17.0 ms |
| longest pause of the producer, worst round | 5.3 ms .. 6.0 ms | 5.9 ms .. 6.1 ms | 1.8 ms .. 5.8 ms | 224.2 ms .. 225.2 ms | 1.0 ms .. 1.0 ms | 193.2 ms .. 204.4 ms | 260.2 ms .. 261.5 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.6 ms .. 4.8 ms

### S64-16K-full, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.71 .. 0.75

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 212K .. 221K |  |  |
| mb-transfer | 135K .. 160K | 0.61 .. 0.63 | mb-shared ahead |
| pm-clone | 183K .. 188K | 0.83 .. 0.86 | mailbox ahead |
| pm-clone-window | 166K .. 168K | 0.75 .. 0.78 | mailbox ahead |
| pm-transfer | 185K .. 190K | 0.84 .. 0.88 | mailbox ahead |
| pm-batch | 229K .. 235K | 1.03 .. 1.10 | no clear difference |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 16.9 ms .. 17.4 ms | 16.9 ms .. 17.4 ms | 17.2 ms .. 17.7 ms | 35.4 ms .. 43.3 ms | 17.1 ms .. 17.2 ms | 33.9 ms .. 45.4 ms | 34.1 ms .. 36.9 ms |
| longest pause of the producer, worst round | 0.6 ms .. 0.7 ms | 0.7 ms .. 1.8 ms | 2.6 ms .. 6.1 ms | 218.1 ms .. 222.2 ms | 2.2 ms .. 6.9 ms | 186.4 ms .. 186.9 ms | 225.6 ms .. 228.2 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.1 ms .. 4.0 ms

### S64-16K-full-light, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.01, slow control 0.54 .. 0.55

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 488K .. 504K |  |  |
| mb-transfer | 144K .. 145K | 0.28 .. 0.30 | mb-shared ahead |
| pm-clone | 571K .. 591K | 1.17 .. 1.21 | postMessage ahead |
| pm-clone-window | 522K .. 546K | 1.06 .. 1.12 | no clear difference |
| pm-transfer | 385K .. 429K | 0.79 .. 0.80 | mailbox ahead |
| pm-batch | 1.08M .. 1.12M | 2.20 .. 2.22 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-clone-window | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 17.2 ms .. 17.4 ms | 17.2 ms .. 17.6 ms | 17.8 ms .. 18.1 ms | 33.2 ms .. 33.6 ms | 17.3 ms .. 18.0 ms | 17.3 ms .. 17.4 ms | 17.3 ms .. 17.4 ms |
| longest pause of the producer, worst round | 0.9 ms .. 2.4 ms | 0.7 ms .. 0.9 ms | 2.5 ms .. 9.6 ms | 227.0 ms .. 230.2 ms | 2.2 ms .. 5.9 ms | 135.7 ms .. 146.7 ms | 231.2 ms .. 233.9 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 0.9 ms .. 1.2 ms

### SC, main -> worker

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.68 .. 0.70

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 365K .. 367K |  |  |
| mb-transfer | 151K .. 152K | 0.41 .. 0.41 | mb-shared ahead |
| pm-clone | 366K .. 370K | 1.00 .. 1.01 | no clear difference |
| pm-transfer | 366K .. 370K | 1.00 .. 1.01 | no clear difference |
| pm-batch | 507K .. 508K | 1.38 .. 1.39 | postMessage ahead |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 16.7 ms .. 17.0 ms | 16.8 ms .. 17.0 ms | 17.1 ms .. 17.3 ms | 17.6 ms .. 18.6 ms | 17.5 ms .. 33.1 ms | 17.6 ms .. 18.2 ms |
| longest pause of the producer, worst round | 2.0 ms .. 2.1 ms | 1.8 ms .. 2.0 ms | 5.6 ms .. 5.9 ms | 3.3 ms .. 12.1 ms | 0.8 ms .. 34.5 ms | 269.4 ms .. 271.4 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.4 ms .. 1.4 ms

### SC, worker -> main

**records/s** (primary) -- A/A copy 1.00 .. 1.00, slow control 0.67 .. 0.68

| Arm | records/s | Ratio to mb-shared | Reading |
|---|---|---|---|
| mb-shared | 452K .. 467K |  |  |
| mb-transfer | 248K .. 252K | 0.55 .. 0.55 | mb-shared ahead |
| pm-clone | 333K .. 339K | 0.73 .. 0.74 | mailbox ahead |
| pm-transfer | 352K .. 365K | 0.78 .. 0.78 | mailbox ahead |
| pm-batch | 506K .. 507K | 1.08 .. 1.12 | no clear difference |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch |
|---|---|---|---|---|---|---|
| long frames per run | 0 .. 0 | 0 .. 0 | 0 .. 0 | 2 .. 4 | 0 .. 1 | 0 .. 0 |
| longest frame gap | 19.7 ms .. 20.5 ms | 20.1 ms .. 20.4 ms | 20.4 ms .. 20.6 ms | 66.1 ms .. 67.6 ms | 44.0 ms .. 59.1 ms | 34.7 ms .. 35.6 ms |
| longest pause of the producer, worst round | 1.3 ms .. 1.4 ms | 1.1 ms .. 1.3 ms | 5.8 ms .. 5.9 ms | 44.3 ms .. 54.1 ms | 4.0 ms .. 4.5 ms | 288.3 ms .. 289.3 ms |

longest pause of the producer, worst round, arms without a column: mb-shared-slow 1.6 ms .. 7.7 ms

### FR, main -> worker

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 256K .. 259K | kept up |
| mb-transfer | 252K .. 257K | kept up |
| pm-clone | 249K .. 251K | kept up |
| pm-transfer | 249K .. 251K | kept up |
| pm-batch | 249K .. 249K | kept up |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch | idle |
|---|---|---|---|---|---|---|---|
| long frames per run (primary) | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 17.4 ms .. 17.6 ms | 17.3 ms .. 17.4 ms | 18.9 ms .. 19.0 ms | 17.6 ms .. 18.2 ms | 18.7 ms .. 19.2 ms | 17.4 ms .. 17.5 ms | 17.5 ms .. 17.5 ms |

### FR, worker -> main

**records/s** -- A/A copy kept up, slow control kept up

| Arm | records/s | At the offered rate |
|---|---|---|
| mb-shared | 255K .. 256K | kept up |
| mb-transfer | 256K .. 256K | kept up |
| pm-clone | 249K .. 252K | kept up |
| pm-transfer | 250K .. 253K | kept up |
| pm-batch | 250K .. 252K | kept up |

| Metric, no ratio | mb-shared | mb-shared-aa (A/A copy) | mb-transfer | pm-clone | pm-transfer | pm-batch | idle |
|---|---|---|---|---|---|---|---|
| long frames per run (primary) | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 | 0 .. 0 |
| longest frame gap | 17.2 ms .. 17.4 ms | 17.5 ms .. 17.6 ms | 17.2 ms .. 17.8 ms | 18.1 ms .. 18.5 ms | 17.3 ms .. 17.6 ms | 17.4 ms .. 17.5 ms | 17.2 ms .. 17.6 ms |

