# Results: the mailbox against postMessage, Comlink, ringbuf.js and sabcom

Measured on 2026-12-17 on one machine; the last section, bytes per message, on 2026-12-21 (its line on 1.6.1 on 2026-12-22), and the sizes of scenario 6 on 2026-12-30 (lite-worker 1.7.1), on the same one, each with its own builds and runs. REPORTED tier: nothing here is a gate, and nothing here is a law. On another machine the ratios move; run it on yours.

Every ratio is printed here, also where lite-worker loses. The two reports these tables were cut from, word for word, with long frames, CPU per thread, GC events, refusals and the idle row:
[`results/mailbox-ab.md`](results/mailbox-ab.md) and [`results/compare.md`](results/compare.md). No measured number in a table is typed by hand. Scenario 6 is the output of `compare/size.mjs`, and the last section is cut from the log of a probe of its own.

| | |
|---|---|
| Engine | `Worker.js` sha256 `6e2f80b2` (commit 24cddcc, before the release), logs at commit 8eae805; the Safari and Chrome logs say c812a5f, with the same engine and harness sha, so they group with the others. The released 1.5.0 (`Worker.js` sha256 `9ee37b9a`) differs from it in one line only, the `VERSION` string (`Worker.js` line 16). Not measured again on a later build. 1.6.0 (commit aa3d5bc) changed the dispatch of a message. In a browser three arms go through it: `mb-transfer`, `lw-call` and, without COOP and COEP, `mb-auto`; in Node the bench brings its own dispatch. Their figures, and every ratio to `lw-call` in scenario 2, are this engine's. Scenario 6 and the last section name their own builds |
| Machine | Apple M4 Pro, 12 cores, Darwin 27.2.0, on mains power; load average 1.0 to 4.1 at the start and end of the runs; no other busy Node process |
| Hosts | Node 26.8.2, Chromium 151.0.7922.34 and Firefox 153.0 (the builds of Playwright, headless); Safari 27.2 and Google Chrome 159.0.8154.107 (by hand, not headless, the mailbox against `postMessage` only) |
| Not run | stock Firefox, any other machine, and the comparison with Comlink, ringbuf.js and sabcom in Safari and Chrome |
| Runs | timed cells: 3 full runs per host, 7 rounds each on Node and 5 in a browser, arms interleaved. Scenarios 3 to 5: 3 runs of each arm. Safari and Chrome: by hand, one browser after the other, 2026-12-17 22:32 to 23:08 UTC |
| Packages | comlink 4.4.2, ringbuf.js 0.4.0, sabcom 0.1.232: the latest on npm on that day |
| Harness | [`mailbox-ab/`](mailbox-ab/README.md) (sha `1d711a7b`) and [`compare/`](compare/README.md) (sha `6208a455`): how to run it, and the arms |
| sabcom | an [open issue](https://github.com/3axap4eHko/sabcom/issues/2) (2026-12-17) reports a wake-up that 0.1.232 can lose, seen as a write that times out. No write timed out in scenarios 1 and 2 here |
| Rules | fixed before the first of these runs, changes dated: [`mailbox-ab/PREREG.md`](mailbox-ab/PREREG.md), [`compare/PREREG.md`](compare/PREREG.md) |

How to read the tables of ratios:

- A range is the lowest and the highest of the three runs' medians.
- `+` the shared lane is ahead, `-` the other one is ahead, `=` no clear difference. A reading needs the whole range below 0.90 or above 1.10. `-` alone: not measured there.
- An A/A copy of the lane and a lane made slow on purpose ran in every round. A cell in which either read wrong would have no result; there was none.
- Arms: `mb-shared` and `mb-transfer` are the lane over shared memory and over messages (its fallback). `pm-clone` and `pm-transfer` post one message per record, `pm-clone-window` the same with a bound made of
  acknowledgements, `pm-batch` 256 records per message (16 of the full-size slab records). `rb` is ringbuf.js and `sab` is sabcom, one record at a time; `-batch` hands over 256 at once.
  `sab-sync` blocks the main thread in place of awaiting: Node allows that, a browser's page does not.
- Cells: F1 and F2 are records of 4 Int32 or 4 Float64 in a lane of 1,024. S64 and S1024 are slab lanes of 64 and 1,024 slots, 4K and 16K the size of a slot in KiB: `-8` sends 8 words in it,
  `-full` fills it and the consumer reads every word, `-full-light` fills it and the consumer reads 1 word of 16.
  SC is F1 with a consumer that needs about 2 us per record. FR is paced, 1,000 records every 4 ms.
- Nothing bounds `pm-clone`, `pm-transfer` and `pm-batch`: what the consumer has no time for waits in memory. The lane, ringbuf.js and sabcom hold the producer back.
- An unbounded arm's records/s mixes the time it is being sent to with the time after its producer stopped. That favours postMessage.
- In SC an unbounded producer has stopped long before the end, while a mailbox producer keeps trying again on FULL; its CPU includes that.
- A record on a mailbox lane is only valid inside the callback. A consumer that keeps it pays for a copy that a postMessage consumer does not pay for.
- The winner on full-size records can depend on how much of a record the consumer reads: every word in a "-full" cell, 1 word of 16 (one per 64 bytes) in the "-full-light" cell after it. Quote the two together, never one alone.
- In the "-light" cells 15 of 16 words of a record are written but not checked.
- Writing the payload, and in the "-full" cells reading it, is a large part of the cost of a full-size record, for every arm.
- pm-clone-window's producer polls for acknowledgements; its user would wake on them. In Firefox this understates the arm.
- MB in these tables is 1,048,576 bytes (MiB).
- Long frames of bounded arms include the harness's retry loop.
- records/s of a flat-out shared lane depends on how often its consumer runs dry: a slightly slower consumer can make the lane faster.
- The longest pause of the producer is the largest of a run's rounds, not their median. For an unbounded arm it includes the time after its cap.
- FR: a part of the CPU per record is the two 4 ms loops, which the idle row of the full report shows (108 to 115 ns per record due). Nothing is subtracted, so the ratios there are pulled towards 1.

## The mailbox against `postMessage`

Of the 60 pairs of a cell and a direction, by their primary metric: one record per message (`pm-clone`) is behind the shared lane in 52, level in 4 and ahead in 4.
Batches (`pm-batch`: 256 records per message, 16 of the full-size ones) are ahead of the lane in 48, level in 9 and behind in 3. Safari and Chrome, run by hand, are not in these counts. Safari 27.2, 14 pairs: `pm-clone` behind the lane in 11, level in 1, ahead in 2; `pm-batch` ahead in 10, level in 4, behind in 0; Google Chrome 159.0.8154.107, 14 pairs: `pm-clone` behind the lane in 12, level in 1, ahead in 1; `pm-batch` ahead in 13, level in 1, behind in 0.

### Node: records/s, as a ratio to mb-shared (above 1 = more records than the lane)

| Cell | mb-shared, records/s | pm-clone | pm-clone-window | pm-transfer | pm-batch | mb-transfer |
|---|---|---|---|---|---|---|
| F1, main -> worker | 29.4M .. 29.6M | 0.076 .. 0.083 + | - | 0.042 .. 0.048 + | 1.95 .. 1.95 - | 0.018 .. 0.019 + |
| F1, worker -> main | 29.3M .. 29.5M | 0.066 .. 0.067 + | - | 0.052 .. 0.053 + | 1.91 .. 1.93 - | 0.016 .. 0.016 + |
| F2, main -> worker | 29.3M .. 29.5M | 0.081 .. 0.086 + | - | 0.042 .. 0.047 + | 1.79 .. 1.81 - | 0.018 .. 0.019 + |
| F2, worker -> main | 29.0M .. 29.2M | 0.064 .. 0.068 + | - | 0.051 .. 0.053 + | 1.79 .. 1.85 - | 0.016 .. 0.016 + |
| S64-4K-8, main -> worker | 5.61M .. 5.65M | 0.40 .. 0.42 + | - | 0.21 .. 0.25 + | 8.45 .. 8.58 - | 0.090 .. 0.091 + |
| S64-4K-8, worker -> main | 5.56M .. 5.65M | 0.35 .. 0.35 + | - | 0.26 .. 0.27 + | 8.48 .. 8.60 - | 0.078 .. 0.080 + |
| S64-4K-full, main -> worker | 1.67M .. 1.67M | 0.56 .. 0.58 + | 0.62 .. 0.64 + | 0.48 .. 0.50 + | 1.35 .. 1.37 - | 0.21 .. 0.21 + |
| S64-4K-full-light, main -> worker | 1.30M .. 1.31M | 0.93 .. 0.99 = | 0.90 .. 0.91 = | 0.62 .. 0.63 + | 1.66 .. 1.69 - | 0.28 .. 0.28 + |
| S64-4K-full, worker -> main | 1.66M .. 1.67M | 0.51 .. 0.52 + | 0.56 .. 0.57 + | 0.53 .. 0.56 + | 1.34 .. 1.37 - | 0.22 .. 0.22 + |
| S64-4K-full-light, worker -> main | 1.31M .. 1.31M | 0.82 .. 0.87 + | 0.93 .. 0.97 = | 0.63 .. 0.64 + | 1.61 .. 1.69 - | 0.28 .. 0.28 + |
| S64-16K-8, main -> worker | 5.53M .. 5.57M | 0.42 .. 0.45 + | - | 0.23 .. 0.24 + | 8.63 .. 8.66 - | 0.090 .. 0.092 + |
| S64-16K-8, worker -> main | 5.53M .. 5.54M | 0.34 .. 0.35 + | - | 0.27 .. 0.27 + | 8.71 .. 8.76 - | 0.079 .. 0.081 + |
| S64-16K-full, main -> worker | 458K .. 459K | 0.77 .. 0.79 + | 0.98 .. 0.98 = | 0.92 .. 0.92 = | 1.49 .. 1.50 - | 0.40 .. 0.40 + |
| S64-16K-full-light, main -> worker | 317K .. 364K | 1.65 .. 1.92 - | 1.33 .. 1.57 - | 1.04 .. 1.23 = | 1.91 .. 2.20 - | 0.47 .. 0.54 + |
| S64-16K-full, worker -> main | 458K .. 459K | 0.74 .. 0.75 + | 0.92 .. 0.93 = | 0.92 .. 0.92 = | 1.31 .. 1.41 - | 0.41 .. 0.41 + |
| S64-16K-full-light, worker -> main | 369K .. 371K | 1.53 .. 1.58 - | 1.35 .. 1.37 - | 1.03 .. 1.04 = | 1.89 .. 1.92 - | 0.48 .. 0.48 + |
| S1024-4K-8, main -> worker | 26.3M .. 26.4M | 0.085 .. 0.090 + | - | 0.046 .. 0.055 + | 1.79 .. 1.83 - | 0.020 .. 0.020 + |
| S1024-4K-8, worker -> main | 25.9M .. 26.2M | 0.071 .. 0.072 + | - | 0.058 .. 0.059 + | 1.83 .. 1.85 - | 0.017 .. 0.017 + |
| S1024-4K-full, main -> worker | 1.67M .. 1.67M | 0.56 .. 0.57 + | 0.61 .. 0.62 + | 0.49 .. 0.50 + | 1.35 .. 1.37 - | 0.22 .. 0.22 + |
| S1024-4K-full-light, main -> worker | 1.30M .. 1.31M | 0.95 .. 1.00 = | 0.90 .. 0.94 = | 0.62 .. 0.63 + | 1.61 .. 1.69 - | 0.28 .. 0.28 + |
| S1024-4K-full, worker -> main | 1.62M .. 1.64M | 0.52 .. 0.53 + | 0.56 .. 0.57 + | 0.54 .. 0.57 + | 1.37 .. 1.39 - | 0.24 .. 0.24 + |
| S1024-4K-full-light, worker -> main | 1.25M .. 1.27M | 0.85 .. 0.88 + | 0.96 .. 0.97 = | 0.65 .. 0.67 + | 1.70 .. 1.76 - | 0.31 .. 0.31 + |
| S1024-16K-8, main -> worker | 22.0M .. 22.5M | 0.099 .. 0.11 + | - | 0.055 .. 0.060 + | 2.11 .. 2.16 - | 0.024 .. 0.024 + |
| S1024-16K-8, worker -> main | 22.1M .. 22.3M | 0.087 .. 0.089 + | - | 0.067 .. 0.070 + | 2.16 .. 2.18 - | 0.020 .. 0.020 + |
| S1024-16K-full, main -> worker | 456K .. 457K | 0.77 .. 0.80 + | 0.98 .. 0.99 = | 0.93 .. 0.93 = | 1.45 .. 1.51 - | 0.41 .. 0.41 + |
| S1024-16K-full-light, main -> worker | 360K .. 363K | 1.65 .. 1.66 - | 1.35 .. 1.37 - | 1.03 .. 1.07 = | 1.92 .. 1.97 - | 0.48 .. 0.49 + |
| S1024-16K-full, worker -> main | 456K .. 457K | 0.74 .. 0.76 + | 0.92 .. 0.93 = | 0.92 .. 0.93 = | 1.37 .. 1.45 - | 0.41 .. 0.42 + |
| S1024-16K-full-light, worker -> main | 363K .. 364K | 1.61 .. 1.65 - | 1.39 .. 1.40 - | 1.04 .. 1.07 = | 1.91 .. 1.96 - | 0.49 .. 0.49 + |
| SC, main -> worker | 459K .. 495K | 0.88 .. 0.93 = | - | 0.89 .. 0.94 = | 1.03 .. 1.11 = | 0.46 .. 0.48 + |
| SC, worker -> main | 468K .. 477K | 0.86 .. 0.87 + | - | 0.87 .. 0.87 + | 1.06 .. 1.09 = | 0.46 .. 0.47 + |

### Chromium: records/s, as a ratio to mb-shared (above 1 = more records than the lane)

| Cell | mb-shared, records/s | pm-clone | pm-clone-window | pm-transfer | pm-batch | mb-transfer |
|---|---|---|---|---|---|---|
| F1, main -> worker | 53.8M .. 55.3M | 0.017 .. 0.018 + | - | 0.014 .. 0.014 + | 1.93 .. 1.98 - | 0.0072 .. 0.0073 + |
| F1, worker -> main | 54.6M .. 56.9M | 0.013 .. 0.013 + | - | 0.011 .. 0.012 + | 1.81 .. 1.90 - | 0.0065 .. 0.0067 + |
| F2, main -> worker | 54.0M .. 55.3M | 0.018 .. 0.018 + | - | 0.014 .. 0.014 + | 1.67 .. 1.72 - | 0.0072 .. 0.0072 + |
| F2, worker -> main | 56.2M .. 56.6M | 0.013 .. 0.013 + | - | 0.011 .. 0.011 + | 1.55 .. 1.63 - | 0.0066 .. 0.0067 + |
| S64-4K-full, main -> worker | 1.68M .. 1.69M | 0.26 .. 0.27 + | 0.30 .. 0.30 + | 0.33 .. 0.34 + | 0.93 .. 1.05 = | 0.14 .. 0.14 + |
| S64-4K-full-light, main -> worker | 1.31M .. 1.32M | 0.39 .. 0.39 + | 0.46 .. 0.46 + | 0.47 .. 0.49 + | 1.20 .. 1.26 - | 0.18 .. 0.18 + |
| S64-4K-full, worker -> main | 1.68M .. 1.68M | 0.21 .. 0.22 + | 0.22 .. 0.23 + | 0.27 .. 0.28 + | 1.02 .. 1.08 = | 0.14 .. 0.14 + |
| S64-4K-full-light, worker -> main | 1.34M .. 1.37M | 0.30 .. 0.30 + | 0.31 .. 0.32 + | 0.39 .. 0.41 + | 1.17 .. 1.22 - | 0.17 .. 0.18 + |
| S64-16K-full, main -> worker | 366K .. 422K | 0.59 .. 0.63 + | 0.68 .. 0.72 + | 0.80 .. 0.89 + | 1.31 .. 1.39 - | 0.31 .. 0.35 + |
| S64-16K-full-light, main -> worker | 287K .. 346K | 0.92 .. 1.07 = | 0.81 .. 0.95 = | 0.89 .. 1.02 = | 1.62 .. 1.85 - | 0.35 .. 0.41 + |
| S64-16K-full, worker -> main | 430K .. 432K | 0.48 .. 0.49 + | 0.51 .. 0.52 + | 0.69 .. 0.71 + | 1.24 .. 1.34 - | 0.29 .. 0.29 + |
| S64-16K-full-light, worker -> main | 353K .. 358K | 0.73 .. 0.73 + | 0.76 .. 0.79 + | 0.76 .. 0.78 + | 1.51 .. 1.55 - | 0.33 .. 0.34 + |
| SC, main -> worker | 455K .. 456K | 0.72 .. 0.75 + | - | 0.70 .. 0.72 + | 1.12 .. 1.12 - | 0.44 .. 0.45 + |
| SC, worker -> main | 455K .. 455K | 0.64 .. 0.66 + | - | 0.62 .. 0.64 + | 1.12 .. 1.12 - | 0.44 .. 0.45 + |

### Firefox: records/s, as a ratio to mb-shared (above 1 = more records than the lane)

| Cell | mb-shared, records/s | pm-clone | pm-clone-window | pm-transfer | pm-batch | mb-transfer |
|---|---|---|---|---|---|---|
| F1, main -> worker | 36.6M .. 37.1M | 0.014 .. 0.014 + | - | 0.013 .. 0.013 + | 1.45 .. 1.48 - | 0.0038 .. 0.0039 + |
| F1, worker -> main | 35.9M .. 36.3M | 0.013 .. 0.013 + | - | 0.013 .. 0.013 + | 1.43 .. 1.44 - | 0.0038 .. 0.0039 + |
| F2, main -> worker | 28.5M .. 28.8M | 0.018 .. 0.018 + | - | 0.017 .. 0.017 + | 1.16 .. 1.17 - | 0.0049 .. 0.0052 + |
| F2, worker -> main | 27.5M .. 27.6M | 0.017 .. 0.017 + | - | 0.017 .. 0.017 + | 1.15 .. 1.18 - | 0.0050 .. 0.0051 + |
| S64-4K-full, main -> worker | 1.15M .. 1.18M | 0.24 .. 0.25 + | 0.22 .. 0.23 + | 0.27 .. 0.28 + | 0.85 .. 0.87 + | 0.091 .. 0.095 + |
| S64-4K-full-light, main -> worker | 1.47M .. 1.48M | 0.23 .. 0.24 + | 0.21 .. 0.22 + | 0.27 .. 0.27 + | 1.51 .. 1.54 - | 0.069 .. 0.072 + |
| S64-4K-full, worker -> main | 1.14M .. 1.15M | 0.24 .. 0.25 + | 0.20 .. 0.20 + | 0.29 .. 0.29 + | 0.91 .. 0.93 = | 0.092 .. 0.095 + |
| S64-4K-full-light, worker -> main | 1.45M .. 1.48M | 0.22 .. 0.23 + | 0.18 .. 0.19 + | 0.26 .. 0.27 + | 1.62 .. 1.72 - | 0.079 .. 0.081 + |
| S64-16K-full, main -> worker | 362K .. 365K | 0.38 .. 0.39 + | 0.39 .. 0.40 + | 0.50 .. 0.52 + | 0.82 .. 0.85 + | 0.20 .. 0.22 + |
| S64-16K-full-light, main -> worker | 376K .. 377K | 0.57 .. 0.59 + | 0.57 .. 0.62 + | 0.85 .. 0.88 + | 2.01 .. 2.12 - | 0.18 .. 0.19 + |
| S64-16K-full, worker -> main | 336K .. 362K | 0.39 .. 0.44 + | 0.34 .. 0.39 + | 0.51 .. 0.55 + | 0.87 .. 0.97 = | 0.21 .. 0.24 + |
| S64-16K-full-light, worker -> main | 371K .. 377K | 0.55 .. 0.58 + | 0.52 .. 0.53 + | 0.83 .. 0.88 + | 2.21 .. 2.44 - | 0.27 .. 0.28 + |
| SC, main -> worker | 451K .. 451K | 0.54 .. 0.54 + | - | 0.54 .. 0.54 + | 1.01 .. 1.02 = | 0.25 .. 0.25 + |
| SC, worker -> main | 451K .. 452K | 0.53 .. 0.53 + | - | 0.53 .. 0.53 + | 1.01 .. 1.01 = | 0.24 .. 0.24 + |

### Safari: records/s, as a ratio to mb-shared (above 1 = more records than the lane)

| Cell | mb-shared, records/s | pm-clone | pm-clone-window | pm-transfer | pm-batch | mb-transfer |
|---|---|---|---|---|---|---|
| F1, main -> worker | 26.6M .. 27.8M | 0.048 .. 0.049 + | - | 0.043 .. 0.045 + | 1.30 .. 1.39 - | 0.014 .. 0.015 + |
| F1, worker -> main | 52.8M .. 57.4M | 0.023 .. 0.026 + | - | 0.026 .. 0.030 + | 1.72 .. 1.84 - | 0.0095 .. 0.010 + |
| F2, main -> worker | 26.5M .. 26.6M | 0.049 .. 0.050 + | - | 0.044 .. 0.046 + | 1.28 .. 1.30 - | 0.015 .. 0.016 + |
| F2, worker -> main | 26.9M .. 30.3M | 0.043 .. 0.051 + | - | 0.049 .. 0.057 + | 1.95 .. 2.07 - | 0.018 .. 0.021 + |
| S64-4K-full, main -> worker | 1.56M .. 1.62M | 0.41 .. 0.42 + | 0.34 .. 0.35 + | 0.47 .. 0.50 + | 1.13 .. 1.27 - | 0.18 .. 0.18 + |
| S64-4K-full-light, main -> worker | 1.99M .. 2.05M | 0.47 .. 0.49 + | 0.37 .. 0.37 + | 0.48 .. 0.51 + | 1.93 .. 1.99 - | 0.15 .. 0.15 + |
| S64-4K-full, worker -> main | 784K .. 813K | 0.61 .. 0.64 + | 0.53 .. 0.54 + | 0.60 .. 0.66 + | 1.06 .. 1.11 = | 0.33 .. 0.35 + |
| S64-4K-full-light, worker -> main | 2.02M .. 2.18M | 0.45 .. 0.49 + | 0.34 .. 0.34 + | 0.49 .. 0.52 + | 1.61 .. 1.65 - | 0.13 .. 0.13 + |
| S64-16K-full, main -> worker | 568K .. 596K | 0.47 .. 0.50 + | 0.47 .. 0.48 + | 0.59 .. 0.63 + | 0.95 .. 1.01 = | 0.31 .. 0.33 + |
| S64-16K-full-light, main -> worker | 458K .. 476K | 1.25 .. 1.29 - | 1.06 .. 1.08 = | 1.30 .. 1.36 - | 3.67 .. 3.97 - | 0.35 .. 0.36 + |
| S64-16K-full, worker -> main | 212K .. 221K | 0.83 .. 0.86 + | 0.75 .. 0.78 + | 0.84 .. 0.88 + | 1.03 .. 1.10 = | 0.61 .. 0.63 + |
| S64-16K-full-light, worker -> main | 488K .. 504K | 1.17 .. 1.21 - | 1.06 .. 1.12 = | 0.79 .. 0.80 + | 2.20 .. 2.22 - | 0.28 .. 0.30 + |
| SC, main -> worker | 365K .. 367K | 1.00 .. 1.01 = | - | 1.00 .. 1.01 = | 1.38 .. 1.39 - | 0.41 .. 0.41 + |
| SC, worker -> main | 452K .. 467K | 0.73 .. 0.74 + | - | 0.78 .. 0.78 + | 1.08 .. 1.12 = | 0.55 .. 0.55 + |

### Chrome: records/s, as a ratio to mb-shared (above 1 = more records than the lane)

| Cell | mb-shared, records/s | pm-clone | pm-clone-window | pm-transfer | pm-batch | mb-transfer |
|---|---|---|---|---|---|---|
| F1, main -> worker | 53.0M .. 53.2M | 0.017 .. 0.017 + | - | 0.013 .. 0.014 + | 1.94 .. 1.96 - | 0.0068 .. 0.0069 + |
| F1, worker -> main | 54.8M .. 56.2M | 0.010 .. 0.011 + | - | 0.010 .. 0.011 + | 1.70 .. 1.78 - | 0.0060 .. 0.0062 + |
| F2, main -> worker | 54.1M .. 54.5M | 0.016 .. 0.017 + | - | 0.013 .. 0.013 + | 1.75 .. 1.76 - | 0.0066 .. 0.0068 + |
| F2, worker -> main | 55.6M .. 56.5M | 0.011 .. 0.011 + | - | 0.011 .. 0.011 + | 1.42 .. 1.57 - | 0.0060 .. 0.0062 + |
| S64-4K-full, main -> worker | 1.42M .. 1.42M | 0.30 .. 0.31 + | 0.34 .. 0.35 + | 0.35 .. 0.37 + | 1.30 .. 1.32 - | 0.16 .. 0.16 + |
| S64-4K-full-light, main -> worker | 1.13M .. 1.15M | 0.45 .. 0.46 + | 0.50 .. 0.51 + | 0.55 .. 0.59 + | 1.40 .. 1.45 - | 0.20 .. 0.20 + |
| S64-4K-full, worker -> main | 1.42M .. 1.42M | 0.25 .. 0.26 + | 0.25 .. 0.25 + | 0.31 .. 0.32 + | 0.78 .. 1.16 = | 0.15 .. 0.16 + |
| S64-4K-full-light, worker -> main | 1.11M .. 1.12M | 0.37 .. 0.38 + | 0.35 .. 0.37 + | 0.45 .. 0.46 + | 1.33 .. 1.37 - | 0.19 .. 0.20 + |
| S64-16K-full, main -> worker | 336K .. 338K | 0.62 .. 0.68 + | 0.71 .. 0.73 + | 0.93 .. 0.95 = | 1.68 .. 1.73 - | 0.35 .. 0.36 + |
| S64-16K-full-light, main -> worker | 278K .. 281K | 1.12 .. 1.13 - | 0.96 .. 0.99 = | 1.15 .. 1.35 - | 1.88 .. 2.04 - | 0.41 .. 0.42 + |
| S64-16K-full, worker -> main | 341K .. 344K | 0.57 .. 0.58 + | 0.59 .. 0.61 + | 0.80 .. 0.82 + | 1.16 .. 1.64 - | 0.33 .. 0.34 + |
| S64-16K-full-light, worker -> main | 284K .. 288K | 0.88 .. 0.91 = | 0.92 .. 0.98 = | 0.88 .. 0.92 = | 1.67 .. 1.71 - | 0.40 .. 0.40 + |
| SC, main -> worker | 456K .. 456K | 0.70 .. 0.72 + | - | 0.68 .. 0.69 + | 1.11 .. 1.12 - | 0.43 .. 0.43 + |
| SC, worker -> main | 446K .. 448K | 0.60 .. 0.61 + | - | 0.59 .. 0.61 + | 1.13 .. 1.14 - | 0.41 .. 0.42 + |

FR is paced and has no ratio in records/s: every arm of this part (sabcom is not one: see scenario 1, FR) kept up with the offered 250,000 records/s on every host, and in all four browsers no arm had a long frame there.

### Node: CPU per record of the whole process, as a ratio to mb-shared (below 1 = less CPU than the lane)

| Cell | mb-shared | pm-clone | pm-clone-window | pm-transfer | pm-batch | mb-transfer |
|---|---|---|---|---|---|---|
| F1, main -> worker | 53.2 ns .. 53.4 ns | 13.46 .. 14.44 + | - | 26.16 .. 28.53 + | 0.28 .. 0.29 - | 72.81 .. 73.81 + |
| F1, worker -> main | 53.8 ns .. 54.1 ns | 14.66 .. 15.07 + | - | 24.45 .. 25.13 + | 0.30 .. 0.30 - | 84.56 .. 85.59 + |
| F2, main -> worker | 54.2 ns .. 54.6 ns | 12.94 .. 13.79 + | - | 26.15 .. 27.99 + | 0.33 .. 0.33 - | 71.64 .. 71.96 + |
| F2, worker -> main | 54.9 ns .. 55.4 ns | 14.63 .. 15.29 + | - | 24.10 .. 24.47 + | 0.33 .. 0.34 - | 82.51 .. 83.09 + |
| S64-4K-8, main -> worker | 140 ns .. 141 ns | 5.31 .. 5.48 + | - | 10.21 .. 11.08 + | 0.16 .. 0.16 - | 29.73 .. 30.20 + |
| S64-4K-8, worker -> main | 143 ns .. 147 ns | 5.59 .. 5.63 + | - | 9.00 .. 9.54 + | 0.15 .. 0.16 - | 32.76 .. 33.64 + |
| S64-4K-full, main -> worker | 1.30 us .. 1.31 us | 1.49 .. 1.54 + | 1.39 .. 1.44 + | 1.84 .. 1.85 + | 0.84 .. 0.85 - | 4.34 .. 4.39 + |
| S64-4K-full-light, main -> worker | 1.49 us .. 1.52 us | 1.07 .. 1.15 = | 1.14 .. 1.15 + | 1.52 .. 1.54 + | 0.63 .. 0.64 - | 3.46 .. 3.54 + |
| S64-4K-full, worker -> main | 1.33 us .. 1.34 us | 1.53 .. 1.57 + | 1.46 .. 1.51 + | 1.70 .. 1.79 + | 0.82 .. 0.83 - | 4.25 .. 4.31 + |
| S64-4K-full-light, worker -> main | 1.48 us .. 1.51 us | 1.16 .. 1.19 + | 1.11 .. 1.14 + | 1.55 .. 1.57 + | 0.63 .. 0.64 - | 3.55 .. 3.57 + |
| S64-16K-8, main -> worker | 139 ns .. 141 ns | 5.00 .. 5.45 + | - | 10.46 .. 10.82 + | 0.16 .. 0.16 - | 29.66 .. 30.52 + |
| S64-16K-8, worker -> main | 140 ns .. 142 ns | 5.75 .. 5.84 + | - | 9.53 .. 9.57 + | 0.16 .. 0.16 - | 33.44 .. 33.82 + |
| S64-16K-full, main -> worker | 4.65 us .. 4.68 us | 1.21 .. 1.21 + | 1.05 .. 1.06 = | 1.04 .. 1.05 = | 0.79 .. 0.79 - | 2.23 .. 2.24 + |
| S64-16K-full-light, main -> worker | 4.88 us .. 5.73 us | 0.77 .. 0.89 - | 0.79 .. 0.93 = | 0.81 .. 0.99 = | 0.54 .. 0.64 - | 1.84 .. 2.13 + |
| S64-16K-full, worker -> main | 4.79 us .. 4.80 us | 1.16 .. 1.18 + | 1.03 .. 1.04 = | 1.06 .. 1.06 = | 0.79 .. 0.81 - | 2.16 .. 2.19 + |
| S64-16K-full-light, worker -> main | 4.82 us .. 4.88 us | 0.88 .. 0.90 - | 0.90 .. 0.91 = | 1.02 .. 1.03 = | 0.62 .. 0.63 - | 2.11 .. 2.13 + |
| S1024-4K-8, main -> worker | 61.7 ns .. 63.9 ns | 11.75 .. 12.25 + | - | 22.29 .. 24.38 + | 0.35 .. 0.36 - | 63.63 .. 65.36 + |
| S1024-4K-8, worker -> main | 63.1 ns .. 63.8 ns | 13.00 .. 13.64 + | - | 21.04 .. 21.30 + | 0.35 .. 0.36 - | 74.85 .. 75.01 + |
| S1024-4K-full, main -> worker | 1.24 us .. 1.24 us | 1.57 .. 1.59 + | 1.50 .. 1.52 + | 1.92 .. 1.93 + | 0.87 .. 0.88 - | 4.29 .. 4.34 + |
| S1024-4K-full-light, main -> worker | 1.41 us .. 1.42 us | 1.16 .. 1.20 + | 1.20 .. 1.23 + | 1.63 .. 1.66 + | 0.66 .. 0.69 - | 3.61 .. 3.66 + |
| S1024-4K-full, worker -> main | 1.34 us .. 1.35 us | 1.54 .. 1.56 + | 1.46 .. 1.49 + | 1.71 .. 1.76 + | 0.81 .. 0.82 - | 3.96 .. 4.01 + |
| S1024-4K-full-light, worker -> main | 1.52 us .. 1.53 us | 1.16 .. 1.19 + | 1.12 .. 1.13 + | 1.52 .. 1.59 + | 0.61 .. 0.63 - | 3.28 .. 3.34 + |
| S1024-16K-8, main -> worker | 73.1 ns .. 74.8 ns | 9.62 .. 10.77 + | - | 19.24 .. 20.51 + | 0.30 .. 0.31 - | 53.78 .. 55.52 + |
| S1024-16K-8, worker -> main | 75.1 ns .. 75.9 ns | 10.65 .. 11.01 + | - | 17.62 .. 18.04 + | 0.30 .. 0.30 - | 63.06 .. 63.76 + |
| S1024-16K-full, main -> worker | 4.65 us .. 4.65 us | 1.20 .. 1.23 + | 1.05 .. 1.06 = | 1.04 .. 1.06 = | 0.77 .. 0.80 - | 2.21 .. 2.22 + |
| S1024-16K-full-light, main -> worker | 4.87 us .. 4.92 us | 0.88 .. 0.91 = | 0.92 .. 0.94 = | 0.96 .. 0.99 = | 0.62 .. 0.63 - | 2.09 .. 2.13 + |
| S1024-16K-full, worker -> main | 4.67 us .. 4.69 us | 1.19 .. 1.22 + | 1.07 .. 1.07 = | 1.08 .. 1.09 = | 0.79 .. 0.82 - | 2.20 .. 2.25 + |
| S1024-16K-full-light, worker -> main | 4.84 us .. 4.90 us | 0.86 .. 0.89 - | 0.89 .. 0.91 = | 1.00 .. 1.04 = | 0.62 .. 0.63 - | 2.11 .. 2.13 + |
| SC, main -> worker | 2.47 us .. 2.61 us | 1.01 .. 1.05 = | - | 1.11 .. 1.15 + | 0.77 .. 0.81 - | 3.31 .. 3.47 + |
| SC, worker -> main | 2.56 us .. 2.61 us | 1.04 .. 1.07 = | - | 1.15 .. 1.16 + | 0.77 .. 0.79 - | 3.33 .. 3.40 + |
| FR, main -> worker | 351 ns .. 358 ns | 5.02 .. 5.27 + | - | 7.48 .. 7.70 + | 1.20 .. 1.25 + | 8.24 .. 8.41 + |
| FR, worker -> main | 353 ns .. 356 ns | 5.12 .. 5.16 + | - | 7.28 .. 7.49 + | 1.03 .. 1.06 = | 8.46 .. 8.95 + |

### Pauses of a producer above 50 ms

The longest time a producer made no progress, for every arm and cell of this part in which it passed 50 ms. For an arm without a bound it includes the time after its cap (1 GiB or 1,048,576 records). In 2,027 of the 2,037 single runs above 50 ms it is only that; the other 10 are 9 `pm-batch` in Firefox, 1 `pm-transfer` in Safari.

| Host | Cell | Arm | Longest pause, worst round |
|---|---|---|---|
| Chromium | S64-4K-full, main -> worker | pm-batch | 145.2 ms .. 155.1 ms |
| Chromium | S64-4K-full-light, main -> worker | pm-batch | 131.6 ms .. 141.0 ms |
| Chromium | S64-4K-full, worker -> main | pm-batch | 146.0 ms .. 153.4 ms |
| Chromium | S64-4K-full-light, worker -> main | pm-batch | 133.6 ms .. 141.0 ms |
| Chromium | S64-16K-full, main -> worker | pm-clone | 131.4 ms .. 137.7 ms |
| Chromium | S64-16K-full, main -> worker | pm-transfer | 93.9 ms .. 100.4 ms |
| Chromium | S64-16K-full, main -> worker | pm-batch | 181.1 ms .. 186.7 ms |
| Chromium | S64-16K-full-light, main -> worker | pm-clone | 127.3 ms .. 131.2 ms |
| Chromium | S64-16K-full-light, main -> worker | pm-transfer | 72.7 ms .. 82.8 ms |
| Chromium | S64-16K-full-light, main -> worker | pm-batch | 176.4 ms .. 179.8 ms |
| Chromium | S64-16K-full, worker -> main | pm-clone | 134.5 ms .. 139.7 ms |
| Chromium | S64-16K-full, worker -> main | pm-transfer | 80.7 ms .. 87.3 ms |
| Chromium | S64-16K-full, worker -> main | pm-batch | 183.3 ms .. 188.1 ms |
| Chromium | S64-16K-full-light, worker -> main | pm-clone | 131.3 ms .. 138.7 ms |
| Chromium | S64-16K-full-light, worker -> main | pm-transfer | 57.1 ms .. 60.6 ms |
| Chromium | S64-16K-full-light, worker -> main | pm-batch | 176.8 ms .. 178.7 ms |
| Chromium | SC, main -> worker | pm-batch | 288.1 ms .. 288.4 ms |
| Chromium | SC, worker -> main | pm-batch | 288.5 ms .. 288.9 ms |
| Firefox | F2, worker -> main | pm-batch | 44.8 ms .. 57.0 ms |
| Firefox | S64-4K-full, main -> worker | pm-batch | 192.8 ms .. 195.7 ms |
| Firefox | S64-4K-full-light, main -> worker | pm-batch | 189.3 ms .. 189.9 ms |
| Firefox | S64-4K-full, worker -> main | pm-batch | 124.1 ms .. 126.0 ms |
| Firefox | S64-4K-full-light, worker -> main | pm-batch | 196.2 ms .. 201.0 ms |
| Firefox | S64-16K-full, main -> worker | pm-clone | 160.1 ms .. 165.6 ms |
| Firefox | S64-16K-full, main -> worker | pm-transfer | 172.7 ms .. 174.5 ms |
| Firefox | S64-16K-full, main -> worker | pm-batch | 222.6 ms .. 224.8 ms |
| Firefox | S64-16K-full-light, main -> worker | pm-clone | 156.5 ms .. 160.8 ms |
| Firefox | S64-16K-full-light, main -> worker | pm-transfer | 175.4 ms .. 176.6 ms |
| Firefox | S64-16K-full-light, main -> worker | pm-batch | 222.9 ms .. 235.5 ms |
| Firefox | S64-16K-full, worker -> main | pm-batch | 225.7 ms .. 231.2 ms |
| Firefox | S64-16K-full-light, worker -> main | pm-transfer | 109.9 ms .. 114.1 ms |
| Firefox | S64-16K-full-light, worker -> main | pm-batch | 223.9 ms .. 227.1 ms |
| Firefox | SC, main -> worker | pm-batch | 284.5 ms .. 285.1 ms |
| Firefox | SC, worker -> main | pm-batch | 283.0 ms .. 283.4 ms |
| Node | S64-4K-full, main -> worker | pm-clone | 102.4 ms .. 105.6 ms |
| Node | S64-4K-full, main -> worker | pm-batch | 182.0 ms .. 183.6 ms |
| Node | S64-4K-full-light, main -> worker | pm-clone | 104.8 ms .. 110.2 ms |
| Node | S64-4K-full-light, main -> worker | pm-batch | 175.4 ms .. 178.2 ms |
| Node | S64-4K-full, worker -> main | pm-clone | 99.6 ms .. 102.1 ms |
| Node | S64-4K-full, worker -> main | pm-batch | 181.5 ms .. 182.0 ms |
| Node | S64-4K-full-light, worker -> main | pm-clone | 102.3 ms .. 108.6 ms |
| Node | S64-4K-full-light, worker -> main | pm-batch | 175.1 ms .. 177.5 ms |
| Node | S64-16K-full, main -> worker | pm-clone | 171.0 ms .. 173.0 ms |
| Node | S64-16K-full, main -> worker | pm-transfer | 143.6 ms .. 152.0 ms |
| Node | S64-16K-full, main -> worker | pm-batch | 204.0 ms .. 207.4 ms |
| Node | S64-16K-full-light, main -> worker | pm-clone | 187.4 ms .. 188.6 ms |
| Node | S64-16K-full-light, main -> worker | pm-transfer | 128.7 ms .. 131.1 ms |
| Node | S64-16K-full-light, main -> worker | pm-batch | 203.0 ms .. 204.7 ms |
| Node | S64-16K-full, worker -> main | pm-clone | 171.1 ms .. 173.2 ms |
| Node | S64-16K-full, worker -> main | pm-transfer | 143.8 ms .. 151.5 ms |
| Node | S64-16K-full, worker -> main | pm-batch | 204.7 ms .. 206.1 ms |
| Node | S64-16K-full-light, worker -> main | pm-clone | 189.1 ms .. 191.6 ms |
| Node | S64-16K-full-light, worker -> main | pm-transfer | 127.3 ms .. 130.8 ms |
| Node | S64-16K-full-light, worker -> main | pm-batch | 203.5 ms .. 205.1 ms |
| Node | S1024-4K-full, main -> worker | pm-clone | 101.0 ms .. 104.3 ms |
| Node | S1024-4K-full, main -> worker | pm-batch | 182.1 ms .. 184.8 ms |
| Node | S1024-4K-full-light, main -> worker | pm-clone | 104.4 ms .. 109.4 ms |
| Node | S1024-4K-full-light, main -> worker | pm-batch | 175.3 ms .. 177.3 ms |
| Node | S1024-4K-full, worker -> main | pm-clone | 98.0 ms .. 104.3 ms |
| Node | S1024-4K-full, worker -> main | pm-batch | 181.6 ms .. 184.0 ms |
| Node | S1024-4K-full-light, worker -> main | pm-clone | 99.3 ms .. 101.5 ms |
| Node | S1024-4K-full-light, worker -> main | pm-batch | 175.4 ms .. 176.7 ms |
| Node | S1024-16K-full, main -> worker | pm-clone | 170.9 ms .. 172.0 ms |
| Node | S1024-16K-full, main -> worker | pm-transfer | 144.4 ms .. 148.7 ms |
| Node | S1024-16K-full, main -> worker | pm-batch | 203.7 ms .. 205.2 ms |
| Node | S1024-16K-full-light, main -> worker | pm-clone | 187.4 ms .. 189.2 ms |
| Node | S1024-16K-full-light, main -> worker | pm-transfer | 127.1 ms .. 129.9 ms |
| Node | S1024-16K-full-light, main -> worker | pm-batch | 203.6 ms .. 205.0 ms |
| Node | S1024-16K-full, worker -> main | pm-clone | 170.0 ms .. 172.1 ms |
| Node | S1024-16K-full, worker -> main | pm-transfer | 143.4 ms .. 146.9 ms |
| Node | S1024-16K-full, worker -> main | pm-batch | 203.8 ms .. 206.6 ms |
| Node | S1024-16K-full-light, worker -> main | pm-clone | 187.9 ms .. 190.2 ms |
| Node | S1024-16K-full-light, worker -> main | pm-transfer | 126.9 ms .. 129.6 ms |
| Node | S1024-16K-full-light, worker -> main | pm-batch | 203.0 ms .. 204.9 ms |
| Node | SC, main -> worker | pm-clone | 74.5 ms .. 96.0 ms |
| Node | SC, main -> worker | pm-batch | 280.0 ms .. 280.0 ms |
| Node | SC, worker -> main | pm-clone | 94.5 ms .. 97.2 ms |
| Node | SC, worker -> main | pm-batch | 279.7 ms .. 280.0 ms |
| Safari | S64-4K-full, main -> worker | pm-clone | 124.9 ms .. 130.8 ms |
| Safari | S64-4K-full, main -> worker | pm-transfer | 45.3 ms .. 53.9 ms |
| Safari | S64-4K-full, main -> worker | pm-batch | 212.4 ms .. 214.6 ms |
| Safari | S64-4K-full-light, main -> worker | pm-clone | 133.5 ms .. 137.4 ms |
| Safari | S64-4K-full-light, main -> worker | pm-transfer | 51.2 ms .. 64.1 ms |
| Safari | S64-4K-full-light, main -> worker | pm-batch | 240.2 ms .. 241.9 ms |
| Safari | S64-4K-full, worker -> main | pm-clone | 138.2 ms .. 145.6 ms |
| Safari | S64-4K-full, worker -> main | pm-transfer | 54.9 ms .. 73.2 ms |
| Safari | S64-4K-full, worker -> main | pm-batch | 202.2 ms .. 215.2 ms |
| Safari | S64-4K-full-light, worker -> main | pm-clone | 148.1 ms .. 150.7 ms |
| Safari | S64-4K-full-light, worker -> main | pm-transfer | 82.4 ms .. 85.8 ms |
| Safari | S64-4K-full-light, worker -> main | pm-batch | 206.7 ms .. 208.5 ms |
| Safari | S64-16K-full, main -> worker | pm-clone | 209.4 ms .. 211.7 ms |
| Safari | S64-16K-full, main -> worker | pm-transfer | 178.8 ms .. 181.6 ms |
| Safari | S64-16K-full, main -> worker | pm-batch | 237.4 ms .. 238.3 ms |
| Safari | S64-16K-full-light, main -> worker | pm-clone | 224.2 ms .. 225.2 ms |
| Safari | S64-16K-full-light, main -> worker | pm-transfer | 193.2 ms .. 204.4 ms |
| Safari | S64-16K-full-light, main -> worker | pm-batch | 260.2 ms .. 261.5 ms |
| Safari | S64-16K-full, worker -> main | pm-clone | 218.1 ms .. 222.2 ms |
| Safari | S64-16K-full, worker -> main | pm-transfer | 186.4 ms .. 186.9 ms |
| Safari | S64-16K-full, worker -> main | pm-batch | 225.6 ms .. 228.2 ms |
| Safari | S64-16K-full-light, worker -> main | pm-clone | 227.0 ms .. 230.2 ms |
| Safari | S64-16K-full-light, worker -> main | pm-transfer | 135.7 ms .. 146.7 ms |
| Safari | S64-16K-full-light, worker -> main | pm-batch | 231.2 ms .. 233.9 ms |
| Safari | SC, main -> worker | pm-batch | 269.4 ms .. 271.4 ms |
| Safari | SC, worker -> main | pm-clone | 44.3 ms .. 54.1 ms |
| Safari | SC, worker -> main | pm-batch | 288.3 ms .. 289.3 ms |
| Chrome | S64-4K-full, main -> worker | pm-batch | 158.1 ms .. 159.7 ms |
| Chrome | S64-4K-full-light, main -> worker | pm-batch | 138.4 ms .. 170.4 ms |
| Chrome | S64-4K-full, worker -> main | pm-batch | 139.2 ms .. 148.7 ms |
| Chrome | S64-4K-full-light, worker -> main | pm-batch | 122.6 ms .. 134.5 ms |
| Chrome | S64-16K-full, main -> worker | pm-clone | 126.5 ms .. 132.5 ms |
| Chrome | S64-16K-full, main -> worker | pm-transfer | 95.4 ms .. 107.0 ms |
| Chrome | S64-16K-full, main -> worker | pm-batch | 185.5 ms .. 191.7 ms |
| Chrome | S64-16K-full-light, main -> worker | pm-clone | 135.2 ms .. 138.3 ms |
| Chrome | S64-16K-full-light, main -> worker | pm-transfer | 124.5 ms .. 126.8 ms |
| Chrome | S64-16K-full-light, main -> worker | pm-batch | 200.9 ms .. 204.3 ms |
| Chrome | S64-16K-full, worker -> main | pm-clone | 119.0 ms .. 128.6 ms |
| Chrome | S64-16K-full, worker -> main | pm-transfer | 70.0 ms .. 78.8 ms |
| Chrome | S64-16K-full, worker -> main | pm-batch | 178.2 ms .. 183.7 ms |
| Chrome | S64-16K-full-light, worker -> main | pm-clone | 123.2 ms .. 125.3 ms |
| Chrome | S64-16K-full-light, worker -> main | pm-transfer | 42.3 ms .. 54.0 ms |
| Chrome | S64-16K-full-light, worker -> main | pm-batch | 164.5 ms .. 171.2 ms |
| Chrome | SC, main -> worker | pm-batch | 288.7 ms .. 288.9 ms |
| Chrome | SC, worker -> main | pm-batch | 288.4 ms .. 288.5 ms |

### A slot of a power of two against the same slot + 128 bytes (Node)

Only small records in a lane of 1,024 slots of 16 KiB gain: there `slotWords` of 4,128 in place of 4,096 is worth trying.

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

## Beside Comlink, ringbuf.js and sabcom

### 1. A steady stream of small records

#### Node: records/s, as a ratio to mb-shared

| Cell | mb-shared, records/s | pm-clone | pm-batch | rb | rb-batch | sab | sab-batch | sab-sync | sab-sync-batch | mb-transfer | comlink |
|---|---|---|---|---|---|---|---|---|---|---|---|
| F1, main -> worker | 29.5M .. 29.8M | 0.078 .. 0.085 + | 1.93 .. 1.94 - | 0.73 .. 0.75 + | 2.03 .. 2.06 - | 0.092 .. 0.093 + | 1.53 .. 1.54 - | 0.26 .. 0.26 + | 1.90 .. 1.92 - | 0.018 .. 0.019 + | not its job |
| F1, worker -> main | 29.3M .. 29.5M | 0.063 .. 0.065 + | 1.93 .. 1.94 - | 0.74 .. 0.76 + | 2.06 .. 2.07 - | 0.086 .. 0.087 + | 1.78 .. 1.80 - | - | - | 0.015 .. 0.016 + | not its job |

#### Chromium: records/s, as a ratio to mb-shared

| Cell | mb-shared, records/s | pm-clone | pm-batch | rb | rb-batch | sab | sab-batch | mb-transfer | comlink |
|---|---|---|---|---|---|---|---|---|---|
| F1, main -> worker | 55.0M .. 55.7M | 0.017 .. 0.018 + | 1.89 .. 1.94 - | 0.47 .. 0.48 + | 2.90 .. 2.94 - | 0.057 .. 0.059 + | 1.45 .. 1.48 - | 0.0072 .. 0.0074 + | not its job |
| F1, worker -> main | 56.9M .. 57.6M | 0.012 .. 0.013 + | 1.77 .. 1.83 - | 0.45 .. 0.47 + | 2.41 .. 2.97 - | 0.048 .. 0.050 + | 2.27 .. 2.31 - | 0.0064 .. 0.0065 + | not its job |

#### Firefox: records/s, as a ratio to mb-shared

| Cell | mb-shared, records/s | pm-clone | pm-batch | rb | rb-batch | sab | sab-batch | mb-transfer | comlink |
|---|---|---|---|---|---|---|---|---|---|
| F1, main -> worker | 36.8M .. 37.3M | 0.014 .. 0.014 + | 1.45 .. 1.47 - | 0.60 .. 0.61 + | 2.20 .. 2.23 - | 0.0025 .. 0.0026 + | 0.47 .. 0.48 + | 0.0039 .. 0.0039 + | not its job |
| F1, worker -> main | 36.5M .. 36.8M | 0.013 .. 0.013 + | 1.45 .. 1.46 - | 0.62 .. 0.64 + | 2.21 .. 2.23 - | 0.0027 .. 0.0028 + | 0.49 .. 0.50 + | 0.0038 .. 0.0039 + | not its job |

#### Node: CPU per record of the whole process, as a ratio to mb-shared (below 1 = less CPU than the lane)

| Cell | mb-shared | pm-clone | pm-batch | rb | rb-batch | sab | sab-batch | sab-sync | sab-sync-batch | mb-transfer | comlink |
|---|---|---|---|---|---|---|---|---|---|---|---|
| F1, main -> worker | 52.9 ns .. 53.4 ns | 13.09 .. 14.17 + | 0.29 .. 0.29 - | 0.98 .. 1.00 = | 0.25 .. 0.25 - | 12.42 .. 12.46 + | 0.41 .. 0.42 - | 4.77 .. 4.81 + | 0.28 .. 0.29 - | 72.63 .. 73.86 + | not its job |
| F1, worker -> main | 54.0 ns .. 54.7 ns | 15.06 .. 15.49 + | 0.30 .. 0.30 - | 0.95 .. 1.07 = | 0.24 .. 0.25 - | 12.94 .. 13.23 + | 0.34 .. 0.35 - | - | - | 84.48 .. 85.49 + | not its job |
| FR, main -> worker | 354 ns .. 368 ns | 4.76 .. 4.95 + | 1.06 .. 1.22 = | 1.29 .. 1.38 + | 1.03 .. 1.08 = | 5.18 .. 5.28 + | 1.13 .. 1.21 + | 3.15 .. 3.38 + | 0.79 .. 0.80 - | 8.19 .. 8.60 + | not its job |
| FR, worker -> main | 357 ns .. 363 ns | 4.90 .. 5.02 + | 0.97 .. 0.99 = | 1.29 .. 1.34 + | 1.03 .. 1.06 = | 5.05 .. 5.14 + | 0.91 .. 0.94 = | - | - | 8.38 .. 8.55 + | not its job |

No arm paused for more than 50 ms in this scenario.

#### FR, the paced cell, in the browsers

Every arm delivered what was due in time and had no long frame, except these:

| Host | Cell | Arm | records/s | At the offered rate | Long frames per run | Longest frame gap |
|---|---|---|---|---|---|---|
| Firefox | FR, main -> worker | sab | 87.2K .. 88.7K | did not keep up (37.2% of the records due were there in time) | 4 .. 4 | 491.7 ms .. 520.5 ms |
| Firefox | FR, worker -> main | sab | 100K .. 101K | did not keep up (44% of the records due were there in time) | 2 .. 3 | 51.0 ms .. 61.0 ms |

Read with the tables of scenario 1:

- ringbuf.js has no wake-up, so rb's consumer polls: its CPU per record includes empty polls, and its user pays them while nothing arrives.
- A mailbox lane has no batch push: rb-batch and sab-batch have no counterpart on it.
- Where sabcom's error is a "Write timeout": a known possible cause is a wake-up that sabcom 0.1.232 can lose (a writer then waits on a ring that is already empty); a reader that stopped gives the same text.
- In FR rb's consumer pops in the application's own 4 ms loop, as the mailbox drains there; sabcom's consumer wakes by itself in both cells, as its API does.
- sab-sync and sab-sync-batch call writeSync() on the main thread. Node allows that; a browser's main thread can only use sab and sab-batch.
- Bytes per record contain the harness's own loop and V8's warm-up, in every arm.
- "Lossless" is said of a mailbox lane only, and holds while both ends live: at an abrupt end of the consumer up to CAP records per path, 2 x CAP around a switch to messages, can be accepted and never delivered; what was delivered is always a prefix.
- A scenario that is not what a library is made for is no defeat of that library.

#### Node: garbage and memory, no ratio and no reading

The harness's own loop is in every number; compare large differences only. The consumer of a lane allocates when it waits (`watch()`), not per record.

| F1, main -> worker | mb-shared | pm-clone | pm-batch | rb | rb-batch | sab | sab-batch | sab-sync | sab-sync-batch | mb-transfer |
|---|---|---|---|---|---|---|---|---|---|---|
| bytes allocated per record, producer | 2.8 B .. 2.8 B | 15.7 B .. 20.3 B | 2.8 B .. 2.8 B | 3.2 B .. 3.7 B | 1.4 B .. 1.5 B | 2282.2 B .. 2389.1 B | 12.5 B .. 13.1 B | 116.4 B .. 122.9 B | 2.2 B .. 2.3 B | 915.5 B .. 937.1 B |
| bytes allocated per record, consumer | 15.8 B .. 16.1 B | 353.4 B .. 356.5 B | 2.6 B .. 2.6 B | 3.7 B .. 3.8 B | 1.4 B .. 1.5 B | 123.8 B .. 125.6 B | 1.5 B .. 1.6 B | 114.0 B .. 115.1 B | 1.4 B .. 1.4 B | 987.1 B .. 987.6 B |
| largest backlog, records | 1024 .. 1024 | 367616 .. 553728 | 23552 .. 25344 | 1024 .. 1024 | 1536 .. 1536 | 256 .. 256 | 2048 .. 2048 | 256 .. 256 | 1792 .. 2048 | 1024 .. 1024 |
| growth of peak memory | 12.6 MB .. 12.8 MB | 122.2 MB .. 167.1 MB | 25.1 MB .. 27.0 MB | 8.9 MB .. 9.0 MB | 8.8 MB .. 8.9 MB | 15.5 MB .. 15.9 MB | 15.5 MB .. 16.3 MB | 9.1 MB .. 11.7 MB | 14.7 MB .. 15.4 MB | 14.7 MB .. 15.3 MB |

| F1, worker -> main | mb-shared | pm-clone | pm-batch | rb | rb-batch | sab | sab-batch | mb-transfer |
|---|---|---|---|---|---|---|---|---|
| bytes allocated per record, producer | 2.3 B .. 2.4 B | 21.6 B .. 24.6 B | 2.6 B .. 2.7 B | 3.4 B .. 3.6 B | 1.5 B .. 1.6 B | 127.6 B .. 128.8 B | 2.2 B .. 2.2 B | 1016.0 B .. 1024.7 B |
| bytes allocated per record, consumer | 17.5 B .. 17.8 B | 353.9 B .. 354.6 B | 2.8 B .. 2.8 B | 3.3 B .. 3.6 B | 1.2 B .. 1.4 B | 2333.4 B .. 2369.5 B | 11.5 B .. 11.5 B | 994.8 B .. 1001.3 B |
| largest backlog, records | 1024 .. 1024 | 634368 .. 668416 | 8192 .. 19712 | 1024 .. 1024 | 1536 .. 1536 | 256 .. 256 | 2048 .. 2048 | 1024 .. 1024 |
| growth of peak memory | 9.3 MB .. 9.4 MB | 165.0 MB .. 173.9 MB | 23.3 MB .. 30.2 MB | 7.2 MB .. 7.5 MB | 7.7 MB .. 8.0 MB | 10.2 MB .. 10.3 MB | 14.0 MB .. 14.5 MB | 14.2 MB .. 14.3 MB |

### 2. One occasional call with a reply

#### Chromium

Rounds in each run: 5. Each range is the lowest and highest run value. A/A copy 1.00 .. 1.00, slow control 2.00 .. 2.00

| Arm | Median, call to reply | 95th percentile | Ratio to lw-call | Reading | Lines of code |
|---|---|---|---|---|---|
| lw-call | 80.0 us .. 80.0 us | 95.0 us .. 100 us | 1 | the reference | 8 + 0 = 8 |
| comlink | 110 us .. 110 us | 135 us .. 140 us | 1.37 .. 1.38 | lw-call ahead | 6 + 3 = 9 |
| pm-call | 75.0 us .. 75.0 us | 90.0 us .. 90.0 us | 0.94 .. 0.94 | no clear difference | 15 + 4 = 19 |
| sab-call | 65.0 us .. 65.0 us | 85.0 us .. 85.0 us | 0.81 .. 0.81 | no clear difference | 10 + 9 = 19 |
| ringbuf.js | not its job (it moves records, it makes no calls) | not its job | not its job | not its job | not its job |
| the mailbox | not its job (it moves records, it makes no calls) | not its job | not its job | not its job | not its job |

#### Firefox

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

### 3. The consumer stalls, the producer does not

#### Chromium

| Arm | Runs | Taken before the first refusal | How the producer was told | Taken during the stall | Still pending | Delivered | Taken, never delivered | Twice | Damaged | In order |
|---|---|---|---|---|---|---|---|---|---|---|
| mb-shared | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes |
| mb-transfer | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes |
| pm-clone | 3 | never refused | not told | 1,000,000 | 0 | 1,000,000 | 0 | 0 | 0 | yes |
| rb | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes |
| sab | 3 | 256 | rejected promise: `Write timeout waiting for channel space` | 256 | 1 | 257 | 0 | 0 | 0 | yes |
| comlink | 3 | never refused | not told | 0 | 1 | 1 | 0 | 0 | 0 | yes |

#### Firefox

| Arm | Runs | Taken before the first refusal | How the producer was told | Taken during the stall | Still pending | Delivered | Taken, never delivered | Twice | Damaged | In order |
|---|---|---|---|---|---|---|---|---|---|---|
| mb-shared | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes |
| mb-transfer | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes |
| pm-clone | 3 | never refused | not told | 1,000,000 | 0 | 1,000,000 | 0 | 0 | 0 | yes |
| rb | 3 | 1,024 | return value | 1,024 | 0 | 1,024 | 0 | 0 | 0 | yes |
| sab | 3 | 256 | rejected promise: `Write timeout waiting for channel space` | 256 | 1 | 257 | 0 | 0 | 0 | yes |
| comlink | 3 | never refused | not told | 0 | 1 | 1 | 0 | 0 | 0 | yes |

#### Node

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

### 4. The worker ends mid-stream

#### Chromium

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

#### Firefox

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

### 5. A page without COOP and COEP

#### Chromium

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

#### Firefox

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

### 6. Cost to adopt

esbuild 0.28.2, Node v26.8.2, zlib 1.2.12, gzip level 9. Bytes.

| Library | What is imported | min | min + gzip | licence comments in min |
|---|---|---:|---:|---:|
| lite-worker | whole module | 62180 | 22809 | 2554 |
| lite-worker | mailbox | 29807 | 11042 | 2554 |
| lite-worker | defineWorker | 47585 | 17277 | 2554 |
| comlink | whole module | 4400 | 1996 | 88 |
| comlink | wrap + expose | 4088 | 1887 | 88 |
| ringbuf | whole module | 5230 | 1467 | 0 |
| ringbuf | RingBuffer | 3305 | 926 | 0 |
| sabcom | whole module | 10075 | 2676 | 0 |
| sabcom | createBuffer + open | 9472 | 2592 | 0 |

Comlink, ringbuf.js and sabcom ship an ESM build and a CommonJS or UMD build, lite-worker an ESM one only. The sizes are of the ESM build of each.

| Library | Version | Licence | Runtime dependencies | sha256 of the module |
|---|---|---|---|---|
| lite-worker | 1.7.1 | MIT | 0 | a639037bae080755087408319c924983948b6f31f0483e01cbc2cd3db15f0d7b |
| comlink | 4.4.2 | Apache-2.0 | 0 | ba9d0de49a44aa9f42c70d6e98e2f00ef3836ca11b785dccd707917d6a4c719b |
| ringbuf | 0.4.0 | MPL-2.0 | 0 | 7e7d18cf45872b3c45bbd600b721daeeae0c80dab1b1a5b95b7a9d52c5716beb |
| sabcom | 0.1.232 | Apache-2.0 | 0 | c6689a59d43dd3109ea13f5253ad867032393ceb1b3185c689abba4aee3fdfc6 |

| Library | To set up | | Source |
|---|---|---|---|
| lite-worker | headers | none; COOP and COEP for the shared-memory path, without them records go as messages | README.md:354 |
| lite-worker | worker file | none: the worker is a function, which cannot use anything around it | README.md:755 |
| lite-worker | receiving | a callback: watch() wakes by itself, or drain() in the application's own loop | README.md:454 |
| comlink | headers | none: its README asks for none | README.md says nothing about it |
| comlink | worker file | yes | README.md:41 |
| comlink | receiving | nothing: the worker's functions are called | README.md:64 |
| ringbuf | headers | COOP and COEP | README.md:95 |
| ringbuf | worker file | the application's own; the library starts none and does not hand the buffer over | README.md says nothing about it |
| ringbuf | receiving | a polling loop: pop() returns at once and nothing wakes the reader | dist/index.d.ts:230 |
| sabcom | headers | COOP and COEP | README.md:183 |
| sabcom | worker file | the application's own, and it hands the buffer over | README.md:20 |
| sabcom | receiving | a loop of read() or readSync(), which wait, with a timeout to catch | README.md:110 |

## Receipt: bytes allocated per message

What the library's own dispatch allocates when a message arrives, 1.5.0 beside 1.6.0. No gate reads this table. 1.6.0 allocates more in every row but the empty one.

| Bytes per message | 1.5.0 | over the 3 runs | 1.6.0 | over the 3 runs |
|---|---:|---|---:|---|
| main thread: a buffer to `onRaw()` | 96.05 | none | 104.06 | none |
| main thread: a `post()` to `on()` | 96.05 | none | 104.06 | none |
| main thread: a reply that no `call()` waits for | 40.00 | 40.00 to 40.12 | 48.00 | none |
| worker: a buffer to `ctx.onRaw()` | 160.05 | none | 168.05 | none |
| worker: a `post()` to `ctx.on()` | 160.05 | none | 168.06 | none |
| nothing: the probe's own loop | 0.07 | none | 0.07 | none |

- Measured: the growth of `heapUsed` over 50,000 dispatches of one message object, divided by 50,000; 6 windows after 200,000 dispatches, a full collection before each. A run's number is the lowest of its windows 2 to 6;
  the table has the lowest of 3 runs, and beside it the lowest and highest of the three ("none": the same number in each). One handler was registered on each path but the reply's, which has none.
- Not in it: the event object, the structured clone, and anything else the engine allocates for a real message. The worker side ran in the same process on a stub `Worker`, and the probe called the message handlers itself.
- The reply row ends at the lookup of the call: no `call()` was waiting, so settling its promise is not in it either. A `call()` that arrives in the worker was not measured.
- Node 26.8.2 with `--expose-gc --min-semi-space-size=64 --max-semi-space-size=64`, Apple M4 Pro, 2026-12-21 17:49 UTC, load average 1.06 and no other busy Node process.
- Builds: `Worker.js` sha256 `9ee37b9a` (1.5.0) and `80f542ed` (commit d91ca26, before the release). The released 1.6.0 (`ff9a4777`) differs from the latter in one line only, the `VERSION` string.
- The same probe on 1.6.1 (`94848612`) beside 1.6.0 (`ff9a4777`), 2026-12-22, 3 runs of each, load average 2.3, the same Node, flags and machine: 104.06 on both main-thread rows, 48.00 on the reply row, 168.05 to 168.07 on the two worker rows, on both builds.
- The probe and the table's log are in `../research/lossless-lane/probes/receipt/` (`alloc.mjs`, `run-a.log`); a script cut the table from the log. The log of the 1.6.1 line is not in this repository.
