# lossless-lane: the evidence of the article

The article is "My lossless worker lane loses to plain batching in 48 of 60 cases. I ship it anyway." Every number in it has a row in the table below: the file and line it comes from, the build it was measured on, and what kind of
claim it is. Paths are relative to this folder. A script wrote the table: it looked each line up and stopped when a line did not hold the number.

## Kinds of claim

- **DETERMINISTIC**: a test asserts it on every run of `npm test`, `npm run torture` or `npm run browser`.
- **REPORTED**: a measurement on one machine, with its date, host and run count. Not a law.
- **PRELIMINARY**: a single session.

## Builds

`Worker.js` is named by the first 8 characters of its sha256. `git show <commit>:Worker.js` gives each one.

| build | commit | what |
|---|---|---|
| `6e2f80b2` | 24cddcc | the bench build, 2026-12-17; 1.5.0 (`9ee37b9a`) differs from it in the `VERSION` line only |
| `80f542ed` | d91ca26 | before the release; 1.6.0 differs from it in the `VERSION` line only |
| `ff9a4777` | 62b3b73 | 1.6.0 |
| `64dc30e0` | b297558 | after 1.6.0, with the fix of F24 |

`tally/hot-same.txt`: the lane's functions for sending, receiving and waiting are the same text in the bench build, 1.6.0 and b297558. So the shared-memory numbers of the bench stand for them. The numbers of the message fallback
(arm `mb-transfer`) and of `call()` (arm `lw-call`) in the same logs do not: the code they go through changed in 1.6.0. The article quotes one of them: the comparison of
`mb-transfer` with one `postMessage` per record in `tally/fallback.txt`, and the sentence in the article says it was measured on the 1.5.0 build. It quotes no `call()` number.

## Host

- The bench: Apple M4 Pro, 12 cores, 24 GiB, Darwin 27.2.0, mains power, load average 1.0 to 4.1, no other busy Node process. Node v26.8.2, Playwright's Chromium 151.0.7922.34 and Firefox 153.0 (headless), Safari 27.2 and Google
  Chrome 159.0.8154.107 (by hand). 3 full runs per host, 7 rounds each in Node and 5 in a browser, 2026-12-17.
- Everything else ran on the same machine with Node v26.8.2. The date and load are in each log or in the notes below. None of it is a timing, except the Firefox timer gaps, frame gaps and record counts.

## What is in the folder

| folder | what | made by |
|---|---|---|
| `bench-logs/out/`, `runs.log`, `pins.txt` | what the bench printed, step by step | [`bench/mailbox-ab`](../../bench/mailbox-ab/README.md), [`bench/compare`](../../bench/compare/README.md) |
| `bench-logs/raw.tar.gz` | every raw run, 39 jsonl files. sha256 in [SCRUB.md](SCRUB.md) | the same |
| `tally/` | recounts from the reports and the raw runs: the 48 of 60, the garbage table, the pauses, the unchanged code, the lane on messages | `tally.py`, `pauses.py`, `hot-same.py`, `fallback.py`; each names its command |
| `release-gate/` | the full test run of 1.6.0, 2026-12-21 | `npm test`, `npm run torture`, `npm run browser`, `npm run gate`, `npm run orders` |
| `probes/wedge/` | a many-producer queue whose producer dies after its claim, 3 runs, 2026-12-22 | `node wedge-first.mjs` |
| `probes/wake/` | the two models of the sleeping consumer, 2026-12-13. `p1-host.log`: the host was busy (load 6.54); these are counts, not timings | `node p1-wake-model.mjs`, `node f3-wake-model.mjs` |
| `probes/browser-wake/` | when a self-notify arrives, 2026-12-14 (Safari, Chrome) and 12-15 (Firefox). `b-ref` wakes in place, `c` gives the wake a task of its own; both are prototypes and are not in the folder | `page.html` |
| `probes/limits/` | the limits, on 1.6.0 and on b297558, 2026-12-22 | `node <script> ../../../../Worker.js`; `stack-limit.mjs` also takes `sweep manual` |
| `probes/receipt/` | bytes the library allocates per message, 3 runs, 2026-12-21, load 1.06 | `run.sh` |
| `probes/size/` | module sizes with esbuild 0.28.2 | `bench/compare/size.mjs` |
| `probes/sabcom/` | the lost wake-up of sabcom 0.1.232, 2026-12-17, reported the same day as [issue 2](https://github.com/3axap4eHko/sabcom/issues/2). `scan3.txt` and `out2.txt` are the final runs. `fix.diff` quotes a few lines of sabcom (Apache-2.0) | `lost-wakeup.mjs`, `scan.mjs`, `after-look.mjs` |

What was changed in the copies is in [SCRUB.md](SCRUB.md).

## The audits

Two AI agents attacked the code: Claude Fable, and an agent in Google Antigravity. Claude Opus re-derived every finding before any change. Claude Code agents wrote the fixes; another agent and the maintainer reviewed them. The agents'
own reports are not published here. What this article uses from them, in our words:

- An audit of the design proposed an order for a consumer that goes to sleep (check for records, check for the end, sleep). Verdict: refused. `probes/wake/p1-wake-model.txt` (`doc` is the proposed order, `fix` the one that shipped);
  `LEDGER.md` A3.
- The rest of the defects behind the limits (F24, F33) were found by our own reading and probes: `LEDGER.md` F24, F33, B40.

## Every number of the article

| id | article section | claim | where | build | tier |
|---|---|---|---|---|---|
| A1 | 1 | batches ahead in 48 of 60, level 9, the lane ahead in 3 | `tally/tally.txt:9` | bench 6e2f80b2 | REPORTED |
| A2 | 1 | the lane ahead of one postMessage per record in 52 of 60, level 4, behind 4 | `tally/tally.txt:8` | bench 6e2f80b2 | REPORTED |
| A3 | 1 | Safari: batches ahead in 10 of 14, behind in none | `tally/tally.txt:12` | bench 6e2f80b2 | REPORTED |
| A4 | 1 | Chrome: batches ahead in 13 of 14, behind in none | `tally/tally.txt:14` | bench 6e2f80b2 | REPORTED |
| A5 | 1 | the lane's three wins: Firefox, 4 KiB read in full | `tally/tally.txt:67` | bench 6e2f80b2 | REPORTED |
| A6 | 1 | the lane's three wins: Firefox, 16 KiB read in full | `tally/tally.txt:71` | bench 6e2f80b2 | REPORTED |
| A7 | 1 | the lane's three wins: CPU per record in Node at a steady pace | `tally/tally.txt:47` | bench 6e2f80b2 | REPORTED |
| A8 | 1 | Node, 4 x Int32: the lane 29.4M .. 29.6M records/s | `../../bench/results/mailbox-ab.md:1071` | bench 6e2f80b2 | REPORTED |
| A9 | 1 | Node: one postMessage per record 0.076 .. 0.083 | `../../bench/results/mailbox-ab.md:1073` | bench 6e2f80b2 | REPORTED |
| A10 | 1 | Node: batches 1.95 .. 1.95 | `../../bench/results/mailbox-ab.md:1075` | bench 6e2f80b2 | REPORTED |
| A11 | 1 | Chromium, 4 x Int32: the lane 53.8M .. 55.3M records/s | `../../bench/results/mailbox-ab.md:379` | bench 6e2f80b2 | REPORTED |
| A12 | 1 | Chromium: one postMessage per record 0.017 .. 0.018 | `../../bench/results/mailbox-ab.md:381` | bench 6e2f80b2 | REPORTED |
| A13 | 1 | Chromium: batches 1.93 .. 1.98 | `../../bench/results/mailbox-ab.md:383` | bench 6e2f80b2 | REPORTED |
| A14 | 1 | Firefox, 4 x Int32: the lane 36.6M .. 37.1M records/s | `../../bench/results/mailbox-ab.md:725` | bench 6e2f80b2 | REPORTED |
| A15 | 1 | Firefox: one postMessage per record 0.014 .. 0.014 | `../../bench/results/mailbox-ab.md:727` | bench 6e2f80b2 | REPORTED |
| A16 | 1 | Firefox: batches 1.45 .. 1.48 | `../../bench/results/mailbox-ab.md:729` | bench 6e2f80b2 | REPORTED |
| A17 | 1 | an unbounded arm's rate includes the time after its producer stopped, which favours postMessage | `../../bench/results/mailbox-ab.md:1047` | bench 6e2f80b2 | REPORTED |
| A18 | 3 | every accepted record once and in order (real workers, both browsers) | `release-gate/browser.log:83` | 1.6.0 ff9a4777 | DETERMINISTIC |
| A19 | 3 | an accepted limit written from reasoning was silent loss | `../../LEDGER.md:602` | 082daed | REPORTED |
| A20 | 3 | E1: a wrong position inside the valid range: 7 and 8 never delivered, no code says so | `probes/limits/limit-e1-ff9a4777.log:3` | 1.6.0 ff9a4777 | REPORTED |
| A21 | 3 | E1, the same on the build after it | `probes/limits/limit-e1-64dc30e0.log:3` | 64dc30e0 | REPORTED |
| A22 | 3 | E1, control: a value outside the range ends the lane (code 4, RETIRED) | `probes/limits/limit-e1-ff9a4777.log:5` | 1.6.0 ff9a4777 | REPORTED |
| A23 | 3 | F33: one accepted record lost near the stack limit, 10 of 1,476 tries on 1.6.0 | `probes/limits/stack-limit-ff9a4777.log:132` | 1.6.0 ff9a4777 | REPORTED |
| A24 | 3 | F33: 8 of 1,476 tries on the build after it | `probes/limits/stack-limit-64dc30e0.log:140` | 64dc30e0 | REPORTED |
| A25 | 3 | F24: 11 of 12 payloads lost on 1.6.0 | `probes/limits/slabview-ff9a4777.log:21` | 1.6.0 ff9a4777 | REPORTED |
| A26 | 3 | F24: a callback that reads the contents throws | `probes/limits/slabview-ff9a4777.log:11` | 1.6.0 ff9a4777 | REPORTED |
| A27 | 3 | F24: fixed: 0 of 12, and that producer runs on messages | `probes/limits/slabview-64dc30e0.log:20` | 64dc30e0 | REPORTED (gated: W9-F24-1 to -10) |
| A28 | 4 | a producer that dies after its claim: 0 received, the queue stuck at 1,024 (run 1) | `probes/wedge/wedge-first-1.log:2` | prototype | REPORTED |
| A29 | 4 | a producer that dies after its claim: 0 received, the queue stuck at 1,024 (run 2) | `probes/wedge/wedge-first-2.log:2` | prototype | REPORTED |
| A30 | 4 | a producer that dies after its claim: 0 received, the queue stuck at 1,024 (run 3) | `probes/wedge/wedge-first-3.log:2` | prototype | REPORTED |
| A31 | 4 | prior art: Vyukov, Lamport 1983, Adenot's ringbuf.js | `../../decisions/0002-mailbox.md:452` | - | credit |
| A32 | 5 | 8,738 of 20,000 consumers asleep for ever with the proposed order | `probes/wake/p1-wake-model.txt:9` | model | REPORTED |
| A33 | 5 | 0 of 20,000 with the order that shipped | `probes/wake/p1-wake-model.txt:10` | model | REPORTED |
| A34 | 5 | "wake if it was empty": 3 stuck end states | `probes/wake/f3-wake-model.log:2` | model | DETERMINISTIC (model) |
| A35 | 5 | flag read before the publish: 1 | `probes/wake/f3-wake-model.log:4` | model | DETERMINISTIC (model) |
| A36 | 5 | publish, then the flag: 0 | `probes/wake/f3-wake-model.log:3` | model | DETERMINISTIC (model) |
| A37 | 5 | the wrong order must fail in every npm test | `release-gate/npm-test.log:689` | 1.6.0 ff9a4777 | DETERMINISTIC |
| A38 | 6 | 50 bursts of 1,000 records: 51 waits | `release-gate/npm-test.log:693` | 1.6.0 ff9a4777 | DETERMINISTIC |
| A39 | 6 | safari: a self-notify wakes in a later task, 20 of 20 (page) | `probes/browser-wake/wake3d-safari.txt:5` | page probe | REPORTED |
| A40 | 6 | safari: a self-notify wakes in a later task, 20 of 20 (worker) | `probes/browser-wake/wake3d-safari.txt:6` | page probe | REPORTED |
| A41 | 6 | chrome158: a self-notify wakes in a later task, 20 of 20 (page) | `probes/browser-wake/wake3d-chrome158.txt:5` | page probe | REPORTED |
| A42 | 6 | chrome158: a self-notify wakes in a later task, 20 of 20 (worker) | `probes/browser-wake/wake3d-chrome158.txt:6` | page probe | REPORTED |
| A43 | 6 | firefox: a self-notify wakes at once, 20 of 20 (page) | `probes/browser-wake/wake3d-firefox.txt:9` | page probe | REPORTED |
| A44 | 6 | firefox: a self-notify wakes at once, 20 of 20 (worker) | `probes/browser-wake/wake3d-firefox.txt:10` | page probe | REPORTED |
| A45 | 6 | Firefox, round 1: longest timer gap 50.0 ms at once | `probes/browser-wake/wake3d-firefox.txt:13` | prototypes, one session | REPORTED, PRELIMINARY |
| A46 | 6 | Firefox, round 1: 6.6 ms with a task of its own | `probes/browser-wake/wake3d-firefox.txt:14` | prototypes, one session | REPORTED, PRELIMINARY |
| A47 | 6 | Firefox, round 2: longest timer gap 153.0 ms at once | `probes/browser-wake/wake3d-firefox.txt:15` | prototypes, one session | REPORTED, PRELIMINARY |
| A48 | 6 | Firefox, round 2: 6.0 ms with a task of its own | `probes/browser-wake/wake3d-firefox.txt:16` | prototypes, one session | REPORTED, PRELIMINARY |
| A49 | 6 | Firefox, round 3: longest timer gap 137.8 ms at once | `probes/browser-wake/wake3d-firefox.txt:17` | prototypes, one session | REPORTED, PRELIMINARY |
| A50 | 6 | Firefox, round 3: 7.3 ms with a task of its own | `probes/browser-wake/wake3d-firefox.txt:18` | prototypes, one session | REPORTED, PRELIMINARY |
| A51 | 7 | 0 collections in 4,000,000 operations, main thread / worker (nine cases; the first) | `release-gate/torture.log:169` | 1.6.0 ff9a4777 | DETERMINISTIC |
| A52 | 7, 11 | control: one boxed number per call: 61 | `release-gate/torture.log:178` | 1.6.0 ff9a4777 | DETERMINISTIC |
| A53 | 11 | the retention gate reads 0.00 and passes on that same control | `release-gate/torture.log:23` | 1.6.0 ff9a4777 | DETERMINISTIC |
| A54 | 7, 11 | 104 B per message on the main thread | `probes/receipt/run-a.log:15` | 80f542ed = 1.6.0 but the VERSION line | REPORTED |
| A55 | 7, 11 | 168 B per message in the worker | `probes/receipt/run-a.log:18` | 80f542ed = 1.6.0 but the VERSION line | REPORTED |
| A56 | 7 | bytes per record, 4 x Int32: lane 19 to 20, batches 5 to 6, one per record 370 to 378 (main -> worker) | `tally/tally.txt:79` | bench 6e2f80b2 | REPORTED |
| A57 | 7 | the same, worker -> main | `tally/tally.txt:80` | bench 6e2f80b2 | REPORTED |
| A58 | 7 | 28 of 28 cells; the smallest gap 1.5x | `tally/tally.txt:107` | bench 6e2f80b2 | REPORTED |
| A59 | 7 | the largest gap, 7.0x | `tally/tally.txt:83` | bench 6e2f80b2 | REPORTED |
| A60 | 8 | a stalled consumer, Node: mb-shared | `../../bench/results/compare.md:580` | bench 6e2f80b2 | REPORTED |
| A61 | 8 | a stalled consumer, Node: pm-clone ("MB" in this table is MiB) | `../../bench/results/compare.md:582` | bench 6e2f80b2 | REPORTED |
| A62 | 8 | a stalled consumer, Node: rb | `../../bench/results/compare.md:583` | bench 6e2f80b2 | REPORTED |
| A63 | 8 | a stalled consumer, Node: sab | `../../bench/results/compare.md:584` | bench 6e2f80b2 | REPORTED |
| A64 | 8 | the stall is 6 s, sabcom's default timeout 5 s | `../../bench/results/compare.md:589` | bench 6e2f80b2 | REPORTED |
| A65 | 8 | terminate(), Chromium: mb-shared | `../../bench/results/compare.md:611` | bench 6e2f80b2 | REPORTED |
| A66 | 8 | the worker closes itself, Chromium: mb-shared | `../../bench/results/compare.md:612` | bench 6e2f80b2 | REPORTED |
| A67 | 8 | terminate(), Chromium: pm-clone | `../../bench/results/compare.md:615` | bench 6e2f80b2 | REPORTED |
| A68 | 8 | the worker closes itself, Chromium: pm-clone | `../../bench/results/compare.md:616` | bench 6e2f80b2 | REPORTED |
| A69 | 8 | terminate(), Chromium: rb | `../../bench/results/compare.md:617` | bench 6e2f80b2 | REPORTED |
| A70 | 8 | the worker closes itself, Chromium: rb | `../../bench/results/compare.md:618` | bench 6e2f80b2 | REPORTED |
| A71 | 8 | terminate(), Chromium: sab | `../../bench/results/compare.md:619` | bench 6e2f80b2 | REPORTED |
| A72 | 8 | the worker closes itself, Chromium: sab | `../../bench/results/compare.md:620` | bench 6e2f80b2 | REPORTED |
| A73 | 8 | terminate(), Chromium: comlink | `../../bench/results/compare.md:621` | bench 6e2f80b2 | REPORTED |
| A74 | 8 | the worker closes itself, Chromium: comlink | `../../bench/results/compare.md:622` | bench 6e2f80b2 | REPORTED |
| A75 | 8 | terminate(), Firefox: postMessage lost 779 to 802 | `../../bench/results/compare.md:638` | bench 6e2f80b2 | REPORTED |
| A76 | 8 | a page without cross-origin isolation: every record once and in order | `release-gate/browser.log:19` | 1.6.0 ff9a4777 | DETERMINISTIC |
| A77 | 9 | 16 KiB, Node: 0.77 to 0.79 read in full | `../../bench/results/mailbox-ab.md:1597` | bench 6e2f80b2 | REPORTED |
| A78 | 9 | 16 KiB, Node: 1.65 to 1.92 with 1 number in 16 | `../../bench/results/mailbox-ab.md:1642` | bench 6e2f80b2 | REPORTED |
| A79 | 9 | 16 KiB, Firefox, batches: 0.82 to 0.85 read in full | `../../bench/results/mailbox-ab.md:894` | bench 6e2f80b2 | REPORTED |
| A80 | 9 | 16 KiB, Firefox, batches: 2.01 to 2.12 with 1 number in 16 | `../../bench/results/mailbox-ab.md:915` | bench 6e2f80b2 | REPORTED |
| A81 | 9 | minified and gzipped: lite-worker 1.7.0, 22.6 KB | `probes/size/size-10a202f5.log:6` | 1.7.0 10a202f5 | REPORTED |
| A82 | 9 | minified and gzipped: mailbox alone, 10.9 KB | `probes/size/size-10a202f5.log:7` | 1.7.0 10a202f5 | REPORTED |
| A83 | 9 | minified and gzipped: sabcom, 2.7 KB | `probes/size/size-10a202f5.log:13` | npm latest 2026-12-17 | REPORTED |
| A84 | 9 | minified and gzipped: Comlink, 2.0 KB | `probes/size/size-10a202f5.log:9` | npm latest 2026-12-17 | REPORTED |
| A85 | 9 | minified and gzipped: ringbuf.js, 1.5 KB | `probes/size/size-10a202f5.log:11` | npm latest 2026-12-17 | REPORTED |
| A86 | 10 | Node, main -> worker: rb | `../../bench/results/compare.md:273` | bench 6e2f80b2 | REPORTED |
| A87 | 10 | Node, main -> worker: rb-batch | `../../bench/results/compare.md:274` | bench 6e2f80b2 | REPORTED |
| A88 | 10 | Node, main -> worker: sab | `../../bench/results/compare.md:275` | bench 6e2f80b2 | REPORTED |
| A89 | 10 | Node, main -> worker: sab-batch | `../../bench/results/compare.md:276` | bench 6e2f80b2 | REPORTED |
| A90 | 10 | Node, worker -> main: rb | `../../bench/results/compare.md:328` | bench 6e2f80b2 | REPORTED |
| A91 | 10 | Node, worker -> main: rb-batch | `../../bench/results/compare.md:329` | bench 6e2f80b2 | REPORTED |
| A92 | 10 | Node, worker -> main: sab | `../../bench/results/compare.md:330` | bench 6e2f80b2 | REPORTED |
| A93 | 10 | Node, worker -> main: sab-batch | `../../bench/results/compare.md:331` | bench 6e2f80b2 | REPORTED |
| A94 | 10 | Chromium, main -> worker: rb | `../../bench/results/compare.md:41` | bench 6e2f80b2 | REPORTED |
| A95 | 10 | Chromium, main -> worker: rb-batch | `../../bench/results/compare.md:42` | bench 6e2f80b2 | REPORTED |
| A96 | 10 | Chromium, main -> worker: sab | `../../bench/results/compare.md:43` | bench 6e2f80b2 | REPORTED |
| A97 | 10 | Chromium, main -> worker: sab-batch | `../../bench/results/compare.md:44` | bench 6e2f80b2 | REPORTED |
| A98 | 10 | Chromium, worker -> main: rb | `../../bench/results/compare.md:65` | bench 6e2f80b2 | REPORTED |
| A99 | 10 | Chromium, worker -> main: rb-batch | `../../bench/results/compare.md:66` | bench 6e2f80b2 | REPORTED |
| A100 | 10 | Chromium, worker -> main: sab | `../../bench/results/compare.md:67` | bench 6e2f80b2 | REPORTED |
| A101 | 10 | Chromium, worker -> main: sab-batch | `../../bench/results/compare.md:68` | bench 6e2f80b2 | REPORTED |
| A102 | 10 | Firefox, main -> worker: rb | `../../bench/results/compare.md:157` | bench 6e2f80b2 | REPORTED |
| A103 | 10 | Firefox, main -> worker: rb-batch | `../../bench/results/compare.md:158` | bench 6e2f80b2 | REPORTED |
| A104 | 10 | Firefox, main -> worker: sab | `../../bench/results/compare.md:159` | bench 6e2f80b2 | REPORTED |
| A105 | 10 | Firefox, main -> worker: sab-batch | `../../bench/results/compare.md:160` | bench 6e2f80b2 | REPORTED |
| A106 | 10 | Firefox, worker -> main: rb | `../../bench/results/compare.md:181` | bench 6e2f80b2 | REPORTED |
| A107 | 10 | Firefox, worker -> main: rb-batch | `../../bench/results/compare.md:182` | bench 6e2f80b2 | REPORTED |
| A108 | 10 | Firefox, worker -> main: sab | `../../bench/results/compare.md:183` | bench 6e2f80b2 | REPORTED |
| A109 | 10 | Firefox, worker -> main: sab-batch | `../../bench/results/compare.md:184` | bench 6e2f80b2 | REPORTED |
| A110 | 10 | Node: sabcom blocking the main thread, 0.26 | `../../bench/results/compare.md:277` | bench 6e2f80b2 | REPORTED |
| A111 | 10 | sabcom's lost wake-up: 6 in 1,000,000 writes of 400 bytes, the ring empty at each | `probes/sabcom/scan3.txt:5` | sabcom 0.1.232 | REPORTED |
| A112 | 10 | 0 in 1,000,000 with 16-byte messages | `probes/sabcom/scan3.txt:3` | sabcom 0.1.232 | REPORTED |
| A113 | 10 | 0 in the same run with the counter read first | `probes/sabcom/scan3.txt:13` | sabcom 0.1.232 + fix.diff | REPORTED |
| A114 | 11 | 2,027 of 2,037 pauses above 50 ms are only the harness's own cap | `tally/pauses.txt:7` | bench 6e2f80b2 | REPORTED |
| A115 | 12 | the reading rule: below 0.90 or above 1.10, the whole range | `../../bench/mailbox-ab/PREREG.md:82` | - | rule |
| A116 | 12 | two settings that held sabcom back, found before a published run | `../../bench/compare/PREREG.md:123` | - | rule |
| A117 | 12 | 3 runs, 7 rounds in Node | `../../bench/results/mailbox-ab.md:1043` | bench 6e2f80b2 | REPORTED |
| A118 | 12 | 3 runs, 5 rounds in a browser | `../../bench/results/mailbox-ab.md:351` | bench 6e2f80b2 | REPORTED |
| A119 | 12 | every control caught, 0 invalid (one of nine such logs) | `bench-logs/out/mailbox-node-1.txt:23` | bench 6e2f80b2 | REPORTED |
| A120 | end | the code for sending, receiving and waiting is the same in 1.5.0's build, 1.6.0 and b297558 | `tally/hot-same.txt:2` | 6e2f80b2, ff9a4777, 64dc30e0 | DETERMINISTIC |
| A121 | end | the bench build: engine sha, head, date | `bench-logs/pins.txt:4` | bench 6e2f80b2 | provenance |
| A122 | 1 | full-size records: 16 to a message | `../../bench/mailbox-ab/PREREG.md:157` | - | rule |
| A123 | 7 | steady pace, main -> worker: producer, lane 68.9 B .. 82.9 B, batches 63.7 B .. 66.5 B | `../../bench/results/mailbox-ab.md:2418` | bench 6e2f80b2 | REPORTED |
| A124 | 7 | steady pace, main -> worker: consumer, lane 79.1 B .. 90.5 B, batches 102.8 B .. 115.7 B | `../../bench/results/mailbox-ab.md:2423` | bench 6e2f80b2 | REPORTED |
| A125 | 7 | steady pace, worker -> main: producer, lane 84.0 B .. 92.0 B, batches 93.8 B .. 94.4 B | `../../bench/results/mailbox-ab.md:2459` | bench 6e2f80b2 | REPORTED |
| A126 | 7 | steady pace, worker -> main: consumer, lane 74.8 B .. 86.8 B, batches 91.4 B .. 97.3 B | `../../bench/results/mailbox-ab.md:2464` | bench 6e2f80b2 | REPORTED |
| A127 | 3 | terminate() with the worker sending: a missing message record holds back the shared-memory records behind it | `release-gate/npm-test.log:505` | 1.6.0 ff9a4777 | DETERMINISTIC |
| A128 | 3 | no memory for the consumer's message buffer: the error is thrown, push() ends at 4 (RETIRED) | `release-gate/npm-test.log:800` | 1.6.0 ff9a4777 | DETERMINISTIC |
| A129 | 5 | a push and an end in the gap: delivered 0 with the proposed order | `probes/wake/p1-wake-model.txt:2` | model | REPORTED |
| A130 | 5 | the same with one more drain at the end: delivered 1 | `probes/wake/p1-wake-model.txt:6` | model | REPORTED |
| A131 | 11 | the other 10 pauses: 52 to 84 ms, 9 batches in Firefox and 1 transfer in Safari | `tally/pauses.txt:8` | bench 6e2f80b2 | REPORTED |
| A132 | 11 | none of the pauses is the shared-memory lane's | `tally/pauses.txt:9` | bench 6e2f80b2 | REPORTED |
| A133 | 8 | the lane on messages behind one postMessage per record in 60 of 60 pairs (Node, Chromium, Firefox) | `tally/fallback.txt:89` | bench 6e2f80b2 | REPORTED |
| A134 | 8 | the same by hand, Safari and Chrome: 28 of 28 | `tally/fallback.txt:90` | bench 6e2f80b2 | REPORTED |
| A135 | 8 | the lane on messages, smallest record, fast consumer: 0.22x to 0.51x of one postMessage per record | `tally/fallback.txt:91` | bench 6e2f80b2 | REPORTED |
| A136 | 8 | the lane is drained every 4 ms; ringbuf.js too, but its new worker reads on in the same ring | `../../bench/results/compare.md:650` | bench 6e2f80b2 | REPORTED |
| A137 | 8 | the step is 1,000 records | `../../bench/compare/PREREG.md:69` | - | rule |
| A138 | 8 | Comlink in the stall, Node: never refused, not told | `../../bench/results/compare.md:585` | bench 6e2f80b2 | REPORTED |
| A139 | 9 | minified and gzipped: ringbuf.js, RingBuffer alone, 926 bytes | `probes/size/size-10a202f5.log:12` | npm latest 2026-12-17 | REPORTED |
| A140 | 10 | Node: sabcom blocking the main thread, in batches 1.9x | `../../bench/results/compare.md:278` | bench 6e2f80b2 | REPORTED |
| A141 | 12 | a batch with a window is not measured | `../../bench/mailbox-ab/PREREG.md:161` | - | rule |
| A142 | 12 | a record on a lane is only valid inside the callback; a consumer that keeps it pays a copy | `../../bench/mailbox-ab/PREREG.md:178` | - | rule |
| A143 | 3 | pushSlab() code 3: a wrong length | `../../README.md:312` | - | doc |
| A144 | 3 | push() code 5: the consumer refused the shared memory | `../../README.md:314` | - | doc |
| A145 | 3 | FULL before a consumer has replied | `../../README.md:310` | - | doc |
| A146 | 6 | Firefox, round 1, b-ref, at once: 50472138 records delivered, longest frame 89.8 ms | `probes/browser-wake/wake3d-firefox.txt:13` | prototypes, one session | REPORTED, PRELIMINARY |
| A147 | 6 | Firefox, round 1, c, a task of its own: 31800355 records delivered, longest frame 83.0 ms | `probes/browser-wake/wake3d-firefox.txt:14` | prototypes, one session | REPORTED, PRELIMINARY |
| A148 | 6 | Firefox, round 2, b-ref, at once: 51425922 records delivered, longest frame 153.0 ms | `probes/browser-wake/wake3d-firefox.txt:15` | prototypes, one session | REPORTED, PRELIMINARY |
| A149 | 6 | Firefox, round 2, c, a task of its own: 36285638 records delivered, longest frame 57.1 ms | `probes/browser-wake/wake3d-firefox.txt:16` | prototypes, one session | REPORTED, PRELIMINARY |
| A150 | 6 | Firefox, round 3, b-ref, at once: 49973514 records delivered, longest frame 146.9 ms | `probes/browser-wake/wake3d-firefox.txt:17` | prototypes, one session | REPORTED, PRELIMINARY |
| A151 | 6 | Firefox, round 3, c, a task of its own: 31543673 records delivered, longest frame 66.6 ms | `probes/browser-wake/wake3d-firefox.txt:18` | prototypes, one session | REPORTED, PRELIMINARY |
| A152 | 10 | no sabcom write timed out in the speed tests: 0 invalid runs (one of nine such logs) | `bench-logs/out/s1-node-1.txt:25` | bench 6e2f80b2 | REPORTED |
| A153 | 3 | a consumer that ends can lose one full lane on each path, 2 x CAP in all: 8 records with CAP 4 | `../../LEDGER.md:2524` | prototype, the same at 9ce3052 | REPORTED |
