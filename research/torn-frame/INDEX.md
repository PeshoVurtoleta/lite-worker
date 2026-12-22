# torn-frame: the evidence of the article

The article is "One missing store: the torn frame only ARM could see". `readInto()` copies a frame out of shared memory and must refuse one that the producer refilled during the copy. On ARM it could return such a torn frame as good, from 1.3.0 until 1.5.0. Every number of the article has a row in the table below: the file and line it comes from, the build, and what kind of claim it is. Paths are relative to this folder. A script wrote the table: it looked each line up and stopped when a line did not hold the number.

## Kinds of claim

- **DETERMINISTIC**: a test asserts it on every run of `npm test` or `npm run torture`.
- **REPORTED**: a measurement, with its date, host and run count. Not a law.
- **PRELIMINARY**: the host was busy, or it is a single session. The counts of torn frames are facts of those runs; the rates and times are not to be relied on.

## Builds

`Worker.js` is named by the first 8 characters of its sha256. `git show <commit>:Worker.js` gives the ones with a commit.

| build | commit | what |
|---|---|---|
| `2e7699f9` | 2a97d5f | 1.3.0, the first release with shared memory |
| `626e4413` | 894371c | the build the defect was found on, 2026-12-13 |
| `81ce2778` | 7f7ba19 | the last build without the fix: `base` in `probes/fix/` |
| `33838adb`, `5abdd5dc`, `9a397126` | none | `f4`, `f256`, `noCheck` of `probes/fix/fc2.log`: `fc2.mjs` makes them from `81ce2778` |
| `5c0442ff`, `4bad1d4b` | none | two drafts of the fix: `new` in `probes/fix/time.log`, and the build of `tier/first-25/`. Their `readInto()` is that of the commit; they differ from it in comments |
| `b2c8ebdd` | 25a8cc9 | the fix, 2026-12-13 |
| `5ace0b4e` | 723a789 | the build of hosted run 49230746533, whose whole log is here |
| `ca947a41` | 72136e0 | the producer's new publish order |
| `9ee37b9a` | v1.5.0 | the first release with the fix |
| `a91fa9d2` | 248426c, 14a1aff | the build of the hosted run that was red with 0 torn |
| `c176ce31` | 20e017a, 5f9cd95 | the build of the work on the read limit; the two commits have different texts of the gate |
| `ff9a4777` | v1.6.0 | 1.6.0 |
| `64dc30e0` | e305b73 | after 1.6.0 |

`tally/history.txt`: the copy and its checks are the same text in all builds from the fix on, and in all 28 commits of the hosted runs. Before the fix they are that text without the store.

Three texts are run against each other. **old text**: the store of the fix is taken out. **fixed text** (`live` in the logs): the file as it is. **no re-check** (`noCheck`): the last check is taken out, so it must tear on every CPU.

## Hosts

- The local runs: Apple M4 Pro (arm64), 12 cores, Node v26.8.2 (`probes/asm/` also Node 22.23.4 and 24.22.1). Load average: 10 to 11 when the defect was found, 4.29 for `fc2.log`, 2.75 to 3.14 for `time.log`, 54.71 at the start of `tier/first-25/` (from a note that is not here, because it lists other programs). All of them PRELIMINARY.
- The hosted runs: GitHub Actions, macOS on arm64 and Ubuntu on x64, Node 22, 24, 26 and 26.8.2.

## What is in the folder

| folder | what | made by |
|---|---|---|
| `probes/found/` | the two probes that found it. `PREREG.md` was written before they ran; its P3 and P4 are about other code | `lit.mjs`; `fc.mjs`, which reads `git show 894371c:Worker.js` as `head-626e4413.mjs` |
| `probes/fix/` | the fix against the old build: torn frames (`fc2`) and time (`time`) | `node fc2.mjs 1000 4`, `node time.mjs 9 500` |
| `probes/asm/` | the machine code V8 makes of `readInto()`, 2026-12-22, untimed. `raw.tar.gz`: the printouts | `asm.sh`; unpack `raw.tar.gz`, then `python3 asm.py <that folder>` |
| `hosted/` | every result line of the gate (the three texts, ok, FAIL) in every hosted log that GitHub still had on 2026-12-22, the list of runs, and two whole logs | `gh run view <run> --log` |
| `tier/t3/` | the older gate. It failed twice before the fix (LEDGER C8), in a way that fits the defect but does not prove it; the first time is here | `npm run torture` at that commit, 20 at a time |
| `tier/first-25/` | the new gate, 25 runs of 2026-12-13, and four broken versions it must catch | `batch.sh` |
| `tier/limit/` | the control's read limit under load, before and after the change. `raw.tar.gz`: the runs that `tally.py` adds up, and two logs of runs alone. The drivers of `before/` skip the gate's verdict: they print "FT ok" also when the old text did not tear. Read `torn=`, not ok. Those of `after/` keep the verdict | `before/go*.sh`, `after/go*.sh` |
| `tally/` | the sums over runs, and the history of the code | `tally.py`, `history.py` |

The gate itself is [`test/torture/frame-tear.mjs`](../../test/torture/frame-tear.mjs) (tier FT). What was changed in the copies is in [SCRUB.md](SCRUB.md).

`tally.py`, `history.py` and `asm.py` run from this folder. The other scripts are a record of what was run: some need a copy of the package or a build that is not in the folder.

## What this evidence does not show

- **A "run" in the sums is one run of the gate, not one job.** The 241 on arm64 are 101 CI jobs, and 7 nightly jobs of 20 runs each; the 106 on x64 are 106 CI jobs. Runs of one nightly job share a machine.
- **One x64 job proves little.** It reads 2,000,000 good frames of the old text. On arm64, 18 of 241 runs had read more than that before their first tear (14 nightly, 4 CI). The case for x64 is the sum, 0 in 212,000,000, and the rule that x86 does not reorder two loads. That rule was not tested here.
- **The machine code** was read on one arm64 machine, with one thread, for three versions of Node. The 12 printouts show the order of the calls in the optimized `readInto()`: `Atomics.load` three times, `set`, `Atomics.store`, `Atomics.load`. They do not show the instructions inside those calls. The objdump counts show which ordered instructions V8's two functions hold in those three binaries: `ldar` and `stlr` with their 8 and 16 bit forms, and no `ldapr`. They do not count plain loads and stores, and they do not say which instruction the Int32 path takes. The copy (`set`) is a call too, and its code was not read.
- **ARM's rules and V8's code** make the frame whole, not the JavaScript specification: the copy still races with the producer. Another engine, or a later V8, could compile it in another way. The gate is there for that.
- **The seed does not replay the tear.** It fixes the operations of the test, not the timing of two threads.
- **The hosted runs** are those whose log GitHub still had. A job that was cancelled before the gate has no row.
- **The cost** was measured once, on a draft of the fix with the same `readInto()`, on a busy host. The producer's publish order changed after that (LEDGER B25). Quote it with the build and the word PRELIMINARY, or not at all.

## Who

Claude Code agents wrote the probes, the fix and the gate; other agents reviewed them, and the maintainer decided. The defect was found by our own probe, not by an outside audit.

## Every number of the article

The line of a `.gz` file is that of the unpacked text.

| id | article section | claim | where | build | tier |
|---|---|---|---|---|---|
| B1 | 1 | 1.3.0 has the fault: the copy and its checks, without the store | `tally/history.txt:1` | 2e7699f9 | DETERMINISTIC (git) |
| B2 | 1 | 1.5.0 is the first release with the fix | `tally/history.txt:6` | 9ee37b9a | DETERMINISTIC (git) |
| B3 | 1 | the fix: one Atomics.store between the copy and the last SEQ load | `tally/history.txt:10` | 64dc30e0 | DETERMINISTIC (git) |
| B4 | 1 | found: 16 floats, 123 torn in 12.3M good reads | `probes/found/fc.txt:3` | 626e4413 | REPORTED, PRELIMINARY |
| B5 | 1 | the second run: 279 in 11.5M | `probes/found/fc.txt:52` | 626e4413 | REPORTED, PRELIMINARY |
| B6 | 1 | 64 floats: 103 in 6.0M | `probes/found/fc.txt:5` | 626e4413 | REPORTED, PRELIMINARY |
| B7 | 1 | 64 floats, the second run: 47 in 5.9M | `probes/found/fc.txt:54` | 626e4413 | REPORTED, PRELIMINARY |
| B8 | 1 | 0 torn at 512 and 4,096 floats, both runs, in 18.6M good reads | `tally/tally.txt:59` | 626e4413 | REPORTED, PRELIMINARY |
| B9 | 1 | with a store: 0 of 32 cells | `tally/tally.txt:60` | 626e4413 + a store | REPORTED, PRELIMINARY |
| B10 | 1 | with no re-check: 32 of 32 cells | `tally/tally.txt:61` | 626e4413 - the check | REPORTED, PRELIMINARY |
| B11 | 1 | a torn frame as the probe saw it: [0]=71174, [12]=71176 | `probes/found/fc.txt:3` | 626e4413 | REPORTED, PRELIMINARY |
| B12 | 1 | the old build: 13,033 torn in 36.2M | `probes/fix/fc2.log:3` | 81ce2778 | REPORTED, PRELIMINARY |
| B13 | 1 | the same build again: 1,945 in 41.2M | `probes/fix/fc2.log:6` | 81ce2778 | REPORTED, PRELIMINARY |
| B14 | 1 | with a 4-byte store word: 0 in 16.3M | `probes/fix/fc2.log:4` | 33838adb | REPORTED, PRELIMINARY |
| B15 | 1 | with a 256-byte store word: 0 in 12.9M | `probes/fix/fc2.log:5` | 5abdd5dc | REPORTED, PRELIMINARY |
| B16 | 2 | hosted run 49230746533, macOS arm64, Node 24: the old text tore, first at good read 103,917 | `hosted/ci-49230746533.log.gz:4175` | 5ace0b4e | REPORTED |
| B17 | 2 | hosted run 49230746533, macOS arm64, Node 26: the old text tore, first at good read 326,404 | `hosted/ci-49230746533.log.gz:5826` | 5ace0b4e | REPORTED |
| B18 | 2 | hosted run 49230746533, macOS arm64, Node 22: the old text tore, first at good read 11,042 | `hosted/ci-49230746533.log.gz:9949` | 5ace0b4e | REPORTED |
| B19 | 2 | hosted run 49230746533, macOS arm64, Node 26.8.2: the old text tore, first at good read 372,146 | `hosted/ci-49230746533.log.gz:10752` | 5ace0b4e | REPORTED |
| B20 | 2 | hosted run 49230746533, Ubuntu x64, Node 22: 0 torn in 2,000,000 | `hosted/ci-49230746533.log.gz:3376` | 5ace0b4e | REPORTED |
| B21 | 2 | hosted run 49230746533, Ubuntu x64, Node 24: 0 torn in 2,000,000 | `hosted/ci-49230746533.log.gz:4998` | 5ace0b4e | REPORTED |
| B22 | 2 | hosted run 49230746533, Ubuntu x64, Node 26: 0 torn in 2,000,000 | `hosted/ci-49230746533.log.gz:6649` | 5ace0b4e | REPORTED |
| B23 | 2 | hosted run 49230746533, Ubuntu x64, Node 26.8.2: 0 torn in 2,000,000 | `hosted/ci-49230746533.log.gz:671` | 5ace0b4e | REPORTED |
| B24 | 2 | hosted run 49230746533, macos, Node 22: the fixed text, 0 torn in 10,000,000 | `hosted/ci-49230746533.log.gz:9950` | 5ace0b4e | REPORTED |
| B25 | 2 | hosted run 49230746533, macos, Node 24: the fixed text, 0 torn in 10,000,000 | `hosted/ci-49230746533.log.gz:4176` | 5ace0b4e | REPORTED |
| B26 | 2 | hosted run 49230746533, macos, Node 26: the fixed text, 0 torn in 10,000,000 | `hosted/ci-49230746533.log.gz:5827` | 5ace0b4e | REPORTED |
| B27 | 2 | hosted run 49230746533, macos, Node 26.8.2: the fixed text, 0 torn in 10,000,000 | `hosted/ci-49230746533.log.gz:10753` | 5ace0b4e | REPORTED |
| B28 | 2 | hosted run 49230746533, ubuntu, Node 22: the fixed text, 0 torn in 10,000,000 | `hosted/ci-49230746533.log.gz:3378` | 5ace0b4e | REPORTED |
| B29 | 2 | hosted run 49230746533, ubuntu, Node 24: the fixed text, 0 torn in 10,000,000 | `hosted/ci-49230746533.log.gz:5000` | 5ace0b4e | REPORTED |
| B30 | 2 | hosted run 49230746533, ubuntu, Node 26: the fixed text, 0 torn in 10,000,000 | `hosted/ci-49230746533.log.gz:6651` | 5ace0b4e | REPORTED |
| B31 | 2 | hosted run 49230746533, ubuntu, Node 26.8.2: the fixed text, 0 torn in 10,000,000 | `hosted/ci-49230746533.log.gz:673` | 5ace0b4e | REPORTED |
| B32 | 2 | hosted run 49230746533 on 723a789, 2026-12-14: the third hosted run of the gate; the two before it gave the same, 4 of 4 arm64 tore and 0 of 4 x64 | `hosted/runs.txt:8` | 5ace0b4e | provenance |
| B33 | 2 | every hosted run: the old text tore in 241 of 241 on arm64, the latest first at good read 7,082,414 | `tally/tally.txt:2` | 28 commits, all with the fix | REPORTED |
| B34 | 2 | every hosted run: the old text tore in 0 of 106 on x64 | `tally/tally.txt:6` | 28 commits, all with the fix | REPORTED |
| B35 | 2 | x64: 0 torn in 212,000,000 good reads | `tally/tally.txt:7` | 28 commits, all with the fix | REPORTED |
| B36 | 2 | arm64: 18 of 241 runs passed 2,000,000 good reads before the first tear, so one x64 job proves little | `tally/tally.txt:3` | 28 commits, all with the fix | REPORTED |
| B37 | 2 | of those 18, 14 are in nightly jobs and 4 in CI jobs; 140 of the 241 runs are nightly, 101 are CI | `tally/tally.txt:3` | 28 commits, all with the fix | REPORTED |
| B38 | 2 | every hosted run: the fixed text, 0 torn in 3,313,329,897 good reads of 347 runs | `tally/tally.txt:10` | 28 commits, all with the fix | REPORTED |
| B39 | 2, 4 | no re-check tore in every hosted run, arm64 | `tally/tally.txt:5` | 28 commits, all with the fix | REPORTED |
| B40 | 2, 4 | no re-check tore in every hosted run, x64 | `tally/tally.txt:9` | 28 commits, all with the fix | REPORTED |
| B41 | 2 | the hosted commits all have the copy and its checks as the fix has them | `tally/history.txt:9` | 28 commits, all with the fix | DETERMINISTIC (git) |
| B42 | 3 | the smallest case, a plain load then an atomic load: 5,560 wrong orders in 40M | `probes/found/lit.txt:3` | no library | REPORTED, PRELIMINARY |
| B43 | 3 | the second run: 15,631 | `probes/found/lit.txt:8` | no library | REPORTED, PRELIMINARY |
| B44 | 3 | both loads atomic: 0 | `probes/found/lit.txt:4` | no library | REPORTED, PRELIMINARY |
| B45 | 3 | with a store between: 0 (first run) | `probes/found/lit.txt:5` | no library | REPORTED, PRELIMINARY |
| B46 | 3 | with a store between: 0 (second run) | `probes/found/lit.txt:10` | no library | REPORTED, PRELIMINARY |
| B47 | 3 | control, the two loads swapped: 229,504 | `probes/found/lit.txt:6` | no library | REPORTED, PRELIMINARY |
| B48 | 3 | whole by ARM's rules and V8's code, not by the JS spec | `../../decisions/0001-frame-channel-contract.md:74` | - | rule |
| B49 | 3 | the calls in the machine code, Node 22.23.4: load, load, load, copy, store, load | `probes/asm/asm.txt:1` | 64dc30e0 | REPORTED |
| B50 | 3 | the calls in the machine code, Node 24.22.1: load, load, load, copy, store, load | `probes/asm/asm.txt:5` | 64dc30e0 | REPORTED |
| B51 | 3 | the calls in the machine code, Node 26.8.2: load, load, load, copy, store, load | `probes/asm/asm.txt:9` | 64dc30e0 | REPORTED |
| B52 | 3 | the calls in the machine code of the old text: the store is not there | `probes/asm/asm.txt:10` | 64dc30e0 - the store | REPORTED |
| B53 | 3 | V8's Atomics.load holds ldar and no ldapr | `probes/asm/asm.txt:13` | Node 26.8.2 | REPORTED |
| B54 | 3 | V8's Atomics.store holds stlr | `probes/asm/asm.txt:14` | Node 26.8.2 | REPORTED |
| B55 | 3 | the producer's publish order is SEQ, PUB, FRAMES, SEQ (since 72136e0) | `tally/history.txt:8` | 64dc30e0 | DETERMINISTIC (git) |
| B56 | 3 | before that it was SEQ, PUB, SEQ, FRAMES (one frame could be given twice: LEDGER B25) | `tally/history.txt:4` | b2c8ebdd | DETERMINISTIC (git) |
| B57 | 3 | produce() has five atomic steps: a load and four writes | `../../LEDGER.md, B25` | ca947a41 (72136e0) | DETERMINISTIC |
| B58 | 4 | the gate fails as decorative if the old text does not tear on arm64 | `../../test/torture/frame-tear.mjs:301` | 64dc30e0 | DETERMINISTIC |
| B59 | 4 | the gate fails if the build with no re-check does not tear, on any CPU | `../../test/torture/frame-tear.mjs:305` | 64dc30e0 | DETERMINISTIC |
| B60 | 4 | the gate on 1.6.0: the old text tore at good read 17 | `../../research/lossless-lane/release-gate/torture.log:134` | ff9a4777 | REPORTED (that it tears: DETERMINISTIC) |
| B61 | 4 | the gate on 1.6.0: the fixed text, 0 torn in 10,000,000 | `../../research/lossless-lane/release-gate/torture.log:135` | ff9a4777 | REPORTED (0 torn: DETERMINISTIC) |
| B62 | 4 | the gate's 25 runs of 2026-12-13: the old text tore in each, at the latest at good read 55,087 | `tally/tally.txt:43` | 4bad1d4b | REPORTED, PRELIMINARY |
| B63 | 4 | the gate's 25 runs of 2026-12-13: the fixed text, 0 torn in 10,000,000 each | `tally/tally.txt:45` | 4bad1d4b | REPORTED, PRELIMINARY |
| B64 | 4 | a broken build in place of the fixed one is caught: 476 torn frames in 10,000,000 | `tier/first-25/c1-live-is-old.log:6` | 4bad1d4b - the store | REPORTED, PRELIMINARY |
| B65 | 4 | a producer that stops is caught: 10,000,000 good reads of 154 frames | `tier/first-25/c4-live-stops.log:6` | 4bad1d4b | REPORTED, PRELIMINARY |
| B66 | 5 | the older gate: 1 torn frame in 418,754 snapshots | `tier/t3/m9-head-t3-torn-seed-190056.err:4` | before the fix; not recorded in the log | REPORTED, PRELIMINARY |
| B67 | 5 | its seed, 190056 | `tier/t3/m9-head-t3-torn-seed-190056.err:6` | the same | REPORTED, PRELIMINARY |
| B68 | 5 | 1 of 200 runs under load | `tally/tally.txt:57` | the same | REPORTED, PRELIMINARY |
| B69 | 5 | it used 512-float frames, the size at which the probe saw 0 torn | `../../LEDGER.md, C8` | the same | REPORTED, PRELIMINARY |
| B70 | 5 | a seed does not replay a race between threads | `../../LEDGER.md, C8` | - | rule |
| B71 | 6 | the control's limit of 20,000,000 reads: 46 of 990 runs under load did not tear, with no fault | `tally/tally.txt:48` | c176ce31, three texts of the gate | REPORTED, PRELIMINARY |
| B72 | 6 | alone: 390 of 390 tore, at the latest at 2.9M | `tally/tally.txt:47` | c176ce31, two texts of the gate | REPORTED, PRELIMINARY |
| B73 | 6 | 4 pairs at once: 120 of 120 tore, one first at good read 20,014,280, past the limit | `tally/tally.txt:51` | c176ce31, a probe loop | REPORTED, PRELIMINARY |
| B74 | 6 | the clock as the only limit: 300 of 300 tore, the latest at 51.7M good reads | `tally/tally.txt:52` | a probe loop | REPORTED, PRELIMINARY |
| B75 | 6 | after the change, the gate's own text under load: 346 of 346 tore | `tally/tally.txt:54` | c176ce31 (5f9cd95) | REPORTED, PRELIMINARY |
| B76 | 6 | one of them first at good read 27,288,457, past the old limit | `tally/tally.txt:54` | c176ce31 (5f9cd95) | REPORTED, PRELIMINARY |
| B77 | 6 | a control that never tears still fails, after 20 s | `tier/limit/after/mutant.log:3` | c176ce31 (5f9cd95) | REPORTED, PRELIMINARY |
| B78 | 6 | a slow hosted runner was red with 0 torn: 616,457 good reads, 1,400,000 asked | `hosted/ft-all.txt:1077` | a91fa9d2 | REPORTED |
| B79 | 6 | that set: 20 of 21 x64 runs read 3.18M to 9.96M different frames | `tally/tally.txt:40` | six runs | REPORTED |
| B80 | 6 | the live build may read for 90 s now, the floor stays | `../../test/torture/frame-tear.mjs:83` | c176ce31 (5f9cd95) | DETERMINISTIC |
| B81 | 7 | cost per call, 16 floats, a producer with no pause: x1.53, good reads x0.52 | `probes/fix/time.log:8` | 5c0442ff against 81ce2778 | REPORTED, PRELIMINARY |
| B82 | 7 | cost per call, 16 floats, a producer with a pause: x1.31, good reads x0.77 | `probes/fix/time.log:11` | 5c0442ff against 81ce2778 | REPORTED, PRELIMINARY |
| B83 | 7 | cost per call, 16 floats, an idle producer: x1.19, good reads x0.84 | `probes/fix/time.log:14` | 5c0442ff against 81ce2778 | REPORTED, PRELIMINARY |
| B84 | 7 | cost per call, 4,096 floats, no pause: x1.04, good reads x0.96 | `probes/fix/time.log:35` | 5c0442ff against 81ce2778 | REPORTED, PRELIMINARY |
| B85 | 7 | 16 floats, no pause: 13.8% of the calls gave false before | `probes/fix/time.log:6` | 81ce2778 | REPORTED, PRELIMINARY |
| B86 | 7 | and 29.2% after | `probes/fix/time.log:7` | 5c0442ff | REPORTED, PRELIMINARY |
| B87 | 7 | 9 rounds of 500 ms, interleaved, a fresh process for each cell | `probes/fix/time.log:3` | 5c0442ff against 81ce2778 | provenance |
| B88 | 5 | the older gate as released in 1.3.2, over 1e6 operations: zero torn frames | `../../CHANGELOG.md, 1.3.2` | 1.3.2 | REPORTED |
| B89 | 5 | the release notes of 1.3.2 call that a proof | `../../CHANGELOG.md, 1.3.2` | 1.3.2 | provenance |
| B90 | 5 | the older gate, under a heavier load: 1 of 10 runs failed | `../../LEDGER.md, C8` | 7f7ba19 | REPORTED, PRELIMINARY |
| B91 | 4 | the gate asks for 1.4 million different frames | `../../test/torture/frame-tear.mjs:80` | c176ce31 (5f9cd95) | DETERMINISTIC |
| B92 | 4 | if the store or the check is moved in Worker.js, the gate stops before it runs | `../../test/torture/frame-tear.mjs:277` | 64dc30e0 | DETERMINISTIC |
| B93 | 4 | off arm64 a miss of the old text is logged as not provable, on its own line; the tier still ends with ok (the loop over TIERS in test/torture.mjs) | `../../test/torture/frame-tear.mjs:302` | 64dc30e0 | DETERMINISTIC |
| B94 | 6 | on arm64 only a clock of 20 s ends a control that does not tear | `../../test/torture/frame-tear.mjs:82` | c176ce31 (5f9cd95) | DETERMINISTIC |
| B95 | 7 | cost per call, 4,096 floats, an idle producer: x1.03, good reads x0.97 | `probes/fix/time.log:41` | 5c0442ff against 81ce2778 | REPORTED, PRELIMINARY |
| B96 | 7 | cost per call, 4,096 floats, a producer with a pause: x1.04, good reads x0.96 | `probes/fix/time.log:38` | 5c0442ff against 81ce2778 | REPORTED, PRELIMINARY |
| B97 | 7 | 64 floats, no pause: 5.0% of the calls gave false before | `probes/fix/time.log:15` | 81ce2778 | REPORTED, PRELIMINARY |
| B98 | 7 | and 30.5% after | `probes/fix/time.log:16` | 5c0442ff | REPORTED, PRELIMINARY |
| B99 | 7 | 16 floats, a producer with a pause: 0.02% of the calls gave false, before | `probes/fix/time.log:9` | 81ce2778 | REPORTED, PRELIMINARY |
| B100 | 7 | 16 floats, a producer with a pause: 0.02% of the calls gave false, after | `probes/fix/time.log:10` | 5c0442ff | REPORTED, PRELIMINARY |
| B101 | 7 | 64 floats, a producer with a pause: 0.02% of the calls gave false, before | `probes/fix/time.log:18` | 81ce2778 | REPORTED, PRELIMINARY |
| B102 | 7 | 64 floats, a producer with a pause: 0.02% of the calls gave false, after | `probes/fix/time.log:19` | 5c0442ff | REPORTED, PRELIMINARY |
| B103 | 1 | a producer with a pause: 1 torn frame, the only one in the 16 cells with a pause (138,273,357 good reads, the sum of their ok) | `probes/found/fc.txt:63` | 626e4413 | REPORTED, PRELIMINARY |
