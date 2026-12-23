# gates-that-fail: the evidence of the article

The article is "Test the test: gates that could not fail, and how I made them". A gate is a test that must stop a wrong build. This folder holds the runs that showed gates, probes and one checker that could not do that, and the runs after the repair. Every number of the article has a row in the table below: the file and line it comes from, the build, and what kind of claim it is. Paths are relative to this folder. A script wrote the table: it looked each line up and stopped when a line did not hold the number.

## Kinds of claim

- **DETERMINISTIC**: a test asserts it on every run of `npm test`, `npm run torture` or `npm run browser`.
- **REPORTED**: counts from one run (or the runs named), with the build. Not a law. The ratios of section 8 are timings on one machine.
- **PRELIMINARY**: the log says that the host was busy. The counts are facts of that run. Many logs do not record the host's state; their rows are REPORTED.
- **story**, **text**: an account in [`LEDGER.md`](../../LEDGER.md), or a line of a file, not a measurement.

## Builds

`Worker.js` is named by the first 8 characters of its sha256. `git show <commit>:Worker.js` gives the ones with a commit.

| build | commit | what |
|---|---|---|
| `bdb10386` | 1eb1be8 | the build of the timings of 2026-12-12. History: no number of section 8 is a property of a release |
| `0b83e1e9`, `8d68a31f` | 082daed, ca4083c | before and after the fix of the ack |
| `81ce2778` | ae59ab5 | the build the order checker was first run on |
| `9f99d99d` | 68b78d8 | a post() that sends and then throws |
| `9ee37b9a`, `ff9a4777` | ab1e9ca, 62b3b73 | 1.5.0 and 1.6.0, a pair of the last step-alloc runs |
| `1aa1f9f3` | 9ce3052 | the build under the WeakRef probe |
| `5ace0b4e` | 41ea17a | the build under the awaited loop |
| `4ff6aa47` | cbc2f4b, also at bd2134c and d54c70f | two of the thread controls, the JIT runs, the new-space runs |
| `512435bb` | ac52340 | the lost-wake control |
| `ca947a41` | 72136e0 | the bench review |
| `c176ce31`, `a33c42e0` | 5f02fe9, 6681eaf | before and after the canvas unit. `cf007d30`: a draft between them, not committed |
| `80f542ed` | d91ca26 | the code of 1.6.0 but for the VERSION line: the full run in [`../lossless-lane/release-gate/`](../lossless-lane/INDEX.md) |
| `94848612` | 7adb4fa | 1.6.1 |

Host: Apple M4 Pro, 12 cores, Node v26.8.2, unless a row says otherwise. Sections 4 and 6 (new space): a Linux arm64 virtual machine with 3 cores, Node v22.23.5, v24.23.0 and v26.8.2. The awaited loop: Node v22.23.5 on Linux arm64. The hosted runs: GitHub Actions, Ubuntu and macOS.

## What is in the folder

| folder | what |
|---|---|
| `checker/` | the thread-order checker: `faults/` planted in it before and after it got a fixed text to count, `wakes/` the second enumerator that found a fault of the walk, `first/` the first walks, one of them cut at 12,000,000 orders |
| `firing/` | controls on real threads: `full/` 100 runs per build, `shape/` the ring that hid the fault and the one that does not, `hosted.txt` two nightly runs |
| `jit/` | the readings of 90 runs with the JIT, the verdict lines of 141 without it, the hosted counts |
| `probes/` | `weakref/` and `await/`: probes that keep what they measure; `range/`: one version range, four sets of tools |
| `counts/` | `new-space/` a GC count that went blind, `burn/` a slow control on the wrong thread, `minimum/` the lowest window |
| `todo/` | gates marked `todo`, a control list that nobody counted, the judge of the torn-frame test |
| `time/` | `var-const/`: with an identical copy and a slow control; `cache-line/`: seven builds in rotated order, no copy, no control; `loop/`: two runs |
| `limits/` | a limit accepted from a trace that was record loss, and a bound that a run corrected |
| `tally/` | the sums over rows and runs: `tally.py`, which runs from this folder |

What was changed in the copies is in [SCRUB.md](SCRUB.md). The scripts other than `tally.py` are a record of what was run: they need a build, a test kit or a virtual machine that is not in the folder. In `firing/` "mutant" is the wrong build and "correct" the right one.

## What this evidence does not show

- **"Exhausted" is the walk's own word.** It means every order of the atomic operations within the bound on forced switches. Orders that only weak memory allows are outside it; the torn frame was one ([`../torn-frame/`](../torn-frame/INDEX.md)).
- **A second enumerator is not a proof.** It agrees on texts small enough to count. A fault that shows only in longer orders passes.
- **0 of 100 on the right build** says that the control does not fire by accident. It does not say that the engine is right: the ring of 16 gave 0 of 10 on a wrong one.
- **The JIT is the cause by an A/B**, with and without it, on three versions. What was freed is known for Node 24 and 26, mostly compiled code. On Node 22 it was that in 3 of 24 readings; in the others old space fell and we do not know why. 0 of 1,175 supports a rate under about 0.3% per version, not "never".
- **The awaited loop is not a fault of Node 22 only.** The four runs are on Node 22, and the same loop read 0 on Node 26. A day later another loop was reported to keep its last value on Node 26. No log of that reading was kept.
- **The slow control on the wrong thread** rests on two lines of a review, probes of 3 to 5 rounds on a busy host. Their own output was not kept.
- **Why the lowest window dips:** the runs show that the sum over all heap spaces dips in windows where new space alone does not. Which space gives the bytes back, and why, was not measured.
- **Four wrong builds of the tear judge survive** its controls. By reading, none of them lets a bad run pass; no run shows it.
- **The loss has no fixed bound.** The losses in G139 and G140 are the most seen in random schedules. With six throws the fallback lost 9 at capacity 4. A real `postMessage` throws before it sends.
- **The cache-line ratios are one run** without a copy or a slow control. With 16-word records two of the half measures were not slower.
- **Retention is read without the JIT**, so what optimized code keeps is not seen. The median of new space does not see an allocation in old space.
- **Not in the article:** "12 records pushed after the throw", whose probe was not kept.

## Who

Claude Code agents wrote the checker, the tests and the probes; other agents reviewed them and planted the faults, and the maintainer made the rulings. The study behind `time/var-const/` came from an agent in Google Antigravity. It counted bytes. We checked the counts and did the timing, and `RESULT.md` there is our verdict. `<antigravity>` stands for that agent's nickname.

## Every number of the article

The line of a `.gz` file is that of the unpacked text.

| id | article section | claim | where | build | tier |
|---|---|---|---|---|---|
| G1 | 1 | 36 faults planted in the checker, one of which timed out: 13 survived every row and every control, five of them faults that lose orders | `tally/tally.txt:2` | checker of 2026-12-13 | REPORTED |
| G2 | 1 | the bound one too low: survived | `checker/faults/before-1.log:3` | checker of 2026-12-13 | REPORTED |
| G3 | 1 | every switch counted as forced: survived | `checker/faults/before-1.log:4` | checker of 2026-12-13 | REPORTED |
| G4 | 1 | messages delivered late: survived | `checker/faults/before-1.log:8` | checker of 2026-12-13 | REPORTED |
| G5 | 1 | throws armed only before the first forced switch: survived | `checker/faults/before-1.log:15` | checker of 2026-12-13 | REPORTED |
| G6 | 1 | no stop before a store: survived | `checker/faults/before-1.log:18` | checker of 2026-12-13 | REPORTED |
| G7 | 1 | after the fix the same five are caught, by the counts of a small fixed text | `tally/tally.txt:3` | 81ce2778 | REPORTED, PRELIMINARY |
| G8 | 1 | with the bound one too low the text gives 736 orders where 3,034 are due | `checker/faults/after.log:12` | 81ce2778 | REPORTED, PRELIMINARY |
| G9 | 1 | one fault survives still (a judge that takes any push as good) | `checker/faults/after.log:25` | 81ce2778 | REPORTED, PRELIMINARY |
| G10 | 1 | the story: a checker that lost orders passed its own tier | `../../LEDGER.md, C10` | - | story |
| G11 | 1 | a second enumerator, written apart from the walk: 19 orders with a wake, the walk 16 | `checker/wakes/enum2.log:6` | prototype of B5b | REPORTED |
| G12 | 1 | the walk after the fix: 19 | `checker/wakes/enum3-variants.log:8` | prototype of B5b; the log names no hash | REPORTED |
| G13 | 1 | on the files of 1.6.1: enumerator, model, constant and walk all 490 | `checker/wakes/enum-161.log:14` | tier MO's files at 7adb4fa | REPORTED, PRELIMINARY |
| G14 | 1 | the line of the fix removed from 1.6.1: the walk finds 487 of 490 | `checker/wakes/enum-161.log:29` | the same, the line cut from mb-orders-thread.mjs | REPORTED, PRELIMINARY |
| G15 | 1 | the tier's own self-check refuses that walk | `checker/wakes/enum-final.log:16` | prototype of B5b | REPORTED, PRELIMINARY |
| G16 | 1 | the four counts are asserted on every run of the tier: 490, 1,220, 380, 150 | `../lossless-lane/release-gate/torture.log:212` | since ac52340 | DETERMINISTIC |
| G17 | 1 | the story: orders with a wake in them were skipped | `../../LEDGER.md, C13` | - | story |
| G18 | 2 | tier MO on the release: 42 rows, 39 controls, 37 throws at post sites, 0 bad; 12 rows are walked twice, 54 walks in all (the tier asserts the verdicts, not these counts) | `tally/tally.txt:5` | 80f542ed | REPORTED |
| G19 | 2 | the fixed text: 100, 736, 3,034, 12,244, 2,731 and 2,498 orders | `../lossless-lane/release-gate/torture.log:212` | 80f542ed | DETERMINISTIC |
| G20 | 2 | the handover, walked to the end: 3,368,526 orders, 0 bad | `../lossless-lane/release-gate/orders.log:101` | 80f542ed | REPORTED |
| G21 | 2 | terminate() during the handover, cut to fit: 18,850 orders, exhausted (sealT) | `../lossless-lane/release-gate/orders.log:10` | 80f542ed | REPORTED |
| G22 | 2 | terminate() during the handover, cut to fit: 98,903 orders, exhausted (sealTD) | `../lossless-lane/release-gate/orders.log:102` | 80f542ed | REPORTED |
| G23 | 2 | terminate() during the handover, cut to fit: 335,690 orders, exhausted (sealS) | `../lossless-lane/release-gate/orders.log:103` | 80f542ed | REPORTED |
| G24 | 2 | terminate() during the handover, cut to fit: 239,667 orders, exhausted (sealS1) | `../lossless-lane/release-gate/orders.log:104` | 80f542ed | REPORTED |
| G25 | 2 | before the cut: 12,000,000 orders, 0 bad, CAPPED: not a finished search | `checker/first/xp2.txt:5` | 81ce2778 | REPORTED, PRELIMINARY |
| G26 | 2 | a control: a walk that was cut short is refused | `../lossless-lane/release-gate/torture.log:306` | 80f542ed | DETERMINISTIC |
| G27 | 2 | what the checker does not cover | `../../LEDGER.md, C9` | - | story |
| G28 | 3 | two writers on one lane: 100 of 100 on the wrong build, 0 of 100 on the right one | `tally/tally.txt:8` | 4ff6aa47 | REPORTED |
| G29 | 3 | TAIL stored before the copy: 100 of 100 on the wrong build, 0 of 100 on the right one | `tally/tally.txt:10` | 4ff6aa47 | REPORTED |
| G30 | 3 | ARMED read too early: 100 of 100 on the wrong build, 0 of 100 on the right one | `tally/tally.txt:9` | 512435bb | REPORTED |
| G31 | 3 | the lost wake shows within 5 records; a right run takes 1,050 to 1,602 ms | `tally/tally.txt:9` | 512435bb | REPORTED |
| G32 | 3 | its first shape, a ring of 16 records of 3 words that also reads ARMED later, fired in 0 of 10 runs | `firing/shape/trial-plain-cap16-w3.log:59` | 512435bb | REPORTED |
| G33 | 3 | a ring of 1 with 1,024 words: 10 of 10, the right build 0 of 10 | `firing/shape/trial-cap1-w1024.log:59` | 512435bb | REPORTED |
| G34 | 3 | capacity 1, 3 words: 4 of 5 | `firing/shape/other-shapes.log:4` | 512435bb | REPORTED, PRELIMINARY |
| G35 | 3 | capacity 16, 1,024 words: 0 of 5 | `firing/shape/other-shapes.log:28` | 512435bb | REPORTED, PRELIMINARY |
| G36 | 3 | why: at capacity 2 or more a later push heals the lost wake | `../../LEDGER.md, C17` | - | story |
| G37 | 3 | hosted, C1-r on macOS, run 49230761520: 87 fired, 13 retired the lane first, the right build 0 | `firing/hosted.txt:4` | 723a789 | REPORTED |
| G38 | 3 | hosted, C1-r on Linux, run 49230761520: 100 fired, 0 retired the lane first, the right build 0 | `firing/hosted.txt:5` | 723a789 | REPORTED |
| G39 | 3 | hosted, C2-r on macOS, run 49230761520: 100 fired, 0 retired the lane first, the right build 0 | `firing/hosted.txt:6` | 723a789 | REPORTED |
| G40 | 3 | hosted, C2-r on Linux, run 49230761520: 100 fired, 0 retired the lane first, the right build 0 | `firing/hosted.txt:3` | 723a789 | REPORTED |
| G41 | 3 | hosted, C1-r on macOS, run 49449006844: 88 fired, 12 retired the lane first, the right build 0 | `firing/hosted.txt:9` | 512435bb (ac52340) | REPORTED |
| G42 | 3 | hosted, C1-r on Linux, run 49449006844: 99 fired, 1 retired the lane first, the right build 0 | `firing/hosted.txt:10` | 512435bb (ac52340) | REPORTED |
| G43 | 3 | hosted, C2-r on macOS, run 49449006844: 100 fired, 0 retired the lane first, the right build 0 | `firing/hosted.txt:8` | 512435bb (ac52340) | REPORTED |
| G44 | 3 | hosted, C2-r on Linux, run 49449006844: 100 fired, 0 retired the lane first, the right build 0 | `firing/hosted.txt:11` | 512435bb (ac52340) | REPORTED |
| G45 | 3 | a control the engine stops in time | `../../LEDGER.md, D12` | - | story |
| G46 | 4 | with the JIT, Node 22: 24 of 684 readings ended below their start; compiled code or trusted space fell in 3 | `tally/tally.txt:12` | 4ff6aa47 | REPORTED |
| G47 | 4 | with the JIT, Node 24: 27 of 687 readings ended below their start; compiled code or trusted space fell in 25 | `tally/tally.txt:13` | 4ff6aa47 | REPORTED |
| G48 | 4 | with the JIT, Node 26: 23 of 683 readings ended below their start; compiled code or trusted space fell in 17 | `tally/tally.txt:14` | 4ff6aa47 | REPORTED |
| G49 | 4 | together 74 of 2,054 | `tally/tally.txt:15` | 4ff6aa47 | REPORTED |
| G50 | 4 | without the JIT, Node 22: 0 of 1,175 in 47 runs | `tally/tally.txt:16` | 4ff6aa47 | REPORTED |
| G51 | 4 | without the JIT, Node 24: 0 of 1,175 in 47 runs | `tally/tally.txt:17` | 4ff6aa47 | REPORTED |
| G52 | 4 | without the JIT, Node 26: 0 of 1,175 in 47 runs | `tally/tally.txt:18` | 4ff6aa47 | REPORTED |
| G53 | 4 | hosted, with the JIT, controls included: 14 of 186 on macOS, Node 22 | `jit/hosted.txt:1` | five ci runs of 2026-12-14 and 15 | REPORTED |
| G54 | 4 | 0 to 8 of 175 to 183 in the other seven jobs; the highest | `jit/hosted.txt:5` | the same runs | REPORTED |
| G55 | 4 | a reading without the three flags is refused | `../../test/torture/harness.mjs, --no-opt", "--no-maglev` | since ec2d23b | DETERMINISTIC |
| G56 | 4 | the cause, and what 0 of 1,175 supports | `../../LEDGER.md, D11` | - | story |
| G57 | 5 | a probe that reads deref() between the settles: 1,792 of 1,792 objects alive after six settles, in 300 of 300 runs | `tally/tally.txt:20` | 1aa1f9f3 | REPORTED |
| G58 | 5 | counted by a FinalizationRegistry: 0 alive in 300 of 300 | `tally/tally.txt:21` | 1aa1f9f3 | REPORTED, PRELIMINARY |
| G59 | 5 | an awaited loop on Node 22.23.5 keeps its last payload, run 1 of 4 | `probes/await/node-22-1.txt:2` | 5ace0b4e | REPORTED |
| G60 | 5 | an awaited loop on Node 22.23.5 keeps its last payload, run 2 of 4 | `probes/await/node-22-2.txt:2` | 5ace0b4e | REPORTED |
| G61 | 5 | an awaited loop on Node 22.23.5 keeps its last payload, run 3 of 4 | `probes/await/node-22-3.txt:2` | 5ace0b4e | REPORTED |
| G62 | 5 | an awaited loop on Node 22.23.5 keeps its last payload, run 4 of 4 | `probes/await/node-22-4.txt:2` | 5ace0b4e | REPORTED |
| G63 | 5 | a loop that never calls the engine keeps it too | `probes/await/node-22-1.txt:6` | none | REPORTED |
| G64 | 5 | the payload made in a function of its own: 0 | `probes/await/node-22-1.txt:4` | 5ace0b4e | REPORTED |
| G65 | 5 | the first loop on Node 26.8.2: 0 | `probes/await/node-26-and-24.log:8` | 5ace0b4e | REPORTED |
| G66 | 5 | NOT Node 22 only: the same trap was reported on Node 26 a day later, in another loop | `../../LEDGER.md, D13` | - | story |
| G67 | 5 | after the cure that control reads 2, as pinned (the first of 10 equal lines; 2 of the 10 runs on a busy host) | `probes/await/after-10-runs.log:2` | wave 4; Node v26.8.2 by the ledger | REPORTED |
| G68 | 5 | gc-profiler 1.15.0: torture passes 4 of 5 | `probes/range/versions.log:3` | 7f7ba19 | REPORTED, PRELIMINARY |
| G69 | 5 | 1.15.0 with the newer lite-leak: torture passes 5 of 5 | `probes/range/versions.log:4` | 7f7ba19 | REPORTED, PRELIMINARY |
| G70 | 5 | 1.16.0, which the range ^1.11.0 also allows: torture passes 0 of 5 | `probes/range/versions.log:10` | 7f7ba19 | REPORTED, PRELIMINARY |
| G71 | 5 | 1.16.0 with longer windows: torture passes 1 of 5 | `probes/range/versions.log:15` | 7f7ba19 | REPORTED, PRELIMINARY |
| G72 | 5 | the one failure on 1.15.0 is a real defect, the torn frame | `probes/range/versions.log:2` | 7f7ba19 | REPORTED, PRELIMINARY |
| G73 | 5 | the tools are pinned exactly since | `../../package.json, @zakkster/lite-gc-profiler` | - | text |
| G74 | 6 | the box control that must allocate read 0 collections in 3 of 12 runs, after another gate had moved away | `tally/tally.txt:24` | lane T on d54c70f | REPORTED |
| G75 | 6 | before the move: 0 of 12 | `tally/tally.txt:23` | d54c70f | REPORTED |
| G76 | 6 | in the three runs 51 to 64 MB went by between two scavenges; the window allocates 64 MB | `tally/tally.txt:26` | lane T on d54c70f | REPORTED |
| G77 | 6 | before the move: 0.5 to 2 MB | `tally/tally.txt:25` | d54c70f | REPORTED |
| G78 | 6 | new space pinned to 1 MB: 61 or 62, and 122 or 124, in 96 of 96 runs, main and worker | `tally/tally.txt:27` | lane T | REPORTED |
| G79 | 6 | 2 MB reads 30, and the tier says so | `counts/new-space/pin-2MB.err:40` | lane T, the pin overridden | REPORTED |
| G80 | 6 | the floor of 41 is asserted | `../../test/torture/mailbox-alloc.mjs, const BOX_MIN` | since ec2d23b | DETERMINISTIC |
| G81 | 6 | a slow control in the consumer: 0.89 to 0.95 of the rate; in the producer: 0.57 to 0.58 (Firefox, 4 KiB records) | `counts/burn/review-point-5.txt:2` | ca947a41 | REPORTED, PRELIMINARY |
| G82 | 6 | the second half of it | `counts/burn/review-point-5.txt:3` | ca947a41 | REPORTED, PRELIMINARY |
| G83 | 6 | the lowest of six windows: 13.895 on the old build, 15.655 on the new, FAIL | `tally/tally.txt:29` | c176ce31, cf007d30 | REPORTED |
| G84 | 6 | the same pair, another run: HELD | `tally/tally.txt:30` | c176ce31, cf007d30 | REPORTED |
| G85 | 6 | one build against its own copy: 0.85 bytes apart, the margin is 0.5; the gate held only because the lower one was the new one | `tally/tally.txt:32` | c176ce31 twice | REPORTED |
| G86 | 6 | the build that landed held, 14.611 against 15.651, its windows from 14.611 | `../canvas-audits/gates/a33c42e0/step-alloc.txt:7` | a33c42e0 | REPORTED |
| G87 | 6 | the old probe again: 2 of 6 FAIL | `tally/tally.txt:33` | c176ce31 / a33c42e0, 9ee37b9a / ff9a4777 | REPORTED |
| G88 | 6 | the median of new space only: 6 of 6 HELD, the same-build medians 16.020 to 16.021 | `tally/tally.txt:34` | the same pairs | REPORTED |
| G89 | 6 | the same-build lanes, windows 4 to 10: in 94 of 336 the sum over all heap spaces is below 15.9, and new space alone reads 16.02 in each | `tally/tally.txt:35` | the same pairs | REPORTED |
| G90 | 6 | a GC count is bytes over the size of new space | `../../LEDGER.md, D21` | - | story |
| G91 | 6 | a burn on the wrong thread | `../../LEDGER.md, D26` | - | story |
| G92 | 6 | the lowest window | `../../LEDGER.md, D40` | - | story |
| G93 | 7 | 27 gates marked todo on the old engine: fail 0, exit 0 | `tally/tally.txt:37` | engine before B3b-1 | REPORTED |
| G94 | 7 | the marks removed: fail 27, exit 1 | `tally/tally.txt:38` | engine before B3b-1 | REPORTED, PRELIMINARY |
| G95 | 7 | on the new engine: fail 0, todo 0 | `tally/tally.txt:39` | B3b-1 | REPORTED, PRELIMINARY |
| G96 | 7 | an empty list of controls is a failure now | `todo/browser/none.log:3` | wave 8 | REPORTED |
| G97 | 7 | it still says 0 of 0 | `todo/browser/none.log:4` | wave 8 | REPORTED |
| G98 | 7 | one control lost to a typo: 24, 25 are due | `todo/browser/typo.log:7` | wave 8 | REPORTED |
| G99 | 7 | the exit codes: 1 without controls; the typo 1, the right list 0 | `todo/browser/rc.log:2` | wave 8 | REPORTED |
| G100 | 7 | 36 and 29 controls are due now | `../../test/browser/run.mjs, CONTROLS = ` | 1.6.1 | DETERMINISTIC |
| G101 | 7 | fewer or more is a failure | `../../test/browser/run.mjs, held !== CONTROLS[page]` | 1.6.1 | DETERMINISTIC |
| G102 | 7 | a wrong build of the tear judge that the moved controls catch: r03 | `todo/tear/mutants.txt:4` | wave 8 | REPORTED |
| G103 | 7 | a wrong build of the tear judge that the moved controls catch: r06 | `todo/tear/mutants.txt:7` | wave 8 | REPORTED |
| G104 | 7 | a wrong build of the tear judge that the moved controls catch: r07 | `todo/tear/mutants.txt:8` | wave 8 | REPORTED |
| G105 | 7 | a wrong build of the tear judge that the moved controls catch: r08 | `todo/tear/mutants.txt:9` | wave 8 | REPORTED |
| G106 | 7 | a wrong build of the tear judge that the moved controls catch: r15 | `todo/tear/mutants.txt:15` | wave 8 | REPORTED |
| G107 | 7 | a wrong build of the tear judge that the moved controls catch: r19 | `todo/tear/mutants.txt:19` | wave 8 | REPORTED |
| G108 | 7 | the first seven controls passed all six of those builds | `tally/tally.txt:41` | wave 8 | REPORTED |
| G109 | 7 | 18 wrong builds: 14 caught, four survive | `tally/tally.txt:40` | wave 8 | REPORTED |
| G110 | 7 | a control's value stands next to the limit it holds | `../../test/torture/frame-tear.mjs, d producer that dies` | 1.6.1 | DETERMINISTIC |
| G111 | 7 | gates marked todo | `../../LEDGER.md, C4` | - | story |
| G112 | 7 | what the first controls let through | `../../LEDGER.md, C26` | - | story |
| G113 | 7 | a control list that nobody counts | `../../LEDGER.md, C28` | - | story |
| G114 | 8 | push: 204 bytes of bytecode with var, 238 with const and let | `time/var-const/RESULT.md:30` | bdb10386 | REPORTED; run 1 and the byte counts PRELIMINARY, run 2 QUIET |
| G115 | 8 | its time: 1.012 / 1.016 of var, an identical copy 1.002 / 1.008, the slow control 1.497 / 1.507 | `time/var-const/RESULT.md:55` | bdb10386 | REPORTED; run 1 and the byte counts PRELIMINARY, run 2 QUIET |
| G116 | 8 | drain: 1.004 / 1.000, the slow control 2.571 / 2.560 | `time/var-const/RESULT.md:56` | bdb10386 | REPORTED; run 1 and the byte counts PRELIMINARY, run 2 QUIET |
| G117 | 8 | a case with larger code is 15% faster | `time/var-const/RESULT.md:37` | a micro case | REPORTED; run 1 and the byte counts PRELIMINARY, run 2 QUIET |
| G118 | 8 | where it is real: 2 to 5% with only the first compiler | `time/var-const/RESULT.md:61` | bdb10386 | REPORTED; run 1 and the byte counts PRELIMINARY, run 2 QUIET |
| G119 | 8 | time per record against the old build, HEAD cached only: 1.19 (4-word records, capacity 1,024, idle consumer) | `time/cache-line/out.txt:6` | bdb10386 + the change | REPORTED |
| G120 | 8 | time per record against the old build, ARMED moved only: 1.03 (4-word records, capacity 1,024, idle consumer) | `time/cache-line/out.txt:7` | bdb10386 + the change | REPORTED |
| G121 | 8 | time per record against the old build, both: 0.56 (4-word records, capacity 1,024, idle consumer) | `time/cache-line/out.txt:8` | bdb10386 + the change | REPORTED |
| G122 | 8 | time per record against the old build, HEAD stored once per drain: 1.41 (4-word records, capacity 1,024, idle consumer) | `time/cache-line/out.txt:9` | bdb10386 + the change | REPORTED |
| G123 | 8 | time per record against the old build, every 32 records: 1.28 (4-word records, capacity 1,024, idle consumer) | `time/cache-line/out.txt:10` | bdb10386 + the change | REPORTED |
| G124 | 8 | a loop in place: the longest gap on main 77.3 ms, a 1 ms timer ran 178 times in a second | `time/loop/w1-run2.txt:29` | prototype | REPORTED |
| G125 | 8 | a wait that wakes itself: 1.4 ms, 999 times | `time/loop/w1-run2.txt:27` | prototype | REPORTED |
| G126 | 8 | a loop in place: the longest gap on main 43.2 ms, a 1 ms timer ran 221 times in a second | `time/loop/w1.txt:33` | prototype | REPORTED |
| G127 | 8 | a wait that wakes itself: 1.1 ms, 999 times | `time/loop/w1.txt:31` | prototype | REPORTED |
| G128 | 8 | half measures on a shared line | `../../LEDGER.md, A6` | - | story |
| G129 | 8 | byte counts offered as proof | `../../LEDGER.md, A10` | - | story |
| G130 | 8 | the loop in place, refused | `../../LEDGER.md, A14` | - | story |
| G131 | 9 | 8 records accepted where 4 fit, and 0 come out | `limits/ack/probes-before.txt:3` | 0b83e1e9 (082daed) | REPORTED |
| G132 | 9 | the other case: the window stays 6 of 8 | `limits/ack/probes-before.txt:4` | 0b83e1e9 (082daed) | REPORTED |
| G133 | 9 | after the fix: 8 come out | `limits/ack/probes-after.txt:3` | 8d68a31f (ca4083c) | REPORTED |
| G134 | 9 | and the window is 8 | `limits/ack/probes-after.txt:4` | 8d68a31f (ca4083c) | REPORTED |
| G135 | 9 | it was first accepted as a limit, from a trace in prose | `../../LEDGER.md, B1` | - | story |
| G136 | 9 | the law that came of it | `../../LEDGER.md, law 2` | - | text |
| G137 | 9 | a post() that sends and then throws, every order at capacity 2: 3,727 of 8,372 bad | `limits/sends-then-throws/orders.log:12` | 9f99d99d (68b78d8); the same counts on 81ce2778 by the ledger | REPORTED, PRELIMINARY |
| G138 | 9 | the same counts on the release | `../lossless-lane/release-gate/orders.log:117` | 80f542ed | REPORTED |
| G139 | 9 | one throw, a lane that ended retired: at most 3, 5 and 9 records lost at capacity 1, 2 and 4 in 200,000 random schedules per run, 2 x capacity + 1 | `tally/tally.txt:43` | wave 3c; the log names the file only | REPORTED |
| G140 | 9 | one throw on the fallback: at most 2, 3 and 5, capacity + 1 | `tally/tally.txt:44` | wave 3c | REPORTED |
| G141 | 9 | the first text said 2 x capacity: its schedules could not show more | `../../LEDGER.md, E6` | - | story |
