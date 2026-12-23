# canvas-audits: the evidence of the article

The article is "Two canvases, one control each: what four audits found in a finished worker library". Outside agents attacked the library before its releases, and a second agent reviewed every fix. This folder holds our verdicts, the cases they cite, and the runs of the fixes that failed. Every number of the article has a row in the table below: the file and line it comes from, the build, and what kind of claim it is. Paths are relative to this folder. A script wrote the table: it looked each line up and stopped when a line did not hold the number.

## Kinds of claim

- **DETERMINISTIC**: a test asserts it on every run of `npm test`.
- **REPORTED**: counts from one run (or the runs named), with the build. Not a law. Nothing here was timed.
- **PRELIMINARY**: the log, or the note about the run, says that the host was busy. The counts are facts of that run. Many logs do not record the host's state. Their rows are REPORTED unless a note about the run says that the host was busy; for the third review, A29, the refused rule of A30 and the A33 matrix we found no note that settles it.
- **ruling**, **story**: a decision or an account in [`LEDGER.md`](../../LEDGER.md), not a measurement.

## Builds

`Worker.js` is named by the first 8 characters of its sha256. `git show <commit>:Worker.js` gives the ones with a commit.

| build | commit | what |
|---|---|---|
| `bdb10386` | 1eb1be8 | the build of the audit of 2026-12-12, before the mailbox was released |
| `1e3403c5` | dcc4f35 | the build of the audit of 2026-12-15 |
| `ca947a41` | 72136e0 | the build on which two ring producers could stop each other |
| `9ee37b9a` | v1.5.0 | 1.5.0; two ring consumers could stop the channel |
| `a91fa9d2` | 248426c | the fix for two consumers. `82727701`: a draft with the same `frameChannel` code, not committed |
| `c176ce31` | 5f02fe9 | the build before the canvas unit |
| `21de5e57`, `7fd47700`, `c11c1b23`, `cf007d30` | none | the canvas unit as it was in the four rejected reviews, in order |
| `d7fed48c`, `1fc42f73`, `44000411` | none | the canvas prototypes with the rule of A29, with the rule of A30, and without either. The logs do not name them: the hashes are of the files kept beside the runs |
| `8be72689`, `605abfdb`, `1b79b4dd`, `64f14d86` | none | rules E, M and N of A33, and the draft `fixT` of A32 |
| `a33c42e0` | 6681eaf | the canvas unit as it landed, and the build of the audit of 2026-12-21 |
| `80f542ed` | d91ca26 | the code of 1.6.0 but for the VERSION line |
| `ff9a4777` | v1.6.0 | 1.6.0 |
| `64dc30e0` | e305b73 | the build that the audit of 2026-12-22 attacked |
| `8c37fbbe` | 51becc0 | the build on which we checked that audit; `ed0a95d4` is this build with the fix tried for FB-2, `eea8ffc6` with the one for FB-1 |

In the logs of the browser cases `new` is the build under test, also when that is an old one, and `old` is the release it was compared with: 1.4.0 in `gates/`, 1.5.0 in `audits/2026-12-21/`. The cases V07 to V24 in `gates/` are rows of the verdicts of 2026-12-15.

Host: Apple M4 Pro, 12 cores, Node v26.8.2 (the audit cases of 2026-12-15, 2026-12-21 and 2026-12-22 also Node 22 and 24), Playwright's Chromium 151.0.7922.34 and Firefox 153.0. The hosted runs: GitHub Actions, Ubuntu, Node 26.8.2, the same two browser builds.

## The audits

The agents' own reports are not published. In our words:

| date | who attacked | what came back | what we made of it |
|---|---|---|---|
| 2026-12-12 | an agent in Google Antigravity | 11 findings, 01 to 11, and a list of advice, on the unreleased mailbox | 10 confirmed, some of them by reading. For the eleventh, a flaky test, the symptom was real and the cause was not. Its advice was taken in part ([verdicts](audits/2026-12-12/VERDICTS.md)) |
| 2026-12-15 | Claude Fable, and the Antigravity agent | 50 findings (30 and 20) | 39 rows, all confirmed, and one more from their unproven lists. Five were high, all five also in the released 1.4.0. The nine canvas rows of section 3 are among them ([verdicts](audits/2026-12-15/VERDICTS.md)) |
| 2026-12-21 | the same two | 18 findings | 15 rows, all confirmed: two medium, both as old as 1.5.0, the rest low ([verdicts](audits/2026-12-21/VERDICTS.md)) |
| 2026-12-22 | Claude Fable | 3 findings, from an audit of the changes after 1.6.0, all low, and a list of six unproven leads | all 3 confirmed, all as old as 1.6.0. Of the leads, three confirmed, two of them parts of the first finding; two plausible; the sixth, which the auditor read as by design, has no verdict of ours. One more small change found by the check. The maintainer ruled "ship and document" for two of the findings and for the small change; the third was a wrong count in a text ([verdicts](audits/2026-12-22/VERDICTS.md)) |

In the verdicts of 2026-12-15, FAB-n is a finding of Claude Fable and F01 to F20 are the Antigravity agent's; in those of 2026-12-21, FA-n is Claude Fable's and N-n the Antigravity agent's; in those of 2026-12-22, FB-n is a finding of Claude Fable, U1 to U6 its unproven leads, and V-1 is ours. A case id with three digits starts with F for Claude Fable's and with N for the other's. In the first audit all findings are the Antigravity agent's. V and R are ours. `<antigravity>` stands for that agent's nickname.

## What is in the folder

| folder | what | how it was run |
|---|---|---|
| `audits/` | our verdicts of the four audits, the cases of ours that the article cites, and their output. `2026-12-12/batch.txt` is a cut copy; `2026-12-15/token/`: the token in the offer, refused as A22 | the cases of 2026-12-15, 2026-12-21 and 2026-12-22: each on Node 22, 24 and 26, or in both browsers (for 2026-12-22 the logs are those of Node 26; `results-1.tsv` and `results-2.tsv` have the other rows); those of 2026-12-12 on Node 26 |
| `review/` | the four rejected reviews of the canvas unit: the reviewer's program and what it printed on the old build and the new. `3-replay/again/`: the same program, run a second time | `node <program>` against one build |
| `refused/` | four canvas rules that a run refused (LEDGER A29, A30, A32, A33) | in both browsers |
| `gates/` | the canvas cases before and after, 70 mutants, bytes per frame | `gates/a33c42e0/run.log` lists them |
| `handlers/` | a handler that registers itself again: the tests on the old build and the fixed one, and bytes per message | `node --test`, `alloc.mjs` |
| `consumers/` | two ring consumers on one transport: the fixed grid (`oc`), a real worker (`oc-handle`), two random programs (`fuzz2c`, `fz`). In `fz` a name ending in A is the old build, in B the new one | Node, both browsers |
| `producers/` | two ring producers: two smaller fixes with and without the other rules. The logs name neither Node nor the build; the note of the run does: Node v26.8.2, variants that `mkvar.py` makes from `ca947a41` | `fuzz.mjs`, seeded |
| `hosted/` | the browser job of the release commit, and the count of the controls in seven hosted runs | `gh run view --job <job> --log` |
| `tally/` | the sums over rows and runs | `tally.py`, which runs from this folder |

What was changed in the copies is in [SCRUB.md](SCRUB.md). The scripts other than `tally.py` are a record of what was run: they need a build, a test kit or a page that is not in the folder.

## What this evidence does not show

- **Not every rejected review needed two controls.** The hang of the first review takes one control, whose listener registers itself again. The second, third and fourth took two. Say "three of the four".
- **HELD is not a proof.** It means that the case did not find its defect on that build. The reviews show how much that leaves: a prototype passed all 32 checks of `WT-canvas.mjs` with the walk that never ends in it (LEDGER B32).
- **The mutants** are those we thought of. The one that mattered had been written off by reading.
- **Two ring consumers:** the fix is not free. In 96,000 random schedules with mixed modes, mixed versions or both, 329 stop only on the new build and 9,984 only on the old one. 33,907 stop on both. The 24 mixed rows of `fz-2000.txt` (48,000 schedules, whose handlers also build and dispose) give 255, 4,069 and 16,485; they are not in the sums, because there the two builds do not keep the same ends alive. The README of 1.5.0 asked for the same `mode` on both ends; since 1.6.0 the ends may differ in `mode`. We found no sentence in it about two versions on one transport. (An earlier text of this file said that the README asks for one mode and one version. It does not.) On a bare transport, with no `post()` and `on()`, the fix lowers the count and does not end it.
- **Bytes per message** are from Node on one machine. The browsers were not measured.
- **The 0 of 9 before** is by selection: the nine cases are those that found a defect.
- **The control that passed** did so once, on one hosted run. We could not repeat it on our machine. What the change shows is that the test no longer depends on the time the browser gives: it hands the loop a time 1,000 seconds back.

## Who

Claude Fable and an agent in Google Antigravity attacked the code. Claude Opus checked every finding of the four audits before any change, by a run or, where the verdict says so, by reading. Claude Code agents wrote the fixes; another agent and the maintainer reviewed them, and the maintainer made the rulings.

## Every number of the article

The line of a `.gz` file is that of the unpacked text.

| id | article section | claim | where | build | tier |
|---|---|---|---|---|---|
| C1 | 2 | review 1 of the unit, REJECTED: a resize listener that takes itself off and registers again is called to the cap of 2,000; ONE control | `review/1-listener/run1.log:25` | 21de5e57 | REPORTED, PRELIMINARY |
| C2 | 2 | the build before: 1 call | `review/1-listener/run1.log:3` | c176ce31 | REPORTED, PRELIMINARY |
| C3 | 2 | review 2, REJECTED: a second control made late, then a resize: the picture is gone (chromium) | `review/2-size/run.log:5` | 7fd47700 | REPORTED, PRELIMINARY |
| C4 | 2 | the build before keeps it (chromium) | `review/2-size/run.log:3` | c176ce31 | REPORTED, PRELIMINARY |
| C5 | 2 | review 3, REJECTED: two canvases, one control each, made in turn: both controls get the first canvas, the second stays empty (chromium) | `review/3-replay/out-b1-Worker-c11c1b23.txt:1` | c11c1b23 | REPORTED |
| C6 | 2 | review 3, a callback that disposes, awaits and asks again: the worker hangs (chromium) | `review/3-replay/out-b1-Worker-c11c1b23.txt:1` | c11c1b23 | REPORTED |
| C7 | 2 | review 2, REJECTED: a second control made late, then a resize: the picture is gone (firefox) | `review/2-size/run.log:6` | 7fd47700 | REPORTED, PRELIMINARY |
| C8 | 2 | the build before keeps it (firefox) | `review/2-size/run.log:4` | c176ce31 | REPORTED, PRELIMINARY |
| C9 | 2 | review 3, REJECTED: two canvases, one control each, made in turn: both controls get the first canvas, the second stays empty (firefox) | `review/3-replay/out-b1-Worker-c11c1b23.txt:2` | c11c1b23 | REPORTED |
| C10 | 2 | review 3, a callback that disposes, awaits and asks again: the worker hangs (firefox) | `review/3-replay/out-b1-Worker-c11c1b23.txt:2` | c11c1b23 | REPORTED |
| C11 | 2 | review 4, REJECTED: a waiting control that is disposed and kept holds the old canvas | `review/4-waiting/out-shapes.txt:31` | cf007d30 | REPORTED |
| C12 | 2 | it was freed on the build before | `review/4-waiting/out-shapes.txt:16` | c176ce31 | REPORTED |
| C13 | 2 | and is freed after the fix | `review/4-waiting/out-shapes-a33c42e0.txt:14` | a33c42e0 | REPORTED |
| C14 | 2 | 19 of 19 old canvases kept alive | `review/4-waiting/out-cells-cf007d30.txt:19` | cf007d30 | REPORTED |
| C15 | 4 | a mutant of the replay guard passes all 230 tests | `review/4-waiting/out-tests-mNoSkip.txt:1385` | cf007d30 - the guard | REPORTED |
| C16 | 4 | what it does: a waiting control's onVisibility listener is called with true | `review/4-waiting/out-cells-mNoSkip.txt:15` | cf007d30 - the guard | REPORTED |
| C17 | 4 | it had been called equivalent by reading | `../../LEDGER.md, D41` | - | story |
| C18 | 2 | the gate for the kept canvas | `../../test/Worker.test.js, W8-E4-14` | since 6681eaf | DETERMINISTIC |
| C19 | 4 | the gate for the guard | `../../test/Worker.test.js, W8-E4-15` | since 6681eaf | DETERMINISTIC |
| C20 | 2 | the four rounds and what each one ran | `../../LEDGER.md, D39` | - | story |
| C21 | 3 | a second adoptCanvas() that throws: a program whose loop reads ctl.canvas, and which draws on the second canvas today, gets the error instead (chromium) | `refused/A29-CA-WT.txt:3` | d7fed48c | REPORTED |
| C22 | 3 | a second adoptCanvas() that throws: a program whose loop reads ctl.canvas, and which draws on the second canvas today, gets the error instead (firefox) | `refused/A29-CA-WT.txt:4` | d7fed48c | REPORTED |
| C23 | 3 | a new canvas that drops every loop and listener: 0 of 8 (four programs, two browsers) work | `tally/tally.txt:6` | 1fc42f73 | REPORTED |
| C24 | 3 | without the rule: 8 of 8 | `tally/tally.txt:7` | 44000411 | REPORTED |
| C25 | 3 | the last canvas for every late control: the callback in a timer runs 37, then 68 times, without end (chromium) | `review/3-replay/again/b1-c11c.txt:1` | c11c1b23 | REPORTED |
| C26 | 3 | the last canvas for every late control: the callback in a timer runs 35, then 66 times, without end (firefox) | `review/3-replay/again/b1-c11c.txt:2` | c11c1b23 | REPORTED |
| C27 | 3 | P5, a callback that disposes and asks again at once: 50 of 50 capped calls (chromium) | `refused/A32-b2-c176ce31.txt:1` | c176ce31 | REPORTED |
| C28 | 3 | P5, a callback that disposes and asks again at once: 50 of 50 capped calls (chromium) | `refused/A32-b2-c11c1b23.txt:1` | c11c1b23 | REPORTED |
| C29 | 3 | P5, a callback that disposes and asks again at once: 50 of 50 capped calls (chromium) | `refused/A32-b2-64f14d86-fixT.txt:1` | 64f14d86-fixT | REPORTED |
| C30 | 3 | P5 now: 1 call, then 2 after a second canvas (chromium) | `refused/A32-b2-a33c42e0.txt:1` | a33c42e0 | REPORTED |
| C31 | 3 | P6, a waiting control and a paused old canvas: 0 frames on the second canvas (chromium) | `refused/A32-b2-64f14d86-fixT.txt:1` | 64f14d86 | REPORTED |
| C32 | 3 | P5, a callback that disposes and asks again at once: 50 of 50 capped calls (firefox) | `refused/A32-b2-c176ce31.txt:2` | c176ce31 | REPORTED |
| C33 | 3 | P5, a callback that disposes and asks again at once: 50 of 50 capped calls (firefox) | `refused/A32-b2-c11c1b23.txt:2` | c11c1b23 | REPORTED |
| C34 | 3 | P5, a callback that disposes and asks again at once: 50 of 50 capped calls (firefox) | `refused/A32-b2-64f14d86-fixT.txt:2` | 64f14d86-fixT | REPORTED |
| C35 | 3 | P5 now: 1 call, then 2 after a second canvas (firefox) | `refused/A32-b2-a33c42e0.txt:2` | a33c42e0 | REPORTED |
| C36 | 3 | P6, a waiting control and a paused old canvas: 0 frames on the second canvas (firefox) | `refused/A32-b2-64f14d86-fixT.txt:2` | 64f14d86 | REPORTED |
| C37 | 3 | P6 now: it runs, 37 timer frames (chromium) | `refused/A32-b2-a33c42e0.txt:1` | a33c42e0 | REPORTED |
| C38 | 3 | P6 now: it runs, 19 timer frames (firefox) | `refused/A32-b2-a33c42e0.txt:2` | a33c42e0 | REPORTED |
| C39 | 3 | P5 is gated | `../../test/Worker.test.js, W8-E4-5` | since 6681eaf | DETERMINISTIC |
| C40 | 3 | rule M, one size write per message: two early controls that both scale by 2 read 4 | `refused/A33/MATRIX.txt:67` | 605abfdb | REPORTED |
| C41 | 3 | the build before reads 2 | `refused/A33/MATRIX.txt:64` | c176ce31 | REPORTED |
| C42 | 3 | the parked draft: a late control alone on its canvas reads 4 | `refused/A33/MATRIX.txt:11` | 7fd47700 | REPORTED |
| C43 | 3 | rule E: a late control alone on its canvas reads 4 | `refused/A33/MATRIX.txt:12` | 8be72689 | REPORTED |
| C44 | 3 | rule M: a late control alone on its canvas reads 4 | `refused/A33/MATRIX.txt:13` | 605abfdb | REPORTED |
| C45 | 3 | why A29 was refused | `../../LEDGER.md, A29` | - | ruling |
| C46 | 3 | why A30 was refused | `../../LEDGER.md, A30` | - | ruling |
| C47 | 3 | why A32 was refused | `../../LEDGER.md, A32` | - | ruling |
| C48 | 3 | why A33 was refused | `../../LEDGER.md, A33` | - | ruling |
| C49 | 4 | nine canvas cases of the audit: 9 of 9 VIOLATION before | `tally/tally.txt:2` | c176ce31 | REPORTED, PRELIMINARY |
| C50 | 4 | 9 of 9 HELD after | `tally/tally.txt:3` | a33c42e0 | REPORTED |
| C51 | 4 | 70 mutants of the landed rules, 0 survived | `tally/tally.txt:4` | a33c42e0 | REPORTED |
| C52 | 4 | 11 programs that worked before still work, and 5 that did not now do, in two browsers: 32 checks, 0 bad | `gates/a33c42e0/WT.txt:3` | a33c42e0 | REPORTED |
| C53 | 4 | bytes per frame, requestAnimationFrame loop: 14.736 against 14.735; the lowest window, see the next row | `gates/a33c42e0/step-alloc.txt:10` | a33c42e0 against c176ce31 | REPORTED |
| C54 | 4 | bytes per frame, timer loop: 14.611 against 15.651; the lowest window, a statistic that later proved unstable (LEDGER D40) | `gates/a33c42e0/step-alloc.txt:13` | a33c42e0 against c176ce31 | REPORTED |
| C55 | 4 | 0 collections in 1,600,000 frames | `gates/a33c42e0/step-alloc.txt:3` | a33c42e0 | REPORTED |
| C56 | 4 | the control, a callback that allocates: 48 bytes more | `gates/a33c42e0/step-alloc.txt:12` | a33c42e0 | REPORTED |
| C57 | 4 | why the lowest window is not a stable statistic, and the median that replaced it | `../../LEDGER.md, D40` | - | story |
| C58 | 5 | one resize: 31 listener calls, the cap of the chain is 30 (chromium) | `audits/2026-12-21/runs/V102.log:5` | a33c42e0 | REPORTED |
| C59 | 5 | one visibility change: the same (chromium) | `audits/2026-12-21/runs/V102.log:6` | a33c42e0 | REPORTED |
| C60 | 5 | 1.5.0: the same (chromium) | `audits/2026-12-21/runs/V102.log:2` | 9ee37b9a | REPORTED |
| C61 | 5 | one resize: 31 listener calls, the cap of the chain is 30 (firefox) | `audits/2026-12-21/runs/V102.log:7` | a33c42e0 | REPORTED |
| C62 | 5 | one visibility change: the same (firefox) | `audits/2026-12-21/runs/V102.log:8` | a33c42e0 | REPORTED |
| C63 | 5 | 1.5.0: the same (firefox) | `audits/2026-12-21/runs/V102.log:4` | 9ee37b9a | REPORTED |
| C64 | 5 | now a chain ends after 2 calls | `../../test/Worker.test.js, W8-E6-2a` | since d91ca26 | DETERMINISTIC |
| C65 | 5 | the LEDGER had said that this walk ends; the run showed that it did not | `../../LEDGER.md, E21` | - | story |
| C66 | 5 | 2 messages, 40 calls (the cap), Node 22 | `audits/2026-12-21/runs/V01.22.log:3` | a33c42e0 | REPORTED |
| C67 | 5 | with no cap the worker does not answer within 3 s, Node 22 | `audits/2026-12-21/runs/V17.22.log:1` | a33c42e0 | REPORTED |
| C68 | 5 | 2 messages, 40 calls (the cap), Node 24 | `audits/2026-12-21/runs/V01.24.log:3` | a33c42e0 | REPORTED |
| C69 | 5 | with no cap the worker does not answer within 3 s, Node 24 | `audits/2026-12-21/runs/V17.24.log:1` | a33c42e0 | REPORTED |
| C70 | 5 | 2 messages, 40 calls (the cap), Node 26 | `audits/2026-12-21/runs/V01.26.log:3` | a33c42e0 | REPORTED |
| C71 | 5 | with no cap the worker does not answer within 3 s, Node 26 | `audits/2026-12-21/runs/V17.26.log:1` | a33c42e0 | REPORTED |
| C72 | 5 | 14 test rows, 10 of them red on the old build | `tally/tally.txt:9` | a33c42e0 | REPORTED |
| C73 | 5 | none red with the fix | `tally/tally.txt:10` | the fix under review; its hash is not in the log | REPORTED |
| C74 | 5 | the bound is a count, not a set: a handler that removes one and adds another gives the added one the same message | `../../test/handlers.test.js, W8-E5-1h` | since aa3d5bc | DETERMINISTIC |
| C75 | 5 | the exact rule was refused, the count kept and documented | `../../LEDGER.md, A34` | - | ruling |
| C76 | 5 | the price: 160.05 to 168.05 bytes per message in the worker, 3 of 3 runs | `tally/tally.txt:11` | 9ee37b9a, 80f542ed | REPORTED |
| C77 | 5 | on the page: 96.05 to 104.06 | `tally/tally.txt:13` | 9ee37b9a, 80f542ed | REPORTED |
| C78 | 6 | two consumers that overlap: 14 of 24 cells stopped; both kept alive: 24 of 24 (1.5.0) | `tally/tally.txt:17` | 9ee37b9a | REPORTED |
| C79 | 6 | now 0 and 0 | `tally/tally.txt:19` | a91fa9d2 | REPORTED |
| C80 | 6 | a real worker in two browsers: 12 of 32 stopped (12 of the 16 that overlap) | `tally/tally.txt:18` | 9ee37b9a | REPORTED |
| C81 | 6 | now 0 of 32 | `tally/tally.txt:20` | a91fa9d2 | REPORTED, PRELIMINARY |
| C82 | 6 | 2,000 random schedules a row, stopped, the old build: 308 / 287 / 410 / 391 | `tally/tally.txt:21` | 9ee37b9a | REPORTED |
| C83 | 6 | 2,000 random schedules a row, stopped, rule 1 alone: 15 / 34 / 1 / 0 | `tally/tally.txt:33` | 9ee37b9a + rules | REPORTED |
| C84 | 6 | 2,000 random schedules a row, stopped, rules 1 and 2: 15 / 33 / 1 / 0 | `tally/tally.txt:29` | 9ee37b9a + rules | REPORTED |
| C85 | 6 | 2,000 random schedules a row, stopped, rules 1 and 3: 0 / 3 / 0 / 1 | `tally/tally.txt:25` | 9ee37b9a + rules | REPORTED |
| C86 | 6 | 2,000 random schedules a row, stopped, all three: 0 / 0 / 0 / 0 | `tally/tally.txt:27` | 9ee37b9a + rules | REPORTED |
| C87 | 6 | on a transport without post() and on() the three rules are not enough: 170 / 214 / 17 / 24 | `tally/tally.txt:28` | 9ee37b9a + rules | REPORTED |
| C88 | 6 | sending the frame back at dispose() stops none in these rows; refused, because it takes the frame the other consumer is reading | `tally/tally.txt:31` | 9ee37b9a + the refused rule | REPORTED |
| C89 | 6 | the reviewer's own program: 48,000 schedules, 267 to 750 of 2,000 stopped before, 0 after | `tally/tally.txt:35` | 82727701 against 9ee37b9a | REPORTED |
| C90 | 6 | worse with the fix, producers of different modes on one transport, messages in order: 10 schedules stop only on the new build, 463 only on the old, of 12,000 | `tally/tally.txt:37` | 82727701 against 9ee37b9a | REPORTED |
| C91 | 6 | worse with the fix, producers of 1.4.0: 24 schedules stop only on the new build, 4,807 only on the old, of 16,000 | `tally/tally.txt:41` | 82727701 against 9ee37b9a | REPORTED |
| C92 | 6 | worse with the fix, each end drawn at random, 1.4.0 or the build under test: 273 schedules stop only on the new build, 2,972 only on the old, of 24,000 | `tally/tally.txt:42` | 82727701 against 9ee37b9a | REPORTED |
| C93 | 6 | worse with the fix, the same with shared memory: 22 schedules stop only on the new build, 283 only on the old, of 16,000 | `tally/tally.txt:43` | 82727701 against 9ee37b9a | REPORTED |
| C94 | 6 | worse with the fix, every row of that log: 329 schedules stop only on the new build, 9,984 only on the old, of 96,000 | `tally/tally.txt:44` | 82727701 against 9ee37b9a | REPORTED |
| C95 | 6 | the gate | `../../test/Worker.test.js, W8-F23-1` | since 248426c | DETERMINISTIC |
| C96 | 7 | a guard as planned: 14 of 123 tests fail | `audits/2026-12-12/batch.txt:6` | bdb10386 + the guard | REPORTED, PRELIMINARY |
| C97 | 7 | with it, one record per drain and no ack | `audits/2026-12-12/batch.txt:27` | bdb10386 + the guard | REPORTED, PRELIMINARY |
| C98 | 7 | post first, register after: 123 of 123 tests pass | `audits/2026-12-12/batch.txt:8` | bdb10386 + the fix | REPORTED, PRELIMINARY |
| C99 | 7 | the leak is gone, and a reply inside postMessage() hangs the call | `audits/2026-12-12/batch.txt:43` | bdb10386 + the fix | REPORTED, PRELIMINARY |
| C100 | 7 | register first, clean up in catch: the leak is gone and the call answers | `audits/2026-12-12/batch.txt:45` | bdb10386 + the other fix | REPORTED, PRELIMINARY |
| C101 | 7 | a token in the offer: channel 1's consumer reads channel 2's producer, Node 22 | `audits/2026-12-15/token/batch-2.out:12` | 1e3403c5 + the token; its hash is not in the log | REPORTED |
| C102 | 7 | a token in the offer: channel 1's consumer reads channel 2's producer, Node 24 | `audits/2026-12-15/token/batch-2.out:13` | 1e3403c5 + the token; its hash is not in the log | REPORTED |
| C103 | 7 | a token in the offer: channel 1's consumer reads channel 2's producer, Node 26 | `audits/2026-12-15/token/batch-2.out:14` | 1e3403c5 + the token; its hash is not in the log | REPORTED |
| C104 | 7 | the build without it kept the channels apart, 3 of 3 | `audits/2026-12-15/token/results-2.tsv:4` | 1e3403c5 | REPORTED |
| C105 | 7 | two producers that overlap, SKIP alone: 7 of 16,000 schedules stop | `tally/tally.txt:48` | ca947a41 + rules | REPORTED, PRELIMINARY |
| C106 | 7 | SKIP with both other rules: 0 | `tally/tally.txt:51` | ca947a41 + rules | REPORTED, PRELIMINARY |
| C107 | 7 | CATCH alone: 21 | `tally/tally.txt:52` | ca947a41 + rules | REPORTED, PRELIMINARY |
| C108 | 7 | CATCH with both: 0, but produce() still throws in 1,961 schedules after the old producer ended | `tally/tally.txt:55` | ca947a41 + rules | REPORTED, PRELIMINARY |
| C109 | 7 | why A7 was refused | `../../LEDGER.md, A7` | - | ruling |
| C110 | 7 | why A8 was refused | `../../LEDGER.md, A8` | - | ruling |
| C111 | 7 | why A22 was refused | `../../LEDGER.md, A22` | - | ruling |
| C112 | 7 | why A24 was refused | `../../LEDGER.md, A24` | - | ruling |
| C113 | 8 | the release commit on hosted CI, Firefox 153: 33 of 34 controls failed as they should | `hosted/ci-50896386215-browser.log.gz:781` | ff9a4777 | REPORTED |
| C114 | 8 | the one that passed: requestAnimationFrame's time taken as it is | `hosted/ci-50896386215-browser.log.gz:779` | ff9a4777 | REPORTED |
| C115 | 8 | Chromium in the same job: 34 of 34 | `hosted/ci-50896386215-browser.log.gz:747` | ff9a4777 | REPORTED |
| C116 | 8 | with the changed test: 34 of 34 on the same engine | `tally/tally.txt:59` | ff9a4777 (51c8802) | REPORTED |
| C117 | 8 | and in each later hosted run that got that far, 36 of 36 | `tally/tally.txt:63` | 8c37fbbe (51becc0) the last | REPORTED |
| C118 | 8 | what the CHANGELOG says of it now | `../../CHANGELOG.md, [1.6.1]` | - | text |
| C119 | 1 | the audit of 2026-12-12: 11 findings, F-01 to F-11 | `audits/2026-12-12/VERDICTS.md:22` | bdb10386 | REPORTED |
| C120 | 1 | the one whose cause was wrong, a flaky test | `audits/2026-12-12/VERDICTS.md:19` | bdb10386 | REPORTED |
| C121 | 1 | the audit of 2026-12-15: 50 findings, 39 rows without the doubles, all confirmed | `audits/2026-12-15/VERDICTS.md:9` | 1e3403c5 | REPORTED |
| C122 | 1 | five rows are high, all five also in 1.4.0 | `audits/2026-12-15/VERDICTS.md:11` | 1e3403c5 | REPORTED |
| C123 | 1 | one of the five: call() to an async handler with no value never settles | `audits/2026-12-15/VERDICTS.md:34` | 1e3403c5 | REPORTED |
| C124 | 1 | the audit of 2026-12-21: 18 findings, 15 rows without the doubles, all confirmed | `audits/2026-12-21/VERDICTS.md:12` | a33c42e0 | REPORTED |
| C125 | 1 | the audit of 2026-12-22: FB-1, FB-2 and FB-3, all confirmed | `audits/2026-12-22/VERDICTS.md:6` | 8c37fbbe | REPORTED |
| C126 | 2 | the nine canvas rows of the audit of 2026-12-15 | `audits/2026-12-15/VERDICTS.md:310` | 1e3403c5 | REPORTED |
| C127 | 2 | one of the nine: onCanvas() after an await never got its canvas | `audits/2026-12-15/VERDICTS.md:40` | 1e3403c5 | REPORTED |
| C128 | 3 | the rule that a second adoptCanvas() throws came from our own check of the audit | `audits/2026-12-15/VERDICTS.md:311` | - | story |
| C129 | 3 | the matrix, and what it did not have | `../../LEDGER.md, D39` | - | story |
| C130 | 4 | the same build against a copy of itself differs by 0.85 bytes, the limit was 0.5; the repaired tool, medians, 3 of 3 runs | `../../LEDGER.md, D40` | c176ce31, a33c42e0 | story |
| C131 | 5 | the same pattern in six more places | `../../LEDGER.md, B33` | a33c42e0 | story |
| C132 | 6 | how the channel stops, by reading; found by us and not by an audit | `../../LEDGER.md, F23` | - | story |
| C133 | 7 | the token had passed the case that found the problem (V04 is not among the four that failed) | `audits/2026-12-15/VERDICTS.md:393` | 1e3403c5 + the probe | REPORTED |
| C134 | 7 | the package's own tests were not run on the token | `audits/2026-12-15/VERDICTS.md:273` | 1e3403c5 + the probe | REPORTED |
| C135 | 7 | FB-2, a fix that listens on: 8 of 275 tests fail, 3 of 3 Node versions | `audits/2026-12-22/runs/T-FB2-Worker.26.log:2` | ed0a95d4 | REPORTED, PRELIMINARY |
| C136 | 7 | FB-2: made 4, read 3, dropped 0 | `audits/2026-12-22/runs/V110b.26.log:6` | 8c37fbbe | REPORTED, PRELIMINARY |
| C137 | 7 | FB-1: 20 frames sent, 0 read, a real worker and the page (chromium); the failed allocation is simulated | `audits/2026-12-22/runs/V304.log:3` | 8c37fbbe | REPORTED |
| C138 | 7 | FB-1: 20 frames sent, 0 read, a real worker and the page (firefox); the failed allocation is simulated | `audits/2026-12-22/runs/V304.log:4` | 8c37fbbe | REPORTED |
| C139 | 7 | FB-1 in Node, at each of three steps, in both build orders: 6 of 6 | `audits/2026-12-22/runs/V101.26.log:31` | 8c37fbbe | REPORTED |
| C140 | 7 | FB-1: the same in 1.6.0 | `audits/2026-12-22/runs/V101.26.log:16` | ff9a4777 | REPORTED |
| C141 | 7 | FB-1: the way back, dispose() and build again | `audits/2026-12-22/runs/V102.26.log:1` | 8c37fbbe | REPORTED |
| C142 | 7 | FB-1: the fix that was tried, what it does not cover, and that no reviewer has seen it | `../../LEDGER.md, F36` | eea8ffc6 | story |
| C143 | 7 | FB-1 with no simulated fault: at the stack limit, on a transport that keeps a listener's error, 22 of 548 channels | `audits/2026-12-22/runs/V103b.26.log:9` | 8c37fbbe | REPORTED, PRELIMINARY |
| C144 | 8 | a first frame time below zero, seen in both browsers | `audits/2026-12-15/VERDICTS.md:146` | 1e3403c5 | REPORTED |
| C145 | 8 | the test that waited for it: 25 canvases on the browser's own clock | `../../test/browser/rows.mjs:341` | since 51c8802 | DETERMINISTIC (`npm run browser`) |
