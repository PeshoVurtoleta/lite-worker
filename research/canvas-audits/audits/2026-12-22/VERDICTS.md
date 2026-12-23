<!-- scrubbed copy: private folder name x2 replaced by a <placeholder>; nothing else changed -->
# audit-w9 verify (A9v): VERDICTS

## 1. Verdict

1. FB-1, FB-2 and FB-3 are CONFIRMED by my own cases on 8c37fbbe. FB-1 and FB-2 behave the same on 1.6.0. U1, U2 and U4 are decided: all three are true.
2. No program that leaves the handle's own methods alone does worse on 8c37fbbe than on 1.6.0 or 64dc30e0: fuzz, real threads, real browser Workers, the stack limit, a terminate() that throws.
3. One new row, V-1 (VERY LOW, not in 1.6.0): a repeated clean destroy() runs the teardown again, so a terminate() that a program put on its own handle is called at every destroy().
4. The destroy() fix does what its CHANGELOG lines say. What stays open is in LEDGER B41's limits, or is old and the same on 1.6.0 (section 4, P3 and P7).
5. The maintainer ruled "Ship and document" for FB-1, FB-2 and V-1. No engine unit, so no fix brief. Section 6 has the sentences for Z9.

## 2. Table

| Row | Verdict | Class, severity | 1.6.0 | Runs (own cases) | Ruling |
|---|---|---|---|---|---|
| FB-1 | CONFIRMED | ENGINE, LOW | the same | V101 3 of 3 Node, V304 2 of 2 browsers | ship, document |
| U1 (FB-1 at the 256 bytes) | CONFIRMED, part of FB-1 | - | the same | V101 "word", V304 | with FB-1 |
| U2 (the second consumer) | CONFIRMED, part of FB-1 | - | the same (V105 prints it, no check) | V105 3 of 3 Node | with FB-1 |
| FB-2 | CONFIRMED | ENGINE, LOW | the same | V110b 3 of 3 Node, V305 2 of 2 browsers | ship, document |
| FB-3 | CONFIRMED | DOC, lowest | the same | V120 3 of 3 Node | text |
| U4 | CONFIRMED | DOC, lowest | the same | V130 3 of 3 Node | text (not asked, see 3) |
| U3 | PLAUSIBLE | DOC, wording | not looked at | READ | none |
| U5 | PLAUSIBLE | ENGINE, VERY LOW | the branch is new since 1.6.0 (B40) | READ | none |
| V-1 | CONFIRMED, new | change since 1.6.0, VERY LOW | not there | V201 3 of 3 Node | ship, document |

None is KNOWN: LEDGER.md, decisions/ and the queued list have no such entry. LEDGER E18 has FB-3's right number. There is no wave 9 attack.tmpl on disk; I used the
queued list in ../PROMPT-attack-fable.md, section 2.

## 3. The rows

**FB-1.** The sentence: README.md:208 "if anything is missing [...] both sides just stay on the ring". The code: Worker.js:473-474 throws before the consumer has answered, and the producer goes to the ring only
for a consumer that set REFUSED (Worker.js:298-300). A producer in a real thread, the consumer on the main thread, one throw at the 256 bytes (U1), at the header view or at a slot view, both build
orders: produce() true 20 of 20, read 0 of 20, one error, producer "shared", consumer "transfer" (V101). The same in Chromium 151.0.7922.34 and Firefox 153.0 with a failing `new SharedArrayBuffer(256)` (V304).
The kit and the page are ruled out: the row with no fault reads 20 of 20 in the same run, the producer is not in the patched thread, and V103b shows it with NO patched constructor. V103b: at the real
stack limit, on a transport that keeps a listener's error, 22 of 548 channels were dead when the producer was built last and 53 of 557 when the consumer was (Node 26; producer last 37 of 529 on Node 22, 27 of 545 on 24). On a
transport that lets the error out of post(), 0: the constructor throws and the program knows.
A move to the next shared producer has it too (V104: 0 of 10). U2: the throw ends the handle's walk over its listeners, so a second consumer built before the offer reads 0 of 5 as well (V105).
The way back works in 18 of 18 rows per Node version and engine set (V102, HELD): dispose() the consumer and build another, or build a second one beside it; the first then attaches too.
Reach: a failed allocation, or a synchronous transport at the stack limit. The faults of V101 and V304 are simulated.
Smallest fix, run: fix/Worker.FB1.js (eea8ffc6, 9 lines more): the consumer refuses the memory as a "transfer" consumer does and throws the same error. V101 and V105 HELD, V304 HELD in both browsers (20 of 20), 339 of 339 tests
in Worker, frame-switch, handlers and boundary on Node 22, 24 and 26, 60,000 clean programs per Node version with no difference. What it does NOT cure: a header view that fails every time (V106) or at a
move (V104), and the stack limit (V103: 22 of 548, unchanged). With a "shared" producer and a fault that stays, produce() becomes false, which is right.

**FB-2.** The sentence: Worker.d.ts:416-417 "takes in the old one's unread frames, a ring frame included". The code: Worker.js:486 stops listening on the raw stream at the attach, so what the old ring producer sends later reaches
nobody. Oracle: made - read - dropped. V110b, 12 cells (from ring or shared, to ring or shared, 0, 1 or 2 late frames): only ring to shared fails, by 1 for 1 late frame and by 2 for 2; the other 10 cells give 0. V305: the same over a
real Worker in both browsers. No message is lost in the kit: the ring-to-ring cells count the same frames right.
Smallest fix, run: fix/Worker.FB2.js (ed0a95d4) goes on listening. V110 HELD, but 8 of 275 tests in Worker.test.js fail (A11a, A11c, W8-E1-17, -18, -27, W9-E2-1, -3, -6), among them the guards that a consumer attached to live
memory ignores ring frames. So it is a design change, not a small fix.

**FB-3.** The sentence: README.md:182 "after `count` of them `produce()` returns `false`". The code: Worker.js:392 with Worker.js:504-509, a consumer gives a buffer back only when the next frame comes, so it always holds one.
V120, `count` 2, 3 and 4, sent away in onFrame and after read(): with `count` - 1 gone one more frame arrives, then produce() is false for good; with `count` - 2 gone all 20 frames arrive.

**U4.** CONFIRMED. A held ring frame that was sent away unread is counted in `dropped` at the next frame, but not if read() was called on it in between: read() gives the empty view and marks it read (Worker.js:555). V130: 1 with no
read(), 0 with one, when the user sent the buffer and when an earlier consumer's onFrame threw. `hasNew` is false then, so a loop that asks `hasNew` first is right. Not put to the maintainer: a sentence costs nothing, Z9 may drop it.

**U3.** PLAUSIBLE. After a failed attach to a REPLACEMENT mailbox producer, `mode` still reads "shared" from the producer before, with `attached` false, until the first message. By reading that is so (serve() throws before it sets `mode`),
and Worker.d.ts:587 does not clearly speak of it. A ruling on what `mode` should read there decides it.

**U5.** PLAUSIBLE. By reading: drain()'s finally calls adopt(), whose first line calls serve() for the producer served already; if both onRecord and serve() throw, the second error wins. It needs an overflow on entry to serve() before that. The
record is not consumed, so the next drain() gives it, and the user's error, again. A stack sweep over that drain() decides it.

**V-1.** README.md:125 "idempotent full teardown". 1.5.0, 1.6.0 and 64dc30e0 return on a dead handle; 8c37fbbe returns only inside a running destroy() (Worker.js:2219). V201, a clean handle, three destroy() calls: the Worker's terminate()
runs once, each call() is rejected once, no error; a terminate() that the program put on the handle runs 3 times (1.6.0: once), and handlers added to the dead handle are cleared again (they can never fire). On purpose for the rest: the second
call ends what a clean first one could not (test W9-E2-7 a; a lane whose constructor's post() called destroy(): push() 4 now, 1 before, V202). By the brief's rule it is a change for the worse for that one kind of program, so I put it to the maintainer.
Smallest fix, run: fix/Worker.D2.js (4ffa95de, 3 lines): return if the handle is dead and nothing is left. Run together with FB1 as fix/Worker.FB1D2.js (574a6181): V201, V204 and V205 HELD, V302 the same as 8c37fbbe in both browsers, every test of Worker,
frame-switch, handlers, boundary, mailbox-slab and readme passes, 180,000 programs per Node version (none, one and two throws) with no difference. A plain "done" flag (fix/Worker.D1.js, f76770fd) is WRONG: it fails W9-E2-7.

## 4. Part 2: ideas and results (list written first, INTAKE.md)

- P1, destroy() twice: V-1. Nothing else.
- P2, the same random program on three engines, a Worker that calls back from postMessage() and terminate(). Node (V202): 200,000 programs a Node version against each old engine. None ends with more open; 220 to 279 of 100,000 end with less. Traces differ in
  14, 12 and 14 of 200,000 (Node 22, 24, 26). The harness keeps the first four of each run and I read those: push() on a lane that was being built when destroy() ran, FULL before, RETIRED now.
  Browsers with real canvases (V303b): 34,000 programs in each. 901 and 895 differ, all after a canvas post() that ended the worker (520, 530: the CHANGELOG line) or in a repeated destroy() (381, 365). 1 and 3 programs end with more page listeners;
  I read all four: they had parted earlier at that CHANGELOG line and then met B41's limit "an addEventListener() that calls destroy() during the wiring" on another random path. Not a regression.
- P3, a Worker whose terminate() throws 1 or 2 times (V203, about 562,000 to 723,000 programs a Node version): after a destroy() that returned, 1.6.0 and 64dc30e0 left something open in 63 to 93 of 100, 8c37fbbe in 5, 2 and 5 programs in all. The four seeds
  I traced on Node 26: the same on all three engines, a worker lost by a spawn() inside the Worker's own terminate() after a nested terminate(). It needs no throw (V207, smallest form: 1 worker left on each engine). Old. No program ended worse than on 1.6.0.
  With a real thread (V204b, throws 1, 2, 3 times): between two tries spawn() gives back the same silent worker, a call() waits and the lane ids stay taken; after the try that returns, all is ended and the next worker's frames and lanes work.
- P4, from inside a rejection, onRaw, on(), on("error"), onError, onFrame, onRecord, five ways each (V206b, V206c): the same end state on three engines, 35 of 35 rows. In browsers (V301b, with a page resize listener too): the same, 0 page listeners left.
- P5, the stack limit (V205): 1.6.0 left lanes, calls, workers and frame consumers open after the second destroy(); 8c37fbbe 0 of 840, 832 and 832 tries, `_ending` never stays true. E19's half-ended producer did not come up in these depths; B41's count stands.
- P6, the adoption that is put back (V302b, 56 checks, both browsers): silent for resize, visibility, pause(), resume() and resize(); ended by the next terminate(), destroy(), adoptCanvas() or its own dispose(). With 1.6.0 3 or 6 listeners stayed.
- P7, a post() of the canvas that ends the worker: 0 listeners now, 3 on 1.6.0. If that post() calls terminate() AND spawn(), the adoption is wired to the next worker, which never got that canvas: 3 listeners and its size, visibility and
  pause messages, until the next terminate(). The same on 1.6.0. A fake Worker only.
- P8, a consumer built while its hello ends the handle, one disposed between two destroy() calls: in the fuzz, nothing found.
- P9, real Workers (V209): a timer in the worker has stopped after each way to end it, 24 of 24 in both browsers, with a live worker beside it as control.
- With programs that throw and real canvases (V303b): page listeners left after a destroy() that returned only in B41's two limits, 0 others of about 13,000 programs a browser.

## 5. Rulings (maintainer, 2026-12-22, in chat, word for word: the chosen option)

- FB-1, "What should 1.6.1 do?": "Ship and document (Recommended)". Its text: "8c37fbbe stays the build that passed your full gate. README, llms.txt and typings name the failure and the cure; a LEDGER part F row keeps the tested fix for the next release."
- FB-2, "What should 1.6.1 do?": "Ship and document (Recommended)". Its text: "One sentence beside `dropped` in README, llms.txt and Worker.d.ts, and a LEDGER part E limit. No engine change."
- V-1, "What should 1.6.1 do?": "Ship and document (Recommended)". Its text: "Replacing terminate() on a handle is not a documented use. One CHANGELOG sentence says that a repeated destroy() calls terminate() again; the gated build stays."

## 6. The sentences Z9 writes (wrap to each file's width)

**FB-1**
- README.md:208, after "both sides just stay on the ring.": "One case does not: if the consumer has no memory left for its views of the shared memory, the error comes out where the offer arrives (over a `Worker`: in its message handler) and that consumer reads
  no frame, while an `"auto"` or `"shared"` producer goes on and `produce()` returns `true`. A second consumer built before the offer can miss it too. `dispose()` the consumer and build it again."
- llms.txt, after line 256: "Exception: a consumer with no memory left for its views throws where the offer arrives and reads no frame, while produce() returns true: dispose() it and build it again."
- Worker.d.ts:286, the `"auto"` item, after "transparently.": "A consumer with no memory left for its views throws where the offer arrives and reads no frame: dispose() it and build it again."
- LEDGER F36, "frameChannel: a consumer that cannot make its views reads nothing, and the producer is not told". State: OPEN, LOW, shipped as a limit (ruled 2026-12-22). Same on 1.6.0. Evidence: V101, V103b, V104, V105, V304. Gate of a fix: V101, V105, V304.
  Candidate: `<private>/audit-w9/final/verify/fix/Worker.FB1.js`, with what it does not cure (section 3).

**FB-2** (and U4)
- README.md:212, at the end: "It does not count a frame that an old ring producer sends after this consumer has gone over to the next, shared one: `dispose()` the old one first if the count matters. Nor a ring frame that was sent away, if you called `read()` on what was left of it."
- llms.txt:179, after "what was not read.": "Not counted: a frame an old ring producer sends after the consumer has gone over to the next, shared one, and a ring frame that was sent away if read() was called on the empty view."
- Worker.d.ts:417, after "a ring frame included.": "Not counted: a frame an old ring producer sends after this consumer has gone over to the next, shared one."
- LEDGER E23, "frameChannel: `dropped` misses what an old ring producer sends after the move to shared memory". Ruled 2026-12-22, same on 1.6.0. Evidence: V110b, V305. Reopen only if: a design counts it and keeps W8-E1-17 and -18 green (fix/Worker.FB2.js does not).

**FB-3**
- README.md:182 and llms.txt:199: in place of "after `count` of them `produce()` returns `false`": "when `count` - 1 of them are gone, one more frame arrives and then `produce()` returns `false`".
- decisions/0001-frame-channel-contract.md:117-118: the same change.
- CHANGELOG.md:85 is in the section of 1.6.0, which is released: leave it, and let the Documentation line below correct it.

**V-1**
- CHANGELOG.md, [Unreleased], at the end of the `destroy()` item (line 34): "A `destroy()` on a handle that is already destroyed now goes through the teardown again: nothing is ended twice, but a `terminate()` of your own on the handle is called each time."
- LEDGER B41, Limits: "A repeated clean destroy() calls this.terminate() again (1.6.0 returned at once): seen only by a program that replaced terminate() on the handle. Ruled 2026-12-22, ship and document; a guard is tested in `<private>/audit-w9/final/verify/fix/Worker.D2.js`."

**CHANGELOG.md, [Unreleased], Documentation**
- "README, llms.txt and the typings: a `frameChannel` consumer with no memory left for its views reads no frame until it is built again; `dropped` does not count a frame that an old ring producer sends after the move to shared memory. Both are as in 1.6.0."
- "README and llms.txt: a ring stops one frame after `count` - 1 buffers were sent away; the text, also under 1.6.0 below, said after `count`."

**Optional** (old, fake Workers only, not asked): LEDGER B41, Limits: a post() of the canvas that calls terminate() and spawn() wires the adoption to the next worker; a spawn() inside the Worker's own terminate(), after a nested terminate(), is lost.

## 7. Provenance

- Model: claude-opus-5-6 (stated by the session's environment before the first case was written; the brief itself was read while the session's text still named Fable 5.2). Start 19:49:18 UTC, last batch over by 20:27 UTC, 2026-12-22.
- START check: pkg/ equal to `git show 51becc0:<file>`, 11 of 11 files; Worker.js 8c37fbbe. old/1.6.0 ff9a4777, old/64dc30e0 64dc30e0.
- Node 22, 24 and 26 and headless Chromium 151.0.7922.34 and Firefox 153.0, only through run-batch.sh. Four batches, all controls good. Host QUIET at the start of batch 1, PRELIMINARY at 2 to 4 (load1 2.8 to 4.5). Nothing here is a timing claim.
- results-1.tsv 47 rows (6 HELD, 36 VIOLATION, 4 TIMEOUT, 1 ERROR), results-2.tsv 97 (73, 24), results-3.tsv 3 (1, 2), results-4.tsv 44 (38, 6). Logs: work/verify-20261222T195747Z, T201416Z, T202011Z, T202346Z.
- Rows of batch 1 that were my own mistakes, corrected in batches 2 and 3: V103, V110 (cells with 0 late frames), V204, V206 (TIMEOUT), V301 (TIMEOUT), V302 (ERROR). V301b's 2 failed checks are its heartbeat, which never beat: V209 replaces it.
  V202 and V303 read VIOLATION because they ask for equal traces: the differences are explained in P2. V203 reads VIOLATION for the old lost worker of P3.
- main/recheck.tsv (main's rerun of the auditor's cases on 8c37fbbe) agrees: FB-1, FB-2 and FB-3 VIOLATION in every row, smokes HELD. I read three of the auditor's case files, after my own had been written and started.
- Repository tests ran only as copies in verify/fix/tree-*. Not run: the full suite, torture, tsc, WebKit, a real out-of-memory. The fixes are candidates: no reviewer has seen them.

1.6.1 may be prepared: YES
