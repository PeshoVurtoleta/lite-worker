<!-- scrubbed copy: private folder name x1, nickname of an outside agent x9 replaced by a <placeholder>; nothing else changed -->
# audit-w8 verify: VERDICTS

Target: pkg/ = commit 6681eaf, Worker.js a33c42e0 (all eight pkg/ files sha-equal to `git show 6681eaf:<file>`;
`git log 6681eaf..HEAD` is empty: nothing moved). Reports: fable/FINDINGS.md (end 2026-12-21 04:37:50 UTC),
<antigravity>/FINDINGS.md (end 2026-12-21 05:17:53 UTC). Verify by claude-opus-5-5, start 05:41 UTC.
Paths are relative to <private>/audit-w8/. "Frozen" = pkg/Worker.js a33c42e0; "1.5.0" = old/1.5.0/Worker.js;
"fixall" / "fix2" = the candidate fix builds of verify/fix/mkfix.py (section 2, Fix results).

## 1. Verdict in five lines

1. 15 rows from 18 findings (4 rows found by both): 15 CONFIRMED on my own cases, 0 KNOWN, 0 PLAUSIBLE, 0 REJECTED.
2. Two MEDIUM, both as old as 1.5.0: R1, a handler that takes itself off and registers again in on()/onRaw()/on("error") gets the
   same message without end (a hang, also proven uncapped: U4); R10, an async onCanvas() callback's error never reaches h.on("error").
3. Ten LOW, three VERY LOW; no record or canvas is lost (R9, R15 lose one display frame). Text only: R3, R14. New in this release:
   R7 (listener pile-up), R12 (half-done teardown on a foreign throw), R13 (counters past 2^31), R3, R14; the rest are in 1.5.0.
4. Every engine fix ran on a combined build against its case, both auditors' cases and the repo's tests; two first fixes broke
   ruled tests (W8-E2-8, -13) and were redone; the walk fix (R2) is the one left UNTESTED (X2c); torture never finished (56 s cap).
5. UNPROVEN: fable U3, U4 (hang) and U5 CONFIRMED, U7 REJECTED. Step 7: five untested README / CHANGELOG sentences all hold.

## 2. Table

Class: E = ENGINE, D = DOC. Sev: M medium, L low, VL very low. "1.5.0": same / new / differs. Runs are batch 1 (results-1.tsv)
unless marked; Node rows are Node 22, 24 and 26 (3 rows each), browser rows Chromium 151.0.7922.34 + Firefox 153.0 (1 row, both).

| Row | Their ids | Cl | Sev | 1.5.0 | Verdict | My case: result | Theirs: result |
|---|---|---|---|---|---|---|---|
| R1 | FA-1 | E | M | same | CONFIRMED | V01 VIOLATION 3/3 (40 calls of 2 msgs, 4 surfaces); V16 3/3 (40 calls, on("error")), V17 3/3 (no cap: no answer in 3 s), b3 | F021 3/3, F022 3/3, F125 VIOLATION |
| R2 | N-01 | E | L | same | CONFIRMED | V102 VIOLATION: 31 calls for 1 resize and 1 visibility msg (cap 30) | N125 VIOLATION |
| R3 | FA-2 | D | L | differs | CONFIRMED | V103 HELD on frozen (old adoption silent); 1.5.0 rows: its pause and resize reach the worker | F124 HELD (same reading) |
| R4 | FA-3(a), N-05 | E | L | same | CONFIRMED | V104 VIOLATION: waiting control made hidden reads visible true, 20 of 20 ticks hidden | F121, N123 VIOLATION |
| R5 | FA-3(b), N-06 | E | L | same (1st canvas) | CONFIRMED | V105 VIOLATION: visible true inside the callback, hidden, canvas 1 and 2 | F126, N122 VIOLATION |
| R6 | FA-4, N-03 | E | L | same | CONFIRMED | V106 VIOLATION: 20 ms loop after a 1500 ms one: 1508 / 1511 ms; V116 b3: rAF loop replaced from outside, 600 ms loop's first frame at 8 / 3 ms | F122, F127, N121 VIOLATION |
| R7 | FA-5 | E | L | new | CONFIRMED | V107 VIOLATION: B's callback's listener on A: 3 calls per resize after 3 canvases | F123 VIOLATION |
| R8 | FA-6, N-07 | E | VL | same | CONFIRMED | V08 VIOLATION 3/3: true + frame sent after dispose() in a ring fill(); 1 buffer kept | N021 3/3; F024 HELD (checks shared only) |
| R9 | N-02 | E | L | differs (worse) | CONFIRMED | V09 VIOLATION 3/3: c2.read() length 0, readInto() TypeError | N022 3/3, N128 VIOLATION |
| R10 | N-04 | E | M | same | CONFIRMED | V110 VIOLATION: sync throw arrives; async before/after await, late async: nothing | N124 VIOLATION |
| R11 | N-08 | E | L | same | CONFIRMED | V111 VIOLATION: frame() after dispose(): 20 of 20 ticks hidden, 20 paused | N126 VIOLATION |
| R12 | N-09 | E | L | new | CONFIRMED | V112 VIOLATION: destroyed false, spawn() works; 2nd adoptCanvas throws after the send | N127 VIOLATION, N012 3/3 |
| R13 | N-10 | E | VL | new / differs | CONFIRMED (simulated) | V13 VIOLATION 3/3: no resend at 2^32 (2^31 control resends); lag 2^31+2: dropped 0 | N023 3/3 |
| R14 | N-11 | D | L | differs | CONFIRMED | V114 VIOLATION (text): first waiter's pixel survives a resize, 1.5.0 clears it | N129 VIOLATION |
| R15 | N-12 | E | VL | same | CONFIRMED | V15 VIOLATION 3/3: unread ring frame lost at the move to shared, dropped 0 | N024 3/3 |

Found by both: R4, R5, R6, R8. Their cases reproduced as they report in every row (results-1.tsv: 60 VIOLATION, 5 HELD of 65).

### Fix results (batches 2 and 3)

Builds (verify/fix/mkfix.py, every edit exactly one match or abort; fixall rebuilt to the same 807a6890):
fixall 807a6890 = X1 X2 X7 X3 X4 X5 X6 X10 X12 X8 X9 X13 X15 (batch 2); fix2 555c44e2 = the same with X2b for X2 and
X12b for X12 (batch 3); fix2b 12626865 = fix2 without X5 and X6; x15 7621c5df = frozen + X15 alone.
Repo tests ran on a copy (verify/suite/<build>: repo test/ + pkg files, Worker.js swapped), Node 26.8.2.

| Repo test file | frozen | fixall | fix2 | fix2b |
|---|---|---|---|---|
| Worker.test.js (232 tests) | 232 / 0 | 228 / 4 | 229 / 3 | 231 / 1 |
| frame-switch.test.js | 20 / 0 | 20 / 0 | 20 / 0 | - |
| boundary.test.js | 11 / 0 | 11 / 0 | 11 / 0 | - |
| handlers.test.js | 11 / 0 | 11 / 0 | 11 / 0 | - |
| readme.test.js | 2 / 0 | 2 / 0 | 2 / 0 | - |
| mailbox.test.js (4 shards) | 114, 103, 83, 443 / 0 | - | the same / 0 | - |
| mailbox-slab.test.js, mailbox-slab-copy.test.js | 21, 44 / 0 | - | the same / 0 | - |
| torture.mjs (--expose-gc) | TIMEOUT at 56 s | - | TIMEOUT at 56 s | - |

parity.test.js was not run: it pins the frozen main file, so every edit fails it by design. torture.mjs passed every tier it
reached on both builds (0 bad in the lines seen) but did not finish inside the harness's 60 s cap: no zero-GC verdict on any
fix. It is the first gate of every engine unit below.

Every failing repo test, attributed to one edit (failure text read from the TAP output, batch 3):
- W8-E2-8 (fixall only): X12 moved old.end() after the new wiring; when observe() throws, the OLD adoption's listeners
  outlive terminate(). A regression of X12; X12b keeps old.end() first and wires the new adoption in its finally: green on fix2.
- W8-E2-13 (fixall only): X2 runs nothing added during a walk; the test rules "AN" (a listener added in the walk is
  visited). X2b keeps it: green on fix2.
- W8-E2-17 (fix2 and fix2b): X2b calls a listener that takes itself off and registers again twice per message ("2 !== 1");
  the test rules 1. fable's F104 c3 fails the same way on fix2 ({f:2} for {f:1}). Neither X2 nor X2b keeps both -13 and
  -17: X2c (below) is built for both and is UNTESTED (no batch left).
- W8-E2-14 (fixall, fix2; not fix2b): X6, intended. The test's last line pins the defect: "frame() after dispose() runs, as
  before (no ruling)", actual '' (no frame). Changes with Q-V5 (a).
- W8-E2-18 (fixall, fix2; not fix2b): X5, intended. The interval line pins the old loop's timer: expected [40, 70, 40],
  fix2 [40, 70, 70, 40, 40] (each frame() schedules its own first frame). Changes with R6.

Their cases and mine on the fix builds: batch 2, 63 cases on fixall: 49 HELD in every row; batch 3, 26 cases on fix2:
19 HELD. Every case that does not hold on a fix build is explained here, none is a new defect:
- Same lines as on the frozen engine (their own oracle does not hold there either): N004, N005, N007, N106, N109 (ERROR:
  getContext on a transferred canvas, the case's own bug), N130.
- What the fix leaves on purpose: V09, N002, N022, N128: c2.read() still returns an empty view after the throw (R9; only
  readInto() changed: false instead of a TypeError). V13, N023, N006: no resend at exactly 2^32 (the limit written in the
  fix brief); N023 now reads dropDelta 3 with life 11, its own "not resent" branch; N006's 2^32 scene moves FRAMES forward
  by 2^32 - 4 after attach, which `>>> 0` now counts (it is not a frame count of a real producer). V112: adoptCanvas()
  still throws the foreign error, after the new canvas is wired (vis[2] = 1; Q-V8 (a)). V102, N125, N108: one level of
  listeners added in the walk runs (X2b's rule; their checks want none, against the ruled W8-E2-13); V102 2 calls, N125
  addChain 1, N108 addedCount 1, each bounded where frozen reached the cap.
- N025: `dropped` 3 -> 4. x15 alone gives 4 (batch 3): the extra one is frame 11, the unread ring frame lost at the move to
  shared memory, R15's own frame. The new count is the right one. Its other failing line (p2 dropped=1) is the same on frozen.
- F104 c3: X2b (above).

## 3. Rows

Common to the canvas rows: "hidden" is `document.hidden` overridden plus a dispatched "visibilitychange" (a headless page is
visible). The engine's own listener reads `doc.hidden` (pkg/Worker.js:2105), so the worker sees exactly what a real hide sends;
what a browser does to a real background tab's timers is not covered (fable U2). Kit and page ruled out: each canvas row is a real
Worker in two real browsers; each claim is read inside the worker, after a round-trip that is ordered behind the message in question.

**R1 (FA-1), CONFIRMED, MEDIUM, ENGINE, 1.5.0 the same.** README.md:123 / :120 / :130 give on()/onRaw() an off function and no
sentence says a handler added during a dispatch gets that message. V01: two messages of each kind, four surfaces (handle.on,
handle.onRaw, ctx.on, ctx.onRaw), each handler takes itself off and registers again: 40 calls (the cap) instead of 2, Node 22/24/26.
Root: the dispatch walks a live Set with forEach, which visits entries added during the walk: pkg/Worker.js:95, 111, 131 (worker),
2182, 2188, 2220 (handle). Kit ruled out: a transport that copies its listener set first (kit.mjs channelPair, `[...raw]`) does NOT
loop for the frameChannel consumer rebuilt in its onFrame (V01's last check HELD), while the handle's own dispatch does (F022 3/3)
-- the loop is the engine's walk, not the shim. Real program: one-shot "take the next message" callbacks; a view remounted from its
own onFrame. U4 (never ends) and U3 (on("error")): see section 4. 1.5.0: old/1.5.0/Worker.js:95, 111, 131, 2058, 2064, 2096.

**R2 (N-01), CONFIRMED, LOW, ENGINE + LEDGER text.** LEDGER.md:2084 (E21) says the walk of c176ce31 "never ends if a listener keeps
registering", implying a33c42e0's ends; pkg/Worker.js:1817 `if (i++ < n || i <= set.size)` keeps calling while the set grows, so a
listener that ADDS a listener (without removing itself), each new one doing the same, is called without end in one message. V102:
31 calls in one resize walk and 31 in one visibility walk (cap 30), both browsers; 1.5.0 the same (forEach). Reach: needs a chain of
additions; a single "add a child on first call" only calls the child in the same message (an extra call, not a hang). The E21 entry
is wrong about a33c42e0 and must be corrected whatever is decided (Q-V3). Two repo tests bound the fix: W8-E2-13 (a listener
added in the walk runs in it, "AN") and W8-E2-17 (one that takes itself off and registers again runs once); see
section 2 (Fix results) and section 5.

**R3 (FA-2), CONFIRMED, LOW, DOC (CHANGELOG).** CHANGELOG.md:35-37 (the only [Unreleased] bullet on a second adoptCanvas()) says the
callback runs again and inside listeners are dropped; it does not say that the FIRST adoption ends. Code: pkg/Worker.js:2103
`const push = (type, d) => { if (this._cv === me) this.post(type, d); };` with `this._cv = me` for the new adoption: the first
adoption's pause() / resume() / resize() / observer stop reaching the worker. V103: frozen, after a second adoptCanvas(),
a1.pause() and a1.resize() reach nothing; 1.5.0: both reach the worker (pauseSeen 1, sizeSeen 1, both browsers). README.md:478
("The old adoption ends") and Worker.d.ts:214 say the new behaviour; only the CHANGELOG misses it.

**R4 (FA-3 a, N-05), CONFIRMED, LOW, ENGINE, 1.5.0 the same.** Worker.d.ts:779 and README.md:475. A control made while the tab is
hidden and another control holds the canvas starts with `visible = true` (pkg/Worker.js:1780) and gets no replay (skip is set,
1874), so its timer loop runs in the hidden tab until the next visibility message. V104: bVis true while A reads false, 20 of 20
ticks of a 5 ms loop in a 20-step worker-timer window, both browsers, 1.5.0 rows the same. Consequence: CPU in a background tab,
exactly what README.md:475 says the forwarding prevents; no data or canvas lost. <antigravity>'s HIGH is too high.

**R5 (FA-3 b, N-06), CONFIRMED, LOW, ENGINE.** Same sentences. `lw:canvas` carries no `visible` (pkg/Worker.js:2100) and adopt()
sets `visible = d.visible !== false` (1853), so inside the callback ctl.visible is true in a hidden tab; the vis message after it
corrects it. V105: true inside the callback at canvas 1 and canvas 2, false right after, both browsers. 1.5.0: canvas 1 the same;
1.5.0 never ran the callback for a second canvas. Consequence: a callback that branches on ctl.visible starts work; a timer armed
in the callback is cancelled before it fires in both browsers (<antigravity> U-02), so no frame was seen drawn.

**R6 (FA-4, N-03), CONFIRMED, LOW, ENGINE, 1.5.0 the same.** README.md:477, Worker.d.ts:790. frame() sets the new function and calls
resumeLoop(), which returns while the old loop's handle is pending (pkg/Worker.js:1803, 1831-1838): the new loop's first call waits
for the OLD timer, or comes at the old rAF tick. V106: a 20 ms loop after a 1500 ms one: first frame after 1508 ms (Chromium),
1511 ms (Firefox); 1.5.0 1509 / 1504. V106's other half replaced a rAF loop from INSIDE its own callback (handle already 0):
602 / 608 ms for a 600 ms loop, HELD -- the defect needs a replacement from outside the loop: V116 (batch 3) replaces a
running rAF loop from a message: the 600 ms loop's first frame comes at the old rAF tick, 8 ms (Chromium) / 3 ms (Firefox);
1.5.0 8 / 8 ms; on fix2 601 / 607 ms.

**R7 (FA-5), CONFIRMED, LOW, ENGINE (or text), new in this release.** README.md:478 "listeners added inside the callback are dropped
first, so they do not pile up". add() marks an entry with its OWN control's inCb (pkg/Worker.js:1815, 1856), so a listener that
control B's callback puts on control A is never dropped. V107: after 3 canvases, 3 calls of it per resize, B's own listener 1, both
browsers. 1.5.0 ran the callback once, so nothing piled up there. Either the engine drops it or the sentence says "to its own
control" (Q-V3).

**R8 (FA-6, N-07), CONFIRMED, VERY LOW, ENGINE, 1.5.0 the same for "transfer".** decisions/0001 W8E-F4 "a dispose() there makes that
produce() false" and Worker.d.ts:329 "Detach from the transport and release references." makeRing().produce sends after fill()
without looking at `disposed`, and its catch puts the buffer back into the emptied pool (pkg/Worker.js:387-398). V08: a "transfer"
producer and an "auto" one that went to the ring: produce() true and the consumer gets the frame after dispose() inside fill();
dispose() then a throw: the disposed producer keeps 1 buffer. 3/3 Node versions. A shared producer returns false (F024 HELD).

**R9 (N-02), CONFIRMED, LOW, ENGINE + text.** README.md:180 "If an onFrame throws, the consumers built after that one miss the frame."
They also lose the frame they held: c1's take() recycles the shared buffer before its onFrame throws (pkg/Worker.js:497-505) and
the throw ends the dispatch, so c2 keeps a detached buffer: read() length 0, readInto() throws a TypeError until the next frame.
V09 (a transport that stops the walk at a throw, as WorkerHandle._onMessage does): 3/3; N128 shows it over a real Worker in both
browsers, so it is not the transport. Frame 3 reaches both again. 1.5.0 is worse (<antigravity>: DataCloneError, no recovery).

**R10 (N-04), CONFIRMED, MEDIUM, ENGINE, 1.5.0 the same.** README.md:482, Worker.d.ts:118 "An error thrown in the callback arrives in
handle.on("error")"; README.md:478 and Worker.d.ts:111 speak of an `await` in the callback, so async callbacks are documented use.
adopt() drops cb's return value (pkg/Worker.js:1857; the replay at 1879 too), while a post handler's rejected native promise is
routed to __fail (pkg/Worker.js:133-138, README.md:139). V110: sync throw arrives (control); async throw before the first await,
after it, and from a late async control: h.on("error") gets nothing, onError nothing, both browsers; Chromium shows them only as
page errors. Reach: `onCanvas(async (c, k) => { await loadAssets(); ... })` that fails.

**R11 (N-08), CONFIRMED, LOW, ENGINE, 1.5.0 the same.** Worker.d.ts:798 "Stop the loop and remove all listeners." frame() does not
look at `dead` (pkg/Worker.js:1831); after dispose() it starts a loop whose visibility and hold listeners are gone. V111: 20 of 20
ticks while hidden and 20 after adoption.pause(), both browsers. Reach: dispose() during an await in an async callback that then
calls frame(). Not KNOWN: W8-E2-14 pins it ("frame() after dispose() runs, as before (no ruling)"), but no LEDGER,
decisions or attack.tmpl entry rules it.

**R12 (N-09), CONFIRMED, LOW, ENGINE, new in this release.** LEDGER law 8 ("Finish your own teardown before you call foreign code,
and clear the field first") and Worker.d.ts:244 destroy(). destroy() calls terminate() first, whose last step cv.end() calls
removeEventListener / disconnect (foreign), and sets `_dead` and clears the handlers only after (pkg/Worker.js:2167-2174); me.end()
has no try/finally (2109-2114); a second adoptCanvas() posts the new canvas before old.end() and wires the new observer after it
(2100-2119). V112 with a removeEventListener that throws once: destroyed false and spawn() works again; the second adoptCanvas()
throws after the canvas was sent and the callback ran, and the new canvas gets no visibility message. 1.5.0 called no end() (it
leaked the listeners instead, V15). Reach: only foreign code that throws (a polyfill or instrumented EventTarget); native DOM does not.

**R13 (N-10), CONFIRMED by simulation, VERY LOW, ENGINE.** README.md:173 "sends its newest frame again"; CHANGELOG.md:71-73 counters
"right past 2^31". SIMULATED: FRAMES set through the offered memory, then only engine code. (a) toRing() decides "a frame was
published" by `sent !== 0` with sent = FRAMES (pkg/Worker.js:284-286): at exactly 2^32 frames nothing is sent again, yet RESENT is
set (letGo(17)), so a shared consumer that follows counts one dropped frame too few (N023: dropDelta 2 for 3 missed). V13: control
(1 frame) and 2^31 resend; 2^32 does not. (b) read()/readInto() take `(f - base) | 0` (pkg/Worker.js:542, 569): a consumer that has
not read for 2^31 or more frames adds nothing to `dropped`; V13: dropped 0 for a lag of 2^31 + 2. decisions/0001 W8E-F5 rules the
`| 0` comparison but names only the 2^32 null; neither consequence is written. Reach: 2^31 frames unread (36 min at 1 M frames/s).

**R14 (N-11), CONFIRMED, LOW, DOC.** README.md:480 "Two controls made before the canvas arrived each clear it at every resize, so
draw from one of them only, the one made last." and llms.txt:369-370. For two controls that wait for a SECOND canvas (made after
the first one was taken), both are `late` (pkg/Worker.js:1780) and fit() lets only the first write (1848 `if (!late || !d.z)`):
the second never clears. V114: the first waiter's red pixel survives a resize on the frozen engine, both browsers; 1.5.0 clears it.
The behaviour is the better one (no lost picture); the sentence is true only for controls made before the FIRST canvas.

**R15 (N-12), CONFIRMED, VERY LOW, ENGINE, 1.5.0 the same.** Worker.d.ts:398-401 and README.md:211. On the move from the ring to
shared memory the consumer drops `display` without counting it when it was never read (pkg/Worker.js:476-477; the shared-to-shared
move at 471 and the shared-to-ring follow at 492 do count). V15: dropped 0, want 1.

## 4. UNPROVEN items taken (consequence: hang, lost data, lost canvas, memory)

Their UNPROVEN items whose consequence is a hang, lost data, a lost canvas or kept memory, decided as the rows:

| Item | Consequence | Verdict | Evidence |
|---|---|---|---|
| fable U3: FA-1 on `on("error")` | hang | CONFIRMED, part of R1 | V16 (batch 3): one uncaught worker error, an "error" handler that takes itself off and registers again: 40 calls (the cap), Node 22/24/26; fix2: 1 call (HELD). Root pkg/Worker.js:2220. |
| fable U4: FA-1 "without end" | hang | CONFIRMED, part of R1 | V17 (batch 3): NO cap; after one message the worker does not answer a ping within 3 s (call() times out), Node 22/24/26; the case then terminates the worker. fix2: answers (HELD). |
| fable U5: FA-6 on 1.5.0 | kept memory | CONFIRMED: 1.5.0 the same | N021's 1.5.0 row in my batch 1 (their case, run unchanged): dispose() inside fill() still sends (okA true, recA 1) and a throw keeps 1 buffer (freeB 1). |
| fable U7: terminate() inside a mailbox drain() callback | lost data | REJECTED as a defect (their case; no case of mine) | <antigravity> N026: terminate() in onRecord at record 2: drain() returns 2, the next drain() 3, records 1..5 all seen, pending 0. HELD on frozen (<antigravity>'s runs) and on fixall (my batch 2), Node 22/24/26. |
| fable U1 / <antigravity> U-03: 2^31 and 2^32 frames | counters | taken by R13 | simulated (V13, N023); a real 2^32-frame run is still not done. |

Not in these categories, left as they stand: fable U2 / <antigravity> U-02 (a really hidden tab's timers: CPU, no data), U6 (run
counts: F126 and F127 ran again here, frozen batch 1 and fix2 batch 3, same readings), U8 / <antigravity> U-01 (typings not
compiled), U9 (README examples not run as printed), U10 (devicePixelRatio 3: bitmap size; headless pages report 1).

## 5. FIX BRIEF


One unit = one coder (+ its reviewer). Engine units first, in this order (all edit pkg Worker.js, so one at a time);
T-1 (text) may run beside them on disjoint files. Every engine unit: parity check against `git show HEAD:Worker.js`, its
gate red on the frozen engine (the cases named), `npm run torture` green (zero-GC: NOT proven here, the harness timed out),
LEDGER entries per "How to add an entry". Line numbers are pkg/Worker.js a33c42e0.

**E-1. Dispatch bound (R1; fable U3, U4).** MEDIUM; 1.5.0 has it. Tested (fixall / fix2: V01, F021, F022, F112, F125,
V16, V17 HELD; handlers.test.js 11/11, Worker.test.js unaffected).
- Root: :95 `__raw.forEach(function (fn) { fn(data); })`, :111 and :131 typed `s.forEach`, :2182 `_raw.forEach`, :2188
  `s.forEach(fn => fn(data.d))`, :2220 error `s.forEach(fn => fn(err))`.
- Fix (X1): take `n = set.size` before the walk; call only while `i++ < n` (worker: `if (si++ >= sn) return;` first in
  each typed callback). A handler added during the dispatch waits for the next message (Q-V2 a).
- Gate: V01 as a node:test (2 calls for 2 messages on 4 surfaces; frozen 40 = cap), V16 (1 call per error; frozen 40),
  V17 without a cap (the worker answers a ping after one message; frozen: no answer in 3 s).
- Files: Worker.js; test/handlers.test.js (or Worker.test.js); README "Handlers" one sentence; CHANGELOG Fixed.
- Without it: as in 1.5.0. Ship and document: "a handler that registers itself again from its own call runs again for the
  same message, without end; register again after the call returns".

**E-2. Canvas control (R2 R4 R5 R6 R7 R10 R11).** LOW x7; R7 new in this release, the rest as in 1.5.0 (R5 for the first
canvas). All in makeCanvasControl (:1777-1889) plus one post (:2100).
- R2 walk, X2c, UNTESTED: `add`: `{ f: fn, k: inCb, g: gen, a: fn === cur ? 0 : depth }`; `walk`: `var g = ++gen;` then
  call e only `if (e.g < g || e.a === g)`, around the call `depth = e.g < g ? g : 0; cur = e.f;` and restore both after.
  Runs the start entries and what they add (W8-E2-13 "AN"), not a function that registers itself again (W8-E2-17 1 call,
  F104 c3, E21 becomes "A B X" as E21 wants), and nothing two levels deep (V102 / N125 chains end). X2 (tested) breaks
  W8-E2-13, X2b (tested) breaks W8-E2-17; X2c is built from those two runs and must be run first. Gate: V102 (frozen 31 =
  cap), N125, W8-E2-13, W8-E2-17.
- R4, X3: :1780 `visible = kept.visible !== false` (was `true`). Gate: V104 / F121 / N123 (frozen: 20 of 20 ticks hidden).
- R5, X4: :2100 lw:canvas carries `visible: !(doc && doc.hidden)`. Gate: V105 / F126 / N122 (frozen: true in the callback).
- R6, X5: frame() calls pauseLoop() first (:1831). Gate: V106 (frozen 1508 / 1511 ms), V116 (rAF replaced from outside:
  frozen 8 / 3 ms for a 600 ms loop; fix2 601 / 607), F122, F127, N121. Changes W8-E2-18's interval line to [40, 70, 70, 40, 40].
- R7, X7: add() also pushes its off function to `kept.cur`, the list of the control whose callback is running; adopt()
  runs and empties its own list before the callback (`mine`), dispose() empties it. Gate: V107 / F123 (frozen 3 calls per
  resize after 3 canvases). Text alternative Q-V4 (b).
- R10, X10: keep cb's return value; a native promise gets `.then(undefined, e => { try { fail(e) } finally { throw e } })`,
  as a post handler's (:133-138); the replay (:1879) the same. Gate: V110 / N124 (frozen: nothing on h.on("error")).
- R11, X6: frame() on a dead control returns a no-op stop (`if (dead) return function () {};`). Gate: V111 / N126
  (frozen 20 of 20 ticks). Inverts W8-E2-14's last line (Q-V5).
- Files: Worker.js; test/Worker.test.js (W8-E2-14, -18 lines; new W8 tests from the cases); README.md:475-480, Worker.d.ts
  :779-798 only where Q-V4 / Q-V5 pick text; CHANGELOG.
- Without it: R7 piles one listener per canvas (memory) only when a callback registers on ANOTHER control; R10 loses an
  async callback's error; the rest cost CPU in a hidden tab or a late first frame. Ship and document is possible; R7 is a
  regression of this release.

**E-3. Adoption teardown (R12).** LOW; new in this release. Tested (fix2: N127 HELD, V112's destroy and vis checks HELD;
W8-E2-8 and -9 green).
- Root: :2167-2174 destroy() calls terminate() before `_dead = true` and the clears; :2109-2114 me.end() has no
  try/finally; :2115 old.end() can throw before the new adoption is wired.
- Fix (X12b): destroy(): `this._dead = true; try { this.terminate(); } finally { clear the three sets }`; me.end(): each
  removal in its own try/finally; `try { old.end() } finally { wire ResizeObserver, resize, visibilitychange, pushVis() }`.
- Gate: V112 / N127 with a removeEventListener that throws once (frozen: destroyed false, spawn() works; the new canvas
  gets no visibility message). The first X12 (wire, then old.end()) broke W8-E2-8: keep old.end() first.
- Files: Worker.js; a W8 test; CHANGELOG. Without it: only foreign code that throws reaches it. Ship and document.

**E-4. frameChannel (R8 R9 R13 R15).** VERY LOW x3, LOW x1 (R9). Tested (fixall: V08, N021, V15, N024 HELD; frame-switch
20/20, boundary 11/11). produce() / read() are hot paths: torture must stay green.
- R8, X8: makeRing produce (:387-398): `if (disposed) return false;` before transport.send, and the catch rethrows
  without keeping the buffer when disposed. Gate: V08 / N021 (frozen: true, frame sent after dispose(); 1 buffer kept).
- R9, X9: readInto() `if (display === null || display.byteLength === 0) return false;` (:558). Gate: V09 / N022 readInto
  (frozen TypeError). read() still returns an empty view: say so in README.md:180 (T-1).
- R13, X13: `(f - base) >>> 0` at :542 and :569; :286 `letGo(sent !== 0 ? 17 : 1)`. Gate: V13's lag line (frozen dropped
  0 for 2^31 + 2), N023 (life without RESENT). Not fixed: a switch at exactly 2^32 frames sends nothing again (FRAMES is 0):
  write it in decisions/0001 W8E-F5 (T-1).
- R15, X15: before `display = null` at the move to shared (:476-477): `if (was === null && display !== null &&
  !readSinceSwap) dropped++;`. Gate: V15 / N024 (frozen dropped 0). N025's count moves 3 -> 4 (correct, x15 run).
- Files: Worker.js; test/frame-switch.test.js; Worker.d.ts :398-401 if wording changes; CHANGELOG.
- Without it: VERY LOW; ship and document (T-1 carries the sentences).

**T-1. Text (R3, R14, R9, R2's LEDGER, R13's decision; plus the limit sentence of every unit not done).** No engine.
- R3: CHANGELOG.md [Unreleased], the second-adoptCanvas bullet (:35-37): add "The first adoption ends: its pause(),
  resume() and resize() no longer reach the worker" (README.md:478 and Worker.d.ts:214 already say it).
- R14: README.md:480 and llms.txt:369-370: "Two controls made before the FIRST canvas arrived each clear it at every
  resize ...; two that wait for a later canvas: only the first one writes" (V114).
- R9: README.md:180 / llms.txt:175-176: the consumers built after the throwing one also lose the frame they hold until the
  next one (read() empty; readInto() false with E-4, a TypeError without it).
- LEDGER: correct E21 (a33c42e0's walk does not end on a chain of additions: V102 31 calls, N125); one entry per row that
  ships unfixed; decisions/0001 W8E-F5: the 2^32 resend and, without E-4, the 2^31 lag.
- Gate: readme.test.js where it pins sentences; a reviewer on doc truth.

## 6. Step 7: five sentences neither auditor ran

Five sentences of README.md (canvas section) and CHANGELOG.md [Unreleased] that no case of either auditor checks; one case
each (verify/cases2/T1..T5, frozen engine, Chromium 151.0.7922.34 + Firefox 153.0, batch 2, each also run on 1.5.0):

| Case | Sentence | Frozen | 1.5.0 | Verdict |
|---|---|---|---|---|
| T1 | README.md:478 "Put `ctx.on()` outside the callback: in it, it registers once more for each canvas." | a ctx.on() handler made in the callback runs 1, 2, 3 times at canvases 1, 2, 3 | 1, 1, 1 (callback ran once) | TRUE |
| T2 | README.md:479 a late onCanvas() "runs right after `onCanvas()` returns, with the newest size, visibility and pause" | after two resizes and a hide: w 160, h 70, canvas 160x70, visible false | no late callback (null) | TRUE |
| T3 | README.md:476 "`adoption.pause()` ... and `ctl.pause()` ... stop the loop until a `resume()` from either side" | 0 ticks paused either way; 20 of 20 after the resume from the other side | the same | TRUE |
| T4 | CHANGELOG.md [Unreleased] Changed "`ctl.pause()` before the first canvas, or inside the callback, now holds" | ctl.pause() in the callback: 0 ticks for an early control and for a late one | early control 20 ticks (the first visibility message undid it), late 0 | TRUE |
| T5 | README.md:480 "every resize, and every `adoption.resize()`, clears the bitmap and resets a 2D context, also when the size did not change" | pixel 0,255,0,255 before, 0,0,0,0 after an equal-size resize; transform a,d,e,f = 1,1,0,0 after a scaled translate | the same | TRUE |

All five hold. T4's 1.5.0 row confirms the CHANGELOG's "used to" (20 ticks while paused). T4 covers the in-callback half of the
sentence; the before-the-first-canvas half is F105's (fable, HELD).

## 7. Questions for the maintainer

Answered (2026-12-21, in chat): Q-V1 (a) "Hold for E-1 to E-3": the release waits for E-1, E-2, E-3 and T-1;
E-4's rows ship documented (T-1 carries their sentences).
Q-V2 (a) a dispatch calls only the handlers present at its start (X1). Q-V3 (a) X2c (UNTESTED: E-2's coder runs it first,
against V102, N125, W8-E2-13 and W8-E2-17). Q-V4 (a) engine X7. Q-V5 (a) frame() on a disposed control does nothing (X6;
W8-E2-14's last line is inverted). Q-V8 (a) X12b: wire the new adoption, then throw the foreign error.
Q-V6 and Q-V7 stay open for E-4 (next wave); T-1 writes R9 and R13 as limits as the frozen engine has them (readInto()
throws a TypeError on the detached frame; a lag of 2^31 or more frames and a switch at exactly 2^32 frames are not counted).

Each question: options in full, my pick first.

**Q-V1. What does the release wait for?**
- (a) PICK. Hold for units E-1 (dispatch, R1), E-2 (canvas control, R2 R4 R5 R6 R7 R10 R11), E-3 (adoption teardown,
  R12) and T-1 (text); ship E-4's rows (R8 R9 R13 R15, all VERY LOW or LOW, all but R13 as old as 1.5.0) with T-1's
  sentences and LEDGER entries, and fix them in the next wave. Reason: R7 and R12 are new in this release, R1 and R10 are
  the two MEDIUM rows, and every one of these fixes ran green against its case and the repo's tests (section 5).
- (b) Hold for all four engine units and T-1.
- (c) Ship now with T-1 only: every engine row becomes a written limit (README / Worker.d.ts / LEDGER), fixes next wave.

**Q-V2. A handler added (or added again) during a dispatch of on() / onRaw() / on("error"), worker side and handle side:
does it get the message being dispatched?**
- (a) PICK. No: a dispatch calls only the handlers there when it starts (X1, bounded by the size at the start; a handler
  that takes itself off and registers again gets each message once). Write the rule in README "Handlers".
- (b) Yes, one level: as the canvas walk after X2b (one added by a handler present at the start runs; one added by that
  one waits). More code on the message path for a rule no program asked for.
- (c) No change in the engine: README says a handler that registers itself again from its own call is called again for
  the same message, without end.

**Q-V3. The canvas walk (R2): which rule bounds a chain of listeners that each add one?**
- (a) PICK. X2b: the entries there at the start, and the ones THEY add, run in this walk; deeper ones wait for the next
  message. W8-E2-13 ("AN") stays green; E21's "A B A" stays as it is (X now also runs on the first message).
- (b) X2 (stamp only): nothing added during a walk runs in it. Simpler, but W8-E2-13's ruled "AN" becomes "A"
  (batch 2: that test fails on X2).
- (c) E21's wanted design: stamp, and skip an entry added during the walk whose function already ran ("A B X"). Bounds
  re-registration too; needs a search per added entry; not built or run here.

**Q-V4. R7: a listener that control B's callback puts on control A.**
- (a) PICK. Engine (X7): it belongs to B's callback and is dropped when B's callback runs again, like B's own.
- (b) Text only: README.md:478 says "listeners added inside the callback to its own control are dropped first";
  the others pile up, one per canvas.

**Q-V5. R11: frame() on a disposed control.**
- (a) PICK. Starts nothing and returns a stop function that does nothing (X6). W8-E2-14's last assertion ("frame() after
  dispose() runs, as before (no ruling)") is inverted.
- (b) Keep; Worker.d.ts:798 and README say that frame() after dispose() starts a loop that no visibility or pause
  message reaches.

**Q-V6. R9: a ring consumer whose held frame was recycled by an earlier consumer's throwing onFrame.**
- (a) PICK. readInto() returns false on the detached frame (X9) and README.md:180 / llms.txt add: the consumers built
  after the throwing one also lose the frame they held, until the next frame (read() returns an empty view).
- (b) Engine: catch per consumer in the dispatch so a throw does not end it. Changes the documented "a throw ends the
  dispatch" rule (README.md:180) and the handle's _onMessage; not built or run here.
- (c) Text only, readInto() keeps throwing a TypeError.

**Q-V7. R13: counters at 2^31 and 2^32 frames.**
- (a) PICK. X13: a lag of 2^31 or more counts in `dropped` (`>>> 0`), and RESENT is set only when the newest frame was
  really sent again; decisions/0001 W8E-F5 adds that a producer switched at exactly 2^32 frames sends nothing again.
- (b) Text only: both consequences written into W8E-F5 and Worker.d.ts `dropped`.

**Q-V8. R12: a second adoptCanvas() whose old adoption's teardown throws (foreign EventTarget / ResizeObserver).**
- (a) PICK. X12b: the old teardown runs every step, the new adoption is wired anyway, and the error comes out of
  adoptCanvas() (the canvas was already sent; the caller sees the foreign error). destroy() marks itself dead and clears
  its handlers whatever terminate() throws.
- (b) As (a), but the error is caught and reported on h.on("error") instead of thrown.

## 8. Provenance

- Verifier: claude-opus-5-5 (Claude Code). Start 2026-12-21 05:41 UTC, end 06:56 UTC.
- Target: pkg/ = 6681eaf (Worker.js a33c42e0), 1.5.0 = old/1.5.0/Worker.js 9ee37b9a. Fix builds: verify/fix/Worker.fixall.js
  807a6890, Worker.fix2.js 555c44e2, Worker.fix2b.js 12626865, Worker.x15.js 7621c5df (verify/fix/mkfix.py rebuilds each;
  fixall rebuilt to the same sha). X2c is not built.
- Node v22.23.5, v24.22.3, v26.8.2 (harness NODES; repo tests and torture on v26.8.2 only). Browsers: headless Chromium
  151.0.7922.34 and Firefox 153.0 (Playwright, through browser.mjs), once each, on Node 26.
- Harness: run-batch.sh, controls K1, K2, KB1 OK in every batch; 3 batches, all exit 0.
  - Batch 1 (verify/cases, results-1.tsv, work/verify-20261221T055124Z): 39 cases, 65 rows: 60 VIOLATION, 5 HELD.
  - Batch 2 (verify/cases2, results-2.tsv, work/verify-20261221T063328Z): 80 cases, 180 rows: 144 HELD,
    35 VIOLATION, 1 ERROR (N109, the case's own getContext bug, same on frozen).
  - Batch 3 (verify/cases3, results-3.tsv, work/verify-20261221T064630Z, ended 06:53:42 UTC): 52 cases,
    106 rows: 83 HELD, 23 VIOLATION.
- Quiet lock: batch 1: 2 BUSY waits of 30 s (another package's untimed job); batch 2: 68 BUSY waits (about 34 min, the same
  other package); batch 3: 2 BUSY waits. Host PRELIMINARY at the start of batches 1 and 3 (load1 2.17 and 3.42, baseline
  1.34, another node at about 100 % CPU), QUIET at batch 2's first check (load1 1.89). No verdict here rests on a timing
  ratio near a threshold: the loop rows compare 8 ms with 600 ms and 1508 ms with 20 ms.
- Simulated: "hidden" (document.hidden overridden + a dispatched visibilitychange); R13's frame counts (FRAMES set through
  the offered memory); R12's foreign throw (a removeEventListener that throws once).
- Not run: torture.mjs to its end (56 s cap, both builds), parity.test.js (pins the frozen file), X2c, a real hidden tab,
  WebKit.
