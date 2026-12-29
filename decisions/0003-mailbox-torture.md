# 0003 -- mailbox() torture design

- Status: proposed
- Date: 2026-10-18
- Session: M2 (@zakkster/lite-worker 1.4.0, track M)
- Findings: expands decisions/0002 M-12 (G3, G4, G5, G6); amends M-04 and
  M-08 (decisions/0002 Amendment A4)
- Scope: design only. No edit to `Worker.js`, `Worker.d.ts` or `test/` is
  made or approved by this record. The design needs 0 exports beyond the
  decisions/0002 surface, 0 new flags and 0 test hooks in shipped code.
  CODE (M3 and later) still needs the maintainer's explicit approval; E2
  has passed (decisions/0002 A6).

## Context

decisions/0002 M-12 lists the lanes and controls of the mailbox torture in
one paragraph each. It leaves open how a probabilistic real-thread control is
gated (G4), how death is injected without a shipped hook (G5), and how each
worker isolate is measured (G6). This record fixes those, before any code, so
M3 builds against a written oracle rather than inventing one while it codes.

The suite law applies: every gate ships a control that must fail, the oracle
is exact for every interleaving, and each run does a fixed op count, never a
wall-clock amount. A measurement is a mutant build, and a mutant build is
code, so no firing rate is measured in M2: SPSC, slab and wake-up controls
are measured in M3, the MPMC control (C5) in M5. Every rate quoted below is
labelled expected, not measured.

Precedents in `test/torture.mjs` that this design reuses (by name since
2026-12-20, the line numbers had moved):

- stamp-all-equal check over a record's words: the T3 reader, `runHostile()`;
- serialized-producer SPLICE and the "source drifted" failure: the T3/T5 seqlock
  control in `t9()`;
- spoofed handshake plus its positive half: the W-10 control in `t9()`;
- T6 retention gate, `maxBytesPerOp: 8`: `t6Run()`, `T6_LIMITS` (`maxMajorsPerKOp: 0`
  stood here too; it could not fail and is out since 73fa709, 2026-12-25: LEDGER C35);
- heap delta after settle over a fixed count (transfer path): "T6 over
  the real thread (transfer mode)" in `t3()`;
- pinned-handle retention control: the T7 retention control in `t9()`;
- layout conformance step: T8, `t8()`;
- the `torn` firing precedent: the `r.torn` check in `t3()`;
- self-contained factory serialized into `_source`: `buildSource()`
  in `Worker.js` (`__makeFrameChannel`).

## T-00 -- M3 dependencies the tests rely on

The tests read nothing from shipped code beyond the public API, but they
depend on five documented M3 choices. If M3 does not make one, the lane that
needs it is blocked and M3 must say so.

- **D1.** The lane factory is serialized into `_source` as a self-contained
  function, like `__makeFrameChannel` (`buildSource()` in `Worker.js`), with stable SPLICE
  anchors so a mutant can be cut from the shipped body.
- **D2.** The ARMED word is documented (M3's pick; the review nit was header
  word 1; decided, see "M3 decisions"; moved to word 72 of the cold line by
  B3-L, 2026-12-13, with the producer's HEAD copy at word 34). C10-s and the
  layout conformance step depend on it. The 128 B inter-lane stride (a 128 B
  GAP between hot words, not just rounding) is documented; L2 (lanes sharing
  one SAB) and conformance depend on it.
  2026-12-13 (L2): the engine places one lane per SharedArrayBuffer, so L2 (tier
  M2, test/torture/mailbox-fan.mjs, salts 0x6d620201 op / 0x6d620202 key) runs 8
  lanes on 8 SABs and proves isolation between lanes, transports and isolates;
  the 128 B gap between two lanes of one SAB is exercised by no tier until a
  multi-lane SAB exists.
- **D3.** The slab bitmap layout is documented (C6-s, `slabRestOk`).
  Superseded for SPSC lanes 2026-12-15 (B5a, Q-S1): the slab layout documented is the one of "M3 decisions" D3 below,
  with no bitmap. `slabRestOk` and C6-s are kept for M5's bitmap, if M5 builds one.
  (2026-12-25, Amendment M5: M5 built none. `slabRestOk`, C6-s and C6-r are void.)
- **D4.** `Atomics.waitAsync` is looked up at construction or later, never at
  module load, so L10's arm counter can wrap it. (Built, B5b, 2026-12-15: `watch()`
  returns false when it was missing at construction or is missing at the call, and
  each arm reads the live property. Unit tests "B5b A8", controls noCtorCheck,
  noLiveCheck and cachedWait.)
- **D5.** The MPMC layout is documented at M5.
  (2026-12-25, Amendment M5: documented in decisions/0002, "Amendment M5".)

## T-01 -- Files (planned; none created in M2)

- `test/torture/mailbox.mjs`: the tier bodies and the shared predicates
  `oracleOk`, `fullAcctOk(accepted, full, attempted, delivered)`,
  `slabRestOk(popcount)`, `wakeOk(stranded)`, `handshakeOk`, `settledOnceOk`.
  The predicates are shared by the real tiers and the controls (the
  "Shared gate predicates" convention of `test/torture.mjs`).
- `test/torture.mjs` registers them after T9 as tiers M1-M10, MP, MC: one
  entry point, one "ok", T0-T9 byte-identical. Inline bodies would double a
  1050-line file.
- `test/torture/mb-layout.mjs`: the ONLY test-side copy of the M-03 layout
  (HEAD at word 0, TAIL at word 32, cold line at word 64 and up, payload at
  byte 384, plus the slab and ARMED words; B3-L adds the HEAD copy, word 34,
  and ARMED is word 72). A conformance step checks it
  against a live lane (T8 precedent, `t8()` in `test/torture.mjs`), so a layout change
  fails one place.
  (2026-12-29, F39: word 71 is POS_BITS. `oldRange()` clears it so that a lane runs on 32-bit
  positions as with an end up to 1.7.0, `newRange()` reads it, and `setPositions()` covers
  [0, 2^30) on a lane of two new ends.)
- `test/torture/mb-entry.mjs`: the worker entry, modes `run`, `inject`,
  `probe`. `thread-entry.mjs` is untouched. (B4, 2026-12-13: built modes are
  `run` (L1, L3, L8, L8R) and `inject` (L5); mode `probe` is still to come.
  Superseded 2026-12-13: L2 is a `run` lane too, and mode `probe` is not in
  mb-entry.mjs; it lives in mailbox-alloc.mjs, see below. 2026-12-15: L3S and L7
  are `run` lanes too, and L5R, the reverse of L5, is an `inject` lane.)
- `test/torture/mailbox-death.mjs` (B4, 2026-12-13): tiers M5 (L5 forward) and
  M8 (L8, C8, C11), with `handshakeWhy`, `c8Why` and `l5Why`. It imports
  `oracleOk` and `floorOk` from mailbox.mjs and every header word from
  mb-layout.mjs. `npm run torture` now has 17 tiers (it was 15).
- `test/torture/mailbox-fan.mjs` (2026-12-13, a24d22d): tier M2 = L2, the
  cross-wire control, C1-s and C2-s.
- `test/torture/mailbox-alloc.mjs` (2026-12-13, a24d22d; slab windows 2026-12-15,
  B6a): tier M9 = L9 on a fixed and a slab lane, C9, C9w (both lanes) and the GC
  lane (F-07). It is its own worker entry, mode `probe`: mb-entry.mjs has no such
  mode.
- `test/torture/mailbox-respawn.mjs` (2026-12-15, c5aa2c2): tier M7 = L7, and the
  WorkerHandle over real threads that the reverse direction of L5 uses.
- `test/torture/mb-stamp.mjs` (2026-12-15, B6a): tier M6 = L6 on a slab lane, its
  twin and the headFirst / sealFrees splices. Its own worker entry, mode `stamp`.
- `test/torture/mb-wake.mjs` (2026-12-15, 033870d, B6b): tier M10 = L10 on both
  wake paths and C10-s. Its own worker entry, mode `wake`. `wakeOk` is in
  mailbox.mjs.
- `test/torture/mb-firing.mjs` (2026-12-13, a24d22d): the G4 runner (T-06) for
  C1-r and C2-r, since 2026-12-15 (B6b) C10-r, and since 2026-12-25 C5-r (its run and its
  verdict are in mq-firing.mjs). NOT part of `npm run torture`.
  It refuses C6-r (void for an SPSC slab lane, which has no free bits)
  with exit 64. (2026-12-25, Amendment M5: void for M5 too, there is no bitmap.) Before every set it
  checks itself: the fault forced by hand on one thread, canned reports, a
  silent, a crashed and a hung child, and the correct build in the mutant's
  slot.
- `npm run torture` has 19 tiers at a24d22d (was 17), 23 at ac52340 and 24 at
  033870d (2026-12-15).
- `test/torture/mb-orders.mjs` and `test/torture/mb-orders-thread.mjs`
  (2026-12-13, wave 3c): tier MO, the thread-order checker, see the wave 3c note
  under "M3 decisions".
- `test/torture/parity-trace.mjs` and
  `test/torture/golden/parity-1.4.0.json` (T-08).

## T-02 -- Lanes

Every lane is DETERMINISTIC: the oracle is exact for every interleaving (a
per-producer `(producerId, counter)` check, a conservation count, or a
structural predicate) and each run performs a fixed op count. Where a lane
has real threads, the thread timing changes which interleaving runs, never
the verdict.

| Lane | Files | Threads | Oracle |
|---|---|---|---|
| L1 | mailbox.mjs, mb-entry.mjs | main + 1 worker | `oracleOk` |
| L2 | mailbox-fan.mjs, mb-entry.mjs, mb-layout.mjs | main + 4 workers | `l2Why` per drain, `oracleOk` per lane, 5 isolates |
| L3 | mailbox.mjs, mb-layout.mjs | main + 1 worker | `oracleOk` + TAIL < 0 |
| L4 | mailbox.mjs | main only | `fullAcctOk`, 0 exhaustion |
| L5 | mailbox-death.mjs, mb-entry.mjs, mb-layout.mjs; reverse also mailbox-respawn.mjs (ThreadWorker, withHandle) | main + 1 worker (reverse: one thread per case on a real WorkerHandle) | K (d3: K + 1) delivered (B4, 2026-12-13); d4 on the slab lane L5S: K (B6a, 2026-12-15); reverse `l5rWhy`: j + 1 callbacks, HEAD at start + j, FULL until terminate(), RETIRED after it (2026-12-15) |
| L6 | mb-stamp.mjs (its own worker entry, mode `stamp`), mb-entry.mjs | main + 1 worker (M5: 4+4) | stamp, in every callback (tier M6, B6a, 2026-12-15; `slabRestOk` is M5's). (2026-12-25, Amendment M5: `slabRestOk` is void; the MPMC L6 is in tier M11, main pushing to 4 workers) |
| L7 | mailbox-respawn.mjs, mb-entry.mjs, mb-layout.mjs | main + 3 generations x 1 worker on ONE WorkerHandle; retention: 4096 cycles, in-process mock Worker | per-drain oracle per generation, REST accepted === delivered by the sealed drain, then 0; byes by end; RETIRED after the end; late messages reach no handler (tier M7, 2026-12-15) |
| L8 | mailbox-death.mjs, mb-entry.mjs, mb-layout.mjs | main + 1 worker | `oracleOk`, `windowBad`, `handshakeWhy` (B4, 2026-12-13) |
| L9 | mailbox-alloc.mjs | main + 4 workers | one judged reading of 100,000 ops <= 8 B/op, per isolate, on a fixed lane (windows 1-3) and a slab lane (windows 4-6: pushSlab() of len 0..4, slot 4) (T-04) |
| GC lane | mailbox-alloc.mjs, mb-layout.mjs | main, worker 1 | 0 GC events in 4M ops, 7 branches (9 since B5a: slab-i32, slab-f64) |
| L10 | mb-wake.mjs, mailbox.mjs (wakeOk), mb-entry.mjs, mb-layout.mjs | main; main + 1 worker (WP, WC) | `oracleOk`, `wakeOk`; one thread: exactly R + 1 waitAsync calls (manual: 0); threads: no lost wake, no stuck pass, calls REPORTED (tier M10, 2026-12-15) |
| MP | parity-trace.mjs, golden | main + 1 worker | deep-equal trace |

Rows changed 2026-12-13 (a24d22d): L2 was "mailbox.mjs, mb-entry.mjs" with
`oracleOk` per producer; L9 was "mailbox.mjs, mb-entry.mjs", main + 1..4 workers,
"per-isolate T6 gate" (superseded: see T-04); the GC lane row is new (F-07).
mailbox-fan.mjs imports `oracleOk` and `floorOk` from mailbox.mjs.
Changed 2026-12-14: L9's row said "one reading"; a shrunk window is now read
again (T-04).
Changed 2026-12-15 (c5aa2c2, 03bbb99): L5 gained d4 and the reverse direction, L9 the
slab windows; the files of L6 and L7 were planned as mailbox.mjs. (033870d): L10's row
said "mailbox.mjs" and "arms". (Wave 6 lane T): L9 and the GC lane each run in a child
process of torture.mjs (T-04).

- **L1 uncontended.** 1 worker, 4 lanes (worker -> main and main -> worker,
  each i32 and f64), 1e5 records per lane. The f64 values include -0, +-Inf,
  2^53 and a denormal; NaN is checked with `Number.isNaN` only (payload bits
  may canonicalise, decisions/0002 M-03). The i32 lane is compared against
  `v|0`. Deterministic: single producer, single consumer, exact oracle.
- **L2 fan-in / fan-out.** 4 workers, fan-in 4 -> main and fan-out
  main -> 4: 5 isolates. One lane per producer, so the oracle is per
  producer. Deterministic: lanes are independent and each is SPSC.
- **L3 wrap.** Single thread plus 1 worker. `mb-layout` sets
  HEAD = TAIL = 2^31 - 4 while both sides idle; the lane then moves
  4 x CAP records and the test checks TAIL went negative (so the wrap was
  crossed, not merely approached). Deterministic: the start state is written
  while idle, the oracle is exact.
  Slab leg (B6a, 2026-12-15, tier M3 "L3s"): lane id 17, CAP 8, words 2, slotWords 3, f64, a real
  worker producing by pushSlab(); main sets HEAD = TAIL = 2^31 - 4 while idle, 4 rounds of (push to
  FULL, drain): delivered 32, FULL 4, TAIL = HEAD = -2147483620, fixed words, length and slot payload
  checked. Control noWrap (start 0) fails "TAIL 32 never went negative". Planted engine faults (on a
  copy): the slab cache compare made `| 0) === cap` -> "oracle accepted=36 delivered=0"; the slot copy
  writing 0 past the wrap -> 19 payload mismatches; the length element written 0 past the wrap -> 19
  length mismatches. One run each, Node v26.8.2.
  (2026-12-29, F39: L3 and L3s run at both edges (`mb-entry.mjs` EDGES): 2^31 - 4 on a lane kept
  on 32-bit positions, and 2^30 - 4 on a lane of two new ends, where TAIL must have wrapped at
  2^30. Control noWrap runs at both.)
- **L4 slow consumer.** Single thread. CAP accepted, then FULL;
  `fullAcctOk` holds (accepted + FULL = attempted, accepted = delivered).
  Superseded for SPSC lanes 2026-12-15 (B5a, Q-S1): on a slab lane 1e5 mixed ops return
  SLAB_EXHAUSTED 0 times and SLOT_TOO_SMALL at least once. (There is no SLOTS = CAP - 1 leg: SLOTS is
  CAP and code 2 is never returned.) `len` greater than the slot size returns SLOT_TOO_SMALL.
  Deterministic: one thread, no interleaving. B5a's unit tests give the codes
  (test/mailbox-slab.test.js "A3:").
  The 1e5-op slab leg is tier M4 "L4s" (B6a, 2026-12-15): CAP 8, words 1, slotWords 4, i32, one thread;
  0.80 push (len 0..4), 0.05 push with len 5..7, 0.15 drain. Seed 0x1a2b3c4d: OK 59,361, FULL 20,773,
  SLOT_TOO_SMALL 4,980 (= the bad pushes), SLAB_EXHAUSTED 0, delivered 59,361, 0 mismatches. A code-3
  push counts in attempted, never in accepted or FULL, and keeps its record staged. Controls (MC,
  against an importText twin): noLenSab (the slab length check removed) fails "SLOT_TOO_SMALL 0 times";
  full2 (FULL returned as 2) fails "SLAB_EXHAUSTED returned 20773 times" = the twin's FULL count.
  Cannot see: once codes 2 and "other" are ruled out, `accepted + FULL = attempted - SLOT_TOO_SMALL`
  holds by counting, so only accepted = delivered can fail; a code-3 push that writes ring or slab
  words without storing TAIL.
  (Old text: with SLOTS = CAP + 1, 1e5 mixed ops return SLAB_EXHAUSTED 0 times; with SLOTS = CAP - 1 it
  must be returned at least once.)
- **L5 death between write and publish.** See T-03.
- **L6 contended.** Real threads. A slab lane with CAP 32 (B5a, 2026-12-15, replacing "a 32-slot slab (one
  bitmap word)"), 1 producer worker, main consuming. Each slot is stamped with its
  record id and checked all-equal (the T3 shape, `runHostile()` in `test/torture.mjs`).
  `slabRestOk` (popcount at rest) has nothing to count on an SPSC lane and is kept for M5's bitmap, if M5
  builds one. M5 adds the MPMC CAP 4 queue with 4 x 4 threads.
  (2026-12-25, Amendment M5: no bitmap, so `slabRestOk` is void. The MPMC queue of capacity 4 is
  built with one pusher, main, and 4 workers: tier M11, `test/torture/mq-race.mjs`.)
  Built here (B5a): the thread legs of
  test/mailbox-slab-copy.test.js "B5a A1" (36 cells, a producer on a thread); the L6 tier lane is tier M6
  (B6a, 2026-12-15, test/torture/mb-stamp.mjs): id 18, CAP 32, words 2, slotWords 16, i32; record k carries k in every
  word, len 1 + k % 16. A: 32,768 records free-running. B: the worker fills to FULL, main holds the first
  slot inside onRecord while the worker's one push must be FULL. C: the worker fills, main seals as
  terminate() does, 4 attempts must be RETIRED, the sealed lane drains 32. Cannot see: a stale copy of
  the same record (one value per record), word order, f64 / other shapes, the wrap, the fallback; phase A
  shows a fault only as far as scheduling exposes it. A worker that throws fails M6 with its own error,
  not a 30 s timeout (controls: thrown in A, thrown in B). Deterministic: stamp equality and the
  rest popcount hold for every interleaving of a correct build.
- **L7 respawn.** 3 generations of 1 worker each. After retire, the test writes into the tapped old SAB
  through `mb-layout` and stores TAIL: 0 records are delivered. Old-generation `lw:mb:*` messages are
  ignored. A push after retire returns RETIRED. Per generation accepted === delivered. Retention: 4096
  create / push / drain / retire cycles, then `tracker.size() === 0` after 3 settles (2 until
  2026-12-14), plus a pinned-lane control (T9 shape, the T7 retention control in `t9()`) that keeps
  size >= 1. Deterministic: retire is a state transition, not a race. Built (2026-12-15) as tier M7,
  test/torture/mailbox-respawn.mjs. Ends, one per generation: g1 terminate() (no bye), g2 the worker
  disposes its ends and closes its port (one bye, gen 2; main's next push is RETIRED BEFORE terminate(),
  with the ring empty: what B3b-2 changed), g3 destroy() (judged as g1). The worker's producer is gen 1
  in every generation (a fresh transport), so for worker -> main messages only the handle's
  `w.onmessage = null` keeps generations apart: control C-late splices it out. Retention: tracker.size() 0 and
  collected === tracked (lite-leak's onLeak fires once per collected object that was never untracked, so
  "0 leaks" is the wrong rule). It sees main's consumers (onRecord and SAB), main's producers and the
  lw:mb listeners. retire() drops the producer's SAB, so since 2026-12-15 the offer it keeps is tracked
  too, and engine mutant "retireLanes keeps every retired producer" fails M7 (LEDGER D17). Controls: both
  lanes kept, retireLanes, sealNoOff. A late error event or messageerror event must reach no handler
  after an end, and destroy(), not terminate(), removes the handle's own on() and onRaw() handlers;
  controls: terminate() keeps onerror, terminate() keeps onmessageerror, destroy() keeps on(), destroy()
  keeps onRaw().
- **L8 transfer fallback.** Transfer mode forced, and auto mode without COI.
  FULL at CAP + 1 until the drain ack returns credit. Carries C8, the
  rejected-SAB cases (T-07), and the pre-verdict rule: pushes before the ack
  go over the fallback; 0 lost, 0 duplicated across the switch.
  Deterministic: the credit window is a count.
- **L9 allocation.** See T-04.
- **L10 wake-up.** The per-frame path (forced, drain on `setImmediate`) and
  the waitAsync path each run under the oracle. Single thread: R scripted
  bursts of 1000 give exactly R arms (counted by a test wrapper, D4). Heap
  delta after settle divided by M messages <= 8 B (heap-delta shape,
  the transfer leg of `t3()`). Bytes per arm are REPORTED, not gated. After each
  burst's last push, `Atomics.notify(i32, TAIL_WORD, 1) === 0` (no stranded
  waiter, `wakeOk`). Deterministic: arms follow bursts, not messages, and
  the stranded count is exact.
  (2026-12-15, B5b) R + 1 arms, not R; gated by tier M10 since 033870d. On one
  thread R bursts, each waited out, give R + 1 waitAsync calls: the first is `watch()`
  itself (unit test "B5b A3": 51 calls for 50 bursts). The per-frame path is the option
  `wake: "manual"`. `wakeOk` is read in the turn of the burst's last push: a turn later a
  healthy watched lane is armed again, and the notify returns 1.
  Built (2026-12-15, B6b) as tier M10, test/torture/mb-wake.mjs. One thread: R = 100
  bursts of 1000, CAP 1024, start 2^31 - 50,500 so that a burst crosses the wrap. Paths:
  watched (push()), slab (pushSlab()) and manual (drain() on setImmediate): 101 / 101 / 0
  waitAsync calls, 100,000 of 100,000 records each, probe 0 in every burst's own turn.
  Controls: noNotify, noNotifySlab, oneRecPerWake, shift, two cross-judges. On the manual
  path `wakeOk` is decorative (nobody arms); its gates are the oracle, 0 calls and ARMED 0.
  Threads: WP (the worker produces, f64) and WC (the worker consumes, i32), CAP 64. A
  producer-side probe is exact only while the consumer's thread cannot run, so there are two
  phases. Held: 20 rounds with the consumer's thread blocked in Atomics.wait: 64 OK, 1 FULL,
  probe 0. Free: 2000 bursts of 1 to 128 records, the consumer only ever woken. When HEAD
  stands still the producer asks; the consumer runs 64 turns of its own event loop and reads
  the lane: unread with a waiter asleep = lost wake, unread without one = stuck pass, nothing
  unread = a slow host. Controls, both variants: noNotify (both phases), deafWake (stuck
  pass), shift (the oracle). Retention (<= 8 B per message) is test/mailbox.test.js "B5b
  A12", not rebuilt here. Cannot see: C10-r's fault in the free phase (caught in 0 of 10
  runs; mb-firing.mjs is its gate), a lost wake that a later push of the same burst heals,
  and the list in the file's header.
  (2026-12-29, F39: M10 runs at both edges, its controls included: the burst lane starts 50,500
  records before 2^31 on 32-bit positions, and before 2^30.)
- **MP parity.** `frameChannel`, `post`, `call` and the export keys against
  `git show HEAD:Worker.js` (T-08). Deterministic: a recorded trace compared
  deep-equal.

## T-03 -- L5 injector (no shipped test hooks)

- The inject-mode shim (test code) taps the outgoing `lw:mb:sab` and exposes
  its SAB as `self.__mbTap`.
- The test body pushes K records through the real API, then writes record
  K + 1 through `mb-layout` at `Atomics.load(TAIL) & (CAP - 1)`: d1 writes
  W/2 words; d2 writes all W words; d4 also writes the record's slot and its length element
  (B5a, 2026-12-15; there is no slab bit). Then `process.exit(0)` without storing TAIL.
- d3 exits right after the TAIL store: the control; K + 1 must be delivered.
- K = 0, 1, CAP - 1, plus one run on a wrapped lane.
  (2026-12-29, F39: one wrapped run at each edge, 2^31 and 2^30.)
- On 'exit', main drains then retires. Exactly K records (d3: K + 1) arrive,
  in order.
- Reverse direction: the worker consumer exits inside its drain callback,
  before the HEAD store. Main's next push returns RETIRED, never FULL
  forever. (B3b-1, 2026-12-13: only once main has called `terminate()` on
  the handle, as the 'exit' step above does. A worker that exits stores no
  STATE, so without that call `push` stays at FULL.)
  Built (2026-12-15) in tier M5 as lane L5R, mb-entry mode `inject`. Main's producer (id 15, CAP 8,
  W 4, i32) on a real WorkerHandle (ThreadWorker of mailbox-respawn.mjs under `h.spawn()`) fills the
  ring while the worker waits; the worker's consumer stores its callback count in ctl and then calls
  `process.exit(0)` inside onRecord of record j. Cases: j = 0, 3, CAP - 1; j = 3 on a lane started at
  2^31 - 4; j = 3 on the fallback (mode `transfer`, both ends; the drain starts once all CAP records are
  there, so it is one pass); j = 3 with room left and no refill. The wrapped case starts at
  HEAD = TAIL = 2^31 - 4: TAIL and the producer's distance cross 2^31, while HEAD stops at 2^31 - 1.
  After 'exit': j + 1 callbacks, HEAD = start + j (the record in flight is not counted; on the fallback
  no ack at all, the pass never completed), STATE 0, no bye, exit code 0, every delivered record the
  generator's. Before `terminate()`: push() gives OK j times (fallback: none), then FULL, and FULL again
  on each of the next three event-loop turns -- the known state above, not a fault. After
  `h.terminate()`: RETIRED, TAIL unmoved, STATE 1, no lane id left on the handle; the room case (3 free
  slots) is RETIRED too. The checks before `terminate()` pin this known state: an engine that ends the
  lane by itself (STATE 1, or RETIRED from the first of those pushes on) fails them on purpose with
  "known-state pin moved: ..." and what to update. Controls, each with its exact reason: variant `after`
  (the worker exits after drain() returned, j = CAP - 1): "HEAD start + 8 != start + 7"; SPLICE noHook
  (`terminate()` without its `retireLanes` call): "the push after terminate() gave FULL, not RETIRED".
  What it cannot see: a thread killed by the host (a crash, `worker.terminate()`) rather than
  `process.exit()` inside the callback; a death inside a slab record; a `full()` that never reads STATE
  (a dead thread stores no STATE 1; B3b A3 and its control fullAlways1 hold that); a browser's Worker.
  (2026-12-29, F39: the wrapped case runs at both edges, so also from HEAD = TAIL = 2^30 - 4.)
- d3w (2026-12-15, 033870d, B6b, mailbox-death.mjs): d3 with no notify under a watched
  consumer, the producer on a real thread behind a real WorkerHandle; K = 0, 1, 7 and 7
  wrapped, each ended by drain() and by terminate(). The consumer sleeps on at K (known
  state, LEDGER E12); drain() gives record K and keeps watching; terminate() delivers it and
  ends the watch. The consumer first comes to rest (64 turns): without that, the last push()'s own
  late notify can deliver the raw record (LEDGER D20). 18 controls: 16 test the judge; d3n
  (the notify sent) and sealNeither have a cause of their own. test/mailbox.test.js "B5b A11"
  has K = 5, not wrapped, by counts.
  (2026-12-29, F39: K = 7 wrapped runs at both edges, and sealNeither at each. So there are 23
  controls: the 10 cases judged twice (20), d3n, and sealNeither twice.)
- MPMC (M5): CAS TAIL then exit; a consumer that CASes HEAD then exits. The
  layout is D5.
  (2026-12-25, Amendment M5: main is the only pusher, so there is no producer death. Workers die
  at five steps of a job in tier M13, `test/torture/mq-death.mjs`.)
- Built (B4, 2026-12-13) as tier M5, forward direction first. The worker keeps
  the SAB of its own outgoing `lw:mb:sab` in a local variable (it wraps its
  transport's `post`); there is no `self.__mbTap`. The raw record holds the
  words 0x5a5a0000 + i, and the test fails closed if that equals the
  generator's record K. Main checks the slot's words before its first drain,
  so an injector that writes nothing fails. Control for d1 and d2: main makes
  the TAIL store the worker never made; the record then arrives and the
  predicate must fail with "delivered K+1 != K". What M5 cannot see: a push()
  that publishes early (unit test "push order: copy before TAIL store").
  d4 built (B6a, 2026-12-15) on the slab lane L5S (id 16, CAP 8, words 3, slotWords 5, i32): the worker
  pushes K records by pushSlab(), then writes record K + 1's ring words (rawWord(i)), its length element
  (5) and its slot words (rawWord(0x100 + j)), and exits without the TAIL store. Main checks the ring
  words, the length element and the slot words, each on its own, before its first drain. Exactly K
  records arrive (K = 0, 1, CAP - 1, CAP - 1 wrapped). Control: main makes the late TAIL store; the
  record arrives and the d4 predicate must fail with "delivered K+1 != K", and the same trace judged as
  d3s (d3 on the slab) must be clean. d4 cannot see a pushSlab() that publishes early (the worker writes
  record K + 1 by hand); test/mailbox-slab-copy.test.js "B5a A4 control: publishFirst" and tier MO
  control sPublishFirst (row sSteady2) cover that. At K = 0 it cannot tell a wrong ring stride (position
  0 is element 0 for any stride); K = 1 catches one (review mutant sharedRingStride).
  The reverse direction is built too (2026-12-15, the bullet above). Still open: a death inside a slab
  record on the consumer side (reverse d4).

Deterministic: the publish (TAIL store) is the commit point (decisions/0002
M-09), so an unpublished partial write is invisible for every interleaving.

## T-04 -- L9 in-worker probe (each isolate)

- The worker is spawned with no `execArgv` override, so it inherits
  `--expose-gc` and, since 2026-12-15, the three no-JIT flags of its process
  (below).
- Probe op: one push (spinning on FULL) or one drain, while the peer keeps
  the lane moving.
- Superseded 2026-12-13 (ruled by the maintainer): `measureOps{ ops: 10000,
  warmup: 2000, stabilize: true }`; `checkOps{ maxBytesPerOp: 8,
  maxMajorsPerKOp: 0 }`, per isolate. Now: `measureOps{ ops: 100000,
  warmup: 2000, stabilize: true }`, one reading per isolate and window, after
  20,000 unmeasured ops; `maxBytesPerOp: 8`. At 10,000 ops one 256 KB page that
  V8 adds between the two GCs reads as 26 B/op with nothing retained; at
  100,000 it is 2.6. The controls keep one Set entry per op (lowest reading
  seen 17.01 B/op; they must read >= 12). `maxMajorsPerKOp` is not judged
  here: measureOps reads its summary before the GC observer runs. The GC
  lane's major leg holds that rule. (2026-12-25, 73fa709: the limit is gone from every
  measureOps() gate. "0 major" is judged where nothing is allocated: the GC lanes of T6, M9 and M15.)
- (2026-12-14) "One reading" is now one JUDGED reading. lite-gc-profiler 1.16.0
  gives no number when the heap ended the window below its start (verdict
  "inconclusive", reason "bracket_inverted"); 1.15.0 called it 0.00 B/op and
  passed it. The rule, `retention()` in harness.mjs, for L9, T6, T6's copy in T3
  and the retention controls in T9: read again only after such a window, at most
  2 more times, never after a pass or a fail; still no number = FAIL. `reset`
  runs before each reading, so `ops` and `moved` belong to the judged one.
  - Not a vote over readings (LEDGER D9): it never follows a verdict.
  - At most 2: a kept Set grows in steps. Its first three readings were 19.5 to
    52.6 B/op, its 4th -0.19 to 0.29, so a 4th could pass a real leak.
  - Numbers of 2026-12-13, one host (macOS arm64, Node v26.8.2), PRELIMINARY:
    the old gates on 1.16.0 were red in 5 of 10 full torture runs; with the rule
    (3 retries allowed then) 20 of 20 were green, 16 of them with a retry, 28
    retries. None of 67 retried readings needed a second retry. A shrink is not
    a first-reading effect: in a plain series the second reading shrank 58 times
    after a first that did not. Source: `.handoff/lanes-w3d/E/prof/BRIEF.md`
    sections 2 and 3, `logs/s3`, `logs/s7`.
  - 2026-12-14, same host, PRELIMINARY, the rule above: 20 of 20 full
    torture runs green, 6 with a retry, 7 retries, largest n 2; 20 of 20 runs of
    T6, T9 and M9 beside 24 busy processes green, 1 retry. The old gates the same
    day: 2 of 5 red (M9). Source: `.handoff/lanes-w3e/G/evidence/2/`, B1 to B3,
    C1, C2 and D.
  - (Until 2026-12-15, see the next point.) What it cannot see: a shrink that
    leaves the reading at 0 or more. The
    largest shrink seen on 1.16.0 was 2.95 B/op (2026-12-13,
    `.handoff/lanes-w3d/E/prof/logs/s3/series-t6.jsonl`), so a steady leak
    under about 11 B/op can read under the limit. T9 keeps 12 B/op on T6's
    window and must fail.
- (2026-12-15) Every `retention()` reading (L9, M9's box reading, T6, its copy
  in T3, T9's three controls) is taken in one child process, `torture.mjs
  retention`, with `--no-opt --no-maglev --no-sparkplug`; `retention()`
  refuses to read without them. Why: the shrink comes with the JIT. V8 drops
  its own compiled code inside the window (seen on Node 24 and 26; on Node 22
  mostly old space fell). With the JIT 74 of 2,054 clean readings had no
  number, without it 0 of 1,175 on each of Node 22 / 24 / 26.8.2 (Linux arm64
  VM, 3 cores; LEDGER D11). The read-again rule stays as it is. Clean readings
  are at most 0.01 B/op, so the 2.95 and 11 B/op above are history. The child
  reports 7 gates by name (9 at 1.6.0); each tier throws its own gate's reason, and a
  missing, short or late report, or a gate no tier asked for, is a FAIL. It
  cannot see what optimized code keeps.
- GC lane (F-07): GC events between two forced GCs, 4,000,000 ops, 7 branches
  (9 since B5a), main + worker 1; clean 0, the box and object controls >= 3 minor GCs each.
  (2026-12-15) In a child process of its own, `torture.mjs gc`, JIT on, `--max-semi-space-size=1`: the
  number of scavenges is the bytes allocated over the size of new space, and earlier tiers can grow that
  until a window of boxes fits in it (LEDGER D21). The box control must also read >= 41: 1 MB reads 61 or
  62, 2 MB reads 30. Under 1 MB per window, about 0.26 B/op, reads 0.
- Reports over a dedicated MessageChannel port: `{ isolate, window, ran, gcFn,
  ops, moved, bytesPerOp, verdict, err }`. (2026-12-13: the old shape was
  `{ isolate, ran, gcFn, ops, bytesPerOp, verdict, gc }`; `gc` is dropped.
  2026-12-14: `n`, the number of readings taken, is added.)
- FAIL on any of: no report within 30 s; report count !== isolates spawned;
  `ran` false (an exception counts as `ran` false); `gcFn` false;
  `bytesPerOp` null or not finite; `verdict !== "pass"`. (2026-12-13: also
  `ops` !== 100000, and `moved` below warmup + ops, 102000.)
- Gated PER ISOLATE. `aggregateWorkerReports` is REPORTED only: it dilutes
  (one isolate of 5 at 20 B/op averages 4 B/op and would pass).
- C9w runs in every isolate: an op that RETAINS one allocation per op (the
  T9 T6-control shape, `t9Read()` in `test/torture.mjs`; a transient allocation passes
  a `stabilize: true` gate) must not pass. L2 needs 5 reports and 5 C9w
  failures. (2026-12-13: "L2" there was a slip for L9; the kept window is the
  third of three, and all 5 isolates must fail it.)
- (2026-12-15, B6a) Slab legs. Each worker transport also carries a slab lane each way (id 3 main ->
  worker, id 4 worker -> main; capacity 64, words 4, slotWords 4; i32 to isolates 1-2, f64 to 3-4).
  Windows 4-6 are windows 1-3 on it, so the kept windows are 3 and 6: an op is one pushSlab() of len
  i % 5 (moving to the next lane on FULL; after its own reading an isolate keeps the lane moving with len
  cycling 0..4) or one drain() that delivers. Same method as the fixed windows; 30 judged reports (was
  15). Teeth (one run each, 2026-12-15, M4 Pro, Node v26.8.2, host PRELIMINARY): an engine mutant
  keeping one Set entry per pushSlab() fails window 4 isolate 0 and window 5 isolates 1-4; one per slab
  onRecord call, and five per slab drain of a len-2 record only (one per record on average), fail window
  4 isolates 1-4 and window 5 isolate 0; fixed windows 1-2 pass under all three. A Set entry on
  pushSlab()'s FULL return failed windows 4-5 in 3 of 3 runs on the first version of the windows (two of
  them host PRELIMINARY; the file before B6a is blind to it); it is seen only as far as FULL happens,
  which depends on scheduling, so it is not claimed as gated. Cannot see: the payload values (the tally
  counts records), slots other than 4, len outside 0..4.
- Zero-box: probe counters live in an Int32Array or in local `|0` variables.

Deterministic: the 30 s limit is a no-report timeout, which is a FAIL, not a
measurement; the verdict is the retention gate's, on a fixed op count.

## T-05 -- Controls

SPLICE = a mutant of the serialized shipped body (D1); if the splice changes
nothing the control FAILs with "source drifted" (as T9's seqlock control does, `t9()`). MODEL = a
test-side broken writer through `mb-layout` against the REAL consumer,
checked by the shared predicate. Each racy control has a scripted twin (-s,
MODEL) gated every run, and a real-thread twin (-r) that gates only after
G4 (T-06). Per decisions/0002 Amendment A2 and the maintainer's Q3, there is
no `push(fill)` API: the scripted twins are MODEL only.

| Id | Injection | What it breaks | Predicate that fails | Tier |
|---|---|---|---|---|
| C1-s | MODEL | two writers interleave load, load, write, write, store, store | `oracleOk` (P1 missing 1 record) | DETERMINISTIC |
| C1-r | real threads | 2 writer workers on one lane, tight loop | `oracleOk` dup / missing | DETERMINISTIC (T-06, 2026-12-13; was "after G4"); run by mb-firing.mjs, not by `npm run torture` |
| C2-s | MODEL | slot pre-filled with a sentinel; writer stores TAIL, the real `drain()` runs, then the writer writes the payload | sentinel delivered (stamp / sentinel mismatch) | DETERMINISTIC |
| C2-r | SPLICE | TAIL store moved before the write, 1 worker | stamp / sentinel mismatch | DETERMINISTIC (T-06, 2026-12-13; was "after G4"); run by mb-firing.mjs, not by `npm run torture` |
| C3 | SPLICE | `(a-b)\|0` replaced by `<`, run on L3's schedule, single thread (B3-L, 2026-12-13: the push compares are `>>> 0` on A_CACHE and A_WRAP; the `<` mutant is cut from A_WRAP, the HEAD re-read; A_CACHE has C3c) | `oracleOk` (wrap) | DETERMINISTIC |
| C3c | SPLICE (B3-L, 2026-12-13) | A_CACHE made `if (((t - i32[34]) \| 0) === cap) {`: the HEAD re-read happens only when the copy is exactly CAP behind, so a copy that lags by more (word 34 = 0 beside a TAIL near 2^31) never reloads and an unread record is overwritten | `oracleOk` | DETERMINISTIC |
| C4 | SPLICE | the FULL return removed | `fullAcctOk` | DETERMINISTIC |
| C5-s | MODEL (M5) | racy MPMC claim interleaving | `oracleOk` (exactly-once results) | DETERMINISTIC. (2026-12-25, Amendment M5: stands as `claimLoadStore`, a scripted order on an edited `Worker.js`, tier M11) |
| C5-r | SPLICE (M5) | the worker's claim in `mpmc()` by load + store instead of a CAS; main pushes to 4 workers, capacity 4, one job each at a time | a job was executed twice, by counts per job in shared memory, never by settle() | REPORTED (T-06, 2026-12-25: 7 of 4,600 runs jammed before a job ran twice; was "after G4"). C5-s gates. Run by mb-firing.mjs, not by `npm run torture` |
| C6-s | MODEL | writer loads the bitmap word, the real drain frees a slot, the writer stores word\|bit; popcount ends at 1 | `slabRestOk` | DETERMINISTIC. Void for SPSC lanes (B5a, 2026-12-15); kept for M5. (2026-12-25, Amendment M5: void, there is no bitmap) |
| C6-r | SPLICE | plain read-modify-write on the bitmap in L6 | `slabRestOk` / stamp / unreachable SLAB_EXHAUSTED | after G4. Void for SPSC lanes (B5a, 2026-12-15); kept for M5. Their place on the slab lane: two splices, headFirst (HEAD stored before the callback) and sealFrees (the seal moves HEAD up to TAIL). headFirst: tier MO row sSteady1, control sHeadFirst; sealFrees: test/mailbox-slab.test.js "A2 row 2". L6's stamp check on them: tier M6 (B6a, 2026-12-15), the consumer on main spliced, N 2,048: headFirst fails on the stamp with the held record bad and hold code 0 ("stamp: record 2048 carries id 2080" in 6 of 6 runs; the phase-A race never fired); sealFrees fails with exactly "stamp: record 2080 carries id 2112", seal codes 0,0,0,0. (2026-12-25, Amendment M5: C6-r is void, there is no bitmap) |
| C7 | MODEL (M5) | settling without dedupe + one injected duplicate settles twice; the positive half expects `dupes === 1` | `settledOnceOk` | DETERMINISTIC. (2026-12-25, Amendment M5: stands as `noDedupe` in tier M12, rows "live window" and "two deaths") |
| C8 | MODEL | spoofed `lw:mb:sab` (plain ArrayBuffer, matching layout) leaves the consumer on the fallback; T9 shape, the W-10 control in `t9()` | mode === "transfer" | DETERMINISTIC |
| C9 | MODEL (T9 shape) | a drain on main that RETAINS one allocation per op (T9 T6-control shape, `t9Read()`; an op is one drain that delivers; ruled 2026-12-13, was "per message") must fail L9, plus C9w per isolate | the L9 gate (T-04) | DETERMINISTIC |
| C10-s | MODEL | writer reads ARMED before the real consumer arms, stores TAIL and skips notify; the stranded probe returns 1. Positive half: re-load after the TAIL store; probe returns 0 (built in tier M10, 2026-12-15: stale 1, reload 0, and `early`, ARMED read before the store but after the arm, 0; without a probe 0 / 1 / 1 of 1 delivered after 64 turns, and a notify by the test then delivers the stale one) | `wakeOk` | DETERMINISTIC |
| C10-r | SPLICE | producer loads ARMED above the copy (above A_PUBLISH) and reuses it for the notify after the TAIL store (B6b, 2026-12-15; B3-L, 2026-12-13, had moved it off the FULL read); the consumer is woken by watch() only; bursts of 1000, gated by an ack counter in the ctl SAB (at CAP 1 FULL already gates every record); lane shape CAP 1, W 1024 | rescued wake: delivered < M at the 2 s deadline, one notify finds 1 waiter, then delivered === M | DETERMINISTIC (T-06, 2026-12-15; was "after G4"); run by mb-firing.mjs, not by `npm run torture` |
| C11 | MODEL | the trace M-08 used to allow (CAP accepted, then FULL forever, no nak) | `handshakeOk` | DETERMINISTIC |


(2026-12-29, F39: C3 and C3c run at both edges. C3's mutant is cut from A_WRAP, whose text changed
(below). L3's rounds on the unchanged build are the twin at each edge.)
- C1-s (2026-12-13, a24d22d, tier M2): 3 rounds on one lane (serial, raced,
  serial). Raced: P1 accepted 3, delivered 2, missing [1]; the twin runs the
  same six steps serially.
- C2-s (2026-12-13, a24d22d, tier M2): 4 records, record 2 raced: delivered 4,
  one of them the sentinel; its twin writes before the store.
- C8 (B4, 2026-12-13): cases 32 and 33 swap the offer for a plain
  ArrayBuffer with the same header: refused with why 6, mode "transfer".
  Control 34: the same swap with a real SharedArrayBuffer copy attaches, so
  `c8Why` fails on it.
- C11 (B4, 2026-12-13): control 35 is a test-side producer that writes to the
  SAB at once and ignores replies (8 OK, 16 FULL, 0 delivered). Sub-controls
  36 to 40 each break one leg: the nak is lost, all acks are lost, a forged
  credit, a lost record, two records swapped.
- A broken window is fatal at the end of the burst that shows it, not only
  counted (B4, 2026-12-13).

C1..C11 plus C3c give 17 rows (16 before B3-L, 2026-12-13); C1, C2, C5, C6
and C10 each have -s and -r twins. C3, C3c, C4, C7, C8, C9, C11 have no
real-thread twin.

C5-r and C6-r are L6's contention witnesses (`RESEARCH.md` 4.4): a scripted
twin cannot replace them. (B5a, 2026-12-15: C6-r is void for an SPSC slab lane; 2026-12-25,
Amendment M5: void for good, M5 has no bitmap. So C5-r is the one left.) Precedent, not a firing rate: `RESEARCH.md` 7.2's
racy control (3 producers x 500 k) delivered 228, with 38 violations and
1,499,772 missing (Apple M4 Pro, Node v26.8.2, load ~2.6-2.9, one run,
PRELIMINARY).

## T-06 -- G4 firing-rate protocol

The measurement is a mutant build, which is code: M3 measures C1, C2, C6 and
C10; M5 measures C5. This overrides decisions/0002 M-12's "M2 records"
(Amendment A1).

- N = 100 runs, each a fresh `node --expose-gc` process. Fixed work 3e5 ops
  with a 20 s cap; hitting the cap makes the run INVALID. The mutant AND the
  correct build both run.
- Fired = the targeted predicate FAILs: oracle dup / missing (C1, C5);
  stamp or sentinel mismatch (C2); mismatch, popcount != 0, or an
  unreachable SLAB_EXHAUSTED (C6); a rescued wake (C10): delivered < M at the
  2 s deadline and === M after a rescue notify.
- DETERMINISTIC needs all three: 100/100 fired on the mutant, 0/100 false
  fires on the correct build, 0 invalid runs. It then gates with the same
  parameters. A retired run of C1-r (2026-12-14, "C1-r stop rule" below) is not
  a fire: one of them and the set is REPORTED. The same holds for C5-r (2026-12-25, below).
- If C1-r, C2-r or C10-r miss that, they become REPORTED and their -s twin
  gates.
- If C5-r or C6-r miss it, tune L6 for up to 3 rounds; if still short, they
  become STATISTICAL: K = 5 rounds, fired 5/5 passes, 1-4 fired exits 2
  (HOST, inconclusive), 0 fired fails.
  (2026-12-25: not used. C5-r missed it by a retired run and is REPORTED, as C1-r would be; C5-s
  gates in every case. C6-r is void.)
- Expected (written before the measurements below): C1-r and C5-r fire 100/100; C2-r and C10-r do not
  (nanosecond windows); C6-r is uncertain (one allocator against one freer).
  (2026-12-15: for C10-r this was a guess about the plain shape, CAP 16 / W 3 with
  the ARMED load right before the TAIL store, and a trial of 10 agrees, 0/10.
  C10-r's own shape, below, opens the window on purpose: 100/100.)
- Measured 2026-12-13, C1-r and C2-r only: N = 100, 3e5 ops, one set each on
  the reference host (Apple M4 Pro, Node v26.8.2, QUIET at the start, load1
  2.34 and 2.40), `Worker.js` 81ce2778, runner 7819ed79. Both fired 100/100 on
  the mutant and 0/100 on the correct build, 0 INVALID: DETERMINISTIC. The
  guess above was wrong for C2-r. C5-r was measured on 2026-12-25, below; C6-r is void.
  (History: push() changed after that build, B3-L. Cite the next measurement.)
- Measured again 2026-12-15, after the "retired" outcome (2026-12-14) and on the
  engine of cbc2f4b: C1-r and C2-r, N = 100, 3e5 ops, one set each on a private copy
  of bd2134c (Apple M4 Pro, Node v26.8.2, host QUIET at the start, load1 1.21 and
  1.67, one other node process listed at 16.7% and 10.0% CPU), `Worker.js` 4ff6aa47,
  runner 7560865e. Both fired 100/100, retired 0, correct build 0/100, 0 INVALID:
  DETERMINISTIC, as before. Hosted on ac52340 (512435bb), nightly 49449006844, 2026-12-15, N = 100
  per cell, REPORTED: C1-r fired 99, retired 1 on Linux and fired 88, retired 12 on
  macOS; C2-r fired 100 on both; correct build 0/100 in all four, 0 INVALID.
  A retired run on the reference host would make C1-r's set REPORTED; on 2026-12-13
  it had 3 in 300 (C1-r stop rule, below), so one set with none does not say never.
- Measured 2026-12-15, C10-r: N = 100, 3e5 ops, one set, on a private copy of
  033870d (Apple M4 Pro, Node v26.8.2, host QUIET at the start, load1 2.12, one
  other node process listed at 14.7% CPU), `Worker.js` 512435bb, runner 7560865e.
  Mutant fired 100/100, each within the first 5 records; correct build 0/100,
  300,000 ops each, 1050 to 1602 ms; 0 INVALID: DETERMINISTIC. It gates with the
  same parameters (CAP 1, W 1024).
- Measured 2026-12-25, C5-r: N = 100, 3e5 jobs, on a private copy of bf69be2 (Apple M4
  Pro, Node v26.8.2, host PRELIMINARY), `Worker.js` c280b291. Four sets that day, in order:
  1. mutant 99/100, 1 INVALID (killed after 30 s), correct 0/100. The tool's own fault: it called
     main's dispose() on a ring that the racy claim had broken, and seal() looped there for ever.
     Since then dispose() is called, and judged, only on an empty ring at the end of a full run.
  2. and 3. mutant 100/100, correct 0/100, 0 INVALID.
  4. on the final text (mb-firing.mjs 8de422ec, mq-firing.mjs 1c10db30, load1 4.86 at the start,
     4.71 at the end): mutant fired 99/100, retired 1, correct 0/100, 0 INVALID: REPORTED.
  In set 4 a mutant run that fired had 4 to 38 jobs pushed at its end (median 8), so the rate is
  that of cold code. The correct build ran all 300,000 jobs in 187 to 213 ms, each worker at
  least 70,680.
- C5-r, "retired" (maintainer, 2026-12-25: count such a jam as stuck). The racy claim can jam the
  ring before a job runs twice: the claim position goes back to a cell that is in use again, or a
  late store wipes a published cell. The run's signal is "stuck: ...". It counts as C1-r's early end
  does: not a fire, not an error, and it blocks DETERMINISTIC. Only on the mutant, only when it
  stands still, and only with proof in memory, read after the threads have ended: DEQ is not ENQ,
  and the seq of the cell at DEQ is not DEQ + 1. A CAS claim cannot leave that; mq-firing.mjs says
  why. A host that stopped the workers, a lost wake and a job that was claimed and never run were
  tried on the mutant's slot, 4 runs of each: INVALID.
  - How often, 4 workers x capacity 4: 7 of 4,600 runs (0 of 400, 0 of 100, 0 of 100, 4 of 1,900, 1 of
    100, 2 of 2,000; set 1 is not counted, its killed run gave no report). The four of 1,900 ran before the state existed.
  - Lane shape 4 x 4, as planned. 400 runs each gave 0 jams at 4 x 4, 2 at 8 workers x 4, 1 at 4 x 2
    and 4 at 8 x 2: too few to rank them.
  - INVALID on the mutant though the claim is the cause: a jam after an execution of a job that main
    had not pushed (a refused push() leaves its payload in the slot, and a late claimer read it): 1
    of 2,500 runs at 8 x 2, 0 of 2,100 at 4 x 4. (2026-12-27: not rare on a busy or small host; it has its
    own class now, "late", below.) INVALID otherwise: the 20 s cap, or no push and no
    result for 40 looks and 2 s with no double run and without that proof.
  - Linux (arm64 VM, 4 cores, Node v26.8.2), N = 3, before the state existed: 3/3 and 0/3.
    Correctness only.
- C5-r, "late" (2026-12-27). The first hosted run (51933712361 on f3f5812, 2026-12-26) gave on x64 fired
  89, retired 9, INVALID 2 and on arm64 fired 84, retired 12, INVALID 4; correct build 0 of 100 on
  both. The 6 INVALID rows made the job red and had one cause, which is the racy claim. Two workers claim
  one ticket, and the second one goes on only after main has settled the job and used its slot and its cell
  again. It gives the cell back with the seq of its old position: main is told "full" and the workers
  "empty", for ever. Then it runs the ticket once more, with what lies in the slot by then: the payload
  of the job that push() has just refused (five rows, "1 executions beyond it"), or half of two (one row,
  "wrong payloads 2").
  - Counted as "stuck" is: retired, only on the mutant, only with proof. Every execution that is not of
    its ticket's job must be the second one of that ticket, by the workers' results; and the ring is empty,
    every job ran and is settled, and the seq of the cell at ENQ is ENQ - 4, - 8, ..., or the job after the
    last one ran twice. mq-firing.mjs says why a CAS claim cannot leave that. The same report of the
    correct build is INVALID, and so is a mutant run without the proof.
  - Why it was missed: one process at a time on 12 cores hardly shows it. With 6 to 12 processes at once
    (M4 Pro, 2026-12-27) 55 of 1,840 mutant runs were INVALID under the old rules, in both shapes (two more
    gave no report, a fault of the probe). Judged again: 52 late, 2 fired, 1 stuck; as reports of the
    correct build all 55 stay INVALID.
  - Measured 2026-12-27, N = 100, 3e5 jobs, on a private copy of 07320cb (Apple M4 Pro, Node v26.8.2,
    host PRELIMINARY, load1 8.16), `Worker.js` 0a95f4fe, mb-firing.mjs b1a7cd0c, mq-firing.mjs 23658379:
    mutant fired 98/100, retired 2 (stuck 2, late 0), correct 0/100, 0 INVALID: REPORTED. Then six such
    sets at once with other seeds (load1 6 to 17), 600 mutant runs: fired 510, stuck 75, late 15,
    correct 0/600, 0 INVALID.
  - Hosted, 2026-12-27, N = 100, Node 26.8.2, x64 / arm64: nightly 52053839253 (5cb9dc5, `Worker.js` 0a95f4fe) fired
    81 / 82, retired 19 / 18; 52082413713 and 52095165780 (5c78904, 5136851b) fired 84 / 88 and 86 / 86, retired
    16 / 12 and 14 / 14; of the 93 retired 6 were "late". Correct 0/100 and 0 INVALID in all six jobs.
- Runner, built (2026-12-13, a24d22d): `test/torture/mb-firing.mjs`, C1-r and
  C2-r; C10-r since 2026-12-15 (B6b); C5-r since 2026-12-25 (mq-firing.mjs). C6-r is refused with exit 64.
  - Lane shape: CAP 16, W 3, i32 (L2's CAP and W), not tuned. C1-r: 2 writers,
    ops / 2 each, both on lane 0; the correct twin runs the same 2 writers on
    two lanes of the same build, and main drains both lanes in both variants.
    C2-r: 1 writer; every slot holds a sentinel before the start.
  - C1-r stop rule: a writer may stop early only with code 4 (RETIRED) and a
    failed oracle. Code 4 with nothing lost is possible by reading (a stale
    TAIL passed to the HEAD re-read); that run is INVALID, not fired, and
    blocks DETERMINISTIC. Not seen so far.
    (2026-12-14) Seen, and not a fault: push() saw a TAIL it cannot trust and
    retired the lane before a record was lost. On 2026-12-13 in 3 of 300 mutant
    runs on the maintainer's machine (0 idle, 2 beside 12 busy processes,
    1 beside 30), each time with both writers stopped by code 4. The hosted
    nightly had INVALID C1-r runs on macOS the same day (9, then 6 of 100); the
    hosted rows were not read. Such a run of the mutant now has an outcome of its
    own, "retired": at least one writer ended with code 4, every writer either
    with code 4 and fewer than ops / 2 accepted or with code 0 and exactly
    ops / 2, nothing missing, doubled or torn, delivered === accepted. It is not
    a fire and still blocks DETERMINISTIC. The same report on the correct build
    stays INVALID: there it would be a fault.
  - C10-r (2026-12-15, B6b): 1 writer, 1 watched consumer on main, CAP 1, W 1024, i32
    (ruled by the maintainer, 2026-12-15).
    At CAP >= 2 a later push of the same burst sees ARMED and heals a lost wake, so only the
    last record of a burst can strand. At CAP 1 the next push is FULL and returns before its
    notify, so every record can. The wide record puts a copy between the mutant's ARMED load
    and its TAIL store, long enough for the consumer to arm in it.
    - After watch() main runs timers only; it never drains, which would heal the fault.
      Deadline: 40 timer ticks of 50 ms in a row and at least 2 s with no delivery while a
      record waits. The writer is then stopped, and judged only once it is done, so every
      push() has returned, its notify included.
    - Fired: fewer delivered than published (M), one notify finds a waiter asleep, then all M
      arrive. A run ends at its first fire, so its op count is M, not --ops. A lane that was
      only late, or had no waiter asleep, is INVALID.
    - Trial, N = 10, 3e5 ops (Apple M4 Pro, Node v26.8.2, QUIET at the start, load1 2.05,
      `Worker.js` 512435bb, runner 38a2b7e3): mutant fired 10/10, each time within the first
      4 records; correct 0/10; 0 INVALID. Correct rows 1052 to 1102 ms, in steps of one tick.
    - Trial of the plain shape, N = 10, same host and engine, load1 1.83, from a scratch copy
      (CAP 16, W 3, the ARMED load between the copy and the TAIL store): mutant fired 0/10,
      correct 0/10, 0 INVALID. With that shape the control is decorative on this host.
    - How often the consumer slept, 3 probe runs per shape, correct build: 300,000 or 300,001
      times per 300,000 records at CAP 1 / W 1024, and 18,907 to 18,913 times at CAP 16 / W 3.
    - Other shapes, 5 runs each, the load above the copy, PRELIMINARY (load1 35.77 at the
      start): CAP 16 / W 1024 fired 0/5, CAP 1 / W 3 4/5, CAP 1 / W 64 5/5; correct 0/5 each.
      At W 3 the fires came at records 31 to 8678, at W 64 at records 2 to 4.
    - Not only a cold start: with the fault switched on after 100,000 good records it fired
      4/4, 45 to 303 records later (same log, PRELIMINARY).
    - Sensitive to load: every record needs a wake of main's event loop. Correct build, 3e5 ops,
      12 cores, self-check taken out, PRELIMINARY: beside 4 busy processes 1.3 to 1.6 s, beside 12 13.7 to 16.2 s
      (clean 3/3 each), beside 36 6/6 INVALID, "cap: not done in 20000 ms". C2-r beside 36:
      at most 0.10 s (5 correct rows). In these runs load gave INVALID rows, never a fire.
    - The correct build fires when the consumer's own order is broken: ARMED stored after the
      wait 5/5, no second look at TAIL 3/3. Its STATE check stays unseen: docOrder 0/5
      (test/mailbox.test.js, B5b A2 has it).
    - What it cannot see: how often the race was entered; the rate of other shapes; a late wake
      that still arrives; pushSlab()'s own notify line; a consumer in a worker; the consumer's
      STATE check; a producer that dies before its notify (B5b A11).
  - Exit codes: 0 measured with 0 INVALID, whatever fired; 1 self-check, source
    drift or runner error; 2 at least one INVALID; 64 usage or a refused id.
    (2026-12-14) A retired run is not INVALID: exit 0. The last stderr line and
    the JSON summary carry the count; each INVALID run prints its reason on stderr.
    Any N other than 100, or ops other than 3e5, prints "TRIAL, no
    classification". "0 fired" speaks only of the window on that host.
- Provenance per run set: date, host, cores, cache line, OS, Node / V8,
  loadavg at start and end, other busy node processes, lock status,
  `Worker.js` and mutant sha256, seeds, N, and per run
  `{ fired, signal, ops, ms }`.
- Invocation: `node ~/.claude/hooks/quiet-lock.mjs status` first, then
  `node ~/.claude/hooks/quiet-lock.mjs run "lite-worker M3 firing C1-r" -- node --expose-gc test/torture/mb-firing.mjs --control C1-r --runs 100`.
  Exit 75 = BUSY HOST: record PENDING in NEXT.md; never retry in a loop.
- Reference host (maintainer Q4): the package has no CI. The reference host
  is the maintainer's machine only (Apple M4 Pro per `RESEARCH.md` 7.2); the
  actual host is recorded in each run set's provenance.
  2026-12-13: the package has hosted workflows, .github/workflows/ci.yml and
  nightly.yml, manual runs only at first; since 2026-12 ci.yml also runs on
  push to main and on pull requests, and nightly.yml each night. The
  maintainer's machine stays the only host that classifies a control: a
  firing rate from a shared hosted runner is REPORTED for that runner.

## T-07 -- Rejected SAB and the pre-verdict rule

Decided by the maintainer 2026-10-18 (Q2a, Q2b); amends decisions/0002 M-04
and M-08 (Amendment A4).

- A mismatched `lw:mb:sab` gets an `lw:mb:nak` reply. In "shared" mode every
  push after the nak returns REJECTED, distinct from FULL and RETIRED. In
  "auto" mode delivery stays lossless on the fallback (mode "transfer", never
  REJECTED). `lw:mb:nak` and `lw:mb:ack` join the reserved `lw:mb:*`
  namespace (B3b-2, 2026-12-13: so does `lw:mb:bye {id, gen}`; the reserved
  list is sab, hello, rec, ack, nak, bye). (PR-1, 2026-12-13: the nak and the ack carry the generation they
  answer, and a producer takes only its own. A nak why 7, "the consumer has
  failed closed", retires the producer at once: `push` returns RETIRED in
  every mode.) REJECTED lasts until the producer's `dispose()` or `terminate()`
  on the handle (B3b-1, 2026-12-13): either retires the lane, and `push` then
  returns RETIRED (4), also from gate 5 (test "B3b A1").
- Pre-verdict pushes: the producer STARTS ON THE FALLBACK (transfer path) and
  switches to the SAB only after the consumer's ack. Nothing is re-sent;
  lossless by construction. Rejected: an optimistic SAB write with a re-send
  on nak.
- L8 carries one case per field: byteLength, CAP, W, TYPE, GEN.
  `handshakeOk` = a nak reached the producer and a push followed it; after it
  a "shared" lane answers only REJECTED; an "auto" lane never does, and is
  FULL only while CAP records are un-acked; and accepted === delivered. (B4,
  2026-12-13, ruled by the maintainer. The old wording "no FULL after the
  nak" was false: a lossless "auto" lane must return FULL whenever its credit
  window is full, also after a nak. The tier checks the new rule in
  `handshakeWhy`.)
- C11 is the control: the trace the old M-08 allowed (CAP accepted, then FULL
  forever, no nak) must fail `handshakeOk`.

Decided (see Q6 in "M3 decisions" and the B3a note): REJECTED is push
code 5; `lw:mb:nak {id, gen, why}` and `lw:mb:ack {id, gen, delivered,
attached}` (B3a-3; was credit) are the payloads. (PR-1, 2026-12-13: a fallback
record is `lw:mb:rec {id, gen, v}`; B5a, 2026-12-15: `{id, gen, w, s, r}` on a slab lane.) (Was: open, M3's pick as M-04 says for the
other four outcomes.)

## T-08 -- M3 B0 parity

The M3 coder does this before any `Worker.js` edit. Freeze
`git show HEAD:Worker.js` to a known folder. `parity-trace.mjs` records
`frameChannel` in both modes (read values, `dropped`, `free`, `byteLength`,
`mode`), the post / call `{ t, i, d }` envelopes and call resolutions, and the
export keys and typeof except VERSION. MP compares deep-equal against
`golden/parity-1.4.0.json`. Must-fail control: SPLICE the frozen copy's
`dropped` count. `_source` bytes are NOT compared: serializing the mailbox
body into WORKER_RUNTIME changes `_source` for every worker, so parity is
behavioral only.
Status: B0 froze the copy to `test/torture/frozen/Worker-1.4.0.js`
(committed), not a scratch folder; see "M3 decisions".

## Maintainer decisions (2026-10-18)

- **Q1.** Doc home is this file, Status: proposed.
- **Q2a.** YES: REJECTED is a 5th push outcome (T-07).
- **Q2b.** Pre-verdict pushes use the fallback until the ack (T-07).
- **Q3.** NO `push(fill)` API commitment. C1 / C2 / C10 scripted twins are
  MODEL only; the planner's conditional SPLICE twins are dropped.
- **Q4.** No CI; the reference host is the maintainer's machine only (T-06).
  2026-12-13: the package has hosted workflows, .github/workflows/ci.yml and
  nightly.yml, manual runs only at first; since 2026-12 ci.yml also runs on
  push to main and on pull requests, and nightly.yml each night. The
  maintainer's machine stays the only host that classifies a control: a
  firing rate from a shared hosted runner is REPORTED for that runner.
- **E2.** PASSED 2026-10-18: the maintainer read the license at the source
  (1024cores.net): Simplified (2-clause) BSD, (c) 2010-2011 Dmitry Vyukov,
  matching the mirror text in `RESEARCH.md`. Remaining M3 gate: the
  maintainer's explicit approval only.

## M3 decisions (2026-10-18, M3 planner pass)

Source: the M3 plan (planner pass, with orchestrator addenda AD1, AD2). They
decide T-00 D1-D4 and Open items Q5-Q8. Status of this record stays
proposed; none is code yet.

- **D1.** The factory is `makeMailbox(transport, layout, opts)`, module
  scope and self-contained. `buildSource` appends
  `var __makeMailbox = (...)` and `__ctx.mailbox = ...` after the canvas
  line (`__ctx.onCanvas`, in `buildSource()`). SPLICE anchors are literal statements that
  each occur exactly once in `_source`: A_PUBLISH (the TAIL store), A_FULL,
  A_WRAP (`((t - h) | 0)`), A_ARMED (re-load + notify), A_CLAIM (the slab
  CAS; never built, see below). B1 records the exact text of each. (B3-L, 2026-12-13: A_FULL, A_WRAP
  and A_ARMED changed text and A_CACHE was added; see the B1 note.)
  B5a, 2026-12-15: A_CLAIM was never built: a slab lane claims nothing. Its anchors are the lines of
  `pushSlab()` (the copy and the publish: S_COPY, S_PUBLISH in mb-orders.mjs; the mutants of
  test/mailbox-slab.test.js) and the length check of `slabDrain()`.
- **D2 / Q8 (Int32 words).** Consumer line: HEAD 0, ARMED 1 (superseded
  2026-12-13, B3-L: ARMED is word 72 of the cold line). Producer line:
  TAIL 32, FBN 33 (B3-L adds 34, the producer's copy of HEAD). Cold line
  from 64: GEN 64, STATE 65, CAP 66, W 67,
  TYPE 68, SLOTS 69, SLOT_BYTES 70. Payload starts at byte 384. Lane stride
  = 384 + roundUp128(CAP * W * elt) + a 128 B trailing GAP. The stride
  grows by the slab region of D3 when SLOTS > 0; B1 fixes the exact formula (B5a, 2026-12-15: see D2's
  stride, fixed, below).
- **D3.** (Superseded for SPSC lanes 2026-12-15, B5a, Q-S1: no HINT words, no BITMAP words, no
  `SLOT_BYTES % 8` rule.) The slab sits inside its lane's stride, after the ring's payload end and its
  128 B gap; slot s is at slab + s x slotWords x elt. Slots start on a multiple of 128 and one lane has
  one type, so f64 slots are 8-aligned. Then a 128 B gap. Old text: payload end + 128 GAP, then [HINT
  words][BITMAP words], then roundUp128 + 128 GAP, then the slots (`SLOT_BYTES % 8 === 0`), then 128 GAP.
- **D4.** `typeof Atomics.waitAsync` is checked at construction. Each arm
  reads `Atomics.waitAsync` as a live property, never a cached reference.
  (Built so, B5b, 2026-12-15; `watch()` reads it once more at the call. See T-00 D4.)
- **Q5.** The L10 arm count stays single-thread (exactly R arms). Two
  variants are added: a worker producer and a worker consumer (waitAsync).
  Both gate `oracleOk` and `wakeOk`; their arm counts are REPORTED. L4 has
  no worker variant. (2026-12-15, B5b: "exactly R arms" became R + 1
  waitAsync calls, the first being `watch()` itself. Built the same day as tier
  M10, 033870d: exactly R + 1 calls. Thread variants: calls REPORTED, 17,749 to
  27,720 per run of 2,020 bursts (M4 Pro, Node v26.8.2, some runs under load).
  See T-02 L10.)
- **Q6.** `push` returns a Smi: OK 0, FULL 1, SLAB_EXHAUSTED 2,
  SLOT_TOO_SMALL 3, RETIRED 4, REJECTED 5. The codes are statics on
  `mailbox`, not new exports. Zero-box: `push(src, off)` takes a typed
  array and a Smi offset. `lw:mb:nak {id, gen, why}`: why 1 byteLength,
  2 CAP, 3 W, 4 TYPE, 5 GEN, 6 not a SAB (PR-1, 2026-12-13: 5 is also an offer
  with no valid generation, and 7 is new: the consumer has failed closed).
  One `lw:mb:ack {id, gen, delivered,
  attached}` (B3a-3; was credit) carries both the M-08 credit and the A4
  verdict. FIFO across
  the fallback -> SAB switch: the producer stores its fallback count in FBN
  before its first SAB TAIL store; the consumer reads the SAB only after it
  has delivered FBN fallback records.
- **Q7.** Reuse the harness xorshift32 (`xorshift32()` in `test/torture/harness.mjs`).
  SEED = TORTURE_SEED, default 0x1a2b3c4d. Independent op and key streams
  per lane; salts are the lane number in hex (AD1): L1 SEED ^ 0x6d620101
  (op) / 0x6d620102 (key); L4 0x6d620401 / 0x6d620402; L6 0x6d620601 /
  0x6d620602. Coverage floor: every op kind >= 1000 per run and every
  outcome a lane can return >= 1, else FAIL.
- **B0 note.** B0 changes nothing in `Worker.js`. The frozen copy is
  `test/torture/frozen/Worker-1.4.0.js` (committed; sha256 equals
  `git show HEAD:Worker.js`; AD2 pins the b595f9e build, sha256
  b1ddbdf8412da33ed04af6b7ed7970a9a3c2bf127c14e60d0c67cf9e4938f726). The
  golden is `test/torture/golden/parity-1.4.0.json` with schema
  `{schema: 1, frozenSha256, trace}`. New export keys and handle-prototype
  names pass MP only if listed in ALLOWED_NEW (`[]` at B0; B1 adds
  `mailbox`). The must-fail control replaces `dropped++;` (it occurs
  exactly once, in `makeFrameChannel`) with an empty statement `;` in the frozen
  text (deleting it would make `transport.send(display);` the body of the
  `if`); an anchor count other than 1
  fails "source drifted", a mutant equal to the golden fails "decorative".
  B0x (test-only) then added: the MP trace also records ctx keys +
  typeof, post with a transfer list, and terminate / destroy with a call
  pending; ALLOWED_NEW is frozen and covers export keys, handle methods AND
  ctx keys, so one "mailbox" ALLOWED_NEW entry covers the export, the
  handle method and the ctx key; test/parity.test.js runs MP under
  `npm test` with the `dropped++` control plus 4 spliced must-fail
  controls.
- **B1 note (2026-10-19).** B1 adds `makeMailbox`, the i32 / f64 shared
  path only (no fallback, ack / nak, slab or waitAsync), the `mailbox`
  export, `handle.mailbox` and `ctx.mailbox`; ALLOWED_NEW is
  `Object.freeze(["mailbox"])`. Maintainer API picks: layout
  `{ capacity, words, type }`; the consumer's `options.onRecord(view,
  off)` with `drain()` returning the count; `options.id` (default 0,
  at most 2^29 - 1; superseded in round 2), one live lane per (id, role)
  per transport. The
  SPLICE anchors, each exactly once in `Worker.js` and in a built
  `_source`:
  - A_PUBLISH `Atomics.store(i32, 32, (t + 1) | 0);`
  - A_FULL `if (((t - h) | 0) === cap) return 1;`
  - A_WRAP `((t - h) | 0)` (it occurs only inside A_FULL)
  - A_ARMED `if (Atomics.load(i32, 1) !== 0) Atomics.notify(i32, 32, 1);`
  - Superseded 2026-12-13 (B3-L), each exactly once in `Worker.js` and in a
    built `_source`:
    - A_FULL `if (d >= cap) return full(d === cap);`
    - A_WRAP `(t - h) >>> 0`
    - A_CACHE `if (((t - i32[34]) >>> 0) >= cap) {` (new)
    - A_ARMED `if (Atomics.load(i32, 72) !== 0) Atomics.notify(i32, 32, 1);`
    - A_PUBLISH is unchanged. A_WRAP no longer occurs only inside A_FULL: it
      is the distance on the re-read line, and the A_CACHE text is a
      different string.
    - (2026-12-29, F39) A_PUBLISH `Atomics.store(i32, 32, (t + 1) & pmask);`
    - A_FULL `if (d >= cap) return full(d);`
    - A_WRAP `((t - h) & pmask | (t | h) & ~pmask) >>> 0` (once in the file: the other distances
      use other names)
    - A_CACHE and A_ARMED are unchanged.
  - A_CLAIM (the slab CAS) is recorded by B5, which builds the slab. (B5a, 2026-12-15: never built; see D1.)
- **Round 2 (2026-10-20).** Maintainer picks: `options.id` is an integer
  in [0, 2^30 - 1], with one registry per role keyed by id (a Set then;
  since B3b-1, 2026-12-13, a Map id -> the lane's retire function) (this
  replaces the coder's 2^29 - 1 bound and the id * 2 + side key); drain
  fails closed when (TAIL - HEAD) falls outside [0, CAP]: it delivers
  nothing, sets STATE to 1, detaches and returns 0. Construction is now
  rollback-safe (R1: a throw from the SAB allocation, on() or post()
  leaves no registry entry and no listener it can remove; an on() that
  installs a listener and then throws is beyond reach, so the consumer's
  handler is inert once the constructor has thrown) and reads own keys
  only (R2: an inherited option or layout key throws). Open: the WorkerHandle
  hidden-class nit (the late `__lwMb` field) is deferred.
  **Round 3 (2026-10-20).** on() must return an off() function (else the
  constructor throws and rolls back); a transport that replays
  lw:mb:sab inside on() attaches cleanly.
  **E6 (2026-10-20).** Every off() call site clears its field before the
  call, so off() runs at most once per lane; every teardown off() site
  (both constructor catches, both dispose()) also runs after the rest of
  the teardown (gate / disposed, the producer's STATE store, registry
  delete, view and SAB nulling), so a throwing off() can no longer leave
  the id taken. In a constructor
  catch the original error is rethrown and off()'s throw is dropped (the
  lane is already inert); from dispose() off()'s throw reaches the caller
  and a second dispose() is a no-op. The hidden-class nit is closed for
  WorkerHandle (the constructor declares the `__lwMb` slot); the worker's
  `__ctx` keeps the late defineProperty, since declaring it there changes
  the MP trace (ctxKeys). (PR-1, 2026-12-13: a nak why 7 can arrive inside the
  producer's constructor, from a transport that replays or answers at once.
  `retire()` then runs before the nak listener's `off()` has been returned, so
  it cannot call it. The constructor calls it after its own teardown, with
  the throw dropped, and registers the id only if the lane is still live.
  Tests "PR-1 A18" and "PR-1b A28".)

  D2's stride, fixed: roundUp128(x) = (x + 127) & ~127, elt 4 (i32) or
  8 (f64). With SLOTS = 0, stride = 384 + roundUp128(CAP * W * elt) + 128.
  With `slotWords` (B5a, 2026-12-15, replacing the formula "fixed now, built in B5" with the HINT and
  BITMAP words): P = 384 + roundUp128(CAP * W * elt) + 128 is the fixed-lane stride, with W = words + 1;
  the slots start at P; slot s is at P + s * slotWords * elt; stride = P + roundUp128(CAP * slotWords * elt)
  + 128. Ring payload and slab together are at most 2^30 bytes. Checked: (CAP, words, type, slotWords) =
  (1, 0, i32, 1), (8, 1, i32, 3), (32, 3, f64, 7), (64, 5, i32, 32) give 896, 896, 3456, 10368 (by hand,
  and the M3 slab conformance line of `npm run torture`). The `drain()` view of a FIXED lane is the
  payload-only typed array (byte 384 on); the record at position p is
  elements `[(p & (CAP - 1)) * W, + W)`.

  **B3a note (2026-10-21).** Checked against Worker.js at 082daed (B3a-1):
  - Before the verdict the producer posts each accepted push as
    `lw:mb:rec {id, v}` (v a fresh typed array of W elements; PR-1,
    2026-12-13: `{id, gen, v}`; B5a, 2026-12-15: a slab lane posts `{id, gen, w, s, r}`, r one typed array
    of words + length elements, and each lane kind takes only its own field). The credit
    window is CAP; it opens on the consumer's first message for the id
    (hello, ack or nak), and is decremented only after `post()` returned, so
    a throwing post() accepts nothing. (F5 / F8, 2026-12-13: credit and FBN are
    counted BEFORE post() and a throw undoes them. B3b-2, 2026-12-13: a
    `lw:mb:bye` from a consumer that ended closes the window of a producer
    that is still on the fallback and has sent nothing, and a later hello opens
    it again; any other one is retired. See decisions/0002 Amendment B3b-2.) (PR-1, 2026-12-13: a hello opens the
    window of generation 1 only; a later producer opens on the ack or nak
    that carries its own gen.)
  - The verdict is `lw:mb:ack {id, gen, delivered, attached}` (B3a-3; was
    credit; see the B3a-3 bullet below) or
    `lw:mb:nak {id, gen, why}`. On an attached ack the producer stores its
    fallback count in FBN (word 33) before its first TAIL store, then gate
    goes to 0 (the SAB path).
  - Modes: "auto" (default), "shared", "transfer". After a nak a "shared"
    producer returns REJECTED (5) on every push; an "auto" producer reports
    mode "transfer" and stays lossless on the fallback.
  - AD5: the consumer's `mode` reports "transfer" after ANY nak (every
    configured mode) and keeps delivering the fallback, lossless.
  - AD6 B2 (amended by B3a-3, AD9): an ack whose post() threw is not marked
    sent (`acked` stays behind `fbHead`); the next drain whose fallback pass
    completes re-posts it, unless the lane was disposed, terminated or failed
    closed first (B3b-1, 2026-12-13), and the drain gate is
    `fbTail !== fbHead || acked !== fbHead`. Gated by A7j.
  - Fixed (B3a-3, AD9; was "Limit (AD7 b)", recorded as accepted on a wrong
    trace): an ack post() that delivers and THEN throws used to leave its
    credit in `owed`, and the re-post could credit the producer twice (the
    consumer's overflow check then killed the lane and every record held or
    pushed after the throw was lost, FULL forever) or, out of range, be
    ignored whole and shrink the window for the lane's life. Now the ack
    carries `delivered` = the consumer's cumulative fallback count (Int32,
    wraps `| 0`). The producer keeps `last` (starts 0, never reset), takes
    `d = (delivered - last) | 0`, accepts only `d` in `[0, CAP - credit]`
    (then `credit += d; last = delivered`), and otherwise ignores the whole
    ack (credit AND attached) while the window still opens. A re-post
    carries the current count, so it is idempotent: a throw-after-deliver
    credits `d` once and the re-post adds 0. Rename, not reuse: a peer that
    still sends `{credit}` has no `delivered` and is ignored (FULL, fail
    closed). A sealed consumer (`terminate()` on main, B3b-1, 2026-12-13) posts
    no ack at all, so the rename has no sealed case. The attaching
    ack carries `delivered: fbHead` and does not write `acked` (PR-1,
    2026-12-13: `serve()` sets `acked` to a value that differs from `fbHead`
    before it posts the answer, and puts the old value back when the post()
    returns. A throwing post() therefore leaves it behind, and the next
    drain() posts an ack for the generation, also with an empty ring). Gated by G1
    and G2 (queued pair, re-post), G4a (out-of-range attaching ack does not
    attach), G4b (an ignored ack still opens the window), G5 (accept range),
    G6 (the 2^31 wrap, counters seeded by source splice). Mutant controls in
    the suite: noLastUpdate (G1), attachBeforeRange (G4a), openAfterRange
    (G4b), deltaNoWrap (G6), gateNoAcked (A7j).
  - Gated (B3a-3, AD9 c; was "Known gaps (AD7 c, d)"): ring retention after
    a kill / constructor failure is gated by G7a (a consumer whose rec on()
    installs then throws has an inert listener; mutant ctorCatchNoDead) and
    G7b (child --expose-gc probe: kill() releases the ring, a live lane
    keeps it; mutant killNoRingNull). Both were written as mutant-teeth
    gates and pass on 082daed. The wrap at 2^31 is gated by G6. Fallback
    counters past 2^30 still box on 31-bit-Smi engines (fallback path
    only, which already allocates); unchanged.
  - **B3b-1 note (2026-12-13).** Checked against the approved build (code
    tokens equal to the Worker.js that lands). `npm test` goes 140 -> 172; the
    new tests are the "B3b ..." titles in `test/mailbox.test.js`, each with the
    control named after it, except two that have none in the suite: "B3b A2c"
    (part of it pins behaviour the old code already had) and the A6 throw test
    (noDefer passes it). Both fail on the old build.
    - Gated, by title. "B3b A1": `terminate()` retires a main producer at
      gates 0, -1 and 5 (pushes 4, 0 listeners, id free; SAB STATE 1);
      control noHook. "B3b A2": a sealed transfer consumer delivers its ring,
      posts no ack, takes nothing later, keeps no id; controls ackUnsealed,
      deleteUnguarded. "B3b A2'": a sealed SAB consumer reads its copy, a late
      TAIL store is not taken; control sealNoCopy. "B3b A2c": nested drain,
      `dispose()` after a seal, `terminate()` and `dispose()` in one
      onRecord. "B3b A3": a consumer `dispose()` or kill turns the producer's
      FULL into 4 with STATE 1; control fullAlways1. "B3b A4": 64 SAB and 64
      transfer pairs, `terminate()`, drain, no `dispose()`: nothing retained
      after 3 settles (2 until 2026-12-14); controls pinned, sealNoOff.
      "B3b A6": `terminate()` inside onRecord at SAB record 1, 2 and 5 of 5, with a throw at 2, and
      inside fbDrain at fallback record 1 of 2; controls noDefer,
      attachedNoSpv, guardLit. "B3b A6b": the read order; control fbnFirst.
      "B3b A9": the prefix rule (r = 0, 1, 3 of 3); controls gapNoSealed,
      gapB. "B3b A10": the constructor-failure STATE store; control
      ctorNoState. "B3b hook": `terminate()` inside a constructor's post()
      skips the unfinished lane (control nullCalled), and a throwing off()
      that leaves its listener (controls sealNoVd, recUnsealed, hookRethrow).
    - Read order. The seal loads TAIL, then FBN, then HEAD. The producer
      stores FBN before its first TAIL store, so a TAIL that shows a record
      comes with the final FBN. FBN first can pair FBN 0 with TAIL 1 and
      break the FIFO rule above: got [4] with records 1..3 missing, or a
      kill after the ring. Gated by A6b, which also asserts that the patched
      load fired and the record was published.
    - Deferred swap. When `terminate()` runs inside a `drain()` (in onRecord
      or in fbDrain), the lane keeps its SAB header for the record in flight,
      because that record's HEAD store still goes to the SAB, and the
      `finally` of `drain()` swaps to the private copy afterwards (one
      compare per `drain()` call, nothing per record). `attached` stays true
      while the swap is pending. An onRecord that throws redelivers its
      record once. fbDrain has no guard on the SAB view: it is null on every
      transfer lane, and a guard there would stop the fallback ring of
      lanes that never had a SAB (control guardLit).
    - Constructor failure. A consumer that attached and then throws stores
      STATE 1 in its catch, before it drops its views. If the attaching ack
      reached the producer, `push` returns 4 at FULL, and the records accepted
      until then (at most CAP) reach nobody, the retry included. If it did not,
      a retry with the same id ignores the STATE 1 SAB and stays on the
      fallback: lossless, `attached` false, also in "shared" (before, the retry
      attached). Gated by A10 (CAP 4, six pushes [0,0,0,0,4,4]).
    - What the gates cannot see. The real-thread behaviour of a seal racing a
      running producer: shown by review 1 on the build before its last one-line
      fix (160 generations of spawn / terminate / respawn on one handle, 0
      corrupt, 0 records outside the snapshot) and by a prototype probe (400
      seals, about 76k records, 0 corrupt; lane D, 2026-12-13, node v26, one
      host), not by a gated test. The gap on real threads: prototype only (200
      of 200 rounds), and review 1 hit 0 gap rounds; the gated evidence is A9
      alone (a seeded fuzz run in review showed it too, and is not in the
      suite).
      The torture tier is unchanged. No timing claim is made.
  - **PR-1 note (2026-12-13).** Checked against the approved build (code
    tokens equal to the Worker.js that lands). `npm test` goes 172 -> 255
    (83 new), 255 of 255 pass; 74 of the 215 tests in `test/mailbox.test.js`
    fail on the b3b1 build (626e4413). The new tests are the "PR-1 ..." and
    "PR-1b ..." titles, each with the control named after it. Run on node
    v26.8.2, one host, one run, host PRELIMINARY (correctness only, nothing
    timed). Decisions: decisions/0002 Amendment PR-1.
    - Gated, by title. "PR-1 A1": a replacement on a live consumer, all three
      modes, lost 0, order kept, its window opens on its own answer; controls
      genConst, adoptNow, noReset. "PR-1 A2": a stale gen-1 ack opens nothing;
      control ackAnyGen.
      "PR-1 A3": a producer that ended before its offer was read, with 2
      fallback records left; control adoptNow. "PR-1 A4": a late hello does
      not open generation 2; control helloOpens. "PR-1 A5": an offer inside
      `onRecord` parks and the end of drain() answers it; control noFinally.
      "PR-1 A6": the latest parked offer wins; control firstWins. "PR-1 A7":
      producers replaced in turn, `mode` follows; control modeOnce. "PR-1 A8":
      GEN is a positive Int32 equal to the SAB word (0, -1, undefined, 1.5,
      "1", 2^31 -> nak 5); controls noPositive, genWord. "PR-1 A9": a dead
      consumer answers with why 7; controls deadSilent, killNoAnswer,
      nak7Ignored, regUnguarded. "PR-1 A10": a gap; control gapWaits.
      "PR-1 A11": `terminate()` and `dispose()` with an offer parked post
      nothing; control sealKeepsNx. "PR-1 A12": a lost answer is reposted, and
      a consumer remounted under a generation-2 producer keeps its window;
      controls noRepost, noRecGen. "PR-1 A13": 64 replacements per mode leave
      nothing tracked, `hold.gen` 65; a pinned SAB keeps the tracker at 1 or
      more. "PR-1 A14a", "A14b": a consumer remounted over undrained records
      and under a generation-2 producer; controls serveUnknown, noRecGen.
      "PR-1 A15", "A16", "A17": records that arrive inside the consumer's own
      ack post() are not a gap, and an answer lost inside a nested post() is
      repeated; controls gapAlways, hiddenAnswer, serveHides. "PR-1 A18",
      "A19a" to "A19i": the constructor and teardown edges (a replayed why 7,
      a constructor that threw after its offer, a why-7 post() that throws,
      an idle drain() that posts nothing, a throwing off()). "PR-1 limit":
      see the limits below.
    - PR-1b, the two lost-message repairs. "PR-1b A20": a hello re-offer whose
      post() threw is repeated by the next push, pushes 1 then 0 x11, lost 0;
      control noOwed. "PR-1b A21" and "A27": a hello after the consumer ended
      offers without the SAB at generation 2 or more: transfer 0 x12, auto 0
      x12, shared 5 x12; generation 1 stays 0 x12 (pin); controls noNull,
      nullLate. "PR-1b A22": the hello nulls only the offer, so an attaching
      ack in flight still attaches (0,0,0,0,4,4); control dropNow (0,0,0,0,1,1).
      "PR-1b A23": a re-offer that threw inside a re-offer that returned stays
      owed; control owedAfter. "PR-1b A24": a generation-1 lane with its
      window open repeats no offer; control owedVd (8 accepted, 0 delivered).
      "PR-1b A25": a repeat that throws accepts nothing, the next posts once,
      1000 more post nothing; control owedStays (1001 posts). "PR-1b A26": a
      repeat answered inside its own post() accepts nothing; control
      repeatFalls. "PR-1b A28", "A29": a throwing off() after a replayed why 7,
      and a why-7 answer whose post() threw is given to the next copy of the
      offer; controls offRethrow, sgEarly. "PR-1b retention": 64 cycles of A21
      per mode leave nothing tracked; a pinned SAB keeps it at 1 or more.
      Two gaps older than this unit are closed here too: "PR-1b off" (a
      fallback push from a non-zero offset; control noOff) and "PR-1b short
      SAB" (an offer of stride - 128 bytes gets why 1; control lenGreater).
    - The fuzz does not kill three repair mutants: owedAfter, owedVd and
      owedStays. Only the directed tests A23, A24 and A25 kill them.
      dropNow is killed by the fuzz only crudely; A22 is its real killer.
    - Why the old records go first. The new producer's counts start from 0
      and the old SAB is retired. An offer served while a record of the old
      producer is still in the ring, or in flight (a HEAD that differs from
      TAIL, or `fbHead` from `fbTail`), would give the new producer a window
      over those records. They would overflow the ring and kill the lane, or
      be counted as the new producer's own. So the offer waits, and the last
      record's drain() answers it (A1, A3; control adoptNow).
    - Why a park re-checks at the end of drain(). An offer that arrives inside
      `onRecord` cannot be served there: the record in flight is not
      delivered yet, and a throwing `onRecord` leaves it to be delivered
      again. The `finally` of drain() is the first point where the ring is
      known to be empty or not (A5; control noFinally). It costs one compare
      per drain() call and nothing per record.
    - Why a lost answer is repeated. A replacement's window opens only on its
      own answer, so an answer whose post() threw would leave it at FULL for
      ever. `acked` is set behind `fbHead` before the post and put back after
      it, so a throw leaves the mark and the next drain() posts an ack, also
      with an empty ring. This also holds for an answer lost inside a nested
      post() (A16, A17; controls hiddenAnswer, serveHides). After a lost
      attaching ack a generation-1 lane now attaches through the next idle
      drain(); on b3b1 it stayed on the fallback.
    - What a gap does. If the SAB shows more fallback records delivered than
      FBN, or the lane is sealed with fewer received, the lane fails closed
      (B3b-1). New: with a newer producer's offer parked and the ring empty,
      the missing records were lost on the way, because messages arrive in
      order. The lane fails closed too, and the parked offer gets why 7 (A10;
      control gapWaits). Records that came inside the consumer's own ack
      post() are not a gap: the ring is not empty (A15; control gapAlways).
    - Limits, each with the run that shows it (2026-12-13, node v26.8.2, one
      host, one run per cell). They are accepted by the maintainer or left to
      the next unit; none is called fixed. (History: the counts are those of PR-1's
      build; B3b-2 changed the first one's path.)
      - A consumer remounted a task later under a producer that already sent
        (schedule E1: generation 1, no replacement, no throw; one consumer
        ends, a new one is made a task later). CAP 4, "auto" and "shared":
        pushes 0,0,0 with no consumer, then 0,0,0,0,0,1,1,1,1,1,1,1 once it
        exists: 8 accepted, 1 delivered, then FULL with both ends attached.
        Same output on b3b1. "transfer": 15 accepted, 12 delivered. A lane on
        the fallback ("transfer", or "auto" after a nak) stops as well when
        the first consumer had delivered CAP records or more: the new one
        counts from 0, so its acks give no credit back. CAP 4: 4 more accepted
        and delivered, then FULL for good; same on b3b1. All of this stays
        until the next unit (B3b-2, the bye; built since: the bye retires or reopens
        these lanes, decisions/0002 Amendment B3b-2); LEDGER E2 (c) is the same family.
        A seeded fuzz in review (not in the repo) shows it too: 3 of 20000
        seeds are bad on the approved build, all three of this class and bad
        on b3b1 too; 61 were bad before the two lost-message repairs.
      - Two transport objects over one channel with the same id (ruled by the
        maintainer: one transport object per channel, or other ids). The
        second producer is generation 1 again; it can take an answer that was
        meant for the first. CAP 4, "auto" and "shared", verdict in flight: 4
        accepted, 0 delivered. Both producers live at once: 8 accepted, 0
        delivered, for each of them; 2 x CAP is also the most one producer
        lost in a seeded random search (review script, not in the repo). With
        different ids: 0 lost. b3b1 has the same hole. A fuzz on two transports
        (20000 seeds, no throws): 3597 bad seeds on b3b1, 1528 on the approved
        build.
      - A dead consumer whose why-7 nak post() throws once: the replacement
        stays FULL (pushes 111111) and none of its accepted records is lost.
        Held by the test "PR-1 limit". B3b-2 re-checked it: tier row tDead
        (511 orders, 0 bad, lanes-w3d/D/mo/fix/tier.log) and the test.
      - Generation 2, the answer to the offer does not throw but the consumer
        is gone: pushes 0,0,0,0 then 4 x8, 4 records accepted and never
        delivered behind a visible RETIRED (LEDGER E2; run with a review
        script that is not in the repo). The generation-1 rows are identical to
        b3b1.
      - After the lost-offer repair "auto" stays on the fallback for that
        producer's life, and "shared" ends REJECTED until a new producer.
      - F5, still open (LEDGER; fixed since, on the same day: LEDGER B8): when the producer's own `rec` post() delivers
        messages and the consumer drains inside it, the ack for the record in
        flight can arrive before `slow()` has spent its credit. With such a
        transport in the fuzz 96 of 20000 seeds are bad on the approved build;
        with the credit counted before the post and undone on a throw, 3 (the
        remount limit above). `slow()` is not changed here.

Deltas to decisions/0002 M-03 (explicit, not silent):

- ARMED is word 1, in the consumer line with HEAD (M-03 left the word to
  M3). Superseded 2026-12-13 (B3-L): ARMED is word 72, in the cold line,
  and the cold line now has a consumer writer (decisions/0002 M-03).
- Word 34 (B3-L, 2026-12-13) is the producer's copy of HEAD, in the
  producer line. FULL is now `(TAIL - copy) >>> 0 >= CAP`, then a HEAD
  re-read, `d === CAP` FULL, `d > CAP` retire and return 4 (M-03, M-04).
- FBN is word 33, in the producer line with TAIL (new; M-03 lists only
  TAIL). The producer writes it, so the line stays producer-only.
- The cold line gains SLOTS (69) and SLOT_BYTES (70) after TYPE. (B5a, 2026-12-15: both are 0 on a fixed
  lane; on a slab lane SLOTS = CAP and SLOT_BYTES = slotWords x elt, exact.)
- Lane stride gains a 128 B trailing GAP and holds the slab (D3); it is
  still a multiple of 128 B, so M-03's "rounded up to 128 B" holds.
- Push outcomes are numbered (Q6); M-04 left the encoding to M3.

Maintainer rulings (2026-10-18):

- **Merged ack: DECIDED (accepted).** One `lw:mb:ack {id, gen, delivered,
  attached}` (B3a-3; was credit). The first ack is the A4 verdict and
  carries the fallback count so far (fbHead: the fallback records
  delivered before the offer was handled -- e.g. 2 in A7m, 1 after an
  onRecord throw); later acks carry the cumulative count, which the producer takes as a credit
  delta (M-08). (PR-1, 2026-12-13: there is one verdict per generation. A
  replacement producer is adopted only after the records of the one before it
  are delivered; the counts then restart from 0, so its first ack carries
  `delivered` 0.) Amends decisions/0002 M-08, "FULL is kept" (one
  credit ack per drain), and its amendment A4 (ack as verdict).
- **FBN FIFO rule: DECIDED (accepted).** The producer stores its
  fallback-record count in FBN (word 33) before its first SAB TAIL store.
  The consumer reads the SAB only after it has delivered FBN fallback
  records. Nothing is re-sent (Q2b). Amends decisions/0002 A4 (the switch)
  and T-07 above, which said only "nothing is re-sent".
  Sealed case (B3b-1, 2026-12-13): a consumer sealed by `terminate()` keeps
  the rule. It delivers its fallback ring, then compares the count it
  received with its copy of FBN. Equal: it delivers the SAB records its copy
  of TAIL shows. Fewer received than FBN: the missing records can never
  arrive, so it delivers no SAB record, detaches (`attached` false) and
  `drain()` returns 0 from then on. Nothing is delivered out of order, and
  nothing is delivered with a gap.

No other pick contradicts 0002 M-03..M-09 or A1-A6.

### Wave 3c note (2026-12-13): tier MO, the thread-order checker

Ruled in by the maintainer 2026-12-13. Files: `test/torture/mb-orders.mjs`
(walk, tables, tier, command line) and `test/torture/mb-orders-thread.mjs` (the
thread body). Tier MO runs last in `npm run torture`; `npm run orders` runs the
tier and then the long rows.

How it works. Two threads run the `Worker.js` text with only the name `Atomics`
bound to a shim. A thread parks before every load, notify and post(), and before
and after every store and add. A controller lets one thread take one step at a
time and walks the orders depth first, up to a bound on forced switches (2, or 1
where the row says so). At each post() it may also make that post() throw, before
or after sending, within the row's throw budget. An Atomics method the shim does
not know is an error: B5b has to add `waitAsync` there, with its own rows.
(Done in B5b, 2026-12-15: "Watched rows" below.)

| Row kind | Rows | Must hold |
|---|---|---|
| Live lane | steady1, steady2, replace, handT, refT | every accepted record once, in order; the last push accepted |
| Ended lane | consEnds, sealT | a prefix of what was accepted; consEnds ends RETIRED |
| Throwing posts | tHand, tRef, tRepl, tReplRef, tOwed, tMake, tMakeP, tMakeC | as a live lane |
| Throwing posts, lane ends | tGap, tDead | a prefix of what was accepted; ends RETIRED, or FULL with nothing accepted by that producer when the why-7 post() threw before it was sent ("PR-1 limit") |
| A consumer ends, another follows | e1T1, fbT, leave2 (LEDGER E3) | as a live lane, but RETIRED at the end is as good as live if the producer had sent, and what it accepted may miss up to 2 x CAP (LEDGER E2); "FULL for good" is bad. e1T1 and fbT were red until B3b-2 (e1T1 41,568 orders, 32 bad; fbT 90 orders, all full, on the build before) |
| Throwing posts, the bye | tEnds, tBye, tTry, tKill | tEnds and tKill end RETIRED; tBye and tTry are `leaves` rows. A bye whose own post() threw before the send may leave FULL (`noBye`) if records are missing, at most 2 x CAP (decisions/0002, limit 2) |
| Long | handover, sealTD, sealS, sealS1, tMake2, tMakeP2, tMakeC2, tBye1, tTry1, tTry2, recAfter, recAfterRef | as the short rows of their kind; recAfter and recAfterRef are red: at least one bad order, all of them "order"; run on demand |

The fourteen throwing rows of the tier together reach 33 throws at post sites, each
at least once (log line `MO 33 throws at post sites, all reached`; 34 with --long;
lanes-w3d/D/mo/fix/tier.log, orders.log). The tier has 24 rows.

- A red row that stops failing fails the tier. B3b-2 moved e1T1 and fbT to the green
  list in the same unit: no red row is left in the tier (recAfter and recAfterRef
  are long and red). RETIRED at the end counts as good there (the `bye`), and what
  a consumer's end may lose is LEDGER E2.
- The bye broke the setup of tGap and tDead, because microtasks now run after each
  operation and a delayed bye is posted. Both have new setups: their first consumer
  ends with `CS` (as on terminate()), which posts no bye. e1T1 starts at `queued 2/0`.
  "bye" is one of the post kinds a throw can hit. Of the five post() sites of
  `lw:mb:bye` one is not reached (the constructor's bye after an attach or a record,
  which needs a transport that delivers inside its hello's post()); tests
  "B3b-2 BY15" and "BY18 c" in test/mailbox.test.js have it. Nor is a consumer made in
  the block of a dispose() walked: "BY3" and "BY6" have that.
- terminate() during the handover did not finish at 12,000,000 orders in its first
  form (3 pushes; drain, terminate(), drain). Cut: sealTD has one push left in the
  walk, with the hello and the first record moved into the setup; sealS has two
  pushes and no drain before terminate().
- A capped walk, a setup that misses its state, and a post site nobody lists are
  failures, never a pass.
- recAfter and recAfterRef: a post() of `lw:mb:rec` that throws after it was sent
  breaks the lane today. A real postMessage does not do that. The tier does not arm
  it; `npm run orders` shows it as red.
- No order counts are pinned for the rows: they move with every mailbox change. The
  walk itself is checked on a small fixed text instead (100, 736, 3,034 and 12,244
  orders; B3b-2 adds 2,731 and 2,498, so six counts in all, the two new ones with a
  text that has a bye and a dispose), against counts from a second enumerator with its own choice rules. Change
  that text, or where the shim parks, only with a new count made that way. Review 1
  found why: five faults in the walk that lose orders passed every row and control.
  The check sees only what that text meets: a fault that shows only deep in an order,
  past 12,244 orders, or at an operation or message the text lacks would still pass.
  Review 2 (before B3b-2, 19 rows) compared whole sets with such an enumerator on all
  19 rows of the tier and five of the long ones: none missing, none extra. The 24-row
  tier has not had that comparison as a whole. Nine rows (e1T1, fbT, tGap, tDead, tEnds,
  tBye, tTry, tKill, tMakeC) were compared again for B3b-2: none missing, none extra
  (lanes-w3d/D/mo/f-enums.log).
- 29 controls (B3b-2 adds noClose, noVdOpen, noByeX, noByeTry, noByeKill, byeRetires,
  byeLoud, noHas, noState; `noNak7Kill` now cuts valid code), one per verdict at least: each must be bad as its named verdict, and a
  replay on fresh threads must agree. `capped` is the one that must be refused.

Watched rows (B5b, ac52340, 2026-12-15). The shim knows `waitAsync`: it compares and sleeps in one step,
a notify() makes a wake, and that wake is an event of its own (`Cw`), in any order with messages; the
consumer's task to itself is another (`Ct`). 13 rows have a watched consumer that nobody drains by hand
at the end, but for the two with terminate(), wSeal and wSealA (one drain() after it; a record it finds
is "asleep"): wArm, wArmEnd, wAsleep, wRun2, wRepl, wStop, wTwice, wDrain, wSeal, wSealA, wSlab, wSlab2 and
wtRef (a refused SAB, so no waiter). Each is walked under both wakes, a task of its own as in Node and
"at once" inside the notify, wtRef under one: 0 bad in every walk. Two verdicts are new: "stranded", a
waiter asleep on a SAB that has ended, and "asleep", all is quiet and an accepted record was not
delivered, judged at every rest (wSeal, wSealA: by that drain()). Controls: docOrder and dropNoNotify
(stranded), armLate and dropped (asleep), noRetry (full), jobThrows (threw). wHand, wtHand and wSealFb
are long; noRecPoke fails only there, 7,601 bad orders on wHand (that build's count; the control now stops at its first bad order). With the five slab rows of B5a the tier
has 42 rows, 37 throws at post sites and 39 controls (b5/b5b/b2/torture.log, engine 38a6aff9). The walk
itself had a fault: a thread that ran on alone did not stop after the producer's notify() inside an
operation, so the consumer's wake was never offered before the producer's next atomic call. A second
enumerator found it (H-13); the thread body now ends the run there. The walk is checked on four watched
texts too: wakeMsg 490 orders, inPush 1,220, task 380 (at once), taskW 150, the same sets as the
enumerator's; the old walk gives 487 on wakeMsg and fails (b5/b5b/h3/enum-final.log). Not seen: weak
memory, browsers, real wake timing.

Anchors, each exactly once in `Worker.js`, else "source drifted": see CONTROLS in
`mb-orders.mjs`. The build before PR-1 (894371c) fails `replace` in every order;
in the tier the splice `prePR1` stands in for it.

What it cannot see: orders that only weak memory allows (the readInto() defect,
LEDGER F6, is one); a record torn inside its own copy; real postMessage timing; a
post() that delivers before it returns, and so a post() inside another (directed
tests in test/mailbox.test.js have those: "PR-1 A16", "PR-1b A23", "PR-1b A26"; the
re-entrant fuzz is a review script, not in the repo); more than two threads, two
transports. (The slab is walked since B5a and waiting since B5b, 2026-12-15, on the
rows named above.)

## Wave 10 note (2026-12-25): the tiers of mpmc()

`npm run torture` runs all of these tiers since 73fa709 (2026-12-25). The two models and the replay are `npm run model`.

| Tier, file | Holds | Started by | Cannot see |
|---|---|---|---|
| MF, test/torture/mpmc-fallback.mjs | mode "transfer": what a job keeps, 64 queue cycles, 4 threads with deaths | `npm run torture` | garbage rate, optimized code in `kept`, a leak of 8 B per job or less, a browser |
| M11, test/torture/mq-race.mjs | many claims at once; take-back against claims | `npm run torture` | a race this host's timing never makes, weak memory, a dying worker that holds a job |
| M12, test/torture/mq-script.mjs | one scripted interleaving per row, on real threads: 19 rows, 22 controls (2026-12-27) | `npm run torture` | orders that no row scripts |
| M13, test/torture/mq-death.mjs | a death at each step of a job, leave, soak, old memories and dispose() | `npm run torture` | a death between two plain writes, a browser, maxReissues, a recovery that fails |
| M14, test/torture/mq-fallback.mjs | mode "transfer": main's ledger of jobs, ends and places against the queue after every message, push(), settle() and loss | `npm run torture` | the unit tests' gaps in LEDGER C42; a browser |
| M15, test/torture/mq-alloc.mjs | mode "shared": what a job keeps, main + 4 workers; 0 collections in 4,000,000 ops, main and one worker | `npm run torture` | f64, watch(), recovery, a CAS that loses, code before it is optimized |
| MQO, test/torture/mq-orders.mjs | the orders of small scenarios over the real text, recovery included: 55 rows, 55 controls, 7 checks (2026-12-27). At every state: no job in the ring beside a free worker that nobody has woken (`unwoken`) | `npm run torture` (`--long` by hand) | mode "transfer"; `bound` rows stop at that many forced switches |
| model, test/tools/mq-model.mjs | the design as a model, all states | `npm run model` | a slip in the text of Worker.js; mode "transfer" |
| fallback model, test/tools/mq-model-fallback.mjs | mode "transfer" as a model, all states | `npm run model` | a slip in the text of Worker.js; which worker gets a job |
| replay, test/tools/mq-replay.mjs | random walks of the fallback model, each step done by the real ends of Worker.js too | `npm run model` | a fault that model and engine share; mode "shared"; real threads; several throws in one step while a job could start |

Each file's header says the whole of it. C5-r's rate is in T-06; C6 is void (no bitmap).

## Open items (the plan is silent; not decided here)

Q5-Q8 are decided: see "M3 decisions" above. The original text is kept.

- **Q5.** Thread count for L10's wake-up bursts beyond "single thread" for
  the arm count; and whether L4 / L10 each need a worker variant. (The count is
  R + 1, built in tier M10, 2026-12-15: T-02 L10.)
- **Q6.** The numeric encoding of REJECTED and the nak / ack payloads (T-07).
  Decided: REJECTED 5; nak `{id, gen, why}`, ack `{id, gen, delivered,
  attached}` (B3a-3; was credit; see Q6 above and the B3a note).
- **Q7.** The seeds and PRNG for any randomized op stream (L1, L4 mixed
  ops, L6) and the asserted coverage floor; the suite rule wants a seeded
  32-bit PRNG with independent key and op streams, which M3's coder chooses.
- **Q8.** The ARMED word index (D2) and the slab bitmap layout (D3).

## Consequences

- M2 changes only documents: this file, an Amendments section and three
  in-place E2 status lines in decisions/0002, ROADMAP.md and RESEARCH.md.
  `Worker.js`, `Worker.d.ts`, `test/`, README, llms.txt and CHANGELOG are
  untouched; VERSION is untouched.
- M3 inherits a written oracle, 11 lane rows, controls C1-C11 with -s / -r
  twins, and five dependencies (D1-D5) it must satisfy or report.
- A real-thread control gates in the DETERMINISTIC tier only after G4 shows
  100/100 fired, 0/100 false fires, 0 invalid (T-06); until then its
  scripted twin carries the gate.
- Firing-rate numbers enter docs only from an M3 / M5 run log with the
  provenance in T-06.
