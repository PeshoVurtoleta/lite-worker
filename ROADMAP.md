# lite-worker roadmap

Baseline: 1.7.1 (tag `v1.7.1`, `Worker.js` sha256 `a639037b`) is the last release: the
two fixes of wave 11 (CHANGELOG [1.7.1]). Before it: 1.7.0 (`90711c3`, `10a202f5`),
`mpmc()`, M5 of track M; 1.6.1 (`7adb4fa`, `94848612`), the fixes of wave 9; 1.6.0
(`62b3b73`, `ff9a4777`), those of wave 8 and of its prerelease audit; 1.5.0 (`ab1e9ca`,
`9ee37b9a`), the SPSC mailbox of track M.

Positioning: one persistent off-thread loop with a clean main thread
(`defineWorker`, RPC `call` / `post` / `on`, `frameChannel`, `adoptCanvas`).
Not a worker pool (that is `@zakkster/lite-worker-pool`, which depends on this
package; this package never depends on the pool).

Research behind track M: `RESEARCH.md` (this package) and
`../Research/BITWISE_RESEARCH.md` section 2.
Decision record: `decisions/0002-mailbox.md` (2026-10-18).

## Credit

Track M is built on **Dmitry Vyukov's bounded MPMC queue** ([archived
page](https://web.archive.org/web/20251123100121/https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue) of 1024cores.net,
"Bounded MPMC queue", circa 2010-2011; his C++ code is under a Simplified BSD
license, (c) 2010-2011 Dmitry Vyukov). The per-cell sequence number, the one
CAS per operation, and the bounded, fail-on-overflow array design are his.
Every artifact that ships his queue (M5: source header, README, llms.txt, CHANGELOG
entry, ADR) will name him and link his page; the SPSC lanes of 1.5.0 do not use it
and credit Lamport and Adenot (below). See `RESEARCH.md` section 0 and
decisions/0002 M-11. The license check at the source (E2) passed on 2026-10-18
(maintainer, at 1024cores.net; that site has lapsed since, use the archived page).
Single-producer lanes credit Leslie Lamport's SPSC ring (1983) and Paul
Adenot's `ringbuf.js`.
(Amendment M5: `mpmc()` is released in 1.7.0. The source header of `Worker.js`
names him and carries his notice; README, llms.txt and CHANGELOG credit him since 2026-12-26.)

## Settled

Maintainer decisions, 2026-10-18; binding. The contract that follows from
them is `decisions/0002-mailbox.md` (M-01 to M-12).

- **M-D1** `mailbox()` lives in lite-worker, next to `frameChannel`.
- **M-D2** SPSC lanes (one per producer, per direction) AND Vyukov MPMC.
- **M-D2a** MPMC is consumed only by a NEW opt-in lite-worker-pool pull-mode
  set, separate from `createWorkerSet` (never-steals law stays). Answers pool
  S-D4 (pool's own session). `../Research/SUMMARY.md` section 5 still holds:
  never MPMC for N workers -> main.
  (2026-12-25, Amendment M5: `mpmc()` and `ctx.mpmc()` are public, so "consumed only by" is
  superseded; the pool's set is the first planned consumer.)
- **M-D3** `Atomics.waitAsync` feature-detected on main, per-frame drain
  otherwise; both paths gated. **M-D3a** A worker never blocks in
  `Atomics.wait`; without waitAsync its drain is caller-driven (no library
  scheduler, no postMessage doorbell).
- **M-D4** First consumer: lite-worker-pool `createWorkerSet`, both
  directions (jobs main -> worker i, results worker i -> main).
- **M-D5** Fixed records AND a slab. **M-D5a** Int32 or Float64 words per
  lane, 8-byte aligned. **M-D5b** bitmap slot slab (`sab-alloc.mjs` shape);
  a record carries a slot index; TLSF (#20) stays on hold.
  **M-D5c** one slab per producer per lane (main: one per main -> worker
  lane), so a dead worker's slab retires with its lane.
- **M-D6** The transfer fallback keeps FULL: same CAP, a credit window
  returned in one ack per drain.
- **E1** `llms.txt:198` fixed now (`[Unreleased]`, released in 1.5.0); no docs-only release.

## Track M -- lossless cross-thread mailbox (design settled 2026-10-18; M3 done, M4 measured)

**Sequencing (maintainer, 2026-10-18):** the lite-signal 1.6.0 release has the highest
priority. Track M does not start before it ships. It is wave 5 of the suite-wide order
(`../Research/SUMMARY.md` section 1), and lite-worker-pool track S waits on it.

**Note (maintainer, 2026-10-18, later):** lite-signal 1.6.0 is paused.
Planning and doc-gap work on track M (M0-M2) may proceed; CODE (M3 and later,
any `Worker.js` edit) still needs the maintainer's explicit approval.
That approval was given in October 2026. M3 is done, M4 is measured. `Worker.js`
is frozen for this release since 72136e0 (2026-12-16), except for one fix after that
commit: LEDGER B27 (was F22; maintainer, 2026-12-16).

### Problem

- `frameChannel` (`makeFrameChannel` in `Worker.js`) is single-producer and **latest-wins**.
  That is correct for frames and wrong for streams where every item matters.
- At 1.4.0 everything lossless goes through `postMessage`: a structured clone, a
  `MessageEvent` and an event-loop task per message, so it allocates per
  message. lite-worker-pool measured that at ~1.1 KB/job (Node 26) and
  ~1.4 KB/job (Node 22) (`LiteWorkerPool/research/worker-set.md` E10) and
  names a SharedArrayBuffer ring as the fix.
- At 1.4.0 no lossless SAB path exists, and `Worker.js` has no `Atomics.wait`,
  `waitAsync` or `notify`. `main` now has the SPSC part of `mailbox()` (M3).

### Placement (settled: M-D1)

**Here, as `mailbox()` next to `frameChannel`.** Not in lite-o1:

- lite-o1's roster is CLOSED at twenty-one (`LiteO1/ROADMAP.md:717`), and new
  work goes to lite-sketch.
- lite-o1's identity is "every member's headline op is O(1) worst-case or O(1)
  amortized -- and the library's job is to PROVE it" (`LiteO1/RESEARCH.md`
  section 1). A CAS retry loop is neither under contention, and Vyukov's queue
  is not formally lock-free (`RESEARCH.md` section 4.1). Its proof is a
  contended concurrency torture with a racy must-fail control, not a
  single-thread timing slope.
- lite-o1 has no `Atomics` or SharedArrayBuffer code anywhere.

Not a separate package yet, because the hard parts already live here:

- the COOP/COEP negotiation and transfer fallback (in
  `makeFrameChannel`; shared mode since 1.3.0);
- the real-SAB-only upgrade check (the `m.sab instanceof SharedArrayBuffer`
  guard in `makeFrameChannel`);
- the reserved `lw:fc:*` handshake that fails closed (decisions/0001, W-10);
- worker lifecycle: the producer-death recovery in `RESEARCH.md` 4.1 needs
  code that knows a worker was terminated.

A separate package would duplicate all four. Precedent for extracting the
bare ring later: `LiteRingBuffer/ROADMAP.md:101-109` already rules that a
SAB ring is "a separate package (`lite-spsc-ring`), not a mode of this one".
Extract it when a second, non-worker consumer appears (for example an
AudioWorklet).

### Design (settled: M-D2 to M-D6; contract in decisions/0002)

From `RESEARCH.md` section 3:

- **Worker i -> main** (results, events, samples): **one SPSC lane per
  producer**, drained by main. No CAS, wait-free; a dead worker only kills its
  own lane.
- **Main -> worker i** (pool targeted jobs, commands): **one SPSC lane per
  worker**. Work never moves, so `createWorkerSet` keeps its never-steals law.
- **Vyukov MPMC** only for the N -> N pull-mode end (streaming jobs -> any
  free worker) of a NEW opt-in pool set; never N workers -> main
  (`../Research/SUMMARY.md` section 5). Recovery (decisions/0002 M-10): retire
  the generation (queue + slab), re-issue unsettled jobs, dedupe results by
  job id: exactly-once results, at-least-once execution.
  (2026-12-25, Amendment M5: the generation is one SAB, not queue + slab.)
- **Fixed records** of W words, **Int32 or Float64 per lane** (8-byte
  aligned). FULL is a returned result, never a silent drop or an unbounded
  buffer.
- **Variable sizes:** a slab, one per producer per lane (M-D5c). On an SPSC lane
  the slot is the record's ring position, with no bitmap (decisions/0002, amended
  2026-12-15). MPMC (M5) decides about a bitmap slab (`sab-alloc.mjs` shape) on its
  own. TLSF stays on hold.
  (2026-12-25, Amendment M5: decided, no bitmap and no slab.)
- **Transfer fallback stays lossless and bounded**, negotiated like
  `frameChannel` (its mode negotiation and real-SAB-only guard) behind a fail-closed
  `lw:mb:*` handshake (decisions/0001, W-10); FULL is kept by a credit window
  (same CAP, one ack per drain; M-D6).
- **Wake-up:** main drains per frame, or on `Atomics.waitAsync` where
  feature-detected; both paths gated. A worker never blocks in `Atomics.wait`
  (it would stall `post` / `lw:*` / `lwp:ctl`); it uses waitAsync where
  present, otherwise the caller drives drain() (M-D3a). Size the ring for
  `peak rate / drain rate` (`RESEARCH.md` 4.2: CAP 1024 at 60 Hz caps a
  per-frame drain at ~61 k msgs/s, nominal arithmetic).
- **Lifecycle:** terminate, crash or respawn retires the dead side's lanes and
  slab; the next generation gets fresh ones. Memory a still-running thread may
  see is never reset in place.
- **Views are live only inside the drain callback** (decisions/0001, W-06);
  slab slots free when it returns.
- Hot words written by different threads sit **128 bytes apart**
  (`RESEARCH.md` 4.3).

### Hosted workflows

- `.github/workflows/ci.yml`: the DETERMINISTIC tier below, on every push to
  `main`, on every pull request, and by hand. x64 Linux and arm64 macOS, Node
  22 / 24 / 26; the shipped-API tests alone on Node 18. Of three quick pushes to
  `main` the middle one may not run: GitHub keeps one waiting run per group.
- `.github/workflows/nightly.yml`: the long lanes, each night and by hand, never a
  required check. Firing rates of C1-r, C2-r, C10-r and C5-r (REPORTED), 20 passes of
  torture tier FT on macOS (arm64), and `npm run orders` on both runners.
- Neither gates a STATISTICAL claim, and nothing else does: every timing number of this
  package is REPORTED (maintainer, 2026-12-16, Q-T1).

### Gates (planned)

DETERMINISTIC tier, gated on every run by three separate scripts: `npm test`
(`test/Worker.test.js`, `test/parity.test.js`, `test/mailbox.test.js`,
`test/mailbox-slab.test.js`, `test/mailbox-slab-copy.test.js`, `test/mailbox-wrap.test.js`,
`test/handlers.test.js`,
`test/boundary.test.js`, `test/readme.test.js`, `test/frame-switch.test.js`, `test/mpmc.test.js`,
`test/mpmc-worker.test.js`, `test/mpmc-recovery.test.js`, `test/mpmc-fallback.test.js`,
`test/mpmc-fallback-mutants.test.js`, `test/mpmc-edges.test.js`, `test/mpmc-wake.test.js`; 2,061
tests in the gate log of 2026-12-30 at 1a50724),
`npm run torture` (`node --expose-gc test/torture.mjs`, 31 tiers) and `npm run import-audit`
(its bullet is below); the last two are not part of `npm test`. Full list of the mailbox gates in decisions/0002
M-12; design in decisions/0003:

- Oracle: per-producer exactly-once, in-order `(producerId, counter)` on every
  SPSC lane, both directions, Int32 and Float64. MPMC: exactly-once RESULTS
  per job id at the caller (re-issue is at-least-once execution), not raw
  queue delivery.
- Lanes: uncontended; fan-in / fan-out; contended (MPMC tiny ring, slab with
  every slot in one bitmap word); wrap start at `2^31 - small`; slow consumer
  (FULL and slab exhaustion returned); death between write and publish (MPMC:
  between claim and publish, and consumer death), injected by the test worker
  driving the documented layout and exiting itself, never by `terminate()`
  timing; respawn (fresh generation, push to a retired lane returns
  RETIRED; a rejected SAB returns REJECTED (shared) or stays lossless on the
  fallback (auto)); both wake-up paths and the transfer fallback under the
  same oracle.
- Controls that must fail: two producers on one SPSC lane; publish before
  write; a `<` position compare; a producer that ignores FULL; load + store
  instead of CAS on the MPMC claim and the slab bitmap (contended lanes); MPMC
  recovery without job-id dedupe; a spoofed `lw:mb:*` handshake; a lost wake
  (the producer reuses a stale ARMED read); a silently rejected SAB (CAP
  accepted, then FULL forever, no nak). Each racy control has a scripted twin
  gated every run; its real-thread twin gates only after 100/100, measured in
  M3 (M5 for MPMC).
- Allocation: the lite-gc-profiler retention gate (T6 shape:
  `maxBytesPerOp: 8`; no limit on major collections, LEDGER C35) on the SAB steady state, counted on
  the main isolate and on each worker isolate (in-worker probe); a probe that
  cannot run FAILS. 0 B/message is the target (expected), not the gate
  (superseded: tier M9 gates 0 GC events).
- Parity with 1.4.0 for every existing export (`frameChannel`, `post`,
  `call`) against `git show HEAD:Worker.js`.
- Import side effects (`sideEffects: false`): `npm run import-audit`
  (`test/tools/import-audit.mjs`) must read CLEAN on `Worker.js`, with a
  must-fail control on every run (a copy with one added global write reads
  DIRTY). Node 24 / 26 / 27 only; NO-VERDICT is a FAIL.
- Size: `npm run gate`, a script of its own, fails when `Worker.js` is over 224 KiB (229,376 bytes)
  as shipped (maintainer, 2026-12-25; it was 208 KiB from 2026-12-22, 160 KiB from 2026-12-21,
  128 KiB from 2026-12-15, and 40 KiB before the mailbox). Hosted
  CI does not run it (LEDGER C3 says why).

STATISTICAL tier: none. No timing claim is gated (maintainer, 2026-12-16, Q-T1). Measured
once per release under `quiet-lock.mjs`, and REPORTED:

- Interleaved A/B against `postMessage`, K rounds, with the host's state.
- C5-r (M5; a firing rate, not a timing): measured, REPORTED (decisions/0003 T-06). C6-r is
  void, there is no bitmap.
- CPU time reported next to messages/s.
- A browser run as well as Node.

REPORTED tier:

- Messages/s tables with provenance. Never "N x faster than postMessage" as
  a law: the ratio moved from 7.5-9x to ~3.2x between two hosts
  (`RESEARCH.md` 7).
- `Atomics.waitAsync` engine coverage and bytes per arm (engine-owned), with
  provenance.
- C1-r / C2-r / C10-r firing rates, if they miss 100/100. C5-r: decisions/0003 T-06.
- `npm run suite-run -- --before FROZEN.js --after Worker.js`: V8 bytecode,
  deopt, shape and inlining diffs of the mailbox `push` / `drain` between two
  builds (`bench/lite/mailbox/`). Its verdicts are never a gate.

### Order

Release (maintainer, 2026-12-12): after M4, with the SPSC mailbox. MPMC (M5) ships
in a later minor.

1. **M0 (done 2026-10-18):** consumer confirmed (M-D4): lite-worker-pool
   `createWorkerSet`, both directions.
2. **M1:** ADR `decisions/0002-mailbox.md` (M-01 to M-12).
3. **M2:** the torture design (decisions/0002 M-12, expanded in
   decisions/0003) written **before** code. Mutant builds and firing rates
   are M3 / M5 work; M2 is the design.
4. **M3** (done 2026-12-16 with 72136e0; E2 passed 2026-10-18):
   B0 parity vectors first, then SPSC lanes (Int32 / Float64), the
   slab, `mailbox()` roles in both directions, both wake-up paths, lifecycle
   retire, transfer fallback.
5. **M4** (measured 2026-12-17 on 24cddcc, `bench/RESULTS.md`; Safari 27.2 and Chrome 159 by hand, the A/B against `postMessage` only): the
   A/B against `postMessage` on Node and in browsers, REPORTED (no timing gate, Q-T1). The README, llms.txt,
   `Worker.d.ts` and CHANGELOG text of the SPSC lane is written (2026-12-15) and
   credits Lamport; the credit to Vyukov comes with his queue, in M5.
6. **M5 (done, released in 1.7.0):** the Vyukov MPMC path with its recovery (decisions/0002 M-10) for
   the opt-in lite-worker-pool pull-mode set (M-D2a; the pool builds that set
   in its own session).
   (Amendment M5: built on `main` from 2026-12-23. LEDGER F43 to F46 are fixed
   and the docs written, 2026-12-26. Audited 2026-12-26; its engine
   finding is fixed in 5c78904 (LEDGER B49).)
7. After M5, an engine unit of its own: `mailbox()` positions wrap at 2^30 (LEDGER F39).
   (Done 2026-12-29, released in 1.7.1: LEDGER B51.)
   Beside it a small one, done 2026-12-28 and released in 1.7.1: `produce()` inside a `fill()` of
   its own `frameChannel` returns `false` in shared mode (LEDGER B50, was F42).
8. Open idea, not planned: workers from a file, beside `defineWorker(fn)`, whose text is serialized.
   Asked by lite-worker-pool's data jobs; ruled 2026-12-29 (Q-DJ-3), "Note in roadmap (Recommended)".

## Doc errata found during the research

Line numbers of `Worker.js` and `Worker.d.ts` in this section are those of 1.4.0.

- FIXED 2026-10-18 (CHANGELOG `[Unreleased]`, released in 1.5.0; no docs-only release):
  `llms.txt:198` listed `WorkerHandle` as a runtime export. It is declared only
  in `Worker.d.ts:97`, not exported at runtime; the runtime exports are `VERSION` (`Worker.js:16`),
  `defineWorker` (`:807`), `frameChannel` (`:831`) and the default (`:835`).
- FIXED 2026-10-18: `RESEARCH.md` section 2 pointed to "5.3" for the 128-byte
  rule; it is 4.3.
- FIXED 2026-10-18: line refs in `ROADMAP.md` / `RESEARCH.md`. `frameChannel`
  is `Worker.js:148-425` (was cited as `:148-437`; `:427-437` is the
  canvas-control header), the full mode negotiation is `:187-211` (was
  `:187-205`, which stops inside the COI throw), and the real-SAB-only upgrade
  check is `:327-328` (was `:318-327`, which starts at a comment).
- OPEN (needs a `Worker.d.ts` edit, so not M1): `Worker.d.ts:97` is
  `export declare class WorkerHandle`, a value export to TypeScript; a value
  `import { WorkerHandle }` used with `instanceof` passes `tsc --strict` but
  fails at ESM link time, since `Worker.js` exports no `WorkerHandle`.
- OPEN, cross-package follow-up (research file, not shipped):
  `../Research/BITWISE_RESEARCH.md` cites `Worker.js:187-255` as the
  frameChannel seqlock. `frameChannel` is `Worker.js:148-425`; `:187-211` is
  the mode negotiation.
