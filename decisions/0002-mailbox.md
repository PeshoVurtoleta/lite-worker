# 0002 -- mailbox(): lossless cross-thread lanes over SharedArrayBuffer

- Status: accepted (M-D1 to M-D6 settled by the maintainer 2026-10-18; no open
  items in this record)
- Date: 2026-10-18
- Session: M1 (@zakkster/lite-worker 1.4.0, track M)
- Findings: M-D1 to M-D6, E1, E2, and the M1 planning gaps G1-G8:
  G1 the main -> worker direction was missing (M-02); G2 a blocking
  `Atomics.wait` stalls a worker's event loop (M-07); G3 a CAS-free SPSC lane
  needs its own must-fail controls (M-12); G4 real-thread controls fire
  probabilistically (M-12); G5 death is injected by self-exit, never
  `terminate()` timing (M-12 L5); G6 worker heaps are separate isolates
  (M-12 L9); G7 MPMC re-issue is at-least-once execution (M-10); G8 the slab
  bitmap has two writers (M-06)
- Scope: design contract only. CODE (M3 and later, any `Worker.js` edit) is
  NOT approved by this record; it needs the maintainer's explicit approval;
  E2 (M-11) passed on 2026-10-18 (Amendment A6).

## Context

`frameChannel` (`Worker.js:148-425`) is single-producer and latest-wins: a
renderer gets the newest frame and older ones are dropped by design. Every
lossless path in the package today is `postMessage`. The pool measured that
transport at ~1.1 KB/job on Node 26 and ~1.4 KB/job on Node 22
(LiteWorkerPool `research/worker-set.md` E10, disclosed at
`WorkerPool.js:397-398`). `Worker.js` contains no `Atomics.wait`,
`Atomics.notify` or `Atomics.waitAsync` anywhere.

Track M adds a lossless, bounded, allocation-free mailbox. The research is
`RESEARCH.md`; the maintainer settled the design on 2026-10-18:

- **M-D1** placement in lite-worker (M-01).
- **M-D2** SPSC lanes AND Vyukov MPMC; **M-D2a** MPMC only for a NEW opt-in
  pool pull-mode set (M-02).
- **M-D3** waitAsync feature-detected on main, per-frame drain otherwise;
  **M-D3a** caller-driven drain in a worker without waitAsync (M-07).
- **M-D4** first consumer: lite-worker-pool `createWorkerSet`, both
  directions (jobs main -> worker i, results worker i -> main).
- **M-D5** fixed records AND a slab; **M-D5a** Int32 or Float64 words per
  lane (M-03); **M-D5b** bitmap slot slab; **M-D5c** one slab per producer
  per lane (M-06).
- **M-D6** the transfer fallback keeps FULL via a credit window (M-08).
- **E1** `llms.txt:198` listed `WorkerHandle` as a runtime export; it is
  declared only in `Worker.d.ts:97`, not exported at runtime. Fixed now under CHANGELOG `[Unreleased]`; no
  docs-only release.
- **E2** the license check at the source: PASSED 2026-10-18 (M-11, A6).

This record pins the contract that follows. Every claim in it is tiered
(M-12); track M owns no measured number yet, and the numbers quoted below
carry their provenance.

## M-01 -- Placement (M-D1)

`mailbox()` lives in `Worker.js`, next to `frameChannel`. It reuses the mode
negotiation (`Worker.js:187-211`), the typed-plane handshake and the handle
lifecycle. Extraction to a separate `lite-spsc-ring` package waits for a
second, non-worker consumer (`../LiteRingBuffer/ROADMAP.md:101-109` already
names that package as the home of a SAB SPSC ring).

## M-02 -- Topology (M-D2, M-D2a, M-D4)

| Direction | Structure | Claimants (prod / cons) | Consumer |
|---|---|---|---|
| worker i -> main | SPSC lane per worker | 1 / 1 | `createWorkerSet` results, events |
| main -> worker i | SPSC lane per worker | 1 / 1 | `createWorkerSet` targeted jobs; never steals |
| main -> any free worker (N -> N pull mode) | Vyukov MPMC, one per generation | 1..N / N | NEW opt-in pool pull-mode set only (M-D2a) |

- MPMC is never the N workers -> main transport (`../Research/SUMMARY.md`
  section 5: a producer killed mid-publish wedges the queue). Pull-mode
  results come back on the per-worker SPSC lanes.
- `createWorkerSet` keeps its never-steals law (`WorkerPool.js:390-392`):
  work never moves between per-worker lanes.
- MPMC ships ONE body: Vyukov's exact protocol, CAS on both ends. A single
  producer pays one uncontended CAS; that keeps one copy of the hot bytes and
  exact credit to the published algorithm. No SPMC / MPSC special case.

## M-03 -- SPSC lane layout + typing (M-D5a)

- **Ring.** Lamport ring, positions only, no `seq` array. Empty is
  `tail === head`. Every position compare is a wrapped difference, never
  `a < b` (wrap at 2^31). CAP is a power of two below 2^31. FULL, as built in
  B3-L (2026-12-13; it was `((tail - head) | 0) === CAP`): `push` first
  tests `(TAIL - copy) >>> 0 >= CAP`, where copy is the producer's last
  stored HEAD (word 34, below). Only then does it re-read HEAD and test
  `d = (TAIL - HEAD) >>> 0` again. `d === CAP` is FULL (1); `d > CAP` means
  HEAD or TAIL is corrupt, so `push` writes nothing, retires the lane and
  returns RETIRED (4); `d < CAP` stores HEAD in the copy and goes on. The
  unsigned distance puts a negative or too-large difference above CAP, so one
  compare covers [0, CAP]. The consumer's `drain` checks the same range with
  `(TAIL - HEAD) | 0`.
- **Header (Int32 words).** Word 0: HEAD (consumer-only writes). Word 32:
  TAIL (producer line; only the producer writes it). Word 33: FBN
  (fallback count, A4 / 0003). Word 34: the producer's copy of HEAD (B3-L; a
  producer-only slot, never read by the consumer, zero in a fresh SAB). Word
  64 and up: a cold line with GEN, STATE, CAP, W, TYPE (0 = i32, 1 = f64),
  SLOTS, SLOT_BYTES. ARMED is word 72 of the cold line (B3-L; it was word 1,
  in HEAD's line). The cold line is NOT write-once: the waiting consumer writes
  ARMED each time it arms and clears it, and STATE goes to 1 on
  retirement by either side. STATE writers (B3b-1, 2026-12-13; each one is a
  retirement, and STATE never goes back to 0): on the producer, its teardown
  (`dispose()`, a nak, a constructor failure, a corrupt distance found at
  FULL, and `terminate()` on main); on the consumer, its fail-closed kill,
  `dispose()`, `terminate()` on main, and a constructor failure after it
  attached. GEN is written at construction only. The B3-L build ships
  no ARMED writer yet (the waiter is B5); the wake-up cost was measured with
  a synthetic waiter.
- **Payload** starts at byte 384 (128- and 8-aligned). Lanes that share one
  SAB use a stride rounded up to 128 B.
- **Why 128 B.** Hot words 128 B apart sit in different 128 B lines and in
  different Intel 64 B adjacent-line prefetch pairs, whatever the SAB base
  alignment (`RESEARCH.md` 4.3, 6).
- **Records** are W words of the lane's type. A Float64Array view needs a
  byte offset that is a multiple of 8; the layout guarantees it.
- **i32 lanes** store ToInt32(v), exactly as an Int32Array write does:
  fractions truncate toward zero, out-of-range values wrap mod 2^32, and
  NaN / +-Infinity store 0, all silently. The hot path does not validate; a
  NaN stored as 0 is a fail-open the caller owns (validate before `push`, or
  use an f64 lane).
- **f64 lanes** carry numbers, not bit patterns: NumericToRawBytes may
  canonicalise a NaN payload; -0 is preserved.
- **Documented contract.** The layout is published like the `frameChannel`
  LAYOUT comment (`Worker.js:213-217`). Lane L5 (M-12) drives it directly, so
  changing it is a breaking change.
- **Zero-box.** HEAD and TAIL stay in Int32Array slots, never cached in JS
  fields (`RESEARCH.md` 4.6); the producer's HEAD copy (word 34) is an
  Int32Array slot too, not a closure variable (B3-L). `full` takes a boolean,
  not the distance. Callbacks receive `(array, offset)`, never a computed
  double.

## M-04 -- FULL is a returned result

`push` reports four distinct outcomes besides success: lane FULL, slab
exhausted, slot too small, lane RETIRED. None throws on the hot path, none is
a silent drop or an unbounded buffer, none is `null`. A producer that sees
RETIRED stops (fails closed). M3 picks the encoding. RETIRED comes from
the producer's own `dispose()` and (B3-L, 2026-12-13) from a corrupt distance
found on the FULL re-read: `push` then writes nothing, retires the lane and
returns 4. B3b-1, 2026-12-13: `push` reads STATE only on the FULL path, when
the distance is exactly CAP. STATE 1 there means the consumer has ended and
takes no more records, so `push` writes nothing, retires the lane and returns 4.
A consumer that retired the lane (`dispose()`, a kill, `terminate()` on main,
a constructor failure after it attached) therefore turns the producer's FULL
into RETIRED, once the ring is full: after at most CAP more records accepted in
the SAB (test "B3b A3", both legs). If the consumer ended before the producer
handled its attaching ack, up to CAP more are accepted on the fallback first:
2 x CAP in all (run 2026-12-13, CAP 4: 8 accepted, then 4; not a gated test).
Before the ring is full `push` still returns OK.
RETIRED also comes from `terminate()` on the handle (M-09). A lane still on
the fallback has no STATE to read: if its consumer is gone, `push` stays at
FULL once the credit window is used up; no message tells the producer yet.

Sizing: `CAP >= peak rate / drain rate x safety`. `RESEARCH.md` 4.2's ~61 k
msgs/s ceiling (CAP 1024 drained once per frame at 60 Hz) is nominal
arithmetic, not a measurement.

## M-05 -- Live-view contract (W-06 parity)

The drain callback gets the lane array and a record offset. That view is
valid only inside the callback; HEAD is stored after the callback returns
(read before hand-back, `RESEARCH.md` 4.5). A slab slot named by the record
is freed by the library when the callback returns. A caller that keeps data
copies it out (a `readInto` analogue).

No "is this view still valid" helper, for the same reasons as decisions/0001
W-06: it would imply a safety the ring cannot give, and it invites the
hold-and-poll pattern the ring exists to prevent.

## M-06 -- Slab (M-D5b, M-D5c, G8)

Variable-size records use a bitmap slot slab in the
`../Research/bits-prototypes/sab-alloc.mjs` shape, which is already
two-writer: alloc claims a bit with CAS (`:19`), free clears it with
`Atomics.and` (`:43`) and re-sets the summary hint with `Atomics.or`; alloc
re-checks a word after clearing its hint so a racing free is never lost
(`:33-35`).

- **The producer is the ONLY allocator; consumers free.** Rationale:
  1. the MPMC end has N freeing consumers; a back-channel SPSC "return" lane
     would need N of them;
  2. it keeps the maintainer's prototype shape;
  3. with one allocator a CAS fails only when a free cleared a bit in that
     word since the load, so a word visited costs at most 32 failed CAS
     (expected, by argument; witnessed structurally by counting retries, not
     by timing, `RESEARCH.md` 5.3).
- **Granularity (M-D5c, settled 2026-10-18).** One slab per (producer, lane).
  Main gets one slab per main -> worker lane: a dead worker's slab retires
  with its lane, and no zombie `Atomics.and` from a browser `terminate()`
  that did not stop the thread races a slab another lane still uses.
  Rejected: one shared slab per main.
- **Slots.** Slot size is fixed per slab; one slot per record; the record
  carries slot index + length. `SLOTS >= CAP + 1` makes exhaustion
  unreachable while every record uses one slot (by construction; L4 checks).
- TLSF stays on hold. The contended-lane control (C6) applies.

## M-07 -- Wake-up (M-D3, M-D3a, G2)

**Main** never calls `Atomics.wait` (it throws on the browser main thread).
If `typeof Atomics.waitAsync === "function"`, main arms one waitAsync on TAIL
with the last-seen value; otherwise the caller drives `drain()` once per
frame. waitAsync's expected-value check makes the wake race-free only in this
order: the consumer stores ARMED (`Atomics.store`) BEFORE it calls
waitAsync, and the producer loads ARMED (`Atomics.load`) AFTER its TAIL
store, never using a value loaded before it (a read before the TAIL store
can lose the wake for a burst's last record). With sequentially consistent
Atomics, either the waiter's check sees the new TAIL or the producer sees
ARMED and notifies. ARMED only lets the producer skip `Atomics.notify`.
Since B3-L (2026-12-13) ARMED is no longer in HEAD's line. As before, `push`
loads it once per record, after the TAIL store: `Atomics.load(i32, 72)`. It
reads a line of its own (the cold line, word 72) that only the waiting
consumer writes while the lane runs; STATE shares that line and changes once,
on retirement, and GEN never changes after construction. The producer reads
HEAD's line only on the cold FULL re-read. An option forces the per-frame path
so both paths are gated.

**A worker** never blocks in `Atomics.wait`. A blocked worker stops its event
loop: `post` / `call` replies, `lw:fc:*`, `lw:canvas*`, pool `lwp:ctl`, and the
kill / respawn handshakes all stall, and a waiter whose producer died can only
be terminated. Rejected:

- a bounded-timeout wait: it blocks control traffic up to the timeout on
  every idle period, and the timeout is a guess;
- "wait only when the worker has no typed-plane traffic": every
  `defineWorker` worker has a typed plane, and the first consumer uses
  `lwp:ctl`.

So a worker uses waitAsync where present; otherwise its drain is
CALLER-DRIVEN (**M-D3a**, settled 2026-10-18): the library ships no
scheduler, and the worker's own loop (e.g. the pool's) calls `drain()`, the
way a renderer drives `read()` from its rAF. Rejected for M-D3a: a library
`setTimeout` poll; a postMessage doorbell (allocates per edge, breaks the
0 B target).

**Allocation disclosure.** waitAsync allocates its result object and a
Promise per arm (engine memory), disclosed the way the pool discloses
MessagePort (`WorkerPool.js:397-398`). Under load that is one arm per
empty -> non-empty edge, not one per message.

## M-08 -- Fallback (M-D6)

- **Modes** `"auto"` / `"shared"` / `"transfer"`, as `frameChannel`.
  Negotiation reuses the COI gate (`Worker.js:187-207`) and the post()/on()
  requirement (`:208-211`).
- **Upgrade.** The consumer starts on the fallback and upgrades only on a
  real `SharedArrayBuffer` whose byteLength, CAP, W, TYPE and GEN all match:
  the same fail-closed guard as `lw:fc:sab` (`Worker.js:327-328`,
  decisions/0001 W-10).
- **Namespace.** `lw:mb:*` is reserved and documented exactly like `lw:fc:*`
  and `lw:canvas*`: callers must not post those types.
- **Same delivery contract** on both paths: lossless, FIFO per producer, the
  M-05 live-view rule. (B3b-1, 2026-12-13: after `terminate()` on main the
  contract is the prefix rule of M-09.)
- **FULL is kept (M-D6, settled 2026-10-18):** same CAP, enforced by a credit
  window the consumer returns in one ack per drain. Rejected: an unbounded
  postMessage fallback (code tested without COOP/COEP would never see FULL).
- **Allocation.** The fallback allocates per message (E10's transport cost).
  The 0 B target covers the SAB path only.

## M-09 -- Lifecycle

Retire, never reset in place: a browser `terminate()` does not confirm that
the thread stopped, so memory a still-running thread may touch is never
reused.

- A dead or terminated side's lanes and slab are retired. The next generation
  gets a fresh SAB on the cold path, like the pool's fresh per-start buffers
  (`WorkerPool.js:600-603` in `_start`, `:595-631`).
- A producer also retires its own lane when the FULL re-read finds HEAD or
  TAIL corrupt (B3-L, 2026-12-13): STATE goes to 1, the id and the three
  listeners are freed, and `push` returns RETIRED (4); the SAB is not reused.
- Late old-generation writes land in memory nobody reads; old-gen-tagged
  messages are ignored (the pool's gen guards, `WorkerPool.js:634`, `:649`).
- Publish (the TAIL store) is the commit point; an unpublished partial write
  is invisible.
- Hook (B3b-1, 2026-12-13; it was "M3 adds a cold hook"). `terminate()` on a
  `WorkerHandle`, also when `destroy()` calls it, retires every mailbox lane
  built on that handle, every time it runs. The hidden registry
  `transport.__lwMb` is `{ producer: Map, consumer: Map }`, id -> the lane's
  retire function (null while the lane is still being constructed; such an
  entry is skipped). `terminate()` calls the producers' functions first, then
  the consumers'. No `onRecord` and no other user callback runs; the lanes'
  transport `off()` functions do, and their throws are swallowed, so the hook
  never makes `terminate()` throw (tests "B3b hook", incl. a throwing off()).
  A lane created after `terminate()` and before `spawn()` belongs to the next
  generation.
  - Producer: the function is `retire(false)`. From gate 0, -1 or 5 the lane
    goes to 4: STATE 1, views dropped, id freed, listeners removed. `push`
    returns 4 from then on, and a later `dispose()` does nothing (test
    "B3b A1", gates 0 / -1 / 5, SAB and transfer).
  - Consumer: the function is the seal. It copies TAIL, then FBN, then HEAD
    into a private header (in that order: the producer stores FBN before its
    first TAIL, so FBN first can pair an old FBN with a new TAIL and break
    the FIFO rule; tests "B3b A6b"), stores STATE 1 in the SAB, removes both
    listeners and frees the id. A sealed consumer posts no more acks. Its
    `drain()` still delivers the fallback ring, then the SAB records the copy
    shows, and nothing published later. The SAB's HEAD moves at most once more
    (the record in flight when `terminate()` ran inside `onRecord`), so a
    producer that still runs cannot overwrite what is left (tests "B3b A2",
    "B3b A2'", "B3b A6"). A `terminate()` inside `onRecord` ends that SAB
    pass after the record in flight; the next `drain()` delivers the rest.
  - Prefix rule. What a sealed lane delivers is always a prefix of what the
    producer accepted, in order. One case loses records, and it is stated
    plainly: when fewer fallback records had arrived than FBN, the missing
    ones can never arrive (the listener is gone, and `terminate()` drops what
    the worker still had in flight). The SAB records behind that gap are
    dropped (at most CAP) instead of being delivered with a hole, and the
    lane detaches: `attached` turns false and `drain()` returns 0 from then
    on. The check runs when a `drain()` first reaches the FBN comparison, so
    `attached` stays true until that call. When only fallback records were in
    flight and no SAB record waits behind them, nothing signals the loss:
    `drain()` delivers what had arrived and `attached` stays true. Evidence:
    test "B3b A9" (r = 0, 1, 3 of 3 fallback records arrived). On real
    threads the gap was shown only on a prototype build (lane D, 2026-12-13,
    node v26, one host: before the rule 200 of 200 rounds left the SAB
    records unread with `attached` true; with it `attached` was false in 200
    of 200). Review 1 ran, on the build before its last one-line fix (the rec
    listener's `sealed` check), 160 generations of spawn / terminate / respawn
    on one handle: 0 corrupt records, 0 records outside the snapshot; that run
    produced 0 gap rounds, so it shows nothing about the gap.
  - Out of scope, and not gated: `ctx.close()` in the worker; a worker that
    dies without main calling `terminate()` (it stores no STATE, so a
    producer's `push` stays at FULL; main must call `terminate()` on the
    worker's exit); a custom transport (the retire function is not exported,
    so there is no public retire call). A throwing `off()` that leaves its
    listener in place cannot reach a sealed lane: the listeners ignore every
    message once the lane is sealed.
- The pool side: retirement goes in `_down` (`WorkerPool.js:653-681`, gen bump
  `:657`) and new lanes in `_start` via `respawn` (`:994-1012`). The pool
  retires its handle's lanes through `terminate()`. That part is
  cross-package and lands in the pool's own session.
- This refines `RESEARCH.md` 4.1's "reset by its consumer": retired and
  replaced, not reset.

## M-10 -- MPMC recovery (M5, G7)

A generation is a queue SAB plus a slab SAB, retired together, never reused.
On any participant's death main:

1. seals the old generation;
2. takes back unclaimed records by claiming them itself (main is a legal
   claimant);
3. drains the published results;
4. re-issues every unsettled job it cannot prove a live worker holds;
5. moves the survivors to the new generation with an `lw:mb:gen` handshake
   (W-10 guard).

Execution is AT-LEAST-once; results reach the caller EXACTLY once. Main
settles each job id once; a later result for a settled or unknown id is
dropped and counted (`dupes`), never delivered. The M2 oracle checks
caller-visible settlements and REPORTS re-executions; raw queue counts are
not the oracle. Owner granularity (a per-claim owner column vs coarse
per-generation) is decided at M5, measured by the re-execution count.

## M-11 -- Credit + license (E2)

- **Algorithm.** The MPMC is Dmitry Vyukov's bounded MPMC queue (per-cell
  sequence number, one CAS per operation, bounded and fail-on-overflow):
  https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue
- **Prior art.** The SPSC lanes are Leslie Lamport's single-producer /
  single-consumer ring (1983). Paul Adenot's `ringbuf.js` is the reference
  SAB SPSC ring for the web.
- **License.** Simplified BSD, (c) 2010-2011 Dmitry Vyukov, as reproduced in
  the libcds and spdlog mirrors (`RESEARCH.md` sections 0 and 9).
- **E2 PASSED 2026-10-18.** The maintainer read the license at the source
  (1024cores.net) and it matches the mirror text above; see Amendment A6.
- **Notice.** If shipped code is a line-by-line translation of his listing,
  his notice goes in the source header and a README NOTICE section. Either
  way the source header, README, llms.txt and the CHANGELOG entry that
  introduce the structure name him and link his page.

## M-12 -- M2 torture design

Written in M2, before any code. Tier is DETERMINISTIC (gated in `npm test` /
`npm run torture`, `node --expose-gc test/torture.mjs`) unless a line says
otherwise.

Oracle: per-producer exactly-once, in-order `(producerId, counter)` on every
SPSC lane, both directions, Int32 and Float64. MPMC: exactly-once RESULTS per
job id at the caller (M-10), not raw queue delivery.

Lanes:

- **L1** uncontended, both directions, i32 + f64 (f64 round trip exact
  except NaN payload bits). DETERMINISTIC.
- **L2** fan-in N -> main and fan-out main -> N. DETERMINISTIC.
- **L3** wrap: positions start at `2^31 - small`. DETERMINISTIC.
- **L4** slow consumer: FULL and slab results are returned;
  accepted + FULL = attempted; exhaustion unreachable at `SLOTS >= CAP + 1`.
  DETERMINISTIC.
- **L5** (G5) death between write and publish: the test worker writes a
  payload through the documented layout (M-03) and exits itself
  (`process.exit` / `self.close()`) without storing TAIL. MPMC: CAS TAIL then
  exit; and a consumer that CASes HEAD then exits. Never `terminate()`
  timing; shipped code carries no test hooks. DETERMINISTIC.
- **L6** contended: an MPMC tiny ring (N x N) and a 32-slot slab (every slot
  in one bitmap word, `RESEARCH.md` 4.4). DETERMINISTIC.
- **L7** respawn: fresh generation, old-gen writes ignored, push after retire
  returns RETIRED, 0 silent drops. DETERMINISTIC.
  (B3b-1, 2026-12-13, checked against the built `terminate()`.) Holds at
  `terminate()` on main, in unit tests: a main producer's `push` returns 4
  and a new lane with the same id constructs ("B3b A1"); a sealed consumer
  ignores a late TAIL store, which is "old-gen writes ignored" for that side
  ("B3b A2'", "B3b A6"); a lane that lost fallback records detaches instead
  of dropping silently ("B3b A9"), the one stated loss (M-09). Still needs
  the torture tier, which this unit does not change: real worker generations
  with the tapped old SAB written after the retire, and the 4096-cycle
  retention run. Not covered by either tier: an old-generation `lw:mb:*`
  message told apart by GEN (GEN is 1 in every generation; a later unit),
  and the worker-side lanes after a worker exit without `terminate()`.
- **L8** transfer fallback under the same oracle, including FULL via the
  credit window, plus the spoof control (C8). DETERMINISTIC.
- **L9** (G6) allocation: the T6 retention gate (`maxBytesPerOp: 8`,
  `maxMajorsPerKOp: 0`, stabilize; `test/torture.mjs:568`) on EACH isolate:
  main, and every worker through an in-worker probe under the same
  `--expose-gc` process. A probe that cannot run is a FAIL, never 0.
  "0 B/message" stays the design target, labelled expected. DETERMINISTIC.
- **L10** wake-up: the per-frame and waitAsync paths each run the oracle
  (DETERMINISTIC); waitAsync counts R arms over M messages; bytes per arm are
  REPORTED; the gate is "allocations follow arms, not messages"
  (DETERMINISTIC).
- **Parity:** `frameChannel` / `post` / `call` against
  `git show HEAD:Worker.js`. DETERMINISTIC.

Controls (each must make its gate fail):

- **C1** two producers on one SPSC lane (real threads, probabilistic). Tier
  pending M2 firing rate.
- **C2** publish before write (real threads, probabilistic). Tier
  pending M2 firing rate.
- **C3** a `<` position compare in the wrap lane (single thread).
  DETERMINISTIC.
- **C4** a producer that ignores FULL (single thread). DETERMINISTIC.
- **C5** load + store instead of CAS on the MPMC claim, in L6 (real threads,
  probabilistic). Tier pending M2 firing rate. Precedent, not a firing rate:
  `RESEARCH.md` 7.2's racy control (3 producers x 500 k) delivered 228,
  with 38 violations and 1,499,772 missing (Apple M4 Pro, Node v26.8.2,
  load ~2.6-2.9, one run, PRELIMINARY).
- **C6** plain read-modify-write instead of CAS on the slab bitmap, in L6
  (real threads, probabilistic; `sab-alloc.mjs` already has a `racy` mode).
  Tier pending M2 firing rate.
- **C7** MPMC recovery without job-id dedupe: an injected duplicate result
  must double-settle. DETERMINISTIC.
- **C8** a spoofed `lw:mb:sab` handshake (plain ArrayBuffer, matching
  layout) must leave the consumer on the fallback. DETERMINISTIC.
- **C9** a drain that retains an allocation per message must fail L9.
  DETERMINISTIC.

Rule for C1 / C2 / C5 / C6 (G4): M2 records each control's firing rate over N
runs (N chosen and recorded in M2; nominal 100). A control gates in the
DETERMINISTIC tier only after it fired in N of N runs on the reference host,
with provenance (precedent: T3's `torn` control, `test/torture.mjs:394`).
Otherwise M2 either redesigns it (a scripted single-thread interleaving
against the mutant) or moves it to the STATISTICAL tier (once per release, K
rounds, a HOST verdict that exits 2).

## Consequences

- No change to any existing export, type or hot body until M3; `Worker.js`
  and `Worker.d.ts` are untouched by M1.
- A new reserved typed-message namespace, `lw:mb:*` (`lw:mb:sab`,
  `lw:mb:gen`), documented like `lw:fc:*`.
- Every claim is tiered: correctness, parity and allocation counts are
  DETERMINISTIC; throughput is STATISTICAL (M4, once per release, quiet host);
  benchmark tables and waitAsync bytes per arm are REPORTED with provenance.
  No "N times faster than postMessage" claim: `RESEARCH.md` 7.2 shows the
  ratio is host-dependent.
- Track M owns no measured number yet; the `RESEARCH.md` section 7 numbers
  quoted here carry their provenance.
- Cross-package work (pool `_start` / `_down` / `respawn` hooks, the opt-in
  pull-mode set) lands in lite-worker-pool's own sessions.
- Order: M2 (torture design, controls proven failing) -> M3 (SPSC lanes, slab,
  both wake-up paths, retire, fallback; needs approval and E2) -> M4
  (STATISTICAL gate, browser measurement, docs crediting Vyukov) -> M5 (MPMC
  and its recovery).

## Amendments (M2, 2026-10-18)

Appended in M2; the accepted text above is unchanged except the three E2
status lines (Scope, Context E2, the M-11 E2 bullet; A6). The full torture
design is decisions/0003.

- **A1.** The firing-rate measurement is M3 / M5 work, not M2: a measurement
  is a mutant build, and a mutant build is code. M3 measures C1, C2, C6 and
  C10; M5 measures C5. This overrides the M-12 rule text "M2 records each
  control's firing rate", each "Tier pending M2 firing rate", and the
  Consequences order line "M2 (torture design, controls proven failing)":
  every control is first built and shown failing in M3 (M5 for C5 and C7).
- **A2.** C1, C2, C5 and C6 each split into a scripted twin (-s, a MODEL
  writer against the real consumer, gated every run) and a real-thread twin
  (-r, gated in the DETERMINISTIC tier only after the G4 protocol shows it).
  C10 (A3) splits the same way.
- **A3.** Two controls are added to M-12. C10 (lost wake): the producer
  reuses an ARMED value read before the TAIL store, so a wake is lost and the
  stranded-waiter probe fails. C11 (silently rejected SAB): the trace M-08
  used to allow, CAP accepted then FULL forever with no nak, must fail the
  handshake predicate.
- **A4.** REJECTED is a 5th push outcome in M-04 (alongside FULL, slab
  exhausted, slot too small, RETIRED), maintainer Q2a. In M-08, a mismatched
  `lw:mb:sab` gets an `lw:mb:nak` reply; in "shared" mode every later push
  returns REJECTED, in "auto" mode delivery stays lossless on the fallback
  (mode "transfer", never REJECTED). `lw:mb:nak` and `lw:mb:ack` join the
  reserved `lw:mb:*` namespace. Pre-verdict pushes use the fallback until the
  consumer's ack, then switch to the SAB; nothing is re-sent (maintainer
  Q2b).
- **A5.** The M2 torture design (lanes, injector, probe, controls, protocol)
  is decisions/0003-mailbox-torture.md, Status: proposed.
- **A6.** E2 passed 2026-10-18. The maintainer read the license at the
  source (1024cores.net) and pasted it: Simplified (2-clause) BSD, Copyright
  (c) 2010-2011 Dmitry Vyukov, with the FreeBSD-style "views and conclusions"
  sentence. It matches the libcds / spdlog mirror text in `RESEARCH.md`. The
  remaining M3 gate is the maintainer's explicit approval only.

## Amendment B3-L (2026-12-13)

B3-L changes `push`'s FULL check and moves ARMED. It does not change the
public surface, the push codes, the stride or the payload offset. The accepted
text above is edited only where it became false (M-03, M-04, M-07, M-09);
each edit is marked B3-L. The maintainer ruled Q1-Q4 on 2026-12-12 (L1-plan).

- **B3-L-Q1. ARMED sits in the cold line, word 72.** Reason: with
  ARMED in HEAD's line, the ARMED load after each TAIL store pulled the
  consumer's line on every record, even with HEAD cached; with ARMED
  elsewhere, push touches HEAD only on the cold re-read, and no size,
  offset or header view moves. Lost: (b) ARMED in a line of its own (96,
  payload at byte 512, 128-word header views): same speed within noise in L0,
  and it moves every size and the test strides.
- **B3-L-Q2. The producer keeps a copy of HEAD at word 34.** Reason: the
  copy needs no second array and tests can see and seed it. Lost: (b) a
  private `Int32Array(1)`; (c) a closure variable, which buys nothing in L0
  and risks a boxed double on every write (zero-box law).
- **B3-L-Q3. The re-check is guarded; out of range retires the lane.**
  Reason: against the copy, a bare `=== cap` overwrites an unread record when
  the copy lags by more than CAP (L0, a lane seeded at 2^31 - 4); against HEAD
  it does so when a position is corrupt (test B3-L A4). `drain` already fails
  closed on the same range. Lost: (b)
  guarded, refuse only: returns FULL forever, which looks like a slow
  consumer; (c) bare `=== cap`. Limit: `push` checks HEAD only when
  it re-reads it, at most CAP pushes after HEAD goes wrong; until then nothing
  unread is overwritten, because the copy is an older true HEAD. If HEAD is
  outside [TAIL - CAP, TAIL] at that re-read, the lane retires. If it is
  inside, it is not noticed, even if it was outside when it went wrong (TAIL
  can catch up with a HEAD that is ahead). A wrong TAIL that still shows room
  is not noticed either. In both cases unread records can be overwritten.
- **B3-L-Q4. The sleeping consumer was probed before the code.** Reason: L0
  saturated the producer, so a consumer that mostly sleeps was unmeasured.
  Lost: (b) measure before the commit only; (c) a stated limit, measured
  later (no limit is accepted from prose).
- **Measured (REPORTED, one run, K = 9, node v26.8.2, Apple M4 Pro,
  2026-12-12, host quiet at the start).** L0 timed candidate
  bodies, none of them the one that landed: ns per record, median ratio to
  the old build .40 to .72 over the six non-closure variants in the six spin
  cells; four of the six (bare `=== cap`) fail the seeded-wrap check
  (`.handoff/b3l/l0/RESULT.md`). Q4 timed the body that landed (`spec`), new /
  old build: spin, ns per record, .49 (M>W) and .52 (W>M); push() median in
  the five valid sleeping cells (paced M>W, paced200 M>W and W>M, first
  record of a burst M>W and W>M) 1.00 in four and .92 in one (burst first,
  W>M); the worst round is 1.18 (paced200 M>W, spread [1.00, 1.18])
  (`.handoff/b3l/q4/RESULT.md`; the clock ticks 41.67 ns, about 10% of a
  push). Limits: a synthetic waiter, the i32 lane with W 4 only in Q4, paced
  worker -> main at 50 us is not valid (80.8% of records followed a sleep, 70.4%
  at the worst), no browser. These numbers gate nothing.
- **Anchors** (0003 "M3 decisions"): A_FULL, A_WRAP, A_ARMED change text, and
  A_CACHE is new. C3c (0003) is the control for the cached check.
- **A3 unchanged.** C10 still means a producer that uses an ARMED value read
  before the TAIL store. Only the old reading, "reuses the value read with
  HEAD", is gone, because ARMED is no longer in HEAD's line.

## Amendment B3b-1 (2026-12-13)

B3b-1 adds the `terminate()` retire hook, sealed consumers and the STATE read
on the FULL path. The body of `push()` is unchanged (the STATE read is in its
cold helper); no layout word and no message field changes. The accepted text
above is edited only where it became false (M-03, M-04, M-08, M-09) or where L7
was checked; each edit is marked B3b-1. The decision text for the hook, the
seal and the prefix rule is in M-09; the tests that gate it and the read-order
and swap notes are in decisions/0003 (B3b-1 note).
