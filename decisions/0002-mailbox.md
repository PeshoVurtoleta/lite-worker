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

`frameChannel` (`makeFrameChannel` in `Worker.js`) is single-producer and latest-wins: a
renderer gets the newest frame and older ones are dropped by design. Every
lossless path in the package today is `postMessage`. The pool measured that
transport at ~1.1 KB/job on Node 26 and ~1.4 KB/job on Node 22
(LiteWorkerPool `research/worker-set.md` E10, disclosed at
`WorkerPool.js:397-398`). `Worker.js` contains no `Atomics.wait`,
`Atomics.notify` or `Atomics.waitAsync` anywhere. (True on 2026-10-18. Since M3 the lane
is a lossless path in shared memory; its notify came with B1, waitAsync with
B5b; there is still no `Atomics.wait`.)

Track M adds a lossless, bounded, allocation-free mailbox. The research is
`RESEARCH.md`; the maintainer settled the design on 2026-10-18:

- **M-D1** placement in lite-worker (M-01).
- **M-D2** SPSC lanes AND Vyukov MPMC; **M-D2a** MPMC only for a NEW opt-in
  pool pull-mode set (M-02).
  (2026-12-25, Amendment M5: `mpmc()` is a public export; the pool set is its first planned
  consumer.)
- **M-D3** waitAsync feature-detected on main, per-frame drain otherwise;
  **M-D3a** caller-driven drain in a worker without waitAsync (M-07).
- **M-D4** first consumer: lite-worker-pool `createWorkerSet`, both
  directions (jobs main -> worker i, results worker i -> main).
- **M-D5** fixed records AND a slab; **M-D5a** Int32 or Float64 words per
  lane (M-03); **M-D5b** bitmap slot slab; **M-D5c** one slab per producer
  per lane (M-06).
  Amended 2026-12-15 (B5a, wave 4; Q-S1, ruled 2026-12-13): an SPSC lane has no bitmap.
  The slot of a record is its ring position. M5 (MPMC) decides about a bitmap on its own.
  (2026-12-25, Amendment M5: decided, no bitmap and no slab.)
- **M-D6** the transfer fallback keeps FULL via a credit window (M-08).
- **E1** the `Worker.js` line of `llms.txt` listed `WorkerHandle` as a runtime export; it is
  declared only in `Worker.d.ts`, not exported at runtime. Fixed now under CHANGELOG `[Unreleased]`; no
  docs-only release.
- **E2** the license check at the source: PASSED 2026-10-18 (M-11, A6).

This record pins the contract that follows. Every claim in it is tiered
(M-12); track M owns no measured number yet, and the numbers quoted below
carry their provenance.

## M-01 -- Placement (M-D1)

`mailbox()` lives in `Worker.js`, next to `frameChannel`. It reuses the mode
negotiation (`coi`, `canShare` and `canTalk` in `makeFrameChannel`), the typed-plane handshake and the handle
lifecycle. Extraction to a separate `lite-spsc-ring` package waits for a
second, non-worker consumer (`../LiteRingBuffer/ROADMAP.md`, Rejected, "worker mode", already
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
- (2026-12-25, Amendment M5: the "Consumer" cell and "1..N" producers of the MPMC row are
  superseded: `mpmc()` is a public export, and main is its only pusher.)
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
  (2026-12-29, F39: when both ends can, positions wrap at 2^30, so 2^30 - 1 is
  followed by 0. Beside an end up to 1.7.0 they are Int32 and wrap at 2^32
  (2^31 - 1 is followed by -2^31). Word 71 settles which. The distance is
  `(TAIL - HEAD) & pmask`, or-ed with the bits of either word that no position
  has (`& ~pmask`), so a word out of range is never in [0, CAP]. LEDGER B51.)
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
  (`dispose()`, a nak, B3b-2: a bye that ends the lane, a constructor failure, a corrupt distance found at
  FULL, and `terminate()` on main); on the consumer, its fail-closed kill,
  `dispose()`, `terminate()` on main, a constructor failure after it
  attached, and (PR-1, 2026-12-13) letting go of the SAB to serve a newer
  producer. GEN is written at construction only. (PR-1, 2026-12-13: GEN is
  the producer's generation, a positive Int32. It counts the producers that
  have ended on the transport, plus one; see Amendment PR-1.) The B3-L build
  ships no ARMED writer yet (the waiter is B5); the wake-up cost was measured
  with a synthetic waiter. (B5b, 2026-12-15: `watch()` writes ARMED, M-07 and
  Amendment B5b.)
  (2026-12-29, F39: word 71, WRAP, is new. Bit 0: the producer can wrap at
  2^30, stored at construction. Bit 1: so can the consumer that attached; it
  stores 3 after its views exist and before its ack, and the producer reads it
  when it attaches. 3: wrap at 2^30. Else wrap at 2^32 (2^31 - 1 is followed
  by -2^31): an end up to 1.7.0 does not know this word. It is settled once
  per SAB, before the first TAIL store.)
  (2026-12-29, Q-F39-1, a limit, ruled "Accept, document it (Recommended)":
  the thread of a consumer that attached dies, and a consumer of another
  release then attaches to the same SAB. Four orders: the ack never sent; the
  ack overtaken by the next consumer's hello, new release then old; the same,
  old then new; the ack handled, with a repeated offer still on its way, new
  then old or old then new. The two ends then
  wrap at different places. The lane ends loudly at 2^30 (STATE 1, bye, `push`
  returns RETIRED) and at most CAP accepted records are not delivered. It
  needs a transport of the user's own that outlives the consumer. The question
  of that ruling said "before the producer has handled its ack", which leaves
  the fourth order out; the audit of 1.7.1 found it. Asked 2026-12-30: "Does
  ruling Q-F39-1 stand with the wider wording?" Ruled 2026-12-30: "Yes". A
  corrupt word 71 can split the two ends in the same way.)
- **Slab lane (B5a, 2026-12-15).** `layout.slotWords` makes a slab lane. W (word 67) is the caller's
  `words` + 1: the last element of a ring record is the payload length in elements. SLOTS (word 69) is
  CAP and SLOT_BYTES (word 70) is exactly slotWords x element size, not rounded, so two ends with
  different `slotWords` never match. On a fixed lane both are 0. The slab starts at the end of the
  fixed lane's stride (payload end + its 128 B gap); slot s is at slab + s x slotWords x elt, and the
  region is rounded up to 128 B and followed by a 128 B gap. Ring payload and slab together are at
  most 2^30 bytes (the ring alone is limited as before). The decision text for the layout is
  decisions/0003 D2, D3.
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
  LAYOUT comment ("Shared-memory layout" in `makeFrameChannel`). Lane L5 (M-12) drives it directly, so
  changing it is a breaking change.
- **Zero-box.** HEAD and TAIL stay in Int32Array slots, never cached in JS
  fields (`RESEARCH.md` 4.6); the producer's HEAD copy (word 34) is an
  Int32Array slot too, not a closure variable (B3-L). `full` takes a boolean,
  not the distance. Callbacks receive `(array, offset)`, never a computed
  double.
  (2026-12-29, F39: `full()` takes the distance now, not a boolean: it answers
  FULL when the distance is CAP and STATE is 0, else it retires the lane. The
  distance is below 2^30 on a lane that wraps there, unless a word is corrupt.)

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
Before the ring is full `push` still returns OK, until the consumer's
`lw:mb:bye` arrives (B3b-2).
RETIRED also comes from `terminate()` on the handle (M-09). A lane still on
the fallback has no STATE to read: if its consumer is gone, `push` stays at
FULL once the credit window is used up. B3b-2, 2026-12-13: the consumer's end is
now told by `lw:mb:bye`, so the producer no longer waits for ever for a consumer
that called `dispose()` (Amendment B3b-2); a consumer that dies without it still
tells nobody.
PR-1, 2026-12-13: a consumer that has failed closed does answer a LATER
producer with `lw:mb:nak` why 7, and that producer's `push` returns RETIRED at
once. Since B3b-2 it also posts a `lw:mb:bye` to the producer it was serving,
unless a later producer's offer waits.

B5a, 2026-12-15 (Q-S1): on an SPSC slab lane code 2 (SLAB_EXHAUSTED) is reserved and never
returned: the slot of position p is free whenever the FULL check passes. Code 3 (SLOT_TOO_SMALL)
is returned by `pushSlab()` for a length that is not an integer in 0 .. slotWords; nothing is
written. The length is tested after the lane's gate (a retired lane still answers 4) and BEFORE
FULL, so a bad length on a full lane gives 3. Test "A3:" in test/mailbox-slab.test.js.

Sizing: `CAP >= peak rate / drain rate x safety`. `RESEARCH.md` 4.2's ~61 k
msgs/s ceiling (CAP 1024 drained once per frame at 60 Hz) is nominal
arithmetic, not a measurement.

## M-05 -- Live-view contract (W-06 parity)

The drain callback gets the lane array and a record offset. That view is
valid only inside the callback; HEAD is stored after the callback returns
(read before hand-back, `RESEARCH.md` 4.5). A slab slot belongs to the record's
ring position (B5a, 2026-12-15). Storing HEAD after the callback frees the record and its slot
together; on a slab lane both views the callback gets (the slab and the ring) are valid only
inside it. A caller that keeps data copies it out (a `readInto` analogue).

No "is this view still valid" helper, for the same reasons as decisions/0001
W-06: it would imply a safety the ring cannot give, and it invites the
hold-and-poll pattern the ring exists to prevent.

## M-06 -- Slab (M-D5b, M-D5c, G8)

Amended 2026-12-15 (B5a, Q-S1 of 2026-12-13). Records of variable size use one slot per ring
position: slot = position & (CAP - 1), SLOTS = CAP. On an SPSC lane slots are freed in the order they
were filled, so HEAD already says which are free. There is no bitmap, no search and no atomic beyond
those of a fixed lane. `pushSlab()` copies the payload, then publishes: a source that throws during
the copy leaves the lane as it was. The consumer checks only the length; a length outside
0 .. slotWords fails the lane closed with no callback for that record, and HEAD stays on it. On the
fallback a slab record is one typed array of words + length elements (decisions/0003 D2 note, the
`lw:mb:rec` row below). "The producer is the only allocator" and "one slab per (producer, lane)"
(M-D5c) stand.

The earlier design is superseded for SPSC lanes: a bitmap slot slab in the
`../Research/bits-prototypes/sab-alloc.mjs` shape (alloc claims a bit with CAS, free clears it with
`Atomics.and`), claim before copy, SLOTS >= CAP + 1. LEDGER A2 and A12 hold the evidence. It stays
the design question for M5, where N consumers free: the producer is the only allocator, a back-channel
SPSC "return" lane would need N of them, and a CAS fails only when a free cleared a bit in that word
since the load.

(2026-12-25, Amendment M5: that question is closed. The payload of `mpmc()` lies in its job
table: no bitmap, no slab.)

- **Granularity (M-D5c, settled 2026-10-18).** One slab per (producer, lane).
  Main gets one slab per main -> worker lane: a dead worker's slab retires
  with its lane, and no zombie `Atomics.and` from a browser `terminate()`
  that did not stop the thread races a slab another lane still uses.
  Rejected: one shared slab per main.
- **Slots.** (Replaced 2026-12-15, B5a.) Slot size is fixed per slab: `slotWords` elements, exactly.
  One slot per ring position, so exhaustion cannot happen while FULL is checked first (code 2 is
  reserved). SPSC only; M5 decides about a bitmap.
  (2026-12-25, Amendment M5: M5 decided: none.)
- TLSF stays on hold. The contended-lane control (C6) applies to M5; its SPSC part is void (M-12 C6).
  (2026-12-25, Amendment M5: C6 is void for M5 too: there is no bitmap.)

## M-07 -- Wake-up (M-D3, M-D3a, G2)

**Main** never calls `Atomics.wait` (it throws on the browser main thread).
Corrected 2026-12-15 (B5b, as built): `watch()` on the consumer, on main or in
a worker, queues a pass, a microtask later, that runs `drain()` and then arms
one waitAsync on TAIL, with the value of HEAD and no timeout. Where waitAsync is
missing, or with the option `wake: "manual"`, `watch()` returns false and the
caller drives `drain()` once per frame. The wake is race-free only in this order: the consumer stores ARMED
(`Atomics.store`), loads TAIL, calls waitAsync, and only THEN loads STATE; the
producer loads ARMED (`Atomics.load`) AFTER its TAIL store, never using a value
loaded before it (a read before the TAIL store can lose the wake for a burst's
last record). With sequentially consistent Atomics, either the waiter's check
sees the new TAIL or the producer sees ARMED and notifies. ARMED only lets the
producer skip `Atomics.notify`. STATE comes last because a producer that ends
does not move TAIL, so waitAsync's value check cannot see it (LEDGER A3); if
STATE is 1 the consumer ends its own wait.
Since B3-L (2026-12-13) ARMED is no longer in HEAD's line. As before, `push`
loads it once per record, after the TAIL store: `Atomics.load(i32, 72)`. It
reads a line of its own (the cold line, word 72) that only the waiting
consumer writes while the lane runs; STATE shares that line and changes once,
on retirement, and GEN never changes after construction. The producer reads
HEAD's line only on the cold FULL re-read. The option `wake: "manual"` forces
the per-frame path, so both paths can be gated.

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
empty -> non-empty edge, not one per message. (B5b, 2026-12-15: plus the first
arm, by `watch()` itself, and the extra waits of `rewait()` when records came
while it was arming. Bursts that are each waited out: 50 bursts give 51
waitAsync calls at 1, 10 and 1000 records per burst, test "B5b A3".)

## M-08 -- Fallback (M-D6)

- **Modes** `"auto"` / `"shared"` / `"transfer"`, as `frameChannel`.
  Negotiation reuses the COI gate (`coi` and `canShare` in `makeFrameChannel`)
  and the post()/on() requirement (`canTalk` there).
- **Upgrade.** The consumer starts on the fallback and upgrades only on a
  real `SharedArrayBuffer` whose byteLength, CAP, W, TYPE and GEN all match:
  the same fail-closed guard as `lw:fc:sab` (`m.sab instanceof SharedArrayBuffer`,
  decisions/0001 W-10). PR-1, 2026-12-13: GEN matches only if `msg.gen` is a
  positive Int32 and equals the SAB word. The verdict is given once per
  generation, not once per consumer; a newer producer on the same id is
  served again (Amendment PR-1).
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
  TAIL corrupt (B3-L, 2026-12-13): STATE goes to 1, the id and the
  listeners (three then, four since B3b-2) are freed, and `push` returns RETIRED (4); the SAB is not reused.
  PR-1, 2026-12-13: every producer that ends (its `dispose()`, a nak why 7,
  a corrupt distance or a retired consumer found at FULL, `terminate()`, a
  constructor that threw; B3b-2: a `lw:mb:bye` once it has attached or
  sent a record) also moves the transport's generation counter on by one. A nak why 1 to 6 does not end the producer: it drops the SAB only.
- Late old-generation writes land in memory nobody reads; old-gen-tagged
  messages are ignored (the pool's gen guards, `WorkerPool.js:634`, `:649`).
- Publish (the TAIL store) is the commit point; an unpublished partial write
  is invisible.
- Hook (B3b-1, 2026-12-13; it was "M3 adds a cold hook"). `terminate()` on a
  `WorkerHandle`, also when `destroy()` calls it, retires every mailbox lane
  built on that handle, every time it runs. The hidden registry
  `transport.__lwMb` is `{ producer: Map, consumer: Map, gen }` (PR-1,
  2026-12-13: `gen` is new, see Amendment PR-1), id -> the lane's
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
  - Out of scope, not handled by the engine: `ctx.close()` in the worker (not
    gated); a worker that dies without main calling `terminate()` (it stores no
    STATE and posts no bye, so a producer's `push` stays at FULL; main must call
    `terminate()` on the worker's exit; tier M5 L5R (decisions/0003 T-03,
    Reverse direction) pins the FULL before terminate() and the RETIRED after it.
    B3b-2: a worker that calls `dispose()` first posts its bye, and a real worker
    that then calls `self.close()` still delivers it, see Amendment B3b-2); a
    custom transport (not gated: the retire function is not exported, so there is
    no public retire call). A throwing `off()` that leaves its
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

(2026-12-25, Amendment M5: the generation is ONE SAB; step 3 is the caller's, before
`terminate()`; the handshake is `lw:mq:gen`, not `lw:mb:gen`. Owner granularity is decided: one
OWNER word per job, set per claim. See the amendment.)

## M-11 -- Credit + license (E2)

- **Algorithm.** The MPMC is Dmitry Vyukov's bounded MPMC queue (per-cell
  sequence number, one CAS per operation, bounded and fail-on-overflow):
  https://web.archive.org/web/20251123100121/https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue
  (archived copy; the site itself has lapsed, 2026-12-22)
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
  (2026-12-25, Amendment M5: the notice is in the source header of `Worker.js`.)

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
  (2026-12-29, F39: at both edges, `2^31 - 4` on a lane kept on 32-bit
  positions and `2^30 - 4` on a lane of two new ends.)
- **L4** slow consumer: FULL and slab results are returned;
  accepted + FULL = attempted; exhaustion unreachable at `SLOTS >= CAP + 1`.
  DETERMINISTIC. (SPSC part changed by B5a, 2026-12-15, see 0003 T-02. The slab lane's
  L4 is built since: L4s in tier M4, B6a, 2026-12-15.)
- **L5** (G5) death between write and publish: the test worker writes a
  payload through the documented layout (M-03) and exits itself
  (`process.exit` / `self.close()`) without storing TAIL. MPMC: CAS TAIL then
  exit; and a consumer that CASes HEAD then exits. Never `terminate()`
  timing; shipped code carries no test hooks. DETERMINISTIC.
- **L6** contended: an MPMC tiny ring (N x N) and a 32-slot slab (every slot
  in one bitmap word, `RESEARCH.md` 4.4). DETERMINISTIC.
  (2026-12-25, Amendment M5: the MPMC ring has one pusher, main, so it is 1 x N; there is no
  MPMC slab. Tier M11, `test/torture/mq-race.mjs`.)
  (SPSC part changed by B5a, 2026-12-15, see 0003 T-02. The slab lane's
  L6 is built since: tier M6, B6a, 2026-12-15.)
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
  retention run. Not covered by either tier: the worker-side lanes after a
  worker exit without `terminate()`. PR-1, 2026-12-13: an old-generation
  offer, ack or nak is now told apart by GEN, which is no longer 1 in every
  generation; an `lw:mb:rec` is not (its gen is not compared). A consumer
  ignores an offer at or below the generation it has answered, and a producer
  takes an ack or nak only with its own gen. Unit
  tests "PR-1 A1" to "PR-1 A19" hold this; the torture tier still does not.
  (2026-12-15: the L7 tier is built, M7 in test/torture/mailbox-respawn.mjs, real
  generations and the 4096-cycle retention included; decisions/0003 T-02.)
- **L8** transfer fallback under the same oracle, including FULL via the
  credit window, plus the spoof control (C8). DETERMINISTIC.
- **L9** (G6) allocation: the T6 retention gate (`maxBytesPerOp: 8`,
  stabilize; `t6Run()` in `test/torture.mjs`; `maxMajorsPerKOp: 0` stood here too and is out
  since 2026-12-25, it could not fail: LEDGER C35) on EACH isolate:
  main, and every worker through an in-worker probe under the same
  `--expose-gc` process. A probe that cannot run is a FAIL, never 0.
  "0 B/message" stays the design target, labelled expected. DETERMINISTIC.
- **L10** wake-up: the per-frame and waitAsync paths each run the oracle
  (DETERMINISTIC); waitAsync counts R arms over M messages; bytes per arm are
  REPORTED; the gate is "allocations follow arms, not messages"
  (DETERMINISTIC). (B5b, 2026-12-15: R bursts give R + 1 waitAsync calls, the
  first is `watch()` itself; decisions/0003 T-02 L10. The tier lane is built: M10,
  033870d, 2026-12-15.)
- **Parity:** `frameChannel` / `post` / `call` against
  `git show HEAD:Worker.js`. DETERMINISTIC.

Controls (each must make its gate fail):

- **C1** two producers on one SPSC lane (real threads, probabilistic). Tier
  pending M2 firing rate.
- **C2** publish before write (real threads, probabilistic). Tier
  pending M2 firing rate.
- **C3** a `<` position compare in the wrap lane (single thread).
  DETERMINISTIC.
  (2026-12-29, F39: at both edges, as L3.)
- **C4** a producer that ignores FULL (single thread). DETERMINISTIC.
- **C5** load + store instead of CAS on the MPMC claim, in L6 (real threads,
  probabilistic). Tier pending M2 firing rate. Precedent, not a firing rate:
  `RESEARCH.md` 7.2's racy control (3 producers x 500 k) delivered 228,
  with 38 violations and 1,499,772 missing (Apple M4 Pro, Node v26.8.2,
  load ~2.6-2.9, one run, PRELIMINARY).
  (2026-12-25, Amendment M5: gated today by a scripted order, `claimLoadStore` in tier M11; the
  firing rate of a real-thread C5 is in decisions/0003 T-06, REPORTED.)
- **C6** plain read-modify-write instead of CAS on the slab bitmap, in L6
  (real threads, probabilistic; `sab-alloc.mjs` already has a `racy` mode).
  Tier pending M2 firing rate. (SPSC part changed by B5a, 2026-12-15, see 0003 T-02: void for a
  slab lane, kept for M5.)
  (2026-12-25, Amendment M5: void for M5 too: `mpmc()` has no bitmap.)
- **C7** MPMC recovery without job-id dedupe: an injected duplicate result
  must double-settle. DETERMINISTIC.
  (2026-12-25, Amendment M5: gated by `noDedupe` in tier M12, `test/torture/mq-script.mjs`.)
- **C8** a spoofed `lw:mb:sab` handshake (plain ArrayBuffer, matching
  layout) must leave the consumer on the fallback. DETERMINISTIC.
- **C9** a drain that retains an allocation per message must fail L9.
  DETERMINISTIC.

Rule for C1 / C2 / C5 / C6 (G4): M2 records each control's firing rate over N
runs (N chosen and recorded in M2; nominal 100). A control gates in the
DETERMINISTIC tier only after it fired in N of N runs on the reference host,
with provenance (precedent: T3's `torn` control, `t3()` in `test/torture.mjs`).
Otherwise M2 either redesigns it (a scripted single-thread interleaving
against the mutant) or moves it to the STATISTICAL tier (once per release, K
rounds, a HOST verdict that exits 2).

## Consequences

- No change to any existing export, type or hot body until M3; `Worker.js`
  and `Worker.d.ts` are untouched by M1.
- A new reserved typed-message namespace, `lw:mb:*`, documented like `lw:fc:*`.
  Built and reserved: `lw:mb:sab`, `lw:mb:hello`, `lw:mb:rec`, `lw:mb:ack`,
  `lw:mb:nak`, `lw:mb:bye` (the fields are in Amendment PR-1, "Messages", and
  Amendment B3b-2). Designed, not built: `lw:mb:gen` (M-10).
  (2026-12-25, Amendment M5: `lw:mb:gen` is not built and not planned here; `mpmc()` has
  `lw:mq:gen`.)
- Every claim is tiered: correctness, parity and allocation counts are
  DETERMINISTIC; throughput is STATISTICAL (M4, once per release, quiet host)
  (2026-12-16, Q-T1: no timing gate; REPORTED only);
  benchmark tables and waitAsync bytes per arm are REPORTED with provenance.
  No "N times faster than postMessage" claim: `RESEARCH.md` 7.2 shows the
  ratio is host-dependent.
- Track M owns no measured number yet; the `RESEARCH.md` section 7 numbers
  quoted here carry their provenance.
- Cross-package work (pool `_start` / `_down` / `respawn` hooks, the opt-in
  pull-mode set) lands in lite-worker-pool's own sessions.
- Order: M2 (torture design, controls proven failing) -> M3 (SPSC lanes, slab,
  both wake-up paths, retire, fallback; needs approval and E2) -> M4
  (STATISTICAL gate (2026-12-16, Q-T1: none, REPORTED only), browser measurement, docs crediting Vyukov) -> M5 (MPMC
  and its recovery). (2026-12-15, ruled by the maintainer: the credit to Vyukov
  moves from M4 to M5, with his queue; the SPSC text credits Lamport.)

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
  Q2b). (F5 / F8, 2026-12-13: an ack that comes inside the producer's own
  fallback `post()` takes effect when that `post()` ends.)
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
  (2026-12-29, F39: the seeded-wrap case exists at 2^30 too. There the range
  also refuses a HEAD or TAIL that is no position of the lane, and an offer
  that arrives inside a pass over the SAB always waits, so `pmask` cannot
  change under a running drain() loop.)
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

## Amendment PR-1 (2026-12-13)

PR-1 lets a new producer take over a live consumer, and repairs two lost
messages. It changes only the handshake, the registry and the teardown. The
body of `push()` and the loops of `drain()` are unchanged. The accepted text
above is edited only where it became false (M-03, M-04, M-08, M-09, L7); each
edit is marked PR-1. The tests that gate it are in decisions/0003 (PR-1 note).

### Messages

Every message is one of these. The fields are exactly these. (B3b-2 adds
`lw:mb:bye { id, gen }`, see that amendment.)

| Type | From | Fields |
|---|---|---|
| `lw:mb:sab` | producer | `{ id, gen, sab }` the offer; `sab` is null on a producer without one |
| `lw:mb:hello` | consumer | `{ id }` at construction |
| `lw:mb:ack` | consumer | `{ id, gen, delivered, attached }` |
| `lw:mb:nak` | consumer | `{ id, gen, why }` |
| `lw:mb:rec` | producer | `{ id, gen, v }` one fallback record; `gen` is new. A slab lane (B5a, 2026-12-15) sends `{ id, gen, w, s, r }` instead: `w` = words, `s` = slotWords, `r` = one typed array of the lane's type with words + length elements (the fixed words, then the payload) |

- `gen` in `ack` and `nak` is the generation being answered. A producer takes
  an ack or nak only with its own `gen`. Any other is ignored.
- `gen` in `rec` lets a consumer that was made late learn the generation of
  the records it already holds. A `rec` whose `gen` differs from the one the
  consumer knows is not checked: a FIFO transport cannot produce one. (F5 / F8,
  2026-12-13: it can, when a producer is replaced inside its own fallback
  `post()` before that `post()` sends; open, see that amendment.)
- `rec` of each lane kind has its own field (`v` fixed, `r` slab, B5a): a consumer takes only its own
  kind, and a slab record whose `w` or `s` differs from the consumer's, or whose `r` is shorter than
  words or longer than words + slotWords, fails it closed (tests "A2 fallback" and "A6" in test/mailbox-slab.test.js).
- `why`: 1 byteLength, SLOTS or SLOT_BYTES; 2 CAP; 3 W; 4 TYPE; 5 GEN, or an
  offer that carries no valid generation; 6 not a SharedArrayBuffer here;
  7 the consumer has failed closed.

### GEN

- GEN is the generation of a producer: 1 plus the number of producers that
  have ENDED on this transport. It is kept in the hidden registry
  (`transport.__lwMb.gen`). Every lane has generation 1 until one ends. Each
  new producer takes the current number, so on one id a later producer always
  carries a higher one. A producer that ends moves it on, and so does a
  constructor whose on() or post() threw.
- A GEN is valid when `msg.gen` is a positive Int32 AND equals the SAB word
  (word 64). An offer with `msg.gen` of 0, -1, 1.5, "1", undefined or 2^31 is
  refused with why 5, and nothing else changes in the consumer. A word that
  differs from `msg.gen` is refused with why 5 too. Generation 2 with word 2
  is valid.
- After 2^31 - 1 producers have ended on one transport, the counter leaves
  the positive Int32 range. The next offer then fails the test above and is
  refused with why 5. Run with the counter set by hand (2026-12-13, CAP 4):
  2^31 - 1 still works; at 2^31 a "shared" producer ends REJECTED, and an
  "auto" or "transfer" one has 4 records accepted and delivered, then stays
  at FULL for good.
- Limit, accepted by the maintainer: a second transport object over the same
  channel starts again at 1 and is not told apart from the first, as the id
  registry already is not. Use one transport object per channel, or other ids.
  The run is in decisions/0003 (PR-1 note).

### Verdict per generation

- The consumer answers each generation once. It keeps `cg`, the generation it
  serves, and `sg`, the highest generation it has answered or parked. An offer
  at or below `sg` is ignored (a re-offer, or an older producer). `vd` on a
  consumer now means "closed to offers" only: `dispose()`, `terminate()` on
  the handle and a failed construction set it. A verdict and a kill do not.
- An offer for the generation it already serves is answered at once. A NEWER
  generation is adopted: the consumer waits until every record of the producer
  before it is delivered (a record in flight counts), then restarts its
  counts from 0, retires the old SAB (STATE 1) and answers the new offer. If
  another offer arrives meanwhile, the latest one wins. A drain() that ends
  re-checks the parked offer, so an offer that came inside `onRecord` is
  answered by the drain that delivers the last record.
- An adopted producer gets `delivered` 0. The old producer's records are not
  counted for the new one.
- `mode` and `attached` on the consumer follow the last answer, so a lane can
  go from "transfer" to "shared".
  W6C-4, 2026-12-15: `mode` also turns to "transfer" at a fallback record taken while not attached.
- A consumer that failed closed ignores an invalid generation and answers
  generation 1 with nothing. It answers every later generation once with nak
  why 7, also an offer that was parked when it died. The producer retires on
  why 7 at once: `push` returns RETIRED (4). This holds whatever the mode,
  and also after that producer had its verdict. One exception: a "shared"
  producer that was already refused ignores why 7 and stays REJECTED (5).

### Credit

- `hello` opens the window for generation 1 only. A later producer may share
  its consumer with an earlier one, whose records can still fill the
  fallback ring. A producer of generation 2 or more waits for the ack or nak
  with its own gen. Opened, the window is CAP, as before. B3b-2: "once" is
  now "once between byes". A `lw:mb:bye` closes the window of a producer that
  is still on the fallback and has sent nothing, and the next `hello` opens it again, also for a producer of
  generation 2 or more that had its answer (Amendment B3b-2, "Credit").
- A consumer that is made after the producer had its answer gets no offer.
  It learns the generation from the first `rec` and acks with it.
- A lost answer is repeated (see "Two lost messages" for the offer side).
  The consumer marks the answer unsent before it posts it. If that post()
  throws, the next drain() posts an ack for this generation, also with an
  empty ring. After a lost attaching ack a generation-1 lane now attaches
  through the next idle drain(); before, it stayed on the fallback.
- F5 / F8, 2026-12-13: a fallback record spends its credit and is counted in
  FBN BEFORE its post(), and a post() that throws undoes both. Until then both
  were done after post() returned (Amendment F5 / F8).

### Producer replacement (maintainer rulings, 2026-12-13)

The maintainer ruled three points. Each one names what it lost to.

1. A replacement takes over losslessly. `push` returns FULL until the consumer
   has drained the old producer's records; nothing is lost. Lost: refusing
   the new producer with RETIRED until the consumer is made again. That saved
   about 70 tokens (an estimate), but it still needed the generation number
   and the permanent offer listener.
2. The consumer tells producers apart by a counter in GEN, not a random
   number. Lost: a random number per producer. It would also cover two
   transport objects over one channel, but it gives up the order of old and
   new, and it breaks the literal GEN values the unit tests and the torture
   tier rely on.
3. A consumer that is dead answers a replacement with RETIRED at once
   (nak why 7). Lost: leaving the replacement at FULL until the `bye` of
   B3b-2 (built since: its gen is the consumer's own or 0, and the producer
   takes both, Amendment B3b-2), which would then need a wider bye: the bye is posted once, when
   the consumer dies, before the new producer exists.

### Two lost messages (PR-1, repaired in the same unit)

- A re-offer whose post() threw. A hello makes the producer offer again. If
  that post() throws, no answer will ever come, and the window never opens.
  The producer now records the debt (cleared before the post, so a hello
  delivered inside that post whose own repeat throws sets it again). While the
  window has NEVER been opened, `push` repeats the offer first. That repeat
  can throw the transport's error. It accepts nothing, and returns FULL when
  it goes out. The test is "never opened", not "no verdict": at generation 1
  the window is open from the hello, and a repeat after records went over
  the fallback would let a remounted consumer attach with FBN = CAP against 0
  delivered, and the next CAP records would be accepted and never delivered.
  "Never opened" keeps generation 1 out by itself. The window opens on a
  message, so no record has been sent when the test holds. B3b-2: the test in the
  code is "the window is closed". It also holds after a bye closed it, at
  generation 1 too; nothing was sent then either (the latch), so the repeat is
  as safe.
- A replacement whose first consumer already ended. A producer of generation
  2 or more reads STATE when it handles a hello. If it is 1, its SAB was
  retired by an ended consumer, and a new consumer would ignore the offer for
  ever. The producer then offers WITHOUT a SAB. The consumer refuses it with
  why 6, so "auto" settles on the fallback and "shared" ends REJECTED (5).
  "auto" stays on the fallback for that producer's life; "shared" needs a
  new producer. The offer alone loses the SAB. The producer keeps its views:
  an attaching ack may still be in flight, and the lane must then attach and
  end RETIRED at FULL. Dropping the views in the hello listener stranded
  such a lane (the window opened with no SAB, and the records went to
  nobody). Generation 1 keeps its SAB offer: its window opened on the hello,
  so it recovers on the fallback already, and a refusal would turn a working
  "shared" lane into REJECTED.

## Amendment F5 / F8 (2026-12-13)

Two faults of the fallback half of `push()`, LEDGER F5 and F8. The change is in
`slow()`, the producer's ack listener and a new `attach`. The tokens of `push()`
and `drain()`, the layout, the messages and the push codes are the same.

**What was wrong.** (a) The producer counted a fallback record after its
`post()`. When that `post()` delivered the attaching ack before it returned, FBN
was stored one short: accepted records were lost and the consumer detached. When
it delivered the ack for the record in flight, the credit did not come back: at
CAP 1 `push` stayed at FULL. (b) A source whose getter pushes during the copy
took the last credit twice: 13 accepted, 0 delivered at CAP 4 (LEDGER F8). A
real `postMessage` does not deliver inside `post()`, and a typed array runs no
code, so this needs a custom transport or a custom source.

**The rule.**

- Credit and FBN are counted before `post()`. Once the window is open,
  credit = CAP - (FBN count - last accepted `delivered`), always.
- An attaching ack that comes inside a fallback `post()` takes effect when the
  outermost such `post()` ends, returned or thrown. Pushes nested in it stay on
  the fallback. So FBN is stored once, and it is final: what `seal()` relies on
  (TAIL before FBN, M-09) still holds.
- A `post()` that throws accepts nothing: credit and count are given back,
  unless the consumer has already counted this record (count = last `delivered`).
- After the copy the gate and the credit are read again. If the source attached
  or ended the lane, or took the last credit, the record is not sent: FULL (1),
  or the lane's own code 4 or 5. FULL right after an attach is spurious and loses
  nothing; the next `push` writes the SAB. Going on would read the source twice.

Lost: storing FBN at the ack and lowering it in the catch. A nested push can
already be in the SAB and the lane disposed when `post()` throws; FBN then stays
one too high and the consumer waits for ever.

**Transport contract.** The `post()` of a fallback record throws only if it did
not send. A transport that delivers messages inside `post()` lets no listener's
throw out of it once it has sent.

**Limit: a `post()` that sends and then throws.** The producer takes the record
out of the count, the consumer still gets it. The loss has no fixed bound. With
one such throw the most seen was 2 x CAP + 1 where both ends share, CAP + 1 on
the fallback or on a refused "shared" lane. On the fallback each further throw
can cost one more (64 throws: 68 lost at CAP 4). 0 lost if the record is acked
inside that `post()`, nothing is pushed inside it, and it does not run inside
another fallback `post()`. (Runs of 2026-12-13, CAP 1, 2 and 4.)

**Not new, named here.** `terminate()` on the consumer's handle inside a fallback
`post()` that has taken the attaching ack: a nested push is then still a fallback
record in flight, and it is lost. That is M-09's rule for fallback records in
flight at `terminate()`.

**Open, not cured here.** A producer replaced inside its own fallback `post()`
before that `post()` sends: the old producer's record follows the new producer's
offer, and the consumer counts it as the new one's, because it does not compare
the `gen` of a `lw:mb:rec`. CAP 4, "auto": the new producer loses accepted
records, then gets RETIRED. "transfer": nothing lost, FULL for good. The build
before does the same.


## Amendment B3b-2 (2026-12-13)

B3b-2 adds `lw:mb:bye`: a consumer that ends tells its producer. It changes the
consumer's teardown, the producer's listeners and the credit window. The tokens of
`push()` and `drain()` are the same as in the build before (`push` 181 and `drain`
215 tokens in both; run log lanes-w3d/D/b1/out/tokens.log; REPORTED: a run log, not a gate). The
accepted text above is edited only where it became false (M-04, M-09, Consequences,
Messages, Two lost messages, Credit, the producer-replacement rulings); each edit says B3b-2. The tests that gate
it are the "B3b-2 ..." titles in `test/mailbox.test.js`; the tier-MO rows are in
decisions/0003 (Wave 3c note).

### The message

| Type | From | Fields |
|---|---|---|
| `lw:mb:bye` | consumer | `{ id, gen }` exactly; `gen` is the generation the consumer serves, 0 when it never learned one |

- `gen` 0 is not "generation 1". A consumer made in the block of a `dispose()` has
  seen no offer and no record, so it knows no generation; a bye that said 1 would be
  ignored by a generation 2 producer: 4 records accepted and lost, then FULL for good
  under a live consumer (LEDGER A18, refused). The producer takes its own gen and 0
  (test "B3b-2 BY4" and its control `cg1`; DETERMINISTIC). A bye of another id, or a
  stale one of another generation, is ignored (test "B3b-2 BY8", control `anyGen`).
- A gen 0 bye cannot overtake. On one FIFO channel it stands ahead of every message of
  the consumer whose answer opens a later producer's window. Limit, by reading: a custom
  transport object reused over a second channel while the first still delivers.

### Who posts it, and when

At most once per lane (one exception below), after the lane's teardown, never from a
sealed consumer (`terminate()` on the handle). With an offer parked `dispose()` posts
none: the producer served has ended, and the one that waits is answered by the next
consumer; `kill()` posts it the nak why 7 instead. The constructor catch does not look
at a parked offer: its bye names the ended producer and is ignored.

- `dispose()`: in the same call, after the teardown and before the `off()` calls, when
  the lane attached or took a record. The post() may throw: every `off()` still runs
  and the first throw reaches the caller (tests "B3b-2 BY7", "BY18" d).
- `dispose()` of a lane that did neither, and the constructor catch of such a lane:
  one microtask later, and only if no consumer holds the id by then. A consumer made
  with the same id in the same synchronous block keeps the lane and the records in
  flight (test "B3b-2 BY3" and "BY6"). A bye sent behind the new consumer's hello
  would close the window that hello opened (control `noHas`). A throw of that late
  post() is dropped: nobody is left to receive it.
- `kill()` (a malformed record, an overflow): at once, when no offer is parked. The
  throw reaches `drain()`'s caller or the transport's dispatch.
  W6C-4, 2026-12-15: also when the fallback ring cannot be allocated; a throw of that post() is
  then dropped, and the allocation's error goes out. A kill on a sealed lane
  posts none (test "B3b-2 BY18" a).
- The constructor catch, if the rec listener had been installed: at once when the
  consumer had attached or taken a record, dropping that post's own throw (the
  constructor's error wins); else a microtask later (AD19, test "B3b-2 BY14", "BY15").
  A lane killed inside its constructor whose hello then throws can post two byes; the
  second is harmless.

### The producer's rule

A fourth listener, installed last: a bye with this id and this gen or gen 0 is taken
only while the producer is not retired.

- A producer still on the fallback that has sent no record closes its window (`push`
  returns FULL) and stays. The next consumer opens it again ("Credit" below).
- Any other one retires, an attached one that has sent nothing included: `push` returns RETIRED (4), the id and the
  four listeners are freed, the SAB is dropped. A "shared" lane at REJECTED (5) stays 5
  (test "B3b-2 BY10", control `gate4`).
- "Sent" is a latch, set in `slow()` before the rec post(), because a transport that
  delivers inside post() can run the bye there. It is never cleared, a throw included:
  a producer may then retire with nothing accepted, which is safe (test "B3b-2 BY11",
  control `latchUndo`; "BY9", control `sentAfter`: 011111 against 044444).
- Every teardown of a producer passes the fourth `off`: `retire()`, the constructor
  catch and the late line that follows a nak why 7 replayed inside `on()` (tests "B3b-2
  BY9", controls `off3`, `catchOff`, `retireOff`). 64 remounts leave no listener, no
  registry entry and no Map entry (test "B3b-2 BY9").

### Credit

The window is opened by the first message of the consumer, as before (Amendment PR-1,
"Credit"). A bye can close it, and then it opens again:

- Generation 1 opens on a hello, as before. A later generation opened only on its own
  ack or nak; after a bye closed its window it also opens on a hello, once it had its
  answer (`vd`). Without that rule such a producer stays at FULL for good after the
  first bye (control `noVdOpen`, tests "B3b-2 BY5" and tier row `leave2`).
- Closing sets the credit to 0. A consumer a task later gets a full window of CAP:
  a bye before any push, then a new consumer: 11, then 0 x 8 (test "B3b-2 BY5"; gen 1
  and 2, transfer and a refused SAB).
- What the LEDGER E3 schedules do now. A consumer ends, the next is made a task later
  (a microtask after `dispose()`): generation 1 pushes 111 with nobody there, then 0 x 12,
  nothing lost (test "B3b-2 BY2"); delivered n = 2, 4, 6 to the first consumer: then 4 x 12 once
  it is retired (test "B3b-2 BY1"). Tier MO rows `e1T1` and `fbT` are green (0 bad of
  86,735 and of 386 orders; lanes-w3d/D/mo/fix/tier.log; `e1T1` walks 89,292
  orders since B5b, still 0 bad). On the build before they
  were red: 41,568 orders with 32 bad and 90 orders, all FULL for good (BT0,
  b3/bye/w3d/RESULT.md section 5). DETERMINISTIC.
- A real worker (REPORTED; Chromium 156 on macOS, cross-origin isolated, one host,
  CAP 4, 20 rounds per cell, errors 0; log b3/bye/w3d/web/RESULT.txt). Pushes before
  and after the worker left, build 9f99d99d against bcc2f011 (pushes after it left):
  transfer, nothing sent: 000011 and 0 byes, against 111111 and 1 bye (delayed);
  transfer, 1 sent: 000111 against 444444; shared, nothing sent: 000044 against
  444444; shared, 1 sent: 000444 against 444444. The same line for `dispose()`, for `dispose()`
  then `ctx.close()` and for `self.close()` then `dispose()`, 20 of 20 in every cell.
  Firefox and Safari are not run.

### Transport contract (LEDGER E7, ruled 2026-12-13)

A transport delivers every message once and in order. The mailbox does not report a
message that was lost on the way. One case, run: a fallback record is dropped, no SAB
record stands behind it, the producer ends and a new one follows. The new one is
served, and nothing says a record is missing. With a SAB record behind the gap the
consumer fails closed instead (M-09). Run: "transfer", CAP 4, got 1, 2, 9, push 0
(lanes-w3c/B/rv1/p.log, 2026-12-13; test "B3b-2 E7 pin"; DETERMINISTIC). A bye is a message
under the same contract: a lost bye leaves the producer where it was before B3b-2.
A real `postMessage` loses a message one way: the receiver cannot deserialize it
(`messageerror`), and the sender is not told.

### The limits, each with its run

Items 1 to 6 are accepted by the maintainer (AD15, AD18, AD19, AD20, 2026-12-13), each
from its run; item 7 is stated by reading. Numbers are CAP 4.

1. **A transport that delivers the producer's records inside the block that calls
   `dispose()`, to nobody** (synchronous or pumped by hand; AD18 Q1). The new consumer
   is made in that block, so no bye is sent (`!reg.has(id)`). Up to 2 x CAP records are
   lost, then FULL under the new consumer. Run: "auto" and "shared": 0,0,0 with nobody
   there, then 0,0,0,0,0,1,1,1,1,1,1,1: 8 accepted, 1 delivered (7 lost); "transfer":
   15 accepted, 12 delivered (3 lost, no FULL). Log b3/bye/w3d/out/schedE1-byeV.log, on
   the prototype, 2026-12-13; test "B3b-2 BY2 (pin of a known limit)". With one
   microtask between `dispose()` and the new consumer it passes (BY2).
2. **A bye whose own post() throws is not repeated** (AD18 Q3; the sentence the `noBye`
   comment of `test/torture/mb-orders.mjs` points at). A fresh lane is silent. A served
   SAB lane gets 4 at FULL, because STATE says so. A fallback producer stays at FULL,
   also under a later consumer. Run, 20,000 seeds per mode, the bye's post() throwing
   before it sends (auto / shared / transfer): STUCK 51 / 21 / 168, SILENT 131 / 21 / 375
   (lanes-w3d/D/b1/out/fuzz2-new.log, build bcc2f011). When it throws after it sent: 0 and
   0 in every mode. Tier MO states the limit as a verdict of its own (`noBye`, rows
   `tBye`, `tTry`, `tKill`: FULL is right if records are missing and no more than
   2 x CAP). Test "B3b-2 BY7".
3. **A lane killed inside its own post(), before the send** (AD19 Q2). Foreign code runs
   there and delivers a malformed rec: the bye leaves first, the late hello, nak or ack
   reopens the window. "transfer": the consumer posts nak, bye, hello; the producer reads
   000011, then 1 x 8 under a new consumer, 4 lost; "auto" and "shared" (ack, bye, hello):
   444444 and 4 x 8, 0 lost. Run: lanes-w3d/D/b1/out/s13-new.log, S14, build
   bcc2f011; test "B3b-2 BY16 (pin)". It needs foreign code inside post(); a real
   `postMessage` has none. It is the same family as LEDGER F9, which the bye does not cure.
4. **The next consumer is made inside the delayed bye's post(), before it sends** (AD20).
   The hello leaves first and the bye then closes the window it opened: FULL for good
   under a live consumer, nothing lost. Run: lanes-w3d/D/rvw1/a/x5.log, "transfer"
   and "auto", gen 1 and 2: 1111111111, lost 0 (the consumer posts hello, bye); made after
   the send, or one task later: 0000000000. The build before: 0000000000 in all.
   Test "B3b-2 BY17 (limit, AD20)". An idea not taken: repeat the hello after that post() when a
   new consumer has the id. It was not run.
5. **A custom transport closed in the block that called `dispose()`** (AD15 Q4). The
   delayed bye is never sent: the producer runs to FULL and stays. Run: pushes
   0,0,0,0,1,1 ("close right after dispose()", lanes-w1/D/probe/rv.out, prototype
   builds, 2026-12-13). A real worker that closes itself does not lose it (the web run
   above).
6. **A remount a task later, against a producer that already sent** (AD15 Q2). The bye
   retires the producer when the first consumer took nothing and the producer has sent:
   pushes 0, 4, got 1 ("remount, after a microtask", lanes-w1/D/probe/rv.out). Before
   the bye this cell carried on (0, then 0 x 8, all delivered; 9f99d99d,
   lanes-w3d/D/rvw2/run.log). With a producer that pushes every turn it starved in 199
   of 200 rounds (lanes-w1/D/probe/t0.out, prototype). In the same block the lane is kept
   (test "B3b-2 BY3", k = 0, 1, 4 in flight: nothing lost). With no microtask between the operations
   a lane can still end FULL (a lead, LEDGER F35).
7. **A bye from anyone.** A message with the producer's id and its gen, or 0, retires a
   producer that has attached or sent, and closes the window of any other. Nothing on the
   transport tells it from the consumer's own. Not run as a spoof; what such a bye does is
   in test "B3b-2 BY9" (push 4, no listener left).

The most records one retired producer lost across the fuzz was 8, 8 and 4 for auto,
shared and transfer (transfer 5 and 6 when a rec post() sends and then throws, which is
out of contract), so C-54's 2 x CAP bound holds (BT0 fuzz, b3/bye/w3d/RESULT.md section
3; REPORTED).

### Open, not ruled

`on("lw:mb:rec")` throws after `on("lw:mb:sab")` has replayed the offer, and the
consumer answered it (a nak or an attaching ack): the constructor catch posts a bye only
if the rec listener was installed, so none follows. "transfer", a consumer a task later,
4 pushes before: 0000, then 1 x 10, 4 lost; "auto" and "shared": 4 lost, then 4 for
good (legs.log O1, lanes-w3d/D/rvw1/a, both on the build before and on bcc2f011). It
needs a transport that replays the offer and drops records nobody hears. Recorded in
AD20; no cure is proposed here.

### What it does not do

- LEDGER F9, a producer replaced inside its own fallback post() before the send, is not
  cured. Run (BT0, b3/bye/w3d/out/itemE.log, build byeV 758deaf8): a replacement inside the rec post(), CAP 4: "transfer" ends
  1111 for good with 0 lost, on the build before and with the bye; "auto" ends 4444,
  and 4 records (7 to 10) are lost before, 1 (7) with the bye; CAP 1 loses 1 on both.
- LEDGER E6, a fallback post() that sends and then throws, is not cured
  by the bye (seed 7740 is bad on both builds). In test "FIX F5 A5c" the "auto" loss went
  from 8 to 4, because the lane now retires.
- A consumer that dies with no `dispose()`, no `terminate()` and no `kill()` tells nobody.
- A bye closes only the lane of its id on its transport. Two transport objects over one
  channel stay LEDGER E5.

## Amendment B5a (2026-12-15)

B5a, wave 4, landed as c411d10. Rulings: Q-S1, Q-S2, Q-S3, Q-R4, Q-R7, Q-R7a of
2026-12-13 / 12-14 (`.handoff/b5/RULINGS-w3b.md`, `-w3e.md`), Q-I1, Q-I2 and Q-I3 of 2026-12-15 (`RULINGS-w4.md`).
The in-place amendments are in M-D5b, M-03, M-04, M-05, M-06 and M-12 above. The rest:

- **Surface** (Q-S2, Q-S3, Q-R4). `layout.slotWords` makes a slab lane; `words` then counts the
  fixed elements and defaults to 0 (it is an integer >= 0; `slotWords` an integer >= 1). Its producer
  has `pushSlab(src, offset, length, meta, metaOffset)` and no `push()`; its consumer's callback is
  `onRecord(view, offset, length, meta, metaOffset)`: `view` is the slab (the payload is
  `view[offset .. offset + length)`), `meta` the ring with the fixed words at `metaOffset`. On the
  fallback `view` and `meta` are the one record array. Lengths and offsets are in elements of the
  lane's type. Every end reports `words` and `slotWords` (0: no slab). Both ends of every lane
  have a read-only `pending`: `number`, or `null` when that end can no longer tell; test it with
  `=== 0` (suite law: null is not zero).
- **A layout mismatch.** On the SAB the consumer naks (why 1 when byteLength, SLOTS or SLOT_BYTES
  differ, why 4 for the type, as before) and the producer is REJECTED (5) or, in "auto", moves to the
  fallback. On the fallback the first record kills the consumer (the field name or the shape is
  wrong): no callback, a bye, and the producer sees 0,0,0,0 (CAP 4), then FULL, then RETIRED. Up to
  CAP accepted records are lost, as with a wrong `words` on a fixed lane. Test "A5:" and "A6:" in
  test/mailbox-slab.test.js. Ends that differ only in `capacity` deliver correct records on the
  fallback; a producer with the larger capacity can
  overflow the consumer and kill the lane, as on a fixed lane.
- **Accepted limit** (Q-R7, Q-R7a; LEDGER E4). The source of `push()` and `pushSlab()` must be a plain
  typed array. A getter or Proxy that pushes on the same lane during the copy: on the SAB both calls
  return 0 but one record arrives, and it can be a mix of the two; if the consumer also drains during
  the copy, the outer record is lost, and with two such pushes the lane fails closed (attached
  false). On the fallback both arrive, the inner one first; with one credit left the outer call
  returns 1. Runs: `.handoff/b5/port3e/ra/out-torn.txt`, `out-torn2.txt` (a prototype, fixed and slab
  lane alike). The landed gate pins the first-read case on the SAB and the credit case on the fallback
  (tests "B5a A4" in test/mailbox-slab-copy.test.js); the mix and the drain are not gated.
- **Not unlocked here.** L4, L6, C6-s, C6-r, L10, C10, wakeOk: see decisions/0003. `watch()` and
  `unwatch()` are B5b; ARMED is still set by hand. (2026-12-15: B6a, 03bbb99, built L4 and L6 on the
  slab lane. B5b, ac52340, built `watch()` and `unwatch()`, which write ARMED: next amendment. B6b,
  033870d, built L10, C10-s, C10-r and `wakeOk`.)

## Amendment B5b (2026-12-15)

`watch()` / `unwatch()`, landed as ac52340. "B5b B2" (comments, and one change in `defer()`) landed as
cbc2f4b. The tokens of `push()` and `pushSlab()` and every delivery loop are as
before B5b (b5/b5b/b1/t3.log). M-03, M-07, M-12 and Amendment B5a are corrected in place. Logs below
are under `.handoff/`; tests are the "B5b ..." titles in test/mailbox.test.js, DETERMINISTIC.

- **Surface** (Q-W1, Q-W2, Q-W4). The consumer has `watch(): boolean`, `unwatch()` and a `watching`
  getter, and the option `wake`: "auto" (default) or "manual"; any other value throws, and so does
  `wake` on a producer. `watch()` never calls `onRecord` itself: the first pass is a microtask. It
  returns false after `dispose()`, `terminate()` or a fail-closed stop, with "manual", and where
  waitAsync is missing now or was missing at construction, on a fallback lane too (tests A8, R1 1, R1
  5). It works on the fallback: a record's message schedules the pass, never inside the producer's
  `push()` (A5).
- **One pass** runs the lane's own `drain()`, then arms. It does not arm without a SAB, on a SAB whose
  STATE was 1 before the drain, while fewer than FBN fallback records are delivered, or beside a
  waiter that still sleeps (A1, A3, A4). One pass at most is queued.
- **Arming order.** As in M-07. With STATE read before the wait, a producer that ends in between
  leaves the consumer asleep (A2, control `docOrder`). Every wait is without a timeout (LEDGER D5).
  Whoever stores STATE 1 wakes the waiter: the producer's `drop()` notifies TAIL whatever ARMED says;
  the consumer ends its own wait in `terminate()`, a fail-closed stop, `dispose()` and at a
  replacement.
- **More came while arming** (Q-W11): `rewait()` stores ARMED 0, waits on the current TAIL and
  notifies itself, so the next pass runs in a later turn. Where that wake comes at once, the pass
  would starve timers; `defer()` then gives it a task of its own (a new MessageChannel, else
  setTimeout, else at once). Browsers, self-notify, 20 of 20 on the page and 20 of 20 in a worker
  each: Safari 27.2 and Chrome 158 wake in a task of their own (2026-12-14); Playwright's Firefox
  153.0 build (headless, patched) at once (2026-12-15); stock Firefox not run. In that Firefox, a
  producer that never pauses, 600 ms, 3 runs per prototype build, PRELIMINARY: 15 to 46 timer runs and
  a longest gap of 50 to 153 ms without the deferral, 100 to 103 and 6.0 to 7.3 ms with it, 0 lost in
  both (research/browsers-2026-12-14/). The tests emulate the at-once wake (A5, controls `neverSet`,
  `clearFirst`, `dropped`). B5b B2 (Q-O1): when `postMessage` throws, `defer()` closes port1, which
  kept a Node process alive (A5, control `deferNoClose`). A `close()` that throws in the deferred
  task is caught, and the pass runs (A5, control `deferBareTurn`; LEDGER B14).
- **Replacement** (Q-W5). A producer that ends does not end the watch: `watching` stays true with no
  waiter, and the next producer's offer or record starts the next pass (A6, control `stopOnState`).
- **A throwing `onRecord`** always ends the watch, also in a `drain()` called by hand (Q-W7, Q-W8):
  `watching` false, no waiter, the record stays for `drain()`. From a pass the error is an unhandled
  rejection, from a `drain()` by hand it reaches the caller (A9).
- **A throwing `post()`** does not end it. The records are delivered and counted; only the answer is
  owed. An ack that fails in a pass is tried again in one more pass. An answer that fails in the offer
  listener, or in a `drain()` by hand with a pass queued, is followed by that pass and its retry:
  three posts in all (lanes-w6/O/rv/probes/probe.log, P2a to P2c). After that the lane waits for the
  next event; it arms on the current TAIL, here also while FBN records are missing. A pass that
  completes gives the retry back, and so does `watch()` outside a pass, not inside one (Q-W9, Q-W12,
  Q-W13; A10 (f), R1 3, R1 4). Limit (Q-W9): if both tries fail while the window is spent, no event
  comes and the producer stays at FULL until `watch()` or `drain()` is called (A10 (f), CAP 4,
  "transfer").
- **waitAsync gone or throwing at a later arm** ends the watch, not the lane (Q-W10): ARMED 0, one
  rejection, the records stay for `drain()` (A8, control `armNoReset`).
- **`terminate()`** (Q-W3, Q-W7). One last pass, a microtask later (inside a pass: a second `drain()`
  of that pass), delivers what M-09 lets a sealed lane deliver, unless `onRecord` throws; then the
  watch is over (A7). `unwatch()` in the same turn cancels it: 0 delivered (b5/b5b/b2/facts.log).
- **A producer thread that dies with no teardown** wakes nobody (LEDGER E12). The consumer sleeps on
  with `watching` true, and a record published without its notify waits. `drain()` delivers it and the
  watch goes on; `terminate()` on the handle delivers it and ends the watch (A11); `watch()` delivers
  it too (b5/b5b/dead.txt, the prototype, one run, host QUIET).
- **Parity.** A lane nobody watches makes no waitAsync call and writes no ARMED. Its Atomics calls and
  posts are those of c411d10's engine plus one notify per producer teardown on a SAB: 4 shared lanes
  with that one difference, 4 "transfer" lanes with none (b5/b5b/b1/golden.log, a run log, not a
  gate).
- **Rulings**: Q-W1 to Q-W4 (PROPOSAL-b5.md section 6), Q-W5 to Q-W10 (b5/RULINGS-w3b.md), Q-W11 and
  Q-W12 (-w3d), Q-W13 (-w3e), Q-L1 (-w5: A10 (b) has no control that fails it), Q-O1 (-w6).
- **What it does not do.** No timer poll and no frame loop drives it (setTimeout is only defer()'s
  fallback). A sleeping consumer does not keep a Node process alive (b5/b5b/b2/facts.log). It does
  not report a dead producer. What waitAsync allocates per wait is not measured. Where the wake
  comes at once, a producer on the consumer's own thread that pushes from a promise job for every
  record still keeps the turn: 0 setImmediate turns in 200 records (emulated, prototype,
  b5/review4/out/b2.log).

## Amendment W6C-4 (2026-12-15): five findings of the wave 6b audit

- **The fallback ring that cannot be allocated** (V50). A fixed lane's consumer allocates its ring
  at the first fallback record, inside the message listener. If that throws, the consumer fails
  closed (STATE 1 if attached, its bye or a nak why 7, the watch ended) and the same error goes on
  to the transport, also when the post of the bye throws. What the lane had accepted and not
  delivered is lost, as when any consumer fails closed (LEDGER E2), and `push()` returns RETIRED
  once the bye has arrived. Before, the records after it were delivered with a gap in front and
  neither end was told: the error reached only the transport. On a transport that delivers inside
  `post()` the error comes out of `push()`. Tests U4-a to U4-d.
- **A destroyed handle** (V20). `handle.mailbox()` and `mailbox(handle, ...)` throw after
  `destroy()`. A lane built before `spawn()`, or between `terminate()` and `spawn()`, works as
  before (M-09). Test U4-e.
- **`mode` of a later consumer** (V25). A consumer that takes a fallback record while it is not
  attached reports "transfer"; an offer that attaches later sets "shared". A consumer that comes
  after its producer had its answer gets no offer, so without this it kept the configured mode until
  the next producer's offer. Test U4-f.
- **A refused offer is not written to** (V26, a known limit). A consumer that takes an offer which
  the producer has given up (an earlier consumer refused it, and a repeat was still on its way)
  reads `attached` true and `mode` "shared", while an "auto" producer's records come as messages. No
  record is lost: 20,000 seeded schedules, 6,865 of them in that state, 0 lost and 0 out of order
  (2026-12-15, Node 26.8.2, lanes-w6c/U/u4/probe/fz26.mjs, fz26-r2.log). Marking the memory as
  retired at the refusal would cure it, and was declined, from runs (lanes-w6c/U/u4/probe/v26.mjs):
  (1) inside the transport contract, when the post of the nak throws, the next consumer attaches
  today, and with the mark it never does; (2) with two transport objects over one channel (LEDGER
  E5, outside the contract) the memory is in use by the other consumer: a burst returns 0,0,0,0,1,1
  and then OK, with the mark 0,0,0,0,4,4 and then RETIRED; (3) the memory of a spoofed offer would
  be written. Test U4-g holds every refusal to no write.
- **Capacity** (V31). The largest is 2^28, on an i32 lane of one word: the check and its message
  said 2^29, which the 2^30-byte bound on the payload always refused. Test U4-h.

## Amendment W8-F20 (2026-12-19): the sealed header is allocated in the constructor

The consumer's private header is allocated in its constructor, before the first state write, when
the lane can share. A failure is a RangeError out of `mailbox()` with nothing registered or posted.
The seal allocates no buffer, so M-09's "the hook never makes `terminate()` throw" holds for a
failed allocation too. Tests W8-F20-1 to 7. It does not hold at the stack limit: a `terminate()`
or `destroy()` called within a few frames of it can still throw half way. Calling it again ends
every consumer and every lane it had not reached. A producer it was ending can stay half ended: its
id taken and its STATE 0, and after `terminate()` its listeners left (2026-12-19, Node v26.8.2, one run on 2f506166:
104 of 672 such `terminate()` calls and 29 of 672 `destroy()` calls; 9ee37b9a: 85 and 23).
In 1.6.0 (aa3d5bc) a second `destroy()` did nothing, so this was false for it: 460 of 672 left lanes
open (ff9a4777). Fixed in wave 9 (LEDGER B41): the half-ended producer is what remains, 84 and 24 of
672 (2026-12-22, Node v26.8.2, one run on 3e485e4f).

## Amendment W9-F24 (2026-12-22): a throw while the consumer handles an offer

A view of the shared memory can fail (no memory, no stack) after the consumer has taken an offer.
Before, it could end with `attached` true and no slab view, or with `push()` at FULL for ever.
Now `serve()` marks its answer unsent before it builds a view, and sets the header, payload and
slab views together or not at all. When one cannot be made, the next drain() posts the ack that is
owed, with `attached` false: the window opens and that producer runs on messages, on a "shared"
lane too (RULED by the maintainer, Q-F24-1, 2026-12-22). A refusal was not chosen: it needs a catch
that can post, which the stack limit does not give, and it turns a working "shared" lane into
REJECTED. Where the error comes out:

- to the transport, from the offer's listener;
- out of the drain() that took an offer which had to wait;
- on a watched lane whose offer had to wait, as an unhandled rejection; the records still arrive;
- on a synchronous transport, out of the constructor (producer or consumer): that end does not
  exist and nothing goes as messages.

After a fault at the header view, a second copy of the offer that is still on its way attaches the
lane. A later consumer can attach the SAB, which the failed attach does not mark retired, only
while that producer has sent no record; otherwise the bye retires it.

A throw on entry to `serve()` leaves the offer of the producer already served waiting. It was then
adopted as a new producer, its count set back to 0. `adopt()` now tells it from a newer one.
`dispose()` in that state posts its bye. Scope (Q-F24-2, 2026-12-22): this and the failed views.
Not covered: LEDGER F30 to F35. Tests W9-F24-1 to 10.

## Amendment M5 (2026-12-25): mpmc(), the pull-mode queue with recovery

Where this amendment and M-02, M-06, M-10, M-11 or M-12 above differ, this amendment holds.

**State.** Built on `main` in five commits: c047a70 (main's end), 5cbf80d (the worker's end),
a81ca0b (recovery), 264bf81 (the stack limit), 6c0c679 (without shared memory), and four fixes:
2f1f4f2, 345f313, 5dfa7a6, 5c78904 (LEDGER B45 to B49). `mpmc()` is
released in 1.7.0.

**Surface.** `mpmc(layout, options)` is a public export and `ctx.mpmc(layout, options)` is the
worker's end (maintainer, 2026-12-22). There is no `handle.mpmc()`; main attaches a handle with
`queue.join(handle)`. M-D2a's "consumed only by the pool's pull-mode set" is superseded; that set
stays the first planned consumer. `mailbox()` is unchanged.

- Main is the only pusher (M-02): one queue per set of workers. Results come back on one SPSC
  `mailbox()` lane per worker, which the caller builds, with the ticket in the record; the caller
  hands the ticket to `settle()`.
- Layout: `capacity` a power of two in [2, 65536], `words` >= 1, `type` "i32" (default) or "f64",
  the shared memory at most 2^30 bytes. Options: `id` in [0, 2^30 - 1]; on main `mode` and
  `maxReissues` (an integer >= 0; omitted: no limit); in the worker `onJob`, `inflight`
  (1 .. capacity, default 1) and `wake`.
- `push()` returns 0, 1, 3 or 4, the values of `mailbox.OK`, `FULL`, `SLOT_TOO_SMALL` and
  `RETIRED`. `mpmc` and `ctx.mpmc` carry no constants of their own.
- The queue's `mode` is "shared" or "transfer", fixed at construction, never "auto". The worker's
  end has no `mode` option or property: it learns the mode from main. A worker that cannot attach
  to the memory refuses it and is not counted in `workers`.
- `onJob(view, offset, length, ticket)` returns `undefined` (finished) or `true` (still running,
  `done(ticket)` later). Anything else, a Promise too, ends the watch and throws an error that
  names `done(ticket)`; the job stays held as still running. If `done()` was called inside
  `onJob`, the return value is ignored.
- A throw in `onJob` ends the watch. The job stays held and comes again, first, at the next
  `drain()` or `watch()`; the handler then sees what it wrote into the view before the throw.
  It is no death: `maxReissues` does not count it.

**Shared memory** (one SharedArrayBuffer per generation; indexes are Int32 words unless a byte is
said). decisions/0003 D5 points here.

| Part | Where | Content |
|---|---|---|
| header | words 0, 32, 64, 96, 128 | DEQ, ENQ, EPOCH (futex word), WAITERS, STATE (0 live, 1 sealed); 128 B apart |
| header, cold | words 129 to 132 | CAP, WORDS, TYPE (0 i32, 1 f64), GEN (stored last, from 1) |
| cell of position p | word 160 + 2 x (p & (CAP - 1)) | seq; the ticket in the next word |
| job table | byte T = (640 + 8 x CAP + 127) & ~127 | one slot per stride = 8 + ((WORDS x elt + 7) & ~7) bytes, elt 4 or 8 |
| slot | bytes + 0, + 4, + 8 | OWNER, LENGTH, payload; the whole memory is rounded up to 128 |

The ring is Vyukov's: CAS on both ends, seq = p means free for the push of p, p + 1 means the
cell holds p's ticket. Positions, seq values and EPOCH stay in [0, 2^30): a step is
`& 0x3FFFFFFF`, a comparison `((a - b) << 2) >> 2`.

**Ticket.** slot | use << log2(CAP), always below 2^30. It comes back after 2^30 / CAP uses of
its slot (1,048,576 at capacity 1024; 16,384 at 65536). A duplicate that arrives later than that
settles the wrong job; in shared mode a new job that gets the value a worker still holds is taken
for that one and not run; and `maxReissues` is counted per ticket value, so a new job with the same value
can inherit the old count (not once another job of that slot was counted in between). Accepted limit.

**Payload.** It lies in the job table, in the slot the ticket names. There is no slab and no
bitmap: M-06's open question is closed and C6 is void. Main also keeps every payload in a table
of its own that no worker sees, and a job is issued again from there: a handler may write into
the view it gets.

**Recovery**, against M-10's five steps. It starts at the handle's `terminate()`, or when a
worker's end says it has left (also when an end that may hold a job refuses a later memory, or a
`join()` throws after an end got the memory). Main allocates the new memory first.

1. Seal. The generation is one SharedArrayBuffer, not a queue SAB plus a slab SAB. It is never
   reused, and main writes nothing into its job table after the seal.
2. Take back what no worker has claimed, by claiming it.
3. Draining the published results is the CALLER's step, before `terminate()`. The engine does not
   read the result lane. Each result left in it can cost another execution; a late one goes
   through `settle()`.
4. One OWNER word per job (per-claim owner: M-10's open choice). A worker stores its id after
   the claim and -id, the finished mark, when it no longer reads the slot. An unsettled job whose
   owner or mark names a live worker is KEPT: written to the new table, not into the ring. Any
   other, OWNER 0 included, is issued again. Taken-back jobs go first into the new ring, in their
   order; issued-again ones behind them.
5. The survivors get the new memory with `lw:mq:gen` (not `lw:mb:gen`), and nobody waits for
   them. If the allocation fails, the old memory is not sealed and the survivors go on with its
   ring; the recovery is owed and tried again by the next `push()` (1 while it fails), `join()`
   (which throws the error), `terminate()` or `left`.

Execution is at least once; `settle()` takes the first result of a job and counts later ones in
`dupes`, inside the window of the ticket above.

**Losses.** A worker's end that leaves (`dispose()` in the worker) is a loss: it writes no mark,
and main recovers as for `terminate()`. `maxReissues` counts a job when a `terminate()` found its
owner dead or 0; a take-back and a leave do not count. At the limit the job is GIVEN UP: not put
into a ring again, still `pending`, its ticket returned once by `takeExhausted()`; a result or
`settle(ticket)` ends it. The queue sees no death but `terminate()` and the end's `dispose()`:
where a worker can end by itself, call `terminate()`. A join ends at `terminate()`: join again
after `spawn()`.

**Transport contract.** A `post()` that throws must have delivered nothing. A `left` whose
`post()` throws (the worker end's `dispose()` throws then) does not reach main, which learns of
the loss by a second `dispose()` of that end, which sends it again, or by `terminate()`. One that
delivers a job and then throws makes the job run again and again until it is settled (run
2026-12-26, `.handoff/m5/U8/logs/p5.txt`). An end that was built before
`join()` and whose `hello` in answer to it is lost never joins (LEDGER E27).

**Wake-up** (shared). Main publishes, then loads WAITERS; if it is not 0 it bumps EPOCH and
notifies all. A worker adds 1 to WAITERS, reads EPOCH, looks at the ring and at STATE again and
waits with `waitAsync`. A bump is one load and ONE `compareExchange` to the next value below
2^30, with no retry: only main moves EPOCH, so it cannot fail. No `Atomics.add`: it
does not wrap at 2^30, and past 2^30 the value it returns is a heap number on an engine with
31-bit small integers. All are woken, because the thread of a sleeper can be
busy with other work and main cannot know which: until 2026-12-27 main woke one, and a wake that
came to nothing was passed on (LEDGER B49). So a wait that main has not notified began with an empty
ring (or main still owes that wake: a `push()` cut by the stack limit), and a worker that cannot use
its wake owes nobody anything.
A pass of `watch()` gives the thread back after 128 looks at the ring: jobs, not time. `watch()`
is false, in both modes, with `wake: "manual"` and without `Atomics.waitAsync`, and the caller
drives `drain()`.

**Without shared memory** (mode "transfer"). Main keeps the jobs, posts each with a copy of its
payload to an end that wants jobs and has a free place, and MAIN counts the places. The end says
`want`, `stop`, `done` and `back`. What differs from shared mode:

- `held` is always 0; the view is a copy per job and `offset` is 0; a lost worker's jobs go to
  the back of main's queue.
- A first `drain()` normally returns 0: it says it wants jobs.
- A hand-driven end that stops calling keeps up to `inflight` jobs until `drain()`,
  `unwatch()`, `dispose()` or its death; a job whose `onJob` threw stays until `drain()`,
  `watch()`, `dispose()` or its death.
- `maxReissues` also counts a job that was posted and not started.
- `push()` tries waiting jobs again also when it returns 1.
- A `done`, `stop` or `back` whose `post()` threw is still owed. It goes out at the next
  `done()`, `drain()`, `unwatch()` or successful `watch()`, before any job runs: call again.
- A pass of the end whose `post()` throws (`want`, `stop`, `done`, `back`) queues the next one. The
  fourth in a row that fails ends the watch, and its error leaves the pass: an unhandled rejection,
  which ends a Node thread and not a browser's worker. Main is not told (2026-12-26, LEDGER B48).

**Main's `dispose()`.** Unsettled jobs are given up: `push()` returns 4, `settle()` false,
`pending` null, `held` 0, `join()` throws, and main tells the ends in the workers, which are then
over for good (`attached` and `watching` false). After a throw it can be called again, as can that
of a worker's end: it does what is left, and sends each `lw:mq:end` or `left` whose `post()` threw.
The handle is free after the first call. An end that was not told refuses another queue with the
same id there (LEDGER B47). `lw:mq:end` names its join by the worker id, which a handle never gives
twice.

**The stack limit.** A call can throw there, and so can a loop between two turns. In both modes a
call that was cut short can be made again. On shared memory a recovery is put in place by plain
writes only (LEDGER B46). `push()` throws and has queued nothing, or returns 0. Limits: LEDGER E28, E29.

**Messages.** `lw:mq:*` is reserved. Worker to main: `lw:mq:hello`, `lw:mq:no`, `lw:mq:left`,
`lw:mq:want`, `lw:mq:stop`, `lw:mq:done`, `lw:mq:back`. Main to worker: `lw:mq:join`,
`lw:mq:gen`, `lw:mq:end`, `lw:mq:job`.

**Credit and license** (M-11). The ring is Dmitry Vyukov's bounded MPMC queue. `put()` is a
statement by statement counterpart of his `enqueue()`, the claim step of his `dequeue()`, so
his BSD notice is in the source header of `Worker.js`. The README NOTICE section, and the credit
in README, llms.txt and CHANGELOG, are there since 2026-12-26.

**Rulings** (maintainer).

- 2026-12-22: the ticket limit is accepted and documented; `maxReissues` exists and is off by
  default; main keeps a copy of each payload; tickets stay below 2^30; an async `onJob` gets a
  clear error; a handler that writes and then throws is a documented limit; `mpmc()` and
  `ctx.mpmc()` are public.
- 2026-12-23: ring positions wrap at 2^30; the license notice is taken from the archived page.
- 2026-12-25: the `Worker.js` size limit is 224 KiB (229,376 bytes).
- 2026-12-26: `push()` wakes every sleeping worker (LEDGER B49).

**Not covered.**

- Weak memory: a model (`test/tools/mq-model.mjs`) and an order walk
  (`test/torture/mq-orders.mjs`) assume sequential consistency and report a plain access that no
  Atomics pair orders. Nothing weaker is walked, and no hardware run is built to provoke a
  reordering.
- The stack limit in engines other than V8. In V8 each call and loop was cut once; several cuts in
  one walk only by a fuzzer. Failing posts and the stack limit together: not walked.
- A `post()` that delivers and then throws: out of contract, only the runs above.
- Browsers: five rows of `npm run browser` (30 rows on an isolated page, 28 on a plain one, in each
  browser, 2026-12-26) run both real ends in Chromium 151 and Firefox 153
  (Playwright, 2026-12-25): every job once, an end driven by `drain()`, `terminate()` and `spawn()`,
  a dead worker's late writes, a ticket value that comes back. They do not see which waiting job an
  end gets, main's count of places after `done` and `back`, or a `push()` beside a worker whose
  thread is busy: the Node tests hold these. Safari is not run.
- Several pushers: main is the only one, so no test on the public build can fail its ENQ CAS.
