# 0001 -- frameChannel contract: live-view lifetime and handshake trust

- Status: accepted
- Date: 2026-08-09
- Session: W2 (@zakkster/lite-worker v1.3.3)
- Findings: W-06, W-10

## Context

W1 exercised two frameChannel paths whose contracts were never written down:

1. How long the view returned by a consumer's `read()` stays coherent -- the
   lifetime a renderer implicitly relies on when it uploads straight from the view.
2. How much trust the shared-mode handshake extends to an incoming typed message.
   The `lw:fc:sab` handler ran on the shared typed plane and accepted any object
   with a truthy `sab` field whose byteLength/count matched the layout.

Both were correct-by-accident, not correct-by-contract. This record pins them.

## Decision W-06 -- document the live-view boundary; do NOT add a helper

(Amended 2026-12-13, see below: "exactly `count - 1`" was overstated.)
The view `read()` returns aliases a fixed pool slot. In both transfer and shared
mode it stays valid for exactly `count - 1` further `produce()` calls and is
overwritten on the `count`-th, when the pool wraps back to that slot. A renderer
that consumes the view within the same frame is safe; a consumer that holds it
across a yield is not.

We document this boundary in the `read()` d.ts comment, `README.md`, and
`llms.txt`, and direct holders to `readInto(dst)` (which copies under the seqlock)
for any data that must outlive the read. We pin it by name in the torture suite
(T3 W-06 spot-check; T8 asserts the round-trip in both modes).

We deliberately do NOT add a `count`-aware "is this view still valid" helper.
Rationale:

- The boundary is structural to a fixed, allocation-free pool. A helper would
  imply a safety the pool cannot give -- it can report that a slot has been
  reused, but it cannot stop the reuse or preserve the old contents.
- A validity query invites callers to hold the view and poll, which is exactly
  the retention pattern the pool exists to prevent. `readInto` already gives a
  snapshot that cannot change underneath the caller; that is the supported way to
  retain a frame.
- Zero new API surface keeps the hot path and the type surface unchanged.

## Decision W-10 -- the handshake fails closed; `lw:fc:*` is reserved

The `lw:fc:sab` consumer handler now rejects any message whose `sab` is not a real
`SharedArrayBuffer`. A spoofed handshake carrying a plain `ArrayBuffer` with a
matching byteLength/count is ignored; the consumer stays on the transferable ring
(`mode === "transfer"`, `shared === false`). The distinct layout-mismatch return
stays a separate clause so the two failure modes remain independently observable.

`lw:fc:sab` and `lw:fc:hello` are a reserved namespace, documented exactly as
`lw:canvas*` is: callers must not post those types themselves. This is the only
logic change to `Worker.js` in this release; the `produce`/`read`/`readInto` hot
bodies are byte-for-byte unchanged and the retention gate is unmoved.

## Consequences

- No new transport, no format change, no runtime dependency, no API surface
  change beyond the guard and the docs.
- Fail-closed handshake: an untrusted typed message cannot force a consumer onto
  shared memory it did not allocate.
- Torture T4 (backpressure) and T8 (LAYOUT conformance) fill the two W2 tiers,
  each with a T9 control that must fail if the real code regresses.

## Amendment, 2026-12-13 -- readInto() on ARM, and what read() promises

- **W-06 overstated two things.** (1) `readInto` was described as a snapshot that
  cannot change underneath the caller. On ARM it could be torn when it was taken:
  the last `SEQ` load could run before the copy's loads. `readInto()` now stores to
  a word of its own between the two (one 256-byte `SharedArrayBuffer` per attach).
  The result is tear-free by ARM's rules (x86: its load order) and V8's code, not
  by the JS spec. (2) "Valid for exactly `count - 1` further `produce()` calls" in both
  modes holds only for a transport that does not transfer, or where the consumer
  can count the produces. Over a real worker a transfer view detaches at the next
  arrival; in shared mode nothing tells the consumer that its slot is being refilled.
- **Kept:** no `count`-aware validity helper: the pool cannot stop a slot's reuse,
  a validity query invites holding the view and polling, and it adds no surface.
- The store goes to the consumer's own word, not to the reserved header word [3]:
  the producer writes that line on every publish.
- Gate: `test/torture/frame-tear.mjs` (tier FT): its control without the store
  must tear on arm64, or the tier fails as decorative; elsewhere a control that
  does not tear is logged "not provable here". `test/Worker.test.js` 32 to 34 pin
  the place of the store, its word, its cost and the failed allocation.

## Amendment, 2026-12-16 -- an end can be replaced, buffers come back, and what `dropped` counts

Audit rows V02, V04, V21, V22. No new message type and no new public surface.

- **Header word [3] is LIFE** (reserved until now; the line above this amendment that calls it so describes the state before). Bits, set only by
  `Atomics.or` and only on cold paths: 1 ENDED, 2 TAKEN, 4 MOVED.
- **W6C-F1, when a shared consumer moves.** Offers carry no channel name, so an attached consumer ignores every offer while its own producer lives.
  ENDED is set by the producer's `dispose()` and by `terminate()` / `destroy()` on the consumer's handle: a dead worker cannot set it. Then the consumer takes an
  offer whose memory is not ENDED, and is not TAKEN, or TAKEN while its own memory is MOVED: so several consumers of one producer go over together, and the
  consumer of another channel does not follow them. A consumer that is not attached takes any valid offer, as before.
  *Refused:* a random token in the offer. With two channels of one size the consumer of the first goes over to the second's producer (audit, main's M4).
- **W6C-F2, the bye.** `dispose()` of a shared producer sets ENDED, clears its fields, removes its listener, then posts `lw:fc:sab` with `sab: null`. A consumer
  whose producer has ended answers with a hello, and the live producers offer again. 1.4.0 ignores the message.
  (Since W8E-F3 a "transfer" producer is followed too, and the consumer answers its mark.)
- **W6C-F3, lost buffers.** On a hello the ring producer posts a mark (`sab: null`, an id, the byte length) behind the frames already sent. Messages keep their
  order, so when the answer comes, every one of those frames is back, held by the consumer, or lost. Only the lost ones are allocated anew. `produce()` posts
  nothing for this; it did not change in 72136e0 (it did later, W6C-F3b).
  *Refused:* filling `free` up to `count` at the hello: a fast producer keeps the surplus for good.
  A mode "transfer" consumer therefore says hello too, one message at its construction.
  A mark is not a bye: an ended consumer that answered it with a hello would bring the next mark, without end (the unit's first build did; review 1 caught it).
- **W6C-F3b, two ring producers that overlap** (2026-12-16, LEDGER B27, Worker.js 6e2f80b2). Two producers of one size on a transport pool the same returned
  buffers; the one the other has sent is detached in this pool. Three rules, none enough alone: `produce()` passes over a buffer that is detached when it takes it
  (the view constructor throws, the catch takes the next one; a producer that is alone pays nothing); when a buffer comes back to a full pool, detached ones make room; a
  hello counts only live buffers. A `fill()` that detaches its own buffer and throws gives the user's error, and the buffer is replaced at the next consumer's hello.
  *Refused:* a `byteLength` load at every `produce()` for everybody (a lone producer would pay), and a top-up at the hello (A23).
- **W8A-F1, two ring consumers that overlap** (2026-12-19, LEDGER F23, Worker.js a91fa9d2). Both get the same buffer of each frame. Three rules, none enough alone:
  a consumer does not send back a frame whose buffer is detached (the other one, or the user, has sent it); a detached frame is not counted as held in the answer to a mark;
  `dispose()` of a ring consumer that had a frame posts one plain hello after its own teardown, so the producer asks and a consumer that is still here answers. `produce()`, `read()` and `readInto()` did not change.
  *Refused:* `dispose()` sends the frame back (it detaches the frame the other consumer is reading, and a view read before `dispose()`); a hello for every detached frame
  (396 typed messages in 100 frames while two consumers live). *Limits:* a bare `{ send, onRaw }` cannot ask. A user who transfers a frame's buffer away loses it: when `count` - 1 of them
  are gone, one more frame arrives and then `produce()` is `false`, with no error, until the next consumer is built, or one of two (one that had a frame) is disposed. If an `onFrame` throws, consumers built later on that transport miss the frame.
- **W6C-F4, the publish order** is SEQ, PUB, FRAMES, SEQ. It was SEQ, PUB, SEQ, FRAMES: a `readInto()` between the last two gave a frame under the old number,
  and then gave it again. `read()` can still do that between PUB and FRAMES: loading PUB first would hide a frame instead.
- **W6C-F5, `dropped`** counts from the consumer's attach, also before its first read, and goes on at a move: the old producer's unread frames are added.
  `lastFrame` and `received` start again, they are the new memory's numbers.

Limits, each shown by a run:
- **A shared producer replaced without an end** (neither `dispose()` nor `terminate()`) is not followed. Nor is one behind an object of the
  user's own around the handle after `terminate()` + `spawn()`: `terminate()` does not know that consumer.
- **Two ring producers that overlap** are fixed in this release, W6C-F3b above. During an overlap, and for a while after it, `free` can count buffers the other producer has sent, and
  `produce()` still throws when the other producer's `produce()` is called inside its `fill()` and sends the same buffer (the throw: run again 2026-12-22 on 64dc30e0, the same).
- **One byte length, two channels, shared.** A new consumer takes the first offer, also the other channel's. Rebuilt in the other order, the two are
  swapped. A consumer whose producer ended takes the next one that no consumer has taken, also one meant for a new consumer: both then read it.
- **One byte length, two rings.** They do not work: each takes the other's buffers, in the same direction or in opposite ones. Since this change the pool no
  longer grows past `count` there.
  In opposite directions buffers can go back and forth without end; since W8A-F1 that also happens in some cases
  that ended in uncaught errors before (LEDGER E15; accepted by the maintainer, 2026-12-19).
- **A bare `{ send, onRaw }`.** A consumer built in time reads every frame; each one replaced costs the producer at least the buffer it held, and one built after
  `count` `produce()` calls gets nothing.
- **A ring producer replaced under a kept consumer** takes in the old one's buffers: `count` + 1 at rest (also after 5 replacements), up to `count` more per
  replacement while it runs fast (43 buffers for `count` 3 after 20). 1.4.0 and the build before do the same. Ruled a documented limit, 2026-12-16. The same
  `count` + 1 can come from a consumer built inside `fill()` in mode "transfer" on a transport that delivers synchronously, which a Worker does not.
- **A kept consumer that stays behind.** Producer 2 was disposed before its offer was handled (the next one is taken); or another consumer took producer 2 while
  producer 1 lived, TAKEN is never cleared. The cure is to build the consumer again. (Until 2026-12-20 also when producer 2 has mode "transfer": the consumer now follows it, W8E-F3.)
- The runs: Node 26.8.2, 2026-12-16, on ca947a41 and on 07098432; LEDGER E14 to E17; W8A-F1 on 82727701 (the same `frameChannel` code as a91fa9d2), 2026-12-19, LEDGER E15; the overlap fix (W6C-F3b) on 6e2f80b2, LEDGER B27. No browser has run these limits; the overlap fix ran in Chromium 151.0.7922.34 and Firefox 153.0 (4 of 24 cells and 204 / 203 of 300 schedules dead on ca947a41, 0 on 6e2f80b2). Run again in Node only, 2026-12-22, on 64dc30e0: 0 of 24 cells and 0 of 900 schedules dead; the browsers were not run again.
- Gates: `test/Worker.test.js` U2-a1 to a25 and U2-f1 to f17, `test/parity.test.js` U2-p, torture T6 ("U2 moved shared") and T7 (A8, A9), tier FT; `test/Worker.test.js` U3-1 to U3-8 for W6C-F3b (7 fail on ca947a41, U3-6 is a guard); W8-F23-1 to W8-F23-11 for W8A-F1 (10 fail on 9ee37b9a, W8-F23-7 is a guard), torture T7 (F23 chain); for W8E-F1 to F5 see the next amendment.

## Amendment, 2026-12-20 -- the two ends may differ in `count` and `mode`

Audit rows V05 and V41 (LEDGER B31, Worker.js c176ce31). No new message type and no new public surface. `mode` and `shared` of an "auto" producer, and `count` of a consumer, can now change.

- **LIFE** gains two bits: 8 REFUSED (a "transfer" consumer cannot use this memory) and 16 RESENT (with ENDED: the producer went to the ring and sends its newest frame there again).
- **W8E-F1, count.** The consumer takes the producer's `count` from the offer; only the byte length must match. *Refused alone:* a consumer that attaches but cannot follow a later ring producer (LEDGER A27).
- **W8E-F2, refusal.** A "transfer" consumer sets REFUSED, once per memory, then says hello. An "auto" producer that hears a hello and finds the bit goes to the ring for good, in this order: it builds the pool, sets ENDED (and RESENT, when it has a frame to send again),
  lets go of the memory, stops listening, posts the bye, and sends its newest frame again if it has one. A "shared" producer offers again, and `produce()` is `false` until a consumer has TAKEN the memory; after that it is `true`.
  *Refused:* clearing the bit (LEDGER A28). It also speaks for a worker that died before its hello left.
- **W8E-F3, follow.** A consumer whose producer has ended listens on the raw stream again, and the first ring frame of its size puts it on the ring. What it did not read of the old memory joins `dropped`, less the frame that is sent again (RESENT).
  It answers a mark with data (held 0), never with a plain hello. *Refused:* to follow without that answer: the frames sent while it was attached are never replaced (LEDGER A31). A consumer whose producer lives answers nothing and does not move.
- **W8E-F4, listen before you post.** Both ends do, because the answer can come inside the `post()`. A switch inside `fill()` sends the frame being filled on the ring; a `dispose()` there makes that `produce()` `false` and nothing is sent, for a shared and for a ring producer; a throw after it keeps no buffer (LEDGER F25, B36, test W9-E-1).
- **W8E-F5, counters.** FRAMES differences are taken `>>> 0` and FRAMES is shown unsigned; `published` goes on over a switch. At 2^32 it starts again at 0, and for that one frame `read()` gives `null` and `readInto()` `false`; `hasNew` is true then, so `while (c.hasNew) c.read()` spins until the next frame. At exactly 2^32 published frames a switch to the ring sends nothing again (FRAMES reads 0) and RESENT is not set, so a consumer that follows counts every frame it missed. A lag counts in `dropped` up to 2^32 - 1 frames; a longer one counts mod 2^32 (LEDGER F27, B38).
- **When a call of the transport throws.** A bye: swallowed, ENDED is set, and an attached consumer follows at the next bye or mark. `off()` of the hello listener, or `send()` of the newest frame: the producer is on the ring and the error comes out; after the `send()` that buffer is out until
  the next hello. The pool cannot be allocated: the error comes out, the producer is still shared, and the next hello tries again. The first offer, or the consumer's first hello: the constructor removes its listeners and throws that error, also when `off()` throws there too.

Limits:
- Two channels of one byte length, one "auto" and one "transfer", in the same direction no longer work side by side (LEDGER E15).
- A strict "shared" producer and a "transfer" consumer alone never work: `produce()` is `false`.
- After a switch no frame is kept for a consumer built later: it reads `null` until the next `produce()`.
- An "auto" consumer beside a "transfer" one gets the producer's last frame again, and its `received` and `lastFrame` then count its ring frames.
- E14 (c) stays (TAKEN, "a kept consumer that stays behind" above). It can now be met where the counts differ: before, such a consumer never attached.
- A transport whose own `on()` or `onRaw()` delivers a hello, or calls the producer's `dispose()`, while the pool is built at the switch: the hello handler throws a TypeError
  ("null is not an integer typed array") and two listeners (one hello, one raw) stay on the producer's side after its `dispose()`. After a nested hello they belong to a second ring that nothing owns; frames go on over the first. `WorkerHandle` and the worker's `ctx` do not do that.
- An ended consumer registered before a ring consumer that holds the frame: one buffer more than `count` is built, and it stays. Never more than one.
- `dropped` can count one frame that was read: the consumer reads, the producer switches, the next frame arrives, or the consumer goes back to shared memory, before the next read.

Gates: `test/Worker.test.js` W8-E1-1 to W8-E1-27 and U2-f10 (22 of the 28 fail on a91fa9d2; W8-E1-16, 17, 18, 19, 22 and 24 are guards); torture T6 and T7 past 2^31 ("U2 past 2^31 shared" and the second row of "U2 A8"), T7 ("W8-E1 switch", with two controls that keep the memory alive).
