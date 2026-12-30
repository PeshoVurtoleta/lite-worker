# Changelog

All notable changes to `@zakkster/lite-worker` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.7.1] - 2026-12-30

Two fixes in shared mode, one in `frameChannel` and one in `mailbox()`; 1.6.1 and 1.7.0 have both
faults, and by reading so do older releases (the first since 1.3.0, the second since 1.5.0). The
API has nothing new and lost nothing.

### Fixed

- `frameChannel` in shared mode: a `produce()` called inside the `fill()` of its own channel,
  directly or through a callback, now returns `false`. Its `fill` is not called, and the outer
  frame is published whole. Up to 1.7.0 both wrote into one slot, so a consumer could read a mix
  of two frames, and `torn` did not count it (LEDGER F42, now B50). It also returns `false` when
  that same `fill()` has just moved the channel to the ring; 1.7.0 sent the inner frame there.
  Transfer mode has not changed: a nested call works while a buffer is free.
- `mailbox()` in shared mode: past 2^30 records on one lane, `push()`, `pushSlab()` and
  `drain()` left short-lived garbage where a small integer has 31 bits, as in Chromium. With
  both ends newer than 1.7.0 the positions now wrap at 2^30 and there is none. With one end up
  to 1.7.0 the lane runs as before. That mix loses no record, except when a consumer's
  thread dies after it attached, and a consumer of another release then attaches to the same
  producer: that lane can end at 2^30 records
  (`push()` returns `RETIRED`), with up to `capacity` accepted records not delivered. It
  needs a transport of your own that outlives the consumer. Seen in the V8 shell and in
  Chromium 151; Node could never show it (LEDGER B51, was F39).

### Changed

- `frameChannel` in shared mode calls `fill` through `Reflect.apply`, read once when the
  producer is made: 4 to 11 ns more per frame for a small `fill`, by engine (most on Node 22).
  With a direct call the fix would have made a `fill` that loops take up to 2.9 times as long in
  V8.
  Medians of `produce()`, 1.7.0 and the first text of this fix: 29.6 and 34.6 ns for a `fill` of
  one write, 48.0 and 53.3 ns for 64 writes, 1,058 and 1,072 ns for 4,096 (5 rounds, one process
  each, Apple M4 Pro, Node 26.8.2, 2026-12-28). One write: 25.6 and 31.7 ns in Chromium 151, 6.7
  and 12.2 ns in Firefox 153, where a direct call has no such cost for loops (5 rounds,
  2026-12-29). The released text, which reads `Reflect.apply` only once, took the same time as
  that first text on Node and was not timed in browsers. All preliminary; reported, not gated.
- In shared mode `produce()` with a value that is no function still throws a `TypeError`, with
  another text. Inside a `fill` of the same channel it returns `false`, like every nested call.
- Making a `frameChannel` producer that can share memory now needs `Reflect`: where a page has
  deleted it, the constructor throws a `ReferenceError`. 1.7.0 did not use it.
- The wrap of `mailbox()` positions at 2^30 costs some speed: two threads on a fixed `i32` lane
  took 0.99 to 1.02 of the time without it (medians), and one function that calls both `push()`
  and `drain()` was 6 to 10 % slower. Preliminary (Apple M4 Pro, Node 26.8.2, 2026-12-29, a
  shared machine); reported, not gated.
- `Worker.js` is 229,256 bytes; 227,014 in 1.7.0. Minified and gzipped it is 22.8 KB (22.6),
  17.3 KB with `defineWorker` alone (17.1) and 11.0 KB with `mailbox` alone (10.9). The text that
  each worker loads is 109,539 characters for an empty module, not minified (108,320).

### Documentation

- README, llms.txt and the typings say that `fill` must be synchronous. In shared mode, what an
  `async` one writes after its first `await` lands in a frame that is already published. It was
  so before, too.
- README, llms.txt and the typings say that a worker killed in the middle of a `frameChannel`
  publish can leave `readInto()` returning `false` until a new producer is attached. It was so in
  1.7.0 too (LEDGER E32).
- README, llms.txt and the typings name one more case in which `produce()` returns `false` in
  shared mode: an `"auto"` producer that could not allocate the ring's buffers for a
  `mode: "transfer"` consumer. It was so in 1.7.0 too.

### Tests

- 49 new tests of the positions of a `mailbox()` lane around 2^30, 46 of them in
  `test/mailbox-wrap.test.js`. Among them are lanes with the `mailbox()` text of 1.7.0 (the same
  as that of 1.6.1) at one end. One holds the exception named under Fixed, in its four orders.
- `npm run browser` counts the garbage collections of a lane that passes 2^30 records, in
  Chromium.
- 20 new tests of a `produce()` inside `fill()` and of how `fill` is called, one of them with a
  reader on a real thread; ten are red on 1.7.0, the others hold what must not change. Torture
  tier T7 has one more control.

## [1.7.0] - 2026-12-28

The engine's only change since 1.6.1 is the new `mpmc()`: one more export, one more member of
`WorkerContext`, and message types `lw:mq:*` that are now reserved. Nothing was removed. In TypeScript a hand-written
mock of `WorkerContext` needs the new member `mpmc` (by reading).

### Added

- `mpmc(layout, options)` and `ctx.mpmc(layout, options)`: a bounded queue of jobs. The main
  thread pushes, whichever joined worker is free takes the next job, and a full queue says so.
  The jobs of a worker that is terminated, or whose end leaves, run again on the others, so a
  job runs at least once; `settle(ticket)` is `true` once per job, until a ticket value comes
  back (after 2^30 / `capacity` uses of its slot). `maxReissues` gives up a job that kills its
  workers, and `takeExhausted()` names it. Shared memory where the page is cross-origin
  isolated, messages otherwise.
- `mpmc()` and a `post()` that throws: no accepted job is lost, and a `dispose()` that threw can be
  called again, at either end. README, "When a post() throws", says for each message who gets the
  error and who sends it again.
- `mpmc()` on shared memory: a `push()` wakes every worker that sleeps, so a job does not wait for a
  worker whose thread is busy while another one is free. Each worker woken for nothing costs 20 to
  40 us of CPU, and the `push()` itself took 6 us with 2 sleeping workers and 19 to 37 us with 8
  (medians; 3 runs on one Apple M4 Pro, Node 26.8.2, 2026-12-27; reported, not gated).
- `mpmc()` on shared memory: a lost worker costs a new memory, and the old one is given back only
  when every thread that used it has collected garbage or ended. Where you replace workers often,
  keep the queue small.
- The ring of `mpmc()` follows Dmitry Vyukov's bounded MPMC queue:
  https://web.archive.org/web/20251123100121/https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue
  His license notice is in the header of `Worker.js` and in the README.

### Changed

- The text that each worker loads holds the worker's end of `mpmc()`, also when you do not use it:
  108,320 characters for an empty module, not minified; 83,242 in 1.6.1.
- `Worker.js` is 227,014 bytes; 136,421 in 1.6.1. Minified and gzipped it is 22.6 KB (12.8 in
  1.6.1), 17.1 KB with `defineWorker` alone (12.7) and 10.9 KB with `mailbox` alone (9.8);
  `bench/RESULTS.md`, scenario 6.

### Known

- `frameChannel`, also in 1.6.1: a `fill()` that calls `produce()` of its own channel, directly
  or through a callback, lets a consumer in shared mode read a mix of two frames, and `torn`
  does not count it. Do not nest them. README, llms.txt and the typings say so (LEDGER F42).
- `mailbox()`, also in 1.6.1: past 2^30 records on one lane, `push()`, `pushSlab()` and
  `drain()` leave short-lived garbage on engines with 31-bit small integers, as in Chromium
  (seen in the V8 shell; LEDGER F39). No record is at risk.

### Documentation

- README and llms.txt: in Firefox a `"classic"` worker that does not parse sends a plain
  `error` event, so later `call()`s reject at once there; the text said that it had been run in
  Chromium 156 only. Safari was not run.
- README and llms.txt: use one version of lite-worker at both ends of a `frameChannel`. With
  1.4.0 at one end the channel can stop, or `produce()` returns `true` and no frame arrives
  (seen in runs, not pinned by a test; LEDGER B28).
- README and llms.txt: a message of your own does not end a canvas pause; only
  `adoption.resume()`, `ctl.resume()` or a new canvas does (seen in Chromium and Firefox on 1.6.1,
  not pinned by a test).
- README: `lite-worker-pool` was still called planned; it is a released package.
- `package.json`: the description names `mailbox()` and `mpmc()` too.

### Tests

- 11 new tests of the older code: five clauses of 1.6.1 that were shown red on 1.6.0 only by a probe,
  the producer's `mode` after a failed attach, and two documented limits.
- `mpmc()`: seven test files, one of them written from the documents alone, seven torture tiers
  (31 in all), five rows in `npm run browser`, and `npm run model`, which walks two models of
  the queue in every order, and then one of them beside the text of `Worker.js`: 50,000 pinned
  random walks, and 33 broken variants that must be red.
- The quick start of `mpmc()` in the README is run as printed, in both modes, with one worker
  replaced.
- The size limit of `Worker.js` in `npm run gate` is 224 KiB; it was 160.

## [1.6.1] - 2026-12-22

### Fixed

- `frameChannel`: `dispose()` inside the `fill()` of a ring producer makes that `produce()`
  return `false` and nothing is sent; the frame was sent. A throw after it keeps no buffer.
- `frameChannel`: a ring consumer whose frame has been sent away (an earlier consumer's
  `onFrame` threw; also after your code transferred the buffer, seen in a probe, not pinned by a
  test) has `readInto()` and `hasNew` `false` until the next frame. `readInto()` threw a
  `TypeError`, and `hasNew` could stay `true`. `read()` still gives an empty view until then.
- `frameChannel`: `dropped` counts a lag of 2^31 to 2^32 - 1 frames, at a read and at a move,
  and no longer one too few after a switch to the ring at exactly 2^32 published frames. At
  exactly 2^32 the newest frame is still not sent again.
- `frameChannel`: `dropped` counts a ring frame that was never read when the consumer moves to
  shared memory.
- `mailbox`: when the consumer cannot make a view of the shared memory (no memory or no stack
  left), that producer's records now go as messages and none is lost, in mode `"shared"` too.
  In 1.6.0 a slab consumer could get records without their payload (`onRecord` got
  `view === null`), or `push()` returned `FULL` for ever, on fixed lanes too.
- `mailbox`: a consumer that threw at the stack limit as the offer came in no longer takes the
  same producer twice. Accepted records were lost, or `dispose()` told the producer nothing.
- `destroy()` that threw can be called again, and that call ends the rest (LEDGER B41 and E19
  name what can stay). This broke in 1.6.0, where the second call did nothing. The worker could
  keep running, with a `call()` pending for ever, mailbox lanes open (`push()` returned 0 for
  records nobody reads) and `frameChannel` consumers never told. It takes a throw at the stack
  limit, or a Worker whose own `terminate()` throws, once is enough: a fake or a polyfill. While
  it throws, each `destroy()` now throws too. A `destroy()` on a handle that is already
  destroyed now goes through the teardown again: nothing is ended twice, but a `terminate()` of
  your own on the handle is called each time (seen in a probe, not pinned by a test; LEDGER
  B41).
- `terminate()` that threw: the next `terminate()` or `destroy()` also ends the canvas adoption.
  Its listeners stayed.
- `adoptCanvas()` puts no listeners on the page when posting the canvas ended the worker (a
  `postMessage()` that calls `destroy()` or `terminate()`).

### Documentation

- README and llms.txt: `npm run gate` read 0.13 B retained per frame on the ring and 0.65 in
  shared mode (1.6.1, 3 runs on 2026-12-22; 1.6.0 read the same); the text said about 0 and 0.2
  to 0.3. Both are far under the gate's 8 B. The speed of shared mode against the ring is worded
  as reported, not gated.
- README and llms.txt: a worker whose Blob URL is already revoked also started in Chrome 159
  and Safari 27.2 (by hand) and in Playwright's Firefox 153 build, 3 runs each on 2026-12-17 on
  the engine of 1.5.0; the text said only Chromium was tested.
- README and `bench/RESULTS.md`: the size is measured on 1.6.1: 12.8 KB minified and gzipped,
  9.8 KB with `mailbox` alone. The text gave 11.4 and 9.1, the engine of 1.5.0; 1.6.0 is 12.6
  and 9.7.
- README, llms.txt and `bench/RESULTS.md`: the figures of the message fallback and of `call()`
  name their engine, that of 1.5.0. They were not measured again after 1.6.0 changed the
  message dispatch.
- README, llms.txt and the typings: `mode` of a mailbox producer whose consumer could not map
  the shared memory stays as configured (seen in a probe, not pinned by a test).
- README, llms.txt and the typings: a `frameChannel` consumer with no memory left for its views
  reads no frame until it is built again; `dropped` does not count a frame that an old ring
  producer sends after the move to shared memory. Both are as in 1.6.0 (seen in probes, not
  pinned by a test; LEDGER F36, E23).
- README and llms.txt: a ring stops one frame after `count` - 1 buffers were sent away (seen in a
  probe, not pinned by a test; LEDGER E18); the text, also under 1.6.0 below, said after `count`.

### Tests

- 8 new tests in `test/frame-switch.test.js` (W9-E-1 to W9-E-8). The 2^31 and 2^32 cases set
  the frame counter by hand.
- 20 new tests in `test/mailbox-slab.test.js` (W9-F24-1 to W9-F24-10, and 10 controls).
- 11 more tests in `test/Worker.test.js`: `destroy()` ends the shared memory of a `frameChannel`
  whose producer is in the worker, and clears a handler that a foreign teardown registers
  meanwhile (W8-E5-3e, 3f); a listener put on another control from inside a listener or after an
  `await` stays (W8-E6-limit-4, 5: known limits, pinned); tests for `resume()` in a
  hidden tab, `ctl.pause()` in the callback and before the first canvas, a pause over hide and
  show, and `dispose()` inside a shared `fill()` (W9-T-1 to 7; each fails on 1.5.0).
- 8 new tests in `test/Worker.test.js` (W9-E2-1 to W9-E2-8).
- `npm run browser`: the control of the row "canvas: no `frame()` delta is below 0" now fails on
  the hosted runner too. On the hosted Firefox run of 1.6.0 it passed on the old code: a leg now
  hands the loop a `requestAnimationFrame` time 1000 s back.
- `npm run browser`: 2 more controls (36 on the isolated page, 29 on the plain one). One removes
  the new loop start of `resume()`; one lets the throw of an old adoption's teardown leave the
  new canvas unwired.

## [1.6.0] - 2026-12-21

### Changed

- **Typings.** `ctx.onCanvas()` returns a `PendingCanvasControl`, whose `canvas` is `null`
  until the canvas arrives. The control that the callback gets is unchanged. Code that
  stores the returned one as a `CanvasControl` has to name the new type, which accepts both.
  Code that reads `canvas` from the returned one, also inside the callback, has to use the
  callback's control or check for `null`.
- `dispose()` of a ring `frameChannel` consumer that had a frame posts one `lw:fc:hello`.
- A `frameChannel` consumer whose user transfers a frame's buffer away no longer throws at
  the next frame. The buffer is lost: after `count` of them `produce()` returns `false`
  until the next consumer is built, or one of two (one that had a frame) is disposed.
- `mailbox()` throws a `RangeError` for a consumer that can use shared memory when its
  384 bytes cannot be allocated. Nothing is registered or posted.
- Two ring channels of one byte length in opposite directions on one transport, which the
  README rules out: in some cases that ended in uncaught errors, and buffers now go back and
  forth without end (seen in probes, not pinned by a test; LEDGER E15).
- A `frameChannel` producer with `mode: "shared"` whose only consumers have `mode:
  "transfer"` returns `false` from `produce()`; it returned `true`.
- `count` of a consumer is its own until it attaches to shared memory, then that producer's;
  `mode` and `shared` of an `"auto"` producer can change once. A consumer's `mode` follows
  the producer it reads, and can change each time.
- Two `frameChannel`s of one byte length in the same direction on one transport, one
  `"auto"` and one `"transfer"`, worked side by side in shared memory and on the ring, and
  no longer do: the `"auto"` channel's consumer then reads the other channel's frames, while
  `produce()` returns `true` and there is no error (seen in a probe, not pinned by a test;
  LEDGER E15). The README already asks for a byte length of its own for every channel.
- A second `adoptCanvas()` on a live worker runs the `onCanvas()` callback again, so the
  callback runs once for each canvas. `onResize` and `onVisibility` listeners added inside
  it are dropped first. The first adoption ends: its `pause()`, `resume()` and `resize()`
  no longer reach the worker.
- `adoptCanvas()` with no live worker throws.
- A control made while another holds the canvas (also one disposed since), or inside an
  `onCanvas()` callback, early ones too, waits for the next `adoptCanvas()`: a splash control
  that disposes, followed by a main control, gets nothing until the next canvas, and a waiting
  control does not take the pause of the old adoption. `onCanvas()` inside a callback used to
  get the same canvas at once: a callback that disposes and calls `onCanvas()` again then
  looped without end and hung the worker.
- `ctl.visible` is the tab alone: a pause no longer sets it to `false`. `onVisibility`
  listeners still hear of `adoption.pause()` and `resume()`; their value is "visible and
  not paused".
- `resume()` in a hidden tab, from either side, no longer runs the loop until the tab is
  shown. `ctl.pause()` before the first canvas, or inside the callback,
  now holds; the first visibility message used to undo it.

### Fixed

- A handler that took itself off and registered again inside its own call was called again
  for the same message, without end, and the thread it ran on hung. This hit `ctx.on()`,
  `ctx.onRaw()`, `handle.on()`, `handle.onRaw()` and `handle.on("error")`. A message now
  calls at most as many handlers as there were when it started, each one still registered
  when its turn comes runs once, in registration order; one added meanwhile waits for the
  next message, except that it runs in the place of a handler that had not run yet and was
  removed meanwhile.
- `destroy()` and `adoptCanvas()` with a canvas adoption whose teardown throws (a foreign
  `removeEventListener` or `ResizeObserver.disconnect`). `destroy()` marks the handle dead
  first, so it stays destroyed and `spawn()` throws, even inside that foreign code; it then
  clears its `on()` / `onRaw()` handlers and `frameChannel` ends, and the error comes out of
  it. An adoption's teardown runs all three removals when one throws; its error comes out
  (when more than one throws, the last one's: by reading, not tested). A second `adoptCanvas()` runs the old
  teardown first, then wires the new canvas anyway, unless that teardown already ended the
  new adoption (`terminate()`, `destroy()` or a newer `adoptCanvas()` called from inside
  it); then the foreign error comes out of `adoptCanvas()`. If the old teardown and the new
  wiring both throw, the wiring's error comes out (by reading, not tested). Before, a throw left handlers, channels
  and listeners behind.
- `frameChannel` ring: two consumers of one channel alive at once no longer stop it. The
  second one threw an uncaught error from its second frame on, and after the old one's
  `dispose()` `produce()` soon returned `false` for good. Now both read every frame. (A
  known defect of 1.5.0 and 1.4.0.)
- `frameChannel()` on a destroyed handle throws, as `spawn()` and `mailbox()` do. It
  returned a channel that could never carry a frame.
- `terminate()` and `destroy()` no longer stop half way when memory runs out: a mailbox
  consumer allocates its 384-byte copy of the positions when it is built, not when it is
  ended.
- `frameChannel`: ends that differ in `count` or `mode` work, except a `mode: "shared"`
  producer whose only consumers have `mode: "transfer"` (see Changed). A producer could
  settle on shared memory alone: `produce()` returned `true` and no frame ever arrived, with
  no error (1.4.0 and 1.5.0). The consumer now takes the producer's `count`; a `mode:
  "transfer"` consumer refuses shared memory, and an `"auto"` producer then goes to the ring
  and sends its newest frame again (not at exactly 2^32 published frames: nothing is sent
  then; a known limit, not pinned by a test).
- `frameChannel`: a shared consumer whose producer has ended follows a ring producer, also
  one that was built and used before the old one's `dispose()`.
- `frameChannel`: `published`, `received`, `lastFrame`, `dropped` and `hasNew` are right past
  2^31 frames in shared mode. `published` and `lastFrame` went negative, `received` read 0,
  `hasNew` stayed `false`, and `dropped` missed the frames at the wrap. Not for a consumer
  whose lag is 2^31 to 2^32 - 1 frames (mod 2^32): it adds nothing to `dropped` (a known limit, not pinned by a test).
- `frameChannel`: `dispose()` inside a shared `fill()` makes that `produce()` return
  `false`; it threw a `TypeError`.
- `adoptCanvas()` before `spawn()` transferred the canvas and lost it. It throws before the
  transfer.
- `ctx.onCanvas()` called after the canvas had arrived, for example after an `await`, never
  ran its callback. On a canvas no control has used it runs, with the newest size,
  visibility and pause, then its first `onVisibility` and `onResize` calls, as for an early
  control. Two controls made in one run share that canvas; the second writes no size.
- `onCanvas()` inside an `onCanvas()` callback no longer loops without end.
- A second `adoptCanvas()` on a live worker lost the new canvas for code that takes it from
  the callback (see Changed).
- A pause holds when the tab is hidden and shown. It was undone.
- `fps` and `interval` given to `onCanvas()` are used by each `frame()` that has no rate of
  its own. They were ignored.
- The first `dt` of a `frame()` loop is never negative.
- `terminate()` and `destroy()` end the adoption: the observer and the listeners of
  `adoptCanvas()` stayed, and an old adoption could reach the next worker.
- A resize or visibility listener that removes itself no longer makes the next one miss the
  call.
- The stop function of an old `frame()` loop no longer stops a newer one.
- **Typings.** `frameChannel(8, { role })` with no `capacity` no longer compiles; it always
  threw. Options whose type declares `capacity` as optional still compile. With a
  stride number, three kinds of generic helper need a change: one generic over the options
  (add `& { capacity: number }`), one generic over a layout that may be a number (take
  `layout: FrameLayout`, or exclude `number`), and one that spreads a type parameter into
  the options (give the spread value a concrete type, or name each option instead).
- **Typings.** `WorkerHandle` is an interface. It was declared as a class that the package
  never exported, so `instanceof WorkerHandle` compiled and failed at run time.
- A resize or visibility message called the listeners there at its start, and also those
  that they added, and those added by those, without end when each added one more (31
  calls in one walk, at the cap). It now calls the ones there at its start and those they
  add, one level; what an added one adds, and a function that takes itself off and registers
  again, wait for the next message. A throw ends the walk. With listeners `[P, Q]` where `Q`
  takes `P` off and registers it again, two messages give P1 Q1 P1 Q2 P2.
- A control made while the tab is hidden, after a canvas came, read `ctl.visible` true and
  its loop ticked in the hidden tab. It starts not visible, and its loop waits until the
  tab is shown.
- `ctl.visible` was true in the `onCanvas()` callback when the canvas was adopted in a hidden
  tab, also for the first canvas. It is false.
- `ctl.frame()` left the pending frame or timer of the old loop alone, so a new loop with a
  short interval could start late (a 20 ms loop after a 1500 ms one: first frame at about
  1.5 s). It cancels the old one's first.
- A listener that an `onCanvas()` callback adds on another control is dropped when that
  callback runs again (its own control's next canvas), so those do not pile up: one more per
  canvas was left. This completes the second-`adoptCanvas()` drop above. `dispose()` of the
  control that added it does not remove it from the other control (call the off function it
  returned); a listener added inside a resize or visibility listener, or after an `await` in
  the callback, stays, as before.
- An `onCanvas()` callback that returns a native promise which rejects: the error reaches
  `h.on("error", ({ message }) => ...)`, once, also for a late control. It is also thrown
  again in the worker as an unhandled rejection, as a post handler's is. The `then()` of
  another thenable is not called. Before, only an error thrown synchronously arrived.
- `ctl.frame()` on a disposed control starts nothing and returns a stop function that does
  nothing. It started a loop that ticked, also in a hidden tab or when paused (a call after
  `dispose()` no longer starts a loop).

### Tests

- 24 new tests (`test/handlers.test.js`, `test/boundary.test.js`, `test/readme.test.js`): a
  handler that hides `reply` in `(...args)`, `arguments[1]` or behind a default value; a
  `post()` handler that rejects does not call `onError`; `push()` and `pushSlab()` never
  return `SLAB_EXHAUSTED`; a producer's `dispose()` with a throwing `off()` lets go of its
  buffers; 11 boundary cases of overlapping ring consumers, destroyed handles and mailbox
  positions; the README's quick start, run as printed.
- 51 more tests hold the `frameChannel`, `mailbox()` and `terminate()` changes above.
- 42 more tests in `test/Worker.test.js` hold the canvas changes above (a late `onCanvas()`, a second canvas, a pause,
  a waiting control, a listener that registers again, the loop, retention).
- 20 more tests (`test/frame-switch.test.js`): a `frameChannel` that goes from shared memory to the ring, byte for
  byte at 1 to 4,097 bytes, with `onFrame`, an `onFrame` that throws, a reader between every two messages, the
  counters at 2^32, and on real threads over `terminate()` and `spawn()`; a hello that carries data is an answer,
  and a mark of another size is not answered.
- 19 more tests (W8-E5-* in `test/Worker.test.js` and `test/handlers.test.js`): the dispatch count bound of `ctx.on()`,
  `ctx.onRaw()`, `handle.on()`, `handle.onRaw()` and `handle.on("error")`, and the teardown of a canvas adoption whose
  removal throws.
- 8 more tests (W8-E6-2a to 2h, `test/Worker.test.js`): the resize and visibility walk, a waiting control in a hidden
  tab, `ctl.visible` in the first callback, `frame()` replacing a loop, listeners put on another control, a rejecting
  async callback, `frame()` on a disposed control.
- 11 more tests (`test/Worker.test.js`): W8-E4-qa-1 to 8, canvas edges (sizes of 0 and at the int32 limits, a waiting
  control disposed twice, `terminate()` and `spawn()` while a control waits, the pause variants, `onCanvas()` inside an
  `onResize` listener); W8-E6-limit-1 to 3 pin the listener limits the README states (a listener put on another control,
  one added inside a listener, one added after an `await`).
- `npm run browser` (`test/browser/run.mjs`) and a job in `.github/workflows/ci.yml` run `frameChannel`, `mailbox()`
  and `adoptCanvas()` with real workers in headless Chromium and Firefox, on a page with cross-origin isolation and on
  one without, each row with a control that must fail. The nine canvas rows hold the canvas fixes above (a hidden tab
  as the page reports it: `document.hidden` and `visibilitychange`). Correctness only, nothing is timed. New
  devDependency: playwright-core 1.62.1, pinned. Nothing of it ships.
- Torture tier FT may read for up to 90 s on a slow host instead of failing at 20 s; its floor is unchanged. Its stop
  rule has eight controls. Tier M7: a late `messageerror` after `terminate()` must reach no handler.
  `npm run import-audit` removes its temp directory on SIGINT, SIGTERM or SIGHUP (not tested).
- `npm test` runs 831 tests: 656 (1.5.0) + 24 + 51 + 42 + 20 + 19 + 8 + 11.
- `npm run check` compiles the README's quick start, and most of its other snippets, as TypeScript.
- `npm run gate`: the size guard allows `Worker.js` 160 KiB (was 128), the raw file as shipped.

### Documentation

- README, quick start: the worker copied every frame, because `new Float64Array(view)`
  copies; it now wraps the buffer it got. The `snapshot` request worked once, because it
  moved the worker's state away; it now returns a copy. The code compiles under `--strict`.
- README and `llms.txt`: leave esbuild's `keepNames` off, `adoptCanvas()` cuts the pixel
  ratio at `maxDpr` (2 by default), and the demo is in the repository, not in the package.
  The README no longer calls the canvas loop timer-driven.
- README and `llms.txt`: the `frameChannel` sections describe overlapping consumers, ends
  that differ in `count` or `mode`, and the 384-byte mailbox consumer; they no longer call
  the two-consumer stop a known defect. The `npm test` line lists the README quick start.

## [1.5.0] - 2026-12-18

### Added

- **`mailbox()`: a lossless, bounded record lane** with one producer and one
  consumer, as `handle.mailbox()`, `ctx.mailbox()` and the `mailbox` export. Every
  accepted record is delivered once and in order. A full lane returns
  `mailbox.FULL`; it never drops and never grows. Records are `words` Int32 or
  Float64 elements.
  - Over a `SharedArrayBuffer` (Leslie Lamport's single-producer / single-consumer
    ring) where the page is cross-origin isolated, else over messages with a credit
    window of `capacity` records. `mode` is `"auto"`, `"shared"` or `"transfer"`.
    Records pushed before the two ends agree arrive first, so the switch loses none.
  - `push(src, offset)` returns a code, also on `mailbox` and `ctx.mailbox`: `OK` 0,
    `FULL` 1, `SLAB_EXHAUSTED` 2 (reserved, never returned), `SLOT_TOO_SMALL` 3,
    `RETIRED` 4, `REJECTED` 5.
  - **Slab lane** (`layout.slotWords`): `pushSlab()` in place of `push()`, for
    records with a payload of 0 to `slotWords` elements beside the fixed ones. One
    slot per ring position.
  - **Consumer**: `drain()` delivers what is here. `watch()` / `unwatch()` deliver
    records as they arrive, with `Atomics.waitAsync` and no timer or frame loop;
    `watch()` returns `false` where that is not possible, or with
    `wake: "manual"`. A throwing `onRecord` ends the watch, and the record is
    delivered again by the next `drain()`.
  - `pending` on both ends, `number | null`. `null` means this end can no longer
    tell; test "all delivered" with `=== 0`.
  - **Ends that go away.** A new producer can take over a live consumer: the old
    one's records are delivered first. A consumer that ends tells its producer
    (`lw:mb:bye`), whose push then returns `RETIRED`; a producer that had neither
    attached nor sent anything waits for the next consumer instead.
    `terminate()` ends the lanes built on the handle, both roles, and frees their
    ids: build both ends again. A thread that dies without `dispose()` tells
    nobody until `terminate()`.
  - A consumer refuses a `SharedArrayBuffer` it cannot use with a reason
    (`lw:mb:nak`, `why`): 1 size or slab layout, 2 capacity, 3 words, 4 type, 5
    generation, 6 not usable as shared memory here, 7 the consumer had already
    failed closed. After 1 to 6 a `"shared"` producer gets `REJECTED` and an
    `"auto"` one goes on over messages; after 7 it gets `RETIRED`.
  - Allocation on the shared path: none in `push()`, `pushSlab()` and `drain()`
    (torture tier M9: 0 GC events in 4,000,000 calls). `watch()` allocates per wait:
    with both ends on one thread 50 bursts of 1,000 records take 51 waits; a
    producer on a thread of its own can cause more.
  - **Typings.** The view that `onRecord` gets follows `layout.type`: `Float64Array`
    on an `"f64"` lane, `Int32Array` on an `"i32"` lane, either where the type is not
    known at compile time. `pushSlab()` without its last two arguments does not
    compile where the layout gives `words` as a literal of 1 or more.
  - It fails closed, and tells the producer, when the consumer cannot allocate the
    memory for a fixed lane's fallback records. On a destroyed handle `mailbox()`
    throws, as `spawn()` does.
  - The limits are listed in `README.md`.
  - **Measured** beside `postMessage`, Comlink 4.4.2, ringbuf.js 0.4.0 and sabcom
    0.1.232 on Node 26, Chromium 151 and Firefox 153 (one Apple M4 Pro,
    2026-12-17, reported, not gated), and beside `postMessage` alone in Safari
    27.2 and Chrome 159, run by hand: `README.md`, "Measured", and every table in
    `bench/RESULTS.md`. Batches (256 records per `postMessage`, 16 of the
    full-size ones) were ahead of the shared lane in 48 of 60 cases on Node,
    Chromium and Firefox, one record per `postMessage` in 4. What the lane has
    over batching is its bound and a producer that is told; batches also made
    less garbage than a lane with `watch()` (Node, small records, flat out).

### Changed

- **A reply to `call()` is copied.** A returned `ArrayBuffer` or view, and `reply(view)`
  with no list, used to move the buffer out of the worker: its own array was empty
  after one `call()`, also when only a `subarray` was returned, and the next `call()`
  for it hung or was rejected. To keep the move, which costs no copy, pass the list:
  `reply(view, [view.buffer])` in place of `return view` or `reply(view)`.
- **A handler that replies later must declare `reply`**: `(data, reply) => ...`. One that
  reads it through `(...args)` or `arguments[1]`, or that has a default value on either
  parameter, used to work; now its `call()` resolves with `undefined` when the
  handlers have finished, and the later `reply()` does nothing. The rule is the
  handler's declared parameter count (`fn.length > 1`); the tests hold it for handlers
  with zero, one and two parameters, not for each of these forms.

### Fixed

- **`frameChannel` shared mode: `readInto()` could return a torn frame on ARM**
  (since 1.3.0). The last `SEQ` load of the seqlock could run before the plain
  loads of the copy, so a refill of the slot during the copy went unseen and
  `readInto()` returned `true` with a frame that mixed two publishes.
  `readInto()` now does one `Atomics.store` between the copy and that load, to a
  word only this consumer uses (a 256-byte `SharedArrayBuffer` made once per
  attach, nothing per read). With 16 floats, `count: 2` and a producer that never
  pauses, two copies of the old build returned 13,033 torn frames in 36.2M good
  reads and 1,945 in 41.2M; two builds with the store returned 0 in 16.3M and 0
  in 12.9M. The copy still races with the producer's fill, so this holds by ARM's
  rules and V8's code, not by the JS spec. x86 should not be affected, by its
  load order: on hosted x64 runners the old text gave 0 torn frames in 2,000,000
  good reads in each of 4 runs.
  - Cost, time per call against the old build (median of 9 paired rounds, with no
    A/A copy and no slow control, so a rough cost, not a result):

    | floats | producer never pauses | short pause | idle |
    |---|---|---|---|
    | 16 | x1.53 | x1.31 | x1.19 |
    | 64 | x1.17 | x1.24 | x1.21 |
    | 512 | x1.16 | x1.14 | x1.11 |
    | 4,096 | x1.04 | x1.04 | x1.03 |

  - `false` gets more common with short frames and a producer that never pauses:
    13.8% -> 29.2% of calls at 16 floats, 5.0% -> 30.5% at 64, 0.2% -> 0.3% at 512
    (medians). Good reads per second there fall to about half and two thirds at 16
    and 64 (same runs, rough).
  - All of these numbers but the hosted x64 ones: Apple M4 Pro, arm64, Node 26.8.2, 2026-12-13, load 2.8
    to 4.3, a PRELIMINARY host (not quiet). The costs and the rates of `false` were taken before a
    later change of `produce()` in this release (72136e0) and not again.
  - If that word cannot be allocated, the error is thrown in the consumer's
    message handler and `mode` stays "transfer".
- `call()` with a payload that cannot be cloned no longer leaves its pending
  entry, its timer and the payload behind. `post()`, `send()` and the worker's
  post, send, reply and error reply drop their payload too when the post throws.
- **A `call()` whose handlers give no value resolves with `undefined`.** It used to hang
  until its timeout, or for good without one. It resolves once every handler of that
  `call()` has finished, none has replied and none declares `reply`. A value, a
  `reply()` or an error still wins at once.
- `send()`, `ctx.send()` and replies take a view over a `SharedArrayBuffer` and send it
  as shared memory. Both `send()`s threw a `DataCloneError`; such a reply left its
  `call()` hanging.
- Whatever a `call()` handler throws, only its own `call()` rejects. A value that
  `String()` cannot convert, such as `Object.create(null)`, rejected every `call()` in
  flight, or left its own hanging. `name`, `message` and `stack` now arrive as strings,
  so one that cannot be cloned no longer hangs its `call()` either.
- A reply that cannot be cloned now rejects the `call()`; `reply()` no longer
  throws into the handler.
- An `on()` handler in the worker that was reached by `post()` and returns a
  native promise that rejects now sends one `"error"` message `{ message }` to main, as
  one that throws already did; `onError` is not called. The rejection is also
  thrown again in the worker as an `unhandledrejection`, even if the handler had
  already caught that promise. Under Node's default flags a worker thread ends on
  it (Node's own rule; not tested here).
- After a failed start that the browser reports as a plain `error` event, later
  `call()`s reject at once instead of waiting for their timeout, until
  `terminate()` and `spawn()`. A message from the worker also ends that state.
- `spawn()` revokes the Blob URL also when `new Worker()` throws.
- A `call()` made in `onError` after `terminate()` + `spawn()` is no longer
  rejected with the old worker's error. An `onError` or `"error"` listener that
  throws no longer leaves the old calls pending; its own error still comes out.
- **`frameChannel`: either end can be replaced.** A shared consumer took one
  `SharedArrayBuffer` in its life: after the producer's `dispose()`, or after
  `terminate()` and `spawn()`, it stayed on the old producer's last frame. It now goes
  over to the next producer. Two channels on one transport need different byte lengths.
- **The `frameChannel` ring gets lost buffers back.** Buffers that a disposed or terminated
  consumer held, or that were on their way to it, never came back, and `produce()` returned
  `false` for good once all were gone; also when the first `count` frames were sent before
  the consumer existed. They are replaced when the next consumer is built. This needs
  `post` and `on` on the transport, and a `mode: "transfer"` consumer now posts one
  `lw:fc:hello` at its construction.
- **`frameChannel` ring: two producers alive at once on one transport.** Built for a kept
  consumer before the old producer's `dispose()`, both pool the buffers that come back, and
  the new one could keep a buffer the old one had already sent. In 1.4.0 `produce()` then
  threw now and then, and the channel could stop for good once the consumer was replaced. The
  producer now passes over a detached buffer, drops detached ones when a buffer comes back
  to a full pool, and a hello counts only live buffers. A `fill()` that detaches its own
  buffer and throws: 1.4.0 threw on every later `produce()` and a new consumer did not
  cure it; now the user's error comes out and the buffer is replaced when the next
  consumer is built. Two channels of one byte length on one transport still do not work
  (see the README).
- `frameChannel` shared mode: `readInto()` could give one frame twice, the first time under the
  old number, when it ran between two steps of a publish. `read()` still can.
- `frameChannel` shared mode: `dropped` left out the frames skipped before the first read. It
  now counts from the attach, and goes on when the consumer goes over to another producer.
- A `frameChannel` producer's `dispose()` releases its buffers and removes its listeners even
  if an `off()` throws.
- A `frameChannel` consumer that is offered a `SharedArrayBuffer` that is too
  short stays on the transferable ring (it throws a `RangeError`, as before). The
  consumer's `dispose()` releases its buffers even if an `off()` throws.

### Known defects

- **`frameChannel` ring: two consumers of one channel alive at once can stop it.**
  `dispose()` the old consumer before you build the next. Otherwise both send each buffer
  back: from its second frame on the new one throws an uncaught error in its message
  handler and stays on its first frame, while `produce()` still returns `true`. After the
  old one's `dispose()` `produce()` soon returns `false` and the channel stays stopped; with
  `count: 2` also when no frame arrived while both lived, and then with no error.
  `dispose()` both, then build another to recover. 1.4.0 has the defect too, and there a new
  consumer does not cure it; a new producer and a new consumer do. A consumer whose `mode`
  reads `"shared"` is not affected. The fix is planned for the next release.

### Tests

- **B0x: MP parity trace widened.** The MP tier (behavioural parity vs the
  frozen 1.4.0 build) now also records worker ctx keys + typeof, a post with
  a transfer list, and terminate / destroy with a call pending. ALLOWED_NEW
  is frozen and covers export keys, handle methods AND ctx keys.
- `test/parity.test.js` runs MP under `npm test`, with the `dropped++`
  control plus 4 spliced must-fail controls.
- `test/mailbox.test.js`: unit tests for the `mailbox()` lane, on the shared path and on the transfer fallback: FIFO / wrap / full,
  fail-closed attach, the id registry, construction rollback, own-key options,
  the drain TAIL bound, a throwing transport off(), retirement, a replaced
  producer, a consumer that ends, `watch()` with its mutants, and a ctx.mailbox
  round-trip with a real worker. `test/mailbox-slab.test.js` and
  `test/mailbox-slab-copy.test.js` do the same for the slab lane.
- `test/Worker.test.js`: 3 tests for the `readInto()` fix, 33 for the handle
  and runtime fixes above and 19 for replies, `send()` and thrown values, some on
  real threads or in a child process. 22 of the 33 and 12 of the 19 fail on the
  engine before those fixes. 52 more there, and 1 in `test/parity.test.js`, are for
  the replaced ends of `frameChannel`, its lost buffers, `dropped` and repeated frames;
  29 of the 53 fail on the engine before. 8 more there (U3-1 to U3-8) are for two ring
  producers that overlap; 7 fail on the engine before, U3-6 is a guard. `npm test` runs 656 tests.
- `npm run check` compiles `test/types/` under `tsc --strict`: correct programs
  (mailbox lanes, `call()` handlers), and wrong ones under `@ts-expect-error`.
  `typescript` 7.0.2 is a new dev dependency, pinned exactly.
- `npm run torture` has 24 tiers. New: FT (`readInto()` against a real producer
  thread; a build with no re-check must tear on every CPU, the old text must
  tear on arm64) and twelve tiers for the mailbox (M1 to M10, MC, MO).
  MO is a thread-order checker; `npm run orders` adds its long rows. M10 is the
  wake-up lane: both paths, and a worker as producer and as consumer. M5 also
  kills a producer thread under a watched consumer. The firing-rate runner,
  `test/torture/mb-firing.mjs`, has a third control, C10-r (a lost wake).
- T6, and the real-thread copy of its gate in T3, judge one reading of 100,000
  ops (was 10,000); T9 has a control that keeps one Set entry per op.
- `@zakkster/lite-gc-profiler` is pinned to 1.16.0, which gives no number when the
  heap ended a window below its start. Torture takes its retention readings in a
  child process with no JIT, where V8 cannot drop compiled code inside the
  window. It still reads again, up to 3 readings, and fails if none gives a
  number. M9's GC counts run in a second child with a fixed new-space size.
- Hosted CI (`.github/workflows/`): `ci.yml` runs `npm test` and torture on x64
  Linux and arm64 macOS, Node 22 / 24 / 26, import-audit there on Node 24 and 26
  only, and the shipped-API tests on Node 18 (x64 Linux), for every push to main
  and every pull request. Of three quick pushes to main the middle one may not
  run: GitHub keeps one waiting run per group.
  `nightly.yml` runs the long lanes; it is never a required check.
- `npm run gate`: the size guard allows `Worker.js` 128 KiB (was 40). It measures the
  file as shipped: 110.3 KiB at ac52340. Minified, that build is 29.0 KiB (esbuild,
  2026-12-15, one run; LEDGER C3).
- Repo-only tooling on the exact-pinned devDependency
  `@zakkster/lite-utils` 1.5.2: `npm run import-audit` (importing `Worker.js`
  must have no side effects; must-fail control on every run) and
  `npm run suite-run` (V8 before / after diffs of the mailbox `push` /
  `drain`; reported, never a gate).

### Documentation

- **`llms.txt` export list corrected.** The Files entry listed `WorkerHandle`
  as a runtime export of `Worker.js`; it is declared only in
  `Worker.d.ts` and is not exported at runtime. The runtime exports are `VERSION`, `defineWorker`,
  `frameChannel`, the default export and, new here, `mailbox`. No code change.
- **`read()`: what the live view promises.** The docs promised it for `count - 1`
  more `produce()` calls in both modes. Over a real worker a transfer view
  detaches when the next frame arrives (by reading: no test holds a view over a
  real worker), and a shared view has no protection the consumer can check.
  `README.md`, `llms.txt` and `Worker.d.ts` now say so. The view `read()` returns
  is unchanged; only its `dropped` count changed (see Fixed).
- **`readInto()`**: after `false`, `dst` may hold part of a lost try. To keep the
  last frame, read into a second buffer and swap on `true`.
- **Blob URL**: "already fetched" removed. The URL is revoked when the
  constructor returns or throws; the worker still starts in Chromium 156, other
  engines not tested.
- **Failed start**: the docs say which failures `call()` cannot recognise and tell
  you to give the first `call()` a `timeout`.

## [1.4.0] - 2026-08-09

Consumer telemetry parity. The producer side has exposed `published`/`free` since
v1.3.0; the consumer now surfaces the matching arrival/read counters. The only
`Worker.js` logic change is one `received++` int in the transferable-ring `onRaw`
swap (post byteLength-guard, pre-swap) plus two cold getters -- the
`produce`/`read`/`readInto` hot bodies are byte-for-byte unchanged and still
retain under the 8 B/frame gate (`major=0` both modes).

### Added

- **`consumer.received`** -- a frame counter with per-mode meaning. In the
  transferable ring it is arrival-driven: one increment per raw frame that clears
  the byteLength guard, so `received` equals the frames delivered to `onFrame` and
  the frames the producer sent (proven by torture T4 across all nine
  ratio x count cases). In shared mode there is no arrival event, so it is
  **read-driven**: it reports the frames observed as of the last `read()`/
  `readInto()`, not the frames published -- it is NOT a delivery or drift counter.
  `0` before any activity, never `null`.
- **`consumer.lastFrame`** -- shared mode: the `FRAMES` seqlock value at the last
  read (`-1` before the first read). Transfer mode: mirrors `received` (`-1`
  before the first arrival).
- **Torture T4 -- received/delivered/sent parity.** The backpressure tier now
  asserts `received === delivered === sent` across every ratio x count case via a
  shared `receivedOk` predicate; a matching T9 control drives that predicate with
  a frozen `received` and MUST catch it, so the parity gate cannot be decorative.

### Documentation

- **`{bytes}` alignment contract pinned.** A `{ bytes }` channel uses `Uint8Array`
  views, which need no alignment: any positive byte length is legal (including
  odd, non-multiple-of-4 lengths), and in shared mode the Int32 header is aligned
  at offset 0 while slot views stay byte-addressable. This has always been true
  (torture T1 pins `{bytes:7}` and shared `{bytes:6}`); it is now stated in
  `llms.txt` and the README so it is not mistaken for a bug. No code change.
- **Consumer telemetry surface** documented in `Worker.d.ts`, `README.md`, and
  `llms.txt`, including the shared-mode read-driven caveat.

## [1.3.4] - 2026-08-09

Doc-truth release. No `Worker.js`/`Worker.d.ts` executable-code changes -- only the
three-place `VERSION` bump and comment/doc ASCII normalization. Every published
number is now regenerable by a shipped script, and the last two known doc issues
(W-01, W-07) recorded in the [1.3.1] entry are fixed here.

### Fixed

- **W-01 -- fabricated gate numbers regenerated.** README and this changelog
  published gate output the shipped gate never produced (`1.22 B/frame - 556K
  frames/s` ring, `1.91 B - 758K - 1.36x` shared). Throughput was overstated by
  roughly 8x (erratum, 2026-12-22: understated; the old figures were below the measured ones). Regenerated from repeated `npm run gate` runs on the reference
  machine (2026-08-09). Retention is the claim the gate enforces and it is stable:
  the transferable ring retains ~0 B/frame, shared (SAB) mode ~0.2-0.3 B/frame,
  both well under the 8 B/frame bar every run, with `torn=0` under the synchronous
  gate producer. Absolute throughput (several million frames/s in both modes) is
  machine- and load-dependent and is now framed as such rather than as a fixed
  figure; shared runs typically ~1.3-2.1x the ring across runs. Both modes sitting
  at the retention noise floor was always true. A "re-run `npm run gate`" provenance
  line now sits beside the numbers.
- **W-07 -- dead demo path.** README and `llms.txt` referenced
  `demos/oscilloscope.html`; the directory is `demo/` (singular). Both fixed.

### Documentation

- **Full ASCII sweep** of the five shipped files (README, llms.txt, CHANGELOG,
  and the `Worker.js`/`Worker.d.ts` comments) per the CLAUDE.md source law:
  em-dash, arrow, ellipsis, middot, and copyright glyphs replaced with their ASCII
  equivalents (only U+00D7 and U+00B5 remain permitted, and neither is used).
- **`VERSION` added to `llms.txt`** as the first entry of the Core API section,
  matching `Worker.d.ts` and the three-place version contract.
- **README blueprint-spine sections filled:** a table of contents, a Testing
  section (29 `node:test` cases, the 10-tier `npm run torture` suite, `npm run
  gate`), a "What this is not" section, and an Ecosystem section.
- **llms.txt staleness fixed:** two notes claiming a SharedArrayBuffer mode was
  "planned for v1.2.0" now say it shipped in v1.3.0, and the throughput figure
  matches the regenerated range.
- **Doc-surface audit vs `Worker.d.ts`:** confirmed README/llms.txt reflect the
  real surface (`readInto`, `torn`, `published`, `mode`, `shared`, `VERSION`).

## [1.3.3] - 2026-08-09

Contract release. Pins the two unstated rules W1's proof surfaced: the live-view
lifetime a renderer may rely on (W-06) and the trust the SAB handshake extends to
an incoming typed message (W-10). The only `Worker.js` logic change is one clause
in the one-time `lw:fc:sab` handshake handler; the `produce`/`read`/`readInto`
hot bodies are byte-for-byte unchanged.

### Added

- **Torture T4 -- adversarial backpressure.** Producer:consumer ratios 1:1,
  1000:1, 1:1000; bursty bursts; `count` 2/3/8; a `fill` that throws (the pool
  stays intact and the buffer returns to `free`); dispose mid-flight from each
  side. After each run the conservation invariant holds and `produced + dropped`
  accounts for every tick. Runs over the in-process loopback transport (no real
  thread needed).
- **Torture T8 -- lite-gl LAYOUT stride conformance.** Local stride constants
  mirroring lite-gl (POINT 8, QUAD/LINE 9 -- no runtime dependency) drive a
  channel; asserts `view.length === capacity * stride`, that `i * stride`
  indexing survives the channel boundary unmodified, and that a projected
  instance field round-trips bit-for-bit in BOTH transfer and shared mode.
- **Torture T9 controls for T4/T8.** A spoofed-handshake control (a plain
  `ArrayBuffer` posted as `lw:fc:sab` with matching byteLength/count) proves the
  W-10 guard is what blocks the attach -- without it the same message would
  upgrade the consumer to shared. A T4 conservation control leaks a buffer per
  hop and MUST fail the conservation assertion. T4/T8 flip from `pending` to
  `run`.
- **`decisions/0001-frame-channel-contract.md`.** Records W-06 (document the
  live-view boundary as inherent to a fixed pool; do NOT add a `count`-aware
  helper) and W-10 (handshake fails closed on a non-SharedArrayBuffer; `lw:fc:*`
  is a reserved namespace).

### Changed

- **W-10 -- handshake fails closed.** The `lw:fc:sab` handler now rejects any
  `sab` that is not a real `SharedArrayBuffer`, so a spoofed handshake with
  matching byteLength/count but a plain `ArrayBuffer` leaves the consumer on the
  transferable ring (`mode === "transfer"`, `shared === false`). The distinct
  layout-mismatch return stays on its own line.

### Documentation

- **W-06 -- live-view boundary documented.** `Worker.d.ts`, `README.md`, and
  `llms.txt` now state that `read()`'s view is valid for exactly `count - 1`
  further `produce()` calls and is overwritten on the next, and direct holders to
  `readInto` for retention across a yield. `lw:fc:sab`/`lw:fc:hello` are now
  called out as a reserved namespace ("don't send them yourself"), matching the
  `lw:canvas*` note.

### Deferred

- W-07 and the doc allocation-number regeneration (the W-01 doc surface) remain
  deferred to W3. FIXED in 1.3.4.

## [1.3.2] - 2026-08-09

Proof release. No runtime behaviour changes to `Worker.js` -- only the
three-place `VERSION` bump. Shared mode's tear-free seqlock is now proven against
a REAL hostile writer on a second OS thread, converting W-04/W-05 from a green
light over a hole (blueprint AR-02) into a proof.

### Added

- **Torture T3 -- real two-thread SAB seqlock (W-04/W-05).** A real
  `node:worker_threads` Worker evaluates lite-worker's serialized `WORKER_RUNTIME`
  + `makeFrameChannel` UNCHANGED (via the real serializer, over a `parentPort`
  `self`-shim) and publishes frames in a tight hostile loop; every lane carries a
  monotonically-increasing frame id, so a torn read shows a lane that disagrees.
  The main thread hammers `read()`/`readInto()`. Over >= 1e6 hostile ops:
  `readInto()` leaked **zero** torn frames (every returned snapshot is a single
  coherent frame the producer actually wrote), and `torn` is provably **> 0**
  (~1.2M-1.4M observed) -- the metamorphic opposite of W-05's structural zero.
  Includes a light W-06 live-view boundary spot-check (coherent for exactly
  `count - 1` publishes; full pinning is deferred to W2) and the T6 retention
  gate run over the real thread in both modes (shared via `measureOps`, ~0 B/op;
  transfer via a post-`settle()` heap delta, since the async transfer cannot fit
  `measureOps`'s synchronous op model).
- **Torture T5 -- differential fuzz across a real thread.** Mixed
  produce/read/readInto ops (100k) driven lockstep against a plain-array oracle
  of the newest value published; every read must equal the oracle's newest
  (latest-wins drops allowed). Divergence prints `TORTURE_SEED` + op index for
  replay.
- **Torture T9 seqlock control.** A copy of the serialized producer with the
  odd/even `SEQ` bumps stripped is run as a hostile writer; the all-lanes-equal
  tear predicate that T3/T5 rely on MUST catch the resulting torn reads (~4k
  observed). A tear gate that cannot fail is decorative -- this proves it can.
- `test/torture/thread-entry.mjs` and a `nodeThreadTransport` harness helper wire
  the real-thread transport. `test/` stays out of `files[]`.

### Known issues (still deferred)

- **W-06** -- the shared-mode live-view lifetime is spot-checked in T3 but not yet
  pinned by name in both modes with docs; that is W2.
- **W-07** -- README/llms.txt reference a `demos/` path (dir is `demo/`); fixed in
  W3 with the doc-number regeneration. FIXED in 1.3.4.
- **W-10** -- the `lw:fc:sab` handshake does not yet guard
  `m.sab instanceof SharedArrayBuffer`, and `lw:fc:*` is undocumented as reserved;
  hardened + documented in W2.

## [1.3.1] - 2026-08-09

Proof-infrastructure patch release. No runtime behaviour changes to `Worker.js` --
only enforcement, tests, and packaging so the guarantees are provable.

### Fixed

- **The release gate had never run.** `bench/gc-gate.mjs` imported `defineWorker`/
  `frameChannel` from `../Worker.d.ts` (the declaration file) instead of
  `../Worker.js`, so `npm run gate` threw `SyntaxError` and no gate output was
  ever produced. Fixed the import; `npm run gate` now runs green and prints
  actual numbers. (W-01)

### Added

- **`VERSION` export** in `Worker.js` (and declared in `Worker.d.ts`), value
  `"1.3.1"`. Establishes three-place version sync (package.json + `VERSION` +
  CHANGELOG) from this release forward. A test asserts `VERSION` equals the
  package.json version. (W-03)
- **`test/torture.mjs` + `test/torture/harness.mjs`** -- a tiered torture suite
  gated with `@zakkster/lite-gc-profiler` (zero-retention) and
  `@zakkster/lite-leak` (soak/retention). Tiers wired now: T0 channel laws
  (latest-wins, bounded, pool conservation), T1 degenerate layouts/payloads, T2
  lifecycle abuse (incl. 4096 spawn/destroy cycles with zero retained Blob URLs
  and zero live workers), T6 zero-retention gate (both modes, `maxBytesPerOp:8`,
  `maxMajorsPerKOp:0`) plus pool `byteLength` invariance, T7 soak (4096 cycles +
  conservation invariant + lite-leak churn), and T9 controls (each gate has a
  deliberately-broken variant that must be caught). T3/T4/T5/T8 are registered as
  pending placeholders for later sessions; the harness includes a
  `worker_threads` `self`-shim scaffold for the real-thread seqlock work. Run
  with `npm run torture`. (W-02)
- `"bugs"` field in package.json pointing at the issue tracker. (W-09)

### Changed

- **Test runner ported to `node:test`.** `test/Worker.test.js` was a bespoke
  `ok()`/`process.exit()` runner; it now uses `node:test` + `node:assert/strict`
  with every original assertion preserved, and `npm test` is `node --test`. (W-08)
- Dev dependencies: `@zakkster/lite-gc-profiler` moved to `^1.11.0`;
  `@zakkster/lite-leak` (`^1.8.1`) added, as required by the torture harness. (W-09)

### Known issues (fixed downstream)

These findings are recorded here and addressed in W1-W3:

- **W-04 / W-05** -- shared-mode's tear-free seqlock is only exercised against a
  synchronous producer, so the retry branches are never taken and `torn` is
  structurally 0. A real `worker_threads` hostile-writer proof lands in W1
  (torture T3/T5).
- **W-06** -- the live-view lifetime in shared mode (a `read()` view is valid for
  exactly `count - 1` subsequent publishes) is documented loosely but not pinned
  by a named test. Pinned in W2.
- **W-10** -- the `lw:fc:sab` handshake validates `byteLength`/`count` but not
  `m.sab instanceof SharedArrayBuffer`, and the `lw:fc:*` reserved namespace is
  undocumented. Hardened + documented in W2.
- **W-07** -- README/llms.txt reference a `demos/` path; the directory is `demo/`.
  Fixed in W3 alongside the doc-number regeneration. FIXED in 1.3.4.

## [1.3.0] - 2026-07-19

### Added

- **Shared mode** -- `frameChannel` can now put frames in a `SharedArrayBuffer`
  and publish them with an `Atomics` seqlock (bump the sequence odd, swing the
  published-slot index, bump it even). The producer writes one slot while the
  consumer reads another, so in steady state there is **no `postMessage` traffic
  on the data path at all**.
  - `options.mode`: `"auto"` (default -- take the shared path when it's available,
    otherwise the transferable ring), `"shared"` (alias `"sab"` -- require it, and
    throw rather than degrade), or `"transfer"` (always the ring).
  - Negotiated automatically: the producer allocates the SAB and hands it over
    through a reserved `lw:fc:sab` typed message; the consumer starts on the ring
    and upgrades in place. Construction order doesn't matter -- a consumer built
    later announces itself via `lw:fc:hello` and the producer re-sends. A
    handshake whose layout doesn't match is ignored.
  - Falls back transparently when `SharedArrayBuffer` is missing, the page isn't
    cross-origin isolated (`crossOriginIsolated === false`), or the transport has
    no typed plane. **The transferable ring stays the default.**
  - `channel.mode` / `channel.shared` report which transport is in use.
- `consumer.readInto(dst)` -- copies the freshest frame under the seqlock and
  retries if a publish lands mid-copy, for when the data outlives the read.
  `consumer.torn` counts those retries. `read()` remains the allocation-free fast
  path and, in shared mode, returns a view onto live shared memory.
- `producer.published` (shared mode) -- total frames published.
- `bench/gc-gate.mjs` (`npm run gate`) -- the release gates, measured with
  `@zakkster/lite-gc-profiler`: a 10k-frame steady-state retention soak on the
  frame channel in both directions and both modes, a 200-cycle spawn/destroy
  orphan check (Blob URLs, worker threads), and a bundle guard (single JS file,
  size budget, no runtime dependencies).

### Notes

- Shared mode's measured *retention* is not lower than the ring's: the ring's
  per-hop view header is transient garbage, not retained memory, so a
  surviving-allocation gate reads ~0 for both. What shared mode actually buys is
  throughput (~1.4-2.1x across repeat gate runs) and the removal of message traffic.
- Cross-origin isolation is a real deployment cost (`COOP: same-origin` +
  `COEP: require-corp`, and cross-origin embeds must send CORP/CORS). Shared mode
  is opt-in by design and never silently changes what a non-isolated page does.

## [1.2.0] - 2026-07-17

### Added

- `handle.adoptCanvas(canvasEl, options?)` -- `transferControlToOffscreen()` plus
  the two things that are easy to forget: **resize forwarding** (a `ResizeObserver`
  on the main-thread element posts device-pixel dimensions + `dpr` to the worker)
  and **visibility forwarding** (`visibilitychange` is posted so the worker's
  render loop auto-pauses when the tab is hidden). Returns a controller with
  `resize()`, `pause()`, `resume()`, and `dispose()`. Throws if the canvas does
  not support `transferControlToOffscreen`.
- `ctx.onCanvas(cb, options?)` -- worker-side counterpart. The callback receives
  the transferred `OffscreenCanvas` and a `CanvasControl` with `width`/`height`/
  `dpr`/`visible`, `onResize()`, `onVisibility()`, and `frame(fn, { fps? })` -- a
  render loop that prefers `requestAnimationFrame` (exposed on the worker global
  alongside OffscreenCanvas) for vsync pacing, falls back to a timer when it's
  absent or when a rate is given, and auto-pauses when the owning tab is hidden.
  The callback receives a delta time in ms.
- Reserved `lw:canvas*` typed message types carry the adoption protocol. Like
  `frameChannel`, the worker-side implementation is serialized from the single
  main-side definition, so the two sides share one source of truth.
- Types: `AdoptCanvasOptions`, `CanvasAdoption`, `CanvasControl`, `CanvasFrameOptions`.
- Tests: adoptCanvas/onCanvas protocol (adoption dims, resize + visibility
  forwarding, the render loop over both the rAF and timer paths), and a
  spawn/destroy leak gate asserting no orphaned Blob URLs across 50 cycles.

### Fixed

- A worker error (a load/parse failure or an uncaught error) now rejects all
  in-flight `call()` promises immediately instead of letting them hang until
  their timeout. Handler-level throws during a call are still replied to
  individually.

### Changed

- The oscilloscope demo's OffscreenCanvas scene now uses `adoptCanvas`/`onCanvas`
  instead of hand-rolled canvas transfer, resize, and visibility wiring, and its
  synth advances phase by real elapsed time (delta-time) so the waveform's
  frequency is correct regardless of timer jitter or a backgrounded tab.

## [1.1.0] - 2026-07-16

### Added

- `frameChannel(transport, layout, options)` -- a bounded, latest-wins frame
  channel over the raw transport, plus `handle.frameChannel(layout, options)` and
  worker-side `ctx.frameChannel(layout, options)`. A fixed pool of pre-allocated
  ArrayBuffers (default 2) ping-pongs producer->consumer and back via ownership
  transfer: no per-frame data allocation, no object clone, and memory that cannot
  grow. When the consumer falls behind, intermediate frames drop (latest-wins)
  rather than queueing.
  - Producer: `produce(fill) -> boolean` (false = dropped), `free`, `dispose()`.
  - Consumer: `read() -> view | null` (allocation-free; view cached until swap),
    `hasNew`, `dropped`, `dispose()`.
  - Layout is a Float32 stride, `{ stride, capacity }`, or `{ bytes }`. The stride
    form matches lite-gl `LAYOUT` (POINT 8, QUAD/LINE 9) so a projected instance
    field crosses the worker boundary unmodified.
  - The frameChannel implementation is defined once and serialized into the
    worker runtime, so the two sides share a single source of truth.
- `bench/frame-soak.mjs` -- a fast-producer/slow-consumer soak that demonstrates
  the two guarantees empirically: the in-flight queue never exceeds the pool
  (bounded), and the heap does not grow across 100k hops (no leak).
- Types for `frameChannel`, `FrameLayout`, `FrameChannelOptions`,
  `ProducerFrameChannel`, `ConsumerFrameChannel`, and `RawTransport`.

### Notes

- A `frameChannel` takes ownership of the raw `send`/`onRaw` stream on its
  transport; the typed `post`/`call`/`on` plane remains free for control messages.
- The data path is zero-copy and envelope-free; the one cost on the transfer
  model is a single typed-array header per buffer hop (transient, not a copy). A
  `SharedArrayBuffer`-backed zero-header mode is planned for v1.2.0.

## [1.0.0] - 2026-07-16

Initial release -- the inline worker core.

### Added

- `defineWorker(moduleFn, options?)` -- build a Worker from a self-contained
  function via a Blob URL, with no separate file and no bundler configuration.
  Named export plus default export.
- Two transports over one Worker, routed by a single `instanceof` check with no
  allocation to discriminate:
  - **raw** (`send()` / `onRaw()`): zero-GC hot path for 60fps traffic. Transfers
    `ArrayBuffer`s instead of cloning; reuses a single-slot transfer list so the
    send path allocates nothing per frame. Buffers auto-transfer when no explicit
    transfer list is given.
  - **typed** (`post()` / `call()` / `on()`): `{t,i,d}` control-plane envelope for
    init, config, and request/response. `post()` reuses one scratch envelope;
    `call()` returns a Promise with correlation-id bookkeeping and an optional
    per-call `timeout`.
- Worker-side `ctx` mirroring the main side: `on`/`off`, `onRaw`/`offRaw`,
  `post`, `send`, `close`. `call` handlers may `reply(data, transfer?)` explicitly
  or return a value / resolving promise to auto-reply; throwing rejects the caller.
- Lifecycle: idempotent `spawn()`, re-spawnable `terminate()` that rejects pending
  calls, and idempotent `destroy()` for final teardown. `post`/`send` are no-ops
  after terminate; `call` rejects after terminate/destroy.
- `options.type` (`"classic"` default / `"module"`), `options.name`, and
  `options.onError` plus an `"error"` event for uncaught worker errors.
- Immediate Blob URL revocation: the object URL is revoked as soon as the Worker
  is constructed, so short-lived workers never leave object URLs accumulating for
  the document's lifetime.
- Full strict TypeScript declarations (`Worker.d.ts`).
- Node loopback test suite (22 cases) exercising both the main-side handle and the
  serialized worker-side runtime.
- Phosphor oscilloscope demo: off-thread waveform synthesis with double-buffered
  transferable ping-pong and a zero-allocation render loop.

[1.7.1]: https://github.com/PeshoVurtoleta/lite-worker/releases/tag/v1.7.1
[1.7.0]: https://github.com/PeshoVurtoleta/lite-worker/releases/tag/v1.7.0
[1.6.1]: https://github.com/PeshoVurtoleta/lite-worker/releases/tag/v1.6.1
[1.6.0]: https://github.com/PeshoVurtoleta/lite-worker/releases/tag/v1.6.0
[1.5.0]: https://github.com/PeshoVurtoleta/lite-worker/releases/tag/v1.5.0
[1.4.0]: https://github.com/PeshoVurtoleta/lite-worker/releases/tag/v1.4.0
[1.3.4]: https://github.com/PeshoVurtoleta/lite-worker/releases/tag/v1.3.4
[1.3.3]: https://github.com/PeshoVurtoleta/lite-worker/releases/tag/v1.3.3
[1.3.2]: https://github.com/PeshoVurtoleta/lite-worker/releases/tag/v1.3.2
[1.3.1]: https://github.com/PeshoVurtoleta/lite-worker/releases/tag/v1.3.1
[1.3.0]: https://github.com/PeshoVurtoleta/lite-worker/releases/tag/v1.3.0
[1.2.0]: https://github.com/PeshoVurtoleta/lite-worker/releases/tag/v1.2.0
[1.1.0]: https://github.com/PeshoVurtoleta/lite-worker/releases/tag/v1.1.0
[1.0.0]: https://github.com/PeshoVurtoleta/lite-worker/releases/tag/v1.0.0
