# @zakkster/lite-worker

[![npm version](https://img.shields.io/npm/v/@zakkster/lite-worker.svg?style=for-the-badge&color=latest)](https://www.npmjs.com/package/@zakkster/lite-worker)
[![sponsor](https://img.shields.io/badge/sponsor-PeshoVurtoleta-ea4aaa.svg?logo=github)](https://github.com/sponsors/PeshoVurtoleta)
![Zero-GC](https://img.shields.io/badge/Zero--GC-Engine-00C853?style=for-the-badge&logo=leaf&logoColor=white)
[![npm bundle size](https://img.shields.io/bundlephobia/minzip/@zakkster/lite-worker?style=for-the-badge)](https://bundlephobia.com/result?p=@zakkster/lite-worker)
[![npm downloads](https://img.shields.io/npm/dm/@zakkster/lite-worker?style=for-the-badge&color=blue)](https://www.npmjs.com/package/@zakkster/lite-worker)
[![npm total downloads](https://img.shields.io/npm/dt/@zakkster/lite-worker?style=for-the-badge&color=blue)](https://www.npmjs.com/package/@zakkster/lite-worker)
![Tree-Shakeable](https://img.shields.io/badge/tree--shakeable-yes-brightgreen)
![TypeScript](https://img.shields.io/badge/TypeScript-Types-informational)
![Dependencies](https://img.shields.io/badge/dependencies-0-brightgreen)
[![license](https://img.shields.io/badge/license-MIT-blue?style=flat-square)](./LICENSE.txt)

Per-frame worker channel, zero-GC in shared mode. Define a worker **inline from a function**, message it with **transferables**, and keep the main thread clean at 60fps. Zero dependencies, single file, full `.d.ts`.

## Positioning

**Not a Comlink competitor.** Comlink is Proxy-based RPC that allocates per call -- fine for request/response, wrong for a 60fps loop. `lite-worker` is the per-frame channel: the main thread stays clean for rendering and the sim ticks off-thread. In shared mode nothing allocates in steady state, and the send path reuses its transfer list and envelope (a worker-side `post()` with no transfer list makes an empty array); raw and typed messages, and so the transfer ring, leave short-lived garbage per message (receipt about 104 B on the main thread and 168 B in the worker, Node 26.8.2, measured 2026-12-21, plus a view header per ring hop: see the *Honest allocation note*).

One worker uses one extra core; the value is **a clean main thread, not parallelism**. (Parallelism is the job of [`lite-worker-pool`](https://www.npmjs.com/package/@zakkster/lite-worker-pool), a package of its own; [`mpmc`](#mpmc----jobs-for-whichever-worker-is-free-v170) shares jobs among workers that you create yourself.)

## Install

```
npm i @zakkster/lite-worker
```

## Table of contents

- [Positioning](#positioning)
- [The two transports](#the-two-transports)
- [Quick start](#quick-start)
- [Ownership: the ping-pong](#ownership-the-ping-pong)
- [API](#api)
- [frameChannel -- bounded, latest-wins frame passing](#framechannel----bounded-latest-wins-frame-passing-v110)
- [Shared mode -- the SharedArrayBuffer fast path](#shared-mode----the-sharedarraybuffer-fast-path-v130)
- [mailbox -- lossless, bounded records](#mailbox----lossless-bounded-records-v150) ([measured](#measured) against `postMessage`, Comlink, ringbuf.js and sabcom)
- [mpmc -- jobs for whichever worker is free](#mpmc----jobs-for-whichever-worker-is-free-v170)
- [adoptCanvas -- OffscreenCanvas without the footguns](#adoptcanvas----offscreencanvas-without-the-footguns-v120)
- [Constraints & gotchas](#constraints--gotchas)
- [Roadmap](#roadmap)
- [Testing](#testing)
- [What this is not](#what-this-is-not)
- [Ecosystem](#ecosystem)
- [License](#license)
- [Notice](#notice)

## The two transports

One `Worker`, two channels, chosen by what the payload is:

| | API | Envelope | Allocation | Use for |
|---|---|---|---|---|
| **raw** | `send()` / `onRaw()` | none -- the buffer *is* the message | no copy, no envelope; receipt allocates ~104 B per message (see below) | 60fps traffic: sim frames, sample blocks, pixel buffers |
| **typed** | `post()` / `call()` / `on()` | `{t,i,d}` | one scratch envelope reused on send; receipt ~104 B per message; `call` adds bookkeeping | control plane: init, config, request/response |

Discrimination is a single `instanceof` check on receipt -- an `ArrayBuffer`/view goes to `onRaw`, anything else is an envelope. No allocation to tell them apart.

Why raw is cheap, not free: transferred `ArrayBuffer`s are *moved*, not structured-cloned, so nothing is copied; and because there's no wrapper object, no envelope is allocated to carry them. `send()` reuses a single-slot transfer list internally instead of making one per frame. The typed `post()` path reuses one scratch envelope for the same reason -- `postMessage` snapshots synchronously, so reuse is safe. (On the worker side a `post()` with no transfer list passes a new empty array, by reading the code; not measured.) Receipt is not free: the library's own dispatch of one message allocates a closure. Measured on the main thread with a fake Worker: ~104 B per message for a raw or a typed message and ~48 B for a reply envelope (measured with an id that matched no pending `call()`); in the worker ~168 B per raw or typed message (Node 26.8.2, measured 2026-12-21, 3 runs with the same result, quiet host, minimum over windows). Your own handler's allocations come on top.

On top of these two, `frameChannel` moves frames (the newest one wins), `mailbox` moves records (every one arrives, in order), and `mpmc` hands jobs to whichever worker is free.

## Quick start

```js
import { defineWorker } from "@zakkster/lite-worker";

// The body is serialized to a Blob URL. It is self-contained: it cannot close
// over anything from this module. It receives its channel as `ctx`.
const sim = defineWorker((ctx) => {
  let state = new Float64Array(1024);

  // control plane
  ctx.on("configure", (cfg) => { /* ... */ });

  // request/response -- the returned array is copied, so the worker keeps its own
  ctx.on("snapshot", () => state);

  // hot path: fill an incoming buffer and transfer it straight back
  ctx.onRaw((buf) => {
    const f = new Float64Array(buf instanceof ArrayBuffer ? buf : buf.buffer); // wrap the buffer, never copy it
    for (let i = 0; i < f.length; i++) f[i] = Math.sin(i);
    ctx.send(f); // buffer auto-transferred
  });
});

sim.spawn();

// per-frame: transfer a buffer in, get one back -- nothing is copied (receipt ~104 B per message)
sim.onRaw((buf) => { /* draw from buf, then send it back next frame */ });
sim.send(new Float64Array(1024));

// occasional control/RPC
sim.post("configure", { seed: 42 });
const snap = await sim.call("snapshot");

sim.terminate();  // reusable -- spawn() again to restart
sim.destroy();    // idempotent final teardown
```

## Ownership: the ping-pong

`send()` **transfers** the buffer, so after `send(buf)` your `buf` is detached -- you no longer own it. The worker fills it and transfers it back to your `onRaw`. Hold two buffers and ping-pong them (one in flight, one being drawn) to keep both threads busy without allocating. See `demo/oscilloscope.html` in the [repository](https://github.com/PeshoVurtoleta/lite-worker) (not in the npm package) for a working pool.

## API

`VERSION` is exported as a `string` constant, kept in three-place sync with `package.json` and `CHANGELOG.md`.

### `defineWorker(moduleFn, options?) -> WorkerHandle`

Serializes `moduleFn` into a Blob URL. The worker is created lazily on `spawn()`.

- `moduleFn(ctx)` -- self-contained; **cannot** reference outer scope or use bare `import`.
- `options.type` -- `"classic"` (default, widest support) or `"module"` (ESM inside the worker; needs a browser that supports module workers from Blob URLs).
- `options.name` -- devtools label.
- `options.onError(err)` -- uncaught worker errors (also emitted as the `"error"` event).

### `WorkerHandle` (main thread)

- `spawn(): this` -- create the Worker. Idempotent while spawned; throws if destroyed.
- `send(buffer, transfer?)` -- raw transfer. Buffer auto-transferred when `transfer` is omitted; a view over a `SharedArrayBuffer` is sent as shared memory, not transferred. No-op before spawn / after terminate.
- `onRaw(fn) -> off` / `offRaw(fn)` -- raw buffers from the worker.
- `post(type, data?, transfer?)` -- fire-and-forget typed message.
- `call(type, data?, { transfer?, timeout? }?) -> Promise` -- request/response. Rejects on handler throw, missing handler, timeout, terminate, a payload or a reply that cannot be cloned, a worker error, or a worker that failed to start. Allocates -- don't use per frame.
- `on(type, fn) -> off` / `off(type, fn)` -- typed pushes from the worker. Handlers of `on`, `onRaw` and `on("error")` run by the [dispatch rule](#ctx-worker-side) below.
- `terminate(): this` -- stop the worker, reject pending calls, retire the [mailbox](#mailbox----lossless-bounded-records-v150) lanes built on the handle; handle stays re-spawnable. Its jobs in a joined [`mpmc`](#mpmc----jobs-for-whichever-worker-is-free-v170) queue go to the other workers; after `spawn()`, join again. A `frameChannel` consumer you keep on the handle then reads the next worker's producer. If it throws, call it again.
- `destroy()` -- idempotent full teardown. After it `spawn()`, `mailbox()` and `frameChannel()` throw, and `call()` rejects. The handle is marked destroyed first: if the canvas adoption's teardown throws, the handle stays destroyed, its handlers and channels are still cleared, and the error comes out of `destroy()`. If `destroy()` throws, call it again: it ends what the first call did not reach.
- `spawned` / `destroyed` -- booleans.

### `ctx` (worker side)

Symmetric: `on(type, (data, reply?) => ...)`, `off`, `onRaw`, `offRaw`, `post`, `send`, `close()`.

For a `call`, return a value or a promise, or call `reply(data, transfer?)`. The first value, reply or error wins.

- **Dispatch rule.** A message calls at most as many handlers as there were when it started; each one still registered when its turn comes runs once, in registration order. A handler added meanwhile, also one that takes itself off and registers again, waits for the next message, unless it takes the place of a handler that had not run yet and was removed meanwhile. So a handler that takes itself off and registers again gets each message once, unless a handler that had not run yet was removed in the same message: then it can run again in that one's place. A handler registered again counts from its newest registration. It holds for `on`, `onRaw` and `on("error")` on the handle, and for `on` and `onRaw` here.
- **No value.** When every handler of that `call()` has finished and none gave a value, it resolves with `undefined`.
- **Replying later.** Declare the parameter: `(data, reply) => ...`. The `call()` then waits for it; if `reply` is never called, it waits until its `timeout`, or for good without one. `(...args)`, `arguments[1]` and a default value on either parameter do not count as declared.
- **A reply is copied**, so the worker keeps its own array; a view over a `SharedArrayBuffer` arrives as shared memory instead. To move the array's buffer, pass the list: `reply(view, [view.buffer])`.
- **A handler that throws, or whose promise rejects, rejects its own `call()`** and no other, whatever was thrown. The caller gets an `Error`; its `name`, `message` and `stack` arrive as strings. A throw in a later callback (a timer) is an uncaught worker error: it goes to `onError` and rejects every pending `call()`.

For a `post`, a handler that throws, or returns a native promise that rejects, sends one `"error"` message `{ message }` to the main thread: listen with `on("error", fn)`; `onError` is not called. A rejection is also thrown again inside the worker as an `unhandledrejection`, even if the handler had already caught that promise, and a Node worker thread with default flags ends on it.

## frameChannel -- bounded, latest-wins frame passing (v1.1.0)

The ping-pong above is the right pattern, but you shouldn't have to hand-roll the buffer accounting. `frameChannel` does it: a fixed pool of pre-allocated ArrayBuffers cycles producer->consumer and back via transfer, with **latest-wins backpressure**. If the consumer falls behind, intermediate frames drop instead of queueing, so a slow consumer cannot make memory grow.

```js
// worker side (the producer): free-run a sim, publish frames
const sim = defineWorker((ctx) => {
  const N = 1024;
  const ch = ctx.frameChannel(1, { role: "producer", capacity: N }); // stride 1, Float32
  let phase = 0;
  setInterval(() => {
    phase += 0.06;
    // produce() returns false when the pool is momentarily exhausted -- the frame
    // is dropped (latest-wins) and the sim just advances. It never blocks or queues.
    ch.produce((s) => { for (let i = 0; i < N; i++) s[i] = Math.sin(i / N * 6.283 * 4 + phase); });
  }, 8);
}).spawn();

// main side (the consumer): draw the freshest frame each rAF
const scope = sim.frameChannel(1, { role: "consumer", capacity: 1024 });
function draw() {
  const frame = scope.read();   // Float32Array | null -- cached, allocation-free
  if (frame) { /* ...draw frame... */ }
  requestAnimationFrame(draw);
}
requestAnimationFrame(draw);
```

**Layout.** A number is a Float32 stride (floats per instance), `{ stride, capacity }` is the same but self-contained, and `{ bytes }` is a generic byte buffer. The stride form mirrors lite-gl's `LAYOUT` (`POINT: 8`, `QUAD`/`LINE: 9`): a channel built with `{ stride: LAYOUT.POINT, capacity: N }` holds a `Float32Array` of exactly `capacity * stride`, so a projected instance field moves across the worker boundary unmodified -- same interleaving, same `i * stride` indexing, no repack.

**`{ bytes }` alignment.** A byte channel uses `Uint8Array` views, which need no alignment, so *any* positive byte length is legal -- including odd, non-multiple-of-4 lengths like `{ bytes: 7 }`. In shared mode the Int32 seqlock header is aligned at offset 0 and the slot views stay byte-addressable, so an odd byte length is legal there too. Stride (`f32`) layouts are `capacity * stride * 4` bytes by construction and are always 4-aligned.

**Pool size.** `count` (default 2) is the number of buffers that ping-pong. Two is a double buffer (one drawn, one filled); three gives the producer a deeper pipeline before it starts dropping. Memory is `count` buffers; only building another end can add to them (see below). The producer's `count` is the one that counts: a consumer takes it over in shared mode, and its own `count` then reads the producer's. The ends may differ in `mode`. A consumer with `mode: "transfer"` refuses shared memory; a producer with `mode: "auto"` then goes to the ring for good and sends its newest frame again (not when exactly 2^32 frames have been published: its counter reads 0 then and nothing is sent), so `mode` and `shared` of a producer can change. With `mode: "shared"` the producer does not give way: once the refusal has arrived, `produce()` returns `false` until some consumer has taken the memory, and `true` from then on.

A consumer in shared memory beside a `"transfer"` one, also one with `mode: "shared"`, goes to the ring too: it gets the producer's newest frame again, its `onFrame` starts to fire, `produce()` can now return `false` when no buffer is free, and `received` and `lastFrame` then count its ring frames. After the switch the producer keeps no frame for a consumer that is built later: it reads `null` until the next `produce()`.

**Replacing an end.** Either end can be built again on the same transport.

- **The consumer.** `dispose()` the old one and build the next. On the ring, the buffer it held is lost, and so are the frames still on their way to it, unless the next one is built before they arrive; the producer replaces exactly the lost buffers when the next consumer is built, or at the `dispose()` if another one is still there. Until then `produce()` returns `false` once no buffer is free. A producer you keep on the main thread serves the next worker's consumer in the same way. This needs a transport with `post` and `on`. On a bare `{ send, onRaw }`, build the consumer before the producer's first frame; each consumer you replace there costs the producer at least the buffer it held, until no frame arrives at all.
- **Two consumers at once.** You can build the next consumer before you `dispose()` the old one. While both live, both read every frame, and either can go first. A ring consumer that had a frame posts one small message when it is disposed, and the producer replaces that buffer if no other consumer holds it. This needs `post` and `on`; on a bare `{ send, onRaw }` a disposed consumer still costs the buffer it held. If an `onFrame` throws, the consumers built after that one miss the frame, and also lose the frame they hold until the next one arrives: `read()` gives an empty view, `readInto()` returns `false` and `hasNew` is `false`. In 1.5.0 and before, two consumers at once could stop the channel.
- **Do not transfer a frame's buffer yourself.** It belongs to the channel; copy with `readInto()`. A buffer you send away is lost until the next consumer is built, or one of two (one that had a frame) is disposed: when `count` - 1 of them are gone, one more frame arrives and then `produce()` returns `false`, with no error (LEDGER E18).
- **The producer.** `dispose()` the old one, before or after you build the next, or `terminate()` the worker and `spawn()` it again. A consumer you keep then reads the new producer. In shared mode `read()` goes on giving the old producer's last frame until the new one is attached, then `null` until its first frame. Without `dispose()` or `terminate()`, a shared consumer stays on the old producer; `terminate()` reaches only consumers built on the handle itself, not on an object of your own around it.
- **Memory.** A ring producer built for a consumer you keep also takes in the old producer's buffers: one more than `count` at rest, and up to `count` more with every replacement while the producer runs fast.
- **When a kept shared consumer does not follow.** It stays on its last frame when the new producer was disposed before its offer arrived (it takes the one after that), or when another consumer took the new producer while the old one was still live. `dispose()` the consumer and build it again. It follows a ring producer at its first frame.
- **Two channels on one transport need different byte lengths.** Messages carry no channel name. Two rings of one size take each other's buffers, in the same direction or in opposite ones: frames go astray, `send()` throws, or buffers go back and forth without end. One channel with `mode: "auto"` and one with `mode: "transfer"`, of one size and in the same direction, no longer work side by side: the second refuses the first one's memory, the first one's producer goes to the ring, and its consumer then reads the other channel's frames while `produce()` returns `true`, with no error. In shared mode a new consumer can attach to the other channel's producer, a kept one whose producer ended takes the next producer of its size, and two channels rebuilt in the other order are swapped.
- **Use one version of lite-worker at both ends.** `ctx.frameChannel()` has the page's. With 1.4.0 at one end and 1.5.0 or later at the other, a channel whose ends are replaced can stop; beside 1.6.1 or later a `"transfer"` consumer of an `"auto"` or `"shared"` producer gets no frame while `produce()` returns `true`, with no error (seen in runs of 1.5.0 and 1.6.1, not pinned by a test; 1.7.0 has the `frameChannel` code of 1.6.1, and 1.7.1 changed nothing in it that passes between the two ends; other pairs not run). What two releases do on one `mailbox` lane is in its Zero-GC design notes.

**API.** Producer: `produce(fill) -> boolean` (false = dropped), `free`, `published` (shared), `dispose()`. In shared mode a `produce()` of the same channel inside `fill`, directly or through a callback, returns `false`: its `fill` is not called, and the outer frame is published whole. Up to 1.7.0 a consumer could then read a mix of the two frames, and `torn` did not count it (LEDGER B50): with 1.7.0 or older, do not nest them. `fill` must be synchronous: in shared mode, what it writes after an `await` lands in a frame that is already published. Consumer: `read() -> view | null`, `readInto(dst) -> boolean`, `hasNew`, `dropped`, `torn` (shared), `received`, `lastFrame`, `dispose()`. Both expose `stride`, `capacity`, `byteLength`, `count`, `kind`, `role`.

**Consumer telemetry (v1.4.0).** `received` and `lastFrame` are the consumer-side mirror of the producer's `published`/`free`. In the **transfer** ring `received` is arrival-driven -- one increment per raw frame past the byteLength guard -- so `received == frames delivered to onFrame == frames the producer sent` (torture T4 pins this across every ratio x count case), and `lastFrame` mirrors it (`-1` before the first arrival). In **shared** mode there is no arrival event, so `received` is **read-driven**: it reports the frames observed as of the last `read()`/`readInto()`, not the frames published -- it is *not* a delivery or drift counter (use the producer's `published`, or `dropped`, for that). `lastFrame` there is the `FRAMES` seqlock value at the last read (`-1` before the first read). Both start again when a shared consumer goes over to a new producer. When it goes over to the ring they count the ring frames it has got: from 1, or on from where they were if it was on the ring before. Both fail closed: `0`/`-1` before any activity, never `null`.

**Honest allocation note.** The data path is genuinely zero-copy (buffers are transferred, never cloned) and envelope-free (a raw buffer arriving at the consumer *is* a frame; arriving at the producer *is* a recycle -- direction carries the meaning, so there's no tag object). Beyond the receipt dispatch (about 104 B per message, see *Why raw is cheap, not free*), the cost on the transfer model is a single typed-array *header* per buffer hop: transfer hands each side a fresh `ArrayBuffer` identity, so the view can't be cached across the boundary. `read()` itself is allocation-free (the view is cached until the next frame swaps in). That header is a few dozen bytes (nominal) of transient garbage per hop -- not a data copy -- so retained memory stays flat (gated by `npm run gate`: under 8 B retained per frame in steady state); `bench/frame-soak.mjs` reports throughput over a long run, not gated. A `SharedArrayBuffer`-backed mode that removes the per-hop header entirely landed in v1.3.0 -- see [Shared mode](#shared-mode----the-sharedarraybuffer-fast-path-v130). Worth knowing before you reach for it: those headers are transient garbage rather than retained memory, so the measured retention is the same either way; what shared mode actually removes is the message traffic.

**One channel owns the raw stream.** A `frameChannel` takes over `send`/`onRaw` on its transport; don't also use them directly while it's live. The typed plane (`post`/`call`/`on`) stays free for control messages like config.

**OffscreenCanvas is the complement, not a competitor.** If your only consumer is a canvas, `transferControlToOffscreen()` hands it to the worker and the worker draws its own frames -- the data never crosses back, so you don't need a channel at all. `frameChannel` is for when the frames *must* reach another thread: the main thread (for DOM or main-only APIs) or a second worker. The demo in the repository shows both side by side -- tab one draws on the main thread through `frameChannel`, tab two transfers the canvas and draws on the worker with the main thread idle.

## Shared mode -- the SharedArrayBuffer fast path (v1.3.0)

The transferable ring is the default and always works. Where the page is **cross-origin isolated**, `frameChannel` can instead put the frames in a `SharedArrayBuffer` and publish them with an `Atomics` seqlock -- the sim writes one slot while the consumer reads another, and a publish is five atomic ops. In steady state there is **no `postMessage` traffic on the data path at all**.

```js
// Nothing changes at the call site -- mode defaults to "auto".
const ch = ctx.frameChannel({ stride: 8, capacity: 4096 }, { role: "producer" });
ch.mode;    // "shared" when it negotiated the SAB, "transfer" otherwise
```

- **It negotiates itself.** The producer allocates the SAB and hands it over through a reserved typed message; the consumer starts on the transferable ring and upgrades in place when it arrives. Construction order doesn't matter (a late consumer announces itself and the producer re-sends), and if anything is missing -- no `SharedArrayBuffer`, no isolation, or a transport without the typed plane -- both sides just stay on the ring. One case does not: if the consumer has no memory left for its views of the shared memory, the error comes out where the offer arrives (over a `Worker`: in its message handler) and that consumer reads no frame, while an `"auto"` or `"shared"` producer goes on and `produce()` returns `true`. A second consumer built before the offer can miss it too. `dispose()` the consumer and build it again (seen in probes, not pinned by a test; LEDGER F36). **The ring is the default; the SAB is the earned upgrade.**
- **The deployment tax is real.** `SharedArrayBuffer` requires cross-origin isolation, which means serving `Cross-Origin-Opener-Policy: same-origin` and `Cross-Origin-Embedder-Policy: require-corp`, and it will break cross-origin embeds that don't send CORP/CORS headers. That's a deliberate opt-in, not something to switch on casually. Pass `mode: "shared"` to make it a hard requirement (it throws when this side cannot share, and it does not check the other end) or `mode: "transfer"` to opt out entirely. On a consumer, read `mode` after the first frame. A producer with `mode: "shared"` that only `mode: "transfer"` consumers heard keeps `mode` `"shared"` and gets `false` from `produce()`.
- **Reading.** `read()` returns a view onto live shared memory -- for a renderer that immediately uploads it (`bufferSubData` straight from the view: sim in the worker, one copy total) and can accept a frame the producer is already refilling. To keep or compare a frame, use `readInto(dst)`: it copies, re-checks the seqlock, and makes up to 4 tries. `torn` counts those a publish landed in, plus `read()` calls that met a publish in progress. `false` means nothing is published yet or every try lost. After `false`, `dst` may hold part of a lost try: to keep the last frame, read into a second buffer and swap on `true`. A worker killed (`terminate()`) in the middle of a publish can leave a consumer that stays with `false` from `readInto()` until a new producer is attached: call `spawn()` on the same handle and build the producer again, or use `read()` meanwhile (seen in runs, not pinned by a test; LEDGER E32). A `read()` that meets a publish can leave `hasNew` true for the frame it just gave; `readInto()` does not. The copy is tear-free by ARM's rules (x86: its load order) and V8's code, not by the JS spec, where a copy that races with a write has no guarantee.
- **Live-view boundary.** In **transfer** mode the view `read()` returns is yours until the next frame arrives; then its buffer goes back to the producer, and over a real worker the view detaches (length 0). In **shared** mode the slot held a complete frame when `read()` looked; the producer refills it on the `count`-th `produce()` after the one that wrote it, which can be while you read, and nothing tells you. A higher `count` makes that later, not impossible. Either way, do not hold the view across a yield. Use `readInto(dst)` for data you keep.
- **Backpressure is unchanged.** Latest-wins either way. In shared mode the writer always has a slot, so `produce()` returns `true` (`false` after `dispose()`, inside a `fill` of the same channel, or, while no consumer has taken the memory, from a `mode: "shared"` producer that a `mode: "transfer"` consumer has refused and from an `"auto"` one that could not allocate the ring's buffers for such a consumer; the next consumer that is built makes the `"auto"` one try again) and an unread frame is superseded in place; there `dropped` counts, at each read, the frames published since this consumer attached that it never saw. It goes on when the consumer goes over to a new producer, and takes in the old one's unread frames, also a ring frame that was never read. It does not count a frame that an old ring producer sends after this consumer has gone over to the next, shared one: `dispose()` the old one first if the count matters. Nor a ring frame that was sent away, if you called `read()` on what was left of it (the first seen in a probe, not pinned by a test; LEDGER E23).
- `frameChannel` uses reserved `lw:fc:sab`/`lw:fc:hello` typed message types -- don't send those yourself. They carry the SAB handshake, the end of a shared producer, the count of the ring's lost buffers and the refusal of shared memory by a `mode: "transfer"` consumer, so a `mode: "transfer"` consumer posts one too when it is built, and a ring consumer that had a frame posts one when it is disposed.

**What it actually buys you, measured.** The gate's hard pass bar is *retention*; the throughput it prints is informational and varies run to run. One `npm run gate` of 1.7.0 (2026-12-27, Apple M4 Pro, Node 26.8.2 -- your absolute numbers will differ, so re-run it on your own hardware):

```
[1] transferable ring   0.13 B retained/frame  - several million frames/s
[2] shared (SAB) mode   0.65 B retained/frame  - several million frames/s - torn=0
    shared vs transferable: 1.21x throughput in this run, zero postMessage traffic
```

Retention is the claim the gate enforces: both modes stay well under its 8 B/frame bar. In 12 runs of 1.7.0, in turn with 1.6.1, the ring read 0.00 to 0.15 B and shared mode 0.65 B; in 3 runs of 1.7.1 (2026-12-30) 0.13 B and 0.07 B. The gate reads 10,000 frames once, so on a busy machine it can also give no reading ("inconclusive", which counts as a failure) or a wrong one, with nothing retained: it did so for 1.6.1 and for 1.7.0, whose `frameChannel` code is the same. Run it alone. Absolute frames/s are machine- and load-dependent and move around between runs -- treat shared as usually faster than the ring, not a fixed multiplier (reported, not gated, one unpaired reading per run: about 1.2x to 1.7x in some 40 runs of December 2026 on this machine, 0.97x to 1.70x in 27 more on 2026-12-27 with the machine busy, up to about 2.1x in August), and re-run the gate for your own hardware. `torn=0` here is the synchronous gate producer. The run against a real second thread is torture tier FT (`test/torture/frame-tear.mjs`): its no-re-check control must tear on every CPU, and its control without the ARM fix must tear on arm64.

Note what the retention numbers *don't* say. Both modes sit far under the gate's limit, because the ring's per-hop view header is **transient garbage, not retention** -- a surviving-allocation gate can't see it, and neither mode retains anything per frame. The honest wins for shared mode are throughput and the disappearance of message traffic, not a lower retained-bytes number. If you were expecting "SAB finally makes it zero-alloc": the ring was already there on retention.

## mailbox -- lossless, bounded records (v1.5.0)

`frameChannel` drops what the consumer had no time for. That is right for frames and wrong for input events, commands, jobs and log records. `mailbox` is the other half: a lane of fixed capacity with one producer and one consumer, where every accepted record is delivered **once and in order**, and a full lane says so instead of dropping or growing.

The usual pairing is both at once -- commands in through a mailbox, frames out through a `frameChannel`:

```js
import { defineWorker, mailbox } from "@zakkster/lite-worker";

const sim = defineWorker((ctx) => {
  const N = 1024;
  const frames = ctx.frameChannel(1, { role: "producer", capacity: N });
  let gain = 1, phase = 0;

  const commands = ctx.mailbox({ capacity: 256, words: 2, type: "f64" }, {
    role: "consumer",
    onRecord(view, offset) {              // [op, value], valid only inside this call
      if (view[offset] === 1) gain = view[offset + 1];
    }
  });

  setInterval(() => {
    commands.drain();                     // every command so far, in order, then one step
    phase += 0.06;
    frames.produce((s) => { for (let i = 0; i < N; i++) s[i] = gain * Math.sin(i / N * 25 + phase); });
  }, 8);
}).spawn();

const commands = sim.mailbox({ capacity: 256, words: 2, type: "f64" }, { role: "producer" });
const scope = sim.frameChannel(1, { role: "consumer", capacity: 1024 });

const todo = [];                          // flat: op, value, op, value, ...
let next = 0;
function setGain(v) { todo.push(1, v); }

function frame() {
  // push() copies `words` elements from an offset. Stop at the first one not taken.
  while (next < todo.length && commands.push(todo, next) === mailbox.OK) next += 2;
  if (next === todo.length) { todo.length = 0; next = 0; }

  const f = scope.read();
  if (f) { /* ...draw f... */ }
  requestAnimationFrame(frame);
}
requestAnimationFrame(frame);
```

**Build both ends with the same layout and the same `id`.** A new producer returns `FULL` until its consumer exists and has replied, so `FULL` right after construction is normal: keep the record and push it again later. `OK` means accepted, not delivered.

### Building an end

`handle.mailbox(layout, options)` on the main thread, `ctx.mailbox(layout, options)` in the worker, or `mailbox(transport, layout, options)` with either of them as the transport.

| `layout` | | |
|---|---|---|
| `capacity` | required | records the lane holds, a power of two up to 2^28, within the size limit below |
| `words` | required (slab lane: default 0) | elements per record |
| `type` | `"i32"` | or `"f64"`. An i32 lane stores `ToInt32` of each value, unchecked |
| `slotWords` | none | makes it a [slab lane](#records-of-different-sizes-the-slab-lane) |

The ring, with the slab if there is one, holds at most 2^30 bytes.

| `options` | | |
|---|---|---|
| `role` | required | `"producer"` or `"consumer"` |
| `onRecord` | required on a consumer | called once per record; consumer only |
| `id` | `0` | lane id, 0 to 2^30 - 1. Unique per role on one transport, so one id can serve both directions |
| `mode` | `"auto"` | `"auto"`, `"shared"` or `"transfer"`, [below](#the-two-paths) |
| `wake` | `"auto"` | `"manual"` makes `watch()` return `false`; consumer only |

Unknown or inherited keys throw at construction, as does every other bad value.

### Producer

- `push(src, offset) -> code` -- copies `words` elements of `src` from `offset`. `src` must be a plain typed array or plain array; its length and values are not checked.
- `dispose()` -- ends this side and frees the id. Records already accepted still reach the consumer.

| Code | | Was the record accepted? | What to do |
|---|---|---|---|
| `mailbox.OK` | 0 | yes | |
| `mailbox.FULL` | 1 | no | no room, or no consumer has replied yet: push it again later |
| `mailbox.SLAB_EXHAUSTED` | 2 | | reserved, never returned |
| `mailbox.SLOT_TOO_SMALL` | 3 | no | `pushSlab()` only: the length is not an integer in 0 to `slotWords` |
| `mailbox.RETIRED` | 4 | no | the lane has ended: [what to build again](#when-one-end-goes-away) |
| `mailbox.REJECTED` | 5 | no | the consumer refused the shared memory of a `"shared"` lane |

The same constants are on `ctx.mailbox`. They are not on `handle.mailbox`.

### Consumer

- `onRecord(view, offset)` -- the record is `view[offset]` to `view[offset + words - 1]`, valid only inside the call. Copy what you keep.
- `drain() -> count` -- delivers every record that is here now. It never waits.
- `watch() -> boolean` -- delivers records as they arrive, with no `drain()` calls of your own.
- `unwatch()`, `watching` -- stop, and whether it is on. A delivery that is running finishes first: called inside `onRecord`, the records that were there when it began still arrive. Later ones stay for `drain()` or the next `watch()`.
- `dispose()` -- ends this side; nothing more is delivered.

Use `drain()` when you already have a loop: a render frame, a simulation step. Use `watch()` when you do not, and check what it returns:

```js
if (!results.watch()) {
  // no Atomics.waitAsync here: drive it yourself
  const tick = () => { results.drain(); requestAnimationFrame(tick); };
  tick();
}
```

- `watch()` returns `false` when there is no `Atomics.waitAsync` (on the message path too), with `wake: "manual"`, and on a lane that was disposed, terminated or has failed closed.
- It never calls `onRecord` before it returns: the first delivery comes in a microtask.
- It sleeps while the lane is empty: no timer, no frame loop. On shared memory it sleeps again as soon as the lane is empty: a burst that is all there when it wakes costs one wake, and one that a producer thread is still writing can cost several. On the fallback it runs about once per record. While records keep coming it gives the event loop a turn between passes.
- It stays on when a producer is disposed, and serves the next one. `terminate()` ends it.
- A sleeping consumer does not by itself keep a Node process alive.

**If `onRecord` throws**, that record is not counted as delivered and comes again with the next `drain()`. From `drain()` the error reaches you as a normal throw. Under `watch()` it ends the watch and surfaces as an unhandled rejection, which by default ends a Node process. A transport `post()` that throws surfaces as an unhandled rejection too, but does not end the watch: it is tried once more, then waits for the next event.

### State, on both ends

- `pending` -- records not yet delivered. On the producer it is never too low, and on the fallback it lags by one acknowledgement; on the consumer it is what the next `drain()` delivers if nothing else arrives. It is **`null`** when that end can no longer tell (retired, refused, failed closed, disposed). `null` is not zero: test "all delivered" with `pending === 0`.
- `mode` -- as configured until the two ends have agreed or a consumer has taken a record as a message, then `"shared"` or `"transfer"`. A producer whose consumer could not map the memory keeps its configured `mode`; its `attached` is `false`.
- `attached` -- `true` while this end uses the shared memory. A consumer built after another one ended can read `true` (and `mode` `"shared"`) on memory its producer has given up: an `"auto"` producer's records then come as messages, and none is lost.
- `role`, `id`, `capacity`, `words`, `slotWords` (0 on a fixed lane), `type`, `byteLength`.

### The two paths

- **Shared.** With `SharedArrayBuffer` and [cross-origin isolation](#shared-mode----the-sharedarraybuffer-fast-path-v130), records go through a ring in shared memory: Leslie Lamport's single-producer / single-consumer queue (Paul Adenot's [`ringbuf.js`](https://github.com/padenot/ringbuf.js) is the web's reference for it). The ends agree on it with a few messages; records pushed before that travel as messages and arrive first, so the switch loses nothing and keeps the order.
- **Fallback.** Without it, each record is one message, and a credit window of `capacity` records keeps the lane bounded: `push()` returns `FULL` when it is spent, and the consumer's acknowledgements refill it. There is one per `drain()` that delivered something, and under `watch()` about one per record.

`mode: "auto"` takes the first where it can and the second otherwise. `"shared"` throws at construction without shared memory, and gives `REJECTED` if the consumer refuses it. A `"shared"` consumer still takes messages from a producer that offers no shared memory. `"transfer"` is always the fallback. If the consumer cannot map the shared memory (no memory left for a view of it), that producer's records go as messages, in mode `"shared"` too: none is lost and `push()` does not give `REJECTED`. The error is thrown where the offer was handled (over a `Worker`: in its message handler, or out of the `drain()` that took an offer which had to wait; under `watch()` that one is an unhandled rejection), and for that producer the lane then normally stays on messages.

### Records of different sizes: the slab lane

With `layout.slotWords` each record also carries a payload of 0 to `slotWords` elements, beside its `words` fixed ones. The producer then has `pushSlab()` instead of `push()`, and `onRecord` gets five arguments:

```js
const LANE = { capacity: 64, words: 1, slotWords: 512 };   // i32: [kind], then up to 512 elements

// producer: payload src[0 .. n), fixed elements meta[0 .. words)
const code = out.pushSlab(src, 0, n, meta, 0);

// consumer
onRecord(view, offset, length, meta, metaOffset) {
  const kind = meta[metaOffset];
  keep.set(view.subarray(offset, offset + length));        // both views: only inside this call
}
```

Offsets and lengths are in elements of the lane's type. Each record owns one slot of `slotWords`, so there are always as many slots as records. On a lane with `words: 0` leave the last two `pushSlab()` arguments out. `subarray()` makes a short-lived view for each record; a plain loop makes no garbage once V8 has optimized it. Time per record with `set()` against the loop: 4 elements under `watch()` 2.8 times as long; 64 elements 0.63 to 0.64 in a loop on `drain()`, but 1.15 to 1.47 under `watch()` or with 64 records per `drain()`; 256 elements 0.41 to 1.01 (medians, two runs, `i32`, Apple M4 Pro, Node 26.8.2, 2026-12-30, a shared machine).

### When one end goes away

| What happens | Producer | Consumer |
|---|---|---|
| producer `dispose()` | `push()` returns `RETIRED` | delivers what was accepted, then serves the next producer with that id |
| consumer `dispose()` | `RETIRED` once the news arrives, if it had attached or sent anything; else it waits for the next consumer | delivers nothing more |
| `handle.terminate()` | one on the main thread returns `RETIRED` | one on the main thread still delivers what had arrived |
| a thread dies on its own (`ctx.close()` or a crash, with no `dispose()`) | not told: runs to `FULL` and stays there until `terminate()` | not told: waits; `drain()` delivers what was there (under `watch()` it comes by itself, at the latest at `terminate()`) |

- **After a consumer ends, build both ends again**, unless the producer had neither attached nor sent anything. Up to `capacity` records on each path can have been accepted and never delivered.
- **After a producer's `dispose()`, build only a new producer.** The consumer delivers the old one's records first; until then the new one gets `FULL`.
- **After `terminate()`, build both ends again.** It ends every lane on the handle and frees the ids. A consumer on the main thread delivers what had arrived, then serves no later producer; records still on their way as messages are lost, with any shared-memory records behind them. Lanes built after it belong to the next `spawn()`.
- A consumer that finds the lane's state impossible (a corrupt position, a record of the wrong shape) **fails closed**: it delivers nothing more, `pending` is `null` and the producer gets `RETIRED`. The consumer keeps its id and refuses every later producer until you `dispose()` it; then build both ends again. The same happens when the memory for a fixed lane's fallback records cannot be allocated: the error is thrown in the consumer's message handler, and accepted records that were not delivered are lost.

### Limits

- **One producer and one consumer per lane.** A second live end with the same id and role on one transport throws. Use one transport object per channel: two wrappers around one port cannot see each other's lanes.
- **Both ends need the same layout.** When they differ, a `"shared"` lane is `REJECTED`, and an `"auto"` lane goes to the fallback. On either, a record of the wrong shape that was accepted as a message fails the consumer closed, and up to `capacity` accepted records are lost. Ends that differ only in `capacity` are not told apart on the fallback; a producer with the larger one can then overflow the consumer, which fails closed.
- **Do not push from inside the source.** A getter or `Proxy` as `src` that pushes on the same lane during the copy can lose or mix records.
- **The transport must deliver every message, once and in order**, and its `post()` must throw only when it did not send. A real `Worker` does; a transport of your own has to.
- **Slab lanes**: two ends that differ only in `capacity` are refused (`REJECTED`) only when the producer's `mode` is `"shared"`, as on a fixed lane; a `BigInt` or `Symbol` length throws a `TypeError` with the lane unchanged; `words: -0` is taken as 0 and reported as `-0`; a fixed lane reports `slotWords` 0, which is not valid as input.
- `lw:mb:*` typed message types are reserved -- don't send those yourself. The raw plane stays free.

### Measured

What a lane has and batching does not: a bound, and a producer that is told when there is no room. **If you need neither, put your records into batches and `postMessage` those.** Batches (256 records per message, 16 of the full-size ones) were ahead of the lane in 48 of the 60 cases measured on Node, Chromium and Firefox, level in 9 and behind in 3. One record per message was behind it in 52, level in 4 and ahead in 4. In Safari and Chrome, run by hand, 14 cases each: batches ahead in 10 and 13, level in 4 and 1, behind in none; one record per message behind in 11 and 12, level in 1 and 1, ahead in 2 and 1. (Records per second; in the two paced cases on Node, CPU per record. How long a record waits in a batch was not measured.)

Small records (4 x Int32), main thread to worker, as fast as they go. Records per second, as a ratio to the lane over shared memory; each range is the lowest and the highest of three runs. The Safari and Chrome columns come from the bench against `postMessage` alone (cell F1, run by hand); the other columns from the comparison:

| | Node 26 | Chromium 151 | Firefox 153 | Safari 27.2 | Chrome 159 |
|---|---|---|---|---|---|
| **`mailbox`, shared memory** | 1 (about 30M/s) | 1 (about 55M/s) | 1 (about 37M/s) | 1 (about 27M/s) | 1 (about 53M/s) |
| **`mailbox`, fallback over messages** | 0.018 to 0.019 | 0.0072 to 0.0074 | 0.0039 | 0.014 to 0.015 | 0.0068 to 0.0069 |
| `postMessage`, one record each | 0.078 to 0.085 | 0.017 to 0.018 | 0.014 | 0.048 to 0.049 | 0.017 |
| `postMessage`, 256 records each | 1.93 to 1.94 | 1.89 to 1.94 | 1.45 to 1.47 | 1.30 to 1.39 | 1.94 to 1.96 |
| ringbuf.js 0.4.0, one record at a time | 0.73 to 0.75 | 0.47 to 0.48 | 0.60 to 0.61 | not run | not run |
| ringbuf.js 0.4.0, 256 at a time | 2.03 to 2.06 | 2.90 to 2.94 | 2.20 to 2.23 | not run | not run |
| sabcom 0.1.232, one record each | 0.092 to 0.093 | 0.057 to 0.059 | 0.0025 to 0.0026 | not run | not run |
| sabcom 0.1.232, 256 records each | 1.53 to 1.54 | 1.45 to 1.48 | 0.47 to 0.48 | not run | not run |
| sabcom, `writeSync()` on the main thread, one record each | 0.26 | a page cannot | a page cannot | a page cannot | a page cannot |
| sabcom, `writeSync()` on the main thread, 256 records each | 1.90 to 1.92 | a page cannot | a page cannot | a page cannot | a page cannot |
| Comlink 4.4.2 | not its job: it makes calls | | | | |

- A lane has no batch push, so the rows of 256 have no counterpart on it. From worker to main sabcom's batches read 1.78 to 1.80 on Node, 2.27 to 2.31 in Chromium and 0.49 to 0.50 in Firefox.
- Nothing bounds the two `postMessage` rows: what the consumer has no time for waits in memory, and their rate includes the time after the producer stopped, which favours them. With a slow consumer such a producer has stopped long before the end, while a lane's keeps trying again on `FULL`; its CPU includes that.
- A record on a lane is valid only inside the callback. A consumer that keeps it pays for a copy that a `postMessage` consumer does not pay for.
- ringbuf.js has no wake-up, so its consumer polls.
- With full-size records, or a slow consumer, the bench stopped the batching producer at its cap (1 GiB or 1,048,576 records), so it sent nothing for up to the last 120 to 290 ms of 300. No lane paused for more than 50 ms.

What else came out:

- **Garbage.** On Node batches made less of it in every flat-out case. With records of 4 x Int32: 5 to 6 bytes of JS heap per record on both threads together, the lane 19 to 20, one `postMessage` per record 370 to 380. In the paced case the lane and batches were about level. `push()` and `drain()` allocate nothing themselves (on a lane with an end up to 1.7.0, only up to 2^30 records, see the design notes); `watch()` does each time it waits.
- **The fallback is for compatibility, not for speed.** It was behind one plain `postMessage` per record in all 60 cases measured on Node, Chromium and Firefox, and in all 28 run by hand in Safari and Chrome ([tally](research/lossless-lane/tally/fallback.txt)).
- **Large records: it depends on what you read.** On Node, with records of 16 KiB, one `postMessage` per record carried 0.74 to 0.80 of the lane's records when the consumer read every word, and 1.53 to 1.92 when it read 1 word in 16 (the other 15 are written but not checked). The bench stopped its producer at 1 GiB, up to about 190 ms before the end.
- **The consumer stalls for 6 seconds.** The lane (capacity 1,024) took 1,024 records and then returned `FULL`; ringbuf.js did the same. sabcom took 256 and rejected the next write after its 5 seconds. `postMessage` took all 1,000,000 records and told nobody; on Node the process grew by about 250 MiB.
- **The worker is terminated and replaced.** Here the lane loses the most: up to 1,000 accepted records (capacity 16,384, drained every 4 ms), and the next `push()` on the old lane says `RETIRED`. ringbuf.js, sabcom and Comlink lost none and told nobody. `postMessage` lost none in Chromium and about 800 in Firefox.
- **The worker closes itself and tells nobody.** The lane and ringbuf.js lost a full lane, 16,384 records, and said only that there was no room. `postMessage` lost everything sent after that point, sabcom 255 with a timeout, Comlink none, but its call stays open.
- **A page without COOP and COEP.** The lane in its default mode, `postMessage` and Comlink work. ringbuf.js, sabcom and `mode: "shared"` need `SharedArrayBuffer` and refuse.
- **One call with a reply, one at a time.** Median in Chromium: `call()` 80 us, Comlink 110, a bare `postMessage` 75, sabcom 65. In Firefox: 100, 160 to 180, 100 and 120. Only Comlink's difference is clear by the rules of the bench.
- **Size, minified and gzipped.** lite-worker 22.8 KB (17.3 KB with `defineWorker` alone, 11.0 KB with `mailbox` alone; version 1.7.1, `Worker.js` `a639037b`, measured 2026-12-30), sabcom 2.7 KB, Comlink 2.0 KB, ringbuf.js 1.5 KB.

One machine (Apple M4 Pro, 2026-12-17, load average 1.0 to 4.1, no other busy Node process), three full runs per host for the speeds and three of each kind for the rest; Chromium and Firefox are Playwright's builds, headless. Safari 27.2 and Chrome 159 ran by hand, headed, the bench against `postMessage` only ([`bench/mailbox-ab`](bench/mailbox-ab/README.md)), not the comparison with ringbuf.js, sabcom and Comlink. All of it but the size ran on the engine of 1.5.0 (`Worker.js` `6e2f80b2`, 1.5.0 but for its version string). 1.6.0 changed the dispatch of a message, which the fallback and `call()` go through in a browser (on Node the bench brings its own): their figures are 1.5.0's and were not measured again. The ratios will move on your machine, so run it there. The tables of all cases: [bench/RESULTS.md](bench/RESULTS.md); the rules, fixed before the first published run: [`bench/mailbox-ab/PREREG.md`](bench/mailbox-ab/PREREG.md) and [`bench/compare/PREREG.md`](bench/compare/PREREG.md).

<details>
<summary><b>Zero-GC design notes</b></summary>

| Call | Shared | Fallback |
|---|---|---|
| `push()` / `pushSlab()` | nothing | one typed array and one message per record |
| `drain()` | nothing | nothing per record on a fixed lane; one message per `drain()` that delivered |
| `watch()` | one `Atomics.waitAsync` result and promise per wait, not per record | one microtask and about one message per record |

- "Nothing" is gated on every torture run: 4,000,000 calls each of `push()`, `pushSlab()` and `drain()`, on the main thread and on a worker, with 0 GC events between the two forced collections (tier M9, Node, records of 4 elements, after a warm-up). A control that drops one boxed number per call beside `push()` must fail it.
- Past 2^30 records on one lane: with both ends newer than 1.7.0, `push()`, `pushSlab()` and `drain()` leave no garbage there either where a small integer has 31 bits, as in Chromium, because the positions wrap at 2^30. Up to 1.7.0, and on a lane with one such end, they leave short-lived garbage there, and a new producer starts from 0 again. The change of release loses no record, with one exception: if a consumer's thread dies after it attached, and a consumer of another release then attaches to the same producer, that lane can end at 2^30 records (`push()` returns `RETIRED`), with up to `capacity` accepted records not delivered (this needs a transport of your own that outlives the consumer). Seen in the V8 shell and in Chromium 151; Node could never show it (LEDGER B51).
- That wrap costs some speed: two threads on a fixed `i32` lane took 0.99 to 1.02 of the time without it (medians), and one function that calls both `push()` and `drain()` was 6 to 10 % slower (preliminary; Apple M4 Pro, Node 26.8.2, 2026-12-29, a shared machine; reported, not gated).
- The number of waits is gated with both ends on one thread: 50 bursts of 1,000 records take 51 `waitAsync` calls. With the producer on a thread of its own the consumer can empty the lane in the middle of a burst and wait again. Reported, not gated: 386 to 697 calls for the same bursts on Node 22 and 3,978 to 4,418 on Node 24 and 26 (two runs each, Apple M4 Pro, 2026-12-15).
- A consumer that can use shared memory allocates 384 bytes when it is built; if it cannot, `mailbox()` throws a `RangeError` and nothing is registered.
- If garbage matters more than wake-up time, call `drain()` from your own loop.
- The two positions, one written by each thread, sit 128 bytes apart, and `push()` reads the consumer's position only when its own copy of it shows no free slot.

</details>

**Where it has run.** `npm test` and the torture suite on Node. In browsers: the order in which a waiting consumer wakes, with prototype builds, in Safari 27.2, Chrome 158 and Playwright's Firefox 153 build (stock Firefox not run); what a producer is told when its consumer ends, with or without `ctx.close()`, in Chromium 156 only (the Claude desktop app's browser pane, 2026-12-13); the record streams of [Measured](#measured), both directions, in Playwright's Chromium 151 and Firefox 153 builds, and by hand in Safari 27.2 and Chrome 159 (the bench against `postMessage` only). `npm run browser`: `frameChannel` and `mailbox()` with real workers, both directions, `mpmc()` with real workers, and `adoptCanvas()` with a hidden tab as the page reports it, with and without cross-origin isolation, in Playwright's Chromium 151 and Firefox 153 builds (correctness only, nothing timed), and, in Chromium, a count of the garbage collections of a `mailbox()` lane that passes 2^30 records. `watch()` needs `Atomics.waitAsync`: Chrome 90, Safari 16.4, Firefox 145 or later (caniuse, read 2026-12-12).

## mpmc -- jobs for whichever worker is free (v1.7.0)

A `mailbox` lane goes to one worker, and records that worker has not read yet are lost when it is terminated. `mpmc` is for jobs that any worker of a set can do: the main thread pushes them into one bounded queue, a worker takes the next one when it is free, and the jobs of a worker that is terminated go to the others. Each job is **settled once**. Results come back on a `mailbox` lane per worker, which you build, with the job's *ticket* in the record.

```js
import { defineWorker, mailbox, mpmc } from "@zakkster/lite-worker";

// A job is up to 4 numbers. A result is [ticket, sum].
function jobWorker(ctx) {
  const out = ctx.mailbox({ capacity: 64, words: 2, type: "f64" }, { role: "producer" });
  const rec = new Float64Array(2);        // one is enough: this end holds one job at a time

  const jobs = ctx.mpmc({ capacity: 64, words: 4, type: "f64" }, {
    onJob(view, offset, length, ticket) {
      let sum = 0;
      for (let i = 0; i < length; i++) sum += view[offset + i];
      rec[0] = ticket; rec[1] = sum;
      if (out.push(rec, 0) === ctx.mailbox.OK) return;   // sent, so this job is finished
      setTimeout(again, 1, ticket);       // no room, or main has not answered this lane yet
      return true;                        // keep the job until done(ticket)
    }
  });
  function again(ticket) {
    if (out.push(rec, 0) === ctx.mailbox.OK) jobs.done(ticket);
    else setTimeout(again, 1, ticket);
  }
  if (!jobs.watch()) setInterval(() => jobs.drain(), 4);   // false: no Atomics.waitAsync here
}

const queue = mpmc({ capacity: 64, words: 4, type: "f64" }, { maxReissues: 2 });
const todo = [];                          // jobs the queue has not accepted yet
const running = new Map();                // ticket -> job

function onResult(view, offset) {
  const ticket = view[offset];
  if (!queue.settle(ticket)) return;      // a second result of a job that ran twice
  running.get(ticket).resolve(view[offset + 1]);
  running.delete(ticket);
}

function start(member) {
  member.handle.spawn();
  member.results = member.handle.mailbox({ capacity: 64, words: 2, type: "f64" }, { role: "consumer", onRecord: onResult });
  queue.join(member.handle);
}
const members = [1, 2, 3, 4].map(() => ({ handle: defineWorker(jobWorker), results: null }));
members.forEach(start);

function frame() {
  for (const m of members) m.results.drain();
  // Stop at the first job that is not taken: it stays in `todo` for the next frame.
  while (todo.length > 0 && queue.push(todo[0].numbers, 0, todo[0].numbers.length) === mailbox.OK) {
    running.set(queue.ticket, todo.shift());
  }
  requestAnimationFrame(frame);
}
requestAnimationFrame(frame);

function sum(numbers) {                   // up to 4: push() returns SLOT_TOO_SMALL for more, and frame() would stop there for good
  if (numbers.length > 4) return Promise.reject(new RangeError("a job is up to 4 numbers"));
  return new Promise((resolve, reject) => { todo.push({ numbers, resolve, reject }); });
}
const total = await sum([1, 2, 3]);       // 6, from whichever worker was free
```

**Build both ends with the same layout and the same `id`.** Main's end is the `mpmc` export, there is no `handle.mpmc()`; a worker's end is `ctx.mpmc()`, and `queue.join(handle)` connects a worker. Results come in any order.

### Replacing a worker

A worker hangs, or you want a fresh one. The order matters:

```js
function replace(member) {
  member.results.drain();                 // first: a result left in here costs another run of its job
  member.handle.terminate();              // its jobs go to the other workers
  for (let t = queue.takeExhausted(); t !== -1; t = queue.takeExhausted()) {
    queue.settle(t);                      // given up after maxReissues; this frees its slot
    running.get(t).reject(new Error("this job lost its worker too often"));
    running.delete(t);
  }
  start(member);                          // spawn(), a new result lane, join() again
}
```

- **The queue does not see a worker die.** It hears of `terminate()`, and of `dispose()` of the worker's end. Neither a `ctx.close()` nor a hang tells the queue anything, so keep a time limit of your own, longer than your longest job, and call `terminate()`. The queue does not say which worker has a job: let `onJob` post a message when it starts. If you run it in Node with a `Worker` of your own, call it when the thread's `exit` event comes.
- **A join ends with `terminate()`.** After `spawn()`, join again.
- **At least once, settled once.** A job whose worker is lost runs again, also when only its result was lost, so a handler can run twice for one job. `settle(ticket)` is `true` for the first result and `false` for later ones, within this limit: a ticket value comes back after 2^30 / `capacity` uses of its slot (1,048,576 at capacity 1,024, 16,384 at 65,536), and a duplicate that arrives later than that settles the wrong job. A job does not run at all if `dispose()` ends it first (without shared memory: before it is sent to a worker), if no joined worker takes jobs, if `maxReissues` gives it up before it started, or if the end that has it stops calling `drain()`, or ends and nobody calls `terminate()`. **`settle()` does not cancel a job**: one that has not started when you settle it may run or not, and `settle()` is `false` for its result.
- **`maxReissues` is for a job that kills its workers.** After that many repeats it is given up: it runs no more, but it keeps its slot until you `settle()` it. If you set the option and never ask `takeExhausted()`, such jobs fill the queue and `push()` ends at `FULL`. Ask in your loop too: if there was no memory for the recovery at `terminate()`, a job can be given up later. The count belongs to the ticket value, so a much later job with the same value can inherit it (by reading, not pinned by a test).
- **Catch inside `onJob`** and send an error result. A throw is not a lost worker, and `maxReissues` does not count it. It ends the `watch()`, so that worker takes no more jobs until it calls `watch()` or `drain()` again; the job then comes again, first, with what the handler had written into the view. Under `watch()` the error surfaces as an unhandled rejection in the worker, and the queue does not hear of it: `workers` still counts that end. In Node the thread ends with it. In a browser the worker lives on, without the watch, and only the developer console shows the error (Chromium 151, Firefox 153).

### Main's end

`mpmc(layout, options?)`

| `layout` | | |
|---|---|---|
| `capacity` | required | jobs that may be unsettled at once, a power of two, 2 to 65,536 |
| `words` | required | longest payload of one job in elements, 1 or more |
| `type` | `"i32"` | or `"f64"`. An i32 queue stores `ToInt32` of each value, unchecked |

The shared memory is at most 2^30 bytes. In shared mode main keeps every payload a second time, in memory of its own.

| `options` | | |
|---|---|---|
| `mode` | `"auto"` | `"auto"`, `"shared"` or `"transfer"`, [below](#without-shared-memory) |
| `id` | `0` | queue id, 0 to 2^30 - 1, the same at the worker's end |
| `maxReissues` | no limit | an integer, 0 or more |

- `join(handle)` -- let a worker pull. Throws after `dispose()`, on a destroyed handle, and on a handle that already has a live queue with this `id`.
- `push(src, offset, length = words) -> code` -- copies `length` elements. The codes are those of `mailbox`; `mpmc` has no constants of its own:

| Code | | What to do |
|---|---|---|
| `mailbox.OK` | 0 | accepted: `queue.ticket` names the job |
| `mailbox.FULL` | 1 | not accepted: push it again later |
| `mailbox.SLOT_TOO_SMALL` | 3 | not accepted: `length` is not an integer in 0 to `words` |
| `mailbox.RETIRED` | 4 | not accepted: the queue was disposed |

- `ticket` -- of the last accepted push, `-1` before the first.
- `settle(ticket) -> boolean` -- accept a result. `false` is counted in `dupes`.
- `takeExhausted() -> ticket` -- a job that `maxReissues` has given up, once each, else `-1`.
- `pending` -- accepted and not settled; `null` after `dispose()`, and `null` is not zero.
- `held` -- slots of settled jobs that a worker still reads or has not taken yet. `pending` and `held` together fill the queue. If it never falls, no worker takes jobs, or one did not call `done()`.
- `workers` -- ends that were connected and have not refused, left or been terminated. An end with another layout refuses: read this when nothing happens.
- `mode` (`"shared"` or `"transfer"`, fixed at construction), `reissued` (jobs issued again), `dupes`.
- `dispose()` -- ends the queue for good. Jobs that are not settled are given up, and the ends in the workers are over. If a `post()` or a listener's removal throws, it does the rest and throws the first error at the end: call it again, and the ends that were not told are told. The handles are free after the first call all the same, but an end that was not told refuses another queue with the same `id`: `join()` succeeds, `workers` does not count it, and that end is over then.

### A worker's end

`ctx.mpmc(layout, options)`, with `onJob`, `id`, `inflight` (jobs this end may hold unfinished, 1 to `capacity`, default 1) and `wake` (`"auto"`, or `"manual"` to make `watch()` return `false`).

- `onJob(view, offset, length, ticket)` -- the payload is `view[offset]` to `view[offset + length - 1]`, valid until the job is finished. Return nothing: finished. Return `true`: still running, call `done(ticket)` later. **An `async` handler is an error**: any other value, a Promise too, ends the watch and throws, and the job stays held until `done(ticket)`.
- `watch() -> boolean` -- take jobs as they arrive. `false` without `Atomics.waitAsync` (in both modes), with `wake: "manual"`, and once the end is over: call `drain()` yourself. On shared memory it gives the event loop a turn after 128 looks at the queue, which counts jobs, not time.
- `drain(max = capacity) -> count` -- take what is here now, on your stack.
- `unwatch()`, `done(ticket)`, `attached`, `watching`.
- `dispose()` -- leave the queue. Main counts it as a lost worker, so its unsettled jobs run again elsewhere; `maxReissues` does not count that. If it throws, this end is over but main may not have heard of it, and its jobs wait: call it again, or `terminate()` the worker.

### Without shared memory

`mode: "auto"` uses shared memory where the page is [cross-origin isolated](#shared-mode----the-sharedarraybuffer-fast-path-v130) and messages otherwise; `"shared"` throws without it, `"transfer"` always sends messages. A worker's end has no `mode`: it learns it from main. On messages the same code works, with these differences:

- Each job is a message with a copy of its payload; `offset` is 0 there, and `held` is always 0.
- A worker driven by `drain()` has to ask first, so its first `drain()` normally returns 0. If it stops calling, it keeps up to `inflight` jobs until `drain()`, `unwatch()`, `dispose()` or its death.
- Main sends a worker up to `inflight` jobs ahead, also while its handler runs. If `onJob` does its work before it returns, keep `inflight` at 1: a long job would hold up the ones behind it while another worker is free.
- `maxReissues` also counts a job that was sent to the dead worker and had not started.
- A worker's `post()` that throws is tried again, [below](#when-a-post-throws).

### When a post() throws

A transport of your own can do this, and so can any call at the stack limit. No accepted job is lost by it. What the queue does:

| Message | Who gets the error | Who sends it again |
|---|---|---|
| main: `join` | `join()` throws and has joined nothing | you: call `join()` again. An end that had been connected before the throw is over: `workers` does not count it, build a new one in that worker |
| main: `gen`, the answer that connects an end | nobody; `workers` does not count the end | the next `join()` or lost worker; without shared memory also the next `push()` |
| main: `job` | nobody; `push()` returns 0 | the next `push()`, `join()`, lost worker or message from an end; another worker can get the job at once |
| main: `end` | `dispose()` throws | you: call `dispose()` again |
| worker: `hello`, when the end is built | `ctx.mpmc()` throws, and there is no end | you: build it again |
| worker: `hello`, as the answer to `join` | the listener that got `join` | **nobody**. It matters only if main had not heard the first `hello`, because the end was built before `join()`: then `workers` does not count this end, and its `watch()` returns `true` all the same. Build a new end in that worker, or `terminate()`, `spawn()`, `join()` |
| worker: `no`, a refusal | the listener that got `gen`; if the pass throws too, an unhandled rejection in the worker (a Node thread ends, and `workers` counts it until `terminate()`) | a pass, once, if the end watches; else, or after that, its next `drain()` or `watch()` |
| worker: `left` | `dispose()` of that end throws | you: call it again, or `terminate()` |
| worker, without shared memory: `want`, `stop`, `done`, `back` | see the next table | see the next table |

On shared memory a `push()` sends `gen` again only if a lost worker was the reason for it.

Without shared memory a worker's end has to tell main that it wants jobs, that it stops, and which jobs are finished or go back:

| The `post()` throws in | The call throws the error | A pass tries again |
|---|---|---|
| `done()`, `unwatch()` | yes | only if one is due anyway |
| `watch()` | yes | always |
| `drain()`, before it has run a job | yes | only if one is due anyway |
| `drain()`, after a job; when a message from main comes in | no | yes |

A *pass* is the end's own work in a microtask. It tries four times in a row at most, with no delay between them, so a transport that is down for a moment is down for all four. Then the `watch()` ends, the jobs that had not started are to go back, and the error leaves the pass as an unhandled rejection, with the results described at [Catch inside `onJob`](#replacing-a-worker): a Node thread ends, a browser worker lives on without its watch, and the queue does not hear of it. When the transport works again, `watch()` or `drain()` in that worker goes on with what is owed. If the thread has ended, call `terminate()`: until then `workers` counts it.

### mpmc or mailbox lanes

| | `mpmc` | one `mailbox` lane per worker |
|---|---|---|
| Who picks the worker | the worker that is free | you |
| A worker is terminated | its jobs run again elsewhere | records it had not read are lost |
| How often a job runs | at least once | once, or not at all; again if `onRecord` throws |
| Order | none | kept, per lane |
| Direction | main to workers | either way |

Take `mpmc` when jobs differ in length or must survive a worker; take lanes when the order matters, when a worker owns its state, or when a job must not run twice. There is no speed comparison here: none was measured.

### Limits

- **Only main pushes**, and one queue serves one set of workers.
- `src` and `offset` of `push()` are not checked, as in `mailbox`.
- `lw:mq:*` typed message types are reserved -- don't send those yourself.
- **A transport of your own** (`join()` takes anything with `post()` and `on() -> off`) must have delivered nothing when its `post()` throws. One that delivers a job and then throws makes that job run again and again until it is settled.
- **Allocation.** On shared memory `push()`, `drain()`, `settle()` and `done()` allocate nothing themselves: 0 GC events in 4,000,000 jobs or calls per row, on the main thread and in a worker (torture tier M15, Node, both ends on one thread, i32 jobs of 4 elements, after a warm-up). With `"f64"`, `push()` leaves short-lived numbers until V8 has optimized it, 128 bytes for a job of 4 elements (LEDGER D52; not gated). `watch()` allocates each time it waits, and without shared memory each job is a message.
- **A `push()` on shared memory wakes every worker that sleeps**, as main cannot know which of them has a free thread; one that finds nothing sleeps again, and that new wait allocates. That cost 20 to 40 us of CPU for each worker woken for nothing, and the `push()` itself took 6 us with 2 sleeping workers and 19 to 37 us with 8 (medians, 3 runs, Apple M4 Pro, Node 26.8.2, 2026-12-27, a shared machine). Under full load, 60,000 jobs took as long as when a `push()` woke one worker only (same runs).
- **A lost worker costs a new shared memory**, as large as the first. The old one is given back only when every thread that used it, the main thread too, has collected garbage or ended. A worker that is idle or allocates nothing may not collect for as long as it lives, so many replacements can keep many old memories. After `dispose()` the last one stays in the same way. Where you replace workers often, keep the queue small: push an index, not the data.
- **At the stack limit** any call can throw a `RangeError`. A `push()` that throws has queued nothing; one that returns 0 has queued the job, but a sleeping worker may be woken only by the next `push()`, `join()` or lost worker. After any other call that threw, call it again: it goes on with what is left. A `watch()` that is cut there ends, as with a throw in `onJob`. Looked at in V8 only.
- **Not covered.** The models and the walk through all orders of small cases (`npm run model`, torture tier MQO) assume that every thread sees the atomic operations in one order; nothing weaker was walked, and no run on hardware was built to provoke a reordering. `npm run browser` runs the queue with real workers in Playwright's Chromium 151 and Firefox 153 builds, in both modes; not there: `maxReissues`, a throw in `onJob`, `dispose()` of a worker's end, `"f64"`. Safari was not run.

The ring follows [Dmitry Vyukov's bounded MPMC queue](https://web.archive.org/web/20251123100121/https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue); his license is under [Notice](#notice).

## adoptCanvas -- OffscreenCanvas without the footguns (v1.2.0)

`transferControlToOffscreen()` is easy; the two things everyone forgets are **resize forwarding** and **visibility forwarding**. `adoptCanvas` does the transfer and both of those, and gives the worker an auto-pausing render loop.

```js
// main: hand the canvas to the worker and keep it in sync
const adoption = sim.adoptCanvas(document.querySelector("canvas"));
// adoption.pause() / resume() / resize() / dispose() available

// worker: receive it and draw, with resize + auto-pause handled
defineWorker((ctx) => {
  ctx.onCanvas((canvas, ctl) => {
    const g = canvas.getContext("2d");
    ctl.onResize((w, h, dpr) => { /* canvas is already resized; recompute layout */ });
    ctl.frame((dt) => { /* ...draw... */ });   // auto-pauses when the tab is hidden
  });
});
```

- **Resize** -- a `ResizeObserver` on the main-thread element forwards size changes to the worker in device pixels (with `dpr`). The ratio is cut at 2: on a screen with `devicePixelRatio` 3 the bitmap is sized for 2 and `dpr` reads 2, unless you pass `adoptCanvas(canvas, { maxDpr: 3 })`. The worker applies each size to the OffscreenCanvas and calls your `onResize`.
- **Visibility** -- `visibilitychange` is forwarded so `ctl.frame()` pauses when the tab is hidden and resumes when it returns. The loop prefers `requestAnimationFrame` (which modern browsers expose on the worker global alongside OffscreenCanvas) for vsync-smooth pacing, and falls back to a timer where it's absent or when you pass an explicit `{ fps }`. The forwarded visibility is what keeps the timer fallback from burning a core in a hidden tab. A control made while the tab is hidden after a canvas came (before the first canvas the worker does not know the tab's visibility, and `ctl.visible` reads true) starts not visible, so its loop does not tick until the tab is shown, and `ctl.visible` is false in the callback when the canvas is adopted in a hidden tab (also the first canvas). A resize or visibility message calls the listeners that are there at its start and those they add (one level); what an added one adds waits for the next message, and so does a function that takes itself off and registers again; one that another listener takes off and registers again is called in that same walk (a second time if it had run already; listeners `[P, Q]`, where `Q` takes `P` off and registers it again: for two messages the calls are P1 Q1 P1 Q2 P2). A throw ends the walk.
- **Pause** -- `adoption.pause()` on the main side and `ctl.pause()` in the worker stop the loop until a `resume()` from either side, also when the tab is hidden and shown in between. A message of your own does not end a pause: `ctl.frame()` stays stopped, and your `onVisibility` listeners get `false` again when the tab is next hidden and shown (the listeners: seen in Chromium and Firefox on 1.6.1; not pinned by a test). Only `adoption.resume()`, `ctl.resume()` or a new canvas ends it. `resume()` in a hidden tab waits until the tab is shown. A listener set with `ctl.onVisibility()` is called when the tab changes and at `adoption.pause()` / `resume()`, with `true` for "visible and not paused"; `ctl.visible` is the tab alone.
- **Rate** -- `ctl.frame(fn)` without a rate of its own takes the `{ fps }` or `{ interval }` you gave to `onCanvas()`. Only one loop runs at a time: a new `frame()` cancels the pending frame or timer of the old one first, and the stop function of the old one no longer does anything. `frame()` on a control that was disposed starts nothing and returns a stop function that does nothing.
- **A second canvas** -- call `adoptCanvas()` again on a live worker, for example when a view is mounted again. The old adoption ends, and the `onCanvas` callback runs again with the new canvas. `onResize` and `onVisibility` listeners added inside the callback are dropped first, so they do not pile up; those added outside it, or after an `await` in it, stay. A listener that the callback adds on ANOTHER control is dropped when that callback runs again, so those do not pile up either; `dispose()` of the control that added it does not remove it from the other one (use the off function it returned), and one added inside a resize or visibility listener, or after an `await` in the callback, stays. A running loop goes on until the callback calls `frame()` again. Put `ctx.on()` outside the callback: in it, it registers once more for each canvas. A new canvas clears a pause. If the old adoption's teardown throws (a foreign `removeEventListener` or `ResizeObserver.disconnect`), the new canvas is wired anyway, unless that teardown ended the new adoption (`terminate()`, `destroy()` or a newer `adoptCanvas()` called from inside it), and the error then comes out of `adoptCanvas()`; if both the teardown and the new wiring throw, the wiring's error comes out.
- **A late `onCanvas()`** -- a worker that awaits something first still gets the canvas, if no control has used it: the callback runs right after `onCanvas()` returns, with the newest size, visibility and pause. Then its first `onVisibility` and first `onResize` calls follow, as for an early control, and the first resize clears what the callback drew. `ctl.pause()` before the first canvas holds. Two controls made in the same run on such a canvas share it; the second writes no size. If a control has used the canvas, also one that was disposed since, a control made later waits for the next `adoptCanvas()`; so does one made inside an `onCanvas()` callback, early callbacks too. The cost: a splash control that disposes, followed by a main control, gets nothing until the next canvas, and a waiting control does not take the pause of the old adoption. It also means that a callback which disposes and calls `onCanvas()` again no longer loops without end. When two controls share a canvas (two made in one run after it came, or one made before it and one waiting), start each draw with `setTransform()`; a relative `scale()` adds up.
- **Redraw after a resize** -- every resize, and every `adoption.resize()`, clears the bitmap and resets a 2D context, also when the size did not change. The first one comes right after the adoption, so it clears what the callback drew. Draw static content in `onResize`. Two controls made before the first canvas arrived each clear it at every resize, so draw from one of them only, the one made last. Of two controls that wait for a later canvas, only the first one clears it.
- **Lifetime** -- `adoptCanvas` needs a live worker and throws before it touches the canvas if there is none. `terminate()` and `destroy()` end the adoption. An element can be transferred only once, so the next worker needs a new `<canvas>`. A worker that failed to start still takes the canvas and loses it (by reading, not tested; LEDGER B32). `adoption.dispose()` stops the automatic forwarding only: `resize()`, `pause()` and `resume()` still work after it.
- **Errors** -- an error thrown in the callback reaches the main side as `h.on("error", ({ message }) => ...)`, not through `onError`. This holds for a callback that returns a native promise which rejects: the error arrives once, also for a late control, and is thrown again in the worker as an unhandled rejection, as a post handler's is. The `then()` of another thenable is not called.
- **Feature-detect** -- `adoptCanvas` throws if the canvas can't be transferred; guard with `typeof canvas.transferControlToOffscreen === "function"` and fall back to main-thread drawing.
- `adoptCanvas` uses reserved `lw:canvas*` typed message types -- don't send those yourself.

When the worker both produces *and* draws (as here), the frames never cross back to the main thread, so no `frameChannel` is involved -- that's the point. `frameChannel` is for when the frames must reach the main thread or a second worker; `adoptCanvas` is for when the worker can own the pixels outright. The demo in the repository shows both, one per tab.

## Constraints & gotchas

- **Self-contained body.** The function is `.toString()`-serialized; it cannot capture variables from the surrounding module. Pass everything in via `post`/`send`, or inline it in the body. This matters especially under a **minifier** (Terser, esbuild, etc.): a bundler doesn't know the function will be stringified, so any outer variable it closes over gets renamed in the module but *not* inside the serialized string -- the worker then throws `ReferenceError` at runtime. Keep the body free of closures and outer references. (`lite-worker`'s own serialized helpers reference only their arguments and true globals, so minifying the library itself is safe.) **Leave esbuild's `keepNames` off**, with or without minifying: it adds calls to a helper of the bundle that the worker does not have. A body with a named inner function then throws a `ReferenceError`, and so do `ctx.frameChannel()`, `ctx.onCanvas()`, `ctx.mailbox()` and `ctx.mpmc()` (esbuild 0.28.2).
- **CSP.** Blob workers need `worker-src blob:` (or `child-src blob:` on older policies) in your Content-Security-Policy.
- **Transferables by default, SharedArrayBuffer by opt-in.** The raw transport is built on transfer semantics and needs **no** cross-origin isolation; raw payloads must be `ArrayBuffer`s or ArrayBuffer views (a view over a `SharedArrayBuffer` is sent as shared memory, not transferred). `frameChannel` can additionally negotiate a `SharedArrayBuffer` where the page is cross-origin isolated -- see [Shared mode](#shared-mode----the-sharedarraybuffer-fast-path-v130). It degrades to the ring silently, so nothing breaks when isolation is absent. `mailbox` and `mpmc` do the same: shared memory where the page is isolated, messages otherwise.
- **No Blob URL leak.** The object URL is revoked as soon as the `Worker` constructor returns or throws. The script is not promised to be fetched by then; in our runs the worker still started in Chromium (151 and 156), Chrome 159, Safari 27.2 and Playwright's Firefox 153 build. Spinning up many short-lived workers without ever calling `destroy()` leaves no object URLs piling up for the document's lifetime. `destroy()` is still the right call to free the worker *thread*; it just isn't what frees the URL.
- **A failed start is not always recognised.** When the browser reports it as a plain `error` event (the CSP blocks the worker, or a `"module"` worker does not parse), later `call()`s reject at once, until you `terminate()` and `spawn()` again. A `"classic"` worker (the default) that does not parse sends an `ErrorEvent` in Chromium, as a live worker also can, so later `call()`s wait for their timeout. The same goes for `call()`s after the worker closed itself with `ctx.close()`. In Firefox a `"classic"` worker that does not parse sends the plain event too, so there later `call()`s reject at once. Give the first `call()` a `timeout`. Run in Chromium 151 and 156 and in Playwright's Firefox 153 build, `ctx.close()` in Chromium 156 only; Safari not run.
- **One extra core, not N.** A single worker is about keeping the main thread clean. For fan-out across cores, use `lite-worker-pool`, or `mpmc` with workers of your own.

## Roadmap

- **v1.0.0** -- inline worker core: `defineWorker`, typed request/response with transferables, `spawn()` / `terminate()` / idempotent `destroy()`.
- **v1.1.0** -- `frameChannel`: bounded, latest-wins frame passing over a fixed transfer pool, with lite-gl `LAYOUT`-compatible strides.
- **v1.2.0** -- `adoptCanvas`: `transferControlToOffscreen()` plus resize forwarding (ResizeObserver) and visibility forwarding (auto-pause), with a worker-side `ctx.onCanvas` render loop.
- **v1.3.0** -- shared mode: a `SharedArrayBuffer` double-buffer with an `Atomics` seqlock (the sim writes one slot while the consumer reads another, flipping on the frame boundary) -- zero `postMessage` traffic in steady state. Feature-detected behind cross-origin isolation (COOP/COEP) and negotiated automatically; falls back transparently to the transferable ring, which stays the default.
- **v1.4.0** -- consumer telemetry: `received` and `lastFrame`.
- **v1.5.0** -- `mailbox`: lossless, bounded, single-producer / single-consumer record lanes, with a slab for records of different sizes and a consumer that can wake by itself.
- **v1.6.0** -- fixes: canvas adoption and `onCanvas()` controls (a second canvas, controls that wait, `frame()` loops, visibility, teardown), `frameChannel` ends that differ and counters past 2^31 frames, handlers that register again, and the typings (`PendingCanvasControl`, `WorkerHandle` as an interface, `frameChannel` overloads). See the CHANGELOG.
- **v1.6.1** -- fixes: a `mailbox` consumer that cannot make its views gets every record as a message, a `destroy()` that threw can be called again, and four `frameChannel` edges (`dispose()` inside `fill()`, a frame that was sent away, two `dropped` counts), and two edges of the canvas teardown. See the CHANGELOG.
- **v1.7.0** -- `mpmc`: a bounded queue of jobs that any free worker of a set takes from; the jobs of a lost worker run again elsewhere. See the CHANGELOG.
- **v1.7.1** (current release) -- fixes in shared mode: a `produce()` inside `fill()` of its own `frameChannel` returns `false` and the outer frame stays whole, and past 2^30 records on a `mailbox` lane `push()`, `pushSlab()` and `drain()` leave no garbage in Chromium when both ends are 1.7.1 or later. See the CHANGELOG.

`lite-worker-pool`, an N-worker pool with `map(items)`, is a separate package and is released. It depends on this one; this one never depends on it.

See [`CHANGELOG.md`](./CHANGELOG.md) for the full release history and [`llms.txt`](./llms.txt) for a machine-readable API digest.

## Testing

**2,061 deterministic `node:test` cases, all pass.** Most connect the two ends in one process over a small test transport. The `defineWorker` tests use a loopback Blob/URL/Worker mock that runs both the main-side handle and the serialized worker-side runtime. Some run on real worker threads or in a child process.

```
npm test              # 2,061 node:test cases (transports, lifecycle, frameChannel, SAB, canvas, MP parity, mailbox, mpmc, README quick starts)
npm run check         # node --check Worker.js + tsc --strict over Worker.d.ts and test/types/
npm run torture       # 31-tier torture suite, leak + zero-retention gates
npm run orders        # the MO torture tier, then its long rows (minutes)
npm run model         # two models of mpmc, one per mode, walked in every order, then random walks of one beside the text of Worker.js
npm run import-audit  # importing Worker.js has no side effects (Node 24 / 26 / 27)
npm run browser       # frameChannel, mailbox, mpmc and adoptCanvas in headless Chromium and Firefox, isolated and plain page (needs: npx playwright-core install chromium firefox)
npm run gate          # release gates: retention (both modes), orphan check, bundle guard (Worker.js <= 224 KiB)
npm run soak          # fast-producer/slow-consumer soak: reports memory and throughput over a long run (not gated)
npm run suite-run     # V8 before / after diffs of the mailbox lane; reported, never a gate
```

`npm run torture` runs `@zakkster/lite-leak` (retention) and `@zakkster/lite-gc-profiler` (zero-alloc budget) across 31 tiers:

- **T0 to T9**: channel laws, degenerate layouts, lifecycle abuse, a real `worker_threads` seqlock under a hostile writer (T3), backpressure (T4), differential fuzz against an oracle (T5), the zero-retention gate (T6), a 4096-cycle soak (T7), lite-gl LAYOUT conformance (T8) and controls that must fail (T9).
- **MP**: behavioural parity against the frozen 1.4.0 build.
- **FT**: `readInto()` against a real producer thread, with two builds that must tear (one of them only on arm64).
- **M1 to M10, MC, MO**: the `mailbox()` lane -- order and loss on real threads, full and wrapped lanes, threads that die or respawn, slab slots (M6), allocation (M9), a consumer that sleeps and is woken (M10), and controls that must fail. MO steps two threads through every order of their atomic calls and posts, up to a bound on forced switches.
- **M11 to M15, MF, MQO**: `mpmc()` -- main and 4 real workers in a race (M11), a thread held or ended at one exact step of a job, a recovery or a wake-up (M12), what a worker's death leaves behind (M13), the mode without shared memory (MF, M14), allocation on shared memory (M15), and every order of small cases (MQO). Each has controls that must fail.

No gate output is a FAIL. The gate numbers quoted above are regenerable on demand: `npm run gate`.

## What this is not

- **Not a Comlink competitor.** Comlink is Proxy-based RPC that allocates per call -- right for request/response, wrong for a 60fps loop. `lite-worker` is a per-frame channel with a clean main thread; in steady state only the data path of shared mode allocates nothing (see the top of this README); `call()` is the control plane, not the hot path.
- **Not a worker pool.** One worker keeps the main thread clean; it does not fan out across cores. `mpmc` shares jobs among workers, but you create, count and replace them. N workers behind one `map(items)` is `lite-worker-pool`, a separate package that depends on core and never the reverse.
- **Not a many-to-many queue.** A `mailbox` lane has one producer and one consumer; an `mpmc` queue has one producer, the main thread, and many consumers. For several producers, build one lane each.
- **Not an RPC proxy.** No auto-generated method proxies, no transparent remoting. You wire `post`/`call`/`on` and `send`/`onRaw` explicitly: no proxy allocates behind your back (what receipt costs is under *Why raw is cheap, not free*).
- **Not a bundler plugin.** The worker body is `.toString()`-serialized into a Blob URL, so it must be self-contained (no captured scope, no bare `import`); there is no separate worker file and no build step.

## Ecosystem

Part of the **@zakkster** zero-GC stack:

- [`lite-gl`](https://www.npmjs.com/package/@zakkster/lite-gl) -- `LAYOUT` strides `frameChannel` pairs with, so a projected instance field crosses the worker boundary unmodified
- [`lite-worker-pool`](https://www.npmjs.com/package/@zakkster/lite-worker-pool) -- an N-worker pool for cross-core fan-out, built on this core
- [`lite-gc-profiler`](https://www.npmjs.com/package/@zakkster/lite-gc-profiler) -- the zero-retention budget gate the torture suite runs
- [`lite-leak`](https://www.npmjs.com/package/@zakkster/lite-leak) -- the retention tracker the soak tier runs
- **`lite-worker`** -- this package

## License

MIT (c) Zahary Shinikchiev

## Notice

The ring of `mpmc()` in `Worker.js` follows Dmitry Vyukov's [bounded MPMC queue](https://web.archive.org/web/20251123100121/https://www.1024cores.net/home/lock-free-algorithms/queues/bounded-mpmc-queue). His license ([archived page](https://web.archive.org/web/20150308122228/https://www.1024cores.net/home/code-license)):

```
Copyright (c) 2010-2011 Dmitry Vyukov. All rights reserved.

Redistribution and use in source and binary forms, with or without modification, are
permitted provided that the following conditions are met:

   1. Redistributions of source code must retain the above copyright notice, this list
   of conditions and the following disclaimer.

   2. Redistributions in binary form must reproduce the above copyright notice, this
   list of conditions and the following disclaimer in the documentation and/or other
   materials provided with the distribution.

THIS SOFTWARE IS PROVIDED BY DMITRY VYUKOV "AS IS" AND ANY EXPRESS OR IMPLIED
WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY
AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL DMITRY VYUKOV OR
CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS
OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED
AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE,
EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

The views and conclusions contained in the software and documentation are those of the
authors and should not be interpreted as representing official policies, either
expressed or implied, of Dmitry Vyukov.
```
