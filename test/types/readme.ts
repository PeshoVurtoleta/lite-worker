// test/types/readme.ts -- the README's code as TypeScript. First the quick start, verbatim; then the frameChannel, shared mode,
// mailbox, watch() and adoptCanvas snippets, each in a function of its own. Compiled by `npm run check`, never run.
// Only the quick start is held equal to the
// README (test/readme.test.js, README-1); the others are copied by hand.
// A snippet that needs more than its surroundings declared says so: "README:" names what plain strict TypeScript asks for.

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

// ---- the other snippets ----
import { mailbox, type MailboxConsumer, type WorkerContext, type WorkerHandle } from "@zakkster/lite-worker";

export function frameChannelSnippet(): void {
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
}

export function sharedModeSnippet(ctx: WorkerContext): void {
  // Nothing changes at the call site -- mode defaults to "auto".
  const ch = ctx.frameChannel({ stride: 8, capacity: 4096 }, { role: "producer" });
  ch.mode;    // "shared" when it negotiated the SAB, "transfer" otherwise
}

// README: `todo` and `v` have no type there (TS7034, TS7006).
export function mailboxSnippet(): void {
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

  const todo: number[] = [];                          // flat: op, value, op, value, ...
  let next = 0;
  function setGain(v: number) { todo.push(1, v); }

  function frame() {
    // push() copies `words` elements from an offset. Stop at the first one not taken.
    while (next < todo.length && commands.push(todo, next) === mailbox.OK) next += 2;
    if (next === todo.length) { todo.length = 0; next = 0; }

    const f = scope.read();
    if (f) { /* ...draw f... */ }
    requestAnimationFrame(frame);
  }
  requestAnimationFrame(frame);
  void setGain;
}

export function watchSnippet(results: MailboxConsumer): void {
  if (!results.watch()) {
    // no Atomics.waitAsync here: drive it yourself
    const tick = () => { results.drain(); requestAnimationFrame(tick); };
    tick();
  }
}

// README: querySelector() can give null (TS2345).
export function adoptCanvasSnippet(sim: WorkerHandle): void {
  // main: hand the canvas to the worker and keep it in sync
  const adoption = sim.adoptCanvas(document.querySelector("canvas")!);
  // adoption.pause() / resume() / resize() / dispose() available

  // worker: receive it and draw, with resize + auto-pause handled
  defineWorker((ctx) => {
    ctx.onCanvas((canvas, ctl) => {
      const g = canvas.getContext("2d");
      ctl.onResize((w, h, dpr) => { /* canvas is already resized; recompute layout */ });
      ctl.frame((dt) => { /* ...draw... */ });   // auto-pauses when the tab is hidden
    });
  });
}
