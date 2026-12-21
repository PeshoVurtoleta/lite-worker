// rows.mjs -- what run.mjs checks in a real page. run.mjs imports it for the names, the page imports it to run one row.
//
// A row is { name, on, run(t) }; on: "both" pages, or only the "isolated" (COOP / COEP) or the "plain" one. Nothing here is
// timed: the frame rows count round trips (a message sent before an answer is here when the answer is), the mailbox rows
// wait for a record count and give up only when it stands still for STALL_MS.
// The canvas rows order events against worker timer steps or animation frames, or count calls; none compares a clock.
// A hidden tab is the page-level override the wave 8 audit used: document.hidden and a visibilitychange event.
// frameEnds() and laneEnd() are the two worker bodies, so they use nothing from outside. Each also runs on the page, over the
// handle: a row can then put either end on either thread.

const STALL_MS = 20000, PUTS = 8, RECORDS = 500;

// ---------------------------------------------------------------- the ends, in the worker and on the page

function frameEnds(ctx) {
  const ends = {};                          // name -> channel
  const build = (role) => ({ name, ...o }) => { ends[name] = ctx.frameChannel(2, { role, capacity: 1, ...o }); return 1; };
  ctx.on("producer", build("producer"));
  ctx.on("consumer", build("consumer"));
  ctx.on("dispose", (name) => { ends[name].dispose(); return 1; });
  ctx.on("put", ({ name, v }) => ends[name].produce((s) => { s[0] = v; s[1] = -v; }));
  ctx.on("read", (name) => { const f = ends[name].read(); return f ? f.length ? Array.from(f) : [] : null; });   // [] = a detached view
  ctx.on("copy", (name) => { const to = new Float32Array(2); return ends[name].readInto(to) ? Array.from(to) : null; });
  ctx.on("state", (name) => ({ mode: ends[name].mode, count: ends[name].count }));
  ctx.on("sync", () => 1);
}

// One end of a mailbox. Record k is [k, ~k]; on a slab lane k, with a payload of k % 10 elements, k * 10 + i each.
function laneEnd(ctx) {
  const FIXED = { capacity: 16, words: 2 }, SLAB = { capacity: 16, words: 1, slotWords: 9 };
  let end = null, timer = 0, got = 0, bad = "", sent = 0, code = 0, full = 0, watched = null, push = null;
  const loop = (step) => { clearTimeout(timer); const tick = () => { timer = setTimeout(tick, 0); step(); }; tick(); };
  ctx.on("consume", ({ slab, watch, mode }) => {
    got = 0; bad = ""; watched = null;
    end = ctx.mailbox(slab ? SLAB : FIXED, {
      role: "consumer", mode,
      onRecord(view, off, len, meta, metaOff) {
        if (bad) return;
        const k = slab ? meta[metaOff] : view[off];
        if (k !== got) bad = "record " + got + " was due, " + k + " came";
        else if (!slab) { if (view[off + 1] !== ~k) bad = "record " + k + " is damaged"; }
        else if (len !== k % 10) bad = "record " + k + " has length " + len;
        else for (let i = 0; i < len; i++) if (view[off + i] !== k * 10 + i) { bad = "the payload of record " + k + " is damaged"; break; }
        got++;
      }
    });
    if (watch) watched = end.watch();
    if (!watched) loop(() => end.drain());
    return 1;
  });
  ctx.on("produce", ({ slab, records, mode }) => {
    const src = new Int32Array(9), meta = new Int32Array(1);
    sent = 0; code = 0; full = 0;
    end = ctx.mailbox(slab ? SLAB : FIXED, { role: "producer", mode });
    push = () => {
      if (!slab) { src[0] = sent; src[1] = ~sent; return end.push(src, 0); }
      const len = sent % 10;
      for (let i = 0; i < len; i++) src[i] = sent * 10 + i;
      meta[0] = sent;
      return end.pushSlab(src, 0, len, meta, 0);
    };
    loop(() => {
      while (sent < records && (code = push()) === 0) sent++;
      if (code === 1) full++;
      if (sent === records || code > 1) clearTimeout(timer);
    });
    return 1;
  });
  ctx.on("push", () => push());             // one more, by hand: its code
  ctx.on("state", () => ({ got, bad, sent, code, full, watched, mode: end.mode, pending: end.pending, can: typeof Atomics.waitAsync === "function" }));
  ctx.on("sync", () => 1);
}

// ---------------------------------------------------------------- what a row works with

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const text = (f) => f === null ? "nothing" : f.length === 0 ? "a detached view" : f.join(",");

function bench(lw, isolated) {
  const problems = [], notes = [], handles = [];
  let v = 0;                                // every frame of a row has its own number
  const t = {
    lw, isolated, problems, notes, checks: 0, shared: isolated ? "shared" : "transfer",
    check(ok, what) { t.checks++; if (ok !== true) problems.push(what); return ok === true; },
    end() { for (const h of handles) h.destroy(); },
    keep(h) { handles.push(h); return h; },  // a handle made without t.worker(), destroyed at the end too
    // Until f() is true; false: it stayed false for STALL_MS.
    waitFor: (f) => t.until(async () => ({ done: await f(), at: 0 })),

    worker(body) {
      const h = lw.defineWorker(body, { onError: (e) => problems.push("uncaught in the worker: " + e.message) }).spawn();
      h.on("error", (e) => problems.push("a post() handler threw in the worker: " + e.message));
      handles.push(h);
      return h;
    },
    // A worker with `body`, and the same body here over its handle. sync(): n round trips.
    pair(body) {
      const h = t.worker(body), here = new Map();
      body({ on: (type, fn) => here.set(type, fn), frameChannel: (l, o) => h.frameChannel(l, o), mailbox: (l, o) => h.mailbox(l, o) });
      return {
        h, page: { call: async (type, d) => here.get(type)(d) }, worker: { call: (type, d) => h.call(type, d) },
        async sync(n = 2) { while (n-- > 0) await h.call("sync"); }
      };
    },
    // fn(x, from, to, way) for both directions, each with its own worker.
    async bothWays(body, fn) {
      for (const way of ["worker -> page", "page -> worker"]) {
        const x = t.pair(body), out = way === "worker -> page";
        await fn(x, out ? x.worker : x.page, out ? x.page : x.worker, way);
        x.h.destroy();
      }
    },
    // PUTS frames, one at a time. Returns what is wrong, or "".
    async put(x, from, to, p, c) {
      let refused = 0, wrong = "";
      for (let i = 0; i < PUTS; i++) {
        if (await from.call("put", { name: p, v: ++v }) !== true) refused++;
        await x.sync();
        const f = await to.call("read", c);
        if (wrong === "" && text(f) !== v + "," + -v) wrong = "wrote " + v + ", read " + text(f);
      }
      return [refused ? "produce() refused " + refused + " of " + PUTS : "", wrong].filter(Boolean).join("; ");
    },
    async frames(x, from, to, what, p = "p", c = "c") {
      const wrong = await t.put(x, from, to, p, c);
      t.check(wrong === "", what + ": " + wrong);
    },
    async modes(x, what, want, ...ends) {
      for (const [side, name] of ends) {
        const s = await side.call("state", name);
        t.check(s.mode === want, what + ": " + (name[0] === "p" ? "the producer" : "the consumer") + " says " + s.mode + ", not " + want);
      }
    },
    one: () => ++v,
    // Until look() says done. look() -> { done, at }; at = how far it is. false: it stood still for STALL_MS.
    async until(look) {
      let at = -1, since = performance.now();
      for (;;) {
        const s = await look();
        if (s.done) return true;
        if (s.at !== at) { at = s.at; since = performance.now(); }
        if (performance.now() - since > STALL_MS) return false;
        await sleep(2);
      }
    },
    // One lane, from `from` to `to`, all its records. false: a check failed.
    async lane(x, from, to, what, o) {
      await to.call("consume", o); await from.call("produce", { ...o, records: RECORDS });
      let c = null;
      const ended = await t.until(async () => { c = await to.call("state"); return { done: c.bad !== "" || c.got >= RECORDS, at: c.got }; });
      if (o.watch) {
        t.notes.push(what + ": watch() " + c.watched);
        if (!t.check(c.watched === c.can, what + ": watch() returned " + c.watched + ", Atomics.waitAsync " + (c.can ? "is here" : "is missing"))) return false;
      }
      if (!t.check(ended, what + ": stopped at " + c.got + " of " + RECORDS + ", " + c.pending + " here and not delivered")) return false;
      if (!t.check(c.bad === "", what + ": " + c.bad)) return false;
      await x.sync(4);                      // a record that came twice would be here now
      c = await to.call("state"); const p = await from.call("state");
      t.check(c.got === RECORDS && p.sent === RECORDS, what + ": " + p.sent + " accepted, " + c.got + " delivered");
      t.check(p.full > 0, what + ": the lane was never full, so the row did not test the bound");
      t.check(c.pending === 0 && p.pending === 0, what + ": all delivered, pending is " + p.pending + " / " + c.pending);
      for (const [s, who] of [[p, "producer"], [c, "consumer"]]) t.check(s.mode === t.shared, what + ": the " + who + " says " + s.mode + ", not " + t.shared);
      return true;
    }
  };
  return t;
}

// ---------------------------------------------------------------- the rows

// frameChannel, the same steps in both directions.
const frames = (name, on, fn) => ({ name: "frames: " + name, on, run: (t) => t.bothWays(frameEnds, (x, from, to, way) => fn(t, x, from, to, way)) });

const lanes = (name, slab) => ({
  name: "mailbox: " + name, on: "both",
  async run(t) {
    for (const watch of [true, false]) {
      await t.bothWays(laneEnd, (x, from, to, way) => t.lane(x, from, to, way + (watch ? ", watch()" : ", drain()"), { slab, watch }));
    }
  }
});

export const rows = [
  frames("same options", "both", async (t, x, from, to, way) => {
    await to.call("consumer", { name: "c" }); await from.call("producer", { name: "p" }); await x.sync(4);
    await t.frames(x, from, to, way);
    const last = await to.call("read", "c"), copy = await to.call("copy", "c");
    t.check(text(copy) === text(last), way + ": read() gave " + text(last) + ", readInto() " + text(copy));
    await t.modes(x, way, t.shared, [from, "p"], [to, "c"]);
  }),

  frames("a late consumer", "both", async (t, x, from, to, way) => {
    await from.call("producer", { name: "p" });
    for (let i = 0; i < 3; i++) await from.call("put", { name: "p", v: t.one() });
    await x.sync(); await to.call("consumer", { name: "c" }); await x.sync(4);
    await t.frames(x, from, to, way);
  }),

  frames("the consumer replaced, three times", "both", async (t, x, from, to, way) => {
    await to.call("consumer", { name: "c" }); await from.call("producer", { name: "p" }); await x.sync(4);
    for (let i = 0; i < 4; i++) {
      if (i > 0) { await to.call("dispose", "c"); await to.call("consumer", { name: "c" }); await x.sync(4); }
      await t.frames(x, from, to, way + ", consumer " + (i + 1));
    }
  }),

  frames("the producer replaced", "both", async (t, x, from, to, way) => {
    await to.call("consumer", { name: "c" }); await from.call("producer", { name: "p" }); await x.sync(4);
    await t.frames(x, from, to, way + ", producer 1");
    await from.call("dispose", "p"); await from.call("producer", { name: "p" }); await x.sync(4);
    await t.frames(x, from, to, way + ", producer 2");
  }),

  // The end on the page is kept, the worker and its end are new.
  frames("terminate() and spawn()", "both", async (t, x, from, to, way) => {
    const end = from === x.worker ? ["producer", { name: "p" }] : ["consumer", { name: "c" }];
    await to.call("consumer", { name: "c" }); await from.call("producer", { name: "p" }); await x.sync(4);
    await t.frames(x, from, to, way + ", worker 1");
    x.h.terminate(); x.h.spawn();
    await x.worker.call(...end); await x.sync(4);
    await t.frames(x, from, to, way + ", worker 2");
  }),

  frames("count 3 on the producer, 2 on the consumer", "both", async (t, x, from, to, way) => {
    await to.call("consumer", { name: "c", count: 2 }); await from.call("producer", { name: "p", count: 3 }); await x.sync(4);
    await t.frames(x, from, to, way);
    await t.modes(x, way, t.shared, [from, "p"], [to, "c"]);
    const n = (await to.call("state", "c")).count, want = t.isolated ? 3 : 2;   // on the ring it stays the consumer's own
    t.check(n === want, way + ": the consumer's count is " + n + ", not " + want);
  }),

  frames("the consumer opts out of shared memory", "both", async (t, x, from, to, way) => {
    const first = t.one();
    await from.call("producer", { name: "p" }); await from.call("put", { name: "p", v: first });
    await to.call("consumer", { name: "c", mode: "transfer" }); await x.sync(4);
    // Only a switch sends it again: on a plain page that frame went to nobody.
    const f = await to.call("read", "c"), want = t.isolated ? first + "," + -first : "nothing";
    t.check(text(f) === want, way + ": the frame from before the switch: read " + text(f) + ", not " + want);
    await t.frames(x, from, to, way);
    await t.modes(x, way, "transfer", [from, "p"], [to, "c"]);
  }),

  frames("a producer with mode \"shared\" is refused, then taken", "isolated", async (t, x, from, to, way) => {
    await from.call("producer", { name: "p", mode: "shared" }); await to.call("consumer", { name: "c", mode: "transfer" }); await x.sync(4);
    const ok = await from.call("put", { name: "p", v: t.one() });
    t.check(ok === false, way + ": nobody reads the shared memory, and produce() said " + ok);
    await t.modes(x, way, "shared", [from, "p"]);
    await to.call("consumer", { name: "c2" }); await x.sync(4);
    await t.frames(x, from, to, way + ", a consumer that takes it", "p", "c2");
  }),

  // By design: "shared" is about this side, it does not check the other end.
  frames("a consumer with mode \"shared\", a ring producer", "isolated", async (t, x, from, to, way) => {
    await to.call("consumer", { name: "c", mode: "shared" }); await from.call("producer", { name: "p", mode: "transfer" }); await x.sync(4);
    await t.frames(x, from, to, way);
    await t.modes(x, way, "transfer", [from, "p"], [to, "c"]);
  }),

  // The new producer is a ring one and is built, and sends, before the old one goes.
  frames("a ring producer takes over from a live one", "both", async (t, x, from, to, way) => {
    await to.call("consumer", { name: "c" }); await from.call("producer", { name: "p" }); await x.sync(4);
    await t.frames(x, from, to, way + ", producer 1");
    await from.call("producer", { name: "p2", mode: "transfer" }); await x.sync(4);
    await from.call("put", { name: "p2", v: t.one() }); await x.sync();
    await from.call("dispose", "p"); await x.sync(4);
    await t.frames(x, from, to, way + ", producer 2", "p2");
  }),

  // Consumer 2 is built while 1 lives (and 1 goes, or stays), or right after it went; before: frames read by 1, k: frames in between.
  ...[["overlap", "the old one goes later"], ["both", "both stay"], ["before", "the old one went first"]].map(([order, label]) => ({
    name: "frames: a second consumer, " + label, on: "both",
    async run(t) {
      const stopped = { "worker -> page": [], "page -> worker": [] }; let why = "", cells = 0;
      for (const count of [2, 3]) for (const before of [0, 1, 3]) for (const k of [0, 1, 3, 8]) {
        cells++;
        await t.bothWays(frameEnds, async (x, from, to, way) => {
          const put = async (...names) => { await from.call("put", { name: "p", v: t.one() }); await x.sync(); for (const n of names) await to.call("read", n); };
          let wrong = "";
          try {
            await from.call("producer", { name: "p", count }); await to.call("consumer", { name: "c", count }); await x.sync(4);
            for (let i = 0; i < before; i++) await put("c");
            if (order === "before") await to.call("dispose", "c");
            await to.call("consumer", { name: "c2", count }); await x.sync(4);
            for (let i = 0; i < k; i++) await (order === "before" ? put("c2") : put("c", "c2"));
            if (order === "overlap") await to.call("dispose", "c");
            await x.sync(4);
            wrong = await t.put(x, from, to, "p", "c2");
          } catch (e) { wrong = "threw " + e.message; }     // an uncaught error in the worker rejects the call() that waits
          if (wrong) { stopped[way].push([count, before, k].join("/")); why = why || wrong; }
        });
      }
      for (const way of Object.keys(stopped)) {
        t.check(stopped[way].length === 0, way + ": " + stopped[way].length + " of " + cells + " stopped (count/before/k " + stopped[way].join(" ") + "): " + why);
      }
    }
  })),

  lanes("every record once and in order, push()", false),
  lanes("every record once and in order, pushSlab()", true),

  // terminate() in the middle of a stream that does not end, then both ends again.
  {
    name: "mailbox: terminate() and spawn()", on: "both",
    run: (t) => t.bothWays(laneEnd, async (x, from, to, way) => {
      await to.call("consume", {}); await from.call("produce", { records: 1e9 });
      let c = null;
      const ran = await t.until(async () => { c = await to.call("state"); return { done: c.bad !== "" || c.got >= 100, at: c.got }; });
      if (!t.check(ran && c.bad === "", way + ", worker 1: " + (c.bad || "stopped at " + c.got))) return;
      x.h.terminate();
      if (from === x.page) {
        const code = await from.call("push");
        if (!t.check(code === t.lw.mailbox.RETIRED, way + ": push() returned " + code + " after terminate(), not RETIRED")) return;
      }
      x.h.spawn();
      await t.lane(x, from, to, way + ", worker 2", {});
    })
  },

  {
    name: "mode \"shared\" throws without isolation", on: "plain",
    async run(t) {
      const x = t.pair(frameEnds), y = t.pair(laneEnd);
      for (const [pair, type, what] of [[x, "producer", "frameChannel"], [x, "consumer", "frameChannel"], [y, "produce", "mailbox"], [y, "consume", "mailbox"]]) {
        for (const side of ["page", "worker"]) {
          let said = "";
          try { await pair[side].call(type, { name: "s", mode: "shared", records: 0 }); } catch (e) { said = e.message; }
          t.check(/SharedArrayBuffer/.test(said), what + " " + type + ", in the " + side + ": " + (said ? "threw " + said : "did not throw"));
        }
      }
    }
  },

  // canvas: one adopted canvas and its control in the worker. V13, V23: lane G (wave 8); the others: the wave 8 audit's cases,
  // rows R4-R12 of its VERDICTS.md.

  // requestAnimationFrame's time can lie before the now() that started the loop (a start: frame() or resume()). Two legs.
  // Shifted, the proof: 3 canvases whose worker, before onCanvas(), wraps requestAnimationFrame to hand the loop its time 1000 s
  // back, so the first delta after every start lies before that now() on any host. An engine that takes rAF's time as it is fails
  // here on every run; the right one gives first deltas of exactly 0 and later ones >= 0. A worker with no requestAnimationFrame,
  // or a loop that did not run through the wrapper, is a failure, not a pass.
  // Real, the witness that browsers do it: 25 canvases, four resume() each, rAF's own time. One start does not always show it
  // (Chromium mostly does for a frame() called at once, Firefox for a resume() at some moment between two frames), and a host may
  // never do it (hosted Firefox 153 did not), so this leg alone cannot fail an engine on every run.
  {
    name: "canvas: no frame() delta is below 0", on: "both",
    async run(t) {
      const real = (ctx) => {
        let dts = [], ctl = null;
        ctx.onCanvas((c, k) => { ctl = k; ctl.frame((dt) => { dts.push(dt); }); });
        ctx.on("dts", () => dts);
        ctx.on("again", (ms, reply) => { ctl.pause(); dts = []; setTimeout(() => { ctl.resume(); reply(1); }, ms); });
      };
      const shifted = (ctx) => {
        const raf = self.requestAnimationFrame, has = typeof raf === "function";
        let dts = [], ctl = null, calls = 0, frames = 0;
        if (has) self.requestAnimationFrame = (cb) => raf.call(self, (ts) => { calls++; cb(ts - 1e6); });
        ctx.onCanvas((c, k) => { ctl = k; ctl.frame((dt) => { frames++; dts.push(dt); }); });
        ctx.on("dts", () => dts);
        ctx.on("again", (ms, reply) => { ctl.pause(); dts = []; setTimeout(() => { ctl.resume(); reply(1); }, ms); });
        ctx.on("wrapped", () => ({ has, calls, frames }));
      };
      // n canvases of `body`, five starts each: { first, resumed, later }, or null: a check failed. wrapped: check the wrapper.
      const leg = async (n, body, wrapped) => {
        const first = [], resumed = [], later = [];
        for (let i = 0; i < n; i++) {
          const canvas = canvasEl(), h = t.worker(body);
          if (wrapped && !t.check((await h.call("wrapped")).has === true, "setup: the worker has no requestAnimationFrame to wrap")) return null;
          h.adoptCanvas(canvas);
          for (let k = 0; k < 5; k++) {
            if (k > 0) await h.call("again", (i + 3 * k) % 13);
            let dts = [];
            if (!await t.until(async () => { dts = await h.call("dts"); return { done: dts.length >= 4, at: dts.length }; })) { t.check(false, "the loop stood still after " + dts.length + " frames"); return null; }
            (k === 0 ? first : resumed).push(dts[0]); later.push(...dts.slice(1));
          }
          if (wrapped) {
            const w = await h.call("wrapped");
            if (!t.check(w.frames > 0 && w.calls >= w.frames, "setup: the wrapped requestAnimationFrame ran " + w.calls + " times for " + w.frames + " frames")) return null;
          }
          h.destroy(); canvas.remove();
        }
        return { first, resumed, later };
      };
      const below = (r, how) => {
        for (const [dts, what] of [[r.first, "the first delta"], [r.resumed, "the first delta after resume()"], [r.later, "a later delta"]]) {
          const low = dts.filter((d) => !(d >= 0));
          t.check(low.length === 0, what + how + " is below 0 in " + low.length + " of " + dts.length + ", lowest " + Math.min(...dts));
        }
      };
      const s = await leg(3, shifted, true);
      if (s === null) return;
      below(s, ", rAF time shifted 1000 s back,");
      for (const [dts, what] of [[s.first, "the first delta"], [s.resumed, "the first delta after resume()"]]) {
        const high = dts.filter((d) => d > 0);
        t.check(high.length === 0, what + ", rAF time shifted 1000 s back, is above 0 in " + high.length + " of " + dts.length + ", highest " + Math.max(...dts));
      }
      const r = await leg(25, real, false);
      if (r !== null) below(r, "");
    }
  },

  // Each log gets "|" from a listener before the two, so it shows which message reached which of them.
  {
    name: "canvas: a listener that removes itself does not hide the next one", on: "both",
    async run(t) {
      const canvas = canvasEl();
      const h = t.worker((ctx) => {
        const log = { onResize: "", onVisibility: "" };
        ctx.onCanvas((c, ctl) => {
          for (const on of Object.keys(log)) {
            ctl[on](() => { log[on] += "|"; });
            const off = ctl[on](() => { log[on] += "A"; off(); });
            ctl[on](() => { log[on] += "B"; });
          }
        });
        ctx.on("log", () => log);
      });
      const adoption = h.adoptCanvas(canvas);
      adoption.resize(); adoption.pause(); adoption.resume();     // one message each at least; the answer comes behind them
      const log = await h.call("log");
      for (const on of Object.keys(log)) t.check(/^\|AB(\|B)*$/.test(log[on]), on + ": the log is " + (log[on] || "empty") + ", not |AB|B...");
      canvas.remove();
    }
  },

  // R4 (V104). A count, not a time: a 5 ms loop armed before 20 worker timer steps of 5 ms ticks about 20 times in them if it runs.
  {
    name: "canvas: a control made in a hidden tab starts hidden", on: "both",
    async run(t) {
      const hide = hiding();
      const h = t.worker((ctx) => {
        let got = 0, ticks = 0;
        const A = ctx.onCanvas(() => { got++; });
        ctx.on("got", () => got);
        ctx.on("aVis", () => A.visible);
        ctx.on("makeB", () => { const B = ctx.onCanvas(() => {}), v = B.visible; B.frame(() => { ticks++; }, { interval: 5 }); return v; });
        ctx.on("window", () => new Promise((r) => { const t0 = ticks; let n = 0; const s = () => { if (++n >= 20) r(ticks - t0); else setTimeout(s, 5); }; setTimeout(s, 5); }));
      });
      h.adoptCanvas(canvasEl());
      if (!t.check(await t.waitFor(async () => await h.call("got") >= 1), "setup: the canvas did not come")) return;
      hide(true);
      if (!t.check(await t.waitFor(async () => await h.call("aVis") === false), "setup: the first control never saw the tab hidden")) return;
      const v = await h.call("makeB"), ticks = await h.call("window");
      t.check(v === false, "a control made in a hidden tab, while another holds the canvas, reads visible " + v);
      t.check(ticks === 0, "its 5 ms loop ticked " + ticks + " times in 20 timer steps of a hidden tab");
      hide(false);
    }
  },

  // R5 (V105).
  {
    name: "canvas: ctl.visible in the callback of a canvas adopted in a hidden tab", on: "both",
    async run(t) {
      const hide = hiding();
      const h = t.worker((ctx) => { const seen = []; ctx.onCanvas((c, k) => { seen.push(k.visible); }); ctx.on("seen", () => seen); });
      hide(true);
      for (let i = 1; i <= 2; i++) {
        h.adoptCanvas(canvasEl());
        let seen = [];
        if (!t.check(await t.waitFor(async () => (seen = await h.call("seen")).length >= i), "setup: canvas " + i + " did not come")) return;
        t.check(seen[i - 1] === false, "canvas " + i + ": inside the callback ctl.visible is " + seen[i - 1] + " in a hidden tab");
      }
      hide(false);
    }
  },

  // R6 (V106, V116). Order, not time. (1) A 20 ms loop that replaces one of 100 s must tick before 50 worker timer steps of
  // 20 ms end: it is armed before them, and the old loop's next tick is 100 s away (100x the window). (2) A 100 s loop that
  // replaces a running rAF loop from a message must not tick before the worker's own third animation frame after the call:
  // the old loop's frame, asked for before, would come at the first.
  {
    name: "canvas: a new frame() drops the old loop's pending frame", on: "both",
    async run(t) {
      const h = t.worker((ctx) => {
        let got = 0, n = 0;
        const A = ctx.onCanvas(() => { got++; });
        ctx.on("got", () => got);
        ctx.on("raf", () => typeof requestAnimationFrame === "function");
        ctx.on("slowToFast", () => new Promise((r) => {
          let fast = 0, i = 0;
          A.frame(() => {}, { interval: 100000 });
          const stop = A.frame(() => { fast++; }, { interval: 20 });
          const s = () => { if (++i >= 50) { stop(); r(fast); } else setTimeout(s, 20); };
          setTimeout(s, 20);
        }));
        ctx.on("start", () => { A.frame(() => { n++; }); return 1; });
        ctx.on("n", () => n);
        ctx.on("replace", () => new Promise((r) => {
          let slow = 0, i = 0;
          A.frame(() => { slow++; }, { interval: 100000 });
          const s = () => { if (++i >= 3) r(slow); else requestAnimationFrame(s); };
          requestAnimationFrame(s);
        }));
      });
      h.adoptCanvas(canvasEl());
      if (!t.check(await t.waitFor(async () => await h.call("got") >= 1), "setup: the canvas did not come")) return;
      const fast = await h.call("slowToFast");
      t.check(fast >= 1, "a 20 ms loop that replaced a 100 s one ticked " + fast + " times in 50 timer steps of 20 ms");
      if (!t.check(await h.call("raf"), "setup: no requestAnimationFrame in the worker")) return;
      await h.call("start");
      if (!t.check(await t.waitFor(async () => await h.call("n") >= 3), "setup: the rAF loop does not run")) return;
      const slow = await h.call("replace");
      t.check(slow === 0, "a 100 s loop that replaced a running rAF loop ticked " + slow + " times in 3 animation frames");
    }
  },

  // R7 (V107). Counts per resize message: the listener outside any callback counts the messages.
  {
    name: "canvas: a listener one control's callback puts on another is dropped at its next canvas", on: "both",
    async run(t) {
      const h = t.worker((ctx) => {
        const n = { cbs: 0, own: 0, other: 0, sizes: 0 };
        const A = ctx.onCanvas(() => {});
        A.onResize(() => { n.sizes++; });
        ctx.onCanvas((c, k) => { n.cbs++; k.onResize(() => { n.own++; }); A.onResize(() => { n.other++; }); });
        ctx.on("n", () => ({ ...n }));
        ctx.on("reset", () => { n.own = 0; n.other = 0; n.sizes = 0; });
      });
      let last = null, n = null;
      for (let i = 1; i <= 3; i++) {
        last = h.adoptCanvas(canvasEl());
        if (!t.check(await t.waitFor(async () => (await h.call("n")).cbs >= i), "setup: no callback for canvas " + i)) return;
      }
      await h.call("reset");
      last.resize();
      if (!t.check(await t.waitFor(async () => (n = await h.call("n")).sizes >= 1), "setup: no resize came")) return;
      t.check(n.own === n.sizes, "the callback's listener on its own control: " + n.own + " calls for " + n.sizes + " resize(s)");
      t.check(n.other === n.sizes, "the callback's listener on the other control, after 3 canvases: " + n.other + " calls for " + n.sizes + " resize(s)");
    }
  },

  // R10 (V110). Order: the worker sets `threw` just before the throw; the error is posted in the microtasks after it, so before
  // the answer to the call that reads `threw`. The engine throws a rejection again after it reported it (as for a post handler),
  // which Chromium shows as a page error; each body handles it, as an app would.
  {
    name: "canvas: an async callback's error reaches h.on(\"error\")", on: "both",
    async run(t) {
      const bodies = {
        sync: (ctx) => { let threw = false; ctx.on("threw", () => threw); self.addEventListener("unhandledrejection", (e) => { if (/^cb-/.test(e.reason && e.reason.message)) e.preventDefault(); }); ctx.onCanvas(() => { threw = true; throw new Error("cb-sync"); }); },
        before: (ctx) => { let threw = false; ctx.on("threw", () => threw); self.addEventListener("unhandledrejection", (e) => { if (/^cb-/.test(e.reason && e.reason.message)) e.preventDefault(); }); ctx.onCanvas(async () => { threw = true; throw new Error("cb-before"); }); },
        after: (ctx) => { let threw = false; ctx.on("threw", () => threw); self.addEventListener("unhandledrejection", (e) => { if (/^cb-/.test(e.reason && e.reason.message)) e.preventDefault(); }); ctx.onCanvas(async () => { await null; threw = true; throw new Error("cb-after"); }); },
        late: (ctx) => {
          let threw = false; ctx.on("threw", () => threw); self.addEventListener("unhandledrejection", (e) => { if (/^cb-/.test(e.reason && e.reason.message)) e.preventDefault(); });
          ctx.on("go", async () => { await null; ctx.onCanvas(async () => { await null; threw = true; throw new Error("cb-late"); }); });
        }
      };
      for (const k of Object.keys(bodies)) {
        const errs = [], said = [];
        const h = t.keep(t.lw.defineWorker(bodies[k], { onError: (e) => said.push(e.message) }).spawn());
        h.on("error", (e) => errs.push(e && e.message));
        h.adoptCanvas(canvasEl());
        if (k === "late") h.post("go");
        if (!t.check(await t.waitFor(async () => await h.call("threw")), k + ": setup: the callback did not throw")) continue;
        t.check(errs.join() === "cb-" + k, k + ": h.on(\"error\") got [" + errs.join() + "], onError [" + said.join() + "]");
      }
    }
  },

  // R11 (V111). Counts, as in R4: 20 worker timer steps of 5 ms, visible, hidden, then with the adoption paused.
  {
    name: "canvas: frame() after dispose() starts nothing", on: "both",
    async run(t) {
      const hide = hiding();
      const h = t.worker((ctx) => {
        let got = 0, ticks = 0;
        const A = ctx.onCanvas(() => { got++; }), B = ctx.onCanvas(() => {});   // B: a live control, to see the hide arrive
        ctx.on("got", () => got);
        ctx.on("bVis", () => B.visible);
        ctx.on("go", () => { A.dispose(); A.frame(() => { ticks++; }, { interval: 5 }); return 1; });
        ctx.on("window", () => new Promise((r) => { const t0 = ticks; let n = 0; const s = () => { if (++n >= 20) r(ticks - t0); else setTimeout(s, 5); }; setTimeout(s, 5); }));
      });
      const a = h.adoptCanvas(canvasEl());
      if (!t.check(await t.waitFor(async () => await h.call("got") >= 1), "setup: the canvas did not come")) return;
      await h.call("go");
      const visible = await h.call("window");
      hide(true);
      if (!t.check(await t.waitFor(async () => await h.call("bVis") === false), "setup: the live control never saw the tab hidden")) return;
      const hidden = await h.call("window");
      hide(false); a.pause();
      const paused = await h.call("window");
      t.check(visible + hidden + paused === 0, "a loop started after dispose() ticked " + visible + " / " + hidden + " / " + paused + " times (visible / hidden / paused) in 20 timer steps each");
    }
  },

  // R12 (V112): a removeEventListener that throws once, as foreign code may. The second half is order: the visibility message
  // of an adoption is posted with it, so it is there one round trip after its callback ran. By design adoptCanvas() still
  // throws that error, after the new canvas is sent and wired.
  {
    name: "canvas: teardown when removeEventListener throws", on: "both",
    async run(t) {
      const rm = window.removeEventListener;
      const throwOnce = () => { window.removeEventListener = function () { window.removeEventListener = rm; throw new Error("rm-throws"); }; };
      const h = t.lw.defineWorker((ctx) => { ctx.on("ping", () => 1); }).spawn();
      h.adoptCanvas(canvasEl());
      throwOnce();
      let threw = "nothing", spawned = true;
      try { h.destroy(); } catch (e) { threw = e.message; }
      window.removeEventListener = rm;
      try { h.spawn(); } catch (e) { spawned = false; }
      t.check(h.destroyed === true && !spawned, "destroy() with a throwing removeEventListener (it threw " + threw + "): destroyed " + h.destroyed + ", spawn() " + (spawned ? "works" : "throws"));
      try { h.destroy(); } catch (e) {}
      const g = t.worker((ctx) => { const vis = [0, 0, 0]; let cbs = 0; ctx.onCanvas((c, k) => { const i = ++cbs; k.onVisibility(() => { vis[i]++; }); }); ctx.on("n", () => ({ vis, cbs })); });
      g.adoptCanvas(canvasEl());
      throwOnce();
      try { g.adoptCanvas(canvasEl()); } catch (e) {}
      window.removeEventListener = rm;
      if (!t.check(await t.waitFor(async () => (await g.call("n")).cbs >= 2), "setup: the second canvas did not come")) return;
      const n = await g.call("n");
      t.check(n.vis[2] >= 1, "a second adoptCanvas() whose old adoption threw at its end: its canvas got " + n.vis[2] + " visibility messages");
    }
  }
];

// A canvas on the page; hiding() -> hide(v): the page says the tab is hidden (v true) or not, as the audit's harness did.
function canvasEl() { const c = document.createElement("canvas"); c.style.width = "100px"; c.style.height = "50px"; document.body.append(c); return c; }
function hiding() {
  let hidden = false;
  Object.defineProperty(document, "hidden", { configurable: true, get: () => hidden });
  return (v) => { hidden = v; document.dispatchEvent(new Event("visibilitychange")); };
}

// In the page: one row on one engine. A throw is a problem like any other.
export async function runRow(name, engine) {
  const isolated = self.crossOriginIsolated, row = rows.find((r) => r.name === name);
  const t = bench(await import(engine), isolated);
  try { await row.run(t); } catch (e) { t.problems.push("the row threw: " + (e && e.message || e)); }
  t.end();
  return { name: row.name, isolated, checks: t.checks, problems: t.problems, notes: t.notes };
}
