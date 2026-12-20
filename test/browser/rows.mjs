// rows.mjs -- what run.mjs checks in a real page. run.mjs imports it for the names, the page imports it to run one row.
//
// A row is { name, on, run(t) }; on: "both" pages, or only the "isolated" (COOP / COEP) or the "plain" one. Nothing here is
// timed: the frame rows count round trips (a message sent before an answer is here when the answer is), the mailbox rows
// wait for a record count and give up only when it stands still for STALL_MS.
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
  }
];

// In the page: one row on one engine. A throw is a problem like any other.
export async function runRow(name, engine) {
  const isolated = self.crossOriginIsolated, row = rows.find((r) => r.name === name);
  const t = bench(await import(engine), isolated);
  try { await row.run(t); } catch (e) { t.problems.push("the row threw: " + (e && e.message || e)); }
  t.end();
  return { name: row.name, isolated, checks: t.checks, problems: t.problems, notes: t.notes };
}
