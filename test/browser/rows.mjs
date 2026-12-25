// rows.mjs -- what run.mjs checks in a real page. run.mjs imports it for the names, the page imports it to run one row.
//
// A row is { name, on, run(t) }; on: "both" pages, or only the "isolated" (COOP / COEP) or the "plain" one. Nothing here is
// timed: the frame rows count round trips (a message sent before an answer is here when the answer is), the mailbox rows
// wait for a record count and give up only when it stands still for STALL_MS.
// The mpmc rows count starts, results and settle() calls, and wait for round trips; they give up when nothing moves (JOBS).
// The canvas rows order events against worker timer steps or animation frames, or count calls; none compares a clock.
// A hidden tab is the page-level override the wave 8 audit used: document.hidden and a visibilitychange event.
// frameEnds(), laneEnd() and jobEnd() are worker bodies, so they use nothing from outside. The first two also run on the page, over
// the handle: a row can then put either end on either thread. A queue has only one end that pushes, the page.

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

// One worker of a queue. Job n has n % 6 words, n * 8 + i each: the page knows a job of 0 words by its ticket only, so the page judges.
// Every start of a job is counted first: in `runs` (memory of the test, from `base` on), or by a post where there is no such memory.
// style: "finish" within onJob; "mix" by ticket: within onJob, the result at once and done() two "sync" later, or both in a later task;
// "hold" and "told" stay unfinished until "release", the result of "told" goes out at once; "silent" finishes and says nothing.
function jobEnd(ctx) {
  let end = null, lane = null, runs = null, base = 0, style = "", timer = 0, left = [], ripe = [], peak = 0, bad = "";
  const whole = (j) => { for (let i = 0; i < j.len; i++) if (j.view[j.off + i] !== j.view[j.off] + i) return 0; return 1; };
  const tell = (j) => {
    const r = [j.t, j.len, j.len ? j.view[j.off] : -1, whole(j)];
    if (lane === null) ctx.post("res", r); else if (lane.push(r, 0) !== 0) bad = "the result lane is full";
  };
  // A job that was told is looked at again: its slot must not have been used meanwhile.
  const finish = (j) => {
    if (!j.told) tell(j); else if (j.len && j.view[j.off] !== j.first || !whole(j)) bad = "a job changed under its worker, after its result and before done()";
    left.splice(left.indexOf(j), 1);
    end.done(j.t);
  };
  const onJob = (view, off, len, t) => {
    if (runs) Atomics.add(runs, base + t, 1); else ctx.post("ran", t);
    const j = { view, off, len, t, first: len ? view[off] : -1, told: false };
    const how = style === "mix" ? ["finish", "told", "hold"][t % 3] : style;
    if (how === "silent") return;
    if (how !== "hold") { tell(j); j.told = true; }
    if (how === "finish") return;
    left.push(j); peak = Math.max(peak, left.length);
    if (style === "mix" && how === "hold") setTimeout(finish, 0, j);
    return true;
  };
  ctx.on("open", (o) => {
    clearTimeout(timer); left = []; ripe = []; peak = 0; bad = "";
    runs = o.runs; base = o.base; style = o.style;
    lane = o.lane ? ctx.mailbox(o.lane, { role: "producer" }) : null;
    end = ctx.mpmc(o.layout, { inflight: o.inflight, wake: o.wake, onJob });
    const watched = o.pull ? end.watch() : false;
    if (o.pull && !watched) { const tick = () => { timer = setTimeout(tick, 0); end.drain(); }; tick(); }
    return { watched, can: typeof Atomics === "object" && typeof Atomics.waitAsync === "function" };
  });
  ctx.on("attached", () => end.attached);
  ctx.on("watch", () => end.watch());
  ctx.on("drain", () => end.drain());
  ctx.on("unwatch", () => { end.unwatch(); return 1; });
  // Finish n of the jobs that are left (all of them without n), then go on in another style.
  ctx.on("release", ({ n, style: to }) => { style = to || style; for (const j of left.slice(0, n)) finish(j); return 1; });
  ctx.on("spin", (beat) => { for (;;) { end.drain(); Atomics.add(beat, 0, 1); } });   // never comes back
  ctx.on("state", () => ({ left: left.length, peak, bad }));
  // A job told before the last "sync" is over at this one: between the two the page has settled it, and pushed into every slot it could get.
  ctx.on("sync", () => {
    if (style !== "mix") return 1;
    const now = ripe;
    ripe = left.filter((j) => j.told && !now.includes(j));
    for (const j of now) finish(j);
    return 1;
  });
}

// ---------------------------------------------------------------- what a row works with

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const text = (f) => f === null ? "nothing" : f.length === 0 ? "a detached view" : f.join(",");

function bench(lw, isolated, browser) {
  const problems = [], notes = [], handles = [];
  let v = 0;                                // every frame of a row has its own number
  const t = {
    lw, isolated, browser, problems, notes, checks: 0, shared: isolated ? "shared" : "transfer",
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
    // Until look() says done. look() -> { done, at }; at = how far it is. false: it stood still for `stall` ms and `looks` looks.
    async until(look, stall = STALL_MS, looks = 1) {
      let at = -1, since = performance.now(), n = 0;
      for (;;) {
        const s = await look();
        if (s.done) return true;
        if (s.at !== at) { at = s.at; since = performance.now(); n = 0; }
        if (++n >= looks && performance.now() - since > stall) return false;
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

// One queue and its workers, with the record the page keeps itself: which ticket push() gave to which job, how often each worker
// started each ticket, how often settle() said true. Nothing of it is asked of the queue.
const TICKETS = 8192, INCARNATIONS = 8, WORDS = 5;
// Nothing new in 3 s and in 300 looks: the queue stands still. Only for a look that is a round trip with every worker it waits for, so that
// a worker held up by its host is not taken for a queue that stopped. One in an endless task answers nothing: wait for it with t.waitFor().
const JOBS = { stall: 3000, looks: 300 };

function queue(t, layout, mode, inflight = 2) {
  const bytes = 4 * TICKETS * INCARNATIONS, runs = new Int32Array(t.isolated ? new SharedArrayBuffer(bytes) : bytes / 4);
  const q = t.lw.mpmc({ ...layout, words: WORDS }, mode === "auto" ? {} : { mode }), src = new Int32Array(WORDS);
  const jobOf = new Map(), tickets = [], settled = [], live = new Map(), number = new Map();   // handle -> number of its worker; live: of those that answer
  let opened = 0;
  const g = {
    q, mode, tickets, bad: "", done: 0, code: 0, what: mode + " on " + (t.isolated ? "the isolated" : "the plain") + " page",
    fail: (why) => { g.bad = g.bad || why; },
    check: (ok, why) => t.check(ok, g.what + ": " + why),
    // Up to n more jobs, until push() returns something else than 0. Returns how many went in.
    put(n) {
      let c = 0;
      for (g.code = 0; c < n; c++) {
        const job = tickets.length, len = job % (WORDS + 1);
        for (let i = 0; i < len; i++) src[i] = job * 8 + i;
        if ((g.code = q.push(src, 0, len)) !== 0) break;
        if (!(q.ticket >= 0 && q.ticket < TICKETS) || jobOf.has(q.ticket)) { g.fail("push() gave job " + job + " the ticket " + q.ticket); break; }
        tickets.push(q.ticket); settled.push(0); jobOf.set(q.ticket, job);
      }
      return c;
    },
    result(ticket, len, first, whole) {
      const job = jobOf.get(ticket);
      if (job === undefined) return g.fail("a result came for ticket " + ticket + ", which no job has");
      if (len !== job % (WORDS + 1)) g.fail("job " + job + " came with length " + len);
      else if (!whole || first !== (len ? job * 8 : -1)) g.fail("the payload of job " + job + " is damaged");
      if (q.settle(ticket)) { settled[job]++; g.done++; }
    },
    ran: (who, ticket) => Atomics.load(runs, who * TICKETS + ticket),
    // The jobs that worker number `who` started, at least once each.
    started: (who) => tickets.filter((x) => g.ran(who, x) > 0),
    // The worker in h joins the queue. It has answered once before anything else happens to it: Playwright's Firefox can lose
    // the page when a worker is ended while another one still starts. Returns its number.
    async open(h, o) {
      const who = opened++, first = !number.has(h);    // a handle keeps its listeners over terminate() and spawn()
      live.set(h, who); number.set(h, who);
      if (first) { h.on("res", (r) => g.result(...r)); h.on("ran", (x) => { runs[number.get(h) * TICKETS + x]++; }); }
      const lane = o.lane ? { capacity: 1024, words: 4 } : null;
      if (lane) { const c = h.mailbox(lane, { role: "consumer", onRecord: (v, at) => g.result(...v.subarray(at, at + 4)) }); g.lanes.push(c); }
      g.said = await h.call("open", { layout: { ...layout, words: WORDS }, inflight, runs: t.isolated ? runs : null, base: who * TICKETS, ...o, lane });
      q.join(h);
      if (!await g.until(() => h.call("attached"))) g.fail("worker " + who + " does not attach");
      return who;
    },
    lanes: [],
    lost(h) { live.delete(h); },
    // n round trips with every live worker; what they said before is here then.
    async sync(n = 1) { while (n-- > 0) { await Promise.all([...live.keys()].map((h) => h.call("sync"))); for (const c of g.lanes) c.drain(); } },
    // Until f() is true, or something is wrong. false: no result for JOBS.stall, or something is wrong.
    until: async (f) => await t.until(async () => { await g.sync(); return { done: g.bad !== "" || await f(), at: g.done }; }, JOBS.stall, JOBS.looks) && g.bad === "",
    // Until n jobs are settled. all: push meanwhile, until there are so many jobs.
    async settledAll(n, what, all = 0) {
      const ok = await g.until(() => { if (g.tickets.length < all) g.put(all - g.tickets.length); return g.done >= n; });
      return g.check(ok, what + ": " + (g.bad || "stopped at " + g.done + " of " + n + " jobs settled"));
    },
    // Every job: settled once, and started as often as due(ticket) says, over all workers. The queue is empty, and has counted no duplicate.
    async judge(due, reissued) {
      await g.sync(4);
      for (const h of live.keys()) {
        const s = await h.call("state");
        if (s.bad) g.fail(s.bad);
        g.check(s.left === 0, "all settled, a worker still has " + s.left + " jobs");
      }
      g.check(g.bad === "", g.bad);
      const wrong = [];
      tickets.forEach((x, job) => {
        let n = 0;
        for (let w = 0; w < opened; w++) n += g.ran(w, x);
        if (n !== due(x)) wrong.push("job " + job + " ran " + n + " times, not " + due(x));
        if (settled[job] !== 1) wrong.push("job " + job + " was settled " + settled[job] + " times");
      });
      g.check(wrong.length === 0, wrong[0] + " (and " + (wrong.length - 1) + " more)");
      g.check(q.pending === 0 && q.held === 0, "all settled, pending is " + q.pending + ", held " + q.held);
      g.check(q.dupes === 0, "dupes is " + q.dupes + ", not 0");
      g.check(q.reissued === reissued, "all settled, reissued is " + q.reissued + ", not " + reissued);
    }
  };
  const want = mode === "auto" ? t.shared : mode;
  g.shared = want === "shared";
  g.check(q.mode === want, "mode is " + q.mode + ", not " + want);
  return g;
}

// A row on two queues, one after the other: what "auto" gives on this page, and "transfer" by name. The second does not run when the first failed.
const queues = (name, layout, fn) => ({
  name: "mpmc: " + name, on: "both",
  async run(t) {
    for (const mode of ["auto", "transfer"]) {
      const g = queue(t, layout, mode);
      if (t.problems.length === 0) await fn(t, g);
      if (t.problems.length) return;
      g.q.dispose();
    }
  }
});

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
      // Only main's end of a queue has a mode. The name alone would also be in the ReferenceError of an engine that just goes on.
      let said = "";
      try { t.lw.mpmc({ capacity: 4, words: 1 }, { mode: "shared" }); } catch (e) { said = e.message; }
      t.check(/mode 'shared' needs SharedArrayBuffer/.test(said), "mpmc, in the page: " + (said ? "threw " + said : "did not throw"));
    }
  },

  // mpmc: a queue of jobs, the page pushes, workers take. settle() hides a job that ran twice, so each start of a job is counted.

  // First with jobs that do not finish, so that the places of all three workers fill and nothing depends on who is fast: exactly
  // `inflight` jobs in each worker, FULL at capacity, and held: a settled job a worker still has keeps its slot on shared memory only.
  // Then the other jobs, each worker's mixed: finished inside onJob, or done() in a later task, before or after its result was settled.
  queues("every job once", { capacity: 16 }, async (t, g) => {
    const all = 500, crew = [t.worker(jobEnd), t.worker(jobEnd), t.worker(jobEnd)], who = [];
    let odd = null;                         // judged when all three are up: Playwright's Firefox can lose the page when a worker is ended while another one starts
    for (const h of crew) { who.push(await g.open(h, { style: "told", pull: true, lane: true })); if (g.said.watched !== g.said.can) odd = g.said; }
    if (!g.check(odd === null, odd && "watch() returned " + odd.watched + ", Atomics.waitAsync " + (odd.can ? "is here" : "is missing"))) return;
    t.notes.push(g.what + ": " + g.q.mode + ", pulled by " + (g.said.can ? "watch()" : "drain() on a timer"));
    if (!g.check(g.q.workers === 3, "3 workers attached, workers is " + g.q.workers)) return;
    let n = g.put(17);
    if (!g.check(n === 16 && g.code === 1, "capacity 16, " + n + " jobs went in, then push() returned " + g.code)) return;
    if (!await g.settledAll(6, "three workers with 2 places")) return;
    await g.sync(4);
    const has = who.map((w) => g.started(w).length);
    if (!g.check(has.join() === "2,2,2", "three workers with inflight 2 have " + has + " unfinished jobs")) return;
    if (!g.check(g.q.held === (g.shared ? 6 : 0), "6 jobs settled and not finished, held is " + g.q.held)) return;
    n = g.put(7);
    if (!g.check(n === (g.shared ? 0 : 6) && g.code === 1, "6 jobs settled and not finished, " + n + " more went in, then push() returned " + g.code)) return;
    await Promise.all(crew.map((h) => h.call("release", { style: "mix" })));
    if (!await g.settledAll(all, "the stream", all)) return;
    // The last done() calls are in tasks behind their results.
    await g.until(async () => (await Promise.all(crew.map((h) => h.call("state")))).every((s) => s.left === 0));
    await g.judge(() => 1, 0);
  }),

  // Every step is a round trip, so what each drain() returns is exact. On "transfer" the first one only asks: its message is here
  // before its answer, and the jobs are there before the next call.
  queues("an end driven by drain()", { capacity: 16 }, async (t, g) => {
    const h = t.worker(jobEnd), drain = () => h.call("drain");
    await g.open(h, { style: "hold", wake: "manual", pull: false });
    const said = await h.call("watch");
    if (!g.check(said === false, "wake \"manual\", and watch() returned " + said)) return;
    g.put(16);
    const got = [await drain(), await drain(), await drain()], want = g.shared ? "2,0,0" : "0,2,0";
    if (!g.check(got.join() === want, "16 jobs, 2 places, none finishes: drain() returned " + got + ", not " + want)) return;
    await h.call("release", { n: 1 });
    const next = await drain();
    if (!g.check(next === 1, "one job finished, the next drain() returned " + next + ", not 1")) return;
    await h.call("release", { style: "finish" });
    for (let idle = 0, at = 0; g.done < 100 && g.bad === "" && idle < 100; idle++) {
      g.put(100 - g.tickets.length); await drain();
      if (g.done !== at) { at = g.done; idle = 0; }
    }
    if (!g.check(g.done === 100 && g.bad === "", "by hand: " + (g.bad || "stopped at " + g.done + " of 100 jobs settled"))) return;
    const peak = (await h.call("state")).peak;
    g.check(peak === 2, "inflight 2, at most " + peak + " jobs were started and not finished");
    await g.judge(() => 1, 0);
    if (t.problems.length) return;

    // Beside a watching worker, on a queue of its own. The end asks once and calls no more. On "transfer" main gives it `inflight` jobs, as
    // the 16 of the first put() are shared out before any message can come; they are stuck until unwatch() sends them back.
    const b = queue(t, { capacity: 16 }, g.mode), hand = t.worker(jobEnd), other = t.worker(jobEnd), kept = b.shared ? 0 : 2, all = 100;
    const mine = await b.open(hand, { style: "finish", wake: "manual", pull: false });
    await b.open(other, { style: "finish", pull: true });
    const first = await hand.call("drain");
    if (!b.check(first === 0, "drain() on an empty queue returned " + first)) return;
    if (!await b.settledAll(all - kept, "beside a watching worker", all)) return;
    await b.sync(50);
    const has = b.q.pending, did = b.started(mine).length;
    if (!b.check(has === kept && did === 0, "an end that asked and stopped: it keeps " + has + " jobs and ran " + did + ", not " + kept + " and 0")) return;
    await hand.call("unwatch");
    if (!await b.settledAll(all, "after its unwatch()")) return;
    b.check(b.started(mine).length === 0, "the end that stopped ran " + b.started(mine).length + " jobs");
    await b.judge(() => 1, 0);
    b.q.dispose();
  }),

  // Three rounds, on one handle. Two workers with 2 places each have 2 jobs that do not finish, 4 more wait. Then one is terminated.
  // reissued is exact in both modes: a worker with full places can have claimed no other job (shared), or been sent none (transfer:
  // main counts the places), and what still waits is not issued again. In the next round the new worker must fill its places too.
  queues("terminate() and spawn()", { capacity: 16 }, async (t, g) => {
    const stays = t.worker(jobEnd), dies = t.worker(jobEnd), twice = new Set(), o = { style: "hold", pull: true };
    const a = await g.open(stays, o);
    let b = await g.open(dies, o);
    for (let round = 1; round <= 4; round++) {
      const at = "round " + round + ": ", from = g.tickets.length, mine = (w) => g.started(w).filter((x) => g.tickets.indexOf(x) >= from);
      if (!g.check(g.q.workers === 2, at + "two workers attached, workers is " + g.q.workers)) return;
      if (!g.check(g.put(8) === 8, at + "8 jobs, push() returned " + g.code)) return;
      const filled = await g.until(() => mine(a).length + mine(b).length >= 4);
      await g.sync(4);
      const has = mine(b), both = mine(a).length + " and " + has.length;
      if (!g.check(filled && both === "2 and 2", at + (g.bad || "two workers with inflight 2 have " + both + " unfinished jobs"))) return;
      if (round === 4) break;
      const before = g.q.reissued;
      g.lost(dies); dies.terminate();
      const again = g.q.reissued - before, workers = g.q.workers;
      g.check(workers === 1, at + "after terminate() workers is " + workers + ", not 1");
      g.check(again === 2, at + "the dead worker had 2 jobs, reissued went up by " + again);
      if (t.problems.length) return;
      for (const x of has) twice.add(x);
      await stays.call("release", { style: "finish" });
      if (!await g.settledAll(8 * round, at + "after terminate()")) return;
      await stays.call("release", { style: "hold" });
      dies.spawn();
      await dies.call("sync");
      if (!g.check(g.q.workers === 1, at + "a new worker that has not joined, workers is " + g.q.workers)) return;
      b = await g.open(dies, o);
    }
    for (const h of [stays, dies]) await h.call("release", { style: "finish" });
    if (await g.settledAll(32, "the end")) await g.judge((x) => twice.has(x) ? 2 : 1, 6);
  }),

  // The worker drains in one endless task, so it never hears that it is over, and a browser may let it run on for a while after
  // terminate() returned (Chromium does; Firefox mostly not). It must not get a job that was pushed after that. It counts its turns
  // in memory of the test: a count that grew by two after the last push() means one whole drain() with all 500 jobs in the queue.
  // Odd rounds: nobody else is there until that was seen, a new worker comes then. Even rounds: another worker takes the jobs meanwhile.
  {
    name: "mpmc: a dead worker's late writes", on: "isolated",
    async run(t) {
      const late = [], rounds = 4;
      for (let round = 1; round <= rounds; round++) {
        const g = queue(t, { capacity: 1024 }, "auto"), at = "round " + round + ": ", h = t.worker(jobEnd), beat = new Int32Array(new SharedArrayBuffer(4));
        const survivor = round % 2 === 0 ? t.worker(jobEnd) : null, o = { style: "finish", pull: true };
        if (t.problems.length) return;
        const dead = await g.open(h, { style: "silent", pull: false });
        g.lost(h);                          // it answers no more
        h.post("spin", beat);
        g.put(8);
        const eight = g.tickets.slice(0, 8), up = await t.waitFor(() => g.started(dead).length === 8);
        if (!g.check(up, at + "setup: the worker in its endless task ran " + g.started(dead).length + " of 8 jobs")) return;
        if (survivor) await g.open(survivor, o);
        h.terminate();
        const seen = Atomics.load(beat, 0), n = g.put(500), pushed = Atomics.load(beat, 0), mine = g.tickets.slice(8);
        if (!g.check(n === 500, at + "500 jobs after terminate(), push() returned " + g.code + " at " + n)) return;
        if (!g.check(g.q.reissued === 8, at + "the dead worker had 8 jobs that were not settled, reissued is " + g.q.reissued)) return;
        const end = performance.now() + (t.browser === "chromium" ? STALL_MS : 100);
        while (Atomics.load(beat, 0) - pushed < 2 && performance.now() < end) await sleep(1);
        const turns = Atomics.load(beat, 0) - pushed;
        late.push((turns >= 2 ? "yes" : "no") + " (" + (pushed - seen) + " turns during the 500 pushes)");
        if (t.browser === "chromium" && !g.check(turns >= 2, at + "setup: the dead worker did not run after terminate(), so the row proves nothing")) return;
        const ran = () => mine.filter((x) => g.ran(dead, x) > 0).length;
        if (!g.check(ran() === 0, at + ran() + " of 500 jobs pushed after terminate() ran on the dead worker")) return;
        if (!survivor) { h.spawn(); await g.open(h, o); }
        if (!await g.settledAll(508, at + "after terminate()")) return;
        g.check(ran() === 0, at + ran() + " of 500 jobs pushed after terminate() ran on the dead worker");
        await g.judge((x) => eight.includes(x) ? 2 : 1, 8);
        if (t.problems.length) return;
        g.q.dispose(); h.destroy(); if (survivor) survivor.destroy();
      }
      t.notes.push("the dead worker ran on after terminate(): " + late.join(", "));
    }
  },

  // A ticket is slot + 65,536 * (uses of the slot % 16,384), below 2^30. 65,535 jobs are held, so every other push() uses the one slot left.
  // A worker runs them all: a job that comes with a value seen before must run, and be settled once, like any other.
  {
    name: "mpmc: a ticket value comes back", on: "both",
    async run(t) {
      const CAP = 65536, USES = 16384, MORE = 64, layout = { capacity: CAP, words: 1 }, q = t.lw.mpmc(layout), src = new Int32Array(1);
      const h = t.worker((ctx) => {
        let kept = 0, timer = 0;
        ctx.on("open", (layout) => {
          const end = ctx.mpmc(layout, { inflight: layout.capacity, onJob(view, off, len, ticket) {
            if (view[off] < 0) { kept++; return true; }
            ctx.post("res", [ticket, view[off]]);
          } });
          if (!end.watch()) { const tick = () => { timer = setTimeout(tick, 0); end.drain(); }; tick(); }
          return 1;
        });
        ctx.on("kept", () => kept);
      });
      let res = null, came = null, wrong = "", u = 0, over = false;
      h.on("res", (r) => { const f = came; came = null; if (f) { res = r; f(); } else wrong = "a result nobody waits for: ticket " + r[0]; });
      const push = (v, due, what) => {
        src[0] = v;
        const code = q.push(src, 0), x = q.ticket;
        if (code === 0 && x !== due) wrong = what + ": the ticket is " + x + ", not " + due + (x < 2 ** 30 ? "" : ", and not below 2^30");
        return code;
      };
      await h.call("open", layout); q.join(h);
      for (let s = 0; s < CAP - 1 && wrong === ""; s++) if (push(-1, s, "job " + s) !== 0) wrong = "push() refused job " + s;
      if (!t.check(wrong === "", wrong)) return;
      let kept = 0;
      const took = await t.until(async () => { kept = await h.call("kept"); return { done: kept === CAP - 1, at: kept }; }, JOBS.stall, JOBS.looks);
      if (!t.check(took, "the worker took " + kept + " of " + (CAP - 1) + " jobs")) return;
      const stalled = t.until(async () => { await h.call("kept"); return { done: over, at: u }; }, JOBS.stall, JOBS.looks).catch(() => false);   // false: one use took that long
      for (; u < USES + MORE && wrong === ""; u++) {
        const due = CAP - 1 + CAP * (u % USES), what = "use " + u + " of the last slot", here = new Promise((r) => { came = r; });
        // On shared memory the slot is free after the worker's mark, a moment behind the result.
        let code = push(u, due, what);
        for (let i = 0; code === 1 && i < 2000; i++) { await h.call("kept"); code = push(u, due, what); }
        if (code !== 0) wrong = what + ": push() returned " + code;
        if (wrong) break;
        if (await Promise.race([here, stalled]) === false) wrong = what + ": its job did not run";
        else if (res[0] !== due || res[1] !== u) wrong = what + ": the worker ran ticket " + res[0] + " with word " + res[1];
        else {
          // First the ticket of the use before, late: its slot has another job by now.
          const old = u > 0 && q.settle(CAP - 1 + CAP * ((u - 1) % USES)), one = q.settle(due), two = q.settle(due), dupes = q.dupes, count = 2 * u + 1;
          if (old) wrong = what + ": settle() took the ticket of use " + (u - 1);
          else if (!one || two || dupes !== count) wrong = what + ": settle() twice returned " + one + ", " + two + ", and dupes is " + dupes + ", not " + count;
        }
      }
      over = true;
      if (!t.check(wrong === "", wrong)) return;
      t.notes.push(q.mode + ": " + (USES + MORE) + " uses of one slot, " + (CAP - 1) + " other jobs held");
      // The jobs held all the while are still settled once each.
      let one = 0, two = 0;
      for (let s = 0; s < CAP - 1; s++) { if (q.settle(s)) one++; if (q.settle(s)) two++; }
      t.check(one === CAP - 1 && two === 0, "the held jobs: settle() said true " + one + " times, a second one " + two + " times");
      t.check(q.pending === 0, "all settled, pending is " + q.pending);
      t.check(q.dupes === 2 * (USES + MORE) - 1 + CAP - 1, "dupes is " + q.dupes);
      q.dispose();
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
export async function runRow(name, engine, browser) {
  const isolated = self.crossOriginIsolated, row = rows.find((r) => r.name === name);
  const t = bench(await import(engine), isolated, browser);
  try { await row.run(t); } catch (e) { t.problems.push("the row threw: " + (e && e.message || e)); }
  t.end();
  return { name: row.name, isolated, checks: t.checks, problems: t.problems, notes: t.notes };
}
