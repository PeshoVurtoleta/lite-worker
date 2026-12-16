// One side of one run, the same body for every arm. Platform-neutral: no node: import; everything that
// differs between Node and a browser comes in through `env`:
//
//   env.lite        object with mailbox(layout, options)          ("lite" arms)
//   env.port        { post(msg, transfer), onmessage(fn(data)) }  ("raw" arms)
//   env.libs        null, or { [arm.lib]: the module of the package that the arm needs }; see loadArm()
//   env.ctl         Int32Array of CTL_WORDS over shared memory, zeroed, one per run, given to both sides
//   env.now()       this thread's clock, ms; env.shift() = what to add to it to get the clock both sides share
//   env.turn(fn)    one turn of the event loop
//   env.frame(fn)   the consumer's own loop in FR (setTimeout(fn, 4), or requestAnimationFrame)
//   env.meter       { start(), async stop() -> object }: what this platform can measure, from go to finish
//   env.ms          how long the producer sends; env.stallMs = no progress for this long is a timeout
//   env.slow        what the slow control burns per record, on both threads: from the host's table in cells.mjs
//   env.burn        null, or a number instead of the cell's own burn (checks only)
//
// Nothing here allocates per record: counters live in an Int32Array (a closure counter past 2^30 is boxed on
// a pointer-compressed engine), stamps in a Float64Array. The hot path never reads ctl; it writes SEEN once per
// stamp, in every arm: a long backlog can keep the consumer's thread in one turn for half a minute, timers included.
import {
  BURST, BYTE_CAP, KEPT_MS, PACE_MS, PACE_RECORDS, SETTLE_MS, STUCK_MS, STUCK_SHARE, T_MS, WARMUP, recordBytes
} from "./cells.mjs";

export const CTL_WORDS = 8;
export const SEEN = 4;                    // records delivered so far, for the timeouts
const P_READY = 0, C_READY = 1, C_ON = 2, SENT = 3, FIN = 5;   // SENT holds sent + 1, 0 = still sending
const POLL_MS = 5;
const STAMPS = 1048576;                   // per 300 ms of sending; a full array makes the run invalid
const NEXT = 0, COUNT = 1, SUM = 2, WASTE = 3;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Where the arms of a run come from. cfg.registry: the address of a module with the same two exports as arms/index.mjs, ARMS and
// loadArm(name); without it, that one.
export function registryOf(cfg) { return cfg.registry ? import(cfg.registry) : import("./arms/index.mjs"); }
// -> { arm, libs, libSha }. An arm that names a package (arm.lib) gets its module as env.libs[arm.lib]. cfg.libs: { module, dir }; module is
// the address of a file with LIBS and loadLib(dir, name), which refuses a file whose sha256 is not in its table. libSha: the sha256 of the
// package's file, for the log; null without a package. cfg.libSha: the one this run must load.
export async function loadArm(name, cfg) {
  const arm = await (await registryOf(cfg)).loadArm(name);
  if (!arm.lib) return { arm, libs: null, libSha: null };
  if (!cfg.libs) throw new Error("arm " + name + " needs the package " + arm.lib + ", and no libs were given");
  const { LIBS, loadLib } = await import(cfg.libs.module), libs = { [arm.lib]: await loadLib(cfg.libs.dir, arm.lib) };
  const libSha = LIBS[arm.lib].files[LIBS[arm.lib].entry];
  if (cfg.libSha && cfg.libSha !== libSha) throw new Error("another " + arm.lib + " was loaded: " + libSha.slice(0, 8) + ", expected " + String(cfg.libSha).slice(0, 8));
  return { arm, libs, libSha };
}

// Wait for cond(). alive() returns a number that changes while there is progress.
async function until(env, cond, ms, what, alive) {
  let t = env.now(), seen = alive ? alive() : 0;
  while (!cond()) {
    if (alive && alive() !== seen) { seen = alive(); t = env.now(); }
    if (env.now() - t > ms) throw new Error("no progress for " + ms + " ms: " + what);
    await sleep(1);
  }
}

function stampArray(env) {
  return new Float64Array(STAMPS * Math.max(1, Math.ceil(env.ms / T_MS))).fill(-1);   // touched before go
}
function common(env, stamps, n) {
  const out = stamps.slice(0, n), d = env.shift();
  for (let i = 0; i < n; i++) out[i] += d;
  return out;
}
function slowBurn(env, arm) {
  if (!Number.isInteger(env.slow) || env.slow < 0) throw new Error("env.slow is not a number of iterations: " + env.slow);
  return arm.slow ? env.slow : 0;
}

// ---------------------------------------------------------------------------------------------------------
export async function runProducer(env, cell, arm) {
  const ctl = env.ctl, now = env.now, turn = env.turn, T = env.ms;
  const end = arm.producer(env, cell);
  const n = cell.n, mask = cell.grain - 1, extra = slowBurn(env, arm), idle = arm.idle === true;
  const most = Math.floor(BYTE_CAP / recordBytes(cell)), byRecords = cell.recordCap !== 0 && cell.recordCap < most;
  const cap = idle ? 0 : arm.bounded ? 0x7fffffff : byRecords ? cell.recordCap : most;
  const stamps = stampArray(env), room = stamps.length;
  const paced = cell.load === "paced";
  const hasFlush = typeof end.flush === "function";
  const W = new Int32Array(1);            // the sink of the burn
  let sent = 0, refused = 0, turns = 0, ns = 0, full = false, held = false, due = 0, why = "time", t0 = 0;

  await until(env, () => end.ready(), env.stallMs, "the producer end never got ready");
  Atomics.store(ctl, P_READY, 1);
  await until(env, () => Atomics.load(ctl, C_ON) === 1, env.stallMs, "the consumer side never started");

  // Send `left` records, or until one is refused. The arm says where the next record goes (buf, off), so an
  // arm that posts fresh memory fills it in place and nobody pays for a copy its user would not write.
  // Every word of a record is written (PREREG C9), once: a refused one stays where it is until it is taken, or an
  // arm that can refuse would pay for 16 KiB per refusal. The burn's loop stands there for every arm, with 0 turns.
  function write(view, off, id) {
    if (n <= 64) for (let i = 0; i < n; i++) view[off + i] = id;
    else view.fill(id, off, off + n);
  }
  function send(left) {
    let id = sent, x = W[0];
    turns++;
    if (left > 0 && !held) write(end.buf, end.off, id);
    held = false;
    while (left > 0) {
      if (!end.push(n)) { refused++; held = true; break; }
      id++;
      if ((id & mask) === 0) { if (ns < room) stamps[ns++] = now(); else full = true; }
      for (let i = extra; i > 0; i--) x = (Math.imul(x ^ i, 1540483477) + 1) | 0;
      if (--left > 0) write(end.buf, end.off, id);
    }
    W[0] = x;
    sent = id;
    if (hasFlush) end.flush();
  }
  // The same for an end whose push() or flush() may return a promise (end.awaited: sabcom on the main thread). Only a promise is awaited:
  // one more turn of the microtask queue per record is a cost its user does not have. It settles when the record is taken; only false is a refusal.
  async function sendAwaited(left) {
    let id = sent, x = W[0];
    turns++;
    if (left > 0 && !held) write(end.buf, end.off, id);
    held = false;
    while (left > 0) {
      let got = end.push(n);
      if (typeof got === "object") got = await got;
      if (got === false) { refused++; held = true; break; }
      id++;
      if ((id & mask) === 0) { if (ns < room) stamps[ns++] = now(); else full = true; }
      for (let i = extra; i > 0; i--) x = (Math.imul(x ^ i, 1540483477) + 1) | 0;
      if (--left > 0) write(end.buf, end.off, id);
    }
    W[0] = x;
    sent = id;
    if (hasFlush) { const out = end.flush(); if (typeof out === "object") await out; }
  }

  await new Promise((resolve, reject) => {
    function flat() {
      try {
        send(cap - sent < BURST ? cap - sent : BURST);
        if (sent >= cap) { why = byRecords ? "records" : "bytes"; resolve(); return; }
        if (now() - t0 >= T) { resolve(); return; }
        turn(flat);
      } catch (e) { reject(e); }
    }
    function pacedStep() {
      try {
        const t = now() - t0;
        due = Math.floor((t < T ? t : T) / PACE_MS) * PACE_RECORDS;
        send(due - sent < cap - sent ? due - sent : cap - sent);
        if (t >= T) { resolve(); return; }
        setTimeout(pacedStep, PACE_MS);
      } catch (e) { reject(e); }
    }
    async function flatAwaited() {
      try {
        await sendAwaited(cap - sent < BURST ? cap - sent : BURST);
        if (sent >= cap) { why = byRecords ? "records" : "bytes"; resolve(); return; }
        if (now() - t0 >= T) { resolve(); return; }
        turn(flatAwaited);
      } catch (e) { reject(e); }
    }
    async function pacedAwaited() {
      try {
        const t = now() - t0;
        due = Math.floor((t < T ? t : T) / PACE_MS) * PACE_RECORDS;
        await sendAwaited(due - sent < cap - sent ? due - sent : cap - sent);
        if (t >= T) { resolve(); return; }
        setTimeout(pacedAwaited, PACE_MS);
      } catch (e) { reject(e); }
    }
    const first = end.awaited === true ? (paced ? pacedAwaited : flatAwaited) : paced ? pacedStep : flat;
    env.meter.start();
    t0 = now();
    first();
  });
  if (typeof end.finish === "function") await end.finish();   // records that push() took and the arm still holds
  const sendMs = now() - t0;
  Atomics.store(ctl, SENT, sent + 1);
  await until(env, () => Atomics.load(ctl, FIN) === 1, env.stallMs + 5000, "the consumer side never finished",
    () => Atomics.load(ctl, SEEN));
  const meter = await env.meter.stop();
  end.dispose();
  return {
    sent, idle, bounded: arm.bounded, go: t0 + env.shift(), ms: T, due: paced ? due : null, refused, turns, stop: why, sendMs, waste: W[0],
    stampsFull: full, stamps: common(env, stamps, ns), meter
  };
}

// ---------------------------------------------------------------------------------------------------------
export async function runConsumer(env, cell, arm) {
  const ctl = env.ctl, now = env.now;
  const n = cell.n, last = n - 1, mask = cell.grain - 1, step = cell.step;
  const burn = (env.burn === null ? cell.burn : env.burn) + slowBurn(env, arm);
  const stamps = stampArray(env), room = stamps.length;
  const S = new Int32Array(8);
  let ns = 0, full = false;

  // Cold: what is wrong with a record that is not the next one. A gap is "lost" until its ids turn up.
  const bad = { damaged: 0, repeated: 0, reordered: 0, lost: 0 };
  const gap = new Set();
  function wrong(first, lastWord, len) {
    const id = S[NEXT];
    if (first !== lastWord || (first | 0) !== first || (len !== undefined && len !== n)) {
      bad.damaged++;
      S[NEXT] = id + 1;                   // it stands for the record that was due
    } else if (first > id) {
      bad.lost += first - id;
      for (let k = id; k < first && gap.size < 100000; k++) gap.add(k);
      S[NEXT] = first + 1;
    } else if (gap.delete(first)) { bad.lost--; bad.reordered++; } else bad.repeated++;
  }

  // THE check and sum of one record, called straight by the arm. len: elements of a slab or message record;
  // a fixed mailbox lane does not give one.
  function onRecord(view, off, len) {
    const id = S[NEXT];
    if (view[off] !== id || view[off + last] !== id || (len !== undefined && len !== n)) wrong(view[off], view[off + last], len);
    else S[NEXT] = id + 1;
    let s = S[SUM];
    for (let i = 0; i < n; i += step) s = (s + view[off + i]) | 0;
    S[SUM] = s;
    if (burn !== 0) {
      let x = S[WASTE];
      for (let i = burn; i > 0; i--) x = (Math.imul(x ^ i, 1540483477) + 1) | 0;
      S[WASTE] = x;
    }
    const count = S[COUNT] + 1;
    S[COUNT] = count;
    if ((count & mask) === 0) {
      if (ns < room) stamps[ns++] = now(); else full = true;
      Atomics.store(ctl, SEEN, count);
    }
  }

  const end = arm.consumer(env, cell, onRecord);
  await until(env, () => end.ready(), env.stallMs, "the consumer end never got ready");
  Atomics.store(ctl, C_READY, 1);
  await until(env, () => Atomics.load(ctl, P_READY) === 1, env.stallMs, "the producer side never got ready");
  env.meter.start();
  let looping = cell.load === "paced";
  if (looping) {                          // the application's own loop: every arm has it, only some use it
    const tick = typeof end.tick === "function" ? end.tick : null;
    const loop = () => { if (!looping) return; if (tick !== null) tick(); env.frame(loop); };
    env.frame(loop);
  }
  Atomics.store(ctl, C_ON, 1);

  let total = -1, late = 0, stalled = false;
  await new Promise((resolve) => {
    let seen = 0, t = now();
    function poll() {
      const count = S[COUNT];
      if (count !== seen) { seen = count; t = now(); Atomics.store(ctl, SEEN, count); }
      total = Atomics.load(ctl, SENT) - 1;
      // By id, not by count: a lost record must not cost 30 s to report.
      if (total >= 0 && S[NEXT] >= total) {
        setTimeout(() => { late = S[COUNT] - count; resolve(); }, SETTLE_MS);
        return;
      }
      if (now() - t > env.stallMs) { stalled = true; resolve(); return; }
      setTimeout(poll, POLL_MS);
    }
    poll();
  });
  looping = false;
  Atomics.store(ctl, FIN, 1);
  const meter = await env.meter.stop();
  await sleep(POLL_MS * 2);               // the other side reads its meter before the work below
  end.dispose();

  const delivered = S[COUNT], reasons = [];
  for (const kind of ["lost", "repeated", "reordered", "damaged"]) {
    if (bad[kind] !== 0) reasons.push({ kind, text: kind + " " + bad[kind] });
  }
  if (stalled) reasons.push({ kind: "timeout", text: "no progress for " + env.stallMs + " ms, delivered " + delivered + " of " + total });
  if (late !== 0) reasons.push({ kind: "late", text: late + " records after the end" });
  if (full) reasons.push({ kind: "stamps", text: "the stamp array is full" });
  if (reasons.length === 0) {
    if (delivered !== total) reasons.push({ kind: "count", text: "delivered " + delivered + " of " + total });
    const want = sumOf(cell, total);
    if (S[SUM] !== want) reasons.push({ kind: "total", text: "wrong total: " + S[SUM] + ", expected " + want });
  }
  return { delivered, reasons, sum: S[SUM], waste: S[WASTE], stamps: common(env, stamps, ns), meter };
}

// What the consumer must have added up after `total` records: every word of a record is its id, every step-th is read.
export function sumOf(cell, total) {
  const ids = BigInt(total) * BigInt(total - 1) / 2n;
  return Number(BigInt.asIntN(32, ids * BigInt(cell.n / cell.step)));
}

// ---------------------------------------------------------------------------------------------------------
// After the run, from both results: the rate, the largest backlog, the verdict. Cold.
export function summarize(cell, p, c) {
  const reasons = c.reasons.slice();
  if (p.stampsFull) reasons.push({ kind: "stamps", text: "the producer's stamp array is full" });
  if (p.idle ? p.sent !== 0 : p.sent === 0) reasons.push({ kind: "empty", text: p.idle ? "the idle arm sent records" : "nothing was sent" });
  const grain = cell.grain, cs = c.stamps, ps = p.stamps;
  // C19: the rate ends at the last stamp, so a lane that stopped taking records early would still show a high one.
  // From the producer's last stamp (go, if it has none) to go + T; null = not known. An unbounded arm stops by its cap.
  const tailMs = p.stampsFull ? null : ps.length === 0 ? p.ms : p.go + p.ms - ps[ps.length - 1];
  const tailMost = Math.min(STUCK_MS, p.ms * STUCK_SHARE);
  if (cell.load === "flat" && p.bounded && !p.idle && tailMs !== null && !(tailMs <= tailMost)) {
    reasons.push({ kind: "stuck", text: "stuck: under " + grain + " records taken in the last " + tailMs.toFixed(1) + " ms of " + p.ms + " (limit " + tailMost + " ms)" });
  }
  // C21: the longest time between go and go + T without a stamp of the producer: shown, never judged. null in FR and when the
  // array was full. Math.max keeps a NaN.
  let pauseMs = null;
  if (cell.load === "flat" && !p.stampsFull) {
    const over = p.go + p.ms;
    let at = p.go;
    pauseMs = 0;
    for (let i = 0; i < ps.length; i++) { const t = Math.min(ps[i], over); pauseMs = Math.max(pauseMs, t - at); at = t; }
    pauseMs = Math.max(pauseMs, over - at);
  }
  // Stamp i was taken at record (i + 1) * grain.
  const from = Math.max(0, Math.ceil(c.delivered * WARMUP / grain) - 1), to = cs.length - 1;
  let rate = null;
  if (to > from && cs[to] > cs[from]) rate = (to - from) * grain / (cs[to] - cs[from]) * 1000;
  else if (reasons.length === 0 && !p.idle) reasons.push({ kind: "short", text: "too few stamps for a rate (" + cs.length + ")" });
  let backlog = 0;                        // too high by less than one grain
  for (let i = 0, j = 0; i < ps.length; i++) {
    while (j < cs.length && cs[j] <= ps[i]) j++;
    if ((i + 1 - j) * grain > backlog) backlog = (i + 1 - j) * grain;
  }
  // FR, rule 5 (C10): how many records were there by go + T + KEPT_MS. The stamps know it to less than one grain, so this
  // is [at least, at most], and report.mjs calls a share "kept up" or not only if both ends agree.
  let onTime = null;
  if (p.due !== null && !p.idle) {
    const by = p.go + p.ms + KEPT_MS;
    let k = 0;
    while (k < cs.length && cs[k] <= by) k++;
    onTime = [k * grain, Math.min(c.delivered, k * grain + grain - 1)];
  }
  return {
    valid: reasons.length === 0, reasons,
    sent: p.sent, due: p.due, delivered: c.delivered, refused: p.refused, turns: p.turns, stop: p.stop, sendMs: p.sendMs,
    tailMs, pauseMs, rate, rateRecords: to > from ? (to - from) * grain : 0, backlog, onTime, sum: c.sum,
    waste: c.waste, producerWaste: p.waste
  };
}
