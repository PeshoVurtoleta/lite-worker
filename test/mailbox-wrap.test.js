// test/mailbox-wrap.test.js -- where the positions of a mailbox() lane wrap, and how its two ends agree on it.
//
// HEAD, TAIL and HEADC wrap at 2^30 (2^30 - 1 is followed by 0) when both ends can. An end up to 1.7.0 knows only Int32 positions
// (2^31 - 1 is followed by -2^31), so beside one of those a newer end uses them too. Word 71 settles it once per SAB: the producer
// stores 1 at construction, a consumer that can wrap at 2^30 makes it 3 before its ack, and the producer reads it when it attaches.
//
// A CELL is one run on lanes with a fixed seed. It takes the build under test and returns its verdict: the names of the checks that
// failed, sorted, "" when all hold. The same cells run on the build of this repo (all ""), on makeMailbox of 1.7.0 and on the mutants
// at the end of this file, where each mutant names the cells it breaks, with their exact verdict, and cells it must leave alone.
//
// Everything runs in one thread on a transport that delivers inside post(), so the order of events is fixed. Nothing here is timed. A
// drain() that would never end is stopped by its onRecord(), and that is a failed check.

import { test } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { load, turn } from "./tools/slab-peer.mjs";
import { ARMED, HEAD, HEADC, POS_BITS, STATE, TAIL, dist, hdr, newRange, oldRange, step } from "./torture/mb-layout.mjs";

const T = { timeout: 60000 };
const CAP = 16, WORDS = 2, SLOT = 4, N = 400, P30 = 2 ** 30, P31 = 2 ** 31;
const LAYOUT = { fixed: { capacity: CAP, words: WORDS }, slab: { capacity: CAP, words: WORDS, slotWords: SLOT } };
const KINDS = ["fixed", "slab"], DRIVES = ["step", "burst", "watch"];
const SAB = "lw:mb:sab", ACK = "lw:mb:ack", HELLO = "lw:mb:hello", REC = "lw:mb:rec";

// ---- the builds ----
const TEXT = readFileSync(new URL("../Worker.js", import.meta.url), "utf8");
const FROZEN = readFileSync(new URL("./torture/frozen/mailbox-1.7.0.txt", import.meta.url), "utf8");
const FROZEN_SHA = "a7e1afa01ecc5fa8e4caa7c00b4d34b5cefb304d4f51e90691dd9f1815d936d4", FROZEN_BYTES = 49005;
/** Worker.js with the text of makeMailbox replaced. */
function withMailbox(text) {
  const parts = TEXT.split("\nfunction makeMailbox(");
  assert.equal(parts.length, 2, "one makeMailbox in Worker.js");
  const end = parts[1].indexOf("\n}\n");
  assert.ok(end > 0, "the end of makeMailbox");
  return parts[0] + "\n" + text + parts[1].slice(end + 2);
}
const NEW = (await import("../Worker.js")).mailbox;
const OLD = (await load(withMailbox(FROZEN))).mailbox;

// ---- the transport ----
// One end. post() reaches the listeners of `to` before it returns; with `to` null nobody is there. `tap` sees each message of this end
// first and keeps it back by returning false. `sab` is the last SAB offered.
function end() {
  const types = new Map();
  const e = {
    to: null, tap: null, sab: null,
    on(t, f) {
      let s = types.get(t);
      if (s === undefined) types.set(t, s = new Set());
      s.add(f);
      return () => s.delete(f);
    },
    emit(t, d) { for (const f of [...(types.get(t) ?? [])]) f(d); },
    post(t, d) {
      if (d.sab) e.sab = d.sab;
      if (e.tap !== null && e.tap(t, d) === false) return;
      if (e.to !== null) e.to.emit(t, d);
    },
  };
  return e;
}

// ---- records ----
// Record x (1, 2, 3, ...) carries x and ~x in its fixed words; on a slab lane also x % 5 elements x * 8 + j.
// A log: what push() accepted and what onRecord() got, in order. `bad` counts records with a wrong content.
const newLog = (kind) => ({ kind, acc: [], got: [], bad: 0, code: 0, hook: null });
const RUNAWAY = "runaway", LIMIT = 4 * N;
const consumer = (M, t, log, wake) => M(t, LAYOUT[log.kind], {
  role: "consumer", mode: "shared", wake,
  onRecord(v, o, len, fixed, fo) {
    if (log.got.length >= LIMIT) throw new Error(RUNAWAY);
    const slab = log.kind === "slab", f = slab ? fixed : v, i = slab ? fo : o, x = f[i];
    let ok = f[i + 1] === ~x && (!slab || len === x % (SLOT + 1));
    if (slab) for (let j = 0; j < len; j++) if (v[o + j] !== x * 8 + j) ok = false;
    if (!ok) log.bad++;
    log.got.push(x);
    if (log.hook !== null) log.hook(x);
  },
});
const producer = (M, t, log) => M(t, LAYOUT[log.kind], { role: "producer", mode: "shared" });
const src = new Int32Array(SLOT), words = new Int32Array(WORDS);
/** Push the next record: x is one more than the number accepted so far. Returns the code. */
function send(p, log) {
  const x = log.acc.length + 1, len = x % (SLOT + 1);
  words[0] = x; words[1] = ~x;
  for (let j = 0; j < len; j++) src[j] = x * 8 + j;
  log.code = log.kind === "slab" ? p.pushSlab(src, 0, len, words, 0) : p.push(words, 0);
  if (log.code === 0) log.acc.push(x);
  return log.code;
}
/** What drain() returns, or -1 when it ran into the limit. Any other throw goes on and fails the test. */
function drained(c, red) {
  try { return c.drain(); } catch (e) {
    if (e.message !== RUNAWAY) throw e;
    red.add(RUNAWAY);
    return -1;
  }
}
/** What was delivered against what was accepted. */
function tally(log, red) {
  if (log.bad !== 0) red.add("content");
  if (log.got.some((x, i) => x !== log.acc[i])) red.add("order");
  if (log.got.length < log.acc.length) red.add("lost");
}
const verdict = (red) => [...red].sort().join(", ");
/** Put an idle lane at a position. */
const seat = (h, at) => { h[HEAD] = at; h[TAIL] = at; h[HEADC] = at; };

/** A producer and a consumer that are attached, idle, at position 0. bits32: Int32 positions although both ends are new. */
function lane(P, C, kind, wake = "manual", tap = null, bits32 = false) {
  const a = end(), b = end(), log = newLog(kind);
  a.to = b; b.to = a;
  if (bits32) oldRange(a);
  if (tap !== null) b.tap = (t, d) => tap(t, d, a);
  const c = consumer(C, b, log, wake), p = producer(P, a, log);
  assert.ok(p.attached && c.attached, "setup: both ends are attached");
  return { p, c, h: hdr(a.sab), log };
}

// ---- the drive: N records across the wrap ----
/**
 * Seat an idle lane at `at` and send N records. step: push, drain. burst: push until FULL, drain. watch: 1 to CAP pushes, then turns of
 * the event loop until the watched consumer has them all and sleeps again. word71 is what the two ends must have agreed on; 3 is a wrap
 * at 2^30. After every push and drain: both `pending`, the exact HEAD and TAIL, the distance of HEADC, the range of all three.
 */
async function drive(r, how, at, word71) {
  const { p, c, h, log } = r, red = new Set(), old = word71 !== 3;
  if (h[POS_BITS] !== word71 || newRange(h) === old) red.add("word 71");
  seat(h, at);
  if (p.pending !== 0 || c.pending !== 0) red.add("pending of the idle lane");
  const live = () => {
    if (!p.attached) red.add("producer ended");
    if (!c.attached) red.add("consumer ended");
    return p.attached && c.attached;
  };
  const look = () => {
    if (!live()) return;
    const left = log.acc.length - log.got.length;
    if (p.pending !== left) red.add("producer's pending");
    if (c.pending !== left) red.add("consumer's pending");
    if (left > CAP) red.add("FULL");
    if (h[TAIL] !== step(at, log.acc.length, old)) red.add("TAIL");
    if (h[HEAD] !== step(at, log.got.length, old)) red.add("HEAD");
    const d = dist(h[TAIL], h[HEADC], old);
    if (d < 0 || d > CAP) red.add("HEADC");
    if (!old) for (const w of [HEAD, TAIL, HEADC]) if (h[w] < 0 || h[w] >= P30) red.add("range");
  };
  const batch = (k) => {
    for (let i = 0; i < k && log.acc.length < N; i++) {
      const code = send(p, log);
      look();
      if (code === 1 && log.acc.length - log.got.length !== CAP) red.add("FULL");
      if (code !== 0) return;
    }
  };
  // At rest: everything is delivered and ARMED is 1, and both still hold a few turns later. The wake of a sleeping consumer is a task of
  // this same thread, so it comes within a turn or two; the limit is far above that and reaching it fails the cell.
  const rests = async () => {
    const idle = () => log.got.length === log.acc.length && h[ARMED] === 1;
    for (let i = 0; i < 2000 && c.attached && !idle(); i++) await turn();
    for (let i = 0; i < 3; i++) await turn();
    return c.attached && idle();
  };
  let atWrap = false, later = 0, going = true;
  if (how === "watch") {
    if (!c.watch() || !(await rests())) red.add("not asleep");
  }
  for (let k = 0; going && log.acc.length < N; k++) {
    const before = log.acc.length;
    batch(how === "step" ? 1 : how === "burst" ? CAP + 1 : 1 + (k % CAP));
    if (how === "watch") {
      if (!(await rests())) { red.add("not asleep"); going = false; }
      else if (before < 200 && log.acc.length >= 200) atWrap = true;
      else if (atWrap) later++;
    } else going = drained(c, red) >= 0;
    look();
    if (!live() || log.acc.length === before) going = false;
  }
  // Every seed is 200 records before 2^30 or 2^31. The watched consumer slept right after the batch that crossed it and after later ones.
  if (how === "watch" && (!atWrap || later < 2)) red.add("not asleep");
  if (log.acc.length !== N) red.add("stopped");
  tally(log, red);
  const out = { verdict: verdict(red), tail: h[TAIL], accepted: log.acc.length, delivered: log.got.length };
  c.dispose(); p.dispose();
  await turn();
  return out;
}

// ---- cells ----
const CELLS = new Map();
const cell = (id, run) => { if (CELLS.has(id)) throw new Error("two cells " + id); CELLS.set(id, run); };
const idsOf = (part) => [...CELLS.keys()].filter((id) => id.startsWith(part));
const run = async (id, M) => {
  if (!CELLS.has(id)) throw new Error("no cell " + id);
  return (await CELLS.get(id)(M)).verdict;
};
/** { id: verdict } of these cells on the build M. */
async function verdicts(ids, M) {
  const o = {};
  for (const id of ids) o[id] = await run(id, M);
  return o;
}
const clean = (ids) => Object.fromEntries(ids.map((id) => [id, ""]));

// Both ends the build under test, and one of them 1.7.0, there also across 2^31.
for (const kind of KINDS) for (const how of DRIVES) {
  const wake = how === "watch" ? "auto" : "manual";
  cell(`same: ${kind} ${how}`, (M) => drive(lane(M, M, kind, wake), how, P30 - 200, 3));
  for (const [name, at] of [["2^30", P30 - 200], ["2^31", P31 - 200]]) {
    cell(`old consumer: ${kind} ${how} ${name}`, (M) => drive(lane(M, OLD, kind, wake), how, at, 1));
    cell(`old producer: ${kind} ${how} ${name}`, (M) => drive(lane(OLD, M, kind, wake), how, at, 0));
  }
}

// Producer A ends and B takes its place on the same consumer, both across the wrap. B's offer reaches the consumer after A's end with 12
// records left, or inside onRecord() of the last of those, or inside the post() of the ack of a fallback pass.
async function replaced(A, C, B, kind, when, word71) {
  const a = end(), b = end(), log = newLog(kind), red = new Set(), old = word71 !== 3, inAck = when === "in the ack";
  a.to = b; b.to = a;
  let q = null, h = null, sent = 0, held = null;
  const c = consumer(C, b, log, "manual");
  const push = (p, k) => { for (let i = 0; i < k; i++) if (send(p, log) !== 0) red.add("refused"); };
  if (inAck) a.tap = (t, d) => { if (t !== SAB) return true; held = d; return false; };
  const p = producer(A, a, log);
  // The start of B: end A, make B, seat B's lane 4 records before the wrap.
  const second = () => { p.dispose(); q = producer(B, a, log); };
  const seatB = () => {
    assert.ok(q !== null && q.attached && c.attached, "setup: B is attached");
    h = hdr(a.sab);
    if (h[POS_BITS] !== word71 || newRange(h) === old) red.add("word 71");
    seat(h, P30 - 4);
    sent = log.acc.length;
  };
  if (inAck) {
    // The consumer's hello went out before A existed. A gets it here and opens its window; its offer is kept back until 3 records have
    // gone out as messages.
    a.emit(HELLO, { id: 0 });
    push(p, 3);
    assert.equal(log.acc.length, 3, "setup: 3 fallback records");
    a.tap = null;
    b.emit(SAB, held);
    assert.ok(p.attached && c.attached, "setup: A is attached");
    b.tap = (t, d) => {
      if (t !== ACK) return true;
      b.tap = null;
      a.emit(t, d);
      second(); seatB();
      push(q, 10);
      return false;
    };
  } else {
    assert.ok(p.attached && c.attached, "setup: A is attached");
    const ha = hdr(a.sab), oldA = !newRange(ha);
    seat(ha, P30 - 5);
    push(p, 12);
    if (ha[TAIL] !== step(P30 - 5, 12, oldA)) red.add("TAIL of A");
    if (when === "after the end") second();
    else log.hook = (x) => { if (x === 12) { log.hook = null; second(); } };
  }
  let going = drained(c, red) >= 0;
  if (!inAck) seatB();
  for (let i = 0; going && i < 6; i++) {
    push(q, 9);
    const left = log.acc.length - log.got.length;
    if (q.pending !== left) red.add("producer's pending");
    if (c.pending !== left) red.add("consumer's pending");
    going = drained(c, red) >= 0;
    if (!c.attached) red.add("consumer ended");
    if (!q.attached) red.add("producer ended");
    if (!c.attached || !q.attached) going = false;
  }
  tally(log, red);
  if (h[TAIL] !== step(P30 - 4, log.acc.length - sent, old) || log.acc.length - sent < 50) red.add("TAIL");
  if (h[HEAD] !== h[TAIL]) red.add("HEAD");
  c.dispose(); q.dispose();
  await turn();
  return { verdict: verdict(red) };
}
for (const kind of KINDS) for (const when of ["after the end", "in the last record", "in the ack"]) {
  const id = `replaced ${when}: ${kind} `;
  cell(id + "new then old", (M) => replaced(M, M, OLD, kind, when, 0));
  cell(id + "old then new", (M) => replaced(OLD, M, M, kind, when, 3));
  cell(id + "new then new", (M) => replaced(M, M, M, kind, when, 3));
  cell(id + "new then new, old consumer", (M) => replaced(M, OLD, M, kind, when, 1));
}

// Producer A ends 5 records past the wrap and B takes its place, answered inside drain(). The post() of that ack throws, before or after it
// went out, and so does drain(). The next drain() posts an ack again; what the consumer had settled about the wrap must hold by then.
async function thrown(A, C, B, kind, sent, word71) {
  const a = end(), b = end(), log = newLog(kind), red = new Set(), old = word71 !== 3;
  a.to = b; b.to = a;
  const c = consumer(C, b, log, "manual"), p = producer(A, a, log);
  assert.ok(p.attached && c.attached, "setup: A is attached");
  const ha = hdr(a.sab), oldA = !newRange(ha);
  seat(ha, P30 - 4);
  for (let i = 0; i < 9; i++) assert.equal(send(p, log), 0, "setup: 9 records of A");
  if (ha[TAIL] !== step(P30 - 4, 9, oldA)) red.add("TAIL of A");
  p.dispose();
  const q = producer(B, a, log);
  let threw = 0;
  b.tap = (t, d) => {
    if (t !== ACK || d.attached !== true || threw !== 0) return true;
    threw++;
    if (sent) a.emit(t, d);
    throw new Error("ack");
  };
  assert.throws(() => c.drain(), /^Error: ack$/);
  assert.equal(log.got.length, 9, "setup: the records of A are delivered");
  tally(log, red);
  assert.equal(q.attached, sent, "setup: B has the ack only if it went out");
  assert.equal(drained(c, red), 0, "setup: nothing is left for the next drain()");
  assert.ok(threw === 1 && q.attached && c.attached, "setup: B is attached");
  log.acc.length = log.got.length = 0;   // drive() counts from an empty log
  const r = await drive({ p: q, c, h: hdr(a.sab), log }, "burst", P30 - 200, word71);
  if (red.size !== 0) r.verdict = verdict(new Set([...red, ...r.verdict.split(", ").filter(Boolean)]));
  return r;
}
for (const kind of KINDS) for (const [when, sent] of [["not sent", false], ["sent", true]]) {
  const id = `ack throws, ${when}: ${kind} `;
  cell(id + "new then old", (M) => thrown(M, M, OLD, kind, sent, 0));
  cell(id + "old then new", (M) => thrown(OLD, M, M, kind, sent, 3));
  cell(id + "new then new", (M) => thrown(M, M, M, kind, sent, 3));
  cell(id + "new then new, old consumer", (M) => thrown(M, OLD, M, kind, sent, 1));
}

// The attaching ack comes inside the post() of a fallback record: the producer switches, and reads word 71, only when that post() ends.
async function inPost(P, C, kind, word71) {
  const a = end(), b = end(), log = newLog(kind);
  a.to = b; b.to = a;
  const c = consumer(C, b, log, "manual");
  let held = null;
  a.tap = (t, d) => {
    if (t === SAB) { held = d; return false; }
    if (t === REC && held !== null) { const offer = held; held = null; b.emit(SAB, offer); assert.equal(p.attached, false, "setup: the post() is running"); }
    return true;
  };
  const p = producer(P, a, log);
  a.emit(HELLO, { id: 0 });   // the consumer's own went out before the producer existed
  assert.equal(send(p, log), 0, "setup: a fallback record");
  assert.ok(p.attached && c.attached, "setup: both ends are attached");
  assert.equal(c.drain(), 1, "setup: it is delivered");
  a.tap = null;
  log.acc.length = log.got.length = 0;   // drive() counts from an empty log
  return drive({ p, c, h: hdr(a.sab), log }, "burst", P30 - 200, word71);
}
for (const kind of KINDS) {
  cell(`ack in a post: ${kind} both new`, (M) => inPost(M, M, kind, 3));
  cell(`ack in a post: ${kind} old consumer`, (M) => inPost(M, OLD, kind, 1));
}

// terminate() with 5 records below the wrap and 7 past it, before a drain() or in the second record of one: all 12 are still delivered.
function ended(M, kind, inside) {
  const a = end(), b = end(), log = newLog(kind), red = new Set();
  a.to = b; b.to = a;
  const c = consumer(M, b, log, "manual"), p = producer(M, a, log), h = hdr(a.sab), stop = b.__lwMb.consumer.get(0);
  if (!newRange(h)) red.add("word 71");
  seat(h, P30 - 5);
  for (let i = 0; i < 12; i++) assert.equal(send(p, log), 0, "setup: 12 records");
  if (inside) { log.hook = (x) => { if (x === 2) stop(); }; if (drained(c, red) !== 2) red.add("drain"); } else stop();
  if (h[STATE] !== 1) red.add("STATE");
  if (c.pending !== 12 - log.got.length) red.add("consumer's pending");
  if (drained(c, red) !== (inside ? 10 : 12)) red.add("drain");
  tally(log, red);
  c.dispose(); p.dispose();
  return { verdict: verdict(red) };
}
for (const kind of KINDS) for (const [when, inside] of [["before a drain", false], ["in a drain", true]]) {
  cell(`terminate() ${when}: ${kind}`, async (M) => ended(M, kind, inside));
}

// One producer, two consumers one after the other, each on a channel of its own. What becomes of the first one:
//   "view 1", "view 2"  its payload view, or its slab view, cannot be made: mailbox() throws and nothing was attached
//   "unsent"            its thread dies after it has attached and before its ack goes out
//   "late"              the same, with its ack still on the way: the producer handles it after the hello of the second consumer
//   "handled"           its thread dies after the producer has handled its ack, with a second copy of the offer still on the way
// Returns the producer and the second consumer, as lane() does.
async function twice(P, first, second, kind, how) {
  const a = end(), b1 = end(), b2 = end(), log = newLog(kind), lost = newLog(kind);
  b1.to = a; b2.to = a;
  const p = producer(P, a, log);
  a.to = b1;
  let ack = null;
  if (how.startsWith("view")) {
    const Real = globalThis.Int32Array;
    let left = Number(how.slice(5));
    globalThis.Int32Array = new Proxy(Real, {
      construct(F, args) {
        if (args[1] > 0 && --left === 0) throw new RangeError("no view");
        return Reflect.construct(F, args);
      },
    });
    try { assert.throws(() => consumer(first, b1, lost, "manual"), /^RangeError: no view$/); } finally { globalThis.Int32Array = Real; }
  } else {
    b1.tap = (t, d) => { if (t === ACK) { ack = { ...d }; b1.tap = () => false; } return ack === null; };
    consumer(first, b1, lost, "manual");
    assert.ok(ack !== null && ack.attached === true, "setup: the first consumer has attached");
  }
  assert.equal(p.attached, false, "setup: the producer has no answer yet");
  let offer = null;
  if (how === "handled") {
    a.tap = (t, d) => { if (t !== SAB) return true; offer = d; return false; };
    a.emit(HELLO, { id: 0 });
    a.tap = null;
    a.emit(ACK, ack);
    assert.ok(offer !== null && p.attached, "setup: the offer went out twice, the producer has its answer");
  }
  a.to = null;
  await turn();               // a consumer that failed says so a microtask later
  a.to = b2;
  if (how === "late") a.tap = (t, d) => { if (t !== SAB) return true; offer = d; return false; };
  const c = consumer(second, b2, log, "manual");
  if (how === "late") {
    a.tap = null;
    assert.ok(offer !== null, "setup: the producer has repeated its offer");
    a.emit(ACK, ack);
    b2.emit(SAB, offer);
  }
  if (how === "handled") b2.emit(SAB, offer);
  assert.ok(p.attached && c.attached, "setup: the second consumer is attached");
  return { p, c, h: hdr(a.sab), log };
}
for (const [kind, how] of [["fixed", "view 1"], ["slab", "view 1"], ["slab", "view 2"]]) {
  cell(`no ${how}: ${kind} then old`, async (M) => drive(await twice(M, M, OLD, kind, how), "burst", P30 - 200, 1));
  cell(`no ${how}: ${kind} then new`, async (M) => drive(await twice(M, M, M, kind, how), "burst", P30 - 200, 3));
}

// Inside onRecord() of the first of A's 4 records a foreign write makes HEAD and TAIL equal, A ends and B offers. "No records left" is not
// true: the offer waits for the end of the pass, which delivers the 4 records and no more. With TAIL overwritten the next drain() then
// finds a corrupt lane and refuses B; with HEAD overwritten the pass has put it right, and B is served.
function forged(A, C, B, kind, word, bits30) {
  const a = end(), b = end(), log = newLog(kind), red = new Set();
  a.to = b; b.to = a;
  const c = consumer(C, b, log, "manual"), p = producer(A, a, log), h = hdr(a.sab);
  let q = null;
  if (newRange(h) !== bits30) red.add("word 71");
  seat(h, bits30 ? P30 - 2 : P30 + 6);
  for (let i = 0; i < 4; i++) assert.equal(send(p, log), 0, "setup: 4 records");
  log.hook = () => {
    log.hook = null;
    p.dispose();
    h[word] = h[word === TAIL ? HEAD : TAIL];
    q = producer(B, a, log);
    if (q.attached) red.add("taken in the pass");
  };
  drained(c, red);
  if (log.got.length > 4) red.add("more than published");
  tally(log, red);
  if (word === TAIL) {
    if (drained(c, red) !== 0 || c.attached || c.pending !== null) red.add("corrupt lane");
    if (send(q, log) !== 4) red.add("B is not refused");
  } else {
    if (!q.attached || !c.attached) red.add("B is not served");
    for (let i = 0; i < 3; i++) if (send(q, log) !== 0) red.add("refused");
    if (drained(c, red) !== 3) red.add("drain");
    tally(log, red);
  }
  c.dispose(); q.dispose();
  return { verdict: verdict(red) };
}
for (const kind of KINDS) for (const [name, word] of [["TAIL", TAIL], ["HEAD", HEAD]]) {
  cell(`offer in a pass, ${name}: ${kind} new then old`, async (M) => forged(M, M, OLD, kind, word, true));
  cell(`offer in a pass, ${name}: ${kind} old then new`, async (M) => forged(OLD, M, M, kind, word, false));
}

// The two ends do not agree on the wrap. The lane must end loudly at 2^30, with a prefix delivered: at most CAP accepted records are not.
function split({ p, c, h, log }, at, count, every) {
  const red = new Set();
  let going = true;
  seat(h, at);
  for (let i = 1; going && i <= count; i++) { send(p, log); if (i % every === 0) going = drained(c, red) >= 0; }
  if (going) drained(c, red);
  const accepted = log.acc.length, delivered = log.got.length;
  tally(log, red);
  red.delete("lost");
  if (accepted - delivered > CAP) red.add("more than CAP lost");
  if (accepted === count) red.add("no end");
  if (h[STATE] !== 1) red.add("STATE");
  if (p.attached) red.add("producer attached");
  if (c.attached) red.add("consumer attached");
  if (log.code !== 4) red.add("code");
  c.dispose(); p.dispose();
  return { verdict: verdict(red), accepted, delivered };
}
// Word 71 is overwritten between the consumer's answer and the producer's reading of it.
const corrupt = (P, C, kind, value) => {
  const r = lane(P, C, kind, "manual", (t, d, a) => { if (t === ACK && d.attached) hdr(a.sab)[POS_BITS] = value; return true; });
  assert.equal(r.h[POS_BITS], value, "setup: word 71 is overwritten");
  return split(r, P30 - 20, 60, 7);
};
for (const kind of KINDS) {
  cell(`corrupt word 71: ${kind} bit lost`, async (M) => corrupt(M, M, kind, 1));
  cell(`corrupt word 71: ${kind} bit gained`, async (M) => corrupt(M, OLD, kind, 3));
}

// One position of a lane that wraps at 2^30 is overwritten with a number that is no position, 3 records after `at`. The seats are near an
// edge on purpose: with the refused bits cut off, the number is within CAP of the other word. (2^30 + 5 as TAIL, with HEAD just below
// 2^30, is not tried: push() goes by HEADC first and takes it for a possible TAIL, as it does any other wrong one that is near.)
const BAD = [[P30 + 5, 3], [P31 - 1, P30 - 2], [-P31, P30 - 2], [-P30, P30 - 2], [-1, P30 - 2]];
function poked(M, kind, word, value, at, bits32 = false) {
  const red = new Set();
  const make = () => {
    const r = lane(M, M, kind, "manual", null, bits32);
    if (newRange(r.h) === bits32) red.add("word 71");
    seat(r.h, at);
    for (let i = 0; i < 3; i++) assert.equal(send(r.p, r.log), 0, "setup: 3 records");
    r.h[word] = value;
    return r;
  };
  const x = make();
  if (x.p.pending !== null) red.add("producer's pending");
  if (x.c.pending !== null) red.add("consumer's pending");
  if (drained(x.c, red) !== 0 || x.log.got.length !== 0 || x.c.attached || x.h[STATE] !== 1) red.add("drain");
  // push() sees a wrong TAIL at once, a wrong HEAD when HEADC shows no free slot: at 3 after CAP - 3 more records, past the wrap at once.
  const y = make();
  let ok = 0;
  while (ok < 40 && send(y.p, y.log) === 0) ok++;
  if (ok !== (word === HEAD && (at === 3 || bits32) ? CAP - 3 : 0) || y.log.code !== 4 || y.p.attached) red.add("push");
  for (const r of [x, y]) { r.c.dispose(); r.p.dispose(); }
  return { verdict: verdict(red) };
}
for (const kind of KINDS) for (const [name, word] of [["TAIL", TAIL], ["HEAD", HEAD]]) for (const [value, at] of BAD) {
  cell(`poked: ${kind} ${name} ${value}`, async (M) => poked(M, kind, word, value, at));
}
// On 32-bit positions a word that is wrong by exactly 2^30: only the low 30 bits are right.
for (const kind of KINDS) for (const [name, word, pos] of [["TAIL", TAIL, 1003], ["HEAD", HEAD, 1000]]) {
  cell(`poked, 32 bits: ${kind} ${name}`, async (M) => poked(M, kind, word, pos + P30, 1000, true));
}
// A wrong HEADC, the producer's own copy, on an idle lane: replaced by HEAD before the ring is full.
for (const kind of KINDS) for (const [value, at] of [[P30, 1000], [-1, 1000], [-1, 2]]) {
  cell(`poked: ${kind} HEADC ${value} at ${at}`, async (M) => {
    const { p, c, h, log } = lane(M, M, kind), red = new Set();
    if (!newRange(h)) red.add("word 71");
    seat(h, at);
    h[HEADC] = value;
    while (log.acc.length < 40 && send(p, log) === 0);
    if (log.acc.length !== CAP || log.code !== 1 || h[HEADC] !== at || p.pending !== CAP || c.pending !== CAP) red.add("HEADC");
    drained(c, red);
    tally(log, red);
    c.dispose(); p.dispose();
    return { verdict: verdict(red) };
  });
}

// ---- the build of this repo ----
test("the frozen makeMailbox is the text of 1.7.0, and not the one of Worker.js", T, () => {
  assert.equal(Buffer.byteLength(FROZEN), FROZEN_BYTES);
  assert.equal(createHash("sha256").update(FROZEN, "utf8").digest("hex"), FROZEN_SHA);
  assert.ok(FROZEN.startsWith("function makeMailbox(") && FROZEN.endsWith("\n}"));
  assert.ok(!TEXT.includes(FROZEN));
});

for (const kind of KINDS) test(`two new ends wrap at 2^30: ${kind}`, T, async () => {
  for (const how of DRIVES) {
    assert.deepEqual(await CELLS.get(`same: ${kind} ${how}`)(NEW), { verdict: "", tail: 200, accepted: N, delivered: N }, how);
  }
});

for (const kind of KINDS) test(`beside 1.7.0 positions stay Int32, across 2^30 and 2^31: ${kind}`, T, async () => {
  for (const who of ["old consumer", "old producer"]) for (const how of DRIVES) for (const [name, tail] of [["2^30", P30 + 200], ["2^31", 200 - P31]]) {
    const id = `${who}: ${kind} ${how} ${name}`;
    assert.deepEqual(await CELLS.get(id)(NEW), { verdict: "", tail, accepted: N, delivered: N }, id);
  }
});

for (const [name, part, count] of [
  ["a replaced producer: each lane has its own wrap, every record arrives in order", "replaced", 24],
  ["a consumer that cannot make its views leaves word 71 as it was", "no view", 6],
  ["an ack whose post() throws: the next drain() answers, and the wrap is settled", "ack throws", 16],
  ["an attaching ack inside the post() of a fallback record", "ack in a post", 4],
  ["terminate() with records on both sides of the wrap: all are delivered", "terminate()", 4],
  ["word 71 corrupt: a prefix, then both ends stop", "corrupt", 4],
  ["a word that is no position is refused by pending, drain() and push()", "poked", 30],
  ["a newer offer inside a pass over corrupt positions waits, and the pass ends", "offer in a pass", 8],
]) test(name, T, async () => {
  const ids = idsOf(part);
  assert.equal(ids.length, count);
  assert.deepEqual(await verdicts(ids, NEW), clean(ids));
});

// The producer's own copy again, now with the ring full just after the wrap: -1 is then less than CAP below TAIL and shows room, so push()
// takes a record too many and `pending` is null. An accepted limit, not a goal: 1.7.0 has it where its positions go from -1 to 0.
test("limit: HEADC -1 on a full ring just after the wrap shows room", T, () => {
  for (const [M, at, bits] of [[NEW, P30 - 5, true], [OLD, -5, false]]) for (const kind of KINDS) {
    const { p, c, h, log } = lane(M, M, kind);
    assert.equal(newRange(h), bits);
    seat(h, at);
    while (log.acc.length < 40 && send(p, log) === 0);
    assert.deepEqual([log.acc.length, log.code, h[TAIL]], [CAP, 1, 11]);
    h[HEADC] = -1;
    assert.deepEqual([send(p, log), p.pending, c.pending], [0, null, null]);
    c.dispose(); p.dispose();
  }
});

// The thread of a consumer that attached dies, and a consumer of another release attaches to the same SAB. The two ends then wrap at different places, and nothing in the lane can tell before TAIL gets there. Accepted (decisions/0002):
// the lane ends loudly, at most CAP accepted records are not delivered.
test("limit: a second consumer of another release on one SAB: the lane ends at 2^30, up to CAP accepted records are lost", T, async () => {
  for (const kind of KINDS) for (const [how, first, second] of [["unsent", NEW, OLD], ["late", NEW, OLD], ["late", OLD, NEW], ["handled", NEW, OLD], ["handled", OLD, NEW]]) {
    const r = await twice(NEW, first, second, kind, how);
    assert.deepEqual(split(r, P30 - 200, N, 11), { verdict: "", accepted: 209, delivered: 198 }, `${kind} ${how} ${first === OLD ? "old" : "new"} first`);
  }
  // With both consumers of one release nothing is lost.
  for (const kind of KINDS) for (const how of ["unsent", "late", "handled"]) for (const [M, word71] of [[NEW, 3], [OLD, 0]]) {
    assert.equal((await drive(await twice(M, M, M, kind, how), "burst", P30 - 200, word71)).verdict, "", `${kind} ${how} word 71 = ${word71}`);
  }
});

// ---- controls ----
test("control: 1.7.0 at both ends runs past 2^30", T, async () => {
  for (const kind of KINDS) for (const how of DRIVES) {
    assert.deepEqual(await CELLS.get(`same: ${kind} ${how}`)(OLD),
      { verdict: "HEAD, TAIL, range, word 71", tail: 1073742024, accepted: N, delivered: N }, kind + " " + how);
  }
});

// Each mutant changes one clause of Worker.js. It has a name, its splices (`from` must occur exactly once), the cells it must break with the
// exact verdict of each, and the cells it must leave alone, by the start of their names: those show that it breaks for the right reason.
const each = (part, v) => Object.fromEntries(idsOf(part).map((id) => [id, v]));
const both = (f) => Object.assign({}, ...KINDS.map(f));
const DIST = {
  push: "d = ((t - h) & pmask | (t | h) & ~pmask) >>> 0;", pushSlab: "gap = ((at - hd) & pmask | (at | hd) & ~pmask) >>> 0;",
  unread: "d = ((a - b) & pmask | (a | b) & ~pmask) >>> 0;", held: "d = (x - y) & pmask | (x | y) & ~pmask;",
  fill: "fill = (end - h) & pmask | (end | h) & ~pmask;",
};
const VIEWS = "      var v = tcode === 1 ? new Float64Array(buf, 384, n) : new Int32Array(buf, 384, n), sl = slab ? slabView(buf) : null;\n";
const ANSWER = "      if ((Atomics.load(hv, 71) & 1) !== 0) { Atomics.store(hv, 71, 3); pmask = 0x3FFFFFFF; }\n";
const MUTE = "      if ((Atomics.load(hv, 71) & 1) !== 0) pmask = 0x3FFFFFFF;\n";
const STORE = "      if ((Atomics.load(hv, 71) & 1) !== 0) Atomics.store(hv, 71, 3);\n", ACK_DONE = "    if (cg === g) acked = a;\n";
const LATE = "    if (why === 0 && i32 === hv && (Atomics.load(hv, 71) & 1) !== 0) pmask = 0x3FFFFFFF;\n";
const READ = "if ((Atomics.load(i32, 71) & 2) !== 0) pmask = 0x3FFFFFFF;", ACKED = "delivered: fbHead, attached: true });\n";
const RAN_ON = "TAIL, consumer ended, consumer's pending, lost, producer ended, producer's pending, range, stopped";
const DISAGREE = "TAIL, consumer ended, consumer's pending, lost, producer ended, range, stopped";
const DISAGREE_OLD = "HEADC, TAIL, consumer ended, consumer's pending, lost, producer ended, stopped";
const B_ENDED = "HEAD, TAIL, consumer ended, consumer's pending, lost, producer ended", B_IN_ACK = B_ENDED + ", producer's pending, refused";
const C_BEHIND = "consumer ended, consumer's pending, lost, producer ended, stopped";
const THROWN = (k, x) => ["not sent", "sent"].map((w) => `ack throws, ${w}: ${k} ${x}`);
const CUT = "consumer's pending, drain, producer's pending, push";
const MUTANTS = [
  // The 9 places where a position is stepped or compared, each as in 1.7.0.
  ["push() TAIL", [["Atomics.store(i32, 32, (t + 1) & pmask);", "Atomics.store(i32, 32, (t + 1) | 0);"]],
    { "same: fixed step": RAN_ON, "same: fixed burst": RAN_ON }, ["same: slab", "old "]],
  ["pushSlab() TAIL", [["Atomics.store(i32, 32, (at + 1) & pmask);", "Atomics.store(i32, 32, (at + 1) | 0);"]],
    { "same: slab step": RAN_ON, "same: slab burst": RAN_ON }, ["same: fixed", "old "]],
  ["push() distance", [[DIST.push, "d = (t - h) >>> 0;"]],
    { "same: fixed burst": "producer ended, stopped" }, ["same: fixed step", "same: slab", "old "]],
  ["pushSlab() distance", [[DIST.pushSlab, "gap = (at - hd) >>> 0;"]],
    { "same: slab burst": "producer ended, stopped" }, ["same: slab step", "same: fixed", "old "]],
  ["producer's pending", [[DIST.unread, "d = (a - b) >>> 0;"]], each("same", "producer's pending"), ["old "]],
  ["consumer's pending", [[DIST.held, "d = (x - y) | 0;"]], each("same", "consumer's pending"), ["old "]],
  ["drain() fill", [[DIST.fill, "fill = (end - h) | 0;"]],
    both((k) => each(`same: ${k} burst`, "consumer ended, lost, producer ended, stopped")), ["old "]],
  ["drain() HEAD", [["h = (h + 1) & pmask;", "h = (h + 1) | 0;"]],
    { "same: fixed burst": "HEAD, consumer's pending, order, producer's pending, range, runaway, stopped" }, ["same: slab", "old "]],
  ["slabDrain() HEAD", [["pos = (pos + 1) & pm;", "pos = (pos + 1) | 0;"]],
    { "same: slab burst": "HEAD, consumer ended, consumer's pending, producer ended, producer's pending, range, stopped" }, ["same: fixed", "old "]],
  // The 5 distances without the bits that no position has.
  ["push() distance, no ~pmask", [[DIST.push, "d = ((t - h) & pmask) >>> 0;"]],
    { ...each("poked: fixed TAIL ", "push"), ...each("poked: fixed HEAD ", "push") }, ["poked: slab", "poked: fixed HEADC", "same", "old "]],
  ["pushSlab() distance, no ~pmask", [[DIST.pushSlab, "gap = ((at - hd) & pmask) >>> 0;"]],
    { ...each("poked: slab TAIL ", "push"), ...each("poked: slab HEAD ", "push") }, ["poked: fixed", "poked: slab HEADC", "same", "old "]],
  ["producer's pending, no ~pmask", [[DIST.unread, "d = ((a - b) & pmask) >>> 0;"]],
    both((k) => ({ ...each(`poked: ${k} TAIL `, "producer's pending"), ...each(`poked: ${k} HEAD `, "producer's pending") })), ["same", "old "]],
  ["consumer's pending, no ~pmask", [[DIST.held, "d = (x - y) & pmask;"]],
    both((k) => ({ ...each(`poked: ${k} TAIL `, "consumer's pending"), ...each(`poked: ${k} HEAD `, "consumer's pending") })), ["same", "old "]],
  // A fixed lane's loop goes on until HEAD is TAIL, so it never ends; a slab lane takes `fill` records and goes on as if all were well.
  ["drain() fill, no ~pmask", [[DIST.fill, "fill = (end - h) & pmask;"]],
    {
      "corrupt word 71: fixed bit lost": "STATE, code, consumer attached, order, producer attached, runaway",
      "corrupt word 71: slab bit lost": "consumer attached",
      ...each("poked: fixed TAIL ", "drain, runaway"), ...each("poked: fixed HEAD ", "drain"),
      ...each("poked: slab TAIL ", "drain"), ...each("poked: slab HEAD ", "drain"),
    }, ["same", "old ", "corrupt word 71: fixed bit gained", "corrupt word 71: slab bit gained"]],
  ["all distances cut to 30 bits", Object.values(DIST).map((t) => [t, t.replace("& pmask", "& 0x3FFFFFFF")]),
    { ...each("poked, 32 bits: fixed ", CUT + ", runaway"), ...each("poked, 32 bits: slab ", CUT) }, ["same", "poked: "]],
  // An offer waits during a pass. Else the wrap changes under it: the loop of a fixed lane then goes past its end, a slab lane counts.
  ["an offer is taken inside a pass", [["if (draining && sw === 1 || fbTail", "if (fbTail"]],
    {
      ...each("offer in a pass, TAIL: fixed ", "B is not refused, content, corrupt lane, more than published, order, runaway, taken in the pass"),
      ...each("offer in a pass, HEAD: fixed ", "content, drain, more than published, order, runaway, taken in the pass"),
      ...each("offer in a pass, TAIL: slab ", "B is not refused, corrupt lane, taken in the pass"), ...each("offer in a pass, HEAD: slab ", "taken in the pass"),
    }, ["same", "old ", "replaced"]],
  ["a waiting offer is not refused by a lane that fails closed", [["if (x !== null) transport.post(\"lw:mb:nak\", { id: id, gen: x.gen, why: 7 });", "if (x !== null) x = null;"]],
    each("offer in a pass, TAIL", "B is not refused"), ["same", "old ", "replaced", "offer in a pass, HEAD"]],
  // The agreement in word 71.
  ["the producer offers nothing", [["      Atomics.store(i32, 71, 1);\n", ""]], each("same", "HEAD, TAIL, range, word 71"), ["old producer"]],
  ["the producer ignores bit 1", [[READ, ""]], both((k) => each(`same: ${k} burst`, DISAGREE)), ["old "]],
  ["the producer reads word 71 only outside a post()", [[READ, ""],
    ["if (fly === 0) attach(); else att = true;", "if (fly === 0) { " + READ + " attach(); } else att = true;"]],
    both((k) => each(`ack in a post: ${k} both new`, DISAGREE)), ["same", "old ", "replaced"]],
  ["terminate() goes back to 32 bits", [["pv = null; } else i32 = hc;", "pv = null; } else { i32 = hc; pmask = -1; }"],
    ["i32 = hc; pv = spv; spv = null; }", "i32 = hc; pv = spv; spv = null; pmask = -1; }"]],
    each("terminate()", "consumer's pending, drain, lost"), ["same", "old ", "replaced"]],
  ["the producer always wraps at 2^30", [[READ, "pmask = 0x3FFFFFFF;"]],
    both((k) => each(`old consumer: ${k} burst 2^30`, DISAGREE_OLD)), ["same", "old producer"]],
  ["the consumer always wraps at 2^30", [["if ((Atomics.load(hv, 71) & 1) !== 0) { Atomics.store", "{ Atomics.store"]],
    both((k) => each(`old producer: ${k} burst 2^30`, "consumer ended, consumer's pending, lost, producer ended, stopped, word 71")), ["same", "old consumer"]],
  ["the consumer keeps the wrap of the lane before", [["      pmask = -1;\n" + ANSWER, ANSWER]],
    both((k) => ({
      [`replaced after the end: ${k} new then old`]: B_ENDED, [`replaced in the last record: ${k} new then old`]: B_ENDED,
      [`replaced in the ack: ${k} new then old`]: B_IN_ACK,
    })), ["same", "old ", "replaced after the end: fixed old then new", "replaced in the ack: slab old then new"]],
  ["the answer before the views", [[ANSWER, MUTE], [VIEWS, "      if ((Atomics.load(hv, 71) & 1) !== 0) Atomics.store(hv, 71, 3);\n" + VIEWS]],
    Object.fromEntries(["1: fixed", "1: slab", "2: slab"].map((x) => [`no view ${x} then old`, DISAGREE_OLD + ", word 71"])),
    ["no view 1: fixed then new", "no view 1: slab then new", "no view 2: slab then new", "same", "old ", "replaced"]],
  ["the answer after the ack", [[ANSWER, MUTE], [ACKED, ACKED + "    if (why === 0 && i32 === hv && pmask !== -1) Atomics.store(hv, 71, 3);\n"]],
    both((k) => each(`same: ${k} burst`, DISAGREE)), ["old "]],
  ["the consumer's own wrap after the ack", [[ANSWER, STORE], [ACK_DONE, ACK_DONE + LATE]],
    both((k) => Object.fromEntries(THROWN(k, "old then new").concat(THROWN(k, "new then new")).map((id) => [id, C_BEHIND]))),
    ["same", "old ", ...KINDS.flatMap((k) => THROWN(k, "new then old"))]],
  ["drain() takes the wrap before the fallback pass", [["      draining = true;\n      var c = 0;\n", "      draining = true;\n      var c = 0, pm = pmask;\n"],
    [DIST.fill, "fill = (end - h) & pm | (end | h) & ~pm;"], ["h = (h + 1) & pmask;", "h = (h + 1) & pm;"]],
    both((k) => ({ [`replaced in the ack: ${k} new then old`]: B_IN_ACK, [`replaced in the ack: ${k} old then new`]: B_IN_ACK })),
    ["same", "old ", "replaced after the end", "replaced in the last record", ...KINDS.map((k) => `replaced in the ack: ${k} new then new`)]],
  // Not a clause of the wrap: a consumer that never says it sleeps is not woken. The watched cells must see that, or they prove no sleep.
  ["no ARMED", [["      Atomics.store(hv, 72, 1);\n", ""]],
    both((k) => each(`same: ${k} watch`, "lost, not asleep, stopped")), ["same: fixed step", "same: fixed burst", "same: slab step", "same: slab burst"]],
];
for (const [name, splices, red, green] of MUTANTS) test("mutant: " + name, T, async () => {
  let s = TEXT;
  for (const [from, to] of splices) {
    const n = s.split(from).length - 1;
    assert.equal(n, 1, "the anchor occurs once: " + from.trim());
    s = s.replace(from, () => to);
  }
  const M = (await load(s)).mailbox, ids = green.flatMap(idsOf);
  assert.ok(Object.keys(red).length > 0 && green.every((part) => idsOf(part).length > 0), "cells on both sides");
  assert.deepEqual(await verdicts(Object.keys(red), M), red);
  assert.deepEqual(await verdicts(ids, M), clean(ids));
});

// An error that no cell asked for: the last test fails on it if it came by then. The handlers stand down here because they also take
// an error of this file's own loading, and node:test then reports the file as passed with no test run. Nothing passes unseen by that:
// after its imports the file awaits nothing, and an error that Node reports during them ends the file, red.
const strays = [];
process.on("unhandledRejection", (e) => strays.push("rejection: " + (e && e.message)));
process.on("uncaughtException", (e) => strays.push("exception: " + (e && e.message)));
test("no error that nobody asked for", T, async () => {
  for (let i = 0; i < 10; i++) await turn();
  assert.deepEqual(strays, []);
});
