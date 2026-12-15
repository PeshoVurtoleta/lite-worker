// test/torture/mb-orders-thread.mjs -- one of the two threads of tier MO. Read the header
// of mb-orders.mjs first: that file owns the walk, this one only does what it is told.
//
// The thread runs the mailbox from a copy of the Worker.js text in which the name Atomics
// is bound to the shim below. It parks before every atomic call and after every atomic
// write (not under RUSH), and at every post(); in setup and finale it does not park. It
// goes on when the controller grants it. So only one thread runs at any time, and the
// controller picks the order.
//
// After each operation the thread lets its microtasks run, as an event loop does between
// two messages of a real MessagePort. A consumer that took nothing posts its lw:mb:bye
// there, and parks at that post() like at any other.
//
// Nothing happens at import unless workerData.mbOrders is set.

import { workerData, receiveMessageOnPort } from "node:worker_threads";

// ---------------------------------------------------------------------------
// The control block: one SharedArrayBuffer, read as Int32 words and, for the two
// texts, as bytes. Thread 0 is the producer P, thread 1 the consumer C. "x2" = one
// word per thread.
// ---------------------------------------------------------------------------
export const CTL_BYTES = 4096;
export const GRANT = 0;       // x2: the command, 0 = none yet
export const PARK = 2;        // x2: where the thread waits, 0 = it runs
export const INBOX = 4;       // x2: messages sent to the thread and not yet delivered
export const KIND = 6;        // x2: at a POST park, the index of the message in KINDS
export const SEE = 8;         // x2: the answer to LOOK, an index in LANE_STATES
export const CAP = 10;        // scenario: capacity
export const REFUSE = 11;     // scenario: 1 = the consumer is made in mode "transfer"
export const LIVE = 12;       // 1 = park at every step, 0 = run the whole operation
export const ERR = 13;        // 1 = an error nobody injected; its text is at ERR_AT
export const TORN = 14;       // records whose two words do not belong together
export const SEEN = 15;       // bits of SAW, for deliveries made while LIVE
export const PUSHES = 16;     // push() calls so far
export const GOT = 17;        // records delivered so far
export const ERR_LEN = 18, SITE_LEN = 19;
export const RUSHED = 20;     // steps made under the last RUSH
export const WORDS_C = 21;    // scenario: the words of the consumer's layout (the producer's: 2)
export const SLAB = 22;       // scenario: 1 = a slab lane: one word less, and a slot of 2 (pushSlab)
export const WAKES = 23;      // x2: wakes sent to the thread and not yet run (waitAsync)
export const STRANDED = 25;   // waiters asleep on a SAB whose STATE is 1, noted by LOOK
export const TASKS = 26;      // tasks the consumer has posted to itself and not yet run
export const WATCHED = 27;    // scenario: 1 = the consumer watches: an operation ends when every promise job has run
export const AT_ONCE = 28;    // scenario: 1 = a notify() of the consumer resolves its own waiter inside the call
export const LATE = 29;       // records that a drain() by hand still found after terminate()
export const PUSH_AT = 32;    // 3 words per push: value, code, number of the producer
export const PUSH_MAX = 32;
export const GOT_AT = 128;    // 1 word per delivered record: its value
export const GOT_MAX = 64;
export const ERR_AT = 1024, ERR_MAX = 2048;      // byte offset and room
export const SITE_AT = 3072, SITE_MAX = 512;

// Where a thread waits.
export const IN_OP = 1, IDLE = 2, POST = 3, DEAD = 4;
// Commands. RUN + k runs operation k of OPS. RUSH is STEP again and again, up to the next
// post(), the end of the operation, or the step after a notify() that gave the other thread
// a wake: for a thread that is the only one that can move, which then it is not.
export const STEP = 1, DELIVER = 2, RESET = 3, BEFORE = 4, AFTER = 5, LOOK = 6, RUSH = 7, WAKE = 8, TASK = 9, RUN = 100;
// M make a lane, P push one record, X dispose, D drain, S what terminate() does to a consumer.
// M tries again in the same block when the constructor throws the injected error. T tries
// once; the next M then makes the lane if T could not, and else does nothing. W watch(), U unwatch().
export const OPS = "MPXDSTWU";

export const KINDS = ["sab", "hello", "rec", "ack", "nak", "bye"];   // "lw:mb:" + kind
export const LANE_STATES = ["none", "ended", "attached", "refused", "waiting", "detached"];
export const SAW = { fb: 1, sab: 2, seal: 4 };
export const THREW = 9;             // the code noted for a push() that threw the injected error
export const STEP_LIMIT = 10000;
export const INJECTED = "injected by tier MO";

// ---------------------------------------------------------------------------
async function run({ t, sab, port, file, spin }) {
  const R = globalThis.Atomics;
  const ctl = new Int32Array(sab), bytes = new Uint8Array(sab);
  let cmd = 0, live = false, rush = false, loose = 0, opName = "-";

  const write = (at, max, len, text) => {
    const b = Buffer.from(text).subarray(0, max);
    bytes.set(b, at);
    ctl[len] = b.length;
  };
  // Keep the first error. It stays set whatever the engine does with the throw.
  const note = (e) => {
    if (ctl[ERR] !== 0) return;
    write(ERR_AT, ERR_MAX, ERR_LEN, String((e && e.stack) || e).split(file).join("Worker.js"));
    ctl[ERR] = 1;
  };
  const trip = (text) => { const e = new Error(text); note(e); throw e; };

  const park = (code) => {
    R.store(ctl, PARK + t, code);
    R.notify(ctl, PARK + t);
    for (let s = 0; s < spin && R.load(ctl, GRANT + t) === 0; s++);
    while (R.load(ctl, GRANT + t) === 0) R.wait(ctl, GRANT + t, 0);
    cmd = R.load(ctl, GRANT + t);
    R.store(ctl, GRANT + t, 0);
    rush = cmd === RUSH;
    if (rush) ctl[RUSHED] = 1;
  };

  // --- the shim ------------------------------------------------------------
  // Outside the walk an operation runs without parking, so it counts its own steps.
  const point = () => {
    if (live) {
      if (rush && ctl[ERR] === 0 && ctl[RUSHED] < STEP_LIMIT) ctl[RUSHED]++; else park(IN_OP);
    } else if (++loose > STEP_LIMIT) trip("operation " + opName + " passed " + STEP_LIMIT + " atomic calls: an endless loop");
  };
  // Any other Atomics method is an error: a walk that does not park at it would miss
  // orders. Add it here, with scenarios that use it, when the mailbox starts to.
  const unknown = (_, k) => trip("the mailbox used Atomics." + String(k) + ", which tier MO does not know");
  const shim = Object.create(new Proxy({}, { get: unknown, has: unknown }));
  shim.load = (a, i) => { point(); return R.load(a, i); };
  // Only this shim knows the waiters. Header words 90 and 91 of the lane's SAB, which the
  // mailbox does not use, count them for both threads: asleep, and notified but not resolved.
  // notify() moves them from one to the other; the wake is an event of its own (command WAKE),
  // in any order with the messages, because the two come from different queues. Under AT_ONCE
  // the consumer's own notify() resolves its waiter inside the call.
  const SLEEP = 90, WOKEN = 91;
  let sleepers = [];
  shim.notify = (a, i, n) => {
    point();
    const k = i === 32 && a.length > WOKEN ? Math.min(n === undefined ? Infinity : n, a[SLEEP]) : 0;
    if (k > 0 && t === 1 && ctl[AT_ONCE] === 1) {
      for (let j = 0; j < k; j++) {
        const s = sleepers.filter((x) => x.a.buffer === a.buffer)[a[WOKEN]];
        sleepers.splice(sleepers.indexOf(s), 1);
        a[SLEEP]--;
        s.resolve("ok");
      }
    } else if (k > 0) {
      a[SLEEP] -= k; a[WOKEN] += k; ctl[WAKES + 1] += k;
      // The consumer can run its wake now, while the producer is still inside its operation.
      if (t === 0) rush = false;
    }
    return k;
  };
  // Compare and fall asleep in one step, as the spec does.
  shim.waitAsync = (a, i, v) => {
    if (t !== 1 || i !== 32) trip("waitAsync on another thread or word");
    point();
    if (R.load(a, i) !== v) return { async: false, value: "not-equal" };
    a[SLEEP]++;
    return { async: true, value: new Promise((resolve) => sleepers.push({ a, resolve })) };
  };
  const wake = () => {
    const k = sleepers.findIndex((s) => s.a[WOKEN] > 0);
    if (k < 0) trip("the wake counter and the sleepers disagree");
    const [s] = sleepers.splice(k, 1);
    s.a[WOKEN]--; ctl[WAKES + 1]--;
    s.resolve("ok");
  };
  // The one task source of the mailbox: a MessageChannel with one message. A task is an event
  // too (command TASK), in any order with wakes and messages.
  let tasks = [];
  globalThis.__mbChannel = class {
    constructor() {
      const p = this.port1 = { onmessage: null, shut: false, close() { p.shut = true; } };
      this.port2 = { postMessage() { tasks.push(p); ctl[TASKS]++; } };
    }
  };
  const task = () => {
    const p = tasks.shift();
    ctl[TASKS]--;
    if (p === undefined) trip("the task counter and the tasks disagree");
    if (!p.shut && p.onmessage !== null) p.onmessage();
  };
  // A write parks after it too: the plain reads and writes behind it are then a step
  // of their own, and the other thread can run between the two.
  shim.store = (a, i, v) => { point(); const r = R.store(a, i, v); point(); return r; };
  shim.add = (a, i, v) => { point(); const r = R.add(a, i, v); point(); return r; };
  globalThis.__mbAtomics = shim;

  // --- microtasks ----------------------------------------------------------
  // A throw that leaves one has no caller to reach: a finding, the injected one included.
  const queue = globalThis.queueMicrotask;
  let jobs = 0;
  globalThis.queueMicrotask = (f) => {
    jobs++;
    queue(() => { try { f(); } catch (e) { note(e); } jobs--; });
  };

  // A throw in a promise job is an unhandled rejection. Node reports it only when the
  // thread goes back to its event loop, which is what rested() waits for.
  process.on("unhandledRejection", (e) => { if (!wasInjected(e)) note(e); });
  const rested = () => new Promise((r) => setImmediate(r));

  // --- the transport -------------------------------------------------------
  // The name of a post() site: message, calling function @ operation, side of the throw.
  // The function comes from the first stack line inside the text under test ("-" for an
  // anonymous listener); the operation is m when a message was being delivered.
  const siteOf = (e, what, side) => {
    const line = e.stack.split("\n").find((s) => s.includes(file)) || "";
    const fn = /^\s*at (?:new )?(?:[\w$]+\.)*([\w$]+) \(/.exec(line);
    return what + " " + (fn ? fn[1] : "-") + "@" + opName + " " + side;
  };
  const inject = (what, side) => {
    const e = new Error(INJECTED);
    write(SITE_AT, SITE_MAX, SITE_LEN, siteOf(e, what, side));
    throw e;
  };
  const makeTransport = () => {
    const subs = new Map();
    const tr = {
      post(k, d) {
        const kind = k.slice(6), what = kind === "nak" ? "nak" + d.why : kind;
        let grant = STEP;
        if (live) { ctl[KIND + t] = KINDS.indexOf(kind); park(POST); grant = cmd; }
        if (grant === BEFORE) inject(what, "before");
        port.postMessage({ k, d });
        R.add(ctl, INBOX + 1 - t, 1);
        if (grant === AFTER) inject(what, "after");
      },
      on(k, f) {
        let s = subs.get(k);
        if (s === undefined) subs.set(k, s = new Set());
        s.add(f);
        return () => s.delete(f);
      },
      deliver() {
        const m = receiveMessageOnPort(port);
        R.sub(ctl, INBOX + t, 1);
        if (m === undefined) trip("the inbox counter and the port disagree");
        for (const f of [...(subs.get(m.message.k) || [])]) f(m.message.d);
      },
    };
    return tr;
  };

  // --- the operations ------------------------------------------------------
  let mailbox = null, tr = null, cur = null, made = 0, value = 0, sealed = false, tried = false;
  const buf = new Int32Array(2);
  const role = t === 0 ? "producer" : "consumer";
  const wasInjected = (e) => e !== null && typeof e === "object" && e.message === INJECTED;

  // The second word is made from the first, so a record put together from two shows. On a slab
  // lane the first word is in the record and the rest in its slot, 1 or 2 long by the value.
  const intact = (v, o, n, id) => ctl[SLAB] === 0 ? v[o + 1] === (id ^ 0x5a5a)
    : n === 1 + (id & 1) && v[o] === (id ^ 0x5a5a) && (n === 1 || v[o + 1] === id);
  const onRecord = (v, o, len, m, at) => {
    const id = ctl[SLAB] === 0 ? v[o] : m[at];
    const n = ctl[GOT];
    if (n === GOT_MAX) trip("more than " + GOT_MAX + " records delivered in one order");
    if (!intact(v, o, len, id)) ctl[TORN]++;
    ctl[GOT_AT + n] = id;
    ctl[GOT] = n + 1;
    if (!live) return;
    const shared = v.buffer instanceof SharedArrayBuffer;
    ctl[SEEN] |= shared ? (sealed ? SAW.sab | SAW.seal : SAW.sab) : SAW.fb;
  };
  const once = () => {
    const layout = { type: "i32", words: t === 0 ? 2 : ctl[WORDS_C], capacity: ctl[CAP] };
    if (ctl[SLAB] === 1) { layout.words--; layout.slotWords = 2; }
    const options = t === 0 ? { role, mode: "auto" } : { role, mode: ctl[REFUSE] ? "transfer" : "auto", onRecord };
    try { cur = mailbox(tr, layout, options); return true; } catch (e) { if (!wasInjected(e)) throw e; }
    return false;
  };
  const make = () => {
    if (tried) { tried = false; return; }
    made++;
    while (!once());
  };
  const push = () => {
    const n = ctl[PUSHES], v = ++value;
    if (n === PUSH_MAX) trip("more than " + PUSH_MAX + " pushes in one order");
    buf[0] = v; buf[1] = v ^ 0x5a5a;
    let code = THREW;
    try { code = ctl[SLAB] === 1 ? cur.pushSlab([buf[1], v], 0, 1 + (v & 1), buf, 0) : cur.push(buf, 0); } catch (e) { if (!wasInjected(e)) throw e; }
    ctl[PUSH_AT + 3 * n] = v;
    ctl[PUSH_AT + 3 * n + 1] = code;
    ctl[PUSH_AT + 3 * n + 2] = made;
    ctl[PUSHES] = n + 1;
  };
  const ops = {
    M: make,
    P: push,
    X: () => cur.dispose(),
    D: () => cur.drain(),
    // terminate() reaches a lane through the registry on the transport (retireLanes).
    S: () => { sealed = true; tr.__lwMb.consumer.forEach((f) => { if (f !== null) f(); }); },
    T: () => { tried = once(); },
    W: () => cur.watch(),
    U: () => cur.unwatch(),
  };
  const look = () => {
    if (cur === null) return "none";
    if (!tr.__lwMb[role].has(0)) return "ended";
    if (cur.attached) return "attached";
    return cur.mode === "transfer" ? "refused" : cur.mode === "auto" ? "waiting" : "detached";
  };
  const reset = () => {
    while (receiveMessageOnPort(port) !== undefined);
    R.store(ctl, INBOX + t, 0);
    tr = makeTransport();
    cur = null; made = 0; value = 0; sealed = false; tried = false;
    sleepers = []; tasks = [];
    if (t === 1) ctl[WAKES + 1] = ctl[TASKS] = 0;
  };

  try {
    mailbox = (await import(file)).mailbox;
    if (typeof mailbox !== "function") throw new Error("the text under test exports no mailbox()");
    for (;;) {
      live = false;
      park(IDLE);
      const c = cmd;
      if (c === RESET) { reset(); continue; }
      if (c === LOOK) {
        ctl[SEE + t] = LANE_STATES.indexOf(look());
        if (t === 1) ctl[STRANDED] = new Set(sleepers.filter((s) => s.a[65] === 1 && s.a[SLEEP] > 0).map((s) => s.a.buffer)).size;
        continue;
      }
      opName = c === DELIVER ? "m" : c === WAKE ? "w" : c === TASK ? "t" : OPS[c - RUN];
      loose = 0;
      live = ctl[LIVE] === 1;
      // The injected error ends the operation, as it would end a caller's statement or
      // one event of an event loop. Any other error is a finding.
      try {
        if (c === DELIVER) tr.deliver(); else if (c === WAKE) wake(); else if (c === TASK) task(); else ops[opName]();
      } catch (e) { if (!wasInjected(e)) note(e); }
      // `jobs` counts queueMicrotask() only: a chain of promise jobs needs rested(), which is slow.
      if (ctl[WATCHED] === 1) await rested(); else do await null; while (jobs > 0);
    }
  } catch (e) {
    note(e);
  } finally {
    R.store(ctl, PARK + t, DEAD);
    R.notify(ctl, PARK + t);
  }
}

if (workerData && workerData.mbOrders) await run(workerData.mbOrders);
