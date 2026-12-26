// test/tools/mpmc-rig.mjs -- the Atomics rig and a scripted worker for the mpmc() tests.
// Independent of the engine: the layout arithmetic below is written from the memory section of the
// contract (D-MP1-1), and nothing here calls an engine helper.
// Ring positions (DEQ, ENQ) and seq values wrap at 2^30: they stay in [0, 2^30), and two of them are
// compared by their difference in 30 bits, ((a - b) << 2) >> 2.

// --- Atomics spy -------------------------------------------------------------

const KINDS = ["load", "store", "add", "sub", "and", "or", "xor", "exchange", "compareExchange",
  "notify", "wait", "waitAsync"];

/**
 * Replace the Atomics functions until restore(). Every operation is recorded in order in `ops` as
 * { kind, index, buffer, args, result }. `run(op)` is called once, at the n-th (from 1) operation that
 * matches `kind` (a name or a list) and `word` (the Int32 index) of `buffer` (any when null), before it (`after`: after it).
 * Operations made by run() itself are performed but neither recorded nor counted.
 */
export function spyAtomics({ n = 0, kind = null, word = null, buffer = null, run = null, after = false } = {}) {
  const real = new Map();
  const ops = [];
  let seen = 0, fired = 0, busy = false;
  const kinds = kind === null ? null : [].concat(kind);
  const fire = (op) => {
    busy = true; fired++;
    try { run(op); } finally { busy = false; }
  };
  for (const name of KINDS) {
    const f = Atomics[name];
    if (typeof f !== "function") continue;
    real.set(name, f);
    Atomics[name] = function (...a) {
      if (busy) return f.apply(Atomics, a);
      const op = { kind: name, index: a[1], buffer: a[0].buffer, args: a.slice(2), result: undefined };
      ops.push(op);
      let hit = false;
      if ((kinds === null || kinds.includes(name)) && (word === null || a[1] === word) && (buffer === null || a[0].buffer === buffer)) {
        seen++;
        hit = run !== null && seen === n;
      }
      if (hit && !after) fire(op);
      op.result = f.apply(Atomics, a);
      if (hit && after) fire(op);
      return op.result;
    };
  }
  return {
    ops,
    get seen() { return seen; },
    get fired() { return fired; },
    restore() { real.forEach((f, name) => { Atomics[name] = f; }); real.clear(); },
  };
}

/** Run body(spy) under a spy; the real Atomics functions are back on return and on throw. */
export function withAtomics(body, opts) {
  const spy = spyAtomics(opts);
  try { return { value: body(spy), spy }; } finally { spy.restore(); }
}

// --- layout, from the contract ----------------------------------------------

export const DEQ = 0, ENQ = 32, EPOCH = 64, WAITERS = 96, STATE = 128, CAP = 129, WORDS = 130,
  TYPE = 131, GEN = 132, CELLS = 160;

export function geometry(capacity, words, type = "i32") {
  const elt = type === "f64" ? 8 : 4;
  const T = Math.floor((640 + 8 * capacity + 127) / 128) * 128;
  const stride = 8 + Math.floor((words * elt + 7) / 8) * 8;
  const bytes = Math.floor((T + capacity * stride + 127) / 128) * 128;
  return { T, stride, bytes, elt };
}

// --- scripted worker ----------------------------------------------------------

/**
 * One end of one queue on the worker side `t` of a transport pair. It answers lw:mq:join with a hello
 * (autoHello: false to keep it silent), keeps each gen sent to its k, and drives the ring and the job
 * table by hand. Make it before or after join() to choose who comes first.
 */
export function scriptWorker(t, layout, { id = 0, k = 1, autoHello = true } = {}) {
  const cap = layout.capacity, words = layout.words, type = layout.type || "i32";
  const g = geometry(cap, words, type);
  const mask = cap - 1;
  const offs = [];
  const w = {
    id, k,
    joins: [], gens: [], ends: [],
    gen: null, sab: null, wid: 0, i32: null, f64: null,
    hello() { t.post("lw:mq:hello", { id, k }); },
    no(why = "scripted") { t.post("lw:mq:no", { id, k, why }); },
    left() { t.post("lw:mq:left", { id, k }); },
    off() { offs.splice(0).forEach((f) => f()); },

    slotOf(ticket) { return ticket & mask; },
    useOf(ticket) { return Math.floor(ticket / cap); },
    /** Int32 index of the slot's OWNER word. */
    at(slot) { return (g.T + slot * g.stride) / 4; },
    ownerOf(ticket) { return Atomics.load(w.i32, w.at(ticket & mask)); },
    lengthOf(ticket) { return w.i32[w.at(ticket & mask) + 1]; },
    /** The first n words of the ticket's payload, copied. */
    payload(ticket, n = words) {
      const base = g.T + (ticket & mask) * g.stride + 8;
      const view = type === "f64" ? w.f64 : w.i32;
      const out = [];
      for (let i = 0; i < n; i++) out.push(view[base / g.elt + i]);
      return out;
    },

    /** First half of a claim: CAS on DEQ and read the ticket; the cell stays taken. null = empty. */
    claimStart() {
      const i32 = w.i32;
      for (let spin = 0; spin < 1000; spin++) {
        const pos = Atomics.load(i32, DEQ);
        const c = CELLS + 2 * (pos & mask);
        const d = ((Atomics.load(i32, c) - pos - 1) << 2) >> 2;   // 30-bit difference to pos + 1
        if (d < 0) return null;
        if (d === 0 && Atomics.compareExchange(i32, DEQ, pos, (pos + 1) & 0x3FFFFFFF) === pos) {
          return { pos, ticket: Atomics.load(i32, c + 1) };
        }
      }
      throw new Error("rig: the cell at DEQ is ahead of DEQ: the ring is broken");
    },
    release(c) { Atomics.store(w.i32, CELLS + 2 * (c.pos & mask), (c.pos + cap) & 0x3FFFFFFF); },
    /** The ticket claimed, or -1 when there is nothing. OWNER is left alone: see own(). */
    claim() {
      const c = w.claimStart();
      if (c === null) return -1;
      w.release(c);
      return c.ticket;
    },
    own(ticket, wid = w.wid) { Atomics.store(w.i32, w.at(ticket & mask), wid); },
    mark(ticket, wid = w.wid) { Atomics.store(w.i32, w.at(ticket & mask), -wid); },

    /** Put an empty ring at position `pos` (in [0, 2^30)): every cell free for one lap from there. */
    seed(pos) {
      const i32 = w.i32;
      for (let i = 0; i < cap; i++) {
        const p = (pos + i) & 0x3FFFFFFF;
        Atomics.store(i32, CELLS + 2 * (p & mask), p);
      }
      Atomics.store(i32, DEQ, pos);
      Atomics.store(i32, ENQ, pos);
    },
  };
  const listen = (type_, fn) => offs.push(t.on(type_, (d) => { if (d && d.id === id) fn(d); }));
  listen("lw:mq:join", (d) => { w.joins.push({ ...d }); if (autoHello) w.hello(); });
  listen("lw:mq:gen", (d) => {
    if (d.k !== k) return;
    w.gens.push({ ...d });
    w.gen = d; w.sab = d.sab; w.wid = d.w;
    w.i32 = new Int32Array(d.sab);
    w.f64 = new Float64Array(d.sab);
  });
  listen("lw:mq:end", (d) => { if (d.k === k) w.ends.push({ ...d }); });
  return w;
}

// --- the cutter ---------------------------------------------------------------
// mpmc() on shared memory and the worker's end, built from the TEXT of a Worker.js with a cut point at every call
// (own functions, built-ins, Atomics, new), at the entry of every block-bodied arrow function and at every loop's
// back edge. It only rewrites text. At the stack limit each of these can throw before it did anything.

const KEYWORDS = new Set(["if", "for", "while", "switch", "catch", "return", "typeof", "function", "throw", "in",
  "of", "void"]);
// The end of the string literal that starts at s[i].
const quoted = (s, i) => { let j = i + 1; while (s[j] !== s[i]) { if (s[j] === "\\") j++; j++; } return j + 1; };
const isQuote = (c) => c === '"' || c === "'" || c === "`";

function uncomment(s) {
  let out = "";
  for (let i = 0; i < s.length;) {
    if (isQuote(s[i])) { const j = quoted(s, i); out += s.slice(i, j); i = j; }
    else if (s.startsWith("//", i)) { while (i < s.length && s[i] !== "\n") i++; }
    else if (s.startsWith("/*", i)) {
      const e = s.indexOf("*/", i) + 2;
      out += s.slice(i, e).replace(/[^\n]/g, "");     // the line numbers stay
      i = e;
    } else out += s[i++];
  }
  return out;
}

// A point at the back edge: for (a; b; u) gets u, __p(), and while (c) becomes for (; c; __p()).
function backEdges(s, line0, seen) {
  let out = "", i = 0;
  for (;;) {
    const re = /\b(for|while) \(/g;
    re.lastIndex = i;
    const m = re.exec(s);
    if (!m) return out + s.slice(i);
    out += s.slice(i, m.index);
    const open = m.index + m[0].length, semi = [];
    let depth = 1, j = open;
    for (; depth > 0; j++) {
      if ("([{".includes(s[j])) depth++;
      else if (")]}".includes(s[j])) depth--;
      else if (s[j] === ";" && depth === 1) semi.push(j);
    }
    const line = line0 + s.slice(0, m.index).split("\n").length - 1, p = "__p('" + line + " loop')";
    seen.loop++;
    if (m[1] === "while") out += "for (; " + s.slice(open, j - 1) + "; " + p + ")";
    else {
      if (semi.length !== 2) throw new Error("cutter: for at line " + line);
      const u = s.slice(semi[1] + 1, j - 1).trim();
      out += "for (" + s.slice(open, semi[1] + 1) + " " + (u ? u + ", " : "") + p + ")";
    }
    i = j;
  }
}

// A point in front of every call and at the entry of every "=> {".
function callPoints(s, line0, seen) {
  let out = "", line = line0;
  for (let i = 0; i < s.length;) {
    const c = s[i];
    if (c === "\n") line++;
    if (isQuote(c)) { const j = quoted(s, i); out += s.slice(i, j); i = j; continue; }
    if (s.startsWith("=> {", i)) { out += "=> { __p('" + line + " entry');"; i += 4; seen.entry++; continue; }
    if (/[0-9]/.test(c)) { const w = /^[\w.]+/.exec(s.slice(i, i + 40))[0]; out += w; i += w.length; continue; }
    if (!/[A-Za-z_$]/.test(c)) { out += c; i++; continue; }
    const w = /^[\w$]+/.exec(s.slice(i, i + 80))[0], prev = out.trimEnd();
    const before = (/([A-Za-z_$]+)$/.exec(prev) || [])[1];
    if (s[i + w.length] === "(" && !KEYWORDS.has(w) && w !== "__p" && before !== "function" && before !== "get") {
      seen.call++;
      if (prev.endsWith(".") && !prev.endsWith("...")) out = prev.slice(0, -1) + "[__m('" + w + "'," + line + ")]";
      else out += "(__p('" + line + " " + w + "()'), " + w + ")";
    } else out += w;
    i += w.length;
  }
  return out;
}

/**
 * { mpmc, make, X, seen }. X.on = true, then X.at = k: the k-th point passed throws RangeError; X.run = m: so do
 * the m - 1 points after it. X.n counts the points passed, X.fired the throws, X.where names the first, X.hits all of them. X.side
 * ("main" / "worker") limits the points to one end, X.only (a function of the
 * point's "line what") to the points it says yes to. seen: the points put into the text, by kind.
 */
export function cutter(text) {
  const X = { on: false, n: 0, at: -1, run: 1, fired: 0, where: "", hits: [], side: null, only: null };
  const seen = { call: 0, entry: 0, loop: 0 };
  const point = (what, side) => {
    if (!X.on || (X.side !== null && X.side !== side) || (X.only !== null && !X.only(what))) return;
    X.n++;
    if (X.at > 0 && X.n >= X.at && X.n < X.at + X.run) {
      if (X.fired++ === 0) X.where = what;
      X.hits.push(what);
      throw new RangeError("cut " + what);
    }
  };
  const cut = (head, points) => {
    const a = text.indexOf("\n" + head) + 1;
    if (a === 0) throw new Error("cutter: no " + head);
    const z = text.indexOf("\n}\n", a) + 3, line0 = text.slice(0, a).split("\n").length;
    const s = uncomment(text.slice(a, z)).replace(/^export /, "");
    return "\n" + (points ? callPoints(backEdges(s, line0, seen), line0, seen) : s);
  };
  const hooks = (side) => [(what) => point(what, side), (m, line) => { point(line + " ." + m + "()", side); return m; }];
  const shape = cut("function mpmcShape(", false);
  const make = new Function("__p", "__m", shape + cut("function makeMpmcWorker(", true) +
    "return function (ctx, layout, options) { return makeMpmcWorker(ctx, layout, options, mpmcShape); };")(...hooks("worker"));
  const mpmc = new Function("__p", "__m", "class WorkerHandle {}\n" + shape + cut("function hush(e, errs)", true) +
    cut("function mpmcCheck(", true) + cut("function mpmcRegistry(", true) + cut("function mpmcTransfer(", true) +
    cut("export function mpmc(", true) + "return mpmc;")(...hooks("main"));
  return { mpmc, make, X, seen };
}
