// test/tools/mq-model.mjs -- the design of mpmc() as a small model, walked in every order.
//
//   node test/tools/mq-model.mjs                       the table: self-check, presets, broken variants
//                                --long                also the presets that take over a few seconds
//                                --hw                  the presets with a handler that writes into its view
//                                --only <preset> [variant]   one row, pinned or not (with --hw: that handler)
//                                --trace               print the steps that lead to each fault
// Exit 0: every row is as pinned. 1: a row is not (a row with no pin: it FAILs or stops at the
// limit), or the self-check failed. 2: usage, an unknown preset or variant included.
// `npm run model` runs the table, then that of mq-model-fallback.mjs. No test does.
//
// WHAT IT IS. A breadth-first walk over all states of a few workers, slots and jobs. What can go
// wrong comes at each of these points: terminate() whenever main is idle; the end of a thread between
// any two steps; a throw, unwatch() and dispose() of a worker in its event loop (the last two while
// another one watches); drain() by hand beside a wait. Equal states are merged, workers that differ
// only in their number too. A row says:
//   race     a plain access of the shared memory that no Atomics pair orders with a conflicting one
//   payload  a handler reads a slot that was given to somebody else, or to nobody
//   twice    a job is settled twice
//   limit    a job is issued again more than maxReissues times after its worker was terminated
//   early    a job is given up before that, or though nobody had claimed it, or though its worker was
//            not terminated (it left, or it lives). An OWNER of 0 counts as the lost worker's: a job
//            that a live worker has only just claimed can be given up, and that is no fault
//   asleep   all is quiet, a job is in the ring, and a watching worker with a free place sleeps
//   stuck    a state from which no order leads to the end (every job settled, no slot and no place
//            taken) although a worker is left. It is "no way there", not "it always gets there".
// The rules are those of the design: job table, OWNER, finished mark, kept / taken back / issued
// again, baton. Each broken variant changes one of them and must FAIL with the kind pinned for it.
// Two changes turned out harmless (leftDoneMarks, runTwice): these must PASS.
//
// WHAT IT DOES NOT SHOW. It is a MODEL, not the text of Worker.js: a slip in the text is invisible
// here. The real text is walked by test/torture/mq-orders.mjs. Nothing weaker than sequential
// consistency is walked; "no race" is what makes that enough, within these rows. The fallback
// without shared memory has a model of its own, mq-model-fallback.mjs.
// No verdict sees these rules; without them only pinned numbers of states move:
//   - How often a job runs. A second run is allowed, so it is no fault, and nothing here shows that
//     OWNER and the mark that a recovery carries over save one. (With maxReissues a job whose mark is
//     not carried over can be given up while its worker lives: that is "early".)
//   - That a worker claims nothing more after it left.
//   - That a job which was given up is not issued again after a leave.
//   - That main records rightly what it took back, and whether it terminated a worker or heard that
//     it left: the check of maxReissues reads the same records.
//   - That a baton has to bump EPOCH before it notifies.
//
// WHERE IT DIFFERS FROM THE ENGINE, on purpose:
//   - Ring steps are fused: a claim is look + CAS + ticket + release, a push is slot + ticket +
//     publish, a bump is one step. So a lost CAS, a lost bump, a push that finds its cell still in
//     use (FULL), positions and their wrap are not here. A push that has no slot is not offered.
//   - After a recovery main puts the jobs into the new ring one by one, lowest job first, while
//     the workers run. The engine fills the ring before it posts the memory, taken-back jobs first,
//     with plain stores that only the message publishes. The order of the jobs is not checked.
//   - The seal has no STATE word and no notify: a worker may go to sleep on the sealed memory, and
//     the message with the new one ends that wait. A late wake of the old memory is not walked.
//   - One loss, one recovery. No recovery that fails or is owed, no `no`, no throwing join(), no
//     hello / join order, no dispose() of main, no pass budget, no ticket that comes round again.
//   - Whatever a lost worker has sent can be read at any time later, or never. The engine leaves the
//     lane of a dead worker to the caller; the model does not say when he reads it.
//   - Every handler goes on in the event loop, as if onJob had returned true. A job that is over, that
//     throws, or that calls unwatch() or dispose() inside onJob, in the middle of a pass, is not walked
//     (but for a redelivery that throws again, in the presets with `queued`).
//   - A wake that finds a job to deliver again is handed on before that job in the engine. Here it is
//     handed on later, and only if that job throws again or no place is free. No handler here keeps its
//     thread, so the time in which another worker sleeps beside a job for that long is not seen.
//   - A handler sends one result, then ends; it can throw before the result, not after it.
//   - Main takes the lowest free slot (the engine: first in, first out), so slots come back sooner.
//   - A job that was given up is copied into the new table too (the engine leaves it out).
//
// THE CLOCKS. Per generation two kinds of plain memory: the payload of a slot (LENGTH included) and
// the ticket of a cell. For the last write of each, and each thread's last read since, the state
// holds the set of those who know of it: threads, and Atomics words that carry the knowledge on. An
// Atomics load takes over what the word knows, a store replaces it. An access by a thread that does
// not know of a conflicting one is a race.
// Edges that exist and are left out, so that more is reported and not less: DEQ, ENQ, EPOCH,
// WAITERS, a look at a cell that claims nothing, settle()'s look at OWNER when there is no mark,
// notify, terminate(), and every message, results included; and across generations: a word tells what
// was done to the memory of its own generation only. First fill of a ring: not a location.

const LIMIT = 16e6;                         // states of a row; over it the row is not finished

// jobs / slots (= cells) / workers / inflight; spare: workers that join after the first recovery.
// The others say how often something may happen in one run: kills (terminate() or a thread that ends
// by itself), leaves, unwatches, drains (by hand, while asleep), throws. maxReissues -1: no limit.
// queued: watch() queues its pass as an event of its own, and a redelivery may throw again.
const DEFAULTS = {
  jobs: 2, slots: 2, workers: 2, inflight: 2, spare: 0,
  kills: 0, leaves: 0, unwatches: 0, drains: 0, throws: 0, maxReissues: -1, queued: 0,
};
const PRESETS = {
  // no loss
  one: { jobs: 3, inflight: 1 },
  two: { jobs: 3 },
  // a worker is terminated, or its thread ends
  onek: { jobs: 3, inflight: 1, kills: 1 },
  twok: { kills: 1 },
  twokb: { jobs: 3, kills: 1 },
  reuse1: { slots: 1, workers: 3, inflight: 1, kills: 1 },
  reuse2: { slots: 1, workers: 3, inflight: 1, kills: 2 },
  two2: { jobs: 1, slots: 1, workers: 3, kills: 2 },
  two2r: { workers: 1, spare: 1, kills: 2 },
  slot2: { slots: 1, kills: 1 },
  slot3: { slots: 1, workers: 3, kills: 1 },
  // a worker leaves
  leave: { leaves: 1 },
  leaveb: { jobs: 3, leaves: 1 },
  leave1: { jobs: 3, inflight: 1, leaves: 1 },
  leavek: { jobs: 1, slots: 1, workers: 3, leaves: 1, kills: 1 },
  leavek2: { workers: 3, inflight: 1, leaves: 1, kills: 1 },
  // drain() by hand beside a wait, unwatch() while asleep
  drain: { jobs: 3, slots: 3, inflight: 1, drains: 1 },
  drain2: { jobs: 3, slots: 3, drains: 1 },
  unw: { unwatches: 1 },
  unw3: { workers: 3, unwatches: 1, inflight: 1 },
  unwk: { jobs: 1, slots: 1, workers: 3, unwatches: 1, kills: 1 },
  unwd: { jobs: 3, unwatches: 1, drains: 1, inflight: 1 },
  // maxReissues
  give0: { kills: 1, inflight: 1, maxReissues: 0 },
  give0b: { kills: 2, inflight: 1, workers: 1, spare: 1, maxReissues: 0 },
  give1: { jobs: 1, slots: 1, workers: 3, inflight: 1, kills: 2, maxReissues: 1 },
  give1r: { slots: 1, workers: 1, spare: 1, inflight: 1, kills: 2, maxReissues: 1 },
  givel: { slots: 1, workers: 3, inflight: 1, kills: 1, leaves: 1, maxReissues: 0 },
  // onJob throws
  thr: { throws: 1 },
  thrleave: { throws: 1, leaves: 1 },
  thrk: { throws: 1, kills: 1 },
  syn: { throws: 2, queued: 1 },
  syn1: { inflight: 1, throws: 2, queued: 1 },
  syn3: { jobs: 3, throws: 2, queued: 1 },
};

// What each variant does instead of the design. The first group breaks the order of the steps, the
// second only the order of the memory (r...: seen by the clocks), the third turned out harmless.
const VARIANTS = {
  markNewest: "done() marks the newest memory, not the one of the last claim of that ticket",
  markFirst: "a ticket claimed again keeps its mark on the first memory",
  twoPlaces: "a ticket claimed again takes a second place",
  freeAtSettle: "settle() frees the slot without waiting for the mark",
  noDedupe: "settle() takes the second result too",
  unknownKept: "an OWNER of 0 is taken for a live worker",
  doneNoPull: "done() frees a place and does not pull",
  fullNoBaton: "a wake that finds all places taken is not passed on",
  ghostSilent: "a wake that comes after unwatch() is not passed on",
  leaveSilent: "main does not recover after a leave",
  leaveMarks: "a leaver marks the jobs that still run",
  thrownNotKept: "a job whose handler threw is dropped",
  noRewatch: "watch() is refused while an old wait is outstanding",
  keyBySlot: "held jobs are found by slot, not by ticket",
  markFwdWait: "settle() waits for the mark of a kept job, too",
  givenReissued: "a later recovery issues a job that was given up",
  leaveCounts: "a leave counts against maxReissues",
  markNotKept: "a recovery takes a job with a finished mark for lost",
  givenEarly: "a job is given up one loss too early",
  takenCounts: "a job that main takes back unclaimed counts against maxReissues",
  givenSilent: "a job that was given up is not reported",
  givenHeld: "settle() waits for the mark of a job that was given up",
  throwNoBaton: "a wake whose redelivery throws again is not passed on",
  rPubFirst: "the payload is written after the ticket is published",
  rTicLate: "the ticket is written after the cell is published",
  rRelFirst: "a claim releases the cell before it reads the ticket",
  rMarkEarly: "the mark is written before the last use of the view",
  rMarkPlain: "the mark is a plain store",
  rSealWrite: "main writes into the old job table after the seal",
  rCopyOld: "a job goes to the new memory from the old one, not from the private table",
  rNoOwnerJoin: "main reads the mark with a plain load before it uses the slot again",
  leftDoneMarks: "a leaver marks a job when it ends (harmless: nobody reads that mark)",
  runTwice: "a ticket claimed again while held runs a second time (harmless, a wasted run)",
};

// Pinned: preset -> states, all of them PASS: [the handler only reads its view, it writes into it].
const PINS = {
  one: [22502, 23103], two: [88257, 94230], onek: [388964, 635311], twok: [645263, 1228680],
  twokb: [5423552, 12429988], reuse1: [124460, 176334], reuse2: [653545, 1106946], two2: [728687, 1025469],
  two2r: [1847297, 6156964], slot2: [19684, 24141], slot3: [284549, 383326], leave: [767427, 948114],
  leaveb: [6665469, 9758795], leave1: [728173, 842453], leavek: [2223820, 2705490], drain: [164634, 186562],
  drain2: [954280, 1027636], unw: [61551, 62431], unw3: [204907, 204907], unwk: [412052, 573634],
  unwd: [296324, 303011], give0: [47100, 59791], give0b: [24306, 37748], give1: [196906, 299523],
  give1r: [10126, 16769], givel: [2099034, 2687696], thr: [36317, 39407], thrleave: [2096515, 2888781],
  thrk: [1882293, 4269005], syn: [76708, 85954], syn1: [23533, 24917], syn3: [514354, 605626],
};
// Over about 3 s each: only with --long. givel is the only preset in which a leave meets maxReissues;
// without --long the check of that rule is shown by the variant leaveCounts alone.
const LONG = ["twokb", "two2r", "leaveb", "leavek", "givel", "thrleave", "thrk"];
// Not finished and not claimed (no fault in 25,000,000 states): only with --only, up to LIMIT.
const OPEN = ["leavek2"];
// Pinned: variant, a cheap preset that shows it, the kind of fault ("": PASS), the states walked until
// then, and "writes" where only a handler that writes shows it.
const BROKEN = [
  ["markNewest", "slot2", "payload", 9853],
  ["markFirst", "slot2", "stuck", 19684],
  ["twoPlaces", "slot2", "stuck", 19814],
  ["freeAtSettle", "give1r", "race", 130],
  ["noDedupe", "give0b", "twice", 908],
  ["unknownKept", "give1r", "stuck", 9733],
  ["doneNoPull", "one", "stuck", 983],
  ["fullNoBaton", "drain", "asleep", 79318],
  ["ghostSilent", "leave", "asleep", 4561],
  ["leaveSilent", "leave", "stuck", 35153],
  ["leaveMarks", "leave1", "payload", 349],
  ["thrownNotKept", "syn1", "stuck", 12960],
  ["noRewatch", "thr", "stuck", 27409],
  ["keyBySlot", "slot2", "stuck", 19617],
  ["markFwdWait", "give1r", "stuck", 10076],
  ["givenReissued", "give0b", "limit", 672],
  ["leaveCounts", "givel", "early", 1213],
  ["takenCounts", "give0", "early", 171],
  ["markNotKept", "give0", "early", 1236],
  ["givenEarly", "give1r", "early", 64],
  ["givenSilent", "give0b", "stuck", 15977],
  ["givenHeld", "give0b", "stuck", 23032],
  ["throwNoBaton", "syn", "asleep", 16995],
  ["rPubFirst", "one", "race", 11],
  ["rTicLate", "one", "race", 4],
  ["rRelFirst", "one", "race", 605],
  ["rMarkEarly", "give1r", "race", 177],
  ["rMarkPlain", "give1r", "race", 177],
  ["rSealWrite", "give1r", "race", 161],
  ["rCopyOld", "give1r", "race", 303, "writes"],
  ["rNoOwnerJoin", "give1r", "race", 236],
  // Harmless. Their state counts are not those of the design, so the variant did act.
  ["leftDoneMarks", "leave1", "", 718498],
  ["runTwice", "slot2", "", 20342],
];

// --- the clocks ---------------------------------------------------------------
// Sets are bit masks: bit 0 main, 1 + i worker i, then one bit per word that carries knowledge (the
// seq of a cell, the OWNER of a slot), last LATE: "it happened, and nobody who is left knows of it".
// Places: 0 .. slots - 1 the payloads, slots .. 2 * slots - 1 the tickets. They lie in the state
// array n at X (the base of a generation) + KW: one set per place, the last write; at + KR: per
// place one set per thread, main first, its last read since that write. 0: there was none.
const clockWords = (workers, slots) => 2 * slots * (workers + 2);
function makeClocks(n, workers, slots, KW, handlerWrites) {
  const threads = workers + 1, places = 2 * slots, KR = KW + places, END = KR + places * threads;
  const LATE = 1 << (threads + 2 * slots);
  const c = {
    race: "", checked: 0,
    cell: (i) => 1 << (threads + i),
    owner: (slot) => 1 << (threads + slots + slot),
    // Atomics.load / the load half of a CAS: thread t learns what the word knows.
    load(X, t, word) { const me = 1 << (t + 1); for (let x = X + KW; x < X + END; x++) if (n[x] & word) n[x] |= me; },
    // Atomics.store: the word knows what t knows, and nothing else any more.
    store(X, t, word) { const me = 1 << (t + 1); for (let x = X + KW; x < X + END; x++) if (n[x] & me) n[x] |= word; else n[x] &= ~word; },
    read(X, t, place) {
      const me = 1 << (t + 1), w = n[X + KW + place];
      c.checked++;
      if (w !== 0 && !(w & me)) c.clash(t, "reads", place, "its last write");
      // Main's read of a ticket is not kept: only main writes tickets.
      if (t >= 0 || place < slots) n[X + KR + place * threads + t + 1] = me;
    },
    write(X, t, place) {
      const me = 1 << (t + 1), w = n[X + KW + place];
      c.checked++;
      if (w !== 0 && !(w & me)) c.clash(t, "writes", place, "its last write");
      for (let r = 0; r < threads; r++) {
        const x = X + KR + place * threads + r, q = n[x];
        if (q !== 0 && !(q & me)) c.clash(t, "writes", place, "a read by " + name(r - 1));
        n[x] = 0;
      }
      n[X + KW + place] = me;
    },
    clash(t, does, place, what) {
      const which = place < slots ? "payload of slot " + place : "ticket of cell " + (place - slots);
      if (c.race === "") c.race = `race: ${name(t)} ${does} the ${which}, unordered with ${what}`;
    },
    // Fewer states, and no race lost. dead: the threads that access nothing any more. They need not know
    // anything, but what they did stays (LATE). While handlers only read, main is the only writer: a
    // read that main knows of cannot race any more, nor can one of an old memory.
    reduce(X, old, dead) {
      for (let x = X + KW; x < X + END; x++) {
        const m = n[x];
        if (m === 0) continue;
        if (x >= X + KR && !handlerWrites && (old || (m & 1) !== 0)) n[x] = 0;
        else if ((m & dead) !== 0) n[x] = (m & ~dead) || LATE;
      }
    },
    // The workers got new numbers: to[i] is the new number of worker i.
    renumber(X, to) {
      const col = c.col;
      for (let x = X + KW; x < X + END; x++) {
        const m = n[x];
        if (m === 0) continue;
        let r = m;
        for (let i = 0; i < workers; i++) r &= ~(2 << i);
        for (let i = 0; i < workers; i++) if (m & (2 << i)) r |= 2 << to[i];
        n[x] = r;
      }
      for (let place = 0; place < places; place++) {
        const at = X + KR + place * threads + 1;
        for (let i = 0; i < workers; i++) col[to[i]] = n[at + i];
        for (let i = 0; i < workers; i++) n[at + i] = col[i];
      }
    },
    col: new Int32Array(workers),
  };
  return c;
}
const name = (t) => t < 0 ? "main" : "W" + t;

// --- the model ----------------------------------------------------------------
// What main does next. IDLE: anything. PUT_*: the three steps after a publish. R_*: a recovery.
const IDLE = 0, PUT_LOOK = 1, PUT_BUMP = 2, PUT_NOTIFY = 3, R_TAKE = 4, R_CLASS = 5, R_NEW = 6;
// What a worker does next. EV: in its event loop, handlers may run. BATON_*: hands a wake on.
const EV = 0, PULL = 1, OWN = 2, ARM = 3, SNAP = 4, RELOOK = 5, WAIT = 6, BATON_LOOK = 7, BATON_BUMP = 8, BATON_NOTIFY = 9;
// A place (4 words): ticket + 1 (0: free), the generation whose memory it reads, the one that takes
// its mark, and how far the job is. LEAKED: only in the variant twoPlaces.
const VIEW = 1, MARK = 2, PHASE = 3, RUNS = 1, SENT = 2, THREW = 3, LEAKED = 9;
const DONE = 8;                             // OWNER: worker + 1, + DONE when it is the finished mark
const JUNK = 15;                            // the payload of a slot that belongs to nobody

class Found { constructor(fault, last) { this.fault = fault; this.last = last; } }

// Walks one row. { verdict: PASS | FAIL | LIMIT, kind, text, states, edges, checked, again, gens, trace }
function explore(presetName, variant, handlerWrites) {
  const cfg = { ...DEFAULTS, ...PRESETS[presetName] };
  const NJ = cfg.jobs, K = cfg.slots, IF = cfg.inflight, W = cfg.workers + cfg.spare, NG = cfg.kills + cfg.leaves + 1;
  const QUEUED = cfg.queued === 1, ALL = (1 << NJ) - 1;

  // --- the layout of a state: small integers, one after the other. "bits": one bit per job.
  let size = 0;
  const word = (count = 1) => { const at = size; size += count; return at; };
  const CUR = word();                       // the generation in use
  const MAIN = word();                      // what main does next
  const LOST = word();                      // a recovery: the worker it is for
  const TAKEN = word();                     //   bits: taken back out of the ring
  const NEXT = word();                      //   the job to classify next
  const AGAIN = word();                     // bits: main still has to put it into the ring
  const PUSHED = word(), SETTLED = word();  // how many are pushed; bits: settled
  const KILLS = word(), LEAVES = word(), UNWS = word(), DRAINS = word(), THROWS = word();
  const HELD = word();                      // bits: settled, the slot waits for its mark
  const INRING = word();                    // bits: it was put into the ring of this generation
  const GIVEN = word();                     // bits: given up
  const SLOT = word(NJ);                    // its slot + 1 while main holds it, else 0
  const SLOTOF = word(NJ);                  // the same, never cleared: what the ticket says
  const KEEP = word(NJ);                    // a recovery: the OWNER to carry over
  const SPENT = word(NJ);                   // re-issues counted against maxReissues
  const COUNT = word(NJ);                   // the same, counted by the check alone: no rule reads it
  const WAITERS = 0, EPOCH = 1, RING = 2, PAY = RING + NJ, OWNER = PAY + K, HEAD = OWNER + K, KW = HEAD + 1;
  const GS = KW + clockWords(W, K), GENS = word(GS * NG);
  const RUN = 0;                            // 0 not here yet, 1 runs, 2 dead
  const KNOWN = 1;                          // main knows that it is lost: 1 terminated or ended, 2 left
  const PC = 2, GEN = 3;                    // what it does next; the generation it works on
  const TICKET = 4, SEEN = 5;               // claimed, OWNER not stored yet; EPOCH as read before the second look
  const LANE = 6;                           // bits: results that main has not read
  const MSG = 7;                            // the newest generation that was posted to it
  const SLEEP = 8, SLEEPGEN = 9;            // 0 no wait, 1 asleep, 2 woken and not run yet; the memory of the wait
  const WATCH = 10, LEFT = 11, DEBT = 12;   // DEBT (queued only): this pass comes from a wake
  const PLACES = 13, WS = PLACES + 4 * IF, WORKERS = word(WS * W);
  const gen = (g) => GENS + GS * g, wk = (i) => WORKERS + WS * i, place = (w, k) => w + PLACES + 4 * k;

  // s: the state that is being expanded. n: the next one, built by one step. Never changed: s.
  const s = new Uint16Array(size), n = new Uint16Array(size);
  const clk = makeClocks(n, W, K, KW, handlerWrites);

  // --- the states seen: their words in blocks, and an open hash table of their numbers
  const BLOCK = 1 << 14, blocks = [];
  let count = 0, room = 1 << 16, table = new Int32Array(room), hashes = new Int32Array(room >> 1);
  let parent = new Int32Array(room >> 1), how = new Int32Array(room >> 1);
  let to = new Int32Array(1 << 18), first = new Int32Array(room >> 1), edges = 0, kept = 0;
  const flags = [];                         // per block: 1 the end is reached, 2 a worker is left
  const labels = [], labelOf = new Map();
  let here = 0, again = 0, gens = 1;
  const grown = (a, len) => { const b = new Int32Array(len); b.set(a); return b; };
  function number(from, label, a, b) {      // the number of state n; a new one is written down
    let h = 0x811c9dc5 | 0;
    for (let x = 0; x < size; x++) { h = Math.imul(h ^ n[x], 0x9e3779b1); h ^= h >>> 15; }
    let at = h & (room - 1);
    for (; table[at] !== 0; at = (at + 1) & (room - 1)) {
      const id = table[at] - 1;
      if (hashes[id] !== h) continue;
      const block = blocks[id >> 14], o = (id & (BLOCK - 1)) * size;
      let x = 0;
      while (x < size && block[o + x] === n[x]) x++;
      if (x === size) return id;
    }
    const id = count++;
    if (id >= LIMIT) throw new Found("open: more than " + LIMIT + " states", null);
    if ((id & (BLOCK - 1)) === 0) { blocks.push(new Uint16Array(BLOCK * size)); flags.push(new Uint8Array(BLOCK)); }
    blocks[id >> 14].set(n, (id & (BLOCK - 1)) * size);
    let l = labelOf.get(label);
    if (l === undefined) { l = labels.length; labels.push(label); labelOf.set(label, l); }
    table[at] = id + 1; hashes[id] = h; parent[id] = from; how[id] = l | a << 8 | b << 16;
    if (count === room >> 1) {
      room *= 2;
      hashes = grown(hashes, room >> 1); parent = grown(parent, room >> 1); how = grown(how, room >> 1); first = grown(first, room >> 1);
      table = new Int32Array(room);
      for (let i = 0; i < count; i++) { let k = hashes[i] & (room - 1); while (table[k] !== 0) k = (k + 1) & (room - 1); table[k] = i + 1; }
    }
    return id;
  }
  const text = (label, a, b) => label.replace("$", a).replace("#", b);

  // --- one step: fork(), change n, commit(). In a label $ is a, # is b.
  function fork() { n.set(s); clk.race = ""; }
  // harm: the step is somebody's death. The walk takes it, but the way to the end must not need it.
  function commit(label, a = 0, b = 0, fault = "", harm = false) {
    const bad = clk.race || fault;
    if (bad !== "") throw new Found(bad, text(label, a, b));
    if (n[CUR] >= gens) gens = n[CUR] + 1;
    normalize();
    edges++;
    const id = number(here, label, a, b);
    if (harm) return;
    if (kept === to.length) to = grown(to, kept * 2);
    to[kept++] = id;
  }

  // --- small questions. a: s or n
  const bit = (set, t) => (set >> t & 1) === 1;
  const queued = (a, X) => { let q = 0; while (q < NJ && a[X + RING + q] !== 0) q++; return q; };
  const taken = (a, w) => { let c = 0; for (let k = 0; k < IF; k++) if (a[place(w, k)] !== 0) c++; return c; };
  const thrown = (w) => { for (let k = 0; k < IF; k++) if (s[place(w, k) + PHASE] === THREW) return true; return false; };
  // Somebody else goes on watching: only then may this one stop, or no job would ever be taken.
  const others = (i) => {
    for (let j = 0; j < W; j++) { const w = wk(j); if (j !== i && s[w + RUN] === 1 && !s[w + KNOWN] && !s[w + LEFT] && s[w + WATCH]) return true; }
    return false;
  };

  // --- the ring, on n. t: the thread, -1 main
  function put(X, job) {
    const cell = (n[X + HEAD] + queued(n, X)) % K, seq = clk.cell(cell);
    clk.load(X, -1, seq);
    if (variant !== "rTicLate") clk.write(X, -1, K + cell);
    clk.store(X, -1, seq);
    if (variant === "rTicLate") clk.write(X, -1, K + cell);
    n[X + RING + queued(n, X)] = job + 1;
    n[INRING] |= 1 << job;
  }
  function take(X, t) {
    const cell = n[X + HEAD], seq = clk.cell(cell), job = n[X + RING] - 1;
    clk.load(X, t, seq);
    if (variant === "rRelFirst") clk.store(X, t, seq);
    clk.read(X, t, K + cell);
    if (variant !== "rRelFirst") clk.store(X, t, seq);
    n[X + HEAD] = (cell + 1) % K;
    for (let q = 0; q < NJ; q++) n[X + RING + q] = q + 1 < NJ ? n[X + RING + q + 1] : 0;
    return job;
  }
  // Atomics.notify(EPOCH, 1): one step per sleeper it can wake. by: main (-1) or the worker that hands on.
  function notifyOne(g, by) {
    let any = false;
    for (let j = 0; j < W; j++) {
      const w = wk(j);
      if (s[w + RUN] !== 1 || s[w + SLEEP] !== 1 || s[w + SLEEPGEN] !== g) continue;
      any = true;
      fork(); n[w + SLEEP] = 2; notified(by);
      commit(by < 0 ? "main wakes W$" : "W# hands the wake on to W$", j, by < 0 ? 0 : by);
    }
    if (any) return;
    fork(); notified(by);
    commit(by < 0 ? "main wakes nobody" : "W# hands the wake on to nobody", 0, by < 0 ? 0 : by);
  }
  function notified(by) { if (by < 0) n[MAIN] = IDLE; else n[wk(by) + PC] = EV; }

  // --- main
  // The slot of a job is free again. sealed: by a recovery, which writes nothing into the old table.
  function free(t, sealed) {
    const k = n[SLOT + t] - 1, X = gen(n[CUR]);
    n[HELD] &= ~(1 << t); n[INRING] &= ~(1 << t); n[SLOT + t] = 0;
    if (!sealed) { n[X + PAY + k] = JUNK; n[X + OWNER + k] = 0; }
  }
  // Returns a fault, or "". The rule: a job that is settled is left alone. Behind it the check.
  // A slot whose ticket is in this ring waits for the finished mark.
  function settle(t) {
    if (bit(n[SETTLED], t) && variant !== "noDedupe") return "";
    if (bit(n[SETTLED], t)) return "twice: job " + t + " is settled again";
    n[SETTLED] |= 1 << t; n[AGAIN] &= ~(1 << t); n[GIVEN] &= ~(1 << t); n[SPENT + t] = 0; n[COUNT + t] = 0;
    if (variant !== "freeAtSettle") {
      const X = gen(n[CUR]), k = n[SLOT + t] - 1, mine = bit(n[INRING], t);
      if ((mine || variant === "markFwdWait") && n[X + OWNER + k] <= DONE) { n[HELD] |= 1 << t; return ""; }
      if (mine) clk.load(X, -1, clk.owner(k));
    }
    free(t, false);
    return "";
  }
  function lose(i, known) { n[wk(i) + KNOWN] = known; n[LOST] = i; n[TAKEN] = 0; n[MAIN] = R_TAKE; }
  // A recovery finds no worker for job j: into the ring again, or given up. Only a terminate() counts.
  function reissue(j) {
    if (cfg.maxReissues >= 0 && (s[wk(s[LOST]) + KNOWN] === 1 || variant === "leaveCounts")) {
      const anyway = variant === "givenReissued" && bit(s[GIVEN], j);
      if (s[SPENT + j] + (variant === "givenEarly" ? 1 : 0) >= cfg.maxReissues && !anyway) { n[GIVEN] |= 1 << j; return; }
      n[SPENT + j]++;
    }
    n[AGAIN] |= 1 << j;
  }
  // The check of maxReissues, from what happened to job j in this step. own: its OWNER then.
  function limitFault(j, own) {
    const most = cfg.maxReissues;
    if (most < 0) return "";
    const killed = s[wk(own === 0 ? s[LOST] : (own & 7) - 1) + KNOWN] === 1, counts = killed && !bit(s[TAKEN], j);
    if (counts && bit(n[AGAIN], j) && ++n[COUNT + j] > most) return `limit: job ${j} is issued again, ${n[COUNT + j]} of ${most} times`;
    if (!bit(n[GIVEN], j) || bit(s[GIVEN], j) || (counts && n[COUNT + j] >= most)) return "";
    return `early: job ${j} is given up ${counts ? `after ${n[COUNT + j]} of ${most} times` : killed ? "though nobody had claimed it" : "though its worker was not terminated"}`;
  }

  function stepMain() {
    const X = gen(s[CUR]);
    switch (s[MAIN]) {
      case IDLE: mainIdle(X); return;
      // Published first, then the look at WAITERS; a worker does it the other way round.
      case PUT_LOOK: fork(); n[MAIN] = s[X + WAITERS] ? PUT_BUMP : IDLE; commit("main sees $ waiters", s[X + WAITERS]); return;
      case PUT_BUMP: fork(); n[X + EPOCH]++; n[MAIN] = PUT_NOTIFY; commit("main bumps EPOCH"); return;
      case PUT_NOTIFY: notifyOne(s[CUR], -1); return;
      case R_TAKE:
        fork();
        if (queued(s, X)) { const t = take(X, -1); n[TAKEN] |= 1 << t; commit("recovery: takes job # back", 0, t); }
        else { n[MAIN] = R_CLASS; n[NEXT] = 0; commit("recovery: the old ring is empty"); }
        return;
      case R_CLASS: classify(X); return;
      case R_NEW: newGeneration(X);
    }
  }

  function mainIdle(X) {
    if (s[AGAIN]) {
      let t = 0;
      while (!bit(s[AGAIN], t)) t++;
      fork(); n[AGAIN] &= ~(1 << t); put(X, t); n[MAIN] = PUT_LOOK;
      commit("main puts job # into the ring again", 0, t);
    } else if (s[PUSHED] < NJ) {
      let k = 0;
      for (; k < K; k++) { let used = false; for (let t = 0; t < NJ; t++) if (s[SLOT + t] === k + 1) used = true; if (!used) break; }
      if (k < K) push(X, s[PUSHED], k);
    }
    for (let t = 0; t < NJ; t++) {
      const k = s[SLOT + t] - 1;
      if (!bit(s[HELD], t) || s[X + OWNER + k] <= DONE) continue;
      fork(); if (variant !== "rNoOwnerJoin") clk.load(X, -1, clk.owner(k)); free(t, false);
      commit("main finds the mark of job #", 0, t);
    }
    for (let i = 0; i < W; i++) {
      const w = wk(i);
      // The lane outlives its worker: a result that was sent can be read at any time later.
      for (let t = 0; t < NJ; t++) if (bit(s[w + LANE], t)) {
        fork(); n[w + LANE] &= ~(1 << t); const fault = settle(t);
        commit("main reads the result of job # from W$", i, t, fault);
      }
      if (s[w + KNOWN] || s[w + RUN] === 0) continue;
      if (s[w + RUN] === 2) { fork(); lose(i, 1); commit("main hears that W$ has ended", i); continue; }
      if (s[KILLS] < cfg.kills) { fork(); n[KILLS]++; lose(i, 1); commit("main terminates W$", i, 0, "", true); }
      if (s[w + LEFT] && variant !== "leaveSilent") { fork(); lose(i, 2); commit("main hears that W$ has left", i); }
    }
    if (variant !== "givenSilent") for (let t = 0; t < NJ; t++) if (bit(s[GIVEN], t)) {
      fork(); const fault = settle(t); commit("the caller settles job #, which was given up", 0, t, fault);
    }
    for (let i = cfg.workers; i < W; i++) if (s[wk(i) + RUN] === 0 && s[CUR] > 0) {
      const w = wk(i);
      fork(); n[w + RUN] = 1; n[w + WATCH] = 1; n[w + GEN] = n[w + MSG] = s[CUR]; n[w + PC] = PULL;
      commit("W$ joins", i);
    }
  }
  function push(X, t, k) {
    fork();
    n[PUSHED]++; n[SLOT + t] = n[SLOTOF + t] = k + 1; n[X + PAY + k] = t + 1;
    if (variant !== "rPubFirst") clk.write(X, -1, k);
    clk.store(X, -1, clk.owner(k)); n[X + OWNER + k] = 0;
    put(X, t);
    if (variant === "rPubFirst") clk.write(X, -1, k);
    n[MAIN] = PUT_LOOK;
    commit("main pushes job # into slot $", k, t);
  }
  // One job per step: OWNER can change between two of them.
  function classify(X) {
    let j = s[NEXT];
    const skip = (t) => !s[SLOT + t] || bit(s[AGAIN], t) || bit(s[SETTLED], t) || (bit(s[GIVEN], t) && variant !== "givenReissued");
    while (j < NJ && skip(j)) j++;
    fork();
    if (j === NJ) { n[MAIN] = R_NEW; commit("recovery: every job is classified"); return; }
    n[NEXT] = j + 1;
    const k = s[SLOT + j] - 1, own = s[X + OWNER + k], w = wk((own & 7) - 1);
    if (bit(s[TAKEN], j) && variant !== "takenCounts") n[AGAIN] |= 1 << j;
    else {
      clk.load(X, -1, clk.owner(k));
      // A mark counts as its worker's. An OWNER of 0: claimed, and nobody knows by whom.
      if (own === 0) { if (variant !== "unknownKept") reissue(j); }
      else if (s[w + RUN] !== 0 && !s[w + KNOWN] && (own <= DONE || variant !== "markNotKept")) n[KEEP + j] = own;
      else reissue(j);
    }
    commit("recovery: classifies job #", 0, j, limitFault(j, own));
  }
  function newGeneration(X) {
    const g = s[CUR] + 1, Y = gen(g);
    fork();
    for (let t = 0; t < NJ; t++) if (bit(s[HELD], t)) free(t, true);
    n[CUR] = g; n[MAIN] = IDLE; n[TAKEN] = 0;
    n[INRING] = variant === "givenHeld" ? s[GIVEN] : 0;
    for (let k = 0; k < K; k++) n[Y + PAY + k] = JUNK;
    for (let t = 0; t < NJ; t++) {
      const k = n[SLOT + t] - 1;
      if (k >= 0) {
        if (variant === "rCopyOld") clk.read(X, -1, k);
        if (variant === "rSealWrite") clk.write(X, -1, k);
        clk.write(Y, -1, k); n[Y + PAY + k] = t + 1;
        clk.store(Y, -1, clk.owner(k)); n[Y + OWNER + k] = s[KEEP + t];
      }
      n[KEEP + t] = 0;
    }
    for (let i = 0; i < W; i++) if (s[wk(i) + RUN] === 1 && !s[wk(i) + KNOWN]) n[wk(i) + MSG] = g;
    commit("recovery: generation $ is posted", g);
  }

  // --- a worker
  function die(w) {
    for (const x of [PC, TICKET, SEEN, SLEEP, SLEEPGEN, WATCH, GEN, MSG]) n[w + x] = 0;
    for (let x = 0; x < 4 * IF; x++) n[w + PLACES + x] = 0;
  }
  function clear(e) { n[e] = n[e + VIEW] = n[e + MARK] = n[e + PHASE] = 0; }

  function stepWorker(i) {
    const w = wk(i), pc = s[w + PC], Y = gen(s[w + GEN]);
    if (s[w + RUN] !== 1) return;
    // A thread can end between any two steps: by itself, or some time after terminate().
    const told = s[w + KNOWN] === 1;
    if (told || s[KILLS] < cfg.kills) { fork(); if (!told) n[KILLS]++; n[w + RUN] = 2; die(w); commit("W$ ends (at step #)", i, pc, "", !told); }
    switch (pc) {
      case EV: workerEvents(i, w); return;
      case PULL: pull(i, w, Y); return;
      case OWN: own(i, w, Y); return;
      case ARM: fork(); n[Y + WAITERS]++; n[w + PC] = SNAP; commit("W$ adds itself to WAITERS", i); return;
      case SNAP: fork(); n[w + SEEN] = s[Y + EPOCH]; n[w + PC] = RELOOK; commit("W$ reads EPOCH", i); return;
      case RELOOK:
        fork();
        if (queued(s, Y)) { n[Y + WAITERS]--; n[w + PC] = PULL; } else n[w + PC] = WAIT;
        commit("W$ looks at the ring again", i); return;
      case WAIT: {
        const same = s[Y + EPOCH] === s[w + SEEN];
        fork(); n[w + SEEN] = 0;
        if (same) { n[w + SLEEP] = 1; n[w + SLEEPGEN] = s[w + GEN]; n[w + PC] = EV; } else { n[Y + WAITERS]--; n[w + PC] = PULL; }
        commit(same ? "W$ sleeps" : "W$ does not sleep: EPOCH has moved", i); return;
      }
      case BATON_LOOK: fork(); n[w + PC] = s[Y + WAITERS] ? BATON_BUMP : EV; commit("W$ has a wake to hand on, sees # waiters", i, s[Y + WAITERS]); return;
      case BATON_BUMP: fork(); n[Y + EPOCH]++; n[w + PC] = BATON_NOTIFY; commit("W$ bumps EPOCH", i); return;
      case BATON_NOTIFY: notifyOne(s[w + GEN], i);
    }
  }

  // The event loop: messages, wakes, handlers that go on, and what the user's code may call.
  function workerEvents(i, w) {
    const left = s[w + LEFT] === 1, watch = s[w + WATCH] === 1, sleep = s[w + SLEEP];
    if (s[w + MSG] > s[w + GEN]) {
      fork(); n[w + GEN] = s[w + MSG]; n[w + SLEEP] = 0; n[w + SLEEPGEN] = 0; if (watch) n[w + PC] = PULL;
      commit("W$ gets generation #", i, s[w + MSG]);
    }
    if (sleep === 2) {
      fork(); n[gen(s[w + SLEEPGEN]) + WAITERS]--; n[w + SLEEP] = 0; n[w + SLEEPGEN] = 0;
      if (watch && (taken(s, w) < IF || thrown(w))) { n[w + PC] = PULL; if (QUEUED) n[w + DEBT] = 1; }
      else if (variant !== (watch ? "fullNoBaton" : "ghostSilent")) n[w + PC] = BATON_LOOK;
      commit("W$ wakes", i);
    }
    for (let k = 0; k < IF; k++) handler(i, w, place(w, k), left);
    if (!left && watch && sleep && s[DRAINS] < cfg.drains) { fork(); n[DRAINS]++; n[w + PC] = PULL; commit("W$ drains by hand beside its wait", i); }
    if (!left && watch && s[UNWS] < cfg.unwatches && others(i)) { fork(); n[UNWS]++; n[w + WATCH] = 0; commit("W$ stops watching", i); }
    // An old wait cannot be taken back: watch() goes on with it.
    if (!left && !watch && (cfg.throws || cfg.unwatches) && (variant !== "noRewatch" || sleep === 0)) {
      fork(); n[w + WATCH] = 1; if (!QUEUED) n[w + PC] = PULL; commit("W$ watches again", i);
    }
    if (QUEUED && !left && watch && (thrown(w) || sleep === 0)) { fork(); n[w + PC] = PULL; commit("W$ starts the pass it has queued", i); }
    if (!left && !s[w + KNOWN] && s[LEAVES] < cfg.leaves && others(i)) {
      fork(); n[LEAVES]++; n[w + LEFT] = 1; n[w + WATCH] = 0;
      for (let k = 0; k < IF; k++) {
        const e = place(w, k), t = s[e] - 1;
        if (t < 0) continue;
        if (variant === "leaveMarks") mark(i, gen(s[e + MARK]), s[SLOTOF + t] - 1);
        if (s[e + PHASE] === THREW) clear(e);
      }
      commit("W$ leaves", i);
    }
  }
  function mark(i, X, k) { clk.store(X, i, clk.owner(k)); n[X + OWNER + k] = i + 1 + DONE; }

  // One step of the job in place e: it sends its result, or throws, or is over.
  function handler(i, w, e, left) {
    const t = s[e] - 1, phase = s[e + PHASE];
    if (t < 0 || phase === LEAKED || phase === THREW) return;
    const V = gen(s[e + VIEW]), k = s[SLOTOF + t] - 1, got = s[V + PAY + k];
    const fault = got === t + 1 ? "" : "payload: W" + i + " reads " + (got === JUNK ? "a free slot" : "job " + (got - 1)) + " as job " + t;
    const use = () => { clk.read(V, i, k); if (handlerWrites) clk.write(V, i, k); };
    if (phase === RUNS) {
      // Also after terminate(): the lane is the caller's, and what is still in it goes to settle().
      fork(); use(); n[e + PHASE] = SENT; n[w + LANE] |= 1 << t;
      commit("W$ sends the result of job #", i, t, fault);
      if (s[THROWS] < cfg.throws && !left) {
        fork(); use(); n[THROWS]++; n[w + WATCH] = 0; if (variant === "thrownNotKept") clear(e); else n[e + PHASE] = THREW;
        commit("W$ throws in job #", i, t, fault);
      }
      return;
    }
    const M = gen(variant === "markNewest" ? s[w + GEN] : s[e + MARK]);
    fork();
    if (variant !== "rMarkEarly") use();
    // A leaver writes no mark: main has put that slot into no ring of its own.
    if (!left || variant === "leftDoneMarks") { if (variant === "rMarkPlain") n[M + OWNER + k] = i + 1 + DONE; else mark(i, M, k); }
    if (variant === "rMarkEarly") use();
    clear(e);
    if (!left && s[w + WATCH] && s[w + SLEEP] === 0 && variant !== "doneNoPull") n[w + PC] = PULL;
    commit("W$ is done with job #", i, t, fault);
  }

  function pull(i, w, Y) {
    let r = -1;
    for (let k = 0; k < IF; k++) if (s[place(w, k) + PHASE] === THREW) r = place(w, k);
    if (r >= 0) {
      fork(); n[r + PHASE] = RUNS; commit("W$ delivers job # again", i, s[r] - 1);
      if (QUEUED && s[THROWS] < cfg.throws) {
        fork(); n[THROWS]++; n[w + WATCH] = 0; n[w + PC] = s[w + DEBT] && variant !== "throwNoBaton" ? BATON_LOOK : EV; n[w + DEBT] = 0;
        commit("W$ delivers job # again, it throws again", i, s[r] - 1);
      }
      return;
    }
    fork(); n[w + DEBT] = 0;
    if (taken(s, w) === IF) { n[w + PC] = s[w + DEBT] ? BATON_LOOK : EV; commit("W$ has no free place", i); }
    else if (queued(s, Y)) { const t = take(Y, i); n[w + TICKET] = t; n[w + PC] = OWN; commit("W$ claims job #", i, t); }
    else { n[w + PC] = s[w + SLEEP] || !s[w + WATCH] ? EV : ARM; commit("W$ finds the ring empty", i); }
  }

  // OWNER, then a place. The same ticket again (from a newer memory, while the job still runs): only
  // the mark moves to the new memory, the job goes on with its old view.
  function own(i, w, Y) {
    const t = s[w + TICKET], k = s[SLOTOF + t] - 1, g = s[w + GEN];
    let same = false, held = -1, open = -1;
    for (let j = 0; j < IF; j++) {
      const e = place(w, j);
      if (s[e] === t + 1) same = true;
      if (s[e] === t + 1 || (variant === "keyBySlot" && s[e] && s[SLOTOF + s[e] - 1] === k + 1)) held = e;
      else if (!s[e]) open = e;
    }
    fork();
    n[Y + OWNER + k] = i + 1; clk.store(Y, i, clk.owner(k));
    n[w + PC] = PULL; n[w + TICKET] = 0;
    if (held >= 0 && !(variant === "runTwice" && open >= 0)) {
      if (variant !== "markFirst") n[held + MARK] = g;
      if (variant === "twoPlaces" && open >= 0) { n[open] = t + 1; n[open + PHASE] = LEAKED; }
    } else {
      n[open] = t + 1; n[open + VIEW] = n[open + MARK] = g; n[open + PHASE] = RUNS;
      clk.read(Y, i, k);
    }
    commit(same ? "W$ owns job # again" : "W$ owns job #", i, t);
    if (same) again++;
  }

  // --- equal states become one: n is rewritten so that states which cannot be told apart by anything
  // that comes later are the same
  function normalize() {
    if (n[MAIN] < R_TAKE) { n[LOST] = 0; n[TAKEN] = 0; n[NEXT] = 0; }
    let used = 1 << n[CUR], dead = 0;
    for (let i = 0; i < W; i++) {
      const w = wk(i);
      // A lost thread that holds nothing: the ring of its memory is empty for good, so it is as dead.
      if (n[w + RUN] === 1 && taken(n, w) === 0) {
        if (n[w + KNOWN] === 1 && n[MAIN] !== R_TAKE && n[w + PC] !== OWN) { n[w + RUN] = 2; die(w); }
        if (n[w + KNOWN] === 2 && n[MAIN] < R_TAKE && n[w + PC] === EV) { n[w + RUN] = 2; die(w); }
      }
      if (n[w + RUN] === 2) dead |= 2 << i;
      if (n[w + RUN] !== 1) continue;
      used |= 1 << n[w + GEN];
      if (n[w + SLEEP]) used |= 1 << n[w + SLEEPGEN];
      for (let k = 0; k < IF; k++) { const e = place(w, k); if (n[e]) used |= 1 << n[e + VIEW] | 1 << n[e + MARK]; }
      sortPlaces(w);
      // Of EPOCH only this matters: has it moved since this worker read it?
      if (n[w + PC] === RELOOK || n[w + PC] === WAIT) n[w + SEEN] = n[w + SEEN] === n[gen(n[w + GEN]) + EPOCH] ? 0 : 3; else n[w + SEEN] = 0;
    }
    for (let g = 0; g <= n[CUR]; g++) {
      const X = gen(g);
      n[X + EPOCH] = 0;
      if (!(used >> g & 1)) n.fill(0, X, X + GS); else clk.reduce(X, g < n[CUR], dead);
    }
    if (cfg.spare === 0) sortWorkers();
  }
  function sortPlaces(w) {                  // by ticket, then by phase; the free ones last
    for (let a = 1; a < IF; a++) for (let b = a; b > 0; b--) {
      const p = place(w, b - 1), q = place(w, b);
      if (n[q] === 0 || (n[p] !== 0 && (n[p] - n[q] || n[p + PHASE] - n[q + PHASE]) <= 0)) break;
      for (let x = 0; x < 4; x++) { const v = n[p + x]; n[p + x] = n[q + x]; n[q + x] = v; }
    }
  }
  // Workers that have done nothing different can swap their numbers.
  const order = new Int32Array(W), at = new Int32Array(W), old = new Uint16Array(WS * W);
  function words(i) {                       // the OWNER words that name worker i, as one number
    let r = 0;
    for (let g = 0; g < NG; g++) for (let k = 0; k < K; k++) { const v = n[gen(g) + OWNER + k]; r = r * 3 + ((v & 7) === i + 1 ? 1 + (v >> 3) : 0); }
    return r;
  }
  function after(a, b) {
    for (let x = 0; x < WS; x++) { const d = n[wk(a) + x] - n[wk(b) + x]; if (d !== 0) return d > 0; }
    return words(a) > words(b);
  }
  function sortWorkers() {
    let moved = false;
    for (let i = 0; i < W; i++) {
      let p = i;
      for (; p > 0 && after(order[p - 1], i); p--) { order[p] = order[p - 1]; moved = true; }
      order[p] = i;
    }
    if (!moved) return;
    for (let p = 0; p < W; p++) at[order[p]] = p;
    old.set(n.subarray(WORKERS, WORKERS + WS * W));
    for (let p = 0; p < W; p++) for (let x = 0; x < WS; x++) n[wk(p) + x] = old[order[p] * WS + x];
    if (n[MAIN] >= R_TAKE) n[LOST] = at[n[LOST]];
    const renamed = (x) => { if (n[x]) n[x] = at[(n[x] & 7) - 1] + 1 + (n[x] & DONE); };
    for (let t = 0; t < NJ; t++) renamed(KEEP + t);
    for (let g = 0; g < NG; g++) { clk.renumber(gen(g), at); for (let k = 0; k < K; k++) renamed(gen(g) + OWNER + k); }
  }

  // --- verdicts on a state
  function asleepBesideJob() {
    if (s[MAIN] !== IDLE || s[AGAIN] || !queued(s, gen(s[CUR]))) return false;
    let sleeps = false;
    for (let i = 0; i < W; i++) {
      const w = wk(i);
      if (s[w + RUN] === 2 && !s[w + KNOWN]) return false;           // main will hear of it and recover
      if (s[w + RUN] !== 1 || s[w + KNOWN]) continue;
      if (s[w + PC] !== EV || s[w + SLEEP] === 2 || s[w + MSG] > s[w + GEN]) return false;
      if (s[w + WATCH] && s[w + SLEEP] === 1 && taken(s, w) < IF) sleeps = true;
    }
    return sleeps;
  }
  function flagsOf() {
    let busy = false;
    for (let t = 0; t < NJ; t++) if (s[SLOT + t]) busy = true;       // not HELD: that is the rule's own word for it
    let left = cfg.spare > 0 && s[wk(cfg.workers) + RUN] === 0;
    for (let i = 0; i < W; i++) {
      const w = wk(i);
      if (s[w + RUN] !== 1) continue;
      if (taken(s, w) || s[w + PC] === OWN) busy = true;
      if (!s[w + KNOWN] && !s[w + LEFT]) left = true;
    }
    return (s[SETTLED] === ALL && s[MAIN] === IDLE && !busy ? 1 : 0) | (left ? 2 : 0);
  }
  // Backwards from the end, deaths left out. A state that is not reached from there is stuck.
  function findStuck() {
    const ok = new Uint8Array(count), flag = (h) => flags[h >> 14][h & (BLOCK - 1)];
    let any = false, more = true;
    for (let h = 0; h < count; h++) if (flag(h) & 1) { ok[h] = 1; any = true; }
    if (!any) { here = 0; throw new Found("stuck: no order leads to the end", null); }
    while (more) {
      more = false;
      for (let h = count - 1; h >= 0; h--) {
        if (ok[h]) continue;
        const end = h + 1 < count ? first[h + 1] : kept;
        for (let e = first[h]; e < end; e++) if (ok[to[e]]) { ok[h] = 1; more = true; break; }
      }
    }
    for (let h = 0; h < count; h++) if (!ok[h] && (flag(h) & 2)) { here = h; throw new Found("stuck: a job, a slot or a place never comes back", null); }
  }

  const row = { verdict: "PASS", kind: "", text: "", trace: [] };
  try {
    for (let i = 0; i < cfg.workers; i++) { n[wk(i) + RUN] = 1; n[wk(i) + WATCH] = 1; n[wk(i) + PC] = PULL; }
    normalize();
    number(-1, "start", 0, 0);
    for (; here < count; here++) {
      s.set(blocks[here >> 14].subarray((here & (BLOCK - 1)) * size, ((here & (BLOCK - 1)) + 1) * size));
      first[here] = kept;
      flags[here >> 14][here & (BLOCK - 1)] = flagsOf();
      if (asleepBesideJob()) throw new Found("asleep: a watching worker with a free place sleeps beside a job", null);
      stepMain();
      for (let i = 0; i < W; i++) stepWorker(i);
    }
    findStuck();
  } catch (x) {
    if (!(x instanceof Found)) throw x;
    row.kind = x.fault.slice(0, x.fault.indexOf(":")); row.text = x.fault;
    row.verdict = row.kind === "open" ? "LIMIT" : "FAIL";
    if (row.verdict === "LIMIT") here = 0;  // no fault, so no trace
    if (x.last !== null) row.trace.push(x.last);
    for (let h = here; h > 0; h = parent[h]) row.trace.push(text(labels[how[h] & 255], how[h] >> 8 & 255, how[h] >> 16));
    row.trace.reverse();
  }
  return Object.assign(row, { states: count, edges, checked: clk.checked, again, gens });
}

// --- the self-check: do the clocks see a race, and only a race? ---------------
// Two workers, one slot, by hand. Each entry: what it is, the start of the race it must give ("":
// none), and the steps.
function selfCheck() {
  const W = 2, K = 1, M = -1, W0 = 0, W1 = 1, SLOT0 = 0;
  const publish = (c) => c.store(0, M, c.cell(0)), claim = (c) => c.load(0, W0, c.cell(0));
  const marks = (c) => c.store(0, W0, c.owner(0)), sees = (c) => c.load(0, M, c.owner(0));
  const runs = [
    ["written, published, claimed, read", "", (c) => { c.write(0, M, SLOT0); publish(c); claim(c); c.read(0, W0, SLOT0); }],
    ["the same without the claim's load", "W0 reads", (c) => { c.write(0, M, SLOT0); publish(c); c.read(0, W0, SLOT0); }],
    ["written after it was published", "W0 reads", (c) => { publish(c); c.write(0, M, SLOT0); claim(c); c.read(0, W0, SLOT0); }],
    ["read, marked, the mark is loaded, written", "", (c) => { c.read(0, W0, SLOT0); marks(c); sees(c); c.write(0, M, SLOT0); }],
    ["another worker's store replaces the mark", "main writes", (c) => {
      c.read(0, W0, SLOT0); marks(c); c.store(0, W1, c.owner(0)); sees(c); c.write(0, M, SLOT0);
    }],
    ["the reader is dead, its read is not", "main writes", (c) => { c.read(0, W0, SLOT0); c.reduce(0, false, 2); c.write(0, M, SLOT0); }],
    ["main reads, a handler writes", "W1 writes", (c) => { c.read(0, M, SLOT0); c.reduce(0, false, 0); c.write(0, W1, SLOT0); }, true],
    ["a handler writes, main writes over it", "main writes", (c) => { c.write(0, W0, SLOT0); c.write(0, M, SLOT0); }, true],
    ["a worker gets another number: its knowledge goes with it", "", (c) => {
      c.write(0, M, SLOT0); publish(c); claim(c); c.renumber(0, [1, 0]); c.read(0, W1, SLOT0);
    }],
    ["and does not stay behind", "W0 reads", (c) => {
      c.write(0, M, SLOT0); publish(c); claim(c); c.renumber(0, [1, 0]); c.read(0, W0, SLOT0);
    }],
  ];
  let bad = 0;
  for (const [what, want, run, handlerWrites = false] of runs) {
    const c = makeClocks(new Uint16Array(clockWords(W, K)), W, K, 0, handlerWrites);
    run(c);
    if (want === "" ? c.race === "" : c.race.startsWith("race: " + want)) continue;
    bad++;
    console.log(`FAIL self-check "${what}": ${c.race || "no race"}`);
  }
  if (bad === 0) console.log(`ok   self-check of the clocks: ${runs.length} runs by hand`);
  return bad;
}

// --- the table ----------------------------------------------------------------
const say = (r) => `${r.states} states, ${r.edges} edges, ${r.checked} plain accesses, claimed again ${r.again}, generations ${r.gens}`;
// pin: [kind, states], or null. True: the row is as pinned, or, with no pin, it passes.
function runRow(preset, variant, handlerWrites, pin, trace) {
  const t0 = Date.now(), r = explore(preset, variant, handlerWrites), sec = ((Date.now() - t0) / 1000).toFixed(1);
  const good = pin === null ? r.kind === "" : r.kind === pin[0] && r.states === pin[1];
  const title = preset + (variant ? " " + variant : "") + (handlerWrites ? " (handler writes)" : "");
  const found = r.text === "" ? "" : ` ${r.text}` + (r.verdict === "FAIL" ? `, after ${r.trace.length} steps` : "");
  console.log(`${good ? "ok  " : "FAIL"} ${title}: ${r.verdict}${found} | ${say(r)}, ${sec} s${pin ? "" : " | no pin"}`);
  if (pin && !good) console.log(`       pinned: ${pin[0] === "" ? "PASS" : "FAIL " + pin[0]}, ${pin[1]} states`);
  if (trace && r.trace.length) for (const step of r.trace) console.log("       " + step);
  return good;
}
function pinOf(preset, variant, handlerWrites) {
  if (variant === "") return Object.hasOwn(PINS, preset) ? ["", PINS[preset][handlerWrites ? 1 : 0]] : null;
  const b = BROKEN.find((x) => x[0] === variant && x[1] === preset && (x[4] === "writes") === handlerWrites);
  return b ? [b[2], b[3]] : null;
}

function usage(why) {
  console.error(`mq-model: ${why}
usage: node test/tools/mq-model.mjs [--long] [--hw] [--trace] [--only <preset> [variant]]
presets:  ${Object.keys(PRESETS).join(" ")}
variants: ${Object.keys(VARIANTS).join(" ")}`);
  return 2;
}
function main(args) {
  const on = new Set();
  let only = null;
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === "--long" || a === "--hw" || a === "--trace") { on.add(a); continue; }
    if (a !== "--only") return usage("unknown argument " + a);
    if (only !== null) return usage("--only twice");
    only = [args[++i], ""];
    if (!Object.hasOwn(PRESETS, only[0] ?? "")) return usage("unknown preset " + only[0]);
    if (i + 1 < args.length && !args[i + 1].startsWith("--")) only[1] = args[++i];
    if (only[1] !== "" && !Object.hasOwn(VARIANTS, only[1])) return usage("unknown variant " + only[1]);
  }
  if (only !== null && on.has("--long")) return usage("--long is for the table, not for --only");
  const hw = on.has("--hw"), trace = on.has("--trace");
  if (only !== null) return runRow(only[0], only[1], hw, pinOf(only[0], only[1], hw), trace) ? 0 : 1;

  const t0 = Date.now();
  let bad = selfCheck(), rows = 0;
  const run = (preset, variant, writes) => {
    const pin = pinOf(preset, variant, writes);
    rows++;
    if (pin === null) { bad++; console.log(`FAIL ${preset} ${variant}: no pin, not run`); } else if (!runRow(preset, variant, writes, pin, trace)) bad++;
  };
  // A preset or a variant that nobody put into the table is a hole in it.
  for (const v of Object.keys(VARIANTS)) if (!BROKEN.some((b) => b[0] === v)) { bad++; console.log(`FAIL variant ${v} is in no row`); }
  for (const p of new Set([...Object.keys(PINS), ...LONG, ...OPEN, ...BROKEN.map((b) => b[1])]))
    if (!Object.hasOwn(PRESETS, p)) { bad++; console.log(`FAIL ${p} is in the table and is no preset`); }
  const names = Object.keys(PRESETS).filter((p) => !OPEN.includes(p));
  for (const p of names) if (on.has("--long") || !LONG.includes(p)) run(p, "", hw);
  if (!hw) for (const b of BROKEN) run(b[1], b[0], b[4] === "writes");
  if (!on.has("--long")) console.log(`only with --long: ${LONG.join(" ")}`);
  console.log(`not finished, not claimed, only with --only: ${OPEN.join(" ")}`);
  console.log(`${bad === 0 ? "GREEN" : "RED"} mq-model${hw ? " --hw" : ""}: ${rows} rows, ${bad} bad, ${((Date.now() - t0) / 1000).toFixed(1)} s`);
  return bad === 0 ? 0 : 1;
}

process.exitCode = main(process.argv.slice(2));
