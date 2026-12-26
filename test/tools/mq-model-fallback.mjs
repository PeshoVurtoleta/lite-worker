// test/tools/mq-model-fallback.mjs -- mpmc() without shared memory as a small model, walked in every order.
//
//   node test/tools/mq-model-fallback.mjs              the table: self-check, presets, broken variants, limits
//                                --long                also the presets that take over about a second
//                                --only <preset> [variant]   one row, pinned or not
//                                --trace               print the steps that lead to each fault
// Exit 0: every row is as pinned. 1: a row is not (a row with no pin: it FAILs or stops at the
// limit), or the self-check failed. 2: usage, an unknown preset or variant included.
// `npm run model` starts it after mq-model.mjs, the model of the shared mode. No test does.
//
// WHAT IT IS. A breadth-first walk over all states of main and a few workers that pass messages. Each
// direction of each worker keeps its order, everything else may take any time. What can go wrong comes
// at each of these points: terminate(), with or without the results that are under way; a thread that
// ends by itself; unwatch(), dispose(), a new end in the same thread; a throw of onJob, before or after
// the job sent its result; a post() that throws, at either end; a worker driven by drain() whose user
// stops calling it. Equal states are merged, workers of one kind can change places. A row says:
//   places   an end has more than `inflight` jobs that are not over
//   waits    all is quiet, a job waits in main, and an end that asked for one has a free place
//   twice    settle() says true twice for one job
//   limit    a job is issued again after more than maxReissues of its workers were terminated
//   early    a job is given up before that
//   list     a job is twice in main's list of those that wait, or still there after it was settled
//   stuck    a state from which no order leads to the end (every job settled, no job with a worker,
//            every place back) although a worker still watches or drains. It is "no way there", not "it
//            always gets there". A job kept by an end that never drains again counts as over (C-31, see
//            LIMITS). The way must not need an unwatch(), a dispose(), a new end, a throw, a death, a
//            post() that throws, or an end that never drains again.
//   inbox    only where the check asks for more than the contract gives, see LIMITS
// The verdicts read facts that the steps write down (what the caller and the users of the ends did, which
// job message went where), and what lies in a box or runs. They do not read the notes of the rules under
// test, but for these: `list` looks at main's list; `stuck` compares main's count of places with those
// facts; a job that main has noted as given up does not wait (if it should not be, that is `early` or
// `stuck`); a drain() counts as asking once the end has an id; an end is quiet by its own notes (it
// watches, something is unsaid).
//
// WHAT IT DOES NOT SHOW. It is a MODEL, not the text of Worker.js: a slip in the text is invisible here.
// The real text is run by test/mpmc-fallback.test.js and by torture tier MF. No verdict sees these:
//   - Which worker gets a job. "The fewest out, among equals the first that joined" is walked in every
//     order of join(), but no verdict changes when main picks another end that wants one; at most
//     numbers move.
//   - The order of the jobs, and how often one runs. A second run is allowed. So `coarse` is harmless
//     without maxReissues.
//   - That main compares the id in a message with the one it gave. Each direction keeps its order and an
//     end that is over says nothing, so in the design a wrong id never comes.
//   - That a job does not start after unwatch().
//   - What an end does that says `no`: main treats it as `left`, and it is not here.
//   - That the way out of `stuck` must not need a throw or a post() that throws: without that only numbers
//     of edges move. A search over 456 small presets and every variant found none that turns on it.
//
// WHERE IT DIFFERS FROM THE ENGINE, on purpose:
//   - A pass and a drain() are cut into steps: a job starts, sends its result, is over. In the engine a
//     job whose onJob returns undefined does all three in one task: one of the orders here. onJob that
//     calls done(), unwatch() or dispose() itself is these steps in a row. That a pass is queued when a
//     job comes (`due`, `full`) is taken for granted. A drain() by hand beside a watch may come at any
//     time, but the way out of `stuck` must not need it.
//   - A handler sends one result, and before the job is over. One that never sends it leaves its job open
//     until its worker is lost. done(ticket) for a job whose onJob threw (it ends that job) is not here.
//   - A lost worker's jobs go behind the others by job number, in the engine by slot number. That is the
//     same until a slot is used again. No slot is here, so FULL and tickets that come round are not.
//   - Ids are counted per worker, and who has a job is a bit per worker. In the engine one count runs over
//     all workers, because OWNER is one word per slot: with a count per worker a loss would take the jobs
//     of other ends too. That is invisible here.
//   - `done` carries how many places are free. It is 1 unless a post() of done threw before.
//   - A post() throws at most once in a run (but for f2 and the f5 rows). What tries again is one step: a pass
//     if the engine queues one, else the call that threw, made again by the caller. Both count towards the
//     four that may fail in a row, in the engine only the passes do. A pass that gave up tells the user: he may
//     call watch() then, and the way out of `stuck` may need it. A run has a last throw, so an end that would
//     try for ever is not seen here. A main whose post()
//     threw tries again at its next push(), join(), message or loss: one step too. The posts of hello,
//     end and join() do not throw here, and that of `left` only in the limit leavef: a new end behind it
//     would be a second end beside the lost one, which no row has.
//   - An id for an end that has one already is taken (only helloAgain sends it). The engine refuses it,
//     and that end is over.
//   - The end of a thread reaches main as the caller's terminate() when he hears of it.
//   - inflight is the same for all. Not walked: the stack limit, code of the user inside a post() or
//     inside push(), join() again after terminate(), two ends alive in one thread, two queues, dispose()
//     of main, options that do not match, more than 3 workers or 3 jobs.
// The first drain() of an end only says want and returns 0; the jobs come later. That is how it is here.

const LIMIT = 3e6;                          // states of a row; over it the row is not finished

// workers: one letter each. w: it calls watch(). h: driven by drain() alone (wake "manual").
// x: it watches, and after unwatch() it may be driven by drain(). While an end watches, drain() by hand is possible with w too.
// The others say how often something may happen in one run: kills (terminate(), or a thread that ends by itself), leaves (dispose()), rejoins (a new end
// in the thread of one that left), unwatches, throws (of onJob), fails (a post() that throws). maxReissues -1: no limit. rewatch: watch() again after
// unwatch(), not only after a throw. hellos: how often each end says hello (its own, and the answer to join()).
const DEFAULTS = {
  workers: "ww", jobs: 2, inflight: 2,
  kills: 0, leaves: 0, rejoins: 0, unwatches: 0, throws: 0, fails: 0, maxReissues: -1, rewatch: 0, hellos: 1,
};
const PRESETS = {
  // watching workers only
  onek: { jobs: 3, inflight: 1, kills: 1 },
  twokb: { jobs: 3, kills: 1 },
  kill2: { workers: "www", inflight: 1, kills: 2 },
  leavek: { workers: "www", inflight: 1, leaves: 1, kills: 1 },
  rejoin: { inflight: 1, leaves: 1, rejoins: 1 },
  unw: { unwatches: 1 },
  unw3: { jobs: 3, inflight: 1, unwatches: 1 },
  unwk: { workers: "www", inflight: 1, unwatches: 1, kills: 1 },
  unwr: { jobs: 3, inflight: 1, unwatches: 1, rewatch: 1 },
  unwr2: { jobs: 3, unwatches: 1, rewatch: 1 },
  thr3: { jobs: 3, throws: 1 },
  thrleave: { throws: 1, leaves: 1 },
  give0: { inflight: 1, kills: 1, maxReissues: 0 },
  give1: { workers: "www", inflight: 1, kills: 2, maxReissues: 1 },
  givel: { workers: "www", inflight: 1, kills: 1, leaves: 1, maxReissues: 0 },
  // one hand-drained worker alone
  h1unw: { workers: "h", jobs: 3, inflight: 1, unwatches: 2 },
  h2unw: { workers: "h", jobs: 3, unwatches: 2 },
  h1thr: { workers: "h", jobs: 3, inflight: 1, throws: 2 },
  h2thr: { workers: "h", jobs: 3, throws: 2 },
  h1rej: { workers: "h", inflight: 1, leaves: 2, rejoins: 2 },
  h2rej: { workers: "h", jobs: 3, leaves: 1, rejoins: 1, unwatches: 1 },
  h2mix: { workers: "h", throws: 1, unwatches: 1, leaves: 1, rejoins: 1 },
  // one job: here a way out of `stuck` through a death, a dispose(), an end that never drains again or an unwatch() would hide a fault
  h1k: { workers: "h", jobs: 1, inflight: 1, kills: 1 },
  h1l: { workers: "h", jobs: 1, inflight: 1, leaves: 1 },
  h1t: { workers: "h", jobs: 1, inflight: 1, throws: 1 },
  r1t: { workers: "w", jobs: 1, inflight: 1, leaves: 1, rejoins: 1, throws: 1 },
  x1u: { workers: "x", jobs: 1, inflight: 1, unwatches: 1 },
  // one beside a watching worker
  hw1k: { workers: "hw", jobs: 3, inflight: 1, kills: 1 },
  hw2k3: { workers: "hw", jobs: 3, kills: 1 },
  hw1l: { workers: "hw", jobs: 3, inflight: 1, leaves: 1 },
  hw1r: { workers: "hw", inflight: 1, leaves: 1, rejoins: 1 },
  hw2r: { workers: "hw", leaves: 1, rejoins: 1 },
  hw1u: { workers: "hw", jobs: 3, inflight: 1, unwatches: 1, rewatch: 1 },
  hw2u: { workers: "hw", jobs: 3, unwatches: 1, rewatch: 1 },
  hw1t: { workers: "hw", jobs: 3, inflight: 1, throws: 1 },
  hw2t: { workers: "hw", jobs: 3, throws: 1 },
  hw1ut: { workers: "hw", inflight: 1, unwatches: 1, throws: 1, rewatch: 1 },
  hw2ut: { workers: "hw", unwatches: 1, throws: 1, rewatch: 1 },
  hw1g0: { workers: "hw", inflight: 1, kills: 1, leaves: 1, maxReissues: 0 },
  hww1g1: { workers: "hww", inflight: 1, kills: 2, maxReissues: 1 },
  hww1k: { workers: "hww", inflight: 1, kills: 1, unwatches: 1 },
  // two hand-drained ones
  hh1: { workers: "hh", jobs: 3, inflight: 1 },
  hh2: { workers: "hh", jobs: 3 },
  hh1k: { workers: "hh", inflight: 1, kills: 1, unwatches: 1 },
  hh2k: { workers: "hh", kills: 1 },
  hh1l: { workers: "hh", inflight: 1, leaves: 1, unwatches: 1 },
  hh1r: { workers: "hh", inflight: 1, leaves: 1, rejoins: 1 },
  hh2t: { workers: "hh", throws: 1 },
  hh2u: { workers: "hh", jobs: 3, unwatches: 1 },
  hh1g0: { workers: "hh", inflight: 1, kills: 1, leaves: 1, maxReissues: 0 },
  // watch(), unwatch(), then drain()
  x1: { workers: "x", jobs: 3, inflight: 1, unwatches: 2, rewatch: 1 },
  xw1: { workers: "xw", jobs: 3, inflight: 1, unwatches: 1, rewatch: 1 },
  xw2: { workers: "xw", unwatches: 1, throws: 1, rewatch: 1 },
  xw1k: { workers: "xw", inflight: 1, unwatches: 2, kills: 1, rewatch: 1 },
  // each end says hello twice
  oneH: { inflight: 1, hellos: 2 },
  rejH: { workers: "w", inflight: 1, leaves: 1, rejoins: 1, hellos: 2 },
  hrejH: { workers: "h", inflight: 1, leaves: 1, rejoins: 1, hellos: 2 },
  hw1H: { workers: "hw", inflight: 1, hellos: 2 },
  // one post() throws, at either end
  f1: { workers: "w", jobs: 3, inflight: 1, fails: 1 },
  fw1: { jobs: 3, inflight: 1, fails: 1 },
  fw2u: { unwatches: 1, rewatch: 1, fails: 1 },
  fh2u: { workers: "h", unwatches: 1, fails: 1 },
  fhw1u: { workers: "hw", inflight: 1, unwatches: 1, rewatch: 1, fails: 1 },
  fhw2t: { workers: "hw", throws: 1, fails: 1 },
  fhw1k: { workers: "hw", inflight: 1, kills: 1, fails: 1 },
  // limits: see LIMITS
  leavef: { inflight: 1, leaves: 1, fails: 1 },
  // more than one post() throws. Five of them: that of a call or a message, and those of the four passes behind it
  f2: { workers: "w", jobs: 1, inflight: 1, fails: 2 },
  f5: { workers: "w", jobs: 1, inflight: 1, fails: 5 },
  f5u: { workers: "w", jobs: 2, inflight: 2, unwatches: 1, rewatch: 1, fails: 5 },
  f5t: { workers: "w", jobs: 2, inflight: 2, throws: 1, fails: 5 },
  f5h: { workers: "h", jobs: 2, inflight: 1, unwatches: 1, fails: 5 },
  f5w: { jobs: 2, inflight: 1, fails: 5 },
};

const VARIANTS = {
  // main
  noReissue: "the jobs of a lost worker are not issued again",
  coarse: "a loss takes the jobs of every worker back",
  doneClears: "a worker that has said done for all it had is taken to have settled it",
  noDedupe: "settle() takes the second result too",
  noCredit: "main posts to a worker that has no free place",
  backKeepsPlace: "a job that comes back does not free its place",
  backKeepsOwner: "a job that comes back is still noted as that worker's",
  settledWaits: "settle() leaves the job in the list of those that wait",
  givenReissued: "a job that is over maxReissues is issued again",
  givenEarly: "a job is given up one loss too early",
  givenSilent: "a job that was given up is not reported",
  leaveCounts: "a leave counts against maxReissues",
  helloAgain: "the second hello of an end gets a new id",
  postKeepsPlace: "a job whose post() threw keeps the place counted for it",
  postLosesJob: "a job whose post() threw is not put back",
  // the worker's end: whom it tells what
  idNotBound: "an end takes the first id that comes, also one meant for the end before it",
  wantBeforeId: "a new end says want with the id of the end before it",
  flagBeforeId: "a drain() before the id came notes a want that was never sent",
  wantOnceEver: "drain() says want once in the life of the worker",
  backUnlessWatching: "a job that comes is kept only by a watching end",
  drainSaysStop: "each drain() ends with stop, as unwatch() does",
  drainEndsWatch: "a drain() beside a watch ends the watch",
  noStop: "unwatch() and a throw send the jobs back and do not say stop",
  unwatchKeeps: "unwatch() and a throw say stop and send no job back",
  lateJobKept: "a job that comes after stop is kept",
  doneOnlyWatching: "done is said only while the end watches",
  doneEarly: "done is said when a job starts",
  staleDone: "a job of an end that is over says done in the name of the next one",
  leaveSilent: "dispose() does not tell main",
  thrownForgotten: "drain() does not deliver the job again whose handler threw",
  thrownDropped: "a job whose handler threw is dropped with its place",
  thrownStays: "a job whose handler threw after it sent its result does not run again and keeps its place",
  doneForgotten: "a done whose post() threw is not said again",
  backForgotten: "a job whose way back threw is not sent again",
  wantForgotten: "a want whose post() threw is taken for said",
  noRetry: "a pass whose post() threw is not made again",
  gaveUpWatches: "the fourth pass in a row that fails tells nobody, and the end goes on watching",
  // harmless
  stopLast: "stop goes out after the jobs that go back",
  // the check asks for more than the contract gives
  strictInbox: "a job kept by an end that never drains again counts as not done with",
  strictThrown: "the same for a job whose handler threw",
};

// Pinned: preset -> [states, edges], all of them PASS.
const PINS = {
  onek: [7387, 22931], twokb: [21366, 78653], kill2: [44370, 152612], leavek: [166203, 618896], rejoin: [16031, 54020],
  unw: [3617, 10574], unw3: [8309, 26305], unwk: [122091, 423581], unwr: [18664, 68398], unwr2: [58603, 238872],
  thr3: [59679, 246005], thrleave: [62860, 264185], give0: [1505, 3858], give1: [53229, 178199], givel: [143478, 531716],
  h1unw: [5724, 14505], h2unw: [21982, 65023], h1thr: [3114, 8812], h2thr: [31888, 108936], h1rej: [10135, 31519],
  h2rej: [340840, 1599502], h2mix: [146028, 569986],
  h1k: [54, 66], h1l: [60, 77], h1t: [108, 171], r1t: [435, 880], x1u: [156, 252], hw1k: [24680, 74804], hw2k3: [70549, 253959], hw1l: [42744, 145744],
  hw1r: [66626, 221682], hw2r: [178068, 750914], hw1u: [76288, 269166], hw2u: [241292, 950205], hw1t: [52636, 185686],
  hw2t: [253112, 1021223], hw1ut: [95420, 328002], hw2ut: [223580, 821630], hw1g0: [23634, 64990],
  hww1g1: [256380, 843207], hww1k: [870288, 3113547], hh1: [7244, 20604], hh2: [20012, 67628], hh1k: [40180, 114794],
  hh2k: [8400, 23108], hh1l: [55260, 169330], hh1r: [68996, 226670], hh2t: [33068, 109044], hh2u: [247996, 941022],
  hh1g0: [16014, 43096], x1: [7382, 21332], xw1: [68326, 256942], xw2: [225994, 903688], xw1k: [221014, 770262],
  oneH: [615, 1656], rejH: [745, 1758], hrejH: [1511, 3539], hw1H: [2860, 7632], f1: [354, 725], fw1: [5601, 16997],
  fw2u: [28035, 100605], fh2u: [3748, 9486], fhw1u: [56200, 179128], fhw2t: [102136, 363087], fhw1k: [16372, 41572],
  f2: [62, 80], f5: [161, 215], f5u: [16661, 50364], f5t: [19568, 61489], f5h: [8994, 21390], f5w: [8872, 23426],
};
// Over about a second each: only with --long.
const LONG = ["leavek", "givel", "h2rej", "hw2t", "hw2r", "hw2u", "hw2ut", "hww1g1", "hww1k", "hh2u", "xw2", "xw1k"];
// Pinned: variant, a cheap preset that shows it, the kind of fault ("": PASS), the states and edges walked until then.
const BROKEN = [
  ["noReissue", "onek", "waits", 366, 721],
  ["coarse", "give0", "early", 153, 250],
  ["doneClears", "onek", "waits", 1292, 2843],
  ["noDedupe", "onek", "twice", 1807, 4157],
  ["noCredit", "onek", "places", 257, 514],
  ["backKeepsPlace", "h1unw", "waits", 458, 738],
  ["givenReissued", "give0", "limit", 228, 432],
  ["givenEarly", "give1", "early", 729, 1349],
  ["givenSilent", "give0", "stuck", 1411, 3448],
  ["leaveCounts", "hh1g0", "early", 1116, 1928],
  ["helloAgain", "oneH", "waits", 192, 559],
  ["postKeepsPlace", "f1", "waits", 47, 63],
  ["postLosesJob", "fw1", "waits", 329, 674],
  ["idNotBound", "rejoin", "waits", 3446, 8170],
  ["wantBeforeId", "rejoin", "waits", 5994, 15112],
  ["backKeepsOwner", "thrleave", "list", 3987, 8142],
  ["settledWaits", "onek", "list", 497, 951],
  ["drainEndsWatch", "onek", "stuck", 16652, 50210],
  // These are there for a part of a verdict each, one that no row above needs.
  ["doneOnlyWatching", "h1k", "stuck", 46, 54],
  ["doneOnlyWatching", "h1l", "stuck", 52, 65],
  ["thrownForgotten", "h1t", "stuck", 66, 77],
  ["drainEndsWatch", "x1u", "stuck", 168, 265],
  ["backKeepsPlace", "unw", "stuck", 4091, 11606],
  ["doneEarly", "onek", "places", 507, 957],
  ["thrownStays", "thr3", "stuck", 34607, 129741],
  ["thrownStays", "r1t", "stuck", 378, 691],
  ["unwatchKeeps", "hh2t", "stuck", 33308, 109652],
  ["backUnlessWatching", "h1unw", "stuck", 1102, 1858],
  ["backUnlessWatching", "hw1H", "stuck", 1824, 4906],
  ["drainSaysStop", "h1unw", "waits", 108, 137],
  ["drainSaysStop", "hw1k", "waits", 1761, 2957],
  ["flagBeforeId", "h1unw", "waits", 74, 100],
  ["wantOnceEver", "h1unw", "waits", 146, 206],
  ["thrownForgotten", "h1thr", "stuck", 546, 1101],
  ["thrownDropped", "h1thr", "stuck", 1570, 3255],
  ["noStop", "unw", "stuck", 2397, 6580],
  ["unwatchKeeps", "unw", "stuck", 3883, 11102],
  ["lateJobKept", "unw", "stuck", 3743, 10770],
  ["doneOnlyWatching", "h1unw", "waits", 258, 376],
  ["staleDone", "rejoin", "places", 5749, 14341],
  ["leaveSilent", "rejoin", "stuck", 4693, 12494],
  ["doneForgotten", "f1", "waits", 91, 129],
  ["backForgotten", "fh2u", "stuck", 3874, 9628],
  ["wantForgotten", "fw1", "waits", 512, 995],
  // The end watches, asks for nothing, and nobody hears of it.
  ["noRetry", "f2", "waits", 31, 34],
  ["gaveUpWatches", "f5", "waits", 93, 113],
  // Only a worker that is driven by drain() without a watch shows these three. With watching ones they pass, a drain() beside the watch
  // included: the runs are those of the design (wantOnceEver adds a note of its own, so a few states more).
  ["wantOnceEver", "unwr", "", 18872, 69034],
  ["thrownForgotten", "thr3", "", 59679, 246005],
  ["backUnlessWatching", "unwr", "", 18664, 68398],
  // Harmless. Their counts are not those of the design, so the variant did act. Main may post one more job before it hears stop, and that
  // one comes back too. A job that is taken back from a worker that lives runs twice, and settle() takes one result (with maxReissues it is
  // a fault, see above).
  ["stopLast", "unwr", "", 21532, 78071],
  ["coarse", "kill2", "", 70992, 251831],
];
// The design itself, red on purpose. Where the check asks for more than the contract gives: a limit shown by a run.
const LIMITS = [
  // C-31: a worker driven by drain() that stops calling it keeps what is in its box, beside a free one that watches,
  ["strictInbox", "hw1k", "inbox", 1315, 2574],
  // also jobs that were pushed after its last drain(),
  ["strictInbox", "hh1", "stuck", 7244, 20604],
  // and a job whose handler threw, which unwatch() does not send back.
  ["strictThrown", "hh2t", "stuck", 33068, 109044],
  // A `left` whose post() throws: the caller of dispose() gets the error, main learns of it by terminate() alone.
  ["", "leavef", "stuck", 8439, 23440],
];

// messages of a worker, then those of main
const HELLO = 1, LEFT = 2, WANT = 3, STOP = 4, BACK = 5, DONE = 6, ID = 7, JOB = 8;
const WORD = ["", "hello", "left", "want", "stop", "back", "done", "id", "job"];
const RUNS = 1, SENT = 2, THREW = 3;        // how far a started job is; STAYS: only for thrownStays
const STAYS = 4;
const NOTHING = 0, DRAINS = 1, WATCHES = 2; // what the user of an end has asked it for last
const NONE = 9;                             // no job
const TRIES = 4;                            // so many passes in a row may fail, the last one gives up

class Found { constructor(kind, text) { this.kind = kind; this.text = text; this.last = ""; } }
class Refused {}                            // what a post() throws

// Walks one row. { verdict: PASS | FAIL | LIMIT, kind, text, states, edges, kept, trace }
function explore(presetName, variant) {
  const cfg = { ...DEFAULTS, ...PRESETS[presetName] };
  const { jobs, inflight, maxReissues } = cfg, ALL = (1 << jobs) - 1;
  const is = (name) => variant === name;
  const has = (set, job) => (set >> job & 1) === 1;

  // --- the state. "bits": one bit per job.
  const newWorker = (kind, rank) => ({
    kind, rank,                             // rank: join() was called for it in this order
    // The worker's side: the end that lives in its thread now, or was the last.
    run: 1,                                 // 2: the thread is dead
    end: 1, id: 0, left: false,             // the number of the end; the id main gave it, 0: not here yet
    watching: kind !== "h", wanting: false, // what the end believes it is to do
    asked: false, freed: 0, back: NONE,     // main has heard want; places and a job main has not heard of
    again: false,                           // a post() threw: a pass, or the caller, tries again
    tries: 0,                               // so many have failed in a row
    everAsked: false,                       // only for wantOnceEver
    box: [], places: [],                    // jobs that have not started; { job, phase, end } of those that have
    up: Array(cfg.hellos).fill(message(HELLO, 1)), down: [],
    results: 0,                             // bits: results under way, on a lane of the caller's own
    // Main's side.
    gone: false,                            // main knows that the thread is dead
    known: 0, ids: 0, given: 0, on: true,   // the end that said hello; ids given so far; its id, 0: none; on: the id was posted
    wants: false, out: 0, owns: 0,          // out: places taken; owns, bits: the jobs it was posted
    // Facts. The steps write them, the verdicts read them, no rule does.
    asks: kind === "h" ? NOTHING : WATCHES,
    silent: false,                          // its user never calls drain() again
    warned: false,                          // its user got the error of a pass that gave up, and has not called it since
    has: 0,                                 // bits: jobs that went out to it and did not come back
  });
  const newState = (ranks) => ({
    pushed: 0, open: 0, queue: [],          // open, bits: pushed and not settled
    spent: Array(jobs).fill(0), givenUp: 0, // losses counted against maxReissues; bits: over it, the caller does not know yet
    owed: false,                            // a post() of main threw: its next call or message tries again
    kills: 0, leaves: 0, rejoins: 0, unwatches: 0, throws: 0, fails: 0,
    // Facts.
    told: 0, deaths: Array(jobs).fill(0),   // bits: settle() said true to the caller; workers terminated under the job
    workers: Array.from(cfg.workers, (kind, i) => newWorker(kind, ranks[i])),
  });
  function message(type, about = 0, id = 0) { return { type, about, id }; }
  const copyWorker = (w) => ({ ...w, box: w.box.slice(), places: w.places.map((p) => ({ ...p })), up: w.up.slice(), down: w.down.slice() });
  const copy = (s) => ({ ...s, queue: s.queue.slice(), spent: s.spent.slice(), deaths: s.deaths.slice(), workers: s.workers.map(copyWorker) });
  const held = (w) => { let n = 0; for (const p of w.places) if (p.end === w.end) n++; return n; };

  // A post() that throws has sent nothing. refuse: which post of this step does, -1 none.
  let posts = 0, refuse = -1;
  function post(channel, m) { if (posts++ === refuse) throw new Refused(); channel.push(m); }
  function unlessRefused(call, otherwise) {
    try { call(); } catch (x) { if (!(x instanceof Refused)) throw x; otherwise(); }
  }

  // --- main's rules
  // To the end with the fewest jobs out, among equals to the one that joined first. An end whose post() threw gets no more in this call.
  function dispatch(s) {
    const refused = [];
    while (s.queue.length > 0) {
      let to = null;
      for (const w of s.workers) {
        if (w.given === 0 || !w.wants || (w.out >= inflight && !is("noCredit")) || refused.includes(w)) continue;
        if (to === null || w.out < to.out || (w.out === to.out && w.rank < to.rank)) to = w;
      }
      if (to === null) return;
      const job = s.queue.shift();
      to.owns |= 1 << job; to.out++;
      unlessRefused(() => { postJob(s, to, job); }, () => {
        if (!is("postKeepsPlace")) to.out--;
        to.owns &= ~(1 << job);
        if (!is("postLosesJob")) s.queue.push(job);
        refused.push(to);
      });
    }
  }
  function postJob(s, w, job) {
    post(w.down, message(JOB, job, w.given));
    w.has |= 1 << job;
    if (maxReissues < 0 || s.deaths[job] <= maxReissues) return;
    throw new Found("limit", `job ${job} is issued again after ${s.deaths[job]} losses, maxReissues ${maxReissues}`);
  }
  // Whatever is still to be done: the ids, then the jobs. Every call and message ends here.
  function stir(s) {
    s.owed = false;
    for (const w of s.workers) if (w.given !== 0 && !w.on) {
      w.on = true;
      unlessRefused(() => { post(w.down, message(ID, w.known, w.given)); }, () => { w.on = false; });
    }
    dispatch(s);
    if (refuse >= 0 && posts > refuse) s.owed = true;
  }
  function forget(s, w, killed) {
    w.wants = false;
    for (let job = 0; job < jobs; job++) {
      if (!has(s.open, job)) continue;
      if (!has(w.owns, job) && !(is("coarse") && s.workers.some((v) => has(v.owns, job)))) continue;
      for (const v of s.workers) v.owns &= ~(1 << job);
      if (maxReissues >= 0 && (killed || is("leaveCounts"))) {
        if (s.spent[job] + (is("givenEarly") ? 1 : 0) >= maxReissues && !is("givenReissued")) { s.givenUp |= 1 << job; continue; }
        s.spent[job]++;
      }
      if (!is("noReissue")) s.queue.push(job);
    }
    w.given = 0; w.out = 0; w.owns = 0;
  }
  function lose(s, w, killed) {
    for (let job = 0; job < jobs; job++) if (killed && maxReissues >= 0 && has(w.has, job)) s.deaths[job]++;
    w.has = 0;
    forget(s, w, killed);
  }
  function heard(s, w) {
    const { type, about, id } = w.up.shift();
    if (type === HELLO) {
      if (about !== w.known || is("helloAgain")) { w.known = about; w.given = ++w.ids; w.on = false; w.wants = false; w.out = 0; }
    } else if (type === LEFT) lose(s, w, false);
    else if (w.given !== 0 && id === w.given) {
      if (type === WANT) w.wants = true;
      else if (type === STOP) w.wants = false;
      else if (type === DONE) {
        w.out = Math.max(w.out - about, 0);
        if (is("doneClears") && w.out === 0) w.owns = 0;
      } else {
        w.has &= ~(1 << about);
        if (!is("backKeepsPlace")) w.out = Math.max(w.out - 1, 0);
        if (has(s.open, about) && has(w.owns, about)) {
          if (!is("backKeepsOwner")) w.owns &= ~(1 << about);
          s.queue.push(about);
        }
      }
    }
    stir(s);
  }
  function settle(s, job) {
    if (!has(s.open, job)) return is("noDedupe");
    s.open &= ~(1 << job); s.givenUp &= ~(1 << job); s.spent[job] = 0;
    if (!is("settledWaits")) s.queue = s.queue.filter((other) => other !== job);
    for (const w of s.workers) w.owns &= ~(1 << job);
    return true;
  }
  function callerSettles(s, job) {
    if (!settle(s, job)) return;
    if (has(s.told, job)) throw new Found("twice", `settle() says true for job ${job} a second time`);
    s.told |= 1 << job; s.deaths[job] = 0;
    for (const w of s.workers) w.has &= ~(1 << job);
  }

  // --- the rules of the worker's end
  // Says what main has not heard. A post() that throws leaves the rest as it was.
  function flush(w) {
    while (!w.left) {
      if (w.asked && !w.wanting && !(is("stopLast") && (w.back !== NONE || w.box.length > 0))) {
        if (!is("noStop")) post(w.up, message(STOP, 0, w.id));
        w.asked = false;
      } else if (w.freed > 0) {
        const n = w.freed;
        if (is("doneForgotten")) w.freed = 0;
        post(w.up, message(DONE, n, w.id));
        w.freed = 0;
      } else if (w.back !== NONE) {
        const job = w.back;
        if (is("backForgotten")) w.back = NONE;
        post(w.up, message(BACK, job, w.id));
        w.back = NONE;
      } else if (!w.wanting && w.box.length > 0 && !is("unwatchKeeps") && !is("lateJobKept")) w.back = w.box.shift();
      else if (w.wanting && !w.asked) {
        if (is("wantForgotten")) w.asked = true;
        post(w.up, message(WANT, 0, w.id));
        w.asked = true;
      } else return;
    }
  }
  function want(w) {
    if (is("wantOnceEver")) { if (w.everAsked && !w.watching) return; w.everAsked = true; }
    w.wanting = true;
    try { flush(w); } catch (x) { if (!w.asked) w.wanting = false; throw x; }
  }
  function wantNoMore(w) {
    w.watching = false; w.wanting = false;
    if (is("lateJobKept")) while (w.box.length > 0) post(w.up, message(BACK, w.box.shift(), w.id));
    flush(w);
  }
  function gets(w) {
    const { type, about, id } = w.down.shift();
    if (w.left) return;
    const later = () => { w.again = true; };
    if (type === ID) {
      if (is("idNotBound") ? w.id !== 0 : about !== w.end) return;
      w.id = id;
      if (w.watching) unlessRefused(() => { want(w); }, later);
      return;
    }
    if (id !== w.id) return;
    if ((is("backUnlessWatching") && !w.watching) || (is("unwatchKeeps") && !w.wanting)) { w.up.push(message(BACK, about, w.id)); return; }
    w.box.push(about);
    unlessRefused(() => { flush(w); }, later);
  }
  function start(w) {
    w.places.push({ job: w.box.shift(), phase: RUNS, end: w.end });
    w.places.sort((a, b) => a.end - b.end || a.job - b.job);
    if (is("doneEarly")) { w.freed++; flush(w); }
  }
  function drain(w, max) {
    if (w.id === 0) { if (is("flagBeforeId")) w.wanting = w.asked = true; return; }
    if (is("drainEndsWatch")) w.watching = false;
    want(w);
    let n = 0;
    if (!is("thrownForgotten")) for (const p of w.places) if (p.phase === THREW && n < max) { p.phase = RUNS; n++; }
    for (; n < max && w.box.length > 0 && held(w) < inflight; n++) start(w);
    if (is("drainSaysStop")) wantNoMore(w);
  }
  function watch(w) {
    w.watching = true;
    for (const p of w.places) if (p.phase === THREW) p.phase = RUNS;
    if (w.id !== 0) want(w);
  }
  // What is unsaid, once more. True: it has given up, and the error comes out.
  function pass(w) {
    w.again = false;
    try { if (w.watching) want(w); else flush(w); w.tries = 0; } catch (x) {
      if (!(x instanceof Refused)) throw x;
      if (is("noRetry")) return false;
      if (++w.tries < TRIES) { w.again = true; return false; }
      w.tries = 0;
      if (is("gaveUpWatches")) return false;
      w.watching = w.wanting = false;
      return true;
    }
    return false;
  }
  function done(w, k) {
    const [p] = w.places.splice(k, 1), over = w.left || p.end !== w.end;
    if (over && !(is("staleDone") && w.id !== 0)) return;
    if ((is("doneOnlyWatching") && !w.watching) || is("doneEarly")) return;
    w.freed++;
    flush(w);
  }
  function dispose(w) {
    w.left = true; w.watching = w.wanting = w.asked = w.again = false; w.tries = 0; w.freed = 0; w.back = NONE; w.box = [];
    w.places = w.places.filter((p) => p.phase !== THREW);
    if (!is("wantBeforeId")) w.id = 0;
    if (!is("leaveSilent")) post(w.up, message(LEFT, w.end));
  }
  function newEnd(w) {
    w.left = false; w.end++; w.watching = w.kind !== "h";
    for (let h = 0; h < cfg.hellos; h++) w.up.push(message(HELLO, w.end));
    if (w.watching && w.id !== 0) want(w);
  }
  // Something is unsaid.
  const owes = (w) => !w.left && w.id !== 0
    && (w.asked !== w.wanting || (w.watching && !w.wanting) || w.freed > 0 || w.back !== NONE || (!w.wanting && w.box.length > 0));

  // --- what may happen next
  const mayStart = (w) => w.watching && w.box.length > 0 && held(w) < inflight;
  const threw = (w) => w.places.some((p) => p.phase === THREW && p.end === w.end);
  const mayDrain = (w) => (w.kind !== "w" || w.asks === WATCHES) && !w.left && !w.silent;
  const mayWatch = (w) => w.kind !== "h" && w.asks !== WATCHES && !w.left && !w.silent && (cfg.rewatch === 1 || threw(w) || w.warned);

  function stepMain() {
    for (let job = 0; job < jobs; job++) if (has(s.givenUp, job) && !is("givenSilent")) {
      step(`the caller hears that job ${job} is given up, and settles it`, (n) => {
        if (n.deaths[job] <= maxReissues) throw new Found("early", `job ${job} is given up after ${n.deaths[job]} losses, maxReissues ${maxReissues}`);
        callerSettles(n, job);
      });
    }
    if (s.pushed < jobs) step(`main pushes job ${s.pushed}`, (n) => { n.open |= 1 << n.pushed; n.queue.push(n.pushed++); stir(n); });
    if (s.owed) step("main tries again at its next call", stir);
  }
  function stepWorker(i) {
    const w = s.workers[i], name = `W${i}${w.kind}`, on = (change) => (n) => { change(n.workers[i], n); };
    for (let job = 0; job < jobs; job++) if (has(w.results, job)) {
      step(`main reads the result of job ${job} from ${name}`, on((v, n) => { v.results &= ~(1 << job); callerSettles(n, job); }));
    }
    if (w.up.length > 0) {
      const { type, about } = w.up[0];
      step(`main gets ${WORD[type]}${type === BACK ? " job " + about : ""} from ${name}`, on((v, n) => { heard(n, v); }));
    }
    // What a thread has posted before its end comes first.
    if (w.run === 2 && !w.gone && w.up.length === 0) step(`main hears that ${name} has ended`, on((v, n) => { v.gone = true; lose(n, v, true); stir(n); }));
    if (w.run !== 1) return;
    if (s.kills < cfg.kills) {
      const terminate = (v, n) => { n.kills++; die(v); v.gone = true; v.up = []; lose(n, v, true); stir(n); };
      step(`main terminates ${name}`, on(terminate), true);
      if (w.results !== 0) step(`main terminates ${name}, its results are lost`, on((v, n) => { v.results = 0; terminate(v, n); }), true);
      step(`${name} ends by itself`, on((v, n) => { n.kills++; die(v); }), true);
    }
    if (w.down.length > 0) step(`${name} gets ${WORD[w.down[0].type]} ${w.down[0].type === ID ? w.down[0].id : w.down[0].about}`, on(gets));
    if (w.again) step(`${name} tries again to say what is unsaid`, on((v) => { if (pass(v)) { v.asks = NOTHING; v.warned = true; } }));
    if (mayStart(w)) step(`${name} starts job ${w.box[0]}`, on((v) => { call(v, () => { start(v); }); }));
    if (mayDrain(w)) {
      const beside = w.asks === WATCHES;     // a watch has to do without it
      const drains = (max) => on((v) => { v.warned = false; call(v, () => { drain(v, max); if (v.id !== 0 && !beside) v.asks = DRAINS; }); });
      step(`${name} drain()`, drains(jobs), beside);
      if (w.places.filter((p) => p.phase === THREW).length + w.box.length > 1) step(`${name} drain(1)`, drains(1), beside);
      if (!beside) step(`${name} never drains again`, on((v) => { v.silent = true; }), true);
    }
    w.places.forEach((p, k) => {
      const present = p.end === w.end && !w.left;
      if (p.phase === RUNS) step(`${name} sends the result of job ${p.job}`, on((v) => { v.places[k].phase = SENT; v.results |= 1 << p.job; }));
      if (p.phase < THREW && present && s.throws < cfg.throws) step(`${name} throws in job ${p.job}`, on((v, n) => {
        n.throws++; v.asks = NOTHING;
        if (is("thrownDropped")) { v.places.splice(k, 1); v.freed++; } else v.places[k].phase = is("thrownStays") && p.phase === SENT ? STAYS : THREW;
        call(v, () => { wantNoMore(v); });
      }), true);
      if (p.phase === SENT) step(`${name} is done with job ${p.job}`, on((v) => { call(v, () => { done(v, k); }); }));
    });
    if (!w.left && w.asks !== NOTHING && s.unwatches < cfg.unwatches) step(`${name} unwatch()`, on((v, n) => {
      n.unwatches++; v.asks = NOTHING;
      call(v, () => { wantNoMore(v); });
    }), true);
    if (mayWatch(w)) step(`${name} watch()`, on((v) => { v.asks = WATCHES; v.warned = false; call(v, () => { watch(v); }); }));
    if (!w.left && s.leaves < cfg.leaves) step(`${name} dispose()`, on((v, n) => {
      n.leaves++; v.asks = NOTHING; v.silent = v.warned = false;
      unlessRefused(() => { dispose(v); }, () => {});
    }), true);
    if (w.left && s.rejoins < cfg.rejoins) step(`${name} makes a new end`, on((v, n) => {
      n.rejoins++;
      if (v.kind !== "h") v.asks = WATCHES;
      call(v, () => { newEnd(v); });
    }), true);
  }
  // A call of the user's code, or a pass: when a post() throws in it, it is made again.
  function call(w, fn) { unlessRefused(fn, () => { w.again = true; }); }
  function die(w) {
    w.run = 2; w.end = 0; w.id = 0; w.left = w.watching = w.wanting = w.asked = w.again = w.silent = w.warned = w.everAsked = false;
    w.tries = 0; w.freed = 0; w.back = NONE; w.box = []; w.places = []; w.asks = NOTHING;
  }

  // --- the verdicts on a state
  function look() {
    let rest = !s.owed, free = false, watcher = false, kept = false;
    s.workers.forEach((w, i) => {
      const more = w.run === 1 && held(w) + w.box.length > inflight;
      if (more) throw new Found("places", `W${i}${w.kind} has ${held(w) + w.box.length} jobs, inflight ${inflight}`);
      // At rest: no message is under way, and no worker would go on by itself. mayStart() is for strictInbox: a watching end starts its box
      // by itself. No row turns red without it.
      if (w.up.length > 0 || w.down.length > 0 || w.again || mayStart(w)) rest = false;
      // A dead worker and an end that left ask for nothing and have no box.
      if (w.asks !== NOTHING && held(w) + w.box.length < inflight) { free = true; if (w.asks === WATCHES) watcher = true; }
      if (w.box.some((job) => !has(s.told, job))) kept = true;
    });
    const twice = s.queue.some((job, at) => has(s.told, job) || s.queue.indexOf(job) !== at);
    if (twice) throw new Found("list", "a job is in the list of those that wait twice, or after it was settled");
    if (!rest) return;
    let out = s.told | s.givenUp;
    for (const w of s.workers) out |= w.has;
    const waits = (~out & ((1 << s.pushed) - 1)) !== 0;
    if (waits && free) throw new Found("waits", "a job waits in main beside an end that asked for one and has a free place");
    if (is("strictInbox") && kept && watcher) throw new Found("inbox", "a job waits in the box of one worker beside another that watches and has a free place");
  }
  // C-31: a job with an end that never drains again is done with, as long as that end was not told to stop, or if its handler threw.
  const excused = (w) => w.silent && !is("strictInbox");
  let kept = 0;
  function isEnd() {
    let keep = 0;
    for (const w of s.workers) {
      if (w.run !== 1 || w.left) continue;                           // main has let go of it, its count of places too
      if (w.out !== held(w) + w.box.length) return false;            // main has every place back that is free
      // All places, also those of an end before this one: thrownStays on r1t needs it.
      if (!excused(w)) { if (w.places.length + w.box.length > 0) return false; continue; }
      // A job that runs is not kept. No row turns red without that: it ends by itself.
      if (w.places.some((p) => p.phase !== THREW || is("strictThrown"))) return false;
      if (w.asks !== NOTHING) for (const job of w.box) keep |= 1 << job;
      for (const p of w.places) keep |= 1 << p.job;
    }
    if ((s.told | keep) !== ALL) return false;
    for (const w of s.workers) if (w.silent) kept = Math.max(kept, w.places.length + w.box.length);
    return true;
  }
  // An end that watches may drain. No row turns red without mayWatch(): watch() is a step of its own, so the state after it is stuck too.
  const isAlive = () => s.workers.some((w) => w.run === 1 && (mayDrain(w) || mayWatch(w)));

  // --- equal states become one: what nothing that comes later can tell apart is made the same
  function normalize(n) {
    for (const w of n.workers) {
      if (w.again && !owes(w)) { w.again = false; w.tries = 0; }
      if (w.run === 2 || (w.left && n.rejoins === cfg.rejoins)) w.down = [];
      if (w.gone) { w.known = 0; w.ids = 0; }
    }
  }
  const digits = (...list) => String.fromCharCode(...list.map((x) => 48 + x));
  const channel = (list) => { let r = ""; for (const m of list) r += digits(m.type, m.about, m.id); return r + "|"; };
  function workerKey(w) {
    let r = w.kind + digits(
      w.rank, w.run, w.end, w.id, w.freed, w.back, w.asks, w.known, w.ids, w.given, w.out, w.results, w.owns, w.has, w.tries,
      w.left | w.watching << 1 | w.wanting << 2 | w.asked << 3 | w.again << 4,
      w.everAsked | w.gone << 1 | w.on << 2 | w.wants << 3 | w.silent << 4 | w.warned << 5, ...w.box) + "|";
    for (const p of w.places) r += digits(p.job, p.phase, p.end);
    return r + "|" + channel(w.up) + channel(w.down);
  }
  // Workers of one kind that have done nothing different can be exchanged.
  const keyOf = (n) => digits(
    n.pushed, n.open, n.givenUp, n.owed | 0, n.kills, n.leaves, n.rejoins, n.unwatches, n.throws, n.fails, n.told,
    ...n.spent, ...n.deaths, ...n.queue) + "/" + n.workers.map(workerKey).sort().join("/");

  // --- the walk
  const numbers = new Map(), waiting = [], parent = [], label = [], from = [], to = [], ends = [], alive = [];
  let here = -1, s = null;
  function number(n, name) {
    normalize(n);
    const key = keyOf(n);
    let id = numbers.get(key);
    if (id !== undefined) return id;
    id = waiting.length;
    if (id >= LIMIT) throw new Found("open", `more than ${LIMIT} states`);
    numbers.set(key, id); waiting.push(n); parent.push(here); label.push(name);
    return id;
  }
  // harm: nobody may count on this step. The walk takes it, but the way to the end must not need it.
  function step(name, change, harm = false) {
    attempt(name, change, harm, -1);
    const all = posts;
    if (s.fails < cfg.fails) for (let p = 0; p < all; p++) attempt(`${name}; post ${p + 1} throws`, change, true, p);
  }
  function attempt(name, change, harm, failing) {
    const n = copy(s);
    posts = 0; refuse = failing;
    if (failing >= 0) n.fails++;
    try { change(n); } catch (x) { if (x instanceof Found) x.last = name; throw x; }
    const id = number(n, name);
    if (!harm && id !== here) { from.push(here); to.push(id); }
  }

  const row = { verdict: "PASS", kind: "", text: "", trace: [] };
  try {
    for (const ranks of orders(cfg.workers.length)) number(newState(ranks), "start");
    for (here = 0; here < waiting.length; here++) {
      s = waiting[here]; waiting[here] = null;
      ends[here] = isEnd(); alive[here] = isAlive();
      look();
      stepMain();
      for (let i = 0; i < s.workers.length; i++) stepWorker(i);
    }
    const open = deadEnds(waiting.length, from, to, ends).find((id) => alive[id]);
    if (open !== undefined) { here = open; throw new Found("stuck", "a job or a place never comes back though a worker still watches or drains"); }
  } catch (x) {
    if (!(x instanceof Found)) throw x;
    row.kind = x.kind; row.text = x.kind + ": " + x.text; row.verdict = x.kind === "open" ? "LIMIT" : "FAIL";
    if (row.verdict === "FAIL") {
      if (x.last !== "") row.trace.push(x.last);
      for (let h = here; parent[h] >= 0; h = parent[h]) row.trace.push(label[h]);
      row.trace.reverse();
    }
  }
  return Object.assign(row, { states: waiting.length, edges: from.length, kept });
}

// Every order of 0 .. n - 1.
function orders(n) {
  if (n === 0) return [[]];
  const all = [];
  for (const o of orders(n - 1)) for (let at = 0; at < n; at++) all.push([...o.slice(0, at), n - 1, ...o.slice(at)]);
  return all;
}
// The states from which no order of steps leads to an end, lowest first.
function deadEnds(count, from, to, ends) {
  const first = new Int32Array(count + 1), back = new Int32Array(from.length), ok = new Uint8Array(count), todo = [], dead = [];
  for (const x of to) first[x + 1]++;
  for (let i = 0; i < count; i++) first[i + 1] += first[i];
  const at = first.slice();
  for (let e = 0; e < from.length; e++) back[at[to[e]]++] = from[e];
  for (let i = 0; i < count; i++) if (ends[i]) { ok[i] = 1; todo.push(i); }
  while (todo.length > 0) {
    const i = todo.pop();
    for (let e = first[i]; e < first[i + 1]; e++) if (!ok[back[e]]) { ok[back[e]] = 1; todo.push(back[e]); }
  }
  for (let i = 0; i < count; i++) if (!ok[i]) dead.push(i);
  return dead;
}

// --- the self-check: does the search for dead ends find those, and only those? ---------------
// Small graphs by hand: what it is, the number of states, the steps [from, to], the ends, the states it must name.
function selfCheck() {
  const runs = [
    ["a way to the end", 3, [[0, 1], [1, 2]], [2], ""],
    ["a branch with no step on", 3, [[0, 1], [0, 2]], [2], "1"],
    ["a ring that has no way out", 4, [[0, 1], [1, 2], [2, 1], [0, 3]], [3], "1 2"],
    ["a ring with a way out", 4, [[0, 1], [1, 2], [2, 1], [2, 3]], [3], ""],
    ["a step leads away from the end, not to it", 2, [[1, 0]], [1], "0"],
    ["no end at all", 2, [[0, 1]], [], "0 1"],
  ];
  let bad = 0;
  for (const [what, count, steps, last, want] of runs) {
    const ends = Array.from({ length: count }, (_, i) => last.includes(i));
    const got = deadEnds(count, steps.map((e) => e[0]), steps.map((e) => e[1]), ends).join(" ");
    if (got === want) continue;
    bad++;
    console.log(`FAIL self-check "${what}": ${got || "none"}`);
  }
  const all = new Set(orders(3).map((o) => o.join("")));
  if (all.size !== 6) { bad++; console.log(`FAIL self-check "the orders of 3": ${[...all].join(" ")}`); }
  if (bad === 0) console.log(`ok   self-check of the search: ${runs.length + 1} runs by hand`);
  return bad;
}

// --- the table ----------------------------------------------------------------
// pin: [kind, states, edges], or null. True: the row is as pinned, or, with no pin, it passes.
function runRow(preset, variant, pin, trace) {
  const t0 = Date.now(), r = explore(preset, variant), sec = ((Date.now() - t0) / 1000).toFixed(1);
  const good = pin === null ? r.kind === "" : r.kind === pin[0] && r.states === pin[1] && r.edges === pin[2];
  const found = r.text === "" ? "" : ` ${r.text}` + (r.verdict === "FAIL" ? `, after ${r.trace.length} steps` : "");
  const walked = `${r.states} states, ${r.edges} edges, most kept by a silent end ${r.kept}, ${sec} s`;
  console.log(`${good ? "ok  " : "FAIL"} ${preset}${variant ? " " + variant : ""}: ${r.verdict}${found} | ${walked}${pin ? "" : " | no pin"}`);
  if (pin && !good) console.log(`       pinned: ${pin[0] === "" ? "PASS" : "FAIL " + pin[0]}, ${pin[1]} states, ${pin[2]} edges`);
  if (trace) for (const step of r.trace) console.log("       " + step);
  return good;
}
function pinOf(preset, variant) {
  if (variant === "" && Object.hasOwn(PINS, preset)) return ["", ...PINS[preset]];
  const b = [...BROKEN, ...LIMITS].find((x) => x[0] === variant && x[1] === preset);
  return b ? b.slice(2) : null;
}

function usage(why) {
  console.error(`mq-model-fallback: ${why}
usage: node test/tools/mq-model-fallback.mjs [--long] [--trace] [--only <preset> [variant]]
presets:  ${Object.keys(PRESETS).join(" ")}
variants: ${Object.keys(VARIANTS).join(" ")}`);
  return 2;
}
function main(args) {
  const on = new Set();
  let only = null;
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === "--long" || a === "--trace") { on.add(a); continue; }
    if (a !== "--only") return usage("unknown argument " + a);
    if (only !== null) return usage("--only twice");
    only = [args[++i], ""];
    if (!Object.hasOwn(PRESETS, only[0] ?? "")) return usage("unknown preset " + only[0]);
    if (i + 1 < args.length && !args[i + 1].startsWith("--")) only[1] = args[++i];
    if (only[1] !== "" && !Object.hasOwn(VARIANTS, only[1])) return usage("unknown variant " + only[1]);
  }
  const long = on.has("--long"), trace = on.has("--trace");
  if (only !== null && long) return usage("--long is for the table, not for --only");
  if (only !== null) return runRow(only[0], only[1], pinOf(only[0], only[1]), trace) ? 0 : 1;

  const t0 = Date.now();
  let bad = selfCheck(), rows = 0;
  const run = (preset, variant) => {
    if (!Object.hasOwn(PRESETS, preset)) return;       // counted below
    const pin = pinOf(preset, variant);
    rows++;
    if (pin === null) { bad++; console.log(`FAIL ${preset} ${variant}: no pin, not run`); } else if (!runRow(preset, variant, pin, trace)) bad++;
  };
  // A preset or a variant that nobody put into the table is a hole in it, and so is a name in the table that is no preset.
  const others = [...BROKEN, ...LIMITS];
  for (const p of new Set([...Object.keys(PINS), ...LONG, ...others.map((b) => b[1])])) {
    if (!Object.hasOwn(PRESETS, p)) { bad++; console.log(`FAIL ${p} is in the table and is no preset`); }
  }
  for (const v of Object.keys(VARIANTS)) if (!others.some((b) => b[0] === v)) { bad++; console.log(`FAIL variant ${v} is in no row`); }
  for (const p of Object.keys(PRESETS)) if (!LIMITS.some((b) => b[0] === "" && b[1] === p) && (long || !LONG.includes(p))) run(p, "");
  for (const b of others) run(b[1], b[0]);
  if (!long) console.log(`only with --long: ${LONG.join(" ")}`);
  console.log(`${bad === 0 ? "GREEN" : "RED"} mq-model-fallback: ${rows} rows, ${bad} bad, ${((Date.now() - t0) / 1000).toFixed(1)} s`);
  return bad === 0 ? 0 : 1;
}

process.exitCode = main(process.argv.slice(2));
