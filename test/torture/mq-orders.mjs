// test/torture/mq-orders.mjs -- tier MQO: the orders of small mpmc() scenarios, recovery
// included. It is a program of its own:
//
//   node test/torture/mq-orders.mjs                      the tier: rows, controls, self-checks
//   node test/torture/mq-orders.mjs --long               the tier, then the long rows
//   node test/torture/mq-orders.mjs --only <row,row>     these rows alone
//   node test/torture/mq-orders.mjs --replay <row> "<trace>"   one order alone, as a bad row prints it
//
//   --build <file>    the text under test, instead of this tree's Worker.js
//   --mutant <id>     that text with one CONTROLS splice; alone, it walks the control's row
//   --stop            a terminated worker stops at once (see below); with --only, --mutant, --replay
//   --bound <n>       forced switches allowed, instead of the row's own; with --only or --mutant
//   --threads <n>     worker threads for the rows (default 4; 1 = none, all in this thread)
//   --pins            print the PINS table for this text (tier rows, with --long the long ones too)
//
// Exit 0 = green, 1 = a bad order or a failed check, 2 = usage, or a trace that is not possible.
//
// How it works. The text of mpmcShape, makeMpmcWorker, mpmc and the three functions mpmc shares
// with the mode without shared memory (that mode is not walked) is cut out of Worker.js. Each
// Atomics call in it becomes a `yield`, and each function that reaches one a generator. A name
// that is missing from the lists in build() cannot pass in silence: `yield` is a syntax error in
// strict code outside a generator. A call of such a function through a variable needs an edit in
// build(): without it the text still builds, and the check "rewritten" fails. Main and one to
// three workers then run in this one thread, on real SharedArrayBuffers, one step at a time. A
// step is one Atomics call and the plain code behind it, up to the next one. The start of an
// operation, a message, a wake and the task a worker posts to itself are events of their own. The
// walk is depth first over the events that are
// possible, but for two kinds that only repeat orders (see enabled()): others before a load
// of GEN or of the three words before it, which never change once a memory is posted (a text that
// writes them later gets the verdict "constant"); and most of the moments at which a terminated
// worker may stop. The check `skipped` walks some rows with and without them. So a row without
// `bound` stands for every order; a row with one only for the orders with at most that many
// forced switches (away from a thread that is inside an operation).
//
// Two orders that end in the same state are walked on once. The state is: for each thread the
// history of what it saw (every value WITH the write it came from), the shared words with their
// last writers, and the queue of the waits. The check `sameState` compares merged states in full.
//
// Every row runs with race clocks. A plain access that no Atomics pair orders against a write is
// a verdict of its own ("race"). It also makes the steps right: only without a race may a plain
// access move along with the atomic beside it.
//
// terminate(). The thread of a worker is not gone when terminate() returns. So a terminated
// worker GOES ON for any number of steps, and stops at any one of them; nothing it sends arrives
// (row.late: its results still do). With "/stop" behind the name of a row it stops at the call:
// fewer orders, and each one is among those of the other way. ROWS says for each row which way
// the tier and --long walk it. The tier takes "/stop" where the other way is slow; what it leaves
// out there, a worker that goes on, is walked by --long.
//
// Verdicts:
//   race      a plain access that nothing orders
//   threw     an error nobody injected
//   payload   a job with a wrong length or wrong words, or under the ticket of another
//   twice     a job ran more often than its throws, lost workers and nameless claims allow
//   inflight  a worker has more jobs than it has places
//   settle    main refused the first result of a job, or took a second one
//   given     takeExhausted() names a job it may not name
//   code      push() returned a code that has no reason here
//   posted    main posted to a terminated worker
//   constant  GEN or one of the three words before it is written after its memory was posted
//   owner     main found OWNER 0 in a sealed memory, and nobody is claiming that slot
//   range     a position or EPOCH has left [0, 2^30)
//   waiters   WAITERS is not the number of waits
//   unwoken   a job lies in the ring, main is in no operation, and nobody has notified the wait of a
//             watching worker that has a place for it. Judged behind every step, not only at rest
//   asleep    a watching worker rests beside a job it has a place for, or a wait outlives its memory
//   notarmed  a watching worker rests, and does not wait
//   watching  `watching` is not what the calls made it
//   attached  a worker that is in the queue has no memory
//   workers   `workers` is not the number of workers in the queue
//   ended     a worker lives on after main's dispose()
//   lost      a job was accepted and never settled, or ran too few times
//   pending / held / full   what is left when every job is over: jobs, slots, or no room
//   endless   an order that does not come to rest
//
// What this tier cannot see:
// 1. Time. A worker whose thread is busy is one that takes no step while others do. The walk has
//    all such orders, but none of them says how long a job waited. Of the verdicts on sleeping
//    only `unwoken` is judged before all is quiet: each free worker is woken for a job, whoever else is busy. That it then
//    runs the job while another thread is blocked: test/mpmc-wake.test.js, on real threads.
//    Long mixes are not walked in every order either: see the rows with `bound`.
// 2. Weak memory is covered only through "no race, so sequentially consistent", and the race
//    clocks see only the orders of the rows here.
// 3. Recovery IS walked: a terminated worker, one that leaves, two losses, a job held over a
//    generation, one failed allocation, maxReissues 0. Not walked: maxReissues above 0, a second
//    allocation that fails, a handle that is joined a second time, a worker that ends by itself
//    before terminate(), foreign code that calls back into main (a getter in the source of a
//    push(), a post(), an off()), a post() or an off() that throws, a refusal (lw:mq:no), the
//    stack limit anywhere (so not the catch block of push(), a wake-up that is owed, or the
//    order of the writes in queue() and settle(); nor place(), the commit of recover() or a
//    dispose() that is cut short: test/mpmc*.test.js have those), a failure BEHIND the seal,
//    and the mode without shared memory.
// 4. Browsers, real wakes and their timing, an engine that wakes inside notify(), a post() that
//    delivers inside itself, f64, a capacity above 4, more than two words, V8's compiled code.
// 5. What one thread does alone (return values, option checks): the unit tests own that.
// 6. That a recovery that fails wakes the others (`rouse(old)` in recover()): no order gets
//    a verdict without it, only the pins of five owed rows move. They need it only for a wake that a push() owes, so behind the stack limit:
//    test/mpmc-recovery.test.js has it.

import { Worker as NodeWorker, isMainThread, parentPort, workerData } from "node:worker_threads";
import { readFileSync, realpathSync } from "node:fs";
import { fileURLToPath } from "node:url";

// harness.mjs shadows the global URL, so resolve paths via import.meta.resolve.
const SELF = fileURLToPath(import.meta.url);
const WORKER_JS = fileURLToPath(import.meta.resolve("../../Worker.js"));
const log = (s) => process.stderr.write(s + "\n");
class UsageError extends Error {}

const RealI32 = Int32Array, RealF64 = Float64Array, RealSab = SharedArrayBuffer;
const STATE_CAP = 3000000, STATE_CAP_LONG = 14000000;   // a Set holds 2^24 at most
const STEP_CAP = 2000;                                  // steps of one order
const JOB = "job";                                      // the message of an error that a job throws on purpose

// ---------------------------------------------------------------------------
// ROWS. To add one, write its operations, one letter each:
//   main     M  make the queue        1 2 3  join that worker     P  push one job   X  dispose()
//            a b c  terminate() worker 1, 2, 3
//   worker   M  make its end          W  watch()   U  unwatch()   D  drain()        d  drain(1)
//            N  done() for the job it holds longest               X  dispose()
//
//   setup    whole operations before the walk, "<thread><letter>"; ~ delivers everything
//   p        the operations of main, worker 1, worker 2 .. during the walk
//   how      how onJob ends, one letter per job id, the last one for all that follow:
//            u undefined   h true, the result is sent at once   s true, the result is sent before done()
//            t throws once   T throws twice   d calls done() inside, then returns undefined
//   inflight places per worker (1)     most      maxReissues (not set)
//   at       first position of the ring (0)      small  the budget of a pass, instead of 128
//   scrib    the handler writes into its view    look   a step in the middle of the handler
//   late     the results of a terminated worker still arrive
//   failAt   the n-th allocation of a queue memory fails
//   bound    forced switches allowed (a switch away from a thread inside an operation)
//   tier / long    where the row runs: "all" (a terminated worker goes on), "stop", or not at all
//   need     marks that one order at least must reach, whatever the text is
// ---------------------------------------------------------------------------
const UP1 = "0M 1M 01 ~", UP2 = "0M 1M 2M 01 02 ~", UP3 = "0M 1M 2M 3M 01 02 03 ~";
const LAST = 0x3FFFFFFF;                                // the last position before the wrap
const DEQ = "CAS lost on DEQ", NE = "not-equal", BACK = "taken back", OWN0 = "owner 0";
const AGAIN = "re-issued", KEPT = "kept", LATEW = "late waker", TWO = "second result";

export const ROWS = {
  // --- the ring: claim against claim, claim against push, a cell that is used again
  push1: { cap: 2, workers: 1, setup: UP1, p: ["PP", "DD"], tier: "all" },
  push2: { cap: 2, workers: 2, setup: UP2, p: ["PP", "D", "D"], tier: "all", need: [DEQ] },
  claim2: { cap: 2, workers: 2, setup: UP2 + " 0P 0P", p: ["", "D", "D"], tier: "all", need: [DEQ] },
  lap: { cap: 2, workers: 1, setup: UP1 + " 0P 0P", p: ["PP", "D"], tier: "all", need: ["FULL"] },
  lap2: { cap: 2, workers: 2, setup: UP2 + " 0P 0P", p: ["P", "d", "d"], tier: "all", need: ["FULL", DEQ] },
  held: { cap: 2, workers: 1, setup: UP1, p: ["PP", "DN"], how: "hu", tier: "all" },
  look: { cap: 2, workers: 1, setup: UP1 + " 0P 0P", p: ["PP", "D"], look: true, tier: "all", need: ["FULL"] },
  wrap: { cap: 2, workers: 2, at: LAST, setup: UP2, p: ["PP", "D", "D"], tier: "all", need: [DEQ] },
  // --- going to sleep, the wake of all
  arm: { cap: 2, workers: 1, setup: UP1, p: ["P", "W"], tier: "all", need: [NE, "woken"] },
  arm2: { cap: 2, workers: 2, setup: UP2 + " 1W ~", p: ["P", "", "W"], tier: "all", need: [DEQ, NE] },
  asleep: { cap: 2, workers: 1, setup: UP1 + " 1W ~", p: ["PP", ""], tier: "all", need: [NE, "woken"] },
  // Left out: orders with more than 3 forced switches, and in wrapW with more than 2. The walk of
  // all of them does not end in ten minutes. unw and unww have one job, two sleepers, every order.
  asleep2: { cap: 2, workers: 2, bound: 3, setup: UP2 + " 1W 2W ~", p: ["PP", "", ""], long: "all", need: [DEQ, NE] },
  wrapW: { cap: 2, workers: 2, bound: 2, at: LAST, setup: UP2 + " 1W 2W ~", p: ["PP", "", ""], long: "all", need: [DEQ, NE] },
  // Three sleepers, one job. Left out in `three`: orders with more than 2 forced switches.
  three: { cap: 2, workers: 3, bound: 2, setup: UP3 + " 1W 2W 3W ~", p: ["P", "", "", ""], tier: "all", need: [DEQ, "woken"] },
  threeAll: { cap: 2, workers: 3, setup: UP3 + " 1W 2W 3W ~", p: ["P", "", "", ""], long: "all", need: [DEQ, "woken"] },
  unw: { cap: 2, workers: 2, setup: UP2 + " 1W 2W ~", p: ["P", "U", ""], tier: "all", need: ["woken"] },
  unww: { cap: 2, workers: 2, setup: UP2 + " 1W 2W ~", p: ["P", "UW", ""], tier: "all", need: [DEQ] },
  unwArm2: { cap: 2, workers: 2, setup: UP2 + " 1W ~", p: ["P", "U", "W"], long: "all", need: [DEQ, NE] },
  // One of the two that are woken drains by hand, and has no place for the second job.
  byhand2: { cap: 2, workers: 2, setup: UP2 + " 2W 1W ~", p: ["PP", "D", ""], how: "hh", tier: "all", need: [DEQ, NE] },
  // --- how a job ends
  thr: { cap: 2, workers: 1, setup: UP1 + " 1W ~", p: ["PP", "W"], how: "tu", tier: "all", need: ["throw", "a throw left"] },
  thr1: { cap: 2, workers: 2, setup: UP2 + " 1W 2W ~", p: ["P", "W", ""], how: "t", tier: "all", need: ["throw", "a throw left", DEQ] },
  thrT: { cap: 2, workers: 2, setup: UP2 + " 1W 2W ~", p: ["P", "W", ""], how: "T", tier: "all", need: ["throw", "a throw left", DEQ] },
  thr2: { cap: 2, workers: 2, setup: UP2 + " 1W 2W ~", p: ["PP", "W", ""], how: "Tu", long: "all", need: ["throw", "a throw left", DEQ, NE] },
  hold: { cap: 2, workers: 1, setup: UP1 + " 1W ~", p: ["PP", "N"], how: "hu", tier: "all", need: [NE] },
  holdD: { cap: 2, workers: 1, setup: UP1 + " 1W ~", p: ["PP", "DN"], how: "hu", tier: "all", need: [NE] },
  inner: { cap: 2, workers: 1, setup: UP1, p: ["PP", "W"], how: "dd", tier: "all", need: [NE] },
  // --- the handshake, the ends, the budget of a pass
  shake: { cap: 2, workers: 1, setup: "0M", p: ["1P", "MW"], tier: "all", need: [NE] },
  shake2: { cap: 2, workers: 2, setup: "0M 0P", p: ["12", "MD", "MD"], tier: "all", need: [DEQ] },
  endD: { cap: 2, workers: 1, setup: UP1 + " 0P", p: ["PX", "D"], tier: "all", need: [DEQ, BACK] },
  endW: { cap: 2, workers: 1, setup: UP1 + " 1W ~", p: ["PX", ""], tier: "all", need: [DEQ, NE, BACK] },
  endA: { cap: 2, workers: 2, setup: UP2 + " 2W ~", p: ["X", "W", ""], tier: "all", need: [NE] },
  end3: { cap: 2, workers: 3, setup: UP3 + " 1W 2W 3W ~", p: ["X", "U", "", ""], long: "all", need: ["woken"] },
  leave: { cap: 2, workers: 2, setup: UP2 + " 1W 2W ~", p: ["P", "X", ""], tier: "all", need: [OWN0, BACK, AGAIN] },
  turn: { cap: 2, workers: 1, small: 1, setup: UP1 + " 0P", p: ["P", "W"], tier: "all", need: ["turn"] },
  // Left out: orders with more than 2 forced switches. turnU has two workers and every order.
  turn3: { cap: 4, workers: 3, small: 1, bound: 2, setup: UP3 + " 1W 3W ~", p: ["P", "U", "d", ""], long: "all", need: ["turn", DEQ] },
  turnU: { cap: 4, workers: 2, small: 1, setup: UP2 + " 1W 2W ~", p: ["P", "dU", ""], tier: "all", need: ["turn"] },
  turnX: { cap: 4, workers: 2, small: 1, setup: UP2 + " 1W 2W ~", p: ["P", "dX", ""], long: "all", need: ["turn", OWN0] },
  // --- recovery: a worker is terminated beside one that lives
  die: { cap: 2, workers: 2, setup: UP2 + " 0P 0P", p: ["a", "d", ""], tier: "all", need: [OWN0, BACK, AGAIN, DEQ] },
  // The slots have been used: a mark of the last job must not pass for one of this job.
  dieUsed: { cap: 2, workers: 2, setup: UP2 + " 0P 0P 2D ~ 0P 0P", p: ["a", "d", ""], tier: "all", need: [OWN0, BACK, AGAIN, DEQ] },
  dieD: { cap: 2, workers: 2, setup: UP2 + " 0P 0P", p: ["a", "d", "D"], scrib: true, tier: "stop", long: "all", need: [OWN0, BACK, AGAIN, TWO] },
  dieS: { cap: 2, workers: 2, setup: UP2 + " 2W ~ 0P 0P", p: ["a", "d", ""], scrib: true, long: "all", need: [OWN0, BACK, AGAIN] },
  // Who sleeps when W1 is terminated: the one that lives, W1 itself, both.
  dieW1: { cap: 2, workers: 2, setup: UP2 + " 2W ~", p: ["Pa", "d", ""], tier: "stop", long: "all", need: [OWN0, LATEW, AGAIN, NE] },
  dieW2: { cap: 2, workers: 2, setup: UP2 + " 1W ~", p: ["Pa", "", "d"], tier: "stop", long: "all", need: [OWN0, AGAIN] },
  dieW: { cap: 2, workers: 2, setup: UP2 + " 1W 2W ~", p: ["Pa", "", ""], long: "all", need: [OWN0, LATEW, AGAIN, NE] },
  dieP: { cap: 2, workers: 2, setup: UP2 + " 0P", p: ["aP", "d", "D"], scrib: true, tier: "all", need: [OWN0, AGAIN] },
  dieLate: { cap: 2, workers: 2, setup: UP2 + " 0P 0P", p: ["a", "d", "d"], late: true, tier: "stop", long: "all", need: [OWN0, AGAIN, TWO] },
  dieX: { cap: 2, workers: 2, setup: UP2 + " 2W ~ 0P", p: ["aX", "d", ""], long: "all", need: [OWN0, LATEW] },
  dieArm: { cap: 2, workers: 2, setup: UP2, p: ["Pa", "d", "W"], long: "all", need: [OWN0, NE] },
  dieArm1: { cap: 2, workers: 2, setup: UP2, p: ["a", "", "W"], tier: "all", need: [NE] },
  spawn: { cap: 2, workers: 2, setup: "0M 1M 01 ~ 0P 0P", p: ["a2", "d", "MW"], tier: "stop", long: "all", need: [OWN0, AGAIN] },
  // --- a job that is held while the memory is replaced
  kept: { cap: 2, workers: 2, setup: UP2 + " 0P 0P 2d", p: ["a", "d", "N"], how: "su", scrib: true, tier: "all", need: [KEPT, "kept mark"] },
  again: { cap: 2, workers: 2, setup: UP2 + " 0P", p: ["a", "", "ddN"], how: "s", inflight: 2, scrib: true, tier: "all", need: ["claimed again"] },
  keptP: { cap: 2, workers: 2, setup: UP2 + " 0P 2d 0P", p: ["aP", "", "ND"], how: "hu", scrib: true, tier: "all", need: [KEPT, "FULL"] },
  keptS: { cap: 2, workers: 2, setup: UP2 + " 0P 2d 0P", p: ["aP", "", "ND"], how: "su", scrib: true, tier: "all", need: [KEPT, "FULL"] },
  // Two jobs are held, main fills the new memory, and the marks of the old one come late.
  oldMark: { cap: 2, workers: 2, inflight: 2, setup: UP2 + " 0P 0P 1d 2d ~", p: ["aPPPP", "", "ddN"], how: "uhuh", tier: "all", need: ["FULL"] },
  // --- two losses, so a third memory
  two: { cap: 2, workers: 3, setup: UP3 + " 0P 0P", p: ["ab", "d", "d", ""], long: "all", need: [OWN0, AGAIN] },
  twoW: { cap: 2, workers: 3, setup: UP3 + " 3W ~", p: ["Pab", "", "", ""], long: "all", need: [LATEW] },
  gen3: { cap: 2, workers: 3, setup: UP3 + " 0P", p: ["ab", "", "", "dN"], how: "s", scrib: true, tier: "all", need: [OWN0, KEPT] },
  leftA: { cap: 2, workers: 3, setup: UP3 + " 0P 0P", p: ["b", "dX", "d", ""], long: "all", need: [OWN0, AGAIN] },
  // --- a worker leaves by itself
  left: { cap: 2, workers: 2, setup: UP2 + " 0P 0P", p: ["", "dX", "D"], how: "su", tier: "all", need: [OWN0, BACK, AGAIN] },
  leftN: { cap: 2, workers: 2, setup: UP2 + " 0P", p: ["PP", "dXN", ""], how: "hu", tier: "all", need: ["FULL"] },
  leftS: { cap: 2, workers: 2, setup: UP2 + " 0P", p: ["P", "dXN", "d"], how: "su", tier: "all", need: [OWN0, AGAIN] },
  leftG: { cap: 2, workers: 2, setup: UP2 + " 0P 0P", p: ["", "dX", "d"], how: "su", most: 0, tier: "all", need: [OWN0, AGAIN] },
  // --- a recovery that is owed (its allocation failed), maxReissues, the wrap
  // The same three, and both without a push.
  owedW1: { cap: 2, workers: 2, setup: UP2 + " 2W ~", p: ["Pa", "", ""], failAt: 2, tier: "all", need: ["no memory", LATEW] },
  owedW2: { cap: 2, workers: 2, setup: UP2 + " 1W ~", p: ["Pa", "", ""], failAt: 2, tier: "all", need: ["no memory", OWN0] },
  owedWW: { cap: 2, workers: 2, setup: UP2 + " 1W 2W ~", p: ["a", "", ""], failAt: 2, tier: "all", need: ["no memory", LATEW] },
  owedW: { cap: 2, workers: 2, setup: UP2 + " 1W 2W ~", p: ["Pa", "", ""], failAt: 2, long: "all", need: ["no memory", LATEW, OWN0] },
  owedP: { cap: 2, workers: 2, setup: UP2 + " 0P 0P", p: ["aP", "d", "d"], failAt: 2, tier: "stop", long: "all", need: ["no memory", "FULL"] },
  owedX: { cap: 2, workers: 2, setup: UP2 + " 0P", p: ["aX", "d", "d"], failAt: 2, tier: "all", need: ["no memory"] },
  given: { cap: 2, workers: 2, setup: UP2 + " 0P 0P", p: ["a", "d", "d"], most: 0, tier: "all", need: ["given", OWN0] },
  wrapG: { cap: 2, workers: 2, at: LAST, setup: UP2 + " 0P 0P", p: ["a", "d", "d"], tier: "stop", long: "all", need: [OWN0, AGAIN] },
};

// What each row reaches on the text of this tree: [end states, states]. A row that got smaller
// in silence fails on it. The numbers belong to one text: see PINS_MOVED.
const PINS = {
  push1: [29, 736], push2: [497, 16590], claim2: [216, 7051], lap: [39, 715], lap2: [228, 3999], held: [5, 170],
  look: [39, 866], wrap: [497, 16590], arm: [30, 1130], arm2: [1208, 92372], asleep: [100, 4545], three: [828, 79975],
  unw: [110, 8171], unww: [396, 31228], byhand2: [1031, 53391], thr: [104, 4786], thr1: [80, 4479], thrT: [34, 1143],
  hold: [103, 4687], holdD: [419, 19138],
  inner: [1891, 89930], shake: [346, 14322], shake2: [2051, 130740], endD: [74, 2209], endW: [26, 931],
  endA: [75, 2056], leave: [1414, 82637], turn: [92, 4790], turnU: [400, 36326], die: [106, 1266], dieUsed: [106, 1266],
  "dieD/stop": [1677, 53793], "dieW1/stop": [524, 24912], "dieW2/stop": [376, 9637], dieP: [670, 36387],
  "dieLate/stop": [796, 21656], dieArm1: [6, 228], "spawn/stop": [436, 15537], kept: [176, 3164], again: [40, 837],
  keptP: [153, 8368], keptS: [142, 8020], oldMark: [60, 3165], gen3: [432, 27645], left: [70, 2339], leftN: [6, 653],
  leftS: [122, 7913], leftG: [64, 1731], owedW1: [16, 524], owedW2: [180, 580], owedWW: [48, 493],
  "owedP/stop": [812, 38624], owedX: [175, 4362], given: [4509, 89942], "wrapG/stop": [708, 17882],
  asleep2: [44284, 3802201], wrapW: [6696, 485488], threeAll: [14472, 2009225], unwArm2: [1337, 110928],
  thr2: [6268, 428880], end3: [4704, 243283], turn3: [461, 82429], turnX: [6236, 385242], dieD: [7607, 209934],
  dieS: [34780, 1681974], dieW1: [980, 43682], dieW2: [2263, 38099], dieW: [76849, 2175961], dieLate: [5789, 155137],
  dieX: [12723, 509372], dieArm: [16088, 697465], spawn: [4616, 169523], two: [61511, 5321774], twoW: [4710, 431239],
  leftA: [10512, 1520270], owedW: [114462, 1626680], owedP: [4793, 133462], wrapG: [4509, 96452],
};
const PINS_MOVED = "No order of this row got a verdict, its race clocks compared something and every mark in `need` was reached; nothing else was" +
  " checked, and the number of orders is not the pinned one. If mpmc() was changed on purpose, find out why each number moved, then run this file" +
  " with --pins --long and put its table in place of PINS. A row that got much smaller is a fault of the row, not a new pin.";

// ---------------------------------------------------------------------------
// CONTROLS. One fault each, on the cheapest row that shows it, with the verdict it must get.
// An anchor must be found exactly once. mode: "all" (the default) or "stop", as for a row.
// rest: without the verdict `unwoken`, which comes first wherever a job lies beside a sleeper.
// ---------------------------------------------------------------------------
const CLAIM_CAS = "var q = Atomics.compareExchange(h, 0, p, (p + 1) & 0x3FFFFFFF);";
const PUT_CELL = "h[c + 1] = cur[s];\n      Atomics.store(h, c, (p + 1) & 0x3FFFFFFF);";
const PUT_COPY = "      for (let k = 0; k < n; k++) v[o + k] = m[o + k];\n", PUT_LEN = "h[TW + a + 1] = n;\n        Atomics.store(h, TW + a, 0);";
const PUSH_DONE = "      use[s] = (use[s] + 1) & useMask;\n";
const REL = "Atomics.store(h, 160 + ((cellp & mask) << 1), (cellp + cap) & 0x3FFFFFFF);";
const ALIVE = "if (alive.has(w)) {", HELD_AGAIN = "if (tix[j] === t) { marks[j] = h; who[j] = who[i]; drop(i); return true; }";
const LEFT = "    const had = m.w !== 0;\n    lose(m, false);\n", TELL_ALL = "        all.forEach((e) => { tell(e, errs); });";   // the indent: mode "transfer" has the same words

const WAKE_ALL = "Atomics.notify(h, 64);\n    }\n    return true;", WAKE_ONE = "Atomics.notify(h, 64, 1);\n    }\n    return true;";

export const CONTROLS = [
  // --- races
  { id: "ticketLate", row: "held", want: "race", why: "the ticket is written behind its cell's release",
    edits: [[PUT_CELL, "Atomics.store(h, c, (p + 1) & 0x3FFFFFFF);\n      h[c + 1] = cur[s];"]] },
  { id: "payloadLate", row: "held", want: "race", why: "the payload is copied after the push is out",
    edits: [[PUT_COPY, ""], [PUSH_DONE, PUSH_DONE + PUT_COPY]] },
  { id: "lengthLate", row: "held", want: "race", why: "LENGTH is written after the push is out",
    edits: [[PUT_LEN, "Atomics.store(h, TW + a, 0);"], [PUSH_DONE, PUSH_DONE + "      h[TW + a + 1] = n;\n"]] },
  { id: "cellPlain", row: "held", want: "race", why: "push() releases the cell with a plain write",
    edits: [[PUT_CELL, "h[c + 1] = cur[s];\n      h[c] = (p + 1) & 0x3FFFFFFF;"]] },
  { id: "markPlain", row: "held", want: "race", why: "the finished mark is a plain write",
    edits: [["Atomics.store(marks[i], TW + (tix[i] & mask) * SW, -who[i]);", "marks[i][TW + (tix[i] & mask) * SW] = -who[i];"]] },
  { id: "markEarly", row: "lap", want: "race", why: "the finished mark is there before the handler runs",
    edits: [["    running = true;\n", "    running = true;\n    Atomics.store(marks[i], TW + (t & mask) * SW, -who[i]);\n"]] },
  { id: "freeAtSettle", row: "lap", want: "race", why: "a settled slot is free although its worker has not marked it",
    edits: [["if (inRing[s] === 1 && Atomics.load(i32, TW + s * SW) >= 0) waits[nheld++] = s;\n      else {", "{"]] },
  { id: "releaseFirst", row: "lap2", want: "race", why: "a claim reads the ticket after it gave the cell back",
    edits: [["var t = h[c + 1];", "Atomics.store(h, c, (p + cap) & 0x3FFFFFFF);\n      var t = h[c + 1];"],
      ["if (cellp >= 0) { " + REL + " cellp = -2; }", ""]] },
  { id: "ownerPlain", row: "die", want: "race", why: "the recovery reads OWNER with a plain read",
    edits: [["const ow = Atomics.load(i32, TW + s * SW), w", "const ow = i32[TW + s * SW], w"]] },
  { id: "copyShared", row: "kept", want: "race", why: "the recovery copies from the old memory, which a handler may write",
    edits: [["v[o + k] = mine[o + k];", "v[o + k] = pv[o + k];"]] },
  { id: "sealWrites", row: "kept", want: "race", why: "seal() cleans up the old table under a handler",
    edits: [["    rouse(h);\n  };\n\n  // --- the workers",
      "    rouse(h);\n    for (let s = 0; s < cap; s++) h[TW + s * SW + 1] = 0;\n  };\n\n  // --- the workers"]] },
  { id: "leaveMarks", row: "leftN", want: "race", why: "a worker that leaves marks the job it still holds",
    edits: [["if (tix[i] !== -1) drop(i);", "if (tix[i] !== -1) finish(i);"]] },
  { id: "markInNew", row: "oldMark", want: "race", why: "the mark goes into the memory in use, not into that of the claim",
    edits: [["Atomics.store(marks[i], TW + (tix[i] & mask) * SW, -who[i]);",
      "Atomics.store(i32 || marks[i], TW + (tix[i] & mask) * SW, -who[i]);"]] },
  // --- a job runs too often, wrong, or on too many places
  { id: "claimLoadStore", row: "lap2", want: "twice", why: "a claim is a load and a store, no CAS",
    edits: [[CLAIM_CAS, "var q = p;\n      Atomics.store(h, 0, (p + 1) & 0x3FFFFFFF);"]] },
  { id: "noState", row: "left", want: "twice", why: "seal() does not set STATE",
    edits: [["    Atomics.store(h, 128, 1);\n", ""]] },
  { id: "markIsFree", row: "kept", want: "twice", why: "the recovery takes a marked job of a live worker for a lost one",
    edits: [[ALIVE, "if (ow > 0 && alive.has(w)) {"]] },
  { id: "runAgain", row: "again", want: "twice", why: "a ticket that is claimed again while it is held runs again",
    edits: [[HELD_AGAIN, ""]] },
  { id: "lengthIsWords", row: "held", want: "payload", why: "onJob gets layout.words as the length",
    edits: [["lens[i] = h[o + 1];", "lens[i] = G.words;"]] },
  { id: "onePlaceMore", row: "held", want: "inflight", why: "a worker claims one job more than it has places",
    edits: [["var tix = new Int32Array(inflight).fill(-1);", "var tix = new Int32Array(inflight + 1).fill(-1);"],
      ["var lens = new Int32Array(inflight), who = new Int32Array(inflight);", "var lens = new Int32Array(inflight + 1), who = new Int32Array(inflight + 1);"],
      ["if (n === inflight) return 3;", "if (n > inflight) return 3;"]] },
  // --- sleeping
  { id: "noSecondLook", row: "arm", want: "unwoken", why: "no look at the ring between WAITERS + 1 and the wait",
    edits: [["if (((Atomics.load(h, 160 + ((p & mask) << 1)) - p - 1) << 2) >> 2 < 0) {", "if (true) {"]] },
  { id: "wakeFirst", row: "arm", want: "unwoken", why: "push() looks at WAITERS before the job is out",
    edits: [["    const h = i32;\n    let p = Atomics.load(h, 32);", "    const h = i32; let w0 = 0;\n    let p = Atomics.load(h, 32);"],
      ["      h[c + 1] = cur[s];\n", "      h[c + 1] = cur[s];\n      w0 = Atomics.load(h, 96);\n"],
      ["if (Atomics.load(h, 96) !== 0) {\n      const e", "if (w0 !== 0) {\n      const e"]] },
  { id: "wakeOne", row: "unw", want: "unwoken", why: "a push wakes one sleeper",
    edits: [[WAKE_ALL, WAKE_ONE]] },
  { id: "wakeTwo", row: "three", want: "unwoken", why: "a push wakes two sleepers",
    edits: [[WAKE_ALL, WAKE_ONE.replace("1", "2")]] },
  { id: "wakeOneRest", row: "unw", rest: true, want: "asleep", why: "the same, judged at rest only",
    edits: [[WAKE_ALL, WAKE_ONE]] },
  { id: "wakeOneFull", row: "byhand2", rest: true, want: "asleep", why: "the same: the one that is woken is full",
    edits: [[WAKE_ALL, WAKE_ONE]] },
  { id: "noRouse", row: "dieW", mode: "stop", want: "asleep", why: "seal() wakes nobody, so a wait is left on the old memory",
    edits: [["    }\n    rouse(h);\n", "    }\n"]] },
  { id: "passOnce", row: "arm", want: "notarmed", why: "a pass ends behind its first job, and does not wait",
    edits: [["if (s === 0 && (wv !== null || arm())) break;", "if (s !== 0 || wv !== null || arm()) break;"]] },
  { id: "notEqualKeepsWaiters", row: "arm", want: "waiters", why: "a wait that did not start stays counted",
    edits: [["    Atomics.sub(h, 96, 1);\n    return stop;", "    if (stop) Atomics.sub(h, 96, 1);\n    return stop;"]] },
  { id: "wokeCurrent", row: "dieW", mode: "stop", want: "waiters", why: "a late waker counts itself out of the new memory",
    edits: [["try { Atomics.sub(h, 96, 1); if (mine) pass(); }", "try { Atomics.sub(i32 || h, 96, 1); if (mine) pass(); }"]] },
  { id: "sealedSpins", row: "endW", want: "endless", why: "arm() on a sealed memory says: look again",
    edits: [["if (Atomics.load(h, 128) !== 0) stop = true;", "if (Atomics.load(h, 128) !== 0) stop = false;"]] },
  { id: "throwKeepsWatch", row: "thr", want: "watching", why: "watch() goes on behind a job that threw",
    edits: [["if (!ok) { watching = false; if (tix[i] === t) thrown = i; }", "if (!ok) { if (tix[i] === t) thrown = i; }"],
      ["} catch (x) { watching = false; throw x; }\n  }\n  function queue", "} finally { /* no catch */ }\n  }\n  function queue"],
      // Every caller of pass() ends the watch by itself as well: those catches go too.
      ["try { if (missed !== null) again(); if (!turning) pass(); } catch (x) { if (!due) watching = false; throw x; }", "if (missed !== null) again(); if (!turning) pass();"],
      ["try { if (own) defer(); else { turning = false; used = 0; pass(); } } catch (x) {\n      turning = false; if (!due) watching = false;\n      throw x;\n    }", "if (own) defer(); else { turning = false; used = 0; pass(); }"],
      ["try { Atomics.sub(h, 96, 1); if (mine) pass(); } catch (x) { if (mine && !due) watching = false; throw x; }", "Atomics.sub(h, 96, 1); if (mine) pass();"]] },
  { id: "watchNeedsMemory", row: "shake", want: "watching", why: "watch() before the memory is there is forgotten",
    edits: [["      watching = true;\n      queue();", "      watching = i32 !== null;\n      queue();"]] },
  { id: "notEqualWaits", row: "arm", want: "threw", why: "the result of waitAsync() is used without a look at async",
    edits: [["var q = Atomics.waitAsync(h, 64, e);\n          if (q.async) {", "var q = Atomics.waitAsync(h, 64, e);\n          if (true) {"]] },
  // --- main's records
  { id: "settleSaysNo", row: "push1", want: "settle", why: "the first result of a job is refused",
    edits: [["cur[s] = -1; npend--;\n      return true;", "cur[s] = -1; npend--;\n      return false;"]] },
  { id: "settleTwice", row: "dieD", mode: "stop", want: "settle", why: "the second result of a job that ran twice is taken",
    edits: [["if (cur[s] !== ticket) { dupes++; return false; }",
      "if (cur[s] !== ticket) { dupes++; return true; }"]] },
  { id: "pendingStays", row: "push1", want: "pending", why: "settle() does not count down",
    edits: [["cur[s] = -1; npend--;", "cur[s] = -1;"]] },
  { id: "cellNotBack", row: "lap", want: "full", why: "a claim does not open the cell for the next lap",
    edits: [[REL, "Atomics.store(h, 160 + ((cellp & mask) << 1), cellp);"]] },
  { id: "slotsLeak", row: "keptP", want: "full", why: "the commit forgets the slots whose mark is still out",
    edits: [["p.list[nfree + k] = waits[k]; ", ""], ["p.nfree = nfree + nheld;", "p.nfree = nfree;"]] },
  { id: "keptInRing", row: "kept", want: "held", why: "a kept job is written down as if it were in the new ring",
    edits: [["carry(s, ow); p.inRing[s] = 0;", "carry(s, ow); p.inRing[s] = 1;"]] },
  { id: "heldKept", row: "kept", want: "held", why: "the commit goes on waiting for marks in the old memory",
    edits: [["    nheld = 0; ntaken = 0;", "    ntaken = 0;"]] },
  { id: "markStays", row: "again", want: "held", why: "a ticket claimed again keeps its mark in the old memory",
    edits: [[HELD_AGAIN, "if (tix[j] === t) { drop(i); return true; }"]] },
  { id: "noOwner", row: "gen3", mode: "stop", want: "owner", why: "the new memory does not say who holds a kept job",
    edits: [["carry(s, ow);", "carry(s, 0);"]] },
  { id: "positionGrows", row: "wrap", want: "range", why: "DEQ is not wrapped at 2^30",
    edits: [[CLAIM_CAS, "var q = Atomics.compareExchange(h, 0, p, p + 1);"]] },
  { id: "fullIsTwo", row: "lap", want: "code", why: "push() on a full queue returns 2",
    edits: [["if (nfree === 0 && reap() === 0) return 1;", "if (nfree === 0 && reap() === 0) return 2;"]] },
  // --- the recovery
  { id: "zeroKept", row: "die", want: "lost", why: "a claim without a name is taken for one of a live worker",
    edits: [[ALIVE, "if (w === 0 || alive.has(w)) {"]] },
  { id: "deadKept", row: "die", want: "lost", why: "a job of the dead worker is taken for a kept one",
    edits: [[ALIVE, "if (w !== 0) {"]] },
  { id: "oldOwnerStays", row: "dieUsed", want: "lost", why: "push() leaves the mark of the slot's last job in OWNER",
    edits: [["      Atomics.store(h, TW + a, 0);", ""]] },
  { id: "takenLost", row: "die", want: "lost", why: "seal() does not write down what it takes back",
    edits: [["      taken[ntaken++] = t;\n", ""]] },
  { id: "leftSilent", row: "left", want: "lost", why: "nobody recovers when a worker leaves",
    edits: [[LEFT, "    const had = false;\n    m.w = 0;\n"]] },
  { id: "leftCounts", row: "leftG", want: "given", why: "a worker that leaves counts against maxReissues",
    edits: [[LEFT, LEFT.replace("false", "true")]] },
  { id: "endToTheDead", row: "owedX", mode: "stop", want: "posted", why: "dispose() posts to a worker that was terminated",
    edits: [[TELL_ALL, "        all.forEach((e) => { e.ks.forEach((m) => { m.end = 1; }); tell(e, errs); });"]] },
  { id: "genLate", row: "kept", want: "constant", why: "the GEN of a new memory is written after its post()",
    edits: [["Atomics.store(h, 132, gen + 1);", "if (gen === 0) Atomics.store(h, 132, gen + 1);"],
      ["const retry = () => { if (gate === -1) { try { recover(); }",
        "const retry = () => { if (gate === -1) { try { recover(); Atomics.store(i32, 132, gen); }"]] },
  { id: "helloIgnored", row: "push1", want: "attached", why: "main does not answer a hello with the memory",
    edits: [["      e.ks.push(m);\n    }\n    send(e, m);", "      e.ks.push(m);\n    }"]] },
  { id: "leftCounted", row: "left", want: "workers", why: "`workers` counts an end that has left",
    edits: [["    e.ks.splice(e.ks.indexOf(m), 1);\n", ""], ["if (m.g === gen && m.w !== 0 && !e.gone) n++;", "n++;"]] },
  { id: "endNotTold", row: "endD", want: "ended", why: "dispose() tells the workers nothing",
    edits: [[TELL_ALL, ""]] },
];

function splice(text, id, edits) {
  for (const [from, to] of edits) {
    const n = text.split(from).length - 1;
    if (n !== 1) throw new Error("the anchor of " + id + " is found " + n + " times, not once: " + JSON.stringify(from.slice(0, 80)));
    text = text.replace(from, () => to);
  }
  return text;
}

// ---------------------------------------------------------------------------
// The text: Atomics.x(..) -> (yield $step("x", ..)), and generators all the way up.
// ---------------------------------------------------------------------------
function cut(text, head) {
  const from = text.indexOf("\n" + head), to = text.indexOf("\n}\n", from);
  if (from < 0 || to < 0) throw new Error("not in this text: " + head);
  return text.slice(from, to + 3).replace("\nexport ", "\n");
}
const stripComments = (t) => t.replace(/^\s*\/\/.*$/gm, "").replace(/ \/\/ .*$/gm, "").replace(/\/\*[^\n]*?\*\//g, "");

// name(args) -> make(match, args) for every match of re, which ends with "(". The args are
// rewritten too.
function wrapCalls(text, re, make) {
  const find = new RegExp(re.source, "g");
  let out = "", done = 0;
  for (let m; (m = find.exec(text)) !== null;) {
    let depth = 1, i = find.lastIndex;
    while (depth > 0) {
      const c = text[i++];
      if (c === undefined) throw new Error("no closing bracket behind " + m[0]);
      if (c === "(") depth++; else if (c === ")") depth--;
    }
    out += text.slice(done, m.index) + make(m, wrapCalls(text.slice(find.lastIndex, i - 1), re, make));
    done = find.lastIndex = i;
  }
  return out + text.slice(done);
}

// inner: functions that are called by name. outer: members of the object that is returned; the
// scripts call those, and the text itself does not.
function toGenerators(text, inner, outer, edits) {
  let t = splice(stripComments(text), "build()", edits), sites = 0;
  for (const n of [...inner, ...outer]) {
    let found = 0;
    const turn = (re, to) => { t = t.replace(re, (...a) => { found++; return to(a); }); };
    turn(new RegExp("\\bfunction " + n + "\\(", "g"), () => "function* " + n + " (");
    turn(new RegExp("\\bconst " + n + " = (\\([^)]*\\)) => \\{", "g"), (a) => "const " + n + " = function* " + a[1] + " {");
    turn(new RegExp("(\\n    )" + n + ": function \\(", "g"), (a) => a[1] + n + ": function* (");
    turn(new RegExp("(\\n    )" + n + ": (\\([^)]*\\)) => \\{", "g"), (a) => a[1] + n + ": function* " + a[2] + " {");
    turn(new RegExp("\\bget " + n + "\\(\\) \\{", "g"), () => n + ": function* () {");
    if (found !== 1) throw new Error("build(): " + found + " definitions of " + n + ", not one");
  }
  t = wrapCalls(t, new RegExp("(?<![\\w.$])(?:Atomics\\.(\\w+)|(" + inner.join("|") + "))\\("), (m, args) => {
    if (m[1] === undefined) return "(yield* " + m[2] + "(" + args + "))";
    sites++;
    return "(yield $step(\"" + m[1] + "\", " + args + "))";
  });
  return { t, sites };
}

const RETURN_WORKER = "\nreturn function (ctx, layout, options) { return makeMpmcWorker(ctx, layout, options, mpmcShape); };";
const RETURN_MAIN = "\nreturn mpmc;";

// { worker, main }: functions that take the globals and return makeMpmcWorker() and mpmc() as
// generators. small: the budget of a pass.
export function build(text, small) {
  if (small !== undefined) text = splice(text, "the budget of a pass", [["if (used === 128)", "if (used === " + small + ")"]]);
  const shape = cut(text, "function mpmcShape("), worker = cut(text, "function makeMpmcWorker("), main = cut(text, "export function mpmc(");
  // What mpmc() shares with the mode without shared memory. That mode itself is not walked.
  const help = cut(text, "function hush(") + cut(text, "function mpmcCheck(") + cut(text, "function mpmcRegistry(") +
    "function mpmcTransfer() { throw new Error(\"MQO does not walk mode transfer\"); }\n";
  const w = toGenerators(worker,
    ["finish", "claim", "place", "run", "step", "take", "arm", "woke", "pass", "soon", "turn", "turned", "leave", "onEnd", "onGen", "again", "adopt", "makeMpmcWorker"],
    ["done", "drain", "watch", "unwatch", "dispose"],
    [["q.value.then(function () { woke(h); })", "q.value.then(function* () { woke(h); })"],
      ["r = onJob(views[i], (t & mask) * PE + P0, lens[i], t);", "r = yield* onJob(views[i], (t & mask) * PE + P0, lens[i], t);"],
      ["s = next();", "s = yield* next();"]]);
  const m = toGenerators(main,
    ["fresh", "reap", "put", "rouse", "seal", "serve", "onLeft", "onNo", "kill", "plan", "recover", "retry", "reopen", "mpmc"],
    ["join", "push", "settle", "held", "dispose"],
    [["(d) => { fn(e, d); }", "function* (d) { const r = fn(e, d); if (r && typeof r.next === \"function\") yield* r; }"],
      ["e.end = () => { kill(e); };", "e.end = function* () { kill(e); };"]]);
  const strict = "\"use strict\";", globals = ["Atomics", "$step", "Int32Array", "Float64Array", "SharedArrayBuffer"];
  return {
    worker: new Function(...globals, "Promise", "MessageChannel", "setTimeout", strict + shape + w.t + RETURN_WORKER),
    main: new Function(...globals, strict + shape + "class WorkerHandle {}\n" + help + m.t + RETURN_MAIN),
    sites: w.sites + m.sites,
    plain: { shape, worker, main: help + main },
  };
}

// ---------------------------------------------------------------------------
// The memory. Regions are the SharedArrayBuffers of one order, in the order they were made; the
// buffers are used again for the next order. The text gets views (proxies) that report every
// plain access to the world that runs now.
// ---------------------------------------------------------------------------
const WORDS = 256, REGIONS = 14, THREADS = 4;           // at most, checked where they are used
const CELLS = WORDS * REGIONS;
const H_DEQ = 0, H_ENQ = 32, H_EPOCH = 64, H_WAITERS = 96, H_STATE = 128, H_GEN = 132, H_RING = 160;
const SLOT_WORDS = 4;                                   // OWNER, LENGTH, two words of payload
let world = null;
// A buffer and a view carry the number of their region. behind: proxy -> the view itself.
const buffers = [], behind = new WeakMap();

const Sab = function (bytes) { return world.allocate(bytes); };
Sab.prototype = RealSab.prototype;                      // the text looks at its byteLength getter
const PLAIN_KEYS = new Set(["buffer", "length", "byteLength", "byteOffset"]);
const isIndex = (k) => typeof k === "string" && k.length > 0 && k.charCodeAt(0) >= 48 && k.charCodeAt(0) <= 57;

const viewClass = (Real) => {
  // The same buffers come back in every order, and a view has no state: each is made once.
  const known = [];
  const View = function (a, b, c) {
    const old = known[a.region * WORDS + (b >> 2)];
    const length = c === undefined ? (a.byteLength - (b || 0)) / Real.BYTES_PER_ELEMENT : c;
    if (old !== undefined && old.buffer === a && old.length === length) return old;
    const v = b === undefined ? new Real(a) : c === undefined ? new Real(a, b) : new Real(a, b, c);
    if (!(a instanceof RealSab)) return v;
    v.region = a.region;
    const at = a.region * WORDS + (v.byteOffset >> 2), size = v.BYTES_PER_ELEMENT >> 2;
    const p = new Proxy(v, {
      get(o, k) {
        if (isIndex(k)) { for (let i = 0; i < size; i++) world.plain(at + k * size + i, false); return o[k]; }
        if (PLAIN_KEYS.has(k)) return o[k];
        throw new Error("MQO does not know view." + String(k));
      },
      set(o, k, x) {
        if (!isIndex(k)) throw new Error("MQO does not know view." + String(k) + " =");
        for (let i = 0; i < size; i++) world.plain(at + k * size + i, true);
        o[k] = x;
        world.wrote(at + k * size, x | 0);
        return true;
      },
    });
    behind.set(p, v);
    known[at] = p;
    return p;
  };
  View.prototype = Real.prototype;
  return View;
};
const I32 = viewClass(RealI32), F64 = viewClass(RealF64);
const ATOMICS = { waitAsync() {}, load() {} };          // the text only asks for their type
const step = (kind, view, i, x, y) => ({ kind, view: behind.get(view) || view, i, x, y });

// The hashes of a state. Two of 32 bits, with nothing in common but the input: a value that is
// folded to 32 bits once is folded for good, however long the key is.
const mix1 = (h, v) => { h = Math.imul(h ^ v, 0x9E3779B1); return h ^ (h >>> 15); };
const mix2 = (h, v) => { h = Math.imul(h ^ v, 0x85EBCA6B); return h ^ (h >>> 13); };

// The clocks and the last writers, for the world that runs now. For each word and thread: the
// time of the last plain write, plain read, atomic write, atomic read.
const P_WRITE = 0, P_READ = 1, A_WRITE = 2, A_READ = 3;
const KINDS = ["a plain write", "a plain read", "an atomic write", "an atomic read"];
const seenAt = new RealI32(CELLS * 4 * THREADS);        // word * 16 + kind * 4 + thread
const wordClock = new RealI32(CELLS * THREADS);         // the clock an atomic write left at the word; 0: none
const writer1 = new RealI32(CELLS), writer2 = new RealI32(CELLS);   // hash of (word, value, who wrote it); 0: nobody

const threadName = (t) => t === 0 ? "main" : "W" + t;
const HEADER = { [H_DEQ]: "DEQ", [H_ENQ]: "ENQ", [H_EPOCH]: "EPOCH", [H_WAITERS]: "WAITERS", [H_STATE]: "STATE", [H_GEN]: "GEN" };

class Thread {
  constructor(t, n) {
    this.t = t;
    this.cur = null; this.op = null;                    // the generator that runs, and the step it is at
    this.micro = []; this.tasks = [];
    this.box = []; this.on = [];                        // messages to this thread, and its listeners, by sender
    for (let u = 0; u < n; u++) { this.box.push([]); this.on.push(new Map()); }
    this.h1 = 17 + t; this.h2 = 91 + t; this.events = 0;    // the history: two hashes, a count
    this.script = ""; this.pc = 0;
    // --- the harness's own record of a worker. All of it by thread: a sum over the threads
    // would depend on an order that the key does not know.
    this.end = null; this.ctx = null;
    this.held = new Map();                              // ticket -> the job a handler still has
    this.runs = new Map(); this.throws = new Map();     // job id -> how often here
    this.waits = new Map();                             // region -> its part of WAITERS there
    this.want = false;                                  // it should be watching
    this.joined = false; this.over = false;             // in the queue; out of it for good
    this.lost = false;                                  // it left, or was terminated: its jobs may run again
    this.term = false; this.dead = false;               // terminate() was called; its thread has stopped
  }
}

// ---------------------------------------------------------------------------
// One order.
// ---------------------------------------------------------------------------
class World {
  static used = REGIONS;                                // the regions of the last order

  // opt: bound, stop, noskip (no step is skipped, see enabled()), marks (an object to fill),
  // names (an array for the trace), rest (the verdict `unwoken` is off)
  constructor(text, row, opt) {
    world = this;
    const n = 1 + row.workers;
    if (n > THREADS) throw new Error("MQO: too many threads");
    this.text = text; this.row = row; this.opt = opt; this.n = n;
    this.marks = opt.marks || {};
    this.err = null; this.replaying = false; this.compared = 0;
    // --- the memory
    const used = World.used * WORDS;
    seenAt.fill(0, 0, used * 4 * THREADS); wordClock.fill(0, 0, used * THREADS);
    writer1.fill(0, 0, used); writer2.fill(0, 0, used);
    World.used = 0;
    this.table = ((640 + 8 * row.cap + 127) & ~127) >> 2;   // word of the job table
    this.big = [];                                      // regions of the queue's memories, by generation
    this.mem1 = 0; this.mem2 = 0;                       // hash of the shared words
    this.from1 = 0; this.from2 = 0;                     // whose write the last atomic read
    this.futex = [];                                    // { t, region, i, then, ready }
    // --- the threads
    this.T = []; this.clock = new RealI32(n * n);       // clock[t * n + u]
    for (let t = 0; t < n; t++) { this.T.push(new Thread(t, n)); this.clock[t * n + t] = 1; }
    this.now = 0; this.last = -1; this.forced = 0;
    this.promise = this.T.map((T) => ({ resolve: () => ({ then: (f) => { T.micro.push(f); } }) }));
    this.channel = this.T.map((T) => class {
      constructor() {
        const p = { onmessage: null, close() {} };
        this.port1 = p;
        this.port2 = { postMessage() { T.tasks.push(() => p.onmessage({ data: 0 })); } };
      }
    });
    // --- main's side of the harness
    this.q = null; this.qover = false; this.handles = []; this.allocs = 0;
    this.nextId = 1; this.jobs = new Map();             // ticket -> job id
    this.accepted = []; this.settled = new Set(); this.given = [];
    this.lastPush = -1; this.lastHeld = -1;
    this.nameless = new Map();                          // job id -> how often main found OWNER 0 on it
    this.claiming = new Set();                          // region * 256 + slot: between the claim's CAS and its OWNER
    this.sent = new Set();                              // the regions that a post() has given away
  }

  fail(verdict, text) { if (this.err === null) this.err = { verdict, text }; }
  mark(m) { if (!this.replaying) this.marks[m] = 1; }

  allocate(bytes) {
    const queue = bytes > 4;                            // else the private word of a worker's turn()
    if (queue && ++this.allocs === this.row.failAt) { this.mark("no memory"); throw new RangeError("no memory (the row says so)"); }
    const region = World.used++;
    if (region >= REGIONS || bytes > WORDS * 4) throw new Error("MQO: too much memory for its tables");
    if (queue) this.big.push(region);
    const b = buffers[region];
    if (b !== undefined && b.byteLength === bytes) { new RealI32(b).fill(0); return b; }
    buffers[region] = new RealSab(bytes);
    buffers[region].region = region;
    return buffers[region];
  }
  words(region) { return behind.get(new I32(buffers[region])); }

  wordName(cell) {
    const region = Math.floor(cell / WORDS), w = cell % WORDS, g = this.big.indexOf(region);
    if (g < 0) return "its own word";
    const gen = g === 0 ? "" : "g" + (g + 1) + ":", s = w - this.table;
    if (s >= 0) return gen + (["OWNER ", "LENGTH "][s % SLOT_WORDS] || "payload ") + Math.floor(s / SLOT_WORDS);
    if (w >= H_RING) return gen + (w % 2 === 0 ? "cell " : "ticket ") + ((w - H_RING) >> 1);
    return gen + (HEADER[w] || "header " + w);
  }

  // --- messages. A message takes the clock of its sender along.
  link(from, to) {
    const me = this.T[from], you = this.T[to], n = this.n;
    return {
      post: (type, d) => {
        if (d.sab !== undefined) this.sent.add(d.sab.region);
        if (you.term) this.fail("posted", type + " to " + threadName(to) + ", which was terminated");
        if (!me.term || (this.row.late && type === "res")) {
          you.box[from].push({ type, d, clock: this.clock.slice(from * n, from * n + n) });
        }
        this.clock[from * n + from]++;
      },
      on: (type, f) => {
        let s = me.on[to].get(type);
        if (s === undefined) me.on[to].set(type, s = new Set());
        s.add(f);
        return () => s.delete(f);
      },
    };
  }

  // --- the race clocks
  against(cell, kind, what) {
    const n = this.n, t = this.now, at = cell * 16 + kind * 4;
    for (let u = 0; u < n; u++) {
      const c = seenAt[at + u];
      if (u === t || c === 0) continue;
      this.compared++;
      if (c > this.clock[t * n + u]) {
        this.fail("race", threadName(t) + " " + what + " " + this.wordName(cell) + ", and nothing orders that against " + KINDS[kind] + " by " + threadName(u));
      }
    }
  }
  plain(cell, write) {
    const t = this.now;
    if (!this.replaying) {
      const what = write ? "writes" : "reads";
      this.against(cell, P_WRITE, what); this.against(cell, A_WRITE, what);
      if (write) { this.against(cell, P_READ, what); this.against(cell, A_READ, what); }
    }
    seenAt[cell * 16 + (write ? P_WRITE : P_READ) * 4 + t] = this.clock[t * this.n + t];
    // Who reads this value later reads no atomic write: it gets no clock from it.
    if (write) wordClock.fill(0, cell * THREADS, cell * THREADS + THREADS);
  }
  // Every write comes here, plain or atomic.
  wrote(cell, value) {
    const w = cell % WORDS;
    if (w > H_STATE && w <= H_GEN && this.sent.has(Math.floor(cell / WORDS))) {
      this.fail("constant", this.wordName(cell) + " is written after its memory was posted, and enabled() counts on it that this never happens");
    }
    const T = this.T[this.now], id = this.now * 4096 + T.events;
    const a = mix1(mix1(mix1(0x51ED27, cell), value), id) | 1, b = mix2(mix2(mix2(0x2F1B3D, cell), value), id) | 1;
    this.mem1 ^= writer1[cell] ^ a; this.mem2 ^= writer2[cell] ^ b;
    writer1[cell] = a; writer2[cell] = b;
    if (this.now === 0 && value !== 0 && this.isOwner(cell)) this.mark(value > 0 ? "kept" : "kept mark");
  }
  isOwner(cell) {
    const w = cell % WORDS - this.table;
    return w >= 0 && w % SLOT_WORDS === 0 && this.big.includes(Math.floor(cell / WORDS));
  }

  // --- one Atomics call
  atomic(T, o) {
    const { kind, view, i, x, y } = o, { region } = view;
    if (region === undefined || view.byteOffset !== 0) throw new Error("MQO: an atomic outside the known memory");
    this.from1 = this.from2 = 0;
    if (kind === "look") return 0;                      // row.look: a step that does nothing
    if (kind === "notify") return this.notify(region, i, x === undefined ? Infinity : x);
    const cell = region * WORDS + i, t = T.t, n = this.n, old = Atomics.load(view, i);
    let r, wrote = false;
    if (kind === "load") r = old;
    else if (kind === "store") { r = Atomics.store(view, i, x); wrote = true; }
    else if (kind === "add" || kind === "sub") { r = Atomics[kind](view, i, x); wrote = true; }
    else if (kind === "compareExchange") {
      r = Atomics.compareExchange(view, i, x, y); wrote = r === x;
      if (!wrote && !this.replaying) this.mark("CAS lost on " + this.wordName(cell).replace(/^g\d+:/, ""));
    } else if (kind === "waitAsync") {
      if (old !== x) { this.mark("not-equal"); r = { async: false, value: "not-equal" }; } else {
        const wait = { t, region, i, then: null, ready: false };
        this.futex.push(wait);
        r = { async: true, value: { then: (f) => { wait.then = f; } } };
      }
    } else throw new Error("MQO does not know Atomics." + kind);
    const at = cell * 16, me = t * n + t;
    if (kind !== "store") {                             // it read: the clock of the write it read from is its own now
      this.from1 = writer1[cell]; this.from2 = writer2[cell];
      for (let u = 0; u < n; u++) if (wordClock[cell * THREADS + u] > this.clock[t * n + u]) this.clock[t * n + u] = wordClock[cell * THREADS + u];
      if (!this.replaying) this.against(cell, P_WRITE, "loads");
      seenAt[at + A_READ * 4 + t] = this.clock[me];
    }
    if (wrote) {
      if (!this.replaying) { this.against(cell, P_WRITE, "stores"); this.against(cell, P_READ, "stores"); }
      seenAt[at + A_WRITE * 4 + t] = this.clock[me];
      for (let u = 0; u < n; u++) wordClock[cell * THREADS + u] = this.clock[t * n + u];
      this.clock[me]++;
      this.wrote(cell, Atomics.load(view, i));
    }
    if (this.big.includes(region)) this.watchWord(T, o, region, r, wrote);
    return r;
  }
  notify(region, i, count) {
    let k = 0;
    for (const f of this.futex) if (k < count && !f.ready && f.region === region && f.i === i) { f.ready = true; k++; }
    return k;
  }
  // What the harness itself looks at behind an atomic of a queue memory.
  watchWord(T, o, region, r, wrote) {
    const { kind, view, i, x } = o, now = Atomics.load(view, i), main = T.t === 0, mask = this.row.cap - 1;
    if ((i === H_DEQ || i === H_ENQ || i === H_EPOCH) && !(now >= 0 && now <= LAST)) this.fail("range", this.wordName(region * WORDS + i) + " is " + now);
    if (i === H_WAITERS && wrote) {
      T.waits.set(region, (T.waits.get(region) || 0) + (kind === "add" ? x : -x));
      if (now < 0) this.fail("waiters", this.wordName(region * WORDS + i) + " is " + now);
    }
    if (i === H_DEQ && wrote && kind === "compareExchange") {   // somebody claimed position x
      const ticket = Atomics.load(view, H_RING + 1 + 2 * (x & mask));
      if (main) this.mark("taken back");
      else {
        this.claiming.add(region * 256 + (ticket & mask));
        if (T.held.has(ticket)) this.mark("claimed again");
      }
    }
    const s = i - this.table;
    if (s < 0 || s % SLOT_WORDS !== 0) return;
    const slot = s / SLOT_WORDS;
    if (!main) { if (wrote) this.claiming.delete(region * 256 + slot); return; }
    // Main reads OWNER 0 in a sealed memory: a claim without a name. Main puts that job into
    // the ring again, and its claimer, if it lives, runs it too: once more is allowed.
    if (kind === "load" && r === 0 && Atomics.load(view, H_STATE) === 1) {
      if (!this.claiming.has(region * 256 + slot)) this.fail("owner", this.wordName(region * WORDS + i) + " is 0, and nobody is claiming that slot");
      const id = this.slotJob(slot);
      this.nameless.set(id, (this.nameless.get(id) || 0) + 1);
      this.mark("owner 0");
    }
  }
  slotJob(slot) {                                       // the job main put into this slot last
    let id = 0;
    for (const [ticket, j] of this.jobs) if ((ticket & (this.row.cap - 1)) === slot) id = Math.max(id, j);
    return id;
  }

  // The verdict `unwoken`. That the worker watches and has a free place is part of what is wrong,
  // but no order of a good text needs the two: there every wait is notified behind a push.
  sleepers() {
    if (this.T[0].cur !== null) return;
    const newest = this.big[this.big.length - 1], places = this.row.inflight || 1;
    for (const { t, region, ready } of this.futex) {
      if (ready || region !== newest || !this.T[t].want || this.T[t].held.size >= places) continue;
      const h = this.words(newest), p = h[H_DEQ];
      if (h[H_RING + 2 * (p & (this.row.cap - 1))] === ((p + 1) & LAST)) this.fail("unwoken", "a job is in the ring, main is idle, and nobody has woken " + threadName(t));
      return;
    }
  }

  // --- the threads
  begin(T, gen) { this.now = T.t; T.cur = gen; this.go(T, undefined); }
  // Run T to its next Atomics call, or to the end of its task: then its microtasks run.
  go(T, value) {
    this.now = T.t; T.events++;
    for (;;) {
      let r;
      try { r = T.cur.next(value); } catch (x) {
        r = { done: true };
        if (x !== null && typeof x === "object" && x.message === JOB) this.mark("a throw left");
        else this.fail("threw", (x && x.stack) || String(x));
      }
      if (!r.done) { T.op = r.value; return; }
      T.cur = T.op = null;
      for (;;) {
        if (T.micro.length === 0) return;
        let g;
        try { g = T.micro.shift()(); } catch (x) { this.fail("threw", (x && x.stack) || String(x)); return; }
        if (g && typeof g.next === "function") { T.cur = g; value = undefined; break; }
      }
    }
  }
  see(T, a, b) { T.h1 = mix1(T.h1, a); T.h2 = mix2(T.h2, b); }

  // The events that are possible now: [thread, code, argument].
  //   "." the next step of its operation   "m" a message, from thread arg   "w" the wake of futex[arg]
  //   "t" a task it posted to itself       "k" a terminated worker stops    else a letter of the script
  //
  // Two kinds of events are left out, unless opt.noskip. Both only repeat orders:
  // 1. GEN and the three words before it are written before the memory is posted, and never
  //    again (else: the verdict "constant"). A thread that is about to load one, or main before
  //    the post() to store one, does it now: the others can not tell when.
  // 2. A terminated worker that stops here, and one that is only never scheduled again, look the
  //    same to all others, except for its wait: gone from the futex queue, it takes no notify()
  //    and is not in the number that notify() returns. So it stops while it has a wait, or when
  //    the others rest. A text that wakes a number of sleepers could lose a wake to it; one that
  //    wakes all, as this tree's does, only gets another number back.
  enabled() {
    const out = [], { bound, noskip } = this.opt, L = this.last < 0 ? null : this.T[this.last];
    if (bound !== undefined && L !== null && L.cur !== null && this.forced >= bound) return L.term ? [[L.t, "."], [L.t, "k"]] : [[L.t, "."]];
    if (!noskip) {
      for (const T of this.T) {
        if (T.cur === null || T.op.i <= H_STATE || T.op.i > H_GEN || !this.big.includes(T.op.view.region)) continue;
        if (T.op.kind !== "load" && T.op.kind !== "store") continue;
        return T.term ? [[T.t, "."], [T.t, "k"]] : [[T.t, "."]];
      }
    }
    let rest = true;                                    // only terminated workers have anything to do
    for (const T of this.T) {
      if (T.dead) continue;
      const had = out.length;
      if (T.cur !== null) out.push([T.t, "."]);
      else {
        if (T.pc < T.script.length) out.push([T.t, T.script[T.pc]]);
        for (let u = 0; u < this.n; u++) if (T.box[u].length !== 0) out.push([T.t, "m", u]);
        for (let k = 0; k < this.futex.length; k++) {
          const f = this.futex[k];
          if (f.t === T.t && f.ready && f.then !== null) out.push([T.t, "w", k]);
        }
        if (T.tasks.length !== 0) out.push([T.t, "t"]);
      }
      if (!T.term && out.length !== had) rest = false;
    }
    for (const T of this.T) {
      if (!T.term || T.dead) continue;
      if (rest || noskip || bound !== undefined || this.futex.some((f) => f.t === T.t && !f.ready)) out.push([T.t, "k"]);
    }
    return out;
  }

  name([t, code, arg]) {
    const T = this.T[t], who = threadName(t);
    if (code === ".") return who + "." + T.op.kind + " " + this.wordName(T.op.view.region * WORDS + T.op.i);
    if (code === "m") return who + ":" + T.box[arg][0].type + " from " + threadName(arg);
    if (code === "w") return who + ":wake on " + this.wordName(this.futex[arg].region * WORDS + this.futex[arg].i);
    if (code === "t") return who + ":task";
    if (code === "k") return who + ":stops";
    return who + ":" + code;
  }

  exec(e) {
    this.act(e);
    if (!this.replaying && this.err === null && !this.opt.rest) this.sleepers();
  }
  act(e) {
    const [t, code, arg] = e, T = this.T[t];
    if (this.opt.names !== undefined) this.opt.names.push(this.name(e));
    if (code === "k") { this.see(T, 1, 1); this.stop(T); return; }   // no switch: it does not run
    if (this.last >= 0 && this.last !== t && this.T[this.last].cur !== null) this.forced++;
    this.last = this.now = t;
    if (code === ".") {
      const r = this.atomic(T, T.op), v = typeof r === "object" ? (r.async ? 7 : 8) : r;
      this.see(T, mix1(v, this.from1), mix2(v, this.from2));
      this.go(T, r);
      return;
    }
    if (code === "m") {
      const m = T.box[arg].shift(), fs = [...(T.on[arg].get(m.type) || [])];
      this.see(T, 2000 + arg, 2000 + arg);              // the sender's history says what is in it
      for (let u = 0; u < this.n; u++) if (m.clock[u] > this.clock[t * this.n + u]) this.clock[t * this.n + u] = m.clock[u];
      this.begin(T, (function* () { for (const f of fs) { const r = f(m.d); if (r && typeof r.next === "function") yield* r; } })());
      return;
    }
    if (code === "w") {
      // Which wait it was: that of a queue memory, or (-1) that on its own word. Not the number of
      // the region: two orders that only number those words differently are the same.
      const f = this.futex.splice(arg, 1)[0], g = this.big.indexOf(f.region);
      this.see(T, 3001 + g, 3001 + g);
      this.mark(g < 0 ? "turn" : g === this.big.length - 1 ? "woken" : "late waker");
      this.begin(T, f.then());
      return;
    }
    this.see(T, 1000 + code.charCodeAt(0), 1000 + code.charCodeAt(0));
    if (code === "t") { const f = T.tasks.shift(); this.begin(T, (function* () { f(); })()); return; }
    if (T.script !== "") T.pc++;
    this.begin(T, t === 0 ? this.mainOp(code) : this.workerOp(T, code));
  }
  // The thread of a terminated worker is gone, with its waits.
  stop(T) {
    if (T.cur !== null) this.mark("stopped inside");
    T.dead = true; T.cur = T.op = T.end = null; T.script = "";
    T.micro.length = T.tasks.length = 0;
    for (const b of T.box) b.length = 0;
    this.futex = this.futex.filter((f) => f.t !== T.t);
  }

  // Everything the future can depend on, in 53 bits: see the head of the file and `sameState`.
  key() {
    let a = this.mem1, b = this.mem2;
    for (const f of this.futex) { const v = f.t + f.region * 8 + (f.ready ? 256 : 0) + 512; a = mix1(a, v); b = mix2(b, v); }
    if (this.opt.bound !== undefined) {                 // who is inside an operation, and how many switches are left
      const v = this.forced * 8 + (this.last >= 0 && this.T[this.last].cur !== null ? this.last : 7);
      a = mix1(a, v); b = mix2(b, v);
    }
    for (const T of this.T) { a = mix1(a, T.h1); b = mix2(b, T.h2); }
    return (a >>> 0) * 0x200000 + (b >>> 11);
  }

  // The same in full, and not by way of the key: what each thread has and does, the memory, the
  // clocks, and all of the harness's own records. For `sameState` and `merged`.
  digest() {
    const out = [], n = this.n, list = (m) => [...m].map((x) => Array.isArray(x) ? x.join(":") : x).join();
    const sorted = (s) => [...s].sort((x, y) => x - y).join(), region = (r) => this.big.includes(r) ? "g" + this.big.indexOf(r) : "own";
    for (const T of this.T) {
      out.push(T.t, this.clock.slice(T.t * n, T.t * n + n), T.events, T.pc, T.script.length, T.micro.length, T.tasks.length);
      out.push([T.want, T.joined, T.over, T.lost, T.term, T.dead].map(Number).join(""));
      out.push(T.op === null ? "-" : [T.op.kind, region(T.op.view.region), T.op.i, T.op.x, T.op.y]);
      out.push(T.box.map((b) => b.map((m) => [m.type, m.d.id, m.d.k, m.d.w, m.d.g, m.d.t, ...m.clock].join(":")).join()).join("/"));
      out.push(list(T.runs), list(T.throws), list(T.waits), [...T.held].map(([t, j]) => t + ":" + j.id + ":" + j.wrote).join());
      out.push(T.end ? [T.end.attached, T.end.watching].map(Number).join("") : "-");
    }
    out.push(this.futex.map((f) => [f.t, region(f.region), f.i, f.ready, f.then !== null].join(":")).join());
    const some = (table, from, to) => { let s = ""; for (let i = from; i < to; i++) if (table[i] !== 0) s += i + ":" + table[i] + ","; return s; };
    for (const g of this.big) {
      const a = g * WORDS, b = a + this.table + SLOT_WORDS * this.row.cap;
      out.push(this.words(g).join(), some(wordClock, a * THREADS, b * THREADS), some(seenAt, a * 16, b * 16));
    }
    out.push(this.qover, this.allocs, this.nextId, this.lastPush, this.accepted, sorted(this.settled), this.given);
    out.push(list(this.jobs), list(this.nameless), sorted(this.claiming));
    if (this.q) out.push(this.q.pending, this.q.dupes, this.q.reissued, this.q.ticket, this.q.workers);
    if (this.opt.bound !== undefined) out.push(this.forced);
    return out.join("|");
  }

  // --- the operations of a script
  *mainOp(code) {
    const { row, q } = this;
    if (code === "M") {
      const make = this.text.main(ATOMICS, step, I32, F64, Sab);
      this.q = yield* make({ capacity: row.cap, words: 2 }, row.most === undefined ? {} : { maxReissues: row.most });
      if (row.at !== undefined) this.startAt(row.at);
    } else if (code >= "1" && code <= "9") yield* this.join(+code);
    else if (code >= "a" && code <= "c") yield* this.terminate(this.T[code.charCodeAt(0) - 96]);
    else if (code === "P") {
      const id = this.nextId++, r = yield* q.push([id, id ^ 0x5A5A], 0, 1 + (id & 1));
      this.lastPush = r;
      if (r === 0) { this.accepted.push(id); this.jobs.set(q.ticket, id); } else if (r === 1) this.mark("FULL");
      else if (!(r === 4 && this.qover)) this.fail("code", "push() returned " + r);
    } else if (code === "X") { this.qover = true; yield* q.dispose(); }
    else if (code === "H") this.lastHeld = yield* q.held();
    else if (code === "E") yield* this.takeExhausted();
    else throw new Error("MQO: main has no operation " + code);
  }
  *join(u) {
    const h = this.link(0, u), w = this;
    h.on("res", function* (d) {                         // { t: the ticket, id: the job }
      const first = !w.settled.has(d.id), ok = yield* w.q.settle(d.t);
      if (w.qover) return;
      if (!first) w.mark("second result");
      if (ok !== first || w.jobs.get(d.t) !== d.id) {
        w.fail("settle", "settle() returned " + ok + " for a result of job " + d.id + (first ? ", its first" : ", not its first"));
      }
      w.settled.add(d.id);
    });
    this.handles[u] = h; this.T[u].joined = true;
    yield* this.q.join(h);
  }
  // terminate() of a WorkerHandle: the thread first, then the handle's entries in its queues.
  *terminate(D) {
    const entries = [...this.handles[D.t].__lwMq.values()], box = this.T[0].box;
    D.term = D.lost = D.over = true; D.want = false;
    box[D.t] = this.row.late ? box[D.t].filter((m) => m.type === "res") : [];
    if (this.opt.stop) this.stop(D);
    for (const f of entries) yield* f();
  }
  *takeExhausted() {
    for (let t; (t = this.q.takeExhausted()) !== -1;) {
      const id = this.jobs.get(t), reason = this.row.most !== undefined && this.T.some((D) => D.term);
      if (id === undefined || !reason || this.given.includes(id) || this.settled.has(id)) this.fail("given", "job " + id + " is reported as given up");
      this.given.push(id);
      if (!(yield* this.q.settle(t))) this.fail("settle", "job " + id + " is given up, and cannot be settled");
      this.settled.add(id);
      this.mark("given");
    }
  }
  *workerOp(T, code) {
    const { row } = this, e = T.end;
    if (code === "M") {
      if (T.ctx === null) T.ctx = this.link(T.t, 0);
      const make = this.text.worker(ATOMICS, step, I32, F64, Sab, this.promise[T.t], this.channel[T.t], null);
      const onJob = (v, o, n, t) => this.onJob(T, v, o, n, t);
      T.end = yield* make(T.ctx, { capacity: row.cap, words: 2 }, { inflight: row.inflight || 1, onJob });
      T.ctx.on("lw:mq:end", () => { T.over = true; T.want = false; });
    } else if (code === "W") { yield* e.watch(); T.want = !T.over; }
    else if (code === "U") { T.want = false; yield* e.unwatch(); }
    else if (code === "D") yield* e.drain();
    else if (code === "d") yield* e.drain(1);
    else if (code === "X") { T.over = T.lost = true; T.want = false; yield* e.dispose(); }
    else if (code === "N") {
      const t = T.held.keys().next().value;
      if (t === undefined) return;
      const j = T.held.get(t);
      this.checkWords(T, j);
      if (j.late) T.ctx.post("res", { t, id: j.id });
      T.held.delete(t);
      yield* e.done(t);
    } else throw new Error("MQO: a worker has no operation " + code);
  }

  // --- onJob. Job `id` has the words [id, id ^ 0x5A5A], and the second one only if id is odd.
  how(id) { const { how } = this.row; return how === undefined ? "u" : how[Math.min(id, how.length) - 1]; }
  *onJob(T, v, o, n, t) {
    const id = v[o], how = this.how(id), other = this.jobs.has(t) && this.jobs.get(t) !== id;
    if (!(id >= 1 && id < this.nextId) || n !== 1 + (id & 1) || (n === 2 && v[o + 1] !== (id ^ 0x5A5A)) || other) {
      this.fail("payload", "a job reads " + id + ", length " + n + ", ticket " + t);
      return undefined;
    }
    const runs = (T.runs.get(id) || 0) + 1;
    T.runs.set(id, runs);
    if ((how === "t" && runs === 1) || (how === "T" && runs <= 2)) {
      T.throws.set(id, (T.throws.get(id) || 0) + 1); T.want = false;
      this.mark("throw");
      throw new Error(JOB);
    }
    if (T.held.has(t)) this.fail("twice", "job " + id + " is run again while " + threadName(T.t) + " holds it");
    const j = { v, o, id, wrote: false, late: how === "s" };
    T.held.set(t, j);
    if (T.held.size > (this.row.inflight || 1)) this.fail("inflight", threadName(T.t) + " has " + T.held.size + " jobs");
    if (!j.late) T.ctx.post("res", { t, id });
    if (this.row.look) yield { kind: "look", view: this.words(this.big[0]), i: 0 };
    this.checkWords(T, j);
    if (this.row.scrib) { v[o] = -id; j.wrote = true; }   // the handler writes into its view
    if (how === "h" || how === "s") return true;
    T.held.delete(t);
    if (how === "d") yield* T.end.done(t);
    return undefined;
  }
  checkWords(T, j) {
    const first = j.v[j.o], second = (j.id & 1) === 1 ? j.v[j.o + 1] : j.id ^ 0x5A5A;
    if (first !== (j.wrote ? -j.id : j.id) || second !== (j.id ^ 0x5A5A)) {
      this.fail("payload", "job " + j.id + " reads " + first + ", " + second + " in " + threadName(T.t));
    }
  }
  startAt(p) {                                          // an empty ring whose next position is p
    const h = this.words(this.big[0]), { cap } = this.row;
    for (let i = 0; i < cap; i++) { const x = (p + i) & LAST; h[H_RING + 2 * (x & (cap - 1))] = x; }
    h[H_DEQ] = h[H_ENQ] = h[H_EPOCH] = p;
  }

  // --- whole operations, for the setup and behind the last step
  whole(t, code, arg) {
    this.exec([t, code, arg]);
    for (let i = 0; this.T[t].cur !== null && this.err === null; i++) {
      if (i > STEP_CAP) { this.fail("endless", threadName(t) + ":" + code + " does not end"); return; }
      this.exec([t, "."]);
    }
  }
  flush() {
    for (let i = 0; this.err === null; i++) {
      if (i > STEP_CAP) { this.fail("endless", "messages and wakes without end"); return; }
      const e = this.enabled().find((x) => "mwtk".includes(x[1]));
      if (e === undefined) return;
      this.whole(...e);
    }
  }
  setup() {
    for (const s of this.row.setup.split(" ")) { if (s === "~") this.flush(); else this.whole(+s[0], s[1]); }
    this.row.p.forEach((s, t) => { this.T[t].script = s; });
    this.last = -1; this.forced = 0;
  }

  // --- the judgement: all is quiet, no event is possible
  sum(get) { let n = 0; for (const T of this.T) n += get(T) || 0; return n; }
  ran(id) { return this.sum((T) => T.runs.get(id)); }
  // Once; once more for each throw, for each run in a worker that was lost, and for each time
  // main found no name on its claim.
  tooOften() {
    for (let id = 1; id < this.nextId; id++) {
      const most = 1 + this.sum((T) => T.throws.get(id)) + this.sum((T) => T.lost ? T.runs.get(id) : 0) + (this.nameless.get(id) || 0);
      if (this.ran(id) > most) { this.fail("twice", "job " + id + " ran " + this.ran(id) + " times, " + most + " allowed"); return true; }
    }
    return false;
  }
  judge() {
    if (this.err !== null) return;
    this.judgeRest();
    if (this.err === null && !this.qover) this.judgeFinale();
  }
  judgeRest() {
    const newest = this.big[this.big.length - 1], h = this.words(newest), jobs = (h[H_ENQ] - h[H_DEQ]) & LAST, places = this.row.inflight || 1;
    if (this.q !== null && this.q.reissued > 0) this.mark("re-issued");
    for (const g of this.big) {
      // A wait that a dead thread had stays counted, and nobody minds.
      const n = this.futex.filter((f) => f.region === g).length + this.sum((T) => T.dead ? T.waits.get(g) : 0), is = this.words(g)[H_WAITERS];
      if (is !== n) return this.fail("waiters", this.wordName(g * WORDS + H_WAITERS) + " is " + is + ", and " + n + " wait");
    }
    if (this.tooOften()) return undefined;
    for (const f of this.futex) {
      if (f.region !== newest && this.big.includes(f.region)) return this.fail("asleep", threadName(f.t) + " still waits on a memory that was replaced");
    }
    if (this.qover) {
      if (this.futex.some((f) => this.big.includes(f.region))) return this.fail("asleep", "a wait is left behind main's dispose()");
      const alive = this.T.find((T) => T.t > 0 && T.end && (T.end.attached || T.end.watching));
      if (alive !== undefined) return this.fail("ended", threadName(alive.t) + " lives on behind main's dispose()");
      return undefined;
    }
    const members = this.T.filter((T) => T.joined && T.end && !T.over);
    for (const T of members) if (!T.end.attached) return this.fail("attached", threadName(T.t) + " has no memory");
    if (this.q !== null && this.q.workers !== members.length) return this.fail("workers", "workers is " + this.q.workers + ", and there are " + members.length);
    for (const T of this.T) {
      if (T.t === 0 || !T.end) continue;
      if (T.end.watching !== T.want) return this.fail("watching", threadName(T.t) + " says watching " + T.end.watching);
      if (!T.want || !T.end.attached || T.held.size >= places) continue;
      if (jobs > 0) return this.fail("asleep", threadName(T.t) + " rests beside " + jobs + " jobs");
      if (!this.futex.some((f) => f.t === T.t && f.region === newest)) return this.fail("notarmed", threadName(T.t) + " watches, and does not wait");
    }
    return undefined;
  }
  // Every worker that lives finishes what it holds and what is in the ring.
  finish() {
    for (let round = 0; round < 4; round++) {
      for (const T of this.T) {
        if (T.t === 0 || !T.end || T.over || T.dead) continue;
        while (T.held.size !== 0 && this.err === null) this.whole(T.t, "N");
        this.flush();
        if (this.err === null && !T.end.watching) this.whole(T.t, "D");
        this.flush();
        if (this.err !== null) return;
      }
    }
  }
  judgeFinale() {
    const { cap, failAt } = this.row;
    for (const T of this.T) T.script = "";
    if (failAt !== undefined) this.whole(0, "P");       // a recovery may still be owed: a push() tries again
    const alive = this.T.some((T) => T.t > 0 && T.end && !T.over);
    this.finish();
    if (this.err !== null || !alive) return undefined;
    this.whole(0, "E");
    if (this.err !== null) return undefined;
    for (const id of this.accepted) if (!this.settled.has(id)) return this.fail("lost", "job " + id + " was never settled");
    if (this.tooOften()) return undefined;
    if (!this.T.some((T) => T.lost)) {
      for (const id of this.accepted) {
        const n = { t: 2, T: 3 }[this.how(id)] || 1;
        if (this.ran(id) !== n) return this.fail("lost", "job " + id + " ran " + this.ran(id) + " times, not " + n);
      }
    }
    this.whole(0, "H");
    if (this.q.pending !== 0) return this.fail("pending", "pending is " + this.q.pending + " with every job settled");
    if (this.lastHeld !== 0) return this.fail("held", "held is " + this.lastHeld + " with every job over");
    // The queue is empty now: it takes a full ring of jobs, and then one after the other.
    for (let i = 0; i < 2 * cap + 1; i++) {
      this.whole(0, "P");
      if (this.err !== null) return undefined;
      if (this.lastPush !== 0) return this.fail("full", "push() " + (i + 1) + " of the end returned " + this.lastPush + ", and there is room");
      if (i < cap - 1) continue;
      this.flush(); this.finish();
    }
    if (this.err === null && this.settled.size !== this.accepted.length) this.fail("lost", "a job of the last pushes was never settled");
    return undefined;
  }
}

// ---------------------------------------------------------------------------
// The walk. Each order is run again from the start up to its last choice: a generator cannot be
// copied. opt, beside that of World: merge (default true), cap (states), full (compare every
// merged state in full), ends (a Set for the digests of the end states), judge (default true).
// ---------------------------------------------------------------------------
function fold(s) {                                      // a long text in 53 bits
  let a = 1, b = 2;
  for (let i = 0; i < s.length; i++) { const c = s.charCodeAt(i); a = mix1(a, c); b = mix2(b, c); }
  return (a >>> 0) * 0x200000 + (b >>> 11);
}

export function walk(text, row, opt) {
  opt = { ...opt, marks: {} };
  if (opt.bound === undefined && row.bound !== undefined) opt.bound = row.bound;
  const seen = opt.full ? new Map() : new Set(), path = [], cap = opt.cap || STATE_CAP;   // path: { list, i }, the choices so far
  const r = { verdict: "", text: "", ends: 0, states: 0, replays: 0, deepest: 0, compared: 0, merged: 0, marks: opt.marks, trace: "" };
  for (;;) {
    const w = new World(text, row, opt);
    r.replays++;
    w.setup();
    if (w.err !== null) return { ...r, verdict: "setup: " + w.err.verdict, text: w.err.text };
    // Only the last choice is new: what comes before was checked when it was new.
    w.replaying = true;
    for (let d = 0; d < path.length && w.err === null; d++) {
      if (d === path.length - 1) w.replaying = false;
      w.exec(path[d].list[path[d].i]);
    }
    w.replaying = false;
    let certain = false;                                // a verdict of the walk itself: no replay can show it
    while (w.err === null) {
      if (path.length !== 0) {
        if (opt.merge !== false) {
          const k = w.key();
          if (seen.has(k)) {
            r.merged++;
            if (opt.full && seen.get(k) !== fold(w.digest())) { certain = true; w.fail("state", "two states have one key"); }
            break;
          }
          if (opt.full) seen.set(k, fold(w.digest())); else seen.add(k);
        }
        r.states++;
      }
      const list = w.enabled();
      if (list.length === 0) {
        r.ends++;
        if (opt.ends !== undefined) opt.ends.add(w.digest());
        if (opt.judge !== false) w.judge();
        break;
      }
      if (path.length >= STEP_CAP) { certain = true; w.fail("endless", "an order of more than " + STEP_CAP + " steps"); break; }
      path.push({ list, i: 0 });
      w.exec(list[0]);
    }
    r.compared += w.compared;
    if (path.length > r.deepest) r.deepest = path.length;
    if (w.err !== null) {
      const again = replay(text, row, opt, path.map((c) => c.list[c.i]));
      const same = certain || again.verdict === w.err.verdict;
      return { ...r, verdict: same ? w.err.verdict : "not the same twice", text: w.err.text, trace: again.trace };
    }
    while (path.length !== 0 && path[path.length - 1].i + 1 >= path[path.length - 1].list.length) path.pop();
    if (path.length === 0) return r;
    path[path.length - 1].i++;
    if (r.states > cap) return { ...r, verdict: "not finished", text: "more than " + cap + " states" };
  }
}

// One order: the events of a walk, or the names a trace has. Returns the verdict and the trace.
const QUIET = "all is quiet";
function replay(text, row, opt, events) {
  const names = [], w = new World(text, row, { ...opt, names: undefined });
  w.setup();
  w.opt.names = names;
  let quiet = false;
  for (const e of events) {
    if (w.err !== null || e === QUIET) break;
    const list = w.enabled(), found = typeof e === "string" ? list.find((x) => w.name(x) === e) : e;
    if (found === undefined) {
      throw new UsageError("the trace is not possible: '" + e + "' after " + names.length + " steps; possible: " + list.map((x) => w.name(x)).join(" ; "));
    }
    w.exec(found);
  }
  if (w.err === null && w.enabled().length === 0) {
    quiet = true;
    names.push(QUIET);
    w.opt.names = undefined;
    if (opt.judge !== false) w.judge();
  }
  return { verdict: w.err === null ? "" : w.err.verdict, text: w.err === null ? "" : w.err.text, quiet, trace: names.join(" ; ") };
}

// ---------------------------------------------------------------------------
// SELF-CHECKS: is the walk right? Each returns the line to print, and throws if it is not.
// ---------------------------------------------------------------------------
const texts = new Map();                                // the built texts of this thread
function textFor(source, small, control) {
  const id = (small || 0) + (control === undefined ? "" : control.id);
  if (!texts.has(id)) texts.set(id, build(control === undefined ? source : splice(source, control.id, control.edits), small));
  return texts.get(id);
}
const controlOf = (id) => id === undefined ? undefined : CONTROLS.find((c) => c.id === id);
const expect = (ok, text) => { if (!ok) throw new Error(text); };

// Rows of so few orders that each can be walked alone.
const TINY = {
  pushDrain: { cap: 2, workers: 1, setup: UP1, p: ["P", "D"] },
  watchEnd: { cap: 2, workers: 1, setup: UP1, p: ["X", "W"] },
  wake: { cap: 2, workers: 2, setup: UP2 + " 2W ~", p: ["P", "U", ""] },
  twoClaims: { cap: 2, workers: 2, setup: UP2 + " 0P", p: ["", "d", "d"] },
  dieIdle: { cap: 2, workers: 2, setup: UP2 + " 0P", p: ["a", "", "d"], stop: true },
  dieClaims: { cap: 2, workers: 2, setup: UP2 + " 0P", p: ["a", "d", ""], stop: true },
  leftHeld: { cap: 2, workers: 2, setup: UP2 + " 0P 1d", p: ["", "X", "d"], how: "s" },
};

// A text of a few lines in place of mpmc(): main runs a(view), worker 1 b(view), worker 2 c(view),
// as one operation each. FLAG and DATA are two words of a header that nothing else uses.
const FLAG = H_STATE - 1, DATA = H_STATE - 2;
function walkSmall(bodies, opt) {
  let view = null, made = 0;
  const text = {
    main: () => function* () { made = 0; view = new I32(new Sab(1024)); return { push: function* () { yield* bodies[0](view); return 0; } }; },
    worker: () => function* () { const body = bodies[++made]; return { drain: function* () { yield* body(view); } }; },
  };
  const setup = ["0M", "1M", "2M"].slice(0, bodies.length).join(" ");
  return walk(text, { cap: 2, workers: bodies.length - 1, setup, p: ["P", "D", "D"].slice(0, bodies.length) }, { judge: false, ...opt });
}
function* nothing() { /* no step */ }

export const CHECKS = {
  // Orders counted by hand. A drain() of an empty ring is three events: its start, the load of
  // DEQ, the load of the cell. k workers that do nothing else are (3k)! / 6^k orders.
  counts(source) {
    const text = textFor(source), out = [];
    for (const [scripts, want] of [[["D"], 1], [["D", "D"], 20], [["D", "D", "D"], 1680], [["DD", "D"], 84]]) {
      const row = { cap: 2, workers: scripts.length, setup: [UP1, UP2, UP3][scripts.length - 1], p: ["", ...scripts] };
      const got = walk(text, row, { merge: false }).ends;
      expect(got === want, "empty drains " + scripts.join(" ") + ": " + got + " orders, by hand " + want);
      out.push(got);
    }
    return "orders counted by hand: " + out.join(", ");
  },

  // Every order, one by one, against the merged walk: the same verdict and the same end states,
  // which are compared in full. On a broken text the first bad order must be the same one.
  merged(source) {
    const out = [], red = [];
    const both = (text, row, stop) => {
      const endsA = new Set(), endsB = new Set();
      return { endsA, endsB, a: walk(text, row, { stop, merge: false, ends: endsA }), b: walk(text, row, { stop, ends: endsB }) };
    };
    for (const name in TINY) {
      const { a, b, endsA, endsB } = both(textFor(source), TINY[name], TINY[name].stop);
      expect(a.verdict === "" && b.verdict === "", name + ": every order says '" + a.verdict + "', merged '" + b.verdict + "'");
      expect(endsA.size === endsB.size && [...endsA].every((x) => endsB.has(x)), name + ": " + endsA.size + " end states, merged " + endsB.size);
      out.push(name + " " + a.ends + " -> " + b.ends);
    }
    for (const [id, name, row] of [["wakeFirst", "arm", ROWS.arm], ["noRouse", "watchEnd", TINY.watchEnd], ["notEqualKeepsWaiters", "watchEnd", TINY.watchEnd],
      ["claimLoadStore", "twoClaims", TINY.twoClaims], ["zeroKept", "dieClaims", TINY.dieClaims]]) {
      const { a, b } = both(textFor(source, undefined, controlOf(id)), row, row.stop), { want } = controlOf(id), at = id + " on " + name + ": ";
      expect(a.verdict === want && b.verdict === want, at + "every order says '" + a.verdict + "', merged '" + b.verdict + "', not '" + want + "'");
      expect(a.trace === b.trace, at + "the first bad order is not the same");
      red.push(id);
    }
    return "every order against merged: " + out.join(", ") + "; the same first bad order: " + red.join(", ");
  },

  // Two states with one key are the same state: threads, memory, clocks and the harness's own
  // records are compared in full wherever the walk merges. No row needs the memory or the order
  // of the queue in the key (the histories say it all), so two small texts ask for them.
  sameState(source) {
    const out = [];
    for (const [name, stop] of [["kept", false], ["again", false], ["left", false], ["unw", false], ["owedW2", false], ["dieW1", true], ["thr", false], ["turn", false]]) {
      const row = ROWS[name], r = walk(textFor(source, row.small), row, { full: true, stop });
      expect(r.verdict === "", name + ": " + r.verdict + ": " + r.text);
      expect(r.merged > 0, name + " merged nothing");
      out.push(name + " " + r.merged);
    }
    const stores = walkSmall([nothing, function* (v) { yield step("store", v, DATA, 1); }, function* (v) { yield step("store", v, DATA, 2); }]).ends;
    const wait = function* (v) { const q = yield step("waitAsync", v, FLAG, 0); q.value.then(nothing); }, waits = walkSmall([nothing, wait, wait]).ends;
    expect(stores === 2 && waits === 2, "two stores end in " + stores + " states, two waits in " + waits + ", not in 2");
    return "merged states compared in full: " + out.join(", ") + "; two orders of two stores, and of two waits, stay two";
  },

  // The steps enabled() leaves out only repeat orders. owedW2 and owedWW are the rows in
  // which a worker that stops with its wait still in the queue makes a difference.
  skipped(source) {
    const out = [];
    let red = 0;
    const good = [["die"], ["kept"], ["again"], ["left"], ["dieArm1"], ["owedW2"], ["owedWW"]];
    for (const [name, id] of [...good, ["die", "zeroKept"], ["kept", "copyShared"], ["again", "runAgain"]]) {
      const row = ROWS[name], text = textFor(source, row.small, controlOf(id)), at = name + (id ? " with " + id : "") + ": ";
      const a = walk(text, row, { noskip: true }), b = walk(text, row, {});
      expect(a.verdict === b.verdict, at + "'" + a.verdict + "' with every step, '" + b.verdict + "' without");
      expect((a.verdict === "") === (id === undefined), at + "verdict '" + a.verdict + "'");
      if (id !== undefined) { red++; continue; }
      const all = a.ends + " ends and " + a.states + " states", few = b.ends + " and " + b.states;
      expect(a.ends === b.ends && b.states <= a.states, at + all + " with every step, " + few + " without");
      out.push(name + " " + a.states + " -> " + b.states);
    }
    return "skipped steps, the same ends: " + out.join(", ") + "; " + red + " red alike";
  },

  // The race clocks on texts of a few lines: who must be caught, and who must not.
  races() {
    const write = function* (v) { v[DATA] = 7; yield step("store", v, FLAG, 1); };
    const read = function* (v) { return (yield step("load", v, FLAG)) === 1 ? v[DATA] : 0; };
    const blind = function* (v) { yield step("load", v, FLAG); return v[DATA]; };
    const lock = function* (v) { if ((yield step("compareExchange", v, FLAG, 0, 1)) === 0) { v[DATA] = 1; yield step("store", v, FLAG, 0); } };
    const waiter = function* (v) { const q = yield step("waitAsync", v, FLAG, 0); q.value.then(function* () { return v[DATA]; }); };
    const cases = {
      "a flag behind the write": ["", write, read],
      "a lock on both sides": ["", lock, lock],
      "two readers": ["", blind, blind],
      "atomics on both sides": ["", function* (v) { yield step("store", v, DATA, 1); }, function* (v) { yield step("add", v, DATA, 1); }],
      "a flag before the write": ["race", function* (v) { yield step("store", v, FLAG, 1); v[DATA] = 7; }, read],
      "a reader that does not look": ["race", write, blind],
      "a flag that is a plain write": ["race", function* (v) { v[DATA] = 7; v[FLAG] = 1; yield step("load", v, 0); }, read],
      "a plain read beside an atomic write": ["race", function* (v) { yield step("store", v, DATA, 1); }, blind],
      "a wake orders nothing": ["race", function* (v) { v[DATA] = 7; yield step("notify", v, FLAG); }, waiter],
    };
    let red = 0;
    for (const name in cases) {
      const [want, a, b] = cases[name], r = walkSmall([a, b], { merge: false });
      expect(r.verdict === want, name + ": '" + r.verdict + "' (" + r.text + "), not '" + want + "'");
      expect(r.ends > 1 || want !== "", name + ": one order only");
      if (want !== "") red++;
    }
    return "race clocks: " + red + " races caught, " + (Object.keys(cases).length - red) + " good pairs left alone";
  },

  // The judges themselves: rowJob() and controlJob() must say no when they should, and the rows
  // that the tier and --long walk must be the rows that have a pin.
  judged(source) {
    const good = { kind: "row", name: "held", mode: "all", pins: "note" }, wrong = [];
    const says = (what, r, line) => {
      expect(!r.ok && r.lines.some((l) => l.startsWith("MQO BAD " + line)), "a judge lets this pass: " + what);
      wrong.push(what);
    };
    const calm = rowJob(source, good);
    expect(calm.ok, "a good row is judged bad: " + calm.lines.join(" "));
    says("a verdict", rowJob(source, { ...good, mutant: "ticketLate" }), "held: race: ");
    says("a wrong pin", rowJob(source, { ...good, pins: "judge", pin: [calm.pin[0], calm.pin[1] + 1] }), "held: pinned ");
    says("a mark that no order reached", rowJob(source, { ...good, row: { ...ROWS.held, need: ["nothing"] } }), "held: no order reached 'nothing'");
    const alone = { cap: 2, workers: 1, setup: "0M", p: ["P", ""], tier: "all" };
    says("clocks that compared nothing", rowJob(source, { ...good, row: alone }), "held: its race clocks");
    says("another verdict of a control", controlJob(source, { name: "ticketLate", want: "twice" }), "control ticketLate on held: 'race', not 'twice'");
    const walked = rowsFor({ long: true }).map((j) => rowId(j.name, j.mode)).sort().join(), pinned = Object.keys(PINS).sort().join();
    expect(walked === pinned, "the rows that are walked are not the rows that have a pin: " + walked + " / " + pinned);
    return "said to be bad: " + wrong.join(", ") + "; " + Object.keys(PINS).length + " pins, one for each row that is walked";
  },

  // The rewritten text does what the real one does: see below.
  rewritten: (source) => compareTexts(source),
};

// ---------------------------------------------------------------------------
// The rewritten text against the real one. The same random list of whole operations runs on
// both, with two workers, terminate(), ends that leave, allocations that fail, maxReissues and
// done(). Every Atomics call with its arguments and its result, every message, every onJob call
// and every value that is returned must be equal.
// ---------------------------------------------------------------------------
const RUNS = 240, OPS = 140;
const stepOnReal = (kind, view, i, x, y) => ({ kind, view, i, x, y });   // no proxies here, and no race clocks

function randomRun(text, rewritten, seed, stats) {
  let x = seed | 1;
  const random = (n) => { x ^= x << 13; x ^= x >>> 17; x ^= x << 5; return (x >>> 0) % n; };
  const lines = [], ids = new Map(), count = (k) => { stats[k] = (stats[k] || 0) + 1; };
  const bufferId = (b) => { if (!ids.has(b)) ids.set(b, ids.size); return ids.get(b); };
  // --- the globals
  let waits = [], allocs = 0, current = 0;
  const failAt = random(3) === 0 ? 2 + random(3) : 0;
  const atomic = (kind, ...a) => {
    const [v, i, y, z] = a;
    let r;
    if (kind === "waitAsync") {
      if (Atomics.load(v, i) !== y) r = { async: false, value: "not-equal" }; else {
        const w = { t: current, buffer: v.buffer, i, then: null, ready: false };
        waits.push(w);
        r = { async: true, value: { then(f) { w.then = f; } } };
      }
    } else if (kind === "notify") {
      r = 0;
      for (const w of waits) if (r < (y === undefined ? Infinity : y) && !w.ready && w.buffer === v.buffer && w.i === i) { w.ready = true; r++; }
    } else r = Atomics[kind](...a);
    lines.push([kind, bufferId(v.buffer), i, y, z, typeof r === "object" ? r.async : r].join(" "));
    count("Atomics calls");
    return r;
  };
  const shim = {};
  for (const k of ["load", "store", "add", "sub", "compareExchange", "waitAsync", "notify"]) shim[k] = (...a) => atomic(k, ...a);
  const Memory = function (bytes) {
    if (bytes > 4 && ++allocs === failAt) { count("failed allocations"); throw new RangeError("no memory"); }
    return new RealSab(bytes);
  };
  Memory.prototype = RealSab.prototype;
  // --- the threads: 0 main, 1 and 2 workers
  const micro = [[], [], []], tasks = [[], [], []], boxes = { "0>1": [], "0>2": [], "1>0": [], "2>0": [] }, dead = [false, false, false];
  const finish = (g) => {                               // a generator runs to its end, a value is a value
    if (!g || typeof g.next !== "function") return g;
    for (let v; ;) { const s = g.next(v); if (s.done) return s.value; v = atomic(s.value.kind, s.value.view, s.value.i, s.value.x, s.value.y); }
  };
  const call = (t, f) => {
    let r;
    current = t;
    try { r = finish(f()); lines.push("returns " + (typeof r === "object" ? "an object" : r)); } catch (e) { lines.push("throws " + e.message); }
    while (micro[t].length !== 0) { try { finish(micro[t].shift()()); } catch (e) { lines.push("a microtask throws " + e.message); } }
    return r;
  };
  const link = (from, to) => {
    const listeners = new Map();
    return {
      listeners,
      on(type, f) { if (!listeners.has(type)) listeners.set(type, new Set()); listeners.get(type).add(f); return () => listeners.get(type).delete(f); },
      post(type, d) {
        lines.push("post " + from + ">" + to + " " + type + " " + [d.id, d.k, d.w, d.g, d.why].join());
        if (!dead[from] && !dead[to]) boxes[from + ">" + to].push([type, d]);
      },
    };
  };
  const promise = (t) => ({ resolve: () => ({ then: (f) => { micro[t].push(f); } }) });
  const channel = (t) => class {
    constructor() {
      const p = { onmessage: null, close() {} };
      this.port1 = p;
      this.port2 = { postMessage() { tasks[t].push(() => p.onmessage({ data: 0 })); } };
    }
  };
  // --- the two ends
  const cap = 2 << random(2), layout = { capacity: cap, words: 2 }, options = random(2) === 0 ? {} : { maxReissues: random(2) }, inflight = 1 + random(2);
  const P = text.plain, strict = "\"use strict\";";
  const makeMain = rewritten ? text.main(ATOMICS, stepOnReal, RealI32, RealF64, Memory)
    : new Function("Atomics", "SharedArrayBuffer", strict + P.shape + "class WorkerHandle {}\n" + P.main + RETURN_MAIN)(shim, Memory);
  const realWorker = new Function("Atomics", "SharedArrayBuffer", "Promise", "MessageChannel", "setTimeout", strict + P.shape + P.worker + RETURN_WORKER);
  const makeWorker = (t) => rewritten ? text.worker(ATOMICS, stepOnReal, RealI32, RealF64, Memory, promise(t), channel(t), null)
    : realWorker(shim, Memory, promise(t), channel(t), null);
  const q = call(0, () => makeMain(layout, options));
  const ends = [null, null, null], held = [[], [], []], handles = [null, link(0, 1), link(0, 2)], ctx = [null, link(1, 0), link(2, 0)];
  const body = (t, v, o, n, ticket) => {
    const how = random(7);
    lines.push("onJob " + t + " " + v[o] + " " + n + " " + ticket + " " + how);
    if (how === 0) throw new Error("job");
    if (how <= 2) { held[t].push(ticket); return true; }
    if (how === 3) return "done";
    if (how === 4) return random(4) === 0 ? 5 : undefined;   // 5: an answer that is not allowed
    if (how === 5) v[o] = -1;
    return undefined;
  };
  const onJob = (t) => rewritten
    ? function* (v, o, n, ticket) { const r = body(t, v, o, n, ticket); if (r !== "done") return r; yield* ends[t].done(ticket); return undefined; }
    : (v, o, n, ticket) => { const r = body(t, v, o, n, ticket); if (r !== "done") return r; ends[t].done(ticket); return undefined; };
  const makeEnd = (t) => { ends[t] = call(t, () => makeWorker(t)(ctx[t], layout, { inflight, onJob: onJob(t) })); };
  makeEnd(1); makeEnd(2);
  call(0, () => q.join(handles[1])); call(0, () => q.join(handles[2]));
  const deliver = (key) => {
    const [from, to] = key.split(">").map(Number), m = boxes[key].shift();
    if (m === undefined || dead[to]) return;
    lines.push("deliver " + key + " " + m[0]);
    for (const f of [...((to === 0 ? handles[from] : ctx[to]).listeners.get(m[0]) || [])]) call(to, () => f(m[1]));
  };
  const terminate = (t) => {
    count("terminated"); dead[t] = true;
    boxes["0>" + t].length = boxes[t + ">0"].length = 0;
    waits = waits.filter((w) => w.t !== t);
    for (const f of [...handles[t].__lwMq.values()]) call(0, f);
  };
  const mainOp = (c, n, t) => {
    if (c < 22) call(0, () => q.push([n + 1, 7], 0, 1 + random(2)));
    else if (c < 52) deliver(["0>1", "0>2", "1>0", "2>0"][random(4)]);
    else if (c < 60) {                                  // a result: a held job, or any number
      const ticket = held[1].concat(held[2])[0], any = random(3 * cap);
      call(0, () => q.settle(ticket === undefined || random(3) === 0 ? any : ticket));
    } else if (c < 62) {
      const ticket = call(0, () => q.takeExhausted());
      if (ticket !== -1) { count("given up"); call(0, () => q.settle(ticket)); }
    } else if (c < 64) call(0, () => rewritten ? q.held() : q.held);
    else if (c === 64 && !dead[1] && !dead[2]) terminate(t);
    else if (c === 99 && n > OPS - 20 && random(3) === 0) { count("disposed"); call(0, () => q.dispose()); }
  };
  const workerOp = (c, t) => {
    const e = ends[t];
    if (c >= 65 && c < 74) call(t, () => e.drain(1 + random(3)));
    else if (c >= 74 && c < 80) call(t, () => e.watch());
    else if (c === 80) call(t, () => e.unwatch());
    else if (c > 80 && c < 87) { const ticket = held[t].shift(); call(t, () => e.done(ticket === undefined ? 3 : ticket)); }
    else if (c >= 87 && c < 96) {
      const w = waits.find((f) => f.t === t && f.ready && f.then !== null);
      if (w !== undefined) { waits.splice(waits.indexOf(w), 1); count("wakes"); call(t, w.then); }
    } else if (c === 96) { if (tasks[t].length !== 0) call(t, tasks[t].shift()); }
    else if (c === 97 && random(4) === 0) {             // it leaves, and another end is made on the same ctx
      count("left"); held[t].length = 0;
      call(t, () => e.dispose());
      makeEnd(t);
    }
  };
  for (let n = 0; n < OPS; n++) {
    const c = random(100), t = 1 + random(2);
    lines.push("#" + n + " " + c + " " + t);
    mainOp(c, n, t);
    if (!dead[t]) workerOp(c, t);
    lines.push([q.pending, q.dupes, q.ticket, q.reissued, q.workers, ends[t].attached, ends[t].watching].join(" "));
  }
  if (q.reissued > 0) count("runs with a re-issue");
  return lines;
}

function compareTexts(source) {
  const stats = {}, right = textFor(source), broken = textFor(source, undefined, controlOf("heldKept"));
  const differ = (a, b) => { const k = a.findIndex((l, i) => l !== b[i]); return k < 0 && a.length !== b.length ? a.length : k; };
  let caught = 0;
  for (let i = 1; i <= RUNS; i++) {
    const real = randomRun(right, false, i * 7919, stats), k = differ(real, randomRun(right, true, i * 7919, {}));
    expect(k < 0, "run " + i + " differs at line " + k + ". The real text: " + real.slice(Math.max(0, k - 2), k + 1).join(" | "));
    // The control: a rewritten text with one small fault in recover() must not pass.
    if (differ(real, randomRun(broken, true, i * 7919, {})) >= 0) caught++;
  }
  for (const k of ["terminated", "left", "failed allocations", "given up", "wakes", "disposed", "runs with a re-issue"]) {
    expect(stats[k] > 0, "no run has: " + k);
  }
  expect(caught > 0, "its own control is not caught");
  return "rewritten against real text: " + RUNS + " runs equal, " + right.sites + " Atomics sites; " +
    Object.keys(stats).map((k) => k + " " + stats[k]).join(", ") + "; its control differs in " + caught + " runs";
}

// ---------------------------------------------------------------------------
// The jobs: rows, controls and checks. Each is independent, so threads can share them.
// A job is { kind, name, .. }; its result { ok, lines, pin }.
// ---------------------------------------------------------------------------
const seconds = (ms) => (ms / 1000).toFixed(2) + " s";
const rowId = (name, mode) => name + (mode === "stop" ? "/stop" : "");

// job.row and job.pin take the place of the row's own, for the check `judged`.
function rowJob(source, job) {
  const row = job.row || ROWS[job.name], id = rowId(job.name, job.mode), control = controlOf(job.mutant), t0 = performance.now();
  const r = walk(textFor(source, row.small, control), row, { stop: job.mode === "stop", rest: control !== undefined && control.rest, bound: job.bound, cap: job.long ? STATE_CAP_LONG : STATE_CAP });
  const bound = job.bound === undefined ? row.bound : job.bound, marks = Object.keys(r.marks).sort();
  const lines = ["MQO " + id + (control ? " with " + control.id : "") + ": " + r.ends + " ends, " + r.states + " states, " + r.deepest + " deep" +
    (bound === undefined ? "" : ", at most " + bound + " forced switches") + ", " + r.compared + " clock checks, " + seconds(performance.now() - t0) +
    (marks.length === 0 ? "" : " | " + marks.join(", "))];
  const bad = (text) => { lines.push("MQO BAD " + id + ": " + text); };
  if (r.verdict !== "") {
    bad(r.verdict + ": " + r.text.split("\n").slice(0, 3).join(" "));
    if (r.trace.length > 20000) lines.push("  (its trace is too long to print)");
    else if (r.trace !== "") lines.push("  --replay " + id + " \"" + r.trace + "\"" + (control ? " --mutant " + control.id : ""));
    return { ok: false, lines, pin: null };
  }
  if (r.compared === 0) bad("its race clocks compared nothing");
  // What a row needs, it needs in the ways the tier walks it.
  const own = control === undefined && bound === row.bound && (row.tier === job.mode || row.long === job.mode);
  if (own) for (const m of row.need || []) if (!r.marks[m]) bad("no order reached '" + m + "'");
  if (job.pins !== undefined && lines.length === 1) {
    const want = job.pin || PINS[id] || [0, 0];
    if (want[0] !== r.ends || want[1] !== r.states) {
      const text = "pinned " + want[0] + " ends, " + want[1] + " states, now " + r.ends + " ends, " + r.states + " states";
      if (job.pins === "note") lines.push("MQO note " + id + ": " + text + " (another build: not judged)"); else bad(text + ". " + PINS_MOVED);
    }
  }
  return { ok: !lines.some((l) => l.startsWith("MQO BAD")), lines, pin: [r.ends, r.states] };
}

function controlJob(source, job) {
  const c = controlOf(job.name), row = ROWS[c.row], want = job.want || c.want, t0 = performance.now();
  const r = walk(textFor(source, row.small, c), row, { stop: c.mode === "stop", rest: c.rest }), ok = r.verdict === want;
  const said = "control " + c.id + " on " + rowId(c.row, c.mode) + ": '" + r.verdict + "'";
  const after = " after " + r.states + " states, " + seconds(performance.now() - t0);
  if (ok) return { ok, lines: ["MQO " + said + after + " | " + c.why] };
  return { ok, lines: ["MQO BAD " + said + ", not '" + want + "'" + after + " | " + c.why + " | " + r.text] };
}

function checkJob(source, job) {
  const t0 = performance.now(), line = CHECKS[job.name](source);
  return { ok: true, lines: ["MQO check " + job.name + ": " + line + ", " + seconds(performance.now() - t0)] };
}

const PERFORM = { row: rowJob, control: controlJob, check: checkJob };
function perform(source, job) {
  const t0 = performance.now();
  let r;
  try { r = PERFORM[job.kind](source, job); } catch (e) { r = { ok: false, lines: ["MQO BAD " + job.kind + " " + job.name + ": " + e.message] }; }
  return { ...r, ms: performance.now() - t0 };
}

// ms one job may take in a thread, by its kind: many times what it needs. A long row has its own.
const LIMITS = { row: 60000, control: 20000, check: 60000 }, LONG_LIMIT = 1200000;
const limitOf = (j) => j.long ? LONG_LIMIT : LIMITS[j.kind];

// The big jobs first, or one thread is left alone with the last of them.
const CHECK_WEIGHT = 40000;
const weight = (j) => j.kind === "row" ? (PINS[rowId(j.name, j.mode)] || [0, 1e9])[1] : j.kind === "check" ? CHECK_WEIGHT : 1;

// Run the jobs, print their lines in the order of the list, and return the results. A thread
// that crashes, ends or is over the limit of its job fails that job, and the rest still run.
async function runJobs(source, jobs, threads) {
  const results = new Array(jobs.length);
  let printed = 0;
  const take = (i, r) => {
    results[i] = r;
    for (; results[printed] !== undefined; printed++) for (const l of results[printed].lines) log(l);
  };
  if (threads <= 1) jobs.forEach((j, i) => { take(i, perform(source, j)); });
  else {
    const order = jobs.map((_, i) => i).sort((a, b) => weight(jobs[b]) - weight(jobs[a]));
    const one = () => new Promise((resolve) => {
      let i = order.shift(), timer, began = 0;
      if (i === undefined) { resolve(); return; }
      const thread = new NodeWorker(SELF, { workerData: { mqo: source } });
      const end = (why) => {                            // the thread is over; a new one takes the rest
        if (i === undefined) return;
        const lost = i;
        i = undefined;
        clearTimeout(timer);
        take(lost, { ok: false, ms: performance.now() - began, lines: ["MQO BAD " + jobs[lost].kind + " " + jobs[lost].name + ": its thread " + why] });
        thread.terminate().then(one).then(resolve);
      };
      const send = () => {
        const limit = limitOf(jobs[i]);
        began = performance.now();
        timer = setTimeout(end, limit, "said nothing for " + seconds(limit));
        thread.postMessage(jobs[i]);
      };
      thread.on("message", (r) => {
        clearTimeout(timer);
        if (i === undefined) return;
        take(i, r);
        i = order.shift();
        if (i === undefined) thread.terminate().then(resolve); else send();
      });
      thread.on("error", (e) => { end("crashed: " + e.message); });
      thread.on("exit", (code) => { end("ended with code " + code); });
      send();
    });
    await Promise.all(Array.from({ length: threads }, one));
  }
  const missing = jobs.filter((_, i) => results[i] === undefined);
  if (missing.length !== 0) throw new Error(missing.length + " jobs have no result: " + missing.map((j) => j.name).join(" "));
  return results;
}

// ---------------------------------------------------------------------------
// The tier.
// ---------------------------------------------------------------------------
const rowsOf = (where) => Object.keys(ROWS).filter((n) => ROWS[n][where] !== undefined)
  .map((n) => ({ kind: "row", name: n, mode: ROWS[n][where], long: where === "long" }));

const rowsFor = (opt) => rowsOf("tier").concat(opt.long ? rowsOf("long") : []);

async function runTier(source, opt) {
  const t0 = performance.now(), rows = rowsFor(opt);
  for (const j of rows) j.pins = opt.build === undefined ? "judge" : "note";
  const jobs = rows.concat(CONTROLS.map((c) => ({ kind: "control", name: c.id })), Object.keys(CHECKS).map((name) => ({ kind: "check", name })));
  const results = await runJobs(source, jobs, opt.threads), bad = results.filter((r) => !r.ok).length;
  const part = (kind) => {                              // how many jobs of a kind, and the time of all of them together
    const mine = results.filter((_, i) => jobs[i].kind === kind);
    return mine.length + " " + kind + "s " + seconds(mine.reduce((ms, x) => ms + x.ms, 0));
  };
  log("MQO " + ["row", "control", "check"].map(part).join(", ") + "; " + bad + " bad; " + opt.threads + " threads, " + seconds(performance.now() - t0) + " in all");
  if (bad !== 0) throw new Error(bad + " of " + jobs.length + " are bad");
}

/** The tier, for test/torture.mjs. */
export const mqoTier = () => runTier(readFileSync(WORKER_JS, "utf8"), { threads: 4 });

async function printPins(source, opt) {
  const rows = rowsFor(opt), results = await runJobs(source, rows, opt.threads);
  if (results.some((r) => !r.ok)) throw new Error("a bad row has no pins");
  let line = " ";
  rows.forEach((j, i) => {
    const id = rowId(j.name, j.mode), cell = " " + (id.includes("/") ? JSON.stringify(id) : id) + ": [" + results[i].pin.join(", ") + "],";
    if (line.length + cell.length > 120) { console.log(line); line = " "; }
    line += cell;
  });
  console.log(line);
}

// ---------------------------------------------------------------------------
// The command line.
// ---------------------------------------------------------------------------
function parseRow(id) {                                 // "die" or "die/stop"
  const [name, mode, more] = id.split("/");
  if (!Object.hasOwn(ROWS, name) || (mode !== undefined && mode !== "stop") || more !== undefined) {
    throw new UsageError("unknown row '" + id + "' (" + Object.keys(ROWS).join(" ") + ", each also with /stop)");
  }
  return { name, mode: mode || "all" };
}
function parse(argv) {
  const opt = { threads: 4 };
  const value = (k) => { if (k >= argv.length) throw new UsageError(argv[k - 1] + " needs a value"); return argv[k]; };
  const number = (k, least, most) => {
    const s = value(k);
    if (!/^\d+$/.test(s) || +s < least || +s > most) throw new UsageError(argv[k - 1] + " needs a number from " + least + " to " + most);
    return +s;
  };
  for (let k = 0; k < argv.length; k++) {
    const a = argv[k];
    if (a === "--long") opt.long = true;
    else if (a === "--stop") opt.stop = true;
    else if (a === "--pins") opt.pins = true;
    else if (a === "--only") opt.only = value(++k).split(",").map(parseRow);
    else if (a === "--build") opt.build = value(++k);
    else if (a === "--mutant") opt.mutant = value(++k);
    else if (a === "--replay") { opt.replay = parseRow(value(++k)); opt.trace = value(++k); }
    else if (a === "--threads") opt.threads = number(++k, 1, 16);
    else if (a === "--bound") opt.bound = number(++k, 0, 99);
    else throw new UsageError("unknown option '" + a + "' (--long --only --replay --build --mutant --stop --bound --threads --pins)");
  }
  if (opt.mutant !== undefined && controlOf(opt.mutant) === undefined) {
    throw new UsageError("unknown control '" + opt.mutant + "' (" + CONTROLS.map((c) => c.id).join(" ") + ")");
  }
  const one = opt.only !== undefined || opt.mutant !== undefined || opt.replay !== undefined;
  if (one && (opt.long || opt.pins)) throw new UsageError("--long and --pins do not go with --only, --mutant or --replay");
  if (opt.only !== undefined && opt.replay !== undefined) throw new UsageError("--replay names its own row");
  if (opt.stop && !one) throw new UsageError("--stop needs --only, --mutant or --replay");
  if (opt.bound !== undefined && opt.replay !== undefined) throw new UsageError("--replay takes any number of forced switches");
  if (opt.bound !== undefined && !one) throw new UsageError("--bound needs --only or --mutant");
  return opt;
}

async function main(argv) {
  const opt = parse(argv), control = controlOf(opt.mutant);
  let source;
  try { source = readFileSync(opt.build || WORKER_JS, "utf8"); } catch (e) { throw new UsageError("cannot read the build: " + e.message); }
  if (opt.replay !== undefined) {
    const { name, mode } = opt.replay, row = ROWS[name];
    // noskip: with --bound a terminated worker may stop at moments that a walk without it leaves out.
    const r = replay(textFor(source, row.small, control), row, { stop: opt.stop || mode === "stop", rest: control !== undefined && control.rest, noskip: true }, opt.trace.split(" ; "));
    log("MQO " + name + ": " + (r.verdict === "" ? "good" + (r.quiet ? "" : ", and not at its end") : r.verdict + ": " + r.text));
    return r.verdict === "" ? 0 : 1;
  }
  if (opt.pins) { await printPins(source, opt); return 0; }
  if (opt.only === undefined && control === undefined) { await runTier(source, opt); return 0; }
  const rows = opt.only || [{ name: control.row, mode: control.mode || "all" }];
  const jobs = rows.map((r) => ({ kind: "row", name: r.name, mode: opt.stop ? "stop" : r.mode, bound: opt.bound, mutant: opt.mutant, long: true }));
  const results = await runJobs(source, jobs, Math.min(opt.threads, jobs.length));
  return results.every((r) => r.ok) ? 0 : 1;
}

const isProgram = () => {
  try { return realpathSync(process.argv[1]) === realpathSync(SELF); } catch { return false; }
};
if (!isMainThread && workerData && typeof workerData.mqo === "string") {
  parentPort.on("message", (job) => { parentPort.postMessage(perform(workerData.mqo, job)); });
} else if (isMainThread && isProgram()) {
  try {
    process.exitCode = await main(process.argv.slice(2));
    if (process.exitCode === 0) log("MQO ok");
  } catch (e) {
    log("MQO FAIL: " + e.message);
    process.exitCode = e instanceof UsageError ? 2 : 1;
  }
}
