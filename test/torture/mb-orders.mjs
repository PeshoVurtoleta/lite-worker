// test/torture/mb-orders.mjs -- tier MO, the thread-order checker (decisions/0003). It is
// registered by test/torture.mjs after MC, and it is a program of its own:
//
//   node test/torture/mb-orders.mjs                      the tier, as `npm run torture` runs it
//   node test/torture/mb-orders.mjs --long               the tier, then the long rows (npm run orders)
//   node test/torture/mb-orders.mjs --only <row,row>     these rows alone, walked to the end
//   node test/torture/mb-orders.mjs --replay <row> "<trace>"   one order alone
//
//   --bound <n>       forced switches allowed, instead of the row's own number
//   --build <file>    the text under test, instead of this tree's Worker.js
//   --mutant <id>     that text with one CONTROLS splice; alone, it walks the control's row
//   --at-once         the other wake, see `watched`; with --only, --mutant or --replay
//
// Exit 0 = green, 1 = a bad order or a failed check, 2 = usage, or a trace that is not
// possible. MO_SPIN=0 turns off the short spin before each wait (one shared core).
//
// How it works. Two threads (mb-orders-thread.mjs) run the mailbox from a copy of the
// Worker.js text in which Atomics is a shim that parks. This file lets one thread take one
// step at a time, and walks the orders depth first, up to `bound` forced switches (a switch
// away from a thread that is inside an operation). At a post() it can also make the post
// throw, before or after the message is sent, so the walk itself arms every post() site it
// reaches. Every order starts from a fresh pair of transports and ends with a finale: what
// is still queued is delivered, the consumer drains, and a live lane takes three more
// pushes. Then the order is judged. Microtasks run after each operation, as they do
// between two messages of a real MessagePort; a post() made there is a park like any other.
// A watched consumer is never drained by hand in the finale (a drain() would hide a lost
// wake): it must deliver by itself, and is judged at every rest. Only a `seals` row drains
// after terminate(), and whatever that finds is a verdict. On a watched row an operation
// ends when every promise job has run (one setImmediate), not only the microtasks.
//
// Verdicts, in this order of precedence:
//   threw    an error nobody injected, or an Atomics method the shim does not know
//   payload  a record put together from two
//   order    the records delivered are not a prefix of the records accepted. A red row only
//            asks for accepted and increasing.
//   lost     a live lane did not deliver everything it accepted
//   full     the last push() still says FULL: the lane never opens again
//   closed   the last push() gives a code that is neither FULL nor the row's `end`
//   stranded a waiter asleep on a SAB that has ended (after order, watched rows only)
//   asleep   all is quiet, and an accepted record was not delivered (the same)
// A red row does not judge lost or closed, and a `leaves` row says full before lost. Two accepted limits have a verdict of their own
// in judge(): a why 7 and a lw:mb:bye whose post() threw before it was sent.
//
// The checker is checked first: its judging on canned results (checkJudging), and its walk
// on two small texts that are not Worker.js, against order counts found another way
// (checkWalk); the second one waits, so it has wakes and tasks. That check sees only what
// the small texts meet: a walk that goes wrong only deep in an order, past 12,244 orders,
// or at an operation, message or event the texts lack would still pass.
//
// What this tier cannot see. It walks the order of the mailbox's Atomics calls and
// posts between two threads, up to the stated number of forced switches, and nothing
// more. Each step runs alone, so an order that only weak memory allows never appears
// (the readInto() defect is one). Plain reads and writes are not steps: the payload
// copy, the HEAD copy in word 34 and the onRecord call move together with the atomic
// next to them, so a record torn inside its copy is not seen. Messages arrive between
// operations, in order; real postMessage timing, a transport that delivers inside
// post(), and so a post() nested in another, are not covered (tests "PR-1 A16", "PR-1b
// A23" and "PR-1b A26" in test/mailbox.test.js nest posts). Two threads, one transport
// each, one lane, i32, two words (tKill's consumer has one), or one word and a slot of two.
// Waiting is walked, on the watched rows, but its wake is a model in the shim, not a real
// one: waitAsync() compares and sleeps in one step, notify() makes a wake that is an event
// of its own (Cw), and the consumer's task to itself is one too (Ct). Real wake timing, a
// wake the engine gives late or twice, and which order a browser gives a self-notify are not
// covered: the rows walk Node's order and "at once" (--at-once), and no other.
// The final pushes and drains of each order run one whole call at a time. A lw:mb:rec post
// that throws after it was sent is not armed here: it breaks the lane today, and `npm run
// orders` shows it on its own red line. Layout refusals (why 1 to 5) are not walked, nor
// is why 7 sent from inside the lw:mb:rec listener: two honest ends do not get there. Of
// the throws after sending, only the two constructors' have a mutant of their own
// (genKept, noByeTry); the others are shown reached and harmless. A capped walk is a
// failure, never a pass.
//
// Of the five post() sites of lw:mb:bye one is not reached: the consumer constructor's bye
// after an attach or a record, which needs a transport that delivers inside its hello's
// post(). Nor is a new consumer made in the block of a dispose(): here microtasks run
// between any two operations (row tMakeC does it after a constructor that threw). Tests
// "B3b-2 BY15", "B3b-2 BY3" and "B3b-2 BY6" in test/mailbox.test.js have those. The bye of
// a kill() inside drain() is not made to throw.
//
// terminate() during the switch was cut to fit. The prototype's PPP / DSD, with nothing
// delivered at the start, did not finish. sealTD keeps DSD, drops two pushes and starts
// with the hello and the first record done; sealS keeps the start, drops one push and the
// drain before terminate().

import { Worker as NodeWorker, MessageChannel } from "node:worker_threads";
import { mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { fileURLToPath, pathToFileURL } from "node:url";
import { tmpdir } from "node:os";
import { join } from "node:path";
import * as T from "./mb-orders-thread.mjs";

// harness.mjs shadows the global URL, so resolve paths via import.meta.resolve.
const SELF = fileURLToPath(import.meta.url);
const THREAD = fileURLToPath(import.meta.resolve("./mb-orders-thread.mjs"));
const WORKER_JS = fileURLToPath(import.meta.resolve("../../Worker.js"));

const log = (s) => process.stderr.write(s + "\n");
const fail = (msg) => new Error(msg);
const SPIN = process.env.MO_SPIN === "0" ? 0 : 4000;
const ORDER_CAP = 10000000;
const WAIT_MS = 10000, WAITS = 12;      // silence: WAITS waits in a row, so a sleeping host cannot use them up

// ---------------------------------------------------------------------------
// SCENARIOS. To add a row, write its moves with the tokens a trace uses:
//   PM CM  make a lane      PP  push one record      PX CX  dispose      CD  drain
//   CS     what terminate() does to a consumer       Pm Cm  deliver the next message to P / C
//   CT     make a lane, one try; CM after it makes one only if that try threw
//   CW CU  watch(), unwatch()      Cw  a wake runs      Ct  a task the consumer posted to itself
//   ~      deliver every message, both ways
//
//   setup     moves made before the walk, one whole operation at a time
//   start     what the setup must reach: the state of each end, messages on the way to P and
//             to C, pushes made, records delivered. Anything else is a setup error. Leave it
//             empty once and the error prints the state that was found.
//   p, c      the operations of each thread during the walk; the orders of these are walked
//   bound     forced switches allowed
//   throws    how many posts may throw in one order (default 0)
//   arms      "rec after": only that throw, which the other rows leave out
//   refuse    the consumer is made in mode "transfer", so it refuses the SAB
//   wordsC    the words of the consumer's layout, where it is not the producer's
//   slab      both ends use a slab lane: words 1, slotWords 2, records of 1 or 2 slot words
//   watched   the consumer delivers by itself, and nobody calls drain() in the finale. The tier
//             and --long walk such a row twice: a notify() from the consumer's own thread wakes
//             it through a task, as in Node, or inside the call (at once)
//   seals     a watched row with terminate(): only a drain() by hand after the seal may not find more
//   end       the code of the last push(): 0 a live lane, 4 a retired one, null not judged
//   leaves    with end 0: a consumer ends, and another follows. RETIRED is then as good as a
//             live lane, if the producer had sent: what it accepted may miss up to 2 x CAP
//             records (LEDGER E2). A lane that stays live has lost nothing.
//   noBye     the code of the last push() in an order in which a bye did not go out and
//             records are missing. An accepted limit, see decisions/0002: a bye whose own
//             post() throws is not repeated
//   saw       deliveries that one order at least must make during the walk: fb a fallback
//             record, sab a SAB record, seal a SAB record after terminate()
//   red       a known defect: every bad order must have this verdict, and there must be one
//   twice     walk it again on a fresh pair of threads; the counts must be equal
//   long      not in the tier, only with --long
// ---------------------------------------------------------------------------
const ATTACH = "PM CM ~ CD ~";            // attached, nothing queued
const FB1 = "PM CM Pm PP";                // the hello reached P, which sent one fallback record
// A record of gen 1 was lost with the first consumer, and a SAB record waits behind the gap.
// That consumer ends without a bye, as on terminate(): a bye would have retired the producer.
const GAP = "PM Cm CM Pm PP CS ~ CM ~ PP CD ~";
const DEADC = GAP + " PX PM ~ CD ~";      // the next producer's offer showed the gap: C failed closed

const AT_ATTACH = "P attached, C attached, queued 0/0, pushed 0, got 0";
const AT_FB1 = "P waiting, C waiting, queued 0/3, pushed 1, got 0";
const AT_BOTH = "P waiting, C waiting, queued 1/1, pushed 0, got 0";

export const SCENARIOS = [
  // The ring alone, then each end leaving it.
  { name: "steady2", cap: 2, setup: ATTACH, start: AT_ATTACH, p: "PPPP", c: "DDD", bound: 2, end: 0, saw: "sab" },
  { name: "steady1", cap: 1, setup: ATTACH, start: AT_ATTACH, p: "PPP", c: "DDD", bound: 2, end: 0, saw: "sab" },
  { name: "replace", cap: 2, setup: ATTACH, start: AT_ATTACH, p: "PPXMP", c: "DD", bound: 2, end: 0, saw: "sab" },
  { name: "consEnds", cap: 2, setup: ATTACH, start: AT_ATTACH, p: "PPP", c: "DX", bound: 2, end: 4, saw: "sab" },
  // The switch from the fallback to the SAB, or the refusal, and terminate() during it.
  { name: "sealT", cap: 2, setup: FB1, start: AT_FB1, p: "P", c: "SD", bound: 2, end: null, saw: "fb sab seal" },
  { name: "handT", cap: 2, setup: FB1, start: AT_FB1, p: "PP", c: "D", bound: 2, end: 0, saw: "fb sab" },
  { name: "refT", cap: 2, refuse: true, setup: FB1, start: "P waiting, C refused, queued 0/3, pushed 1, got 0",
    p: "PP", c: "D", bound: 2, end: 0, saw: "fb" },
  // LEDGER E3: a consumer made after the producer had its answer, or had sent to nobody. In
  // e1T1 the hello and the bye of the first consumer are both still on their way. leave2 is
  // fbT with a producer of generation 2 that has sent nothing: its window, closed by the bye,
  // opens for the next hello only because that producer had its answer.
  { name: "e1T1", cap: 1, setup: "PM Cm CM CX", start: "P waiting, C ended, queued 2/0, pushed 0, got 0",
    p: "P", c: "MD", bound: 2, end: 0, leaves: true },
  { name: "fbT", cap: 1, refuse: true, setup: "PM CM ~ PP ~ CD ~", start: "P refused, C refused, queued 0/0, pushed 1, got 1",
    p: "P", c: "XMD", bound: 2, end: 0, leaves: true },
  { name: "leave2", cap: 1, refuse: true, setup: "PM CM ~ PX PM ~", start: "P refused, C refused, queued 0/0, pushed 0, got 0",
    p: "P", c: "XMD", bound: 2, end: 0, leaves: true },
  // Posts that throw.
  { name: "tHand", cap: 2, setup: FB1, start: AT_FB1, p: "P", c: "D", bound: 2, throws: 1, end: 0, saw: "fb sab" },
  { name: "tRef", cap: 1, refuse: true, setup: FB1, start: "P waiting, C refused, queued 0/3, pushed 1, got 0",
    p: "P", c: "D", bound: 2, throws: 1, end: 0, saw: "fb" },
  { name: "tRepl", cap: 1, setup: ATTACH + " PP", start: "P attached, C attached, queued 0/0, pushed 1, got 0",
    p: "XMP", c: "D", bound: 2, throws: 1, end: 0, saw: "sab", twice: true },
  { name: "tReplRef", cap: 1, refuse: true, setup: "PM CM ~ PP ~", start: "P refused, C refused, queued 0/0, pushed 1, got 0",
    p: "XMP", c: "D", bound: 2, throws: 1, end: 0, saw: "fb" },
  { name: "tOwed", cap: 1, setup: "PM Cm PX PM Cm", start: "P waiting, C none, queued 0/0, pushed 0, got 0",
    p: "P", c: "M", bound: 2, throws: 2, end: 0 },
  { name: "tGap", cap: 2, setup: GAP, start: "P attached, C attached, queued 0/0, pushed 2, got 0",
    p: "XMP", c: "D", bound: 1, throws: 1, end: 4 },
  { name: "tDead", cap: 2, setup: DEADC, start: "P ended, C detached, queued 0/0, pushed 2, got 0",
    p: "MP", c: "", bound: 2, throws: 1, end: 4 },
  { name: "tMake", cap: 1, setup: "", start: "P none, C none, queued 0/0, pushed 0, got 0",
    p: "MP", c: "M", bound: 1, throws: 1, end: 0 },
  { name: "tMakeP", cap: 1, setup: "CM", start: "P none, C waiting, queued 1/0, pushed 0, got 0",
    p: "MP", c: "D", bound: 1, throws: 1, end: 0, saw: "fb" },
  { name: "tMakeC", cap: 1, setup: "PM", start: "P waiting, C none, queued 0/1, pushed 0, got 0",
    p: "P", c: "MD", bound: 1, throws: 1, end: 0, saw: "fb" },
  // The bye that throws: from dispose() of a consumer on the SAB; from dispose() on the
  // fallback, at once or a microtask later; from a constructor that threw; from kill(), here
  // of a consumer with another layout, which takes no record. tKill has no CX: a dispose()
  // before the first push closes the window, and FULL is then right until another consumer
  // comes (e1T1 and tBye walk that, with the next consumer).
  { name: "tEnds", cap: 2, setup: ATTACH, start: AT_ATTACH, p: "PPP", c: "DX", bound: 2, throws: 1, end: 4, saw: "sab" },
  { name: "tBye", cap: 1, refuse: true, setup: "PM CM ~", start: "P refused, C refused, queued 0/0, pushed 0, got 0",
    p: "P", c: "XMD", bound: 2, throws: 1, end: 0, leaves: true, noBye: 1 },
  { name: "tTry", cap: 1, setup: "PM Cm", start: "P waiting, C none, queued 0/0, pushed 0, got 0",
    p: "P", c: "TM", bound: 1, throws: 2, end: 0, leaves: true, noBye: 1 },
  { name: "tKill", cap: 2, wordsC: 1, setup: "PM CM ~", start: "P refused, C refused, queued 0/0, pushed 0, got 0",
    p: "PP", c: "D", bound: 2, throws: 1, end: 4, noBye: 1 },

  // The slab lane: the twins of steady2, steady1, handT, tHand and sealT.
  { name: "sSteady2", cap: 2, slab: true, setup: ATTACH, start: AT_ATTACH, p: "PPPP", c: "DDD", bound: 2, end: 0, saw: "sab" },
  { name: "sSteady1", cap: 1, slab: true, setup: ATTACH, start: AT_ATTACH, p: "PPP", c: "DDD", bound: 2, end: 0, saw: "sab" },
  { name: "sHandT", cap: 2, slab: true, setup: FB1, start: AT_FB1, p: "PP", c: "D", bound: 2, end: 0, saw: "fb sab" },
  { name: "stHand", cap: 2, slab: true, setup: FB1, start: AT_FB1, p: "P", c: "D", bound: 2, throws: 1, end: 0, saw: "fb sab" },
  { name: "sSealT", cap: 2, slab: true, setup: FB1, start: AT_FB1, p: "P", c: "SD", bound: 2, end: null, saw: "fb sab seal" },

  // A watched consumer: no drain() by hand, not even in the finale. Walked under both wakes.
  { name: "wArm", cap: 1, watched: true, setup: ATTACH, start: AT_ATTACH, p: "P", c: "W", bound: 2, end: 0, saw: "sab" },
  { name: "wArmEnd", cap: 1, watched: true, setup: ATTACH, start: AT_ATTACH, p: "PX", c: "W", bound: 2, end: 4, saw: "sab" },
  { name: "wAsleep", cap: 1, watched: true, setup: ATTACH + " CW", start: AT_ATTACH, p: "PPX", c: "", bound: 2, end: 4, saw: "sab" },
  { name: "wRun2", cap: 2, watched: true, setup: ATTACH + " CW", start: AT_ATTACH, p: "PPP", c: "", bound: 2, end: 0, saw: "sab" },
  { name: "wRepl", cap: 1, watched: true, setup: ATTACH + " CW", start: AT_ATTACH, p: "PXMP", c: "", bound: 1, end: 0, saw: "sab" },
  { name: "wStop", cap: 1, watched: true, setup: ATTACH + " CW", start: AT_ATTACH, p: "P", c: "UW", bound: 2, end: 0, saw: "sab" },
  { name: "wTwice", cap: 1, watched: true, setup: ATTACH + " CW", start: AT_ATTACH, p: "PP", c: "W", bound: 2, end: 0, saw: "sab" },
  { name: "wDrain", cap: 2, watched: true, setup: ATTACH, start: AT_ATTACH, p: "PP", c: "WD", bound: 2, end: 0, saw: "sab" },
  { name: "wSeal", cap: 2, watched: true, seals: true, setup: ATTACH, start: AT_ATTACH, p: "PP", c: "WS", bound: 2, end: null, saw: "sab" },
  { name: "wSealA", cap: 2, watched: true, seals: true, setup: ATTACH + " CW", start: AT_ATTACH, p: "PP", c: "S", bound: 2, end: null, saw: "sab" },
  { name: "wSlab", cap: 1, watched: true, slab: true, setup: ATTACH, start: AT_ATTACH, p: "PX", c: "W", bound: 2, end: 4, saw: "sab" },
  { name: "wSlab2", cap: 2, watched: true, slab: true, setup: ATTACH + " CW", start: AT_ATTACH, p: "PPP", c: "", bound: 2, end: 0, saw: "sab" },
  { name: "wtRef", cap: 1, watched: true, refuse: true, setup: FB1, start: "P waiting, C refused, queued 0/3, pushed 1, got 0",
    p: "P", c: "W", bound: 1, throws: 1, end: 0, saw: "fb" },

  // --long only.
  { name: "handover", cap: 2, setup: "PM CM", start: AT_BOTH, p: "PPP", c: "DD", bound: 2, end: 0, saw: "fb sab", long: true },
  { name: "sealTD", cap: 2, setup: FB1, start: AT_FB1, p: "P", c: "DSD", bound: 2, end: null, saw: "fb sab seal", long: true },
  { name: "sealS", cap: 2, setup: "PM CM", start: AT_BOTH, p: "PP", c: "SD", bound: 2, end: null, saw: "fb sab seal", long: true },
  { name: "sealS1", cap: 1, setup: "PM CM", start: AT_BOTH, p: "PP", c: "SD", bound: 2, end: null, saw: "fb sab seal", long: true },
  { name: "tMake2", cap: 1, setup: "", start: "P none, C none, queued 0/0, pushed 0, got 0",
    p: "MP", c: "M", bound: 2, throws: 1, end: 0, long: true },
  { name: "tMakeP2", cap: 1, setup: "CM", start: "P none, C waiting, queued 1/0, pushed 0, got 0",
    p: "MP", c: "D", bound: 2, throws: 1, end: 0, saw: "fb", long: true },
  { name: "tMakeC2", cap: 1, setup: "PM", start: "P waiting, C none, queued 0/1, pushed 0, got 0",
    p: "P", c: "MD", bound: 2, throws: 1, end: 0, saw: "fb", long: true },
  { name: "tBye1", cap: 1, refuse: true, setup: "PM CM", start: "P waiting, C refused, queued 1/1, pushed 0, got 0",
    p: "P", c: "XMD", bound: 1, throws: 1, end: 0, leaves: true, noBye: 1, long: true },
  { name: "tTry1", cap: 1, setup: "PM", start: "P waiting, C none, queued 0/1, pushed 0, got 0",
    p: "P", c: "TM", bound: 1, throws: 2, end: 0, leaves: true, noBye: 1, long: true },
  { name: "tTry2", cap: 1, setup: "PM Cm", start: "P waiting, C none, queued 0/0, pushed 0, got 0",
    p: "P", c: "TM", bound: 2, throws: 2, end: 0, leaves: true, noBye: 1, long: true },
  { name: "wHand", cap: 2, watched: true, setup: FB1, start: AT_FB1, p: "P", c: "W", bound: 2, end: 0, saw: "fb sab", long: true },
  { name: "wtHand", cap: 2, watched: true, setup: FB1, start: AT_FB1, p: "P", c: "W", bound: 1, throws: 1, end: 0, saw: "fb sab", long: true },
  { name: "wSealFb", cap: 2, watched: true, seals: true, setup: FB1, start: AT_FB1, p: "P", c: "WS", bound: 1, end: null, saw: "fb", long: true },
  // push() says it accepted nothing, and the record arrives.
  { name: "recAfter", cap: 2, setup: FB1, start: AT_FB1, p: "P", c: "D", bound: 2, throws: 1, arms: "rec after",
    end: 0, red: "order", long: true },
  { name: "recAfterRef", cap: 1, refuse: true, setup: FB1, start: "P waiting, C refused, queued 0/3, pushed 1, got 0",
    p: "P", c: "D", bound: 2, throws: 1, arms: "rec after", end: 0, red: "order", long: true },
];

// ---------------------------------------------------------------------------
// SITES: every post() of the mailbox that two honest ends reach, as
// "<message> <calling function>@<operation>", with the sides on which it is made to throw.
// "-" is an anonymous listener or a microtask, @m a delivery. A site that a row reaches and this table
// lacks is a failure ("new post site"), and so is a site of the table that no row reaches.
// After a change in Worker.js: add the site it names, with a row that reaches it, and a
// control if losing that message matters.
// ---------------------------------------------------------------------------
export const SITES = [
  { site: "sab makeMailbox@M", sides: "before after" },
  { site: "sab offer@m", sides: "before after" },
  { site: "sab offer@P", sides: "before after" },
  { site: "hello makeMailbox@M", sides: "before after" },
  { site: "ack fbDrain@D", sides: "before after" },
  { site: "ack fbDrain@m", sides: "before after" },
  { site: "ack fbDrain@W", sides: "before after" },
  { site: "ack serve@m", sides: "before after" },
  { site: "ack serve@D", sides: "before after" },
  { site: "nak6 serve@m", sides: "before after" },
  { site: "nak6 serve@D", sides: "before after" },
  { site: "nak7 kill@D", sides: "before after" },
  { site: "nak7 -@m", sides: "before after" },
  { site: "hello makeMailbox@T", sides: "before after" },
  { site: "bye dispose@X", sides: "before after" },
  { site: "bye -@X", sides: "before after" },
  { site: "bye -@T", sides: "before after" },
  { site: "bye kill@m", sides: "before after" },
  { site: "rec slow@P", sides: "before" },
  { site: "rec slow@P", sides: "after", long: true },
];

// ---------------------------------------------------------------------------
// CONTROLS: one fault each, which its row must find. To add one: `cut` is a list of
// [from, to], each `from` exactly once in Worker.js; `want` is the verdict it must give.
//   need   where the last throw of the bad order must be, one order for each entry;
//          NO_THROW = an order in which nothing threw; left out = any order
//   text   a piece of the error's text, for the verdict threw
//   once   walked with the wake at once
//   long   only with --long
// The walk stops when it has them all, and each order found is then replayed alone, on
// fresh threads, and must give the same verdict. The twin of a control is the row itself.
// ---------------------------------------------------------------------------
const NO_THROW = "no throw";
const S_COPY = "        for (var j = 0; j < len; j++) sv[e + j] = src[off + j];\n";
const S_PUBLISH = "        Atomics.store(i32, 32, (at + 1) & pmask);\n";
const S_GIVE = "      onRecord(sl, q * slotW, ln, v, r);\n", S_NEXT = "      pos = (pos + 1) & pm;\n      Atomics.store(hv, 0, pos);\n";
const COPY = "        for (var k = 0; k < w; k++) pv[b + k] = src[off + k];\n";
const PUBLISH = "        Atomics.store(i32, 32, (t + 1) & pmask);\n";
const GIVE = "          onRecord(v, (h & mask) * w);\n", NEXT = "          h = (h + 1) & pmask;\n          Atomics.store(hv, 0, h);\n";
const SEAL_TAIL = "      hc[32] = Atomics.load(i32, 32);\n", SEAL_FBN = "      hc[33] = Atomics.load(i32, 33);\n";
const POST_HELLO = 'transport.post("lw:mb:hello", { id: id });';
const POST_REC = 'transport.post("lw:mb:rec", { id: id, gen: gen, v: v });';
const swallow = (post) => "try { " + post + " } catch (e) {}";

export const CONTROLS = [
  // The ring and the switch.
  { id: "publishFirst", row: "steady2", want: "payload", cut: [[COPY + PUBLISH, PUBLISH + COPY]] },
  { id: "headFirst", row: "steady1", want: "order",
    cut: [[GIVE + NEXT, NEXT + "          onRecord(v, ((h - 1) & mask) * w);\n"]] },
  { id: "noFbn", row: "handT", want: "lost", cut: [["Atomics.store(i32, 33, fbn);", ";"]] },
  { id: "sealFbnFirst", row: "sealT", want: "order", cut: [[SEAL_TAIL + SEAL_FBN, SEAL_FBN + SEAL_TAIL]] },
  // One verdict per consumer life, as before PR-1.
  { id: "prePR1", row: "replace", want: "full", cut: [["if (g <= sg) return;", "if (sg !== 0) return;"]] },
  // A lane that ends when it is only full.
  { id: "fullRetires", row: "steady1", want: "closed", cut: [["if (x === cap && Atomics.load(i32, 65) === 0) return 1; ", ""]] },
  // A throw at a post() that the engine forgets.
  { id: "swallowOffer", row: "tRepl", want: "full", need: ["sab makeMailbox@M before"],
    cut: [['\n      transport.post("lw:mb:sab", meta);\n', "\n      " + swallow('transport.post("lw:mb:sab", meta);') + "\n"]] },
  { id: "genKept", row: "tRepl", want: "full", need: ["sab makeMailbox@M after"],
    cut: [["reg.delete(id); hold.gen++;\n      // Teardown first", "reg.delete(id);\n      // Teardown first"]] },
  { id: "swallowHello", row: "tMakeC", want: "full", need: ["hello makeMailbox@M before"], cut: [[POST_HELLO, swallow(POST_HELLO)]] },
  { id: "swallowRec", row: "tRef", want: "lost", need: ["rec slow@P before"], cut: [[POST_REC, swallow(POST_REC)]] },
  { id: "dropOwed", row: "tOwed", want: "full", need: ["sab offer@m before"], cut: [["owed = true; throw e;", "throw e;"]] },
  { id: "owedOnce", row: "tOwed", want: "full", need: ["sab offer@P before"],
    cut: [["if (owed && !open) offer();", "if (owed && !open) { try { offer(); } catch (e) { owed = false; throw e; } }"]] },
  { id: "ackedEarly", row: "tRef", want: "full", need: ["ack fbDrain@D before"],
    cut: [['if (!sealed) transport.post("lw:mb:ack",', 'acked = fbHead; if (!sealed) transport.post("lw:mb:ack",']] },
  { id: "dropAcked", row: "tRepl", want: "full", need: ["ack serve@m before", "ack serve@D before"], cut: [["acked = ~fbHead;", ";"]] },
  { id: "dropAcked", row: "tReplRef", want: "full", need: ["nak6 serve@m before", "nak6 serve@D before"], cut: [["acked = ~fbHead;", ";"]] },
  { id: "noNak7Kill", row: "tGap", want: "full", need: [NO_THROW],
    cut: [['if (x !== null) transport.post("lw:mb:nak", { id: id, gen: x.gen, why: 7 });', "if (x !== null) ;"]] },
  { id: "noNak7Dead", row: "tDead", want: "full", need: [NO_THROW],
    cut: [['if (g > 1) { transport.post("lw:mb:nak", { id: id, gen: g, why: 7 }); sg = g; }', "if (g > 1) { sg = g; }"]] },
  // The bye. noClose: the producer does not close a window it has sent nothing through.
  // noVdOpen: a window the bye closed opens again for generation 1 only.
  // noByeX, noByeTry, noByeKill: dispose() of a consumer that took a record, a constructor
  // that threw, and kill() post none.
  { id: "noClose", row: "e1T1", want: "full", need: [NO_THROW],
    cut: [["if (gate === -1 && !sent) { open = false; credit = 0; return; }", "if (gate === -1 && !sent) return;"]] },
  { id: "noVdOpen", row: "leave2", want: "full", need: [NO_THROW], cut: [["if (gen === 1 || vd) opened();", "if (gen === 1) opened();"]] },
  { id: "noByeX", row: "fbT", want: "full", need: [NO_THROW],
    cut: [['try { transport.post("lw:mb:bye", { id: id, gen: cg }); } catch (e) {', "try {} catch (e) {"]] },
  { id: "noByeTry", row: "tTry", want: "full", need: ["hello makeMailbox@T after"], cut: [["if (orr !== null) {", "if (false) {"]] },
  { id: "noByeKill", row: "tKill", want: "full", need: [NO_THROW],
    cut: [['else if (!sealed) transport.post("lw:mb:bye", { id: id, gen: cg });', ""]] },
  // A producer that sent nothing must not retire; a microtask's throw reaches nobody; the bye
  // of a consumer remounted in the same block must not go out; with the bye lost, STATE is
  // what ends a producer on the SAB.
  { id: "byeRetires", row: "e1T1", want: "closed", need: [NO_THROW],
    cut: [["if (gate === -1 && !sent) { open = false; credit = 0; return; }", ""]] },
  { id: "byeLoud", row: "tBye", want: "threw", text: T.INJECTED,
    cut: [['try { transport.post("lw:mb:bye", { id: id, gen: g }); } catch (e) { /* dropped */ }', 'transport.post("lw:mb:bye", { id: id, gen: g });']] },
  { id: "noHas", row: "tMakeC", want: "closed", cut: [["if (reg.has(id)) return;", ""]] },
  { id: "noState", row: "tEnds", want: "full", need: ["bye dispose@X before"],
    cut: [["if (!sealed) reg.delete(id);\n      if (i32 !== null) Atomics.store(i32, 65, 1);", "if (!sealed) reg.delete(id);"]] },
  // The slab lane: its own copy, its own HEAD store, and the two rules it shares with the
  // fixed lane's switch: FBN in the SAB, and a rec post that threw takes its count back.
  { id: "sPublishFirst", row: "sSteady2", want: "payload", cut: [[S_COPY + S_PUBLISH, S_PUBLISH + S_COPY]] },
  { id: "sHeadFirst", row: "sSteady1", want: "order", cut: [[S_GIVE + S_NEXT, S_NEXT + S_GIVE.replace("ln,", "v[r + uw],")]] },
  { id: "noFbn", row: "sHandT", want: "lost", cut: [["Atomics.store(i32, 33, fbn);", ";"]] },
  { id: "noUndo", row: "stHand", want: "lost", need: ["rec slow@P before"], cut: [["        if (fbn !== last) { credit++; fbn = (fbn - 1) | 0; }\n", ""]] },
  // A consumer that waits. docOrder: STATE read before waitAsync, not after. armLate: ARMED
  // stored after waitAsync. dropped: the task that a wake at once puts off does nothing.
  { id: "docOrder", row: "wArmEnd", want: "stranded", cut: [["      var q = Atomics.waitAsync(hv, 32, h);\n", "      if (Atomics.load(hv, 65) !== 0) { Atomics.store(hv, 72, 0); return; }\n      var q = Atomics.waitAsync(hv, 32, h);\n"],
    ["      if (Atomics.load(hv, 65) !== 0) settle();\n", ""]] },
  { id: "dropNoNotify", row: "wAsleep", want: "stranded", cut: [["Atomics.store(i32, 65, 1); Atomics.notify(i32, 32, 1); }", "Atomics.store(i32, 65, 1); }"]] },
  { id: "armLate", row: "wArm", want: "asleep", cut: [["      Atomics.store(hv, 72, 1);\n      if (Atomics.load(hv, 32) !== h)", "      if (Atomics.load(hv, 32) !== h)"],
    ["      wait(hv, q);\n", "      wait(hv, q); Atomics.store(hv, 72, 1);\n"]] },
  { id: "noRetry", row: "wtRef", want: "full", cut: [["{ spent = true; poke(); }", "{ spent = true; }"]] },
  { id: "dropped", row: "wRun2", want: "asleep", once: true, cut: [["function turn() { hop = false; poke(); }", "function turn() { hop = false; }"]] },
  { id: "noRecPoke", row: "wHand", want: "asleep", long: true, cut: [["      if (cg === 0) cg = m.gen | 0;\n      poke();\n", "      if (cg === 0) cg = m.gen | 0;\n"]] },
  { id: "jobThrows", row: "wArm", want: "threw", text: "not the injected error",
    cut: [["function soon() { due = false; if (watching) pass(); }", 'function soon() { due = false; if (watching) pass(); throw new Error("not the injected error"); }']] },
  // The checker itself: an unknown method must not pass behind a try / catch, and a walk
  // that was cut short must not count as one that finished.
  { id: "unknownMethod", row: "steady1", want: "threw", text: "Atomics.sub",
    cut: [["var t = i32[32];", "try { Atomics.sub(i32, 72, 0); } catch (e) {} var t = i32[32];"]] },
  // Only the injected error may be dropped, any other is a finding.
  { id: "ownError", row: "steady1", want: "threw", text: "not the injected error",
    cut: [["var t = i32[32];", 'var t = i32[32]; if (t === 1) throw new Error("not the injected error");']] },
  { id: "capped", row: "steady2", want: "capped", cut: [], orderCap: 10 },
];

/** Apply a control's splices. An anchor must occur exactly once, else the source drifted. */
function cut(text, control) {
  let out = text;
  for (const [from, to] of control.cut) {
    const n = out.split(from).length - 1;
    if (n !== 1) throw fail("MO " + control.id + ": anchor found " + n + " times, source drifted: " + JSON.stringify(from));
    out = out.replace(from, () => to);
  }
  return out;
}

// ---------------------------------------------------------------------------
// Tokens: the thread, then "." one step, "!" the post throws before it sends, "?" after,
// "m" the next message is delivered, "w" a wake, "t" a task, or the operation that starts (a letter of OPS).
// ---------------------------------------------------------------------------
const tokenOf = (t, c) => "PC"[t] + (c === T.STEP || c === T.RUSH ? "." : c === T.BEFORE ? "!" : c === T.AFTER ? "?" : c === T.DELIVER ? "m" : c === T.WAKE ? "w" : c === T.TASK ? "t" : T.OPS[c - T.RUN]);
const words = (s) => s.split(/\s+/).filter((w) => w !== "");
/** The operations of one thread ("PPX"), as commands. */
const script = (s) => Array.from(s, (o) => {
  if (!T.OPS.includes(o)) throw fail("MO: unknown operation '" + o + "'");
  return T.RUN + T.OPS.indexOf(o);
});
const [PUSH, DRAIN] = script("PD");
/** The moves of a setup, as [thread, command]; null = deliver everything. */
const moves = (s) => words(s).map((w) => w === "~" ? null
  : ["PC".indexOf(w[0]), w[1] === "m" ? T.DELIVER : script(w[1])[0]]);

// ---------------------------------------------------------------------------
// A pair of threads for one text under test.
// ---------------------------------------------------------------------------
const textAt = (run, at, len) => Buffer.from(run.bytes.slice(at, at + run.ctl[len])).toString("utf8");
const errorText = (run) => textAt(run, T.ERR_AT, T.ERR_LEN);

async function close(run) {
  await Promise.all(run.threads.map((w) => w.terminate()));
}

async function open(text) {
  const dir = mkdtempSync(join(tmpdir(), "lite-worker-mo-")), file = join(dir, "Worker.mjs");
  const clean = () => rmSync(dir, { recursive: true, force: true });
  process.once("exit", clean);
  const sab = new SharedArrayBuffer(T.CTL_BYTES), ch = new MessageChannel();
  const run = { ctl: new Int32Array(sab), bytes: new Uint8Array(sab), threads: [], lost: null };
  try {
    // On one line with the text, so the line numbers of an error are those of Worker.js.
    writeFileSync(file, "const Atomics = globalThis.__mbAtomics, MessageChannel = globalThis.__mbChannel; " + text);
    const href = pathToFileURL(realpathSync(file)).href;
    [ch.port1, ch.port2].forEach((port, t) => {
      const w = new NodeWorker(THREAD, { workerData: { mbOrders: { t, sab, port, file: href, spin: SPIN } }, transferList: [port] });
      w.on("error", (e) => { run.lost = run.lost || "thread " + "PC"[t] + " died: " + (e && e.message); });
      w.on("exit", () => { run.lost = run.lost || "thread " + "PC"[t] + " ended at its start"; });
      run.threads.push(w);
    });
    // The event loop must run while a thread starts, so this part counts short sleeps.
    for (let n = 0; ; n++) {
      const at = [0, 1].map((t) => Atomics.load(run.ctl, T.PARK + t));
      if (at.includes(T.DEAD)) throw fail("MO: thread " + "PC"[at.indexOf(T.DEAD)] + " cannot run the text under test: " + errorText(run));
      if (at[0] === T.IDLE && at[1] === T.IDLE) return run;
      if (run.lost !== null) throw fail("MO: " + run.lost);
      if (n * 2 > WAIT_MS * WAITS) throw fail("MO: thread " + "PC"[at[0] === T.IDLE ? 1 : 0] + " never finished loading the text under test");
      await new Promise((r) => setTimeout(r, 2));
    }
  } catch (e) {
    await close(run);
    throw e;
  } finally {
    // Both threads have loaded the text, or ended: a walk that is killed leaves nothing.
    process.removeListener("exit", clean);
    clean();
  }
}

async function withRun(text, fn) {
  const run = await open(text);
  try { return fn(run); } finally { await close(run); }
}

/** Give thread t one command and wait until it parks again. */
function go(run, t, c) {
  const { ctl } = run;
  Atomics.store(ctl, T.PARK + t, 0);
  Atomics.store(ctl, T.GRANT + t, c);
  Atomics.notify(ctl, T.GRANT + t);
  let p = 0;
  for (let k = 0; k < SPIN && p === 0; k++) p = Atomics.load(ctl, T.PARK + t);
  for (let silent = 0; p === 0; p = Atomics.load(ctl, T.PARK + t)) {
    if (Atomics.wait(ctl, T.PARK + t, 0, WAIT_MS) !== "timed-out") silent = 0;
    else if (++silent === WAITS) {
      throw fail("MO: thread " + "PC"[t] + " was silent for " + (WAIT_MS * WAITS / 1000) + " s after " + tokenOf(t, c) +
        ": a loop without an atomic call, or a dead thread");
    }
  }
  if (p === T.DEAD) throw fail("MO: thread " + "PC"[t] + " died after " + tokenOf(t, c) + ": " + errorText(run));
  return p;
}

/** One whole operation, outside the walk. */
function whole(run, t, c) {
  if (go(run, t, c) !== T.IDLE) throw fail("MO: " + tokenOf(t, c) + " parked outside the walk");
}

function flush(run) {
  const { ctl } = run;
  for (let n = 0; ctl[T.INBOX] + ctl[T.INBOX + 1] + ctl[T.WAKES + 1] + ctl[T.TASKS] > 0;) {
    for (const [w, c] of [[T.TASKS, T.TASK], [T.WAKES + 1, T.WAKE]]) {
      if (ctl[w] === 0) continue;
      if (++n > 1000) throw fail("MO: the consumer never stops waking itself");
      whole(run, 1, c);
    }
    for (let t = 0; t < 2; t++) {
      while (ctl[T.INBOX + t] > 0) {
        if (++n > 1000) throw fail("MO: the two ends never stop sending messages");
        whole(run, t, T.DELIVER);
      }
    }
  }
}

function stateOf(run) {
  const { ctl } = run;
  whole(run, 0, T.LOOK); whole(run, 1, T.LOOK);
  return "P " + T.LANE_STATES[ctl[T.SEE]] + ", C " + T.LANE_STATES[ctl[T.SEE + 1]] + ", queued " + ctl[T.INBOX] + "/" + ctl[T.INBOX + 1] +
    ", pushed " + ctl[T.PUSHES] + ", got " + ctl[T.GOT];
}

// ---------------------------------------------------------------------------
// One order: setup, the walk of both scripts, finale, verdict.
// ---------------------------------------------------------------------------
const plan = (row, atOnce) => ({ ...row, atOnce: !!atOnce, throws: row.throws || 0, moves: moves(row.setup), scripts: [script(row.p), script(row.c)] });

/** Setup errors abort the tier: they are not orders, so they are never counted. */
function begin(run, row, check) {
  const { ctl } = run;
  for (const w of [T.LIVE, T.ERR, T.TORN, T.SEEN, T.PUSHES, T.GOT, T.STRANDED, T.LATE]) ctl[w] = 0;
  ctl[T.CAP] = row.cap;
  ctl[T.REFUSE] = row.refuse ? 1 : 0;
  ctl[T.WORDS_C] = row.wordsC || 2;
  ctl[T.SLAB] = row.slab ? 1 : 0;
  ctl[T.WATCHED] = row.watched ? 1 : 0;
  ctl[T.AT_ONCE] = row.atOnce ? 1 : 0;
  whole(run, 0, T.RESET); whole(run, 1, T.RESET);
  for (const m of row.moves) if (m === null) flush(run); else whole(run, m[0], m[1]);
  if (ctl[T.ERR] !== 0) throw fail("MO " + row.name + ": setup error: " + errorText(run));
  if (!check) return;
  const state = stateOf(run);
  if (state !== row.start) throw fail("MO " + row.name + ": setup error: it reached '" + state + "', not '" + row.start + "'");
}

function finale(run, row) {
  const drain3 = () => { for (let k = 0; k < 3; k++) { whole(run, 1, DRAIN); flush(run); } };
  flush(run);
  if (row.watched) {
    const rest = () => { let a = 0; for (let k = 0; k < run.ctl[T.PUSHES]; k++) if (run.ctl[T.PUSH_AT + 3 * k + 1] === 0) a++; if (a !== run.ctl[T.GOT]) run.ctl[T.LATE]++; };
    whole(run, 1, T.LOOK);
    if (row.seals) { const n = run.ctl[T.GOT]; whole(run, 1, DRAIN); run.ctl[T.LATE] = run.ctl[T.GOT] - n; return; }
    rest();
    if (row.end !== null) for (let k = 0; k < 3; k++) { whole(run, 0, PUSH); flush(run); rest(); }
    return;
  }
  drain3();
  if (row.end === null) return;
  for (let k = 0; k < 3; k++) { whole(run, 0, PUSH); flush(run); drain3(); }
}

function judge(run, row, sites) {
  const { ctl } = run;
  if (ctl[T.ERR] !== 0) return "threw";
  if (ctl[T.TORN] !== 0) return "payload";
  const n = ctl[T.PUSHES], got = Array.from(ctl.subarray(T.GOT_AT, T.GOT_AT + ctl[T.GOT])), accepted = [];
  let code = -1, producer = 0, mine = 0;        // the last push, its producer, what that producer accepted
  for (let k = 0; k < n; k++) {
    const at = T.PUSH_AT + 3 * k;
    code = ctl[at + 1];
    if (ctl[at + 2] !== producer) { producer = ctl[at + 2]; mine = 0; }
    if (code === 0) { accepted.push(ctl[at]); mine++; }
  }
  if (row.red) {
    if (got.some((v, k) => !accepted.includes(v) || (k > 0 && v <= got[k - 1]))) return "order";
    return code === 1 ? "full" : "";
  }
  if (got.length > accepted.length || got.some((v, k) => v !== accepted[k])) return "order";
  if (row.watched) {
    if (ctl[T.STRANDED] > 0) return "stranded";
    if (row.seals) return ctl[T.LATE] > 0 ? "asleep" : "";
    if (ctl[T.LATE] > 0 || got.length !== accepted.length) return "asleep";
  }
  if (row.end === null) return "";
  const missing = accepted.length - got.length, threwAt = (what, side) => sites.some((s) => s.startsWith(what + " ") && s.endsWith(" " + side));
  // The accepted limit of the bye: its post() is tried once. If it threw before it was sent,
  // nobody told the producer. With records missing, at most 2 x CAP, the lane then ends at
  // the row's `noBye`, and at nothing else; with none missing it is judged like any other.
  if (row.noBye !== undefined && missing > 0 && threwAt("bye", "before")) {
    return missing > 2 * row.cap ? "lost" : code === row.noBye ? "" : code === 0 ? "lost" : "closed";
  }
  // Retired by the bye. On the fallback a producer that never tried to send has no reason
  // to; an attached one retires with nothing sent, but no order of a `leaves` row gets there.
  if (row.leaves && code === 4) return missing > 2 * row.cap ? "lost" : mine === 0 && !threwAt("rec", "before") ? "closed" : "";
  if (row.leaves && code === 1) return "full";
  if (row.end === 0 && missing !== 0) return "lost";
  // The accepted limit of PR-1 (test/mailbox.test.js, "PR-1 limit"): when the post of
  // why 7 throws, nothing retires the producer. It stays FULL and has accepted nothing.
  if (row.end === 4 && threwAt("nak7", "before")) {
    return mine !== 0 ? "lost" : code === 1 ? "" : "closed";
  }
  return code === row.end ? "" : code === 1 ? "full" : "closed";
}

/** May the post at which thread t is parked throw, before and after it is sent? */
function arms(row, kind) {
  const rec = kind === "rec";
  if (row.arms === "rec after") return rec ? [T.AFTER] : [];
  return rec ? [T.BEFORE] : [T.BEFORE, T.AFTER];
}

/**
 * Run one order. `pick(enabled, depth)` chooses among the possible [thread, command] pairs
 * and returns an index. It is asked at every step when `each` is set, and then once more
 * with an empty list at the end; otherwise only where there is more than one choice.
 */
function runOrder(run, row, bound, pick, check, each) {
  const { ctl } = run, { scripts } = row;
  begin(run, row, check);
  const at = [T.IDLE, T.IDLE], next = [0, 0], path = [], sites = [];
  let last = 0, forced = 0;
  ctl[T.LIVE] = 1;
  while (ctl[T.ERR] === 0) {
    const enabled = [];
    for (const t of [last, 1 - last]) {
      if (at[t] === T.IDLE) {
        if (next[t] < scripts[t].length) enabled.push([t, scripts[t][next[t]]]);
        if (ctl[T.INBOX + t] > 0) enabled.push([t, T.DELIVER]);
        if (ctl[T.WAKES + t] > 0) enabled.push([t, T.WAKE]);
        if (t === 1 && ctl[T.TASKS] > 0) enabled.push([t, T.TASK]);
        continue;
      }
      enabled.push([t, T.STEP]);
      if (at[t] === T.POST && sites.length < row.throws) {
        for (const c of arms(row, T.KINDS[ctl[T.KIND + t]])) enabled.push([t, c]);
      }
      if (t === last && forced >= bound) break;       // no forced switch left
    }
    const k = each || enabled.length > 1 ? pick(enabled, path.length) : 0;
    if (enabled.length === 0) break;
    const [t, c] = enabled[k];
    if (path.length >= T.STEP_LIMIT) {
      const op = path.findLast((m) => m[0] === t && m[1] !== T.STEP);
      throw fail("MO " + row.name + ": one order passed " + T.STEP_LIMIT + " steps: an endless loop in " + tokenOf(op[0], op[1]));
    }
    if (t !== last && at[last] !== T.IDLE) forced++;
    if (c >= T.RUN) next[t]++;
    if (!each && enabled.length === 1 && at[t] === T.IN_OP) {
      // Nothing but this thread can move before it posts or returns: no need to stop.
      at[t] = go(run, t, T.RUSH);
      for (let n = ctl[T.RUSHED]; n > 0; n--) path.push(enabled[0]);
    } else {
      path.push(enabled[k]);
      at[t] = go(run, t, c);
    }
    if (c === T.BEFORE || c === T.AFTER) sites.push(textAt(run, T.SITE_AT, T.SITE_LEN));
    last = t;
  }
  ctl[T.LIVE] = 0;
  if (ctl[T.ERR] === 0) finale(run, row);
  return { verdict: judge(run, row, sites), path, sites };
}

const traceOf = (o) => o.path.map((m) => tokenOf(m[0], m[1])).join(" ");

/**
 * Walk the orders of a row, depth first. `seen(order)` returns true to stop early. An order
 * that threw always stops the walk: its threads may be parked in the middle of a call.
 */
function walk(run, row, bound, orderCap, seen) {
  const n = [], at = [], where = [];     // per choice: how many ways, the one taken, its depth
  let i = 0;
  const pick = (enabled, depth) => {
    if (i === n.length) {
      n.push(enabled.length); at.push(0); where.push(depth);
    } else if (n[i] !== enabled.length || where[i] !== depth) {
      throw fail("MO " + row.name + ": the same choices led to another state (not deterministic)");
    }
    return at[i++];
  };
  const r = { orders: 0, steps: 0, bad: 0, wakes: 0, tasks: 0, verdicts: {}, sites: new Set(), first: null, saw: false, stopped: false, capped: false };
  const saw = words(row.saw || "").reduce((bits, w) => bits | T.SAW[w], 0);
  for (;;) {
    i = 0;
    const o = runOrder(run, row, bound, pick, r.orders === 0, false);
    if (i !== n.length) throw fail("MO " + row.name + ": an order ended before its last choice (not deterministic)");
    r.orders++;
    r.steps += o.path.length;
    if (row.watched) for (const m of o.path) { if (m[1] === T.WAKE) r.wakes++; else if (m[1] === T.TASK) r.tasks++; }
    r.saw = r.saw || (run.ctl[T.SEEN] & saw) === saw;
    for (const s of o.sites) r.sites.add(s);
    if (o.verdict !== "") {
      r.bad++;
      r.verdicts[o.verdict] = (r.verdicts[o.verdict] || 0) + 1;
      if (r.first === null) r.first = { verdict: o.verdict, trace: traceOf(o), text: o.verdict === "threw" ? errorText(run) : "" };
    }
    if ((seen && seen(o)) || o.verdict === "threw") { r.stopped = true; return r; }
    while (n.length > 0 && at[at.length - 1] + 1 >= n[n.length - 1]) { n.pop(); at.pop(); where.pop(); }
    if (n.length === 0) return r;
    at[at.length - 1]++;
    if (r.orders >= orderCap) { r.capped = true; return r; }
  }
}

class UsageError extends Error {}

/** Run the one order a trace names. The bound does not apply; everything else does. */
function replay(run, row, trace) {
  const tokens = words(trace);
  const o = runOrder(run, row, Infinity, (enabled, depth) => {
    const can = enabled.map((m) => tokenOf(m[0], m[1]));
    if (depth === tokens.length) {
      if (can.length === 0) return -1;
      throw new UsageError("the trace ends early, after " + depth + " tokens; possible next: " + can.join(" "));
    }
    const k = can.indexOf(tokens[depth]);
    if (k < 0) throw new UsageError("token " + (depth + 1) + " '" + tokens[depth] + "' is not possible there; possible: " + (can.join(" ") || "none, the order is over"));
    return k;
  }, true, true);
  if (o.path.length !== tokens.length) throw new UsageError("the order stopped after " + o.path.length + " of " + tokens.length + " tokens");
  return o;
}

// ---------------------------------------------------------------------------
// The checks on a walk. The tier and the controls use the same ones.
// ---------------------------------------------------------------------------
const exhausted = (r) => !r.capped && !r.stopped;
const command = (src, name, trace) => "node test/torture/mb-orders.mjs" + (src.build ? " --build " + src.build : "") +
  (src.mutant ? " --mutant " + src.mutant : "") + (src.atOnce ? " --at-once" : "") + " --replay " + name + ' "' + trace + '"';
const tally = (r) => Object.entries(r.verdicts).map(([v, n]) => n + " " + v).join(", ");
const sideKeys = (long) => SITES.filter((s) => long || !s.long).flatMap((s) => words(s.sides).map((side) => s.site + " " + side));

/** What is wrong with a row's walk, or "". */
function rowProblem(row, r, src) {
  const first = r.first === null ? "" : "\n    first: " + r.first.verdict + (r.first.text ? ": " + r.first.text : "") +
    "\n    replay: " + command(src, row.name, r.first.trace);
  if (r.verdicts.threw) return "threw" + first;
  if (!exhausted(r)) return "stopped after " + r.orders + " orders, not exhausted" + first;
  const unknown = [...r.sites].filter((s) => !sideKeys(true).includes(s));
  if (unknown.length > 0) return "new post site, add it to SITES: " + unknown.join("; ");
  if (!row.red && r.bad > 0) return r.bad + " of " + r.orders + " orders are bad (" + tally(r) + ")" + first;
  if (row.red && r.bad === 0) {
    return "a lw:mb:rec post that throws after sending passes now: arm it in every row and make this one green";
  }
  if (row.red && r.verdicts[row.red] !== r.bad) return "a red row may only be bad as '" + row.red + "', found " + tally(r) + first;
  // With another bound than the row's own, the deliveries may be out of reach.
  if (!r.saw && src.bound === undefined) return "setup error: no order made the deliveries the row is for (" + row.saw + ")";
  return "";
}

const secondsSince = (t0) => ((Date.now() - t0) / 1000).toFixed(1) + " s";

async function checkRow(run, text, name, opt, reached) {
  const row = plan(SCENARIOS.find((s) => s.name === name), opt.atOnce), bound = opt.bound === undefined ? row.bound : opt.bound;
  const t0 = Date.now(), r = walk(run, row, bound, opt.orderCap || ORDER_CAP);
  let problem = rowProblem(row, r, opt), again = "";
  if (problem === "" && row.twice) {
    const r2 = await withRun(text, (other) => walk(other, row, bound, ORDER_CAP));
    again = ", twice";
    if (r2.orders !== r.orders || r2.steps !== r.steps || tally(r2) !== tally(r)) {
      problem = "two walks differ: " + r.orders + " orders and " + r.steps + " steps, then " + r2.orders + " and " + r2.steps;
    }
  }
  for (const s of r.sites) reached.add(s);
  log("    MO " + name.padEnd(11) + " " + r.orders + " orders " + (exhausted(r) ? "exhausted" : r.capped ? "CAPPED" : "STOPPED") + ", bound " + bound +
    ", " + r.steps + " steps, " + (row.red ? "red: " : "") + r.bad + " bad" + (r.bad ? " (" + tally(r) + ")" : "") +
    (row.watched ? ", " + (row.atOnce ? "at once, " : "") + r.wakes + " wakes, " + r.tasks + " tasks" : "") + again + ", " + secondsSince(t0));
  if (problem !== "") throw fail("MO " + name + ": " + problem);
}

/** Fresh threads for each trace: it must not depend on the orders walked before it. */
async function checkReplays(mutant, control, row, traces, src) {
  for (const trace of traces) {
    const v = await withRun(mutant, (run) => replay(run, row, trace).verdict);
    if (v !== control.want) {
      throw fail("MO " + control.id + " on " + control.row + ": the replay says '" + v + "', the walk said '" + control.want + "': " +
        command(src, control.row, trace));
    }
  }
}

async function checkControl(text, control, opt) {
  const row = plan(SCENARIOS.find((s) => s.name === control.row), control.once), name = "MO " + control.id + " on " + control.row;
  const mutant = cut(text, control), src = { build: opt.build, mutant: control.id, atOnce: control.once }, t0 = Date.now();
  if (control.cut.length > 0 && mutant === text) throw fail(name + ": the mutant equals the text under test (decorative)");
  const found = new Map((control.need || ["any"]).map((k) => [k, null]));
  const r = await withRun(mutant, (run) => walk(run, row, row.bound, control.orderCap || ORDER_CAP, (o) => {
    if (o.verdict !== control.want) return false;
    if (control.text && !errorText(run).includes(control.text)) return false;
    const key = control.need === undefined ? "any" : o.sites.length === 0 ? NO_THROW : o.sites[o.sites.length - 1];
    if (found.get(key) === null) found.set(key, traceOf(o));
    return [...found.values()].every((v) => v !== null);
  }));
  if (control.want === "capped") {
    const problem = rowProblem(row, r, src);
    if (!r.capped || !problem.includes("not exhausted")) throw fail(name + ": a walk cut short passed as finished (decorative)");
    log("    MO control " + control.id + " on " + control.row + ": refused, " + problem);
    return;
  }
  if (r.capped) throw fail(name + ": capped after " + r.orders + " orders");
  const missing = [...found].filter(([, v]) => v === null).map(([k]) => k);
  if (missing.length > 0) {
    throw fail(name + ": no order is bad as '" + control.want + "' (" + missing.join("; ") + "), " + r.orders + " orders, " + (tally(r) || "all good") +
      (r.verdicts.threw ? ": " + r.first.text : " (decorative)"));
  }
  await checkReplays(mutant, control, row, found.values(), src);
  log("    MO control " + control.id + " on " + control.row + ": " + control.want + (control.need ? " (" + control.need.join("; ") + ")" : "") +
    " within " + r.orders + " orders, replay agrees, " + secondsSince(t0));
}

function siteProblem(reached, long) {
  const missing = sideKeys(long).filter((s) => !reached.has(s));
  return missing.length > 0 ? "post site not reached by any row: " + missing.join("; ") : "";
}

function checkSites(reached, long) {
  const problem = siteProblem(reached, long);
  if (problem !== "") throw fail("MO: " + problem);
  log("    MO " + sideKeys(long).length + " throws at post sites, all reached");
}

// ---------------------------------------------------------------------------
// The checks on the checker, before the rows.
// ---------------------------------------------------------------------------
/** Canned results, no threads: each must be refused, with the text that names its fault. */
function checkJudging() {
  const red = { name: "canned", red: "order" }, green = { name: "canned", cap: 1, end: 0, saw: "sab" };
  const leaves = { ...green, leaves: true, noBye: 1 }, kill = { ...green, end: 4, noBye: 1 }, watched = { ...green, watched: true };
  const result = (over) => ({ orders: 9, bad: 0, verdicts: {}, sites: new Set(), first: null, saw: true, stopped: false, capped: false, ...over });
  const bad = (verdict) => ({ bad: 1, verdicts: { [verdict]: 1 }, first: { verdict, trace: "PP", text: "" } });
  // One producer: push 1 was accepted, push 2 gave `code`, `got` was delivered.
  const judged = (row, got, code = 0, sites = [], first = 0, stranded = 0, late = 0) => {
    const ctl = new Int32Array(T.CTL_BYTES / 4);
    ctl.set([1, first, 1, 2, code, 1], T.PUSH_AT); ctl[T.PUSHES] = 2;
    ctl.set(got, T.GOT_AT); ctl[T.GOT] = got.length; ctl[T.STRANDED] = stranded; ctl[T.LATE] = late;
    return judge({ ctl }, row, sites);
  };
  const unsent = ["bye -@X before"], sent = ["bye -@X after"], other = ["ack fbDrain@D before"];
  const missing = new Set(sideKeys(false).slice(1));
  for (const [what, said, want] of [
    ["a green row without a fault", rowProblem(green, result(), {}), ""],
    ["a red row with one bad order", rowProblem(red, result(bad("order")), {}), ""],
    ["a red row without a bad order", rowProblem(red, result(), {}), "passes now"],
    ["a red row that is bad in another way", rowProblem(red, result(bad("full")), {}), "may only be bad as 'order'"],
    ["a red row that lost a record", judged(red, [2]), ""],
    ["a red row with a record out of order", judged(red, [2, 1]), "order"],
    ["a red row with a record not accepted", judged(red, [1, 3]), "order"],
    ["a lane that is FULL again after one push", judged(green, [1], 1), "full"],
    ["a lane retired by a bye, its record lost", judged(leaves, [], 4), ""],
    ["a lane retired by a bye, more than 2 x CAP lost", judged({ ...leaves, cap: 0 }, [], 4), "lost"],
    ["FULL for good, the bye not sent, more than 2 x CAP lost", judged({ ...leaves, cap: 0 }, [], 1, unsent), "lost"],
    ["a lane retired by a bye, nothing sent", judged(leaves, [], 4, [], 1), "closed"],
    ["the same, but a record's post threw", judged(leaves, [], 4, ["rec slow@P before"], T.THREW), ""],
    ["a lane retired where no consumer ends", judged(green, [1], 4), "closed"],
    ["a live lane that lost a record to a consumer's end", judged(leaves, [2]), "order"],
    ["a live lane that lost its last record", judged(leaves, [1]), "lost"],
    ["FULL for good, no bye lost", judged(leaves, [], 1), "full"],
    ["FULL for good, the bye not sent", judged(leaves, [], 1, unsent), ""],
    ["FULL for good, the bye sent", judged(leaves, [], 1, sent), "full"],
    ["FULL for good, another message not sent", judged(leaves, [], 1, other), "full"],
    ["FULL for good with nothing missing, the bye not sent", judged(leaves, [1], 1, unsent), "full"],
    ["RETIRED with a record missing, the bye not sent", judged(leaves, [], 4, unsent), "closed"],
    ["kill(), FULL for good, the bye not sent", judged(kill, [], 1, unsent), ""],
    ["kill(), FULL for good, another message not sent", judged(kill, [], 1, other), "full"],
    ["FULL for good in a row without `noBye`", judged({ ...kill, noBye: undefined }, [], 1, unsent), "full"],
    ["a watched lane that delivered all", judged(watched, [1, 2]), ""],
    ["a watched lane that is quiet with a record missing", judged(watched, [1]), "asleep"],
    ["a waiter left on a SAB that ended", judged(watched, [1, 2], 0, [], 0, 1), "stranded"],
    ["a watched lane that was quiet with a record missing at a rest, then caught up", judged(watched, [1, 2], 0, [], 0, 0, 1), "asleep"],
    ["a terminated watched lane whose drain() by hand still found a record", judged({ ...watched, seals: true }, [1, 2], 0, [], 0, 0, 1), "asleep"],
    ["a site that SITES lacks", rowProblem(green, result({ sites: new Set(["nak3 serve@m before"]) }), {}), "new post site"],
    ["a site that no row reached", siteProblem(missing, false), "not reached by any row"],
    ["a row without its deliveries", rowProblem(green, result({ saw: false }), {}), "no order made the deliveries"],
  ]) {
    if (want === "" ? said !== "" : !said.includes(want)) throw fail("MO self-check: " + what + " gives '" + said + "', not '" + want + "'");
  }
}

// The walk itself, on a text that is not Worker.js. Its ends meet what a walk can get wrong:
// a message that arrives while the other end is inside an operation, a store, a post() on
// each side after a forced switch, and a post() made in a microtask. The counts come from a
// second enumerator, which has choice rules of its own and no RUSH, and from a model with no
// threads (mo-fixed-enum.mjs, kept with the lane's hand-off files, not in the repo). After a
// change of these texts or of where the shim parks, count again that way, never with walk().
const FIXED = `export const mailbox = (tr, layout, options) => {
  const a = new Int32Array(1);
  tr.__lwMb = { [options.role]: new Map([[0, null]]) };
  tr.on("lw:mb:rec", () => { Atomics.load(a, 0); });
  tr.on("lw:mb:bye", () => { Atomics.load(a, 0); });
  return {
    attached: true,
    push() { tr.post("lw:mb:rec", 0); Atomics.store(a, 0, 1); return 0; },
    drain() { Atomics.load(a, 0); tr.post("lw:mb:ack", 0); return 0; },
    dispose() { queueMicrotask(() => { try { tr.post("lw:mb:bye", 0); } catch (e) {} }); },
  };
};
`;
const FIXED_ROW = { name: "fixed", cap: 1, setup: "PM CM", start: "P attached, C attached, queued 0/0, pushed 0, got 0",
  throws: 1, end: null };
const FIXED_ORDERS = [       // p, c, bound, orders
  ["PP", "D", 0, 100],
  ["PP", "D", 1, 736],
  ["PP", "D", 2, 3034],
  ["PP", "DD", 1, 12244],
  ["PP", "X", 2, 2731],
  ["P", "DX", 2, 2498],
];
// The same for waiting (C17). A shared word 32 that push() stores and notifies, a consumer that
// waits on it (W), or waits and notifies itself (D), and a woken consumer that defers to a
// task once it notified itself. The three rows: a message and a wake waiting together; a wake
// while the producer is still inside its push(); at once, the task beside a message or a
// producer step. Counts from the second enumerator, never from walk().
const FIXED_W = `export const mailbox = (tr, layout, options) => {
  let a = null, v = 0, own = false;
  tr.__lwMb = { [options.role]: new Map([[0, null]]) };
  if (options.role === "producer") { a = new Int32Array(new SharedArrayBuffer(384)); tr.post("lw:mb:sab", { sab: a.buffer }); }
  tr.on("lw:mb:sab", (m) => { a = new Int32Array(m.sab); });
  tr.on("lw:mb:rec", () => { Atomics.load(a, 0); });
  const task = () => { const ch = new MessageChannel(); ch.port1.onmessage = () => { ch.port1.close(); Atomics.load(a, 1); }; ch.port2.postMessage(0); };
  const woke = () => { Atomics.load(a, 0); if (own) { own = false; task(); } };
  const arm = () => { const q = Atomics.waitAsync(a, 32, Atomics.load(a, 32)); if (q.async) q.value.then(woke); };
  return {
    attached: true,
    push() { tr.post("lw:mb:rec", 0); Atomics.store(a, 32, ++v); Atomics.notify(a, 32, 1); Atomics.load(a, 0); return 1; },
    watch() { arm(); },
    drain() { own = true; arm(); Atomics.notify(a, 32, 1); return 0; },
    dispose() {},
  };
};
`;
const FIXED_W_ROW = { name: "fixedW", cap: 1, watched: true, start: "P attached, C attached, queued 0/0, pushed 0, got 0", end: null };
const FIXED_W_ORDERS = [     // name, setup, p, c, bound, at once, orders
  ["wakeMsg", "PM CM ~ CW", "PP", "", 2, false, 490],
  ["inPush", "PM CM ~ CW", "PP", "W", 1, false, 1220],
  ["task", "PM CM ~", "P", "D", 2, true, 380],
  ["taskW", "PM CM ~", "P", "D", 1, false, 150],
];

async function checkWalk() {
  const t0 = Date.now(), rows = FIXED_ORDERS.map(([p, c]) => plan({ ...FIXED_ROW, p, c }));
  let trace = "";
  const distinct = rows.map(() => new Set());
  // The cap is one order more than expected: a walk that repeats itself must end too.
  const got = await withRun(FIXED, (run) => rows.map((row, k) =>
    walk(run, row, FIXED_ORDERS[k][2], FIXED_ORDERS[k][3] + 1, (o) => { const s = traceOf(o); trace = trace || s; distinct[k].add(s); return false; })));
  const text = got.map((r, k) => FIXED_ORDERS[k].slice(0, 2).join("/") + " bound " + FIXED_ORDERS[k][2] + " " +
    r.orders + " orders" + (exhausted(r) ? "" : ", not exhausted")).join(", ");
  if (got.some((r, k) => !exhausted(r) || r.orders !== FIXED_ORDERS[k][3] || distinct[k].size !== r.orders)) {
    throw fail("MO self-check: the walk lost or added orders on the fixed text: " + text + "; not " + FIXED_ORDERS.map((f) => f[3]).join(", "));
  }
  // Waiting: wakes and tasks are events of their own (C17).
  const wRows = FIXED_W_ORDERS.map(([, setup, p, c, , once]) => plan({ ...FIXED_W_ROW, setup, p, c }, once));
  const wDistinct = wRows.map(() => new Set());
  const wGot = await withRun(FIXED_W, (run) => wRows.map((row, k) =>
    walk(run, row, FIXED_W_ORDERS[k][4], FIXED_W_ORDERS[k][6] + 1, (o) => { wDistinct[k].add(traceOf(o)); return false; })));
  const wText = wGot.map((r, k) => FIXED_W_ORDERS[k][0] + " " + r.orders + (exhausted(r) ? "" : ", not exhausted")).join(", ");
  if (wGot.some((r, k) => !exhausted(r) || r.orders !== FIXED_W_ORDERS[k][6] || wDistinct[k].size !== r.orders)) {
    throw fail("MO self-check: the walk lost or added orders on the watched fixed text: " + wText + "; not " + FIXED_W_ORDERS.map((f) => f[6]).join(", "));
  }
  // A good order passed off as a lost record: the replay must disagree.
  let said = "";
  try { await withRun(FIXED, (run) => walk(run, { ...rows[0], start: "another state" }, 0, 1)); } catch (e) { said = e.message; }
  if (!said.includes("setup error")) throw fail("MO self-check: a setup that reaches another state gives '" + said + "'");
  said = "";
  try { await checkReplays(FIXED, { id: "self-check", row: "fixed", want: "lost" }, rows[0], [trace], {}); } catch (e) { said = e.message; }
  if (!said.includes("the replay says ''")) throw fail("MO self-check: a replay that disagrees gives '" + said + "'");
  log("    MO self-check: judging ok, replay ok, fixed text " + text + ", watched " + wText + ", " + secondsSince(t0));
}

async function runTier(text, opt) {
  if (typeof SharedArrayBuffer === "undefined") throw fail("MO: no SharedArrayBuffer (fail closed)");
  checkJudging();
  await checkWalk();
  const reached = new Set();
  const rows = async (list) => {
    const run = await open(text);
    try {
      for (const s of list) {
        await checkRow(run, text, s.name, opt, reached);
        // A refused SAB has no waiter, so both wakes would walk the same orders.
        if (s.watched && !s.refuse) await checkRow(run, text, s.name, { ...opt, atOnce: true }, reached);
      }
    } finally { await close(run); }
  };
  await rows(SCENARIOS.filter((s) => !s.long));
  checkSites(reached, false);
  for (const c of CONTROLS) if (opt.long || !c.long) await checkControl(text, c, opt);
  if (!opt.long) return;
  await rows(SCENARIOS.filter((s) => s.long));
  checkSites(reached, true);
}

/** The tier, for test/torture.mjs. */
export const moTier = () => runTier(readFileSync(WORKER_JS, "utf8"), {});

// ---------------------------------------------------------------------------
// The command line.
// ---------------------------------------------------------------------------
function parse(argv) {
  const opt = {};
  const value = (k) => {
    if (k >= argv.length) throw new UsageError(argv[k - 1] + " needs a value");
    return argv[k];
  };
  for (let k = 0; k < argv.length; k++) {
    const a = argv[k];
    if (a === "--long") opt.long = true;
    else if (a === "--at-once") opt.atOnce = true;
    else if (a === "--only") opt.only = value(++k).split(",");
    else if (a === "--build") opt.build = value(++k);
    else if (a === "--mutant") opt.mutant = value(++k);
    else if (a === "--replay") { opt.replay = value(++k); opt.trace = value(++k); }
    else if (a === "--bound") {
      const s = value(++k);
      if (!/^[0-9]$/.test(s)) throw new UsageError("--bound needs a number from 0 to 9");
      opt.bound = Number(s);
    } else throw new UsageError("unknown option '" + a + "' (--long --only --bound --build --mutant --at-once --replay)");
  }
  const known = SCENARIOS.map((s) => s.name);
  for (const n of [...(opt.only || []), ...(opt.replay === undefined ? [] : [opt.replay])]) {
    if (!known.includes(n)) throw new UsageError("unknown row '" + n + "' (" + known.join(" ") + ")");
  }
  if (opt.mutant !== undefined && !CONTROLS.some((c) => c.id === opt.mutant)) {
    throw new UsageError("unknown control '" + opt.mutant + "' (" + [...new Set(CONTROLS.map((c) => c.id))].join(" ") + ")");
  }
  if (opt.atOnce && !opt.only && !opt.mutant && opt.replay === undefined) throw new UsageError("--at-once needs --only, --mutant or --replay");
  if (opt.long && (opt.only || opt.mutant || opt.replay !== undefined)) throw new UsageError("--long runs alone, or with --build");
  if (opt.only && opt.replay !== undefined) throw new UsageError("--replay names its own row");
  if (opt.bound !== undefined && !opt.only && !opt.mutant) throw new UsageError("--bound needs --only or --mutant");
  if (opt.bound !== undefined && opt.replay !== undefined) throw new UsageError("--replay takes any number of forced switches");
  return opt;
}

async function main(argv) {
  const opt = parse(argv);
  let text;
  try { text = readFileSync(opt.build || WORKER_JS, "utf8"); } catch (e) { throw new UsageError("cannot read the build: " + e.message); }
  const control = CONTROLS.find((c) => c.id === opt.mutant);
  if (control !== undefined) { text = cut(text, control); opt.orderCap = control.orderCap; if (control.once) opt.atOnce = true; }
  if (opt.replay !== undefined) {
    const row = plan(SCENARIOS.find((s) => s.name === opt.replay), opt.atOnce);
    return withRun(text, (run) => {
      const o = replay(run, row, opt.trace);
      log("MO " + row.name + ": " + (o.verdict || "good") + (o.verdict === "threw" ? ": " + errorText(run) : "") +
        (o.sites.length ? " | threw at " + o.sites.join("; ") : ""));
      return o.verdict === "" ? 0 : 1;
    });
  }
  if (opt.only === undefined && control === undefined) { await runTier(text, opt); return 0; }
  // Every row is walked, also after a bad one.
  let bad = 0;
  const run = await open(text);
  try {
    for (const name of opt.only || [control.row]) {
      try { await checkRow(run, text, name, opt, new Set()); } catch (e) {
        bad = 1;
        log(e.message);
        if (!/: (\d+ of \d+ orders are bad|a lw:mb:rec post|a red row may only)/.test(e.message)) break;   // the threads may be stuck
      }
    }
  } finally { await close(run); }
  return bad;
}

const isProgram = () => {
  try { return realpathSync(process.argv[1]) === realpathSync(SELF); } catch { return false; }
};
if (isProgram()) {
  try {
    process.exitCode = await main(process.argv.slice(2));
    if (process.exitCode === 0) log("MO ok");
  } catch (e) {
    log("MO FAIL: " + e.message);
    process.exitCode = e instanceof UsageError ? 2 : 1;
  }
}
