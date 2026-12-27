// test/mpmc-fallback-mutants.test.js -- every check of test/mpmc-fallback.test.js that pins a rule of the fallback
// of mpmc() is run once against a build that breaks that rule, and must turn red with its own reason. An edit is
// [anchor, replacement]: splice() throws unless the anchor occurs exactly once in Worker.js.

import { test } from "node:test";
import assert from "node:assert/strict";
import { splice, importText } from "./torture/parity-trace.mjs";
import { C, loaded, SRC, catching } from "./mpmc-fallback.test.js";

// Main's end.
const LINK = "const z = prev[CAP]; next[z] = s; prev[s] = z; next[s] = CAP; prev[CAP] = s; at[s] = 1;";
const VAR = {
  noReissue: [["head[s * SW] = 0;\n      if (killed", "continue;\n      if (killed"]],
  staleDone: [["if (m.w === 0 || d.w !== m.w) return;", "if (m.w === 0) return;"]],
  backKeepsPlace: [["      if (m.out > 0) m.out--;\n      if (cur[s] !== t", "      if (cur[s] !== t"]],
  overInflight: [["m.out >= m.n ||", "m.out > m.n ||"]],
  noUnlink: [["if (at[s] === 1) { next[prev[s]] = next[s]; prev[next[s]] = prev[s]; }", ""]],
  postThrowLoses: [["if (cur[s] === t && head[s * SW] === w) {", "if (false) {"]],
  postThrowKeepsPlace: [["        if (sent && to.out > 0) to.out--;\n", ""]],
  // The fault put back: the place goes only with a job that waits again.
  settleKeepsPlace: [["        if (sent && to.out > 0) to.out--;\n        if (cur[s] === t && head[s * SW] === w) {\n", "        if (cur[s] === t && head[s * SW] === w) {\n          if (to.out > 0) to.out--;\n"]],
  // Three faults that only a loop cut between two turns shows. lostFirst and shiftFirst are the old texts.
  lostFirst: [["    m.want = false;                           // no new job for it, also when this is cut short\n", "    m.w = 0;\n"], ["    // Last: a loop can throw between two turns (the stack limit), and the next call goes on.\n    m.w = 0;\n", ""]],
  wantAfterCut: [["    m.want = false;                           // no new job for it, also when this is cut short\n", ""]],
  leaveCounts: [["if (killed && most !== undefined) {", "if (most !== undefined) {"]],
  givenReissued: [["{ at[s] = 3; some = true; continue; }", "{ }"]],
  doneClears: [["if (whole(n)) m.out =", "if (whole(n)) for (let s = 0; s < CAP; s++) if (cur[s] !== -1 && head[s * SW] === m.w) head[s * SW] = 0; if (whole(n)) m.out ="]],
  noDispatchOnMessage: [["heard(e, type, d); try { stir(); } catch (x) { /* the next one */ }", "heard(e, type, d);"]],
  wantAddsPlaces: [["m.want = true; m.n = n; m.on = 2;", "m.want = true; m.n = n; m.on = 2; m.out = 0;"]],
  lastJoined: [["(to !== null && m.out >= to.out)", "(to !== null && m.out > to.out)"]],
  mostOut: [["(to !== null && m.out >= to.out)", "(to !== null && m.out <= to.out)"]],
  reissueFromMessage: [["for (let k = 0; k < n; k++) p[k] = body[o + k];", "for (let k = 0; k < n; k++) p[k] = body[o + k]; if (!cur.sent) cur.sent = new Map(); if (!cur.sent.has(t)) cur.sent.set(t, p);"], ["n: n, p: p });", "n: n, p: cur.sent.get(t) });"]],
  fullByWorkers: [["      // The slot first: src may run code", "      if (joined.length === 0) return 1;\n      // The slot first: src may run code"]],
  noUnlinkHead: [["if (at[s] === 1) { next[prev[s]]", "if (at[s] === 1 && !(prev[s] === CAP && next[s] !== CAP)) { next[prev[s]]"]],
  noUnlinkMiddle: [["if (at[s] === 1) { next[prev[s]]", "if (at[s] === 1 && !(prev[s] !== CAP && next[s] !== CAP)) { next[prev[s]]"]],
  noUnlinkTail: [["if (at[s] === 1) { next[prev[s]]", "if (at[s] === 1 && !(prev[s] !== CAP && next[s] === CAP)) { next[prev[s]]"]],
  noUnlinkOnly: [["if (at[s] === 1) { next[prev[s]]", "if (at[s] === 1 && !(prev[s] === CAP && next[s] === CAP)) { next[prev[s]]"]],
  frontOfQueue: [[LINK + "\n      reissued++;", "const z = next[CAP]; prev[z] = s; next[s] = z; prev[s] = CAP; next[CAP] = s; at[s] = 1;\n      reissued++;"]],
  subarray: [["const p = f64 ? new Float64Array(n) : new Int32Array(n);\n        for (let k = 0; k < n; k++) p[k] = body[o + k];", "const p = body.subarray(o, o + n);"]],
  mainKeepsArrays: [["n: n, p: p });", "n: n, p: p }); (cur.kept || (cur.kept = [])).push(p);"]],
  listenerNotRemoved: [["e.off[e.off.length] = off;", "if (type !== \"stop\") e.off[e.off.length] = off;"]],
  autoThrows: [["if (mode === \"transfer\" || (mode === \"auto\" && !can)) return", "if (mode === \"transfer\") return"]],
  sharedFallsBack: [["if (mode === \"transfer\" || (mode === \"auto\" && !can)) return", "if (mode === \"transfer\" || !can) return"]],
  postThrowLoops: [["bad = { m: to, up: bad };", ""]],
  backCounts: [["return;     // not with that end any more", "return;\n      if (most !== undefined) { if (costOf[s] !== t) { costOf[s] = t; cost[s] = 0; } cost[s]++; }"]],
  // From the review of the tests.
  noWrap: [["      uses[s] = (uses[s] + 1) & lastUse;\n      count++;","      uses[s] = uses[s] + 1;\n      count++;"]],
  fullNoStir: [["        try { stir(); } catch (x) { /* the next push() */ }\n",""]],
  twoBroken: [["while (b !== null && b.m !== m) b = b.up;","if (b !== null && b.m !== m) b = null;"]],
  postThrowFront: [["          head[s * SW] = 0;\n          const z = prev[CAP]; next[z] = s; prev[s] = z; next[s] = CAP; prev[CAP] = s; at[s] = 1;","          head[s * SW] = 0;\n          const z = next[CAP]; prev[z] = s; next[s] = z; prev[s] = CAP; next[CAP] = s; at[s] = 1;"]],
  backFront: [["// not with that end any more\n      head[s * SW] = 0;\n      const z = prev[CAP]; next[z] = s; prev[s] = z; next[s] = CAP; prev[CAP] = s; at[s] = 1;","// not with that end any more\n      head[s * SW] = 0;\n      const z = next[CAP]; prev[z] = s; next[s] = z; prev[s] = CAP; next[CAP] = s; at[s] = 1;"]],
  exhaustOnce: [["if (at[s] === 3) { at[s] = 4; return cur[s]; }","if (at[s] === 3) { at[s] = 4; some = false; return cur[s]; }"]],
  settleKeepsAt: [["at[s] = 0; cur[s] = -1; count--;","if (at[s] !== 3) at[s] = 0; cur[s] = -1; count--;"]],
  settleNeg: [["if (cur[s] !== t || t < 0) { dupes++; return false; }\n      if (at[s] === 1) { next[prev","if (cur[s] !== t) { dupes++; return false; }\n      if (at[s] === 1) { next[prev"]],
  ticketNested: [["      ticket = t;                             // a push() inside a post() has set its own\n",""]],
  outAfterPost: [["to.out++; sent = true;\n        h.post(\"lw:mq:job\", { id: id, k: to.k, w: w, t: t, n: n, p: p });","sent = true;\n        h.post(\"lw:mq:job\", { id: id, k: to.k, w: w, t: t, n: n, p: p });\n        to.out++;"],["        if (sent && to.out > 0) to.out--;\n",""]],
  throwInLoss: [["if (cur[s] === t && head[s * SW] === w) {","if (cur[s] === t) {"]],
  twoEndsDie: [["for (let i = 0; i < e.ks.length; i++) { e.ks[i].end = 0; forget(e.ks[i], true); }", "for (let i = 0; i < 1 && i < e.ks.length; i++) { e.ks[i].end = 0; forget(e.ks[i], true); }"]],
  goneStays: [["      if (i !== -1) joined.splice(i, 1);\n      strike(e);","      strike(e);"]],
  leftStays: [["      if (type === \"left\") ks.splice(i, 1);\n",""]],
};
// The worker's end (makeMpmcWorker).
const KEEP = ["else if (!wanting && box.length !== 0) back = box.shift();", "else if (!wanting && !box.kept && box.length !== 0) back = box.shift();"], AGAIN = ["    wanting = true;\n", "    wanting = true; box.kept = false;\n"];
const END = {
  // Two faults put back: done() of a ticket that is gone posts nothing; the end is attached before the pass is queued.
  doneOnce: [["        finish(i);\n        break;\n", "        finish(i);\n        if (xfer) flush();\n        return;\n"], ["      if (xfer) flush();\n    },", "    },"]],
  attachedFirst: [["      queue();\n      // i32 only", "      // i32 only"], ["i32 = tix; PE = 0; P0 = 0;\n", "i32 = tix; PE = 0; P0 = 0;\n      queue();\n"]],
  shiftFirst: [["      for (i = 0; tix[i] !== -1;) i++;     // before the shift(): a loop can throw too\n      var d = box.shift();\n", "      var d = box.shift();\n      for (i = 0; tix[i] !== -1;) i++;     // before the shift(): a loop can throw too\n"]],
  unwatchKeeps: [["if (xfer) { wanting = false; flush(); }", "if (xfer) { wanting = false; box.kept = true; flush(); }"], KEEP, AGAIN],
  lateJobKept: [["box[box.length] = d;", "box[box.length] = d; if (!wanting) box.kept = true;"], KEEP, AGAIN],
  throwKeepsInbox: [["if (!ok) { watching = false; wanting = false; }", "if (!ok) { watching = false; wanting = false; box.kept = true; }"], KEEP, AGAIN],
  throwDropsJob: [["if (!ok) { watching = false; wanting = false; }", "if (!ok) { if (thrown === i) finish(i); watching = false; wanting = false; }"]],
  leaveSilent: [["try { ctx.post(\"lw:mq:left\", { id: id, k: k }); }", "try { }"]],
  doneOnlyWatching: [["if (xfer) freed++;", "if (xfer && watching) freed++;"]],
  backUnlessWatching: [[KEEP[0], "else if (!(wanting && watching) && box.length !== 0) back = box.shift();"]],
  wantOnceEver: [["if (xfer) want();\n      try {", "if (xfer && !tix.once) { tix.once = true; want(); }\n      try {"]],
  drainSaysStop: [["      return c;\n    },\n\n    watch:", "      if (xfer) { wanting = false; flush(); }\n      return c;\n    },\n\n    watch:"]],
  idNotBound: [["if (!d || d.id !== id || d.k !== k) return;\n    // Older", "if (!d || d.id !== id) return;\n    // Older"]],
  guessesMode: [["else if (d.mode === \"transfer\") {", "else if (d.mode === \"transfer\" || d.sab === undefined) {"], ["    if (d.mode === \"transfer\") {\n      // queue()", "    if (d.mode === \"transfer\" || d.sab === undefined) {\n      // queue()"]],
  doneDebtLost: [["var n = freed; ctx.post(", "var n = freed; freed = 0; ctx.post("], ["n: n }); freed -= n; }", "n: n }); }"]],
  backDebtLost: [["{ ctx.post(\"lw:mq:back\", { id: id, k: k, w: wid, t: back.t }); back = null; }", "{ var b = back; back = null; ctx.post(\"lw:mq:back\", { id: id, k: k, w: wid, t: b.t }); }"]],
  stopDebtLost: [["{ ctx.post(\"lw:mq:stop\", { id: id, k: k, w: wid }); asked = false; }", "{ asked = false; ctx.post(\"lw:mq:stop\", { id: id, k: k, w: wid }); }"]],
  wantFlagFirst: [["{ ctx.post(\"lw:mq:want\", { id: id, k: k, w: wid, n: inflight }); asked = true; }", "{ asked = true; ctx.post(\"lw:mq:want\", { id: id, k: k, w: wid, n: inflight }); }"]],
  wantNoPlaces: [["w: wid, n: inflight }); asked", "w: wid, n: inflight - nheld || 1 }); asked"]],
  doneTwice: [["n: n }); freed -= n; }", "n: n }); freed -= n; if (!tix.two) { tix.two = true; freed++; } }"]],
  thrownForgotten: [["try { run(i); thrown = -1; ok = true; }\n    finally {\n", "try { run(i); thrown = -1; ok = true; }\n    finally {\n      if (!ok) thrown = -1;\n"]],
  // One post or one run too many, or too few.
  doneSaysOne: [["w: wid, n: n }); freed -= n;", "w: wid, n: 1 }); freed -= n;"]],
  fullForgotten: [["full = s === 3;", "full = false;"]],
  watchSaysStop: [["      watching = true;\n      queue();\n      if (xfer) want();", "      if (xfer && watching) { wanting = false; flush(); }\n      watching = true;\n      queue();\n      if (xfer) want();"]],
  onePerPass: [["while (watching && (s = take()) === 1);", "if (watching) s = take();"]],
  passKeepsWatch: [["function queue() { if (!due) { now.then(soon); due = true; } }", "function queue() { if (!due) { var w0 = watching; now.then(function () { if (w0 && !over) watching = true; soon(); }); due = true; } }"]],
  leftAgain: [["    due = false;\n    try { if (missed", "    due = false;\n    if (gone) ctx.post(\"lw:mq:left\", { id: id, k: k });\n    try { if (missed"]],
  runsInWatch: [["      queue();\n      if (xfer) want();", "      queue();\n      if (xfer) { want(); pass(); }"]],
  runsInMessage: [["box[box.length] = d;\n    try { flush(); } catch (x) { /* that pass tries again */ }", "box[box.length] = d;\n    try { flush(); } catch (x) { /* that pass tries again */ }\n    if (watching && inflight === 2 && nheld === 0) pass();"]],
  // From the review of the tests.
  passNoRetry: [["try { flush(); } catch (x) { queue(); }   // the error of onJob goes first","try { flush(); } catch (x) { }"]],
  passOnlyFlush: [["try { if (watching) want(); else flush(); tries = 0; }","try { flush(); tries = 0; }"]],
  passFlushOnlyWatching: [["try { if (watching) want(); else flush(); tries = 0; }", "try { if (watching) want(); tries = 0; }"]],
  // A pass whose post() throws.
  retryNone: [["        queue();\n      }\n      while (watching", "      }\n      while (watching"]],
  retryOnlyWant: [["        queue();\n      }\n      while (watching", "        if (wanting && !asked) queue();\n      }\n      while (watching"]],
  retryNoLimit: [["if (++tries === 4)", "if (++tries === 1e9)"]],
  triesNeverBack: [["else flush(); tries = 0; }", "else flush(); }"]],
  triesBackOnJob: [["    queue();\n    box[box.length] = d;", "    tries = 0;\n    queue();\n    box[box.length] = d;"]],
  gaveUpWatches: [["if (++tries === 4) { tries = 0; watching = false; wanting = false; throw x; }", "if (++tries === 4) { tries = 0; wanting = false; throw x; }"]],
  gaveUpWants: [["if (++tries === 4) { tries = 0; watching = false; wanting = false; throw x; }", "if (++tries === 4) { tries = 0; watching = false; throw x; }"]],
  gaveUpSilent: [["if (++tries === 4) { tries = 0; watching = false; wanting = false; throw x; }", "if (++tries === 4) { tries = 0; watching = false; wanting = false; return; }"]],
  gaveUpRunsBox: [["if (++tries === 4) { tries = 0; watching = false; wanting = false; throw x; }", "if (++tries === 4) { tries = 0; while (watching && take() === 1); watching = false; wanting = false; throw x; }"]],
  triesKept: [["if (++tries === 4) { tries = 0; watching = false; wanting = false; throw x; }", "if (++tries === 4) { watching = false; wanting = false; throw x; }"]],
  triesKeptAtLeast: [["if (++tries === 4) { tries = 0; watching = false; wanting = false; throw x; }", "if (++tries >= 4) { watching = false; wanting = false; throw x; }"]],
  disposedOnly: [["        if (over) return;\n        if (++tries", "        if (gone) return;\n        if (++tries"]],
  triesBackOnWatch: [["      watching = true;\n      queue();", "      watching = true;\n      tries = 0;\n      queue();"]],
  unwatchRetries: [["unwatch: function () { watching = false; if (xfer) { wanting = false; flush(); } },", "unwatch: function () { watching = false; if (xfer) { wanting = false; try { flush(); } catch (x) { queue(); throw x; } } },"]],
  overThrows: [["        if (over) return;\n        if (++tries", "        if (++tries"]],
  doneOfThrown: [["    if (i === thrown) { thrown = -1; cellp = -1; }\n", ""]],
  thrownAtEntry: [["      thrown = i;\n    }\n    try { run(i);","    }\n    try { run(i);"]],
  nestedFlush: [["    if (sending) return;                  // called inside one of these posts: the loop goes on\n",""]],
  promiseAgain: [["    thrown = -1;\n    watching = false;\n    throw new Error(P + \" onJob must","    watching = false;\n    throw new Error(P + \" onJob must"]],
};

// id -> [the check that must turn red, the reason it must give]
const ROWS = {
  lostFirst: ["a2CutForget", /every job runs once on the other worker/],
  wantAfterCut: ["a2CutForget", /no job for an end that is lost/],
  shiftFirst: ["a2CutTake", /the job of the cut drain\(\) runs/],
  noReissue: ["a2Terminate", /posted to W1 before terminate\(\) returns/],
  staleDone: ["a1StaleDone", /a done with a lost id frees no place/],
  backKeepsPlace: ["a1Back", /J0 is posted again after back/],
  overInflight: ["a1Inflight", /three out, not four/],
  noUnlink: ["a3UnlinkMiddle", /unlink middle: (the queue after the unlink|pending)/],
  postThrowLoses: ["a7JobPost", /the other worker gets it now/],
  postThrowKeepsPlace: ["a7JobPost", /keeps no place for the failed one/],
  leaveCounts: ["a8Leave", /a leave does not count/],
  givenReissued: ["a8Limit", /given up, not posted again|given up once/],
  doneClears: ["a2DoneCleared", /a finished, unsettled job is re-issued/],
  noDispatchOnMessage: ["a7JobPost", /setup: a scripted end got a gen/],   // no gen, so nothing works
  wantAddsPlaces: ["a1Rewatch", /never has more than 1 out/],
  lastJoined: ["a1Choice", /ties to the first that joined/],
  mostOut: ["a1Choice", /fewest out/],
  reissueFromMessage: ["a2Payload", /as pushed/],
  fullByWorkers: ["a3Full", /8 are accepted with no worker/],
  noUnlinkHead: ["a3UnlinkHead", /unlink head: (the queue after the unlink|pending)/],
  noUnlinkMiddle: ["a3UnlinkMiddle", /unlink middle: (the queue after the unlink|pending)/],
  noUnlinkTail: ["a3UnlinkTail", /the settled tail is not posted/],
  noUnlinkOnly: ["a3UnlinkOnly", /exactly those two/],
  frontOfQueue: ["a3Front", /goes to the back/],
  subarray: ["a2FreshArrays", /buffer\.byteLength/],
  mainKeepsArrays: ["a5Retention", /<= 8 B kept per job/],
  listenerNotRemoved: ["a5Tracker", /tracker\.size\(\) after 64 cycles/],
  autoThrows: ["a6Modes", /: the mode/],
  sharedFallsBack: ["a6Modes", /: the mode/],
  postThrowLoops: ["a7JobPost", /one attempt in this run/],
  backCounts: ["a8Back", /a back used no allowance/],
  unwatchKeeps: ["a2Unwatch", /W1 runs the job of the inbox/],
  lateJobKept: ["a2LateJob", /arrives after unwatch/],
  throwKeepsInbox: ["a2Throw", /W1 runs the jobs of the inbox/],
  throwDropsJob: ["a2Throw", /the thrown job comes again/],
  leaveSilent: ["a2LeaveRunning", /W1 runs the job of a leaver/],
  doneOnlyWatching: ["a1DoneUnwatched", /the place is free for J1/],
  backUnlessWatching: ["a4Drain", /for a hand-drained end is kept/],
  wantOnceEver: ["a4Again", /says want again/],
  drainSaysStop: ["a4Drain", /never says stop/],
  idNotBound: ["a4Rejoin", /the new end/],
  guessesMode: ["a6EndRefuses", /refuse memory/],
  doneDebtLost: ["a7DonePost", /the place is free again/],
  backDebtLost: ["a7BackPost", /the job is not lost/],
  stopDebtLost: ["a7StopPost", /main has the stop/],
  wantFlagFirst: ["a7WantPost", /want post/],
  wantNoPlaces: ["a1WantConstant", /n is inflight/],
  doneTwice: ["a11Done", /one done, once/],
  thrownForgotten: ["a2Throw", /the thrown job comes again|the same job/],
  settleKeepsPlace: ["a7SettleInPost", /the end has its place and gets the next job/],
  doneOnce: ["a7DoneAgain", /the same done\(ticket\) posts what is owed/],
  attachedFirst: ["a7GenCut", /does not count as attached/],
  noWrap: ["a3Wrap", /wrap: every job is accepted and settled/],
  fullNoStir: ["a7FullPost", /a push\(\) that is refused tries again/],
  twoBroken: ["a7AllBroken", /one attempt per worker/],
  postThrowFront: ["a7Poison", /the others are posted/],
  backFront: ["a7Poison", /waits behind the others/],
  exhaustOnce: ["a8Two", /every one is reported/],
  settleKeepsAt: ["a8Two", /every one is reported, one was settled/],
  settleNeg: ["a11SettleNone", /settle none: false/],
  ticketNested: ["a9PushInPost", /ticket is the outer job's/],
  outAfterPost: ["a9PushInPost", /one place, one job/],
  throwInLoss: ["a9LossInPost", /loss in a post: each job runs once/],
  goneStays: ["a5Gone", /that a living queue keeps/],
  leftStays: ["a5Left", /kept per end that left/],
  twoEndsDie: ["a8TwoEndsDie", /both given up/],
  doneSaysOne: ["a1DonePlaces", /one post says both/],
  fullForgotten: ["a7DoneCallPass", /without another call/],
  watchSaysStop: ["a11WatchAgain", /no stop, no second want/],
  onePerPass: ["a4PassAll", /every job of the inbox/],
  passKeepsWatch: ["a11UnwatchFirst", /nothing after stop/],
  leftAgain: ["a9DisposeDue", /one left/],
  runsInWatch: ["a4WatchNotInside", /does not run inside it/],
  runsInMessage: ["a4NotInMessage", /does not run inside it/],
  passNoRetry: ["a7PassPosts", /the place comes back without a call/],
  passOnlyFlush: ["a7PassPosts", /says want without a call/],
  passFlushOnlyWatching: ["a7BackNobody", /main has it without a call/],
  retryNone: ["t2Done", /main has the done without a call/],
  retryOnlyWant: ["t2Done", /main has the done without a call/],
  retryNoLimit: ["t3Bounded", /posts and passes/],
  triesNeverBack: ["t4Again", /set back: round 2/],
  triesBackOnJob: ["t6JobBetween", /the count did not start again/],
  gaveUpWatches: ["t5Box", /none of the inbox starts/],
  gaveUpWants: ["t2Done", /stop is owed/],
  gaveUpSilent: ["t2Done", /exactly one error came out/],
  gaveUpRunsBox: ["t5Box", /none of the inbox starts/],
  triesKept: ["t3Twice", /4 passes again/],
  triesKeptAtLeast: ["t3Twice", /4 passes again/],
  disposedOnly: ["t6QueueOver", /no retry, no error/],
  triesBackOnWatch: ["t6WatchWant", /it gives up/],
  unwatchRetries: ["t2StopByHand", /nothing by itself/],
  overThrows: ["t6Dispose", /no retry, no error/],
  doneOfThrown: ["a2DoneOfThrown", /done of a thrown job: /],
  thrownAtEntry: ["a2CutRun", /the next drain\(\) runs the job/],
  nestedFlush: ["a9SyncDone", /one place, one job after/],
  promiseAgain: ["a11Promise", /no redelivery/],
};

const EDITS = Object.assign({}, VAR, END);
const T = { timeout: 30000 };

test("mutant table: every broken build has one row, and each row names a check", T, () => {
  assert.deepEqual(Object.keys(ROWS).sort(), Object.keys(EDITS).sort());
  for (const id of Object.keys(ROWS)) assert.equal(typeof C[ROWS[id][0]], "function", id);
});

for (const id of Object.keys(ROWS)) {
  const [check, reason] = ROWS[id];
  test("mutant " + id + " is red in " + check, T, async () => {
    const text = EDITS[id].reduce((t, e) => splice(t, e[0], e[1]), SRC);
    const M = loaded(text, await importText(text));
    let red = null;
    const off = catching([]);
    try {
      try { await C[check](M); } catch (e) { red = e; }
      await new Promise((r) => setImmediate(r));         // what a broken build throws later is taken here too
    } finally { off(); }
    assert.ok(red !== null, id + " stayed green in " + check);
    assert.match(red.message, reason, id + " is red for another reason");
  });
}
