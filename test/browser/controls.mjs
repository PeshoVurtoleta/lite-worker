// controls.mjs -- at least one spliced engine for each row of rows.mjs on each page: the row must fail on it, for that reason only.
// Not every check inside a row has one.
//
// { name, row, on, from, to, want }: `from` occurs exactly once in Worker.js, or the source has drifted and the run fails.
// hunks: [[from, to], ...] instead of from and to: a splice in several places, or one place for each mode of mpmc().
// browsers: only there can it fail (else in both).
// want: a list of patterns. Every problem of the row matches one of them, and every pattern is matched.
// The page and the worker run the same text, so a splice acts on both sides.

const READS_NOTHING = /: (?:produce\(\) refused \d of 8; )?wrote \d+, read nothing$/, STALE = /: wrote \d+, read \d+,-\d+$/;
const REFUSED = /produce\(\) refused \d of 8; wrote \d+, read/;
const ASK_AGAIN = { from: "        if (known === count) return;\n        mark =", to: "        return;\n        mark =" };
const OFFER_AGAIN = { from: "        transport.post(\"lw:fc:sab\", meta);\n      });", to: "      });" };

const RUN = "onJob(views[i], (t & mask) * PE + P0, lens[i], t);";
const FINISHED_TWICE = { from: "if (r === undefined) { finish(i);", to: "if (r === undefined) { " + RUN + " finish(i);" };
// In a recovery on shared memory: right before a job of a lost worker goes into the new ring.
const LOST = "if (most !== undefined && (lost.has(w) ? lost.get(w) : killed)) {", WORKERS = "get workers() {\n      let n = 0;\n      ";
const WAITS_AGAIN = "const z = prev[CAP]; next[z] = s; prev[s] = z; next[s] = CAP; prev[CAP] = s; at[s] = 1;";

export const controls = [
  // frames: a frame arrives, whole, on the agreed path
  { name: "a shared frame is not counted", row: "frames: same options", on: "isolated", from: "Atomics.add(hdr, FRAMES, 1);", to: "", want: [READS_NOTHING] },
  { name: "a ring frame is not sent", row: "frames: same options", on: "plain", from: "transport.send(buf); // auto-transfers the ArrayBuffer", to: "", want: [READS_NOTHING] },
  { name: "readInto() copies nothing", row: "frames: same options", on: "isolated", from: "dst.set(slots[Atomics.load(hdr, PUB)]);", to: "", want: [/readInto\(\) 0,0$/] },
  { name: "the producer never shares", row: "frames: same options", on: "isolated", from: "var useShared = wanted !== \"transfer\" && canShare && canTalk;", to: "var useShared = false;", want: [/the producer says transfer, not shared$/, /the consumer says transfer, not shared$/] },

  // frames: an end that comes late or is replaced
  { name: "no second offer", row: "frames: a late consumer", on: "isolated", ...OFFER_AGAIN, want: [READS_NOTHING] },
  { name: "lost buffers are not replaced", row: "frames: a late consumer", on: "plain", ...ASK_AGAIN, want: [REFUSED] },
  { name: "no second offer", row: "frames: the consumer replaced, three times", on: "isolated", ...OFFER_AGAIN, want: [/consumer 2: wrote \d+, read nothing$/, /consumer 3: /, /consumer 4: /] },
  { name: "lost buffers are not replaced", row: "frames: the consumer replaced, three times", on: "plain", ...ASK_AGAIN, want: [REFUSED] },
  { name: "a kept consumer takes no other memory", row: "frames: the producer replaced", on: "isolated", from: "if (!(own & 1)) return;", to: "return;", want: [STALE] },
  { name: "terminate() does not end the memory", row: "frames: terminate() and spawn()", on: "isolated", from: "function end() { if (hdr) { Atomics.or(hdr, LIFE, 1); listen(); } }", to: "function end() {}", want: [/worker -> page, worker 2: wrote \d+, read \d+,-\d+$/] },
  { name: "lost buffers are not replaced", row: "frames: terminate() and spawn()", on: "plain", ...ASK_AGAIN, want: [/page -> worker, worker 2: produce\(\) refused/] },

  // frames: the ends differ
  { name: "the consumer insists on its own count", row: "frames: count 3 on the producer, 2 on the consumer", on: "isolated", from: "|| n < 2) return;", to: "|| n !== count) return;", want: [READS_NOTHING, /the consumer says transfer, not shared$/, /count is 2, not 3$/] },
  { name: "the refusal is not told", row: "frames: the consumer opts out of shared memory", on: "isolated", from: "if (!(Atomics.or(new Int32Array(m.sab, 0, HDR_I32), LIFE, 8) & 9)) transport.post(\"lw:fc:hello\", null);", to: "", want: [/before the switch: read nothing/, READS_NOTHING, /the producer says shared, not transfer$/] },
  { name: "the newest frame is not sent again", row: "frames: the consumer opts out of shared memory", on: "isolated", from: "if (sent !== 0) ring.produce(copy(last));", to: "", want: [/before the switch: read nothing/] },
  { name: "a refused producer goes on publishing", row: "frames: a producer with mode \"shared\" is refused, then taken", on: "isolated", from: "if (!(life & 2)) hdr = null;", to: "", want: [/nobody reads the shared memory, and produce\(\) said true$/] },
  { name: "a refused producer stays refused", row: "frames: a producer with mode \"shared\" is refused, then taken", on: "isolated", from: "if (own !== null && (Atomics.load(own, LIFE) & 2)) hdr = own;", to: "", want: [/a consumer that takes it: produce\(\) refused 8 of 8/] },
  { name: "a \"shared\" consumer takes no ring frame", row: "frames: a consumer with mode \"shared\", a ring producer", on: "isolated", from: "    received++;                        // one raw frame", to: "    if (wanted === \"shared\") return;\n    received++;                        // one raw frame", want: [READS_NOTHING] },
  { name: "a mark is not answered while there is memory", row: "frames: a ring producer takes over from a live one", on: "isolated", from: "        if (m.mark === undefined) {", to: "        if (hdr && m.mark !== undefined) return;\n        if (m.mark === undefined) {", want: [/producer 2: produce\(\) refused \d of 8/] },
  { name: "a ring frame is not sent", row: "frames: a ring producer takes over from a live one", on: "plain", from: "transport.send(buf); // auto-transfers the ArrayBuffer", to: "", want: [READS_NOTHING] },
  ...["the producer replaced", "count 3 on the producer, 2 on the consumer", "the consumer opts out of shared memory"].map((row) => (
    { name: "a ring frame is not sent", row: "frames: " + row, on: "plain", from: "transport.send(buf); // auto-transfers the ArrayBuffer", to: "", want: [READS_NOTHING] }
  )),

  // frames: two consumers at once
  { name: "a detached frame is sent back", row: "frames: a second consumer, both stay", on: "plain", from: "if (display.byteLength !== 0) transport.send(display);", to: "transport.send(display);", want: [/stopped/, /detached/] },
  { name: "no hello at dispose()", row: "frames: a second consumer, the old one goes later", on: "plain", from: "if (ask) try {", to: "if (false) try {", want: [/stopped/] },
  { name: "lost buffers are not replaced", row: "frames: a second consumer, the old one went first", on: "plain", ...ASK_AGAIN, want: [/stopped/] },
  ...["the old one goes later", "both stay", "the old one went first"].map((order) => (
    { name: "no second offer", row: "frames: a second consumer, " + order, on: "isolated", ...OFFER_AGAIN, want: [/worker -> page: \d+ of 24 stopped/, /page -> worker: \d+ of 24 stopped/] }
  )),

  // mailbox
  { name: "HEAD is not stored", row: "mailbox: every record once and in order, push()", on: "isolated", from: "          Atomics.store(hv, 0, h);\n", to: "", want: [/record \d+ was due, 0 came$/] },
  { name: "one record is dropped", row: "mailbox: every record once and in order, push()", on: "plain", from: "transport.post(\"lw:mb:rec\", { id: id, gen: gen, v: v });", to: "if (v[0] !== 40) transport.post(\"lw:mb:rec\", { id: id, gen: gen, v: v });", want: [/record 40 was due, 41 came$/] },
  { name: "the last word is not copied", row: "mailbox: every record once and in order, push()", on: "isolated", from: "for (var k = 0; k < w; k++) pv[b + k] = src[off + k];", to: "for (var k = 0; k < w - 1; k++) pv[b + k] = src[off + k];", want: [/record \d+ is damaged$/] },
  { name: "the lane never shares", row: "mailbox: every record once and in order, push()", on: "isolated", from: "var share = mode !== \"transfer\" && canShare;", to: "var share = false;", want: [/the producer says transfer, not shared$/, /the consumer says transfer, not shared$/] },
  { name: "no wake-up", row: "mailbox: every record once and in order, push()", on: "isolated", from: "if (Atomics.load(i32, 72) !== 0) Atomics.notify(i32, 32, 1);", to: "", want: [/watch\(\): stopped at \d+ of 500, [1-9]\d* here and not delivered$/] },
  { name: "watch() always says no", row: "mailbox: every record once and in order, push()", on: "both", from: "if (dead || sealed || !canWait || typeof Atomics.waitAsync !== \"function\") return false;", to: "return false;", want: [/watch\(\) returned false, Atomics\.waitAsync is here$/] },
  { name: "pending is one too high", row: "mailbox: every record once and in order, push()", on: "plain", from: "if (gate !== 0) return f;", to: "if (gate !== 0) return f + 1;", want: [/all delivered, pending is 1 \/ 0$/] },
  { name: "a wrong slab length", row: "mailbox: every record once and in order, pushSlab()", on: "isolated", from: "pv[r + uw] = len;", to: "pv[r + uw] = len >> 1;", want: [/record 1 has length 0$/] },
  { name: "a wrong slab payload", row: "mailbox: every record once and in order, pushSlab()", on: "isolated", from: "sv[e + j] = src[off + j];", to: "sv[e + j] = src[off];", want: [/the payload of record 2 is damaged$/] },
  { name: "a wrong slab payload", row: "mailbox: every record once and in order, pushSlab()", on: "plain", from: "r[uw + j] = src[off + j];", to: "r[uw + j] = src[off];", want: [/the payload of record 2 is damaged$/] },
  { name: "terminate() does not end the producer", row: "mailbox: terminate() and spawn()", on: "both", from: "reg.set(id, function () { retire(false); });", to: "reg.set(id, function () {});", want: [/push\(\) returned [01] after terminate\(\), not RETIRED$/] },

  { name: "a frameChannel does not throw", row: "mode \"shared\" throws without isolation", on: "plain", from: "if (wanted === \"shared\" && !canShare) {", to: "if (false) {", want: [/frameChannel producer, in the \w+: did not throw$/, /frameChannel consumer, in the \w+: did not throw$/] },
  { name: "a mailbox does not throw", row: "mode \"shared\" throws without isolation", on: "plain", from: "if (mode === \"shared\" && !canShare) {", to: "if (false) {", want: [/mailbox produce, in the \w+: did not throw$/, /mailbox consume, in the \w+: did not throw$/] },

  { name: "mpmc() does not throw", row: "mode \"shared\" throws without isolation", on: "plain", from: "(mode === \"auto\" && !can)", to: "!can", want: [/^mpmc, in the page: did not throw$/] },
  { name: "mpmc() goes on until it needs the memory", row: "mode \"shared\" throws without isolation", on: "plain", from: "if (!can) {", to: "if (false) {", want: [/^mpmc, in the page: threw .*SharedArrayBuffer/] },

  // mpmc: a splice in run() or in the arguments of an end acts in both modes; else "isolated" is shared memory and "plain" the messages.
  { name: "a job is lost", row: "mpmc: every job once", on: "isolated", from: "if (!put(s)) {", to: "if (last !== 40 && !put(s)) {", want: [/the stream: stopped at \d+ of 500/] },
  { name: "a job is lost", row: "mpmc: every job once", on: "plain", from: "box[box.length] = d;", to: "if (d.t !== 40) box[box.length] = d;", want: [/the stream: stopped at \d+ of 500/] },
  { name: "a finished job runs twice", row: "mpmc: every job once", on: "both", ...FINISHED_TWICE, want: [/job \d+ ran 2 times, not 1 /, /dupes is [1-9]\d*, not 0$/] },
  { name: "the payload of the next slot", row: "mpmc: every job once", on: "isolated", from: "r = onJob(views[i], (t & mask) * PE + P0, lens[i], t);", to: "r = onJob(views[i], ((t + 1) & mask) * PE + P0, lens[i], t);", want: [/the payload of job \d+ is damaged/] },
  { name: "a wrong payload in the message", row: "mpmc: every job once", on: "plain", from: "p[k] = body[o + k];", to: "p[k] = body[o];", want: [/the payload of job \d+ is damaged$/] },
  { name: "a wrong length", row: "mpmc: every job once", on: "isolated", from: "h[TW + a + 1] = n;\n        Atomics.store(", to: "h[TW + a + 1] = n >> 1;\n        Atomics.store(", want: [/job \d+ came with length [0-2]$/] },
  { name: "\"auto\" never shares", row: "mpmc: every job once", on: "isolated", from: "(mode === \"auto\" && !can)", to: "mode === \"auto\"", want: [/^auto on the isolated page: mode is transfer, not shared$/] },
  { name: "\"transfer\" is not heard", row: "mpmc: every job once", on: "isolated", from: "if (mode === \"transfer\" || (mode", to: "if ((mode", want: [/^transfer on the isolated page: mode is shared, not transfer$/] },
  { name: "the wrong mode is told", row: "mpmc: every job once", on: "plain", from: "get mode() { return \"transfer\"; }", to: "get mode() { return \"shared\"; }", want: [/^auto on the plain page: mode is shared, not transfer$/] },
  { name: "no wake-up", row: "mpmc: every job once", on: "isolated", from: "if (Atomics.load(h, 96) !== 0) {", to: "if (false) {", want: [/three workers with 2 places: stopped at 0 of 6/] },
  { name: "a message starts no pass", row: "mpmc: every job once", on: "plain", from: "queue();\n    box[", to: "box[", want: [/three workers with 2 places: stopped at 0 of 6/] },
  { name: "watch() always says no", row: "mpmc: every job once", on: "both", from: "if (over || wake === \"manual\" ||", to: "if (true ||", want: [/watch\(\) returned false, Atomics\.waitAsync is here$/] },
  { name: "inflight is not heard", row: "mpmc: every job once", on: "both", from: "inflight = opt.inflight, wake", to: "inflight = cap, wake", want: [/three workers with inflight 2 have \d+,\d+,\d+ unfinished jobs$/] },
  { name: "a settled slot is free before the mark", row: "mpmc: every job once", on: "isolated", from: "if (inRing[s] === 1 && Atomics.load(i32, TW + s * SW) >= 0) waits[nheld++] = s;", to: "if (false) ;", want: [/6 jobs settled and not finished, held is 0$/] },
  { name: "later on, a settled slot is free before the mark", row: "mpmc: every job once", on: "isolated", from: "if (Atomics.load(i32, TW + s * SW) < 0) {", to: "if (last > 100 || Atomics.load(i32, TW + s * SW) < 0) {", want: [/a job changed under its worker, after its result and before done\(\)$/] },
  { name: "settle() does not free the slot", row: "mpmc: every job once", on: "plain", from: "pool[(first + npool) & low] = s; npool++;\n      return true;", to: "return true;", want: [/6 jobs settled and not finished, 0 more went in/] },
  { name: "FULL has another code", row: "mpmc: every job once", on: "both", hunks: [["if (nfree === 0 && reap() === 0) return 1;", "if (nfree === 0 && reap() === 0) return 3;"], ["if (npool === 0) return 1;", "if (npool === 0) return 3;"]], want: [/16 jobs went in, then push\(\) returned 3$/] },
  { name: "pending does not go down", row: "mpmc: every job once", on: "both", hunks: [["cur[s] = -1; npend--;", "cur[s] = -1;"], ["at[s] = 0; cur[s] = -1; count--;", "at[s] = 0; cur[s] = -1;"]], want: [/all settled, pending is 500, held 0$/] },

  { name: "the first drain() does not ask", row: "mpmc: an end driven by drain()", on: "both", from: "if (running) return 0;\n      if (xfer) want();", to: "if (running) return 0;", want: [/^\w+ on the \w+ page: 16 jobs, 2 places, none finishes: drain\(\) returned 0,0,0, not 0,2,0$/] },
  { name: "\"manual\" is not heard", row: "mpmc: an end driven by drain()", on: "both", from: "wake === \"manual\" || typeof", to: "typeof", want: [/wake "manual", and watch\(\) returned true$/] },
  { name: "drain() ends after one job", row: "mpmc: an end driven by drain()", on: "both", from: "if (s === 1) c++;", to: "if (s === 1) return 1;", want: [/none finishes: drain\(\) returned (?:1,1,0, not 2,0,0|0,1,1, not 0,2,0)$/] },
  { name: "inflight is not heard", row: "mpmc: an end driven by drain()", on: "both", from: "inflight = opt.inflight, wake", to: "inflight = cap, wake", want: [/none finishes: drain\(\) returned (?:16,0,0|0,16,0), not/] },
  { name: "a finished job runs twice", row: "mpmc: an end driven by drain()", on: "both", ...FINISHED_TWICE, want: [/job \d+ ran 2 times, not 1 /, /dupes is [1-9]\d*, not 0$/] },
  { name: "a done() is not told", row: "mpmc: an end driven by drain()", on: "plain", from: "      if (xfer) flush();\n    },", to: "    },", want: [/one job finished, the next drain\(\) returned 0, not 1$/] },
  { name: "unwatch() keeps the box", row: "mpmc: an end driven by drain()", on: "both", from: "else if (!wanting && box.length !== 0) back = box.shift();", to: "", want: [/after its unwatch\(\): stopped at 98 of 100/] },
  { name: "an end gets more than its places", row: "mpmc: an end driven by drain()", on: "plain", from: "|| m.out >= m.n ||", to: "|| m.out > m.n ||", want: [/beside a watching worker: stopped at 97 of 98 /] },

  { name: "terminate() does not tell the queue", row: "mpmc: terminate() and spawn()", on: "both", from: "if (this.__lwMq !== undefined) retireQueues(this.__lwMq);", to: "", want: [/round 1: after terminate\(\) workers is 2, not 1$/, /round 1: the dead worker had 2 jobs, reissued went up by 0$/] },
  { name: "workers counts the first handle only", row: "mpmc: terminate() and spawn()", on: "both", hunks: [[WORKERS + "ends.", WORKERS + "ends.slice(0, 1)."], [WORKERS + "joined.", WORKERS + "joined.slice(0, 1)."]], want: [/round 1: two workers attached, workers is 1$/] },
  { name: "a dead worker's jobs are counted, not issued", row: "mpmc: terminate() and spawn()", on: "isolated", from: LOST, to: "p.again++; continue;\n      " + LOST, want: [/round 1: after terminate\(\): stopped at 6 of 8/] },
  { name: "a dead worker's jobs are issued twice", row: "mpmc: terminate() and spawn()", on: "isolated", from: "p.again++;", to: "p.again++; if (p.line) p.line[p.n++] = s; else enter(s);", want: [/job \d+ ran 3 times, not 2 \(and 5 more\)$/, /dupes is 6, not 0$/] },
  { name: "a dead worker's jobs are issued, not counted", row: "mpmc: terminate() and spawn()", on: "isolated", from: "p.again++;", to: "", want: [/round 1: the dead worker had 2 jobs, reissued went up by 0$/] },
  { name: "a living worker's jobs are issued again too", row: "mpmc: terminate() and spawn()", on: "isolated", from: "alive.has(w)) {", to: "alive.has(w) && false) {", want: [/round 1: the dead worker had 2 jobs, reissued went up by 4$/] },
  { name: "by messages, a dead worker's jobs are counted, not issued", row: "mpmc: terminate() and spawn()", on: "both", from: WAITS_AGAIN + "\n      reissued++;", to: "reissued++;", want: [/^\w+ on the \w+ page: round 1: after terminate\(\): stopped at 6 of 8/] },
  { name: "by messages, a dead worker's jobs are issued, not counted", row: "mpmc: terminate() and spawn()", on: "both", from: WAITS_AGAIN + "\n      reissued++;", to: WAITS_AGAIN, want: [/round 1: the dead worker had 2 jobs, reissued went up by 0$/] },
  { name: "by messages, a living worker's jobs are issued again too", row: "mpmc: terminate() and spawn()", on: "both", from: "if (cur[s] === -1 || head[s * SW] !== w) continue;", to: "if (cur[s] === -1 || head[s * SW] === 0) continue;", want: [/round 1: the dead worker had 2 jobs, reissued went up by 4$/] },
  { name: "a finished job runs twice", row: "mpmc: terminate() and spawn()", on: "both", ...FINISHED_TWICE, want: [/job \d+ ran \d times, not \d /, /dupes is [1-9]\d*, not 0$/] },
  { name: "the dead worker stays in the handle", row: "mpmc: terminate() and spawn()", on: "both", hunks: [["unreg(e);\n      hush(e, []);", "hush(e, []);"], ["strike(e);\n      hush(e, []);", "hush(e, []);"]], want: [/^the row threw: .*join\(\).* this handle/] },

  // The old memory goes on as the new one, made fresh in place, its STATE too: with the seal left in it the dead worker would stop by itself.
  // Not in Firefox: its dead worker mostly runs no more, so nothing takes the wrong jobs. There only the control below shows that the row looks.
  { name: "a recovery uses the old memory again", row: "mpmc: a dead worker's late writes", on: "isolated", browsers: ["chromium"], hunks: [
    ["const b = new SharedArrayBuffer(G.bytes), h", "const b = gen === 0 ? new SharedArrayBuffer(G.bytes) : sab, h"],
    ["for (let p = 0; p < cap; p++) h[160 + 2 * p] = p;", "if (gen === 0) for (let p = 0; p < cap; p++) h[160 + 2 * p] = p;"],
    ["gen = f.gen; sab = f.sab;", "for (let i = f.i32[32]; i < cap; i++) f.i32[160 + 2 * i] = i;\n    f.i32[0] = 0; f.i32[128] = 0; gen = f.gen; sab = f.sab;"]
  ], want: [/round \d: \d+ of 500 jobs pushed after terminate\(\) ran on the dead worker$/] },
  { name: "a dead worker's jobs are counted, not issued", row: "mpmc: a dead worker's late writes", on: "isolated", from: LOST, to: "p.again++; continue;\n      " + LOST, want: [/round 1: after terminate\(\): stopped at 500 of 508/] },

  { name: "the use counter does not wrap", row: "mpmc: a ticket value comes back", on: "isolated", from: "use[s] = (use[s] + 1) & useMask;", to: "use[s] = use[s] + 1;", want: [/^use 16384 of the last slot: the ticket is 1073807359, not 65535, and not below 2\^30$/] },
  { name: "the use counter does not wrap", row: "mpmc: a ticket value comes back", on: "plain", from: "uses[s] = (uses[s] + 1) & lastUse;", to: "uses[s] = uses[s] + 1;", want: [/^use 16384 of the last slot: the ticket is 1073807359, not 65535, and not below 2\^30$/] },
  { name: "settle() takes any ticket of the slot", row: "mpmc: a ticket value comes back", on: "isolated", from: "if (cur[s] !== ticket) { dupes++; return false; }", to: "if (cur[s] === -1) { dupes++; return false; }", want: [/^use 1 of the last slot: settle\(\) took the ticket of use 0$/] },
  { name: "settle() takes any ticket of the slot", row: "mpmc: a ticket value comes back", on: "plain", from: "if (cur[s] !== t || t < 0) { dupes++; return false; }", to: "if (cur[s] === -1 || t < 0) { dupes++; return false; }", want: [/^use 1 of the last slot: settle\(\) took the ticket of use 0$/] },
  { name: "a second settle() is true", row: "mpmc: a ticket value comes back", on: "both", hunks: [["if (cur[s] !== ticket) { dupes++; return false; }", "if (cur[s] !== ticket) { dupes++; return true; }"], ["if (cur[s] !== t || t < 0) { dupes++; return false; }", "if (cur[s] !== t || t < 0) { dupes++; return true; }"]], want: [/^use 0 of the last slot: settle\(\) twice returned true, true, and dupes is 1, not 1$/] },
  { name: "a second settle() is not counted", row: "mpmc: a ticket value comes back", on: "both", hunks: [["if (cur[s] !== ticket) { dupes++; return false; }", "if (cur[s] !== ticket) return false;"], ["if (cur[s] !== t || t < 0) { dupes++; return false; }", "if (cur[s] !== t || t < 0) return false;"]], want: [/^use 0 of the last slot: settle\(\) twice returned true, false, and dupes is 0, not 1$/] },

  // canvas: each splice puts back the code the row's defect came from, but for "resume() sets no new loop start": that one is for the check "is above 0"
  { name: "rAF's time is taken as it is", row: "canvas: no frame() delta is below 0", on: "both", from: "var dt = t > loopLast ? t - loopLast : 0;", to: "var dt = t - loopLast;", want: [/ is below 0 in [1-9]\d* of \d+, lowest -/] },
  { name: "resume() sets no new loop start", row: "canvas: no frame() delta is below 0", on: "both", from: "    loopLast = now();\n", to: "", want: [/^the first delta after resume\(\), .* is above 0 in [1-9]\d* of \d+, highest /] },
  { name: "a walk ends at a removal", row: "canvas: a listener that removes itself does not hide the next one", on: "both", from: "    var g = ++gen;\n    set.forEach(function (e) {\n      if (e.g < g || e.a === g) {", to: "    var g = ++gen, n0 = set.size;\n    set.forEach(function (e) {\n      if ((e.g < g || e.a === g) && set.size === n0) {", want: [/^on(?:Resize|Visibility): the log is \|A(?:\|B)*, not /] },
  { name: "a new control starts visible", row: "canvas: a control made in a hidden tab starts hidden", on: "both", from: "visible = kept.visible !== false,", to: "visible = true,", want: [/reads visible true$/, /loop ticked [1-9]\d* times in 20 timer steps/] },
  { name: "the canvas message says nothing of the tab", row: "canvas: ctl.visible in the callback of a canvas adopted in a hidden tab", on: "both", from: ", visible: !(doc && doc.hidden) }, [off]);", to: " }, [off]);", want: [/^canvas 1: inside the callback ctl\.visible is true/, /^canvas 2: inside the callback ctl\.visible is true/] },
  { name: "frame() keeps the old loop's frame", row: "canvas: a new frame() drops the old loop's pending frame", on: "both", from: "      pauseLoop();   // the old loop's pending frame\n", to: "", want: [/replaced a 100 s one ticked 0 times/, /replaced a running rAF loop ticked [1-9]\d* times/] },
  { name: "a listener goes to no callback's list", row: "canvas: a listener one control's callback puts on another is dropped at its next canvas", on: "both", from: "if (kept.cur) kept.cur.push(off); ", to: "", want: [/^the callback's listener on the other control, after 3 canvases: /] },
  { name: "the callback's promise is dropped", row: "canvas: an async callback's error reaches h.on(\"error\")", on: "both", from: "if (r instanceof Promise && r.then === Promise.prototype.then) r.then(", to: "if (false) r.then(", want: [/^before: h\.on\("error"\) got \[\]/, /^after: h\.on\("error"\) got \[\]/, /^late: h\.on\("error"\) got \[\]/] },
  { name: "a dead control starts a loop", row: "canvas: frame() after dispose() starts nothing", on: "both", from: "if (dead) return function () {};   // disposed: starts nothing", to: "", want: [/^a loop started after dispose\(\) ticked /] },
  { name: "destroy() marks the handle dead last", row: "canvas: teardown when removeEventListener throws", on: "both", from: "this._dead = true;   // first: a throw out of terminate() still leaves the handle dead\n    try { this.terminate(); } finally {", to: "this.terminate(); this._dead = true; {", want: [/^destroy\(\) with a throwing removeEventListener .*: destroyed false/] },
  { name: "a throw of the old adoption leaves the new one unwired", row: "canvas: teardown when removeEventListener throws", on: "both", from: "try { if (old && old.end) old.end(); } finally {   // old one first", to: "if (old && old.end) old.end(); {   // old one first", want: [/^a second adoptCanvas\(\) whose old adoption threw at its end: its canvas got 0 visibility messages$/] }
];

/** The engine text with the control's splice, or null: a `from` is not there exactly once. */
export function splice(engine, c) {
  let text = engine;
  for (const [from, to] of c.hunks || [[c.from, c.to]]) {
    const at = text.indexOf(from);
    if (at < 0 || text.indexOf(from, at + 1) >= 0) return null;
    text = text.slice(0, at) + to + text.slice(at + from.length);
  }
  return text;
}

/** "" = the row failed, and only as it should; else what is wrong with the control. */
export function judge(c, problems) {
  if (problems.length === 0) return "the row passes on this engine, so it does not check this";
  const other = problems.find((p) => !c.want.some((w) => w.test(p))), missing = c.want.find((w) => !problems.some((p) => w.test(p)));
  if (other !== undefined) return "failed for another reason: " + other;
  if (missing !== undefined) return "no problem matches " + missing + "; first: " + problems[0];
  return "";
}
