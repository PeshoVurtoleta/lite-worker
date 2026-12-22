// controls.mjs -- at least one spliced engine for each row of rows.mjs on each page: the row must fail on it, for that reason only.
// Not every check inside a row has one.
//
// { name, row, on, from, to, want }: `from` occurs exactly once in Worker.js, or the source has drifted and the run fails.
// want: a list of patterns. Every problem of the row matches one of them, and every pattern is matched.
// The page and the worker run the same text, so a splice acts on both sides.

const READS_NOTHING = /: (?:produce\(\) refused \d of 8; )?wrote \d+, read nothing$/, STALE = /: wrote \d+, read \d+,-\d+$/;
const REFUSED = /produce\(\) refused \d of 8; wrote \d+, read/;
const ASK_AGAIN = { from: "        if (known === count) return;\n        mark =", to: "        return;\n        mark =" };
const OFFER_AGAIN = { from: "        transport.post(\"lw:fc:sab\", meta);\n      });", to: "      });" };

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

/** The engine text with the control's splice, or null: `from` is not there exactly once. */
export function splice(engine, c) {
  const at = engine.indexOf(c.from);
  if (at < 0 || engine.indexOf(c.from, at + 1) >= 0) return null;
  return engine.slice(0, at) + c.to + engine.slice(at + c.from.length);
}

/** "" = the row failed, and only as it should; else what is wrong with the control. */
export function judge(c, problems) {
  if (problems.length === 0) return "the row passes on this engine, so it does not check this";
  const other = problems.find((p) => !c.want.some((w) => w.test(p))), missing = c.want.find((w) => !problems.some((p) => w.test(p)));
  if (other !== undefined) return "failed for another reason: " + other;
  if (missing !== undefined) return "no problem matches " + missing + "; first: " + problems[0];
  return "";
}
