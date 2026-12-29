// test/parity.test.js -- the MP tier's deterministic part under `npm test`.
//
// Runs mpTier's (a)-(d) (frozen sha pin, golden checks, trace(frozen) and
// trace(live) twice vs the 1.4.0 golden, the dropped++ control) plus one
// spliced control per ported B0x mutant (parity-trace.mjs CONTROLS), each
// asserting its exact first-diff path. Every control splices the FROZEN text,
// so B1+ edits to Worker.js cannot move its anchor. Retention (e) stays in
// test/torture.mjs: it needs --expose-gc and fails closed without it.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { pathToFileURL } from "node:url";
import { dirname, join } from "node:path";
import {
  FROZEN_PATH, FROZEN_SHA256, ALLOWED_NEW, CONTROLS,
  trace, firstDiff, allowNew, dropTransferHello, splice, importText, mutantSource, loadGolden,
} from "./torture/parity-trace.mjs";

// Every test is bounded: a mutant that leaves a call pending forever must fail,
// not hang the runner.
const T = { timeout: 30000 };

const frozenBytes = readFileSync(FROZEN_PATH);
const frozenText = frozenBytes.toString("utf8");
const FROZEN_URL = pathToFileURL(FROZEN_PATH).href;
const sha = createHash("sha256").update(frozenBytes).digest("hex");

async function golden() {
  const frozen = await import(FROZEN_URL);
  return loadGolden(sha, frozen.VERSION);
}

test("MP (a): frozen copy matches the pinned sha256 and the golden", T, async () => {
  assert.equal(sha, FROZEN_SHA256);
  const g = await golden();
  assert.equal(g.frozenSha256, FROZEN_SHA256);
});

test("MP (b)+(c): trace(frozen) and trace(live) x2 equal the 1.4.0 golden", T, async () => {
  const g = (await golden()).trace;
  const Worker0 = globalThis.Worker;
  assert.equal(firstDiff(await trace(await import(FROZEN_URL)), g, "trace"), null);
  const live = await import("../Worker.js");
  for (let run = 1; run <= 2; run++) {
    assert.equal(firstDiff(dropTransferHello(allowNew(await trace(live), g)), g, "trace"), null, "live run " + run);
  }
  assert.equal(globalThis.Worker, Worker0, "the recording Worker was uninstalled");
});

test("MP (d): dropped++ control diverges at a dropped path; anchor guard fails closed", T, async () => {
  const g = (await golden()).trace;
  assert.throws(() => mutantSource(frozenText.split("dropped++;").join("")), /source drifted/);
  assert.throws(() => mutantSource(frozenText + "\n// dropped++;\n"), /source drifted/);
  const d = firstDiff(await trace(await importText(mutantSource(frozenText))), g, "trace");
  assert.ok(d, "control decorative: the mutant traced equal to the golden");
  assert.equal(d.path, "trace.fc.transfer.f32.latest.after.dropped");
});

for (const c of CONTROLS) {
  test("MP control " + c.id + ": the spliced mutant diverges at " + c.path, T, async () => {
    const g = (await golden()).trace;
    const doubled = frozenText + "\n// " + c.anchor + "\n";
    assert.throws(() => splice(doubled, c.anchor, c.to), /source drifted/);
    const mut = await importText(splice(frozenText, c.anchor, c.to));
    const d = firstDiff(allowNew(await trace(mut), g, Object.freeze([])), g, "trace");
    assert.ok(d, "control decorative: the " + c.id + " mutant traced equal to the golden");
    assert.equal(d.path, c.path, "first diff " + JSON.stringify(d));
  });
}

test("MP ALLOWED_NEW: frozen ['mailbox', 'mpmc']; allowNew guards, filters, rejects stale entries", T, async () => {
  const g = (await golden()).trace;
  assert.ok(Array.isArray(ALLOWED_NEW) && Object.isFrozen(ALLOWED_NEW));
  assert.deepEqual([...ALLOWED_NEW], ["mailbox", "mpmc"], "B1 allows mailbox, M5 mpmc, nothing else");
  const clone = () => JSON.parse(JSON.stringify(g));
  assert.throws(() => allowNew(clone(), g, ["mailbox"]), /not a frozen array/);
  const arrayLike = Object.freeze({ 0: "mailbox", length: 1 });
  assert.throws(() => allowNew(clone(), g, arrayLike), /not a frozen array/);
  assert.throws(() => allowNew(clone(), g, Object.freeze([1])), /not a string/);
  assert.throws(() => allowNew(clone(), g, Object.freeze(["post"])), /already in the golden/);
  assert.throws(() => allowNew(clone(), g), /on no live surface/);
  assert.equal(firstDiff(allowNew(clone(), g, Object.freeze([])), g, "trace"), null);
  const t = clone();
  t.handle.ctxKeys.splice(2, 0, ["mailbox", "function"]);
  assert.throws(() => allowNew(JSON.parse(JSON.stringify(t)), g), /'mpmc' is on no live surface/);
  t.exports.push(["mpmc", "function"]);
  const unlisted = firstDiff(allowNew(JSON.parse(JSON.stringify(t)), g, Object.freeze([])), g, "trace");
  assert.equal(unlisted.path, "trace.exports.length");
  const ctxOnly = firstDiff(allowNew(JSON.parse(JSON.stringify(t)), g, Object.freeze(["mpmc"])), g, "trace");
  assert.equal(ctxOnly.path, "trace.handle.ctxKeys[2][0]");
  assert.equal(firstDiff(allowNew(JSON.parse(JSON.stringify(t)), g), g, "trace"), null);
  const bad = clone();
  bad.handle.ctxKeys.splice(2, 0, ["mailbox", "object"]);
  assert.throws(() => allowNew(bad, g), /not a function/);
  const badExport = JSON.parse(JSON.stringify(t));
  badExport.exports[badExport.exports.length - 1][1] = "object";
  assert.throws(() => allowNew(badExport, g), /'mpmc' is not a function/);
});

// Five texts of Worker.js that are older than mpmc() change only on purpose: each is serialized into every worker or runs both
// ends of a shipped channel. The golden holds their sums and says how each text is cut: the sums are those of 1.6.1, but for a
// text with a `note` there, which was cut again. (Paths by node:path: harness.mjs replaces the global URL.)
const BASE = JSON.parse(readFileSync(join(dirname(FROZEN_PATH), "..", "golden", "mpmc-base.json"), "utf8"));
const OLD_TEXTS = ["makeFrameChannel", "makeCanvasControl", "makeMailbox", "defineMailboxCodes", "WORKER_RUNTIME"];
function cutText(src, name) {
  const c = BASE.texts[name], at = src.indexOf("\n" + c.start) + 1;
  assert.ok(at > 0 && src.indexOf("\n" + c.start, at) === -1, name + ": not exactly one line starts with " + c.start);
  const to = src.indexOf(c.end, at);
  assert.ok(to > at, name + ": no end found");
  return src.slice(at, to + c.end.length - 1);
}
const sumOf = (text) => createHash("sha256").update(text).digest("hex");
const changedTexts = (src) => OLD_TEXTS.filter((n) => sumOf(cutText(src, n)) !== BASE.texts[n].sha256);

test("MQ-0. the five older texts of Worker.js have the sums of the golden; a one-character change in any of them is seen", T, () => {
  const live = readFileSync(join(dirname(FROZEN_PATH), "..", "..", "..", "Worker.js"), "utf8");
  assert.deepEqual(Object.keys(BASE.texts).sort(), OLD_TEXTS.slice().sort());
  assert.deepEqual(changedTexts(live), [], "changed against test/torture/golden/mpmc-base.json (" + BASE.commit +
    ", " + BASE.release + ", or a later text where it has a note). If the change was made on purpose, cut that text again in the same commit");
  for (const n of OLD_TEXTS) {
    const text = cutText(live, n);
    assert.equal(Buffer.byteLength(text), BASE.texts[n].bytes, n);
    // The cut is the whole text, not a part of it: it parses.
    assert.doesNotThrow(() => new Function(text), n);
    // Controls: a character changed in the middle, and the last one before the end mark.
    const at = live.indexOf(text);
    for (const off of [text.length >> 1, text.length - BASE.texts[n].end.length]) {
      const i = at + off, bad = live.slice(0, i) + (live[i] === "~" ? "^" : "~") + live.slice(i + 1);
      assert.deepEqual(changedTexts(bad), [n], "control: the change in " + n + " at " + off);
    }
  }
});

// U2 (A-2): the removal of the one new hello. Its control: it throws unless it finds exactly one message.
test("U2-p. parity: dropTransferHello removes exactly the one hello before the fc transfer call; 0 or 2 of them throw", T, async () => {
  const g = (await golden()).trace;
  const clone = () => JSON.parse(JSON.stringify(g));
  const hello = { dir: "m>w", data: { t: "lw:fc:hello", i: 0, d: null }, transfer: 0 };
  const at = clone().handle.messages.findIndex((m) => m.data.t === "fc" && JSON.stringify(m.data.d).includes('"mode":"transfer"'));
  assert.ok(at > 0, "the golden has an fc transfer call");
  // The golden (no hello before it, like 1.4.0 / the frozen base) must throw: the removal is not decorative.
  assert.throws(() => dropTransferHello(clone()), /found 0 hello messages.*expected exactly 1/);
  // One inserted hello is removed and the trace equals the golden again; length + 1 before, equal after.
  const one = clone(); one.handle.messages.splice(at, 0, hello);
  assert.equal(one.handle.messages.length, g.handle.messages.length + 1);
  assert.equal(firstDiff(dropTransferHello(one), g, "trace"), null);
  // Two of them throw.
  const two = clone(); two.handle.messages.splice(at, 0, hello);
  const at2 = two.handle.messages.findIndex((m, i) => i > at + 1 && m.data.t === "fc" && JSON.stringify(m.data.d).includes('"mode":"auto"'));
  two.handle.messages.splice(at2, 0, hello);
  two.handle.messages[at2 + 1].data.d.mode = "transfer"; // a second fc transfer call right after a hello
  assert.throws(() => dropTransferHello(two), /found 2 hello messages/);
  // A hello before the auto call (the golden's own) is never removed: the match is the transfer call's data.
  const own = clone();
  assert.equal(own.handle.messages.filter((m) => m.data.t === "lw:fc:hello").length, 1);
  assert.throws(() => dropTransferHello(own), /found 0/);
  assert.equal(own.handle.messages.filter((m) => m.data.t === "lw:fc:hello").length, 1);
});
