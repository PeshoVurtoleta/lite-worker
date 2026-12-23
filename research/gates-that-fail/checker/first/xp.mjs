import { Worker, isMainThread, workerData, MessageChannel, receiveMessageOnPort } from "node:worker_threads";
import { readFileSync, writeFileSync, mkdtempSync } from "node:fs";
import { tmpdir } from "node:os"; import { join } from "node:path"; import { pathToFileURL } from "node:url";
const R = globalThis.Atomics;
const GRANT = 0, PARK = 2, INBOX = 4, LANE = 6, CAP = 7, NCODE = 8, NLOG = 9, ERR = 10, CODES = 32, LOG = 256;
const INOP = 1, IDLE = 2, STEP = 1, RUN = 100, DELIVER = 2, RESET = 3, QUIT = 4;
if (!isMainThread) {
  const { t, ctl: sab, port, file } = workerData, ctl = new Int32Array(sab);
  let cmd = 0, live = false;
  const park = k => {
    R.store(ctl, PARK + t, k); R.notify(ctl, PARK + t);
    for (let s = 0; s < 4000 && R.load(ctl, GRANT + t) === 0; s++);
    while (R.load(ctl, GRANT + t) === 0) R.wait(ctl, GRANT + t, 0);
    cmd = R.load(ctl, GRANT + t); R.store(ctl, GRANT + t, 0);
  };
  const pt = () => { if (live) park(INOP); };
  globalThis.__A = {
    load: (a, i) => { pt(); return R.load(a, i); },
    store: (a, i, v) => { pt(); const r = R.store(a, i, v); pt(); return r; },
    notify: (a, i, n) => { pt(); return R.notify(a, i, n); },
    add: (a, i, v) => { pt(); const r = R.add(a, i, v); pt(); return r; },
  };
  const { mailbox } = await import(file);
  let subs, tr, ends, cur, id, next;
  const reset = () => {
    while (receiveMessageOnPort(port)); R.store(ctl, INBOX + t, 0);
    subs = new Map(); ends = []; cur = null; id = ctl[LANE]; next = 1;
    tr = { post: (k, d) => { pt(); port.postMessage({ k, d }); R.add(ctl, INBOX + 1 - t, 1); },
      on: (k, f) => { if (!subs.has(k)) subs.set(k, new Set()); const s = subs.get(k); s.add(f); return () => s.delete(f); },
      send() {}, onRaw() { return () => {}; } };
    globalThis.__seal = null;
  };
  const buf = new Int32Array(2), lay = () => ({ type: "i32", words: 2, capacity: ctl[CAP] });
  const ops = t === 0 ? {
    1: () => { cur = mailbox(tr, lay(), { role: "producer", id, mode: "auto" }); },
    2: () => { const v = next++; buf[0] = v; buf[1] = v ^ 0x5a5a; const c = cur.push(buf, 0); const n = ctl[NCODE]++; ctl[CODES + 2 * n] = v; ctl[CODES + 2 * n + 1] = c; },
    3: () => cur.dispose(),
  } : {
    1: () => { cur = mailbox(tr, lay(), { role: "consumer", id, mode: "auto", onRecord: (v, o) => { const x = v[o]; ctl[LOG + ctl[NLOG]++] = v[o + 1] === (x ^ 0x5a5a) ? x : -1000 - x; } }); },
    2: () => cur.drain(), 3: () => cur.dispose(), 4: () => globalThis.__seal(),
  };
  for (;;) {
    live = false; park(IDLE); const c = cmd;
    if (c === QUIT) break;
    if (c === RESET) { reset(); continue; }
    live = true;
    try {
      if (c === DELIVER) { const m = receiveMessageOnPort(port); R.sub(ctl, INBOX + t, 1); if (!m) throw new Error("no message"); for (const f of [...(subs.get(m.message.k) || [])]) f(m.message.d); }
      else ops[c - RUN]();
    } catch (e) { ctl[ERR] = 1; live = false; process._rawDebug(String(e && e.stack)); }
  }
  process.exit(0);
} else {
  const base = new URL("./", import.meta.url), build = process.argv[2], mut = process.argv[3] || "none", only = process.argv[4], PB = +(process.argv[5] || 2), MAX = +(process.argv[6] || 300000);
  let s = readFileSync(new URL(build, base), "utf8");
  const rep = (a, b) => { if (s.split(a).length !== 2) throw new Error("anchor x" + (s.split(a).length - 1) + ": " + a); s = s.replace(a, () => b); };
  const copy = "        for (var k = 0; k < w; k++) pv[b + k] = src[off + k];\n", pub = "        Atomics.store(i32, 32, (t + 1) | 0);\n";
  const del = "          onRecord(v, (h & mask) * w);\n          h = (h + 1) | 0;\n          Atomics.store(hv, 0, h);\n";
  const a32 = "      hc[32] = Atomics.load(i32, 32);\n", a33 = "      hc[33] = Atomics.load(i32, 33);\n";
  if (mut === "publishFirst") rep(copy + pub, pub + copy);
  else if (mut === "headFirst") rep(del, "          h = (h + 1) | 0;\n          Atomics.store(hv, 0, h);\n          onRecord(v, ((h - 1) & mask) * w);\n");
  else if (mut === "noFbn") rep("          Atomics.store(i32, 33, fbn);", "          ;");
  else if (mut === "sealFbnFirst") rep(a32 + a33, a33 + a32);
  else if (mut !== "none") throw new Error("mutant?");
  rep("  function seal() {\n", "  globalThis.__seal = seal;\n  function seal() {\n");
  const dir = mkdtempSync(join(tmpdir(), "lwxp-")), file = join(dir, "m.mjs");
  writeFileSync(file, "const Atomics = globalThis.__A;\n" + s);
  const sab = new SharedArrayBuffer(4096), ctl = new Int32Array(sab), ch = new MessageChannel();
  const ws = [ch.port1, ch.port2].map((port, t) => new Worker(new URL(import.meta.url), { workerData: { t, ctl: sab, port, file: pathToFileURL(file).href }, transferList: [port] }));
  ws.forEach(w => w.on("error", e => { console.log(e); process.exit(3); }));
  const parked = t => { for (let k = 0; k < 4000; k++) { const p = R.load(ctl, PARK + t); if (p) return p; } for (;;) { const p = R.load(ctl, PARK + t); if (p) return p; if (R.wait(ctl, PARK + t, 0, 5000) === "timed-out") throw new Error("stuck thread " + t); } };
  while (!R.load(ctl, PARK) || !R.load(ctl, PARK + 1)) await new Promise(r => setTimeout(r, 5));
  const go = (t, c) => { R.store(ctl, PARK + t, 0); R.store(ctl, GRANT + t, c); R.notify(ctl, GRANT + t); return parked(t); };
  const full = (t, c) => { let p = go(t, c); while (p === INOP) p = go(t, STEP); };
  const flush = () => { while (ctl[INBOX] + ctl[INBOX + 1] > 0) for (const t of [0, 1]) while (R.load(ctl, INBOX + t) > 0) full(t, DELIVER); };
  const M = 1, P = 2, X = 3, S = 4, D = 2;
  const att = () => { full(0, RUN + M); full(1, RUN + M); flush(); full(1, RUN + D); flush(); };
  const both = () => { full(0, RUN + M); full(1, RUN + M); };
  const scen = {
    steady2:  { cap: 2, setup: att, p: [P, P, P, P], c: [D, D, D], live: true },
    steady1:  { cap: 1, setup: att, p: [P, P, P], c: [D, D, D], live: true },
    handover: { cap: 2, setup: both, p: [P, P, P], c: [D, D], live: true },
    replace:  { cap: 2, setup: att, p: [P, P, X, M, P], c: [D, D], live: true },
    consEnds: { cap: 2, setup: att, p: [P, P, P], c: [D, X], live: false },
    seal:     { cap: 2, setup: both, p: [P, P, P], c: [D, S, D], live: false },
  };
  let lane = 0, rc = 0;
  console.log(new Date().toISOString(), process.version, build, "mutant", mut, "preemptions <=", PB);
  for (const name of Object.keys(scen)) {
    if (only && only !== "all" && only !== name) continue;
    const sc = scen[name]; let st = [], runs = 0, steps = 0, bad = 0, first = "", t0 = Date.now(), capped = false;
    for (;;) {
      ctl[LANE] = ++lane; ctl[CAP] = sc.cap; ctl[NCODE] = 0; ctl[NLOG] = 0; ctl[ERR] = 0;
      go(0, RESET); go(1, RESET); sc.setup(); if (ctl[ERR]) throw new Error("setup failed");
      const at = [IDLE, IDLE], pc = [0, 0], scr = [sc.p, sc.c]; let last = 0, pre = 0, d = 0, trace = "";
      for (;;) {
        const en = [];
        for (const t of [last, 1 - last]) {
          if (at[t] === INOP) { en.push([t, STEP]); if (t === last && pre >= PB) break; }
          else { if (pc[t] < scr[t].length) en.push([t, RUN + scr[t][pc[t]]]); if (ctl[INBOX + t] > 0) en.push([t, DELIVER]); }
        }
        if (!en.length) break;
        if (d === st.length) st.push({ n: en.length, i: 0 }); else if (st[d].n !== en.length) throw new Error("nondeterministic replay");
        const [t, c] = en[st[d].i]; d++;
        if (t !== last && at[last] === INOP) pre++;
        if (c >= RUN) pc[t]++;
        trace += "PC"[t] + (c === STEP ? "." : c === DELIVER ? "m" : c - RUN) + " ";
        at[t] = go(t, c); last = t; steps++;
      }
      flush(); for (let k = 0; k < 3; k++) { full(1, RUN + D); flush(); }
      if (sc.live) { full(0, RUN + P); flush(); for (let k = 0; k < 3; k++) { full(1, RUN + D); flush(); } }
      const acc = [], codes = []; for (let k = 0; k < ctl[NCODE]; k++) { codes.push(ctl[CODES + 2 * k + 1]); if (codes[k] === 0) acc.push(ctl[CODES + 2 * k]); }
      const log = Array.from(ctl.subarray(LOG, LOG + ctl[NLOG]));
      let why = ctl[ERR] ? "threw" : "";
      if (!why && (log.length > acc.length || log.some((v, k) => v !== acc[k]))) why = "not a prefix";
      if (!why && sc.live && log.length !== acc.length) why = "lost";
      if (!why && sc.live && codes[codes.length - 1] !== 0) why = "stuck"; if (why === "threw" && bad > 20) { console.log("too many throws"); process.exit(4); }
      runs++; if (why) { bad++; if (!first) first = `${why}: codes ${codes} got ${log} | ${trace}`; }
      while (st.length && st[st.length - 1].i + 1 >= st[st.length - 1].n) st.pop();
      if (!st.length) break; st[st.length - 1].i++;
      if (runs >= MAX) { capped = true; break; }
    }
    console.log(name.padEnd(9), "schedules", runs, capped ? "CAPPED" : "exhausted", "steps", steps, "bad", bad, ((Date.now() - t0) / 1000).toFixed(1) + "s", first);
    if (bad) rc = 1;
  }
  go; process.exit(rc);
}
