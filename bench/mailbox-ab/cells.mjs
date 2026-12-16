// The cells, the fixed settings, the burn table and the order of the arms. No imports, loads in a browser as it is.
// What they mean and why: .handoff/lanes-w7/X/PREREG.md (the binding text), README.md here for users.

export const T_MS = 300;                  // how long the producer sends
export const SMOKE_MS = 60;
export const ROUNDS = 7;                  // per full run, Node
export const BROWSER_ROUNDS = 5;
export const BURST = 1024;                // records per turn of the event loop, at most
export const BYTE_CAP = 1073741824;       // 1 GiB of payload: where an unbounded arm stops
export const PACE_MS = 4;                 // FR: the loops' timer
export const PACE_RECORDS = 1000;         // FR: records that become due every PACE_MS
export const WARMUP = 0.2;                // share of the delivered records left out of the rate
export const SETTLE_MS = 20;              // delivered must be unchanged this long after the end
export const KEPT_MS = 50;                // FR: a record counts as in time up to go + T + this (PREREG C10)
export const STUCK_MS = 50;               // a bounded flat-out arm with no stamp for longer than this before go + T is "stuck" (PREREG C19),
export const STUCK_SHARE = 0.5;           // or for more than this share of T, where that is shorter: T under 100 ms
export const STALL_MS = 30000;            // no progress for this long is a timeout
export const ALLOC_FLOOR = 524288;        // 0.5 MB: a smaller difference is below what V8's counter can see

export const DIRS = ["mw", "wm"];         // main -> worker, worker -> main
export const DIR_NAME = { mw: "main -> worker", wm: "worker -> main" };

// n:     elements in a record, all of them written and sent
// step:  the consumer reads every step-th of them: 1 = all, 16 = one per 64 bytes, the "-light" cells (PREREG C16)
// grain: one clock stamp per this many records
// burn:  iterations every arm's consumer burns per record (cell SC: 1750 is about 2 us on the host of PREREG)
// recordCap: an unbounded arm also stops after this many records (PREREG C5); 0 = only BYTE_CAP stops it
// browser: the page runs this cell too
function fixed(id, type, capacity, load, burn, browser, recordCap = 0) {
  return { id, type, capacity, words: 4, slotWords: 0, n: 4, step: 1, load, grain: 256, burn, browser, recordCap };
}
function slab(id, capacity, slotWords, n, browser, step = 1) {
  return { id, type: "i32", capacity, words: 0, slotWords, n, step, load: "flat", grain: 16, burn: 0, browser, recordCap: 0 };
}

export const CELLS = [
  fixed("F1", "i32", 1024, "flat", 0, true),
  fixed("F2", "f64", 1024, "flat", 0, true),
  slab("S64-4K-8", 64, 1024, 8, false),
  slab("S64-4K-full", 64, 1024, 1024, true),
  slab("S64-4K-full-light", 64, 1024, 1024, true, 16),
  slab("S64-16K-8", 64, 4096, 8, false),
  slab("S64-16K-full", 64, 4096, 4096, true),
  slab("S64-16K-full-light", 64, 4096, 4096, true, 16),
  slab("S1024-4K-8", 1024, 1024, 8, false),
  slab("S1024-4K-full", 1024, 1024, 1024, false),
  slab("S1024-4K-full-light", 1024, 1024, 1024, false, 16),
  slab("S1024-16K-8", 1024, 4096, 8, false),
  slab("S1024-16K-full", 1024, 4096, 4096, false),
  slab("S1024-16K-full-light", 1024, 4096, 4096, false, 16),
  fixed("SC", "i32", 1024, "flat", 1750, true, 1048576),
  fixed("FR", "i32", 16384, "paced", 0, true)
];

// The slow control: iterations per record on BOTH threads, on top of the cell's burn (PREREG C12). One table per host,
// by calibration at 300 ms. Aim: 0.5 to 0.8 of mb-shared's records/s; FR: 1.25 to 2 times its CPU.
// The browsers' FR is Node's number: no rule reads the slow control there (C13).
export const SLOW = {
  node: {
    "F1": 30, "F2": 30, "S64-4K-8": 220, "S64-4K-full": 500, "S64-4K-full-light": 500, "S64-16K-8": 220, "S64-16K-full": 1400, "S64-16K-full-light": 1400,
    "S1024-4K-8": 36, "S1024-4K-full": 500, "S1024-4K-full-light": 500, "S1024-16K-8": 42, "S1024-16K-full": 1300, "S1024-16K-full-light": 1300, "SC": 950, "FR": 45
  },
  chromium: { "F1": 18, "F2": 18, "S64-4K-full": 450, "S64-4K-full-light": 450, "S64-16K-full": 1400, "S64-16K-full-light": 1400, "SC": 950, "FR": 45 },
  firefox: { "F1": 20, "F2": 34, "S64-4K-full": 320, "S64-4K-full-light": 320, "S64-16K-full": 1300, "S64-16K-full-light": 1300, "SC": 950, "FR": 45 }
};
// Any browser but Firefox uses Chromium's table.
export function browserTable(name) { return /firefox/i.test(name) ? "firefox" : "chromium"; }
// What a program gives its runs and writes into its log: the table's name and the values of its cells.
export function burnsOf(table, ids) {
  const slow = {};
  for (const id of ids) {
    if (!Number.isInteger(SLOW[table][id])) throw new Error("burn table '" + table + "' has no cell '" + id + "'");
    slow[id] = SLOW[table][id];
  }
  return { table, slow };
}

export function cellById(id) {
  for (let i = 0; i < CELLS.length; i++) if (CELLS[i].id === id) return CELLS[i];
  return null;
}
// Round r: the arms rotated by r, every second round reversed.
export function orderOf(arms, round) {
  const k = round % arms.length, out = arms.slice(k).concat(arms.slice(0, k));
  return round % 2 === 1 ? out.reverse() : out;
}
export function recordBytes(cell) { return cell.n * (cell.type === "f64" ? 8 : 4); }
export function arrayType(cell) { return cell.type === "f64" ? Float64Array : Int32Array; }
