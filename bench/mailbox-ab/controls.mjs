// The must-fail controls: an arm with one known defect, put around a good arm. Loads in a browser. Four change the
// stream of records; Node has a fifth that allocates, the page one that blocks its main thread. judgeControl() says whether the bench caught each one
// for its own reason; a control that is not caught, or is caught for another reason, voids the run.
import { ALLOC_FLOOR } from "./cells.mjs";

const AT = 500;                           // the record the defect sits on
export const BLOCK_MS = 120;              // how long "block-main-thread" holds the page's main thread (browser-side.mjs does it)
const STICK_AT = 20000;                   // "stick": how many records the lane takes before it takes no more
const MIN_BYTES = 16;                     // the least the allocating control must read per record

// id -> the [first word, last word] pairs to send in its place; null = send it as it is
const PLANS = {
  "drop-one": (id) => (id === AT ? [] : null),
  "send-twice": (id) => (id === AT ? [[id, id], [id, id]] : null),
  "swap-two": (id) => (id === AT ? [] : id === AT + 1 ? [[id, id], [AT, AT]] : null),
  "damage-last-word": (id) => (id === AT ? [[id, id ^ 64]] : null),
  // Not one of the five: nothing arrives after AT, so the run must end by its timeout (check.mjs).
  "stall": (id) => (id >= AT ? [] : null)
};
const EXPECT = { "drop-one": "lost", "send-twice": "repeated", "swap-two": "reordered", "damage-last-word": "damaged", "stall": "timeout", "stick": "stuck" };

export const CONTROLS = ["drop-one", "send-twice", "swap-two", "damage-last-word", "alloc-per-record"];
// A browser cannot read allocated bytes; its long frames need a control of their own (PREREG C13).
export const PAGE_CONTROLS = ["drop-one", "send-twice", "swap-two", "damage-last-word", "block-main-thread"];
export const kept = { o: null };

export function wrapControl(name, arm) {
  if (name === "block-main-thread") return arm;
  if (name !== "alloc-per-record" && name !== "stick" && name !== "stand-still" && !PLANS[name]) throw new Error("unknown control '" + name + "'");
  return {
    ...arm,
    producer(env, cell) {
      const end = arm.producer(env, cell), push = end.push, last = cell.n - 1;
      if (name === "alloc-per-record") {
        end.push = function (n) { kept.o = { id: this.buf[this.off], n }; return push.call(this, n); };
        return end;
      }
      // Not one of the five either (check.mjs): what it proves is arithmetic on stamps, the same on every host and in every run.
      // "stand-still" takes records again from 0.8 T on: no rule catches that, the row's pauseMs shows it (C21).
      if (name === "stick" || name === "stand-still") {
        const back = name === "stick" ? Infinity : env.ms * 0.8;
        let first = -1, open = false;
        end.push = function (n) {
          if (first < 0) first = env.now();
          if (!open && this.buf[this.off] >= STICK_AT && !(open = env.now() - first >= back)) return false;
          return push.call(this, n);
        };
        return end;
      }
      const plan = PLANS[name];
      let queue = null, planned = -1;
      end.push = function (n) {
        const id = this.buf[this.off];
        if (planned !== id) { planned = id; queue = plan(id); }
        if (queue === null) return push.call(this, n);
        while (queue.length !== 0) {      // a refused one stays in the queue; side.mjs calls again
          this.buf.fill(queue[0][0], this.off, this.off + last);
          this.buf[this.off + last] = queue[0][1];
          if (!push.call(this, n)) {      // side.mjs does not write its record again
            this.buf.fill(id, this.off, this.off + n);
            return false;
          }
          queue.shift();
        }
        return true;
      };
      return end;
    }
  };
}

// row: the control's run. ref: mb-shared in the same cell and direction. -> { caught, reason }
export function judgeControl(name, row, ref) {
  if (name === "block-main-thread") {
    if (!row.valid) return { caught: false, reason: row.reasons.map((r) => r.text).join("; ") };
    const f = row.frames;
    return { caught: f.count >= 1 && f.longest >= BLOCK_MS - 1, reason: f.count + " long frames, the longest " + f.longest.toFixed(1) + " ms (blocked for " + BLOCK_MS + ")" };
  }
  if (name !== "alloc-per-record") {
    const kinds = row.reasons.map((r) => r.kind), text = row.reasons.map((r) => r.text).join("; ") || "no check failed";
    return { caught: kinds.length === 1 && kinds[0] === EXPECT[name], reason: text };
  }
  if (!row.valid || !ref || !ref.valid) return { caught: false, reason: "no valid pair of runs to compare" };
  // The producer's isolate, where the control allocates; what the consumer allocates goes with its number of waits.
  const per = (r) => r.alloc.producer / r.delivered;
  const more = per(row) - per(ref), floor = ALLOC_FLOOR / Math.min(row.delivered, ref.delivered);
  return {
    caught: more > MIN_BYTES + floor,
    reason: more.toFixed(1) + " bytes per record more than mb-shared on the producer (needs " + MIN_BYTES + " + " + floor.toFixed(1) + " of resolution)"
  };
}
