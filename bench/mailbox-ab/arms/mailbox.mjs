// The mailbox arms: public API only, as README "mailbox" shows it. One body; the arms differ in the mode,
// in the padding of a slot, and in two flags that side.mjs reads: `slow` burns on both threads, `idle` sends nothing
// (cell FR only: the same lane and the same two loops, for what those cost by themselves).
import { arrayType } from "../cells.mjs";

const OK = 0, FULL = 1;                   // mailbox.OK / mailbox.FULL (node-child.mjs checks them)

function layoutOf(cell, pad) {
  return cell.slotWords === 0
    ? { capacity: cell.capacity, words: cell.words, type: cell.type }
    : { capacity: cell.capacity, words: 0, type: cell.type, slotWords: cell.slotWords + pad };
}

function mailboxArm(name, mode, slow, pad, idle = false) {
  return {
    name, bounded: true, transport: "lite", slow, idle, nodeOnly: pad !== 0,
    supports(cell) { return idle ? cell.load === "paced" : pad === 0 || (cell.slotWords !== 0 && cell.step === 1); },

    consumer(env, cell, onRecord) {
      const lane = env.lite.mailbox(layoutOf(cell, pad), { role: "consumer", mode, onRecord });
      const end = {
        ready() { return mode === "transfer" || lane.attached; },
        dispose() { lane.dispose(); }
      };
      if (cell.load === "paced") end.tick = function () { lane.drain(); };
      else if (!lane.watch()) throw new Error("watch() returned false");
      return end;
    },

    producer(env, cell) {
      const lane = env.lite.mailbox(layoutOf(cell, pad), { role: "producer", mode });
      const buf = new (arrayType(cell))(cell.n);
      function refused(code) {
        if (code !== FULL) throw new Error("push returned " + code);
        return false;
      }
      return {
        buf, off: 0,
        ready() { return mode === "transfer" || lane.attached; },
        push: cell.slotWords === 0
          ? function () { const code = lane.push(buf, 0); return code === OK ? true : refused(code); }
          : function (n) { const code = lane.pushSlab(buf, 0, n); return code === OK ? true : refused(code); },
        dispose() { lane.dispose(); }
      };
    }
  };
}

export const arms = {
  "mb-shared": mailboxArm("mb-shared", "shared", false, 0),
  "mb-shared-aa": mailboxArm("mb-shared-aa", "shared", false, 0),
  "mb-shared-slow": mailboxArm("mb-shared-slow", "shared", true, 0),
  "mb-transfer": mailboxArm("mb-transfer", "transfer", false, 0),
  "mb-shared-pad": mailboxArm("mb-shared-pad", "shared", false, 32),
  "idle": mailboxArm("idle", "shared", false, 0, true)
};
