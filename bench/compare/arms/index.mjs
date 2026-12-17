// The registry of scenario 1 (PREREG.md). The arms of mailbox-ab are its own files; the order here is the order of round 0.
// Nothing is imported until it is asked for, so a run loads only the file of the arm it measures.
//
// The contract is the one in mailbox-ab/README.md "Add an arm", and four things more:
//   arm.lib        the package the arm needs ("ringbuf", "sabcom"); the caller has loaded it as env.libs[arm.lib] (libs.mjs)
//   arm.dirs       the directions it runs in; without it, both
//   end.awaited    true: push() or flush() may return a promise; await it only then. It settles with no value when the record
//                  (the part batch) is taken, and rejects when it is not. A promise of `true` would cost one promise more
//                  per record, and no user of the library pays that one
//   end.finish()   may be async; called once, after the last record and before the end is announced: what push() has
//                  taken but the library has not yet goes out here, and the reader may be told that nothing more comes
export const ARMS = {
  "mb-shared": () => import("../../mailbox-ab/arms/mailbox.mjs"),
  "mb-shared-aa": () => import("../../mailbox-ab/arms/mailbox.mjs"),
  "mb-shared-slow": () => import("../../mailbox-ab/arms/mailbox.mjs"),
  "mb-transfer": () => import("../../mailbox-ab/arms/mailbox.mjs"),
  "pm-clone": () => import("../../mailbox-ab/arms/pm-clone.mjs"),
  "pm-batch": () => import("../../mailbox-ab/arms/pm-batch.mjs"),
  "idle": () => import("../../mailbox-ab/arms/mailbox.mjs"),
  "rb": () => import("./ringbuf.mjs"),
  "rb-batch": () => import("./ringbuf.mjs"),
  "sab": () => import("./sabcom.mjs"),
  "sab-batch": () => import("./sabcom.mjs")
};
// Node only: they block the main thread, which a page may not (PREREG P3). A page offers every arm of ARMS, so there it has none of them.
if (typeof document === "undefined") for (const name of ["sab-sync", "sab-sync-batch"]) ARMS[name] = ARMS.sab;

// Scenarios 3 to 5 have two more. They are not in ARMS: scenario 1 runs whatever is in there.
export const SCENE_ARMS = { ...ARMS, "comlink": () => import("./comlink.mjs"), "mb-auto": () => import("./mb-auto.mjs") };

export async function loadArm(name, from = ARMS) {
  if (!Object.prototype.hasOwnProperty.call(from, name)) throw new Error("unknown arm '" + name + "'");
  const arm = (await from[name]()).arms[name];
  if (!arm || arm.name !== name) throw new Error("arms file does not export arm '" + name + "'");
  return arm;
}

// For the arms here: the library, and which thread this end is on.
export function libOf(env, name) {
  const lib = env.libs && env.libs[name];
  if (!lib) throw new Error("env.libs." + name + " is missing: the caller loads it with libs.mjs");
  return lib;
}
export function onMain(env, producing) { return (env.dir === "mw") === producing; }

// Neither library hands its buffer over; its user posts it once. The main thread makes it, the worker asks for it from
// ready() until it is there (a message sent before the other side listens can be lost), and only then calls use(sab).
// Returns ready(). All of it is over before the clock starts.
const ASK = "buffer, please";
export function shareBuffer(env, main, make, use) {
  let sab = null;
  if (main) {
    sab = make();
    let asked = false;
    env.port.onmessage((msg) => { if (msg === ASK && !asked) { asked = true; env.port.post(sab); } });
    use(sab);
    return () => true;
  }
  env.port.onmessage((msg) => { if (sab === null && msg instanceof SharedArrayBuffer) { sab = msg; use(sab); } });
  return () => { if (sab === null) env.port.post(ASK); return sab !== null; };
}
