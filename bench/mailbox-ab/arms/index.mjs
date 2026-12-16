// The registry. A new arm = a file beside this one + a line here. Nothing is imported until it is asked
// for, so a run loads only the file of the arm it measures. The order here is the order of round 0.
export const ARMS = {
  "mb-shared": () => import("./mailbox.mjs"),
  "mb-shared-aa": () => import("./mailbox.mjs"),
  "mb-shared-slow": () => import("./mailbox.mjs"),
  "mb-transfer": () => import("./mailbox.mjs"),
  "pm-clone": () => import("./pm-clone.mjs"),
  "pm-clone-window": () => import("./pm-clone-window.mjs"),
  "pm-transfer": () => import("./pm-transfer.mjs"),
  "pm-batch": () => import("./pm-batch.mjs"),
  "mb-shared-pad": () => import("./mailbox.mjs"),
  "idle": () => import("./mailbox.mjs")
};

export async function loadArm(name) {
  if (!Object.prototype.hasOwnProperty.call(ARMS, name)) throw new Error("unknown arm '" + name + "'");
  const arm = (await ARMS[name]()).arms[name];
  if (!arm || arm.name !== name) throw new Error("arms file does not export arm '" + name + "'");
  return arm;
}
