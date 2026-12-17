// The mailbox in the mode its user gets without asking for one ("auto"). Everything else is mb-transfer of mailbox-ab, as that arm does not wait for shared
// memory, which may never come here: it pushes at once, and what the two ends agree on later is the library's own affair. Scenario 5 only (SCENE_ARMS in index.mjs).
import { arms as mailbox } from "../../mailbox-ab/arms/mailbox.mjs";

const base = mailbox["mb-transfer"];
const unasked = (env) => ({ ...env, lite: { mailbox: (layout, { mode, ...options }) => env.lite.mailbox(layout, options) } });

export const arms = {
  "mb-auto": {
    ...base, name: "mb-auto",
    consumer: (env, cell, onRecord) => base.consumer(unasked(env), cell, onRecord),
    producer: (env, cell) => base.producer(unasked(env), cell)
  }
};
