// The two mpmc blocks of the README, with the types that strict TypeScript asks for (TYPED in test/readme.test.js, which
// compares the two texts and runs them). A file of its own: readme.ts has the same imports.
import { defineWorker, mailbox, mpmc, type MailboxConsumer, type MailboxView, type WorkerContext, type WorkerHandle } from "@zakkster/lite-worker";

type Job = { numbers: number[]; resolve: (sum: number) => void; reject: (e: Error) => void };
type Member = { handle: WorkerHandle; results: MailboxConsumer };

// A job is up to 4 numbers. A result is [ticket, sum].
function jobWorker(ctx: WorkerContext) {
  const out = ctx.mailbox({ capacity: 64, words: 2, type: "f64" }, { role: "producer" });
  const rec = new Float64Array(2);        // one is enough: this end holds one job at a time

  const jobs = ctx.mpmc({ capacity: 64, words: 4, type: "f64" }, {
    onJob(view, offset, length, ticket) {
      let sum = 0;
      for (let i = 0; i < length; i++) sum += view[offset + i];
      rec[0] = ticket; rec[1] = sum;
      if (out.push(rec, 0) === ctx.mailbox.OK) return;   // sent, so this job is finished
      setTimeout(again, 1, ticket);       // no room, or main has not answered this lane yet
      return true;                        // keep the job until done(ticket)
    }
  });
  function again(ticket: number) {
    if (out.push(rec, 0) === ctx.mailbox.OK) jobs.done(ticket);
    else setTimeout(again, 1, ticket);
  }
  if (!jobs.watch()) setInterval(() => jobs.drain(), 4);   // false: no Atomics.waitAsync here
}

const queue = mpmc({ capacity: 64, words: 4, type: "f64" }, { maxReissues: 2 });
const todo: Job[] = [];                          // jobs the queue has not accepted yet
const running = new Map<number, Job>();                // ticket -> job

function onResult(view: MailboxView, offset: number) {
  const ticket = view[offset];
  if (!queue.settle(ticket)) return;      // a second result of a job that ran twice
  running.get(ticket)!.resolve(view[offset + 1]);
  running.delete(ticket);
}

function start(member: Member) {
  member.handle.spawn();
  member.results = member.handle.mailbox({ capacity: 64, words: 2, type: "f64" }, { role: "consumer", onRecord: onResult });
  queue.join(member.handle);
}
const members = [1, 2, 3, 4].map((): Member => ({ handle: defineWorker(jobWorker), results: null! }));
members.forEach(start);

function frame() {
  for (const m of members) m.results.drain();
  // Stop at the first job that is not taken: it stays in `todo` for the next frame.
  while (todo.length > 0 && queue.push(todo[0].numbers, 0, todo[0].numbers.length) === mailbox.OK) {
    running.set(queue.ticket, todo.shift()!);
  }
  requestAnimationFrame(frame);
}
requestAnimationFrame(frame);

function sum(numbers: number[]): Promise<number> {                   // up to 4: push() returns SLOT_TOO_SMALL for more, and frame() would stop there for good
  if (numbers.length > 4) return Promise.reject(new RangeError("a job is up to 4 numbers"));
  return new Promise((resolve, reject) => { todo.push({ numbers, resolve, reject }); });
}
const total = await sum([1, 2, 3]);       // 6, from whichever worker was free

function replace(member: Member) {
  member.results.drain();                 // first: a result left in here costs another run of its job
  member.handle.terminate();              // its jobs go to the other workers
  for (let t = queue.takeExhausted(); t !== -1; t = queue.takeExhausted()) {
    queue.settle(t);                      // given up after maxReissues; this frees its slot
    running.get(t)!.reject(new Error("this job lost its worker too often"));
    running.delete(t);
  }
  start(member);                          // spawn(), a new result lane, join() again
}
void total; void replace;
