# lite-worker beside Comlink, ringbuf.js and sabcom -- pre-registration

Written 2026-12-16, lane Y, wave 7, before any run of this harness. Tier: REPORTED (Q-T1): it gates nothing. No claim is the goal: every row
where lite-worker loses or ties is published in the same table. The word "fastest" appears nowhere.
Built and smoke-tested on Worker.js ca947a41 (frozen copy). The published runs name lane F's commit and sha, entered under "Changes" first.
A later change goes into "Changes" with date, reason and whether runs existed. Nothing above it is edited after the first published run.
"X" below = bench/mailbox-ab/PREREG.md, all its changes (C1 to C17, C19) included. LEDGER 5, 6, D1, D2, A9, D21, E2 bind.

## Who

| Library | Version | Licence | Tarball | What its README says it is |
|---|---|---|---|---|
| lite-worker | this repository | MIT | - | handles and calls; a bounded record lane (mailbox) |
| postMessage | the platform | - | - | the baseline, by clone and in batches |
| Comlink | 4.4.2 | Apache-2.0 | 53,654 bytes | RPC for postMessage: calls |
| ringbuf.js | 0.4.0 | MPL-2.0 | 42,757 bytes | a wait-free single-producer single-consumer ring buffer, made for audio |
| sabcom | 0.1.232 | Apache-2.0 | 32,182 bytes | a two-way byte channel on a SharedArrayBuffer, sync and async |

sabcom came in through TASK 0 (maintainer's yes, 2026-12-16). Considered and left out: spsc 0.0.8 (a byte pipe for WASI), shared-ring-buffer 0.0.1 (one release),
thread-stream (Node only, a log stream), atomic-queue (2015). Not searched: coincident, threads.js. Piscina and workerpool are pools: words only, with a pointer to lite-worker-pool.
The sha512 of each tarball was checked against the registry. The packages are fetched by hand, never enter package.json or the repository, and are loaded from a folder given
by --libs; the harness checks the sha256 of each file it loads against a table and refuses another one.

## Rules of use

Each library is used as its own README shows it. A scenario that is not what a library is for reads "not its job" in its row, and is never counted as a defeat.

| Arm | Producer | Consumer |
|---|---|---|
| mb-shared, mb-shared-aa, mb-shared-slow, mb-transfer | as in X, the same files | as in X |
| pm-clone, pm-batch | as in X, the same files | as in X |
| rb | push(record), one record at a time | pop() into an array of 256 records until the ring is empty, then one turn of the event loop. ringbuf.js has no wake-up; polling is how its README and examples use it |
| rb-batch | push() of up to 256 records at once; what did not fit is sent next | the same |
| sab | one record per message. On a worker writeSync(), on the main thread await write(), as the README's example | on a worker readSync(), on the main thread await read() |
| sab-batch | 256 records per message | the same |
| comlink | await api.method(...) | expose() |

ringbuf.js gets the same capacity in records as the mailbox. sabcom gets createBuffer(65536), the upper end of what its README recommends; it holds at most 256 messages
each way whatever the buffer's size. ringbuf.js and sabcom hand a record over by copy or by a view that is valid until the next call; nobody keeps a record, in no arm.
A sabcom consumer gives its event loop one turn after every 1,024 messages, because the harness needs its timers; a read timeout while nothing is sent is caught and the read is repeated.

## 1. A steady stream of small records (TIMED: lane T only)

Cells F1 (flat out, 4 i32 words, capacity 1024) and FR (paced, 1,000 records every 4 ms, capacity 16384), both directions, hosts and measures as in X.
Node: bytes allocated per record on each side, GC events, records/s, CPU. Browsers: records/s and long frames.
Rounds, statistic, A/A copy, slow control and its burns, harness controls, rule 5, quiet host, at least 3 full runs: as in X, unchanged. Ratios are to mb-shared; a reading
names the arm. FR is the main cell for allocation, because every arm then moves the same number of records. comlink: "not its job" (it makes calls), not run.
Said beside the table: rb's consumer polls, so its CPU per record includes empty polls, and its user pays them while nothing arrives; a mailbox lane has no batch push.

## 2. One occasional call with a reply (TIMED: lane T only)

Browsers only: lite-worker's handle needs the platform's Worker. Main calls the worker: four numbers go, their sum comes back. Arms: lw-call (handle.call()), lw-call-aa, lw-call-slow
(the handler burns), comlink, pm-call (postMessage with an id and a map of pending calls, by hand), sab-call (write, then read). ringbuf.js and the mailbox: "not their job".
300 calls, one every 5 ms, the first 50 are warm-up. Per run: the median and the 95th percentile of the time from the call to the settled reply. 5 rounds, rotated as in X, fresh page
frame and worker each. Published: lowest and highest run median of at least 3 full runs; ratio to lw-call; A/A outside 0.80 to 1.25 = no result (a call is tens of
microseconds and a browser's clock has steps); slow control not above 1.25 = no result. A wrong or missing reply = no result for that arm.
Lines of user code: counted by the harness in the snippet files it runs, without blank and comment lines, both threads, imports included. Comlink is expected to be nicer to use.

## 3. The consumer stalls, the producer does not (not a timing)

Main -> worker. The worker's thread is blocked for 6 s (longer than sabcom's default timeout of 5 s). The producer offers records of 4 words, up to 1,024 per turn, until
1,000,000 were taken or the stall is over; after a refusal it tries again in the next timer tick. Then the worker runs again and everything taken must arrive, in order.
Arms: mb-shared, mb-transfer, pm-clone, rb, sab, comlink (one awaited call per record).
Published per arm: records taken before the first refusal; how the producer is told (a return value, a rejected promise, or not at all); taken during the stall; delivered afterwards;
in Node the growth of the process's memory during the stall (RSS, and V8 heap + external) as a range over 3 runs. Browsers: the same without memory.

## 4. The worker ends mid-stream (not a timing)

Browsers only, main -> worker, 1,000 records every 4 ms, 40,000 in all. After 20,000 were taken the worker ends, in two ways, each its own run:
(a) its owner calls terminate(), then starts a new worker at once and goes on as the library allows; (b) the worker closes itself with self.close() and tells nobody; the owner starts no new one.
Every arm uses what its API offers for this and nothing hand-made on top. Arms: mb-shared, mb-transfer, pm-clone, rb, sab, comlink.
Published per arm and way: taken, delivered by the first worker, delivered by the second, lost (taken and never delivered), delivered twice; whether the producer's API reported the end, with what;
whether the same channel could be used again. A library whose channel survives the worker (a ring in shared memory has its read position there) is shown as such.
The consumers count in shared memory, after each record, so a killed worker's count is known. LEDGER E2 (what an abrupt end can lose) stands beside "lossless" wherever that word is used.

## 5. A page without COOP and COEP (not a timing)

Browsers only. The same page, served without the two headers: each arm is built as its README shows and moves 1,000 records, or makes 100 calls, main -> worker.
Result: "works" (everything arrived), "refuses" (an error, quoted), "breaks" (no error and not everything arrived within 10 s). lite-worker runs in mode "auto", its default, and in mode "shared".

## 6. Cost to adopt (not a timing)

By a script: the size of (a) the whole module and (b) the one export the scenarios use, bundled and minified by one esbuild (version in the log, path given, not a dependency), then gzip -9; runtime
dependencies from package.json; by hand, with the line of the README as the source: what has to be set up (headers, a worker file, a polling loop).

## What counts as no result

- A lost, repeated, reordered or damaged record in scenario 1: rule 1 of X. In 3, 4 and 5 a loss is the RESULT and is published.
- Scenarios 3, 4, 5: 3 runs each. All runs are published as a range; "works" needs 3 of 3. A crash of the harness, not of the library, is a run to repeat, and is named.
- Controls, each must be caught, or the scenario's run is void. 2: a handler that answers wrong; the slow one. 3: an arm that says it took a record and drops it; an arm that keeps
  one object per record must show at least 16 MB of growth in Node. 4: an arm that loses exactly one record before the end must read exactly one more lost than the same arm, where that arm's
  count is fixed, else an arm on a worker that does not end must read 0 lost and its dropping twin 1. 5: with the headers every arm must read "works"; an arm that drops everything must read "breaks".
- A mailbox arm that loses, repeats or damages a record outside what LEDGER E2 allows stops the lane: an engine finding.
- A cell nobody ran says "not run". Safari and Chrome: by hand by the maintainer, with the same page.

Scenarios 3 to 6 may be run in lane Y on ca947a41; they are repeated on lane F's build in lane T, and only those are published.

## Seen before this was written

The READMEs and the code of the three packages, and no number of theirs. From the code, expectations, not results: sabcom's write() and read() create promises per message; a ring of ringbuf.js can be
taken over by a new worker; an endpoint of sabcom whose thread died keeps its place in the buffer.

## Changes

**P1, 2026-12-16, no run of this harness exists. Settings the plan found missing or unfair.**
- FR, ringbuf.js: the consumer pops in the application's own 4 ms loop, as the mailbox drains there. Polling every turn would have charged ringbuf.js for polls its user would not make. In F1 it polls every turn.
  sabcom's consumer wakes by itself in both cells, as its API does; the text says so.
- ringbuf.js's README has no usage code. The source for "as its user would" is the documentation in its shipped index.d.ts and the pattern its README describes (a worker that polls).
- sabcom's consumer reads with a timeout of 20 ms instead of the default 5 s: with the default the wait itself would last into the CPU window after the last record. Writes keep the default of 5 s.
- Capacity in scenario 3: 1,024 records; in 4: 16,384; in 5: 1,024. sabcom's buffer is 65,536 bytes everywhere.
- Scenario 4: every consumer marks each record's id in shared memory after it handled it, one byte per id and worker, so lost and twice are counted by id. (b) the worker closes itself on the 20,000th record DELIVERED;
  its thread does not know what was taken. Main gives up 7 s after the last progress, longer than sabcom's write timeout.
  In (a) sabcom's new worker is first offered the old buffer; if that fails, the error is quoted and a new buffer is made.
- Scenario 3, comlink: an awaited call is never refused, so its row reads: taken 0, one call pending, not told.
- Scenario 6 (b) is "the exports the scenarios use": Comlink needs wrap and expose, sabcom createBuffer and open. lite-worker is shown twice: mailbox, and defineWorker.
- Scenario 2's slow control: its burn is calibrated in smoke runs, aim 1.5 to 3 times lw-call's median, and entered here before the first timed run. Nothing else is chosen from those runs.
- Scenario 1's harness controls are those of mailbox-ab on its own arms; a dropping twin is also put around rb and sab in check.mjs.

**P2, 2026-12-16, smoke checks only, no published run exists. sabcom's read timeout is 250 ms, not 20.** The same timeout applies between the segments of one message, so a producer that pauses for 20 ms in the
middle of a batch would have lost the message, and healthy runs do pause that long (X, C19: 20.1 ms in Firefox). sabcom's default of 5 s would not have failed there. 250 ms is twelve times the longest pause seen;
it only delays the end of a run, where a blocked or sleeping reader uses no CPU and no stamp is taken. If a run still fails on this timeout, it is the harness's fault: named, and the timeout is raised here.

**P3, 2026-12-16, after the review of the harness (probes on a busy host, no published run exists). Two settings handicapped sabcom; P2's "it only delays the end of a run" was false.**
(a) Read timeout. With 250 ms from the start the worker was blocked before go and after the last record while the harness polled inside the CPU window: sab-batch's CPU per record in FR read about twice what it costs. Now:
20 ms until the first message has arrived (an empty ring cannot split a message), 250 ms after it; at the end the producer's finish() calls close(), which wakes the reader; the reader then reads what is left and stops. A check
holds every arm's start (from ready to go) and end (from the last record to the finish) to the same order of size, so that no arm waits inside the CPU window alone.
(b) The blocking write. sabcom's README awaits write() on the main thread in one example and calls writeSync() there in another. Node allows it, a browser's main thread does not. So Node gets two more arms, main -> worker only:
sab-sync and sab-sync-batch, writeSync() on the main thread; everything else is as in sab and sab-batch. Both variants are published, in the same table; the text names which one a browser can use.
From worker to main nothing changes: the worker already writes with writeSync(), and main reads with await read() as in both examples. Probes had shown the ratio of the two variants when this was decided.
(c) Scenario 6: the text says that Comlink, ringbuf.js and sabcom ship an ESM and a CommonJS or UMD build and lite-worker an ESM one only; the sizes are of the ESM build of each.

**P4, 2026-12-16, no published run exists. A wake-up that sabcom can lose.** The smoke work for P3 found that a writer of sabcom 0.1.232 can wait on a ring that is already empty: the reader takes the last message between the
writer's check for space and the moment it reads the word it then waits on, so nobody wakes it and the write fails with "Write timeout" after 5 s. Seen once by itself in a mutant run, in none of 420 plain runs, and on demand in
a forced order (program kept by the maintainer). If it happens in a published run, rule 1 of X holds as for every arm, lite-worker included: that arm has no result in that cell and direction, the reason is
published in these words, and no round is dropped or run again. The number of runs is not raised to look for it. Before anything is published the maintainer is offered the text for sabcom's author.

**P5, 2026-12-16, no published run exists. P4's wording.** A row that says "Write timeout" cannot tell sabcom's lost wake-up from a reader of ours that stopped. So the published reason is the error as it came, with the lost
wake-up named as its known possible cause, not as the cause. The review confirmed the wake-up on unmodified sabcom, not forced: 3 timeouts in 300,000 writes with a 4 KiB buffer, the ring empty each time and the next write
accepted at once; none in 1.8 million writes with the 64 KiB buffer this bench uses. The harness's own check excuses a timeout only if the ring was empty.

**P6, 2026-12-17, no published run exists. P5's "none with the 64 KiB buffer this bench uses" holds for 16-byte messages only.** Unforced runs of unmodified sabcom 0.1.232 (Node 26.8.2, writer and reader on two threads,
log kept by the maintainer) lost the wake-up once in 1,000,000 messages of 4,000 bytes and 3 times in 300,000 of 16,000 bytes, buffer 64 KiB, the ring empty each time; none in 1,000,000 of 16 bytes with a 4 KiB buffer.
The batch arms of scenario 1 send 4,096 bytes per message, so they can meet it in a published run. Nothing in the harness changes: P4 and P5 say what is published then, and no round is dropped or run again.

**P7, 2026-12-17, smoke and calibration runs only, no published run exists. Scenario 2, what was left open.**
- The slow control burns 20,000 turns of a loop per call, one value for every browser. In calibration at 300 calls each of 5 rounds read 1.5 to 3 times lw-call in Chromium 151 and Firefox 153 (log kept by the maintainer).
- A run's ratio is the median of its 5 round-by-round ratios, as in X. The limits 0.80 to 1.25 (A/A) and 1.25 (slow) apply to that value, not to a single round: Firefox's clock has steps of 20 us and a call is a few of them.
- A reading "X ahead" needs the ratio of every counted run outside 0.80 to 1.25; anything else reads as no difference seen.
- Comlink's worker is a module worker with its ESM build. Its README's example loads the UMD build with importScripts(); the line count is the same.
- The controls of a scenario always run, also when only some arms are asked for. Scenarios 4 and 5 also record whether each worker handled its records in order.

**P8, 2026-12-17, smoke runs only, no published run exists. Scenarios 3, 4 and 5, what was left open.**
- Scenario 3 sends one record before the stall, to know that the consumer runs; it is not counted. Scenario 4 (a) offers one record on the old channel after terminate(), to see whether the producer is told; it is not counted.
- Damaged, repeated and reordered records are counted in scenarios 3, 4 and 5 and are a result, as a loss is. "works" in 5 needs none of them. In 4 every record taken is counted once: delivered by the first worker, by the second, or lost.
- Scenario 4 (b): nobody looks whether the channel can be used again, because the owner starts no new worker. The row says "not tried".
- The E2 limit for a mailbox arm in scenario 4 is one capacity, 16,384 records: both arms have a fixed mode, so there is one path. A mailbox run that ends without a result counts as an engine finding until it is shown to be the harness's fault.
- Scenario 4 (a): the mailbox and ringbuf.js are drained every 4 ms, as in P1; postMessage, sabcom and Comlink wake by themselves. So up to one such step more can be lost with the first two. Said beside the table.
- Scenario 3's control that keeps one object per record runs in Node only: a page cannot read its memory.

**P9, 2026-12-17, smoke runs only, no published run exists. After the review of scenarios 3 to 5.**
- Scenario 4: an error that a library's own call throws or rejects with, before the worker's end or after the new worker's start, is a result: the row stays valid, quotes it and says when it came; nothing is run again (P4). On a mailbox arm it
  is an engine finding. Only what the harness itself did wrong makes a run invalid.
- P8's sentence on the 4 ms steps was wrong for ringbuf.js. It reads: in way (a) the mailbox is drained every 4 ms, so up to one such step more can be lost with it; ringbuf.js is drained the same way, but its new worker reads on in the same ring.
  "again: yes" needs the proof that the second worker got the old buffer.
- Scenario 3, memory: the producer's own loop is in every number. An arm that refuses every record reads the same growth as mb-shared and ringbuf.js, a call that stays open almost none. So small values are not a library's and are not compared;
  the memory an arm takes before the stall is not counted. Said beside the table. The 6 s were chosen above sabcom's 5 s default, so that its own way of telling is seen; also said there.
- Scenario 4 (a): whether the producer is told rests on one record offered after terminate(). A damaged record counts as lost as well, because its id cannot be trusted.

**P10, 2026-12-17, smoke, calibration and rehearsal runs only, no published run exists. The engine under test** is commit 24cddcc, Worker.js sha256 6e2f80b2 (125,207 bytes), for all six scenarios. Its diff against ca947a41 lies in the ring
producer of frameChannel() only (X, C18); no arm here uses it, and the mailbox, the handle and call() are byte for byte the same. So the burns of X stand for scenario 1, and the burn of P7 was calibrated on 6e2f80b2 itself.
"X" includes C18, C20 and C21 as well. The repository's HEAD at the runs is a later commit with the same Worker.js; every log carries both.

**Superseded lines, 2026-12-22, after the published runs. Pointers only: no rule, setting or number changes, and nothing above is edited.**
- P1, "sabcom's consumer reads with a timeout of 20 ms": superseded by P2 (250 ms), then by P3 (a): 20 ms until the first message has arrived, 250 ms after it.
- P7, the burn of scenario 2's slow control: calibrated against `lw-call` on 6e2f80b2 (P10). 1.6.0 changed the message dispatch that `call()` goes through; the burn was not calibrated on a later engine.
