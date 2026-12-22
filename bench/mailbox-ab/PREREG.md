# M4: the mailbox against postMessage -- pre-registration

Written 2026-12-16, before any timed run. Lane X, wave 7. Tier: REPORTED (Q-T1): it gates nothing.
Engine under test: HEAD 72136e0, Worker.js sha256 ca947a41 (124,629 bytes). The harness prints the sha it loaded, per child.
A later change goes into "Changes" at the end, with date, reason and whether timed runs existed by then. Nothing above it is edited
after the first timed run.
Laws that bind: LEDGER 5 (say what the gate cannot see), 6 (A/A copy and slow control), D1 (retention is not allocation), D2 (no tight
range), D4 (every sink is read), A9 (threadCpuUsage beside cpuUsage, never instead), D10 (caffeinate), D21 (a GC count depends on new space).

## Question

For records that must all arrive, in order, on another thread: what do records/s, CPU and garbage look like on a mailbox lane and on
postMessage? No claim is the goal. Rows where postMessage wins or ties are published in the same table.

## Arms

Each arm is written as its user would write it. Both ends use the same record check and the same sink.

| Arm | Producer | Consumer | Bounded? |
|---|---|---|---|
| mb-shared | push() / pushSlab(), mode "shared" | watch(); in cell FR drain() from its own loop | yes |
| mb-shared-aa | the same code in a slot of its own: the A/A copy | same | yes |
| mb-shared-slow | the same, plus a fixed burn per record in the consumer: the slow control | same | yes |
| mb-transfer | push() / pushSlab(), mode "transfer" (the fallback) | as mb-shared | yes |
| pm-clone | postMessage(view): one reused typed array of exactly the record's size | onmessage | no |
| pm-transfer | postMessage(view, [view.buffer]): a fresh typed array per record | onmessage | no |
| pm-batch | 256 records in one fresh typed array, transferred; a part batch goes at the end of each pump turn. Fixed-record cells only | onmessage, loop over the batch | no |
| mb-shared-pad | mb-shared with slotWords + 32 (128 bytes). Slab cells only, Node only: answers P4, not part of the comparison | watch() | yes |

pm-batch is there because it is what someone who needs throughput writes; it is expected to be the strongest postMessage arm. It costs
latency, which this bench does not measure. postMessage arms have no flow control, because postMessage has none: their backlog is reported.
Node: the mailbox runs over a worker_threads transport with the same envelope as the handle ({t, i, d}); postMessage arms use
Worker / parentPort directly. Browsers: the mailbox runs on a defineWorker() handle and its ctx; postMessage arms on a plain module Worker.

## Cells, each in both directions (main -> worker, worker -> main)

| Cell | Type | Capacity | Record | Load |
|---|---|---|---|---|
| F1 | i32 | 1024 | 4 words | flat out |
| F2 | f64 | 1024 | 4 words | flat out |
| S64-4K-8, S64-4K-full | i32 slab, 4 KiB slots | 64 | 8 words / 1024 words | flat out |
| S64-16K-8, S64-16K-full | i32 slab, 16 KiB slots | 64 | 8 / 4096 words | flat out |
| S1024-4K-8, S1024-4K-full | i32 slab, 4 KiB slots | 1024 | 8 / 1024 words | flat out |
| S1024-16K-8, S1024-16K-full | i32 slab, 16 KiB slots | 1024 | 8 / 4096 words | flat out |
| SC | i32 | 1024 | 4 words | flat out, consumer burns about 2 us (nominal) per record |
| FR | i32 | 16384 | 4 words | paced: 1,000 records are due every 4 ms |

Slab lanes have words: 0. On the 8-word rows postMessage sends 8 words, not the slot. The producer writes the id into the first and the
last word and leaves the rest; the consumer checks both and adds up the record (every 16th word above 64 words, one per 64 bytes).
Browsers run F1, F2, S64-4K-full, S64-16K-full, SC, FR.

Flat out: the producer sends up to 1,024 records or until one is refused, then gives the event loop one turn (setImmediate in Node, a
MessageChannel message in a browser), for T = 300 ms. An unbounded arm also stops at 1 GiB of payload sent: its backlog is memory.
FR: producer and consumer loops run on setTimeout(4); a consumer on a browser's main thread uses requestAnimationFrame. A refused record
stays due. Same T.

## One run

- Node: every (cell, direction, arm, round) is a fresh process with one worker, so no arm runs on another arm's type feedback. Browser: a
  fresh same-origin iframe and worker per run; iframes share one main thread and one heap, which is a limit.
- The consumer stamps the clock at every 256th record (16th in slab cells) into a preallocated array. The first 20% of the delivered
  records are warm-up. records/s = records between the first stamp after warm-up and the last stamp / the time between them.
- The run ends when delivered = sent, and delivered must be unchanged 20 ms later. No progress for 30 s = timeout.
- Order: arms rotate by one per round, and every second round is reversed; cells are visited in full once per round.
- K = 7 rounds per full run (browsers 5). At least 3 full runs, each started by itself.

## Measured

Node: records/s; CPU per record on the producer thread, the consumer thread (process.threadCpuUsage) and the whole process
(process.cpuUsage, which adds GC and compiler threads); GC events by kind and bytes allocated on the JS heap, per isolate, per million
records; refusals; largest backlog (from producer and consumer stamps); growth of the process's peak memory.
Bytes allocated: see "Allocation method". Memory outside the JS heap (array buffers, message queues) is not in it; peak memory shows it.
Browsers: records/s and long frames (gaps between requestAnimationFrame callbacks on the main thread above 50 ms, count and longest).

## Statistic

Per full run: for each cell, direction and metric, the median over rounds of each arm, and the median of the per-round ratio arm /
mb-shared. Published: the lowest and highest of those run medians over ALL full runs, never a single number, worded as a measurement.
Primary metric: records/s; in FR, where the rate is fixed, CPU per record of the whole process (browsers: long frames, no ratio).

Reading of a ratio range, records/s (CPU: mirrored):
- mailbox ahead: the whole range is below 0.90. postMessage ahead: the whole range is above 1.10. Otherwise: no clear difference.

## What counts as no result

1. A child with a lost, repeated, reordered or damaged record, a wrong total, a timeout or a crash: that arm has no result in that cell and
   direction, and the reason is published. No round is dropped or run again. A loss on a mailbox arm stops the lane: an engine finding.
2. A/A: if in any full run the median ratio mb-shared-aa / mb-shared of a metric is outside 0.90 to 1.10, that metric has no result in
   that cell and direction. The row says so.
3. Slow control: if in any full run mb-shared-slow / mb-shared is not below 0.90 in records/s (above 1.10 in CPU per record), that
   metric has no result there: the bench could not have seen a slowdown.
4. Harness controls, run at the start of every full run, each must FAIL its check: an arm that drops one record, one that sends one twice, one that
   swaps two, one that damages the last word, and one that allocates an object per record (must read at least 16 bytes per record more than
   mb-shared). A control that passes voids the run.
5. FR: an arm that delivered under 95% of the records that were due "did not keep up"; its CPU has no ratio.
6. Host: runs go through quiet-lock `run --strict`. 75 and 76 are no verdict and are not retried for a 0: PENDING. The harness also looks for another
   `node` at 10% CPU or more once per round; a run that saw one is PRELIMINARY as a whole and does not count towards the three.
7. The number of full runs is not extended because of what they show. If a run is added, all runs are published.

## Hosts

Apple M4 Pro, 12 cores, 24 GB, macOS; the installed Node (version in every log). Playwright's Chromium 151 and Firefox 153, headless,
over http://127.0.0.1 with COOP / COEP. Chrome and Safari: by hand by the maintainer with the same page; a cell nobody ran says "not run".
Not measured: latency, x64, Linux, several lanes at once, pages without COOP / COEP (there the mailbox is the mb-transfer arm).

## P4 (slot sizes that are a power of two)

mb-shared against mb-shared-pad, slab cells. Same rule as 2026-12-13: it "matters" where mb-shared-pad is at least 1.15 times as fast in
every full run with A/A inside 0.95 to 1.05. The result is advice for the docs at most; the engine is frozen.

## Settings fixed by smoke runs

Smoke runs check that the harness works; their numbers are not published and choose nothing but these two, entered under "Changes" before the first timed
run: the burn of mb-shared-slow per cell (aim: 0.5 to 0.8 of mb-shared's records/s), and the iterations that make SC's 2 us.

## Allocation method

FILLED IN BELOW UNDER "Changes" BEFORE THE FIRST TIMED RUN, after a probe of what this Node reports.

## Changes

**C1, 2026-12-16, no timed run exists. Allocation method.** v8.getHeapStatistics().total_allocated_bytes, read on each isolate at go and at finish.
Probe (log kept by the maintainer): Node 26.8.2 has it on the main thread and in a worker; Node 22.23.5 and 24.22.3 do not, so the Node
host is the installed 26.8.2 (/opt/homebrew/bin/node) and nothing else. The counter moves in steps: two reads in a row differed by 44 to 204 KB
in the Node 26 builds probed. Bytes per record are therefore published with that resolution: a difference under (0.5 MB / records of the run)
reads "below what the counter can see", never "0". A clean lane's GC event count stands beside it.

**C2, 2026-12-16, no timed run exists (smoke and calibration runs only). Burns.** SC: 1750 iterations, about 2.1 us. Slow control, iterations on top:
F1 40, F2 40, S64-4K-8 240, S64-4K-full 390, S64-16K-8 240, S64-16K-full 1720, S1024-4K-8 42, S1024-4K-full 440, S1024-16K-8 52,
S1024-16K-full 2100, SC 950, FR 100 (chosen by CPU, its rate is fixed). Calibration, 5 runs per arm, 300 ms, host PRELIMINARY: log kept by the maintainer.
Seen there: a burn of 20 in F1 made mb-shared about 1.2 times FASTER, because the consumer then waits less often. So records/s of a flat-out
shared lane depends on how often the consumer runs dry; the text must say so.

**C3, same day, no timed run. Which metrics carry a ratio.** Rules 2 and 3 apply to the two metrics that carry a ratio and a reading: records/s and CPU per
record of the whole process. CPU per thread, GC events, bytes, refusals, backlog and peak memory are published as plain ranges with no ratio and no reading,
and the A/A copy's range stands in a column beside them. Reason: the slow control burns in the consumer, so it says nothing about the producer's thread,
and small counts (2 events against 3) leave a 10% band by chance.

**C4, same day, no timed run. FR has no records/s ratio.** Its rate is the offered rate in every arm, so the slow control cannot read slower there. FR publishes
"kept up" or "did not keep up" and the CPU ratio.

**C5, same day, no timed run. SC: an unbounded arm also stops at 1,048,576 records.** Without it pm-batch builds a backlog of about 17 million records and needs 35 s per
child to drain at 2 us each; that is half of the length of a full run and shows nothing more. records/s in SC is the consumer's speed, not the backlog's size.

**C6, same day, no timed run. Two details of the build.** An arm says where the next record is written, so pm-transfer and pm-batch fill the memory they send and pay for no
extra copy. The consumer writes its progress to a shared word once per stamp, in every arm: without it a long backlog on a browser-like main thread read as a
timeout.

**C7, 2026-12-16, no timed run exists. The engine under test moves.** Lane D found a regression of 72136e0 in frameChannel (LEDGER F22), and the maintainer ruled that it is
fixed before the release. The timed runs wait for that unit and name ITS commit and sha, entered here as a change of its own before the first run; ca947a41 is then only the build
the harness was made and smoke-tested on. If the diff touches the mailbox or the typed post / on path, the burns of C2 are checked again first.

C8 to C14: 2026-12-16, after the review of the harness (REJECTED; the review is kept by the maintainer). No timed run exists. The review's probes ran 3 to 5 rounds on a busy host; they
showed WHERE the bench was unfair and are not results.

**C8. pm-batch runs in the slab cells too.** The strongest postMessage arm was missing from 8 of 12 cells, which would have read "mailbox ahead" where someone who batches wins.
A message holds 256 records of 8 words, or 16 full-size ones. Each record is preceded by one word with its length, because records of different sizes are what a slab lane is for.

**C9. Every word of a record is written, and one arm gets a window.** The producer writes the id into every word (a loop up to 64 words, fill() above); the sampled sum is checked
against it. Unwritten payload made clone look slower than it is in the full-size cells. New arm pm-clone-window, full-size slab cells only: pm-clone with at most 64 records
under way; the consumer acknowledges every 32 by a message. It is bounded. No window in the other cells: the review saw no gain there. A batch with a window is not measured.

**C10. "Kept up" (rule 5, FR) is a matter of time.** For every arm: at least 95% of the records due were delivered by go + T + 50 ms, from the consumer's stamps. Before, an unbounded
arm could not fail it, since everything arrives some day.

**C11. FR gets an idle row.** CPU per record there is partly the two 4 ms loops. An arm "idle" (a shared lane, the same loops, no records) gives their CPU; it is printed
per record due, beside the others. The ratio stays on the whole cost and is therefore pulled towards 1: the text says so. Nothing is subtracted.

**C12. The slow control burns on BOTH threads,** the same iterations after each accepted record and in the consumer. With a burn in the consumer alone it was blind where the producer's copy
sets the rate (Firefox, full-size records). The tables of C2 are void; each of Node, Chromium and Firefox gets its own, by calibration at 300 ms, aim 0.5 to 0.8 of mb-shared's records/s
(FR: 1.25 to 2 times its CPU; browsers FR: no burn check, see C13). Another browser uses Chromium's table. C3 stands as it is.

**C13. Browsers.** Long frames get a control of their own: a run that blocks the main thread for 120 ms must count at least one. A run whose tab was hidden at any moment is left out as a
whole, like a PRELIMINARY one.

**C14. Said beside the tables, in every published text:** (a) an unbounded arm's records/s mixes the time it is being sent to with the time after its producer stopped, which favours postMessage; (b) in SC
an unbounded producer has stopped long before the end, while a mailbox producer keeps retrying on FULL, which its CPU includes; (c) a record on a mailbox lane is only valid
inside the callback: a consumer that keeps it pays a copy that a postMessage consumer does not; (d) 15 of 16 words of a full-size record are not checked.

**C15, 2026-12-16, no timed run exists. The burn tables of C12,** iterations on each thread, by calibration at 300 ms, 5 runs per arm and direction (log kept by the maintainer):

| | F1 | F2 | S64-4K-8 | S64-4K-full | S64-16K-8 | S64-16K-full | S1024-4K-8 | S1024-4K-full | S1024-16K-8 | S1024-16K-full | SC | FR |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Node | 30 | 30 | 220 | 500 | 220 | 1400 | 36 | 500 | 42 | 1300 | 950 | 45 |
| Chromium | 18 | 18 | | 450 | | 1400 | | | | | 950 | 45 |
| Firefox | 20 | 34 | | 320 | | 1300 | | | | | 950 | 45 |

Two details of C9 and C10 as built: a refused record is not written a second time, or only the bounded arms would pay for refusals; and "kept up" comes from stamps, which
bound the share from below and above: where the two bounds disagree the row says "may or may not have kept up" and has no CPU ratio. A part batch of pm-batch is copied once
(slice) before it is sent. Writing the whole payload is now a large part of the cost in the full-size cells, for every arm: the text says so.

**C16, 2026-12-16, no timed run exists. Full-size records: the consumer's work is a setting, so both ends of it are published** (Q-X1, ruled by the maintainer: "Publish both").
After C9 the producer wrote every word while the consumer read 1 of 16, and review 2 showed with probes that this setting alone turns the reading of several rows around
(review kept by the maintainer). We had therefore seen probe ratios of both variants when this was decided; that is why neither is dropped.
- The four cells S64-4K-full, S64-16K-full, S1024-4K-full and S1024-16K-full: the consumer reads EVERY word. Against C9 this moves the rows towards the mailbox.
- Four more cells, the same ids with "-light": the consumer reads 1 word of 16 (one per 64 bytes), as before. It moves the rows towards postMessage.
- Arms, loads, directions and rules are the same in both; mb-shared-pad (P4) runs in the full cells only. Browsers run S64-4K-full-light and S64-16K-full-light as well.
- In every published table a "-light" row stands directly under its full row, and the text beside them says that the winner can depend on what the consumer reads. No text quotes
  one of the two without the other.
- Burns: the tables of C15 stay for the full cells (review 2 read 0.52 to 0.69 there with every word read); the "-light" cells are calibrated like the others, entered as C17.
- C14 (d) now holds for the "-light" cells only: 15 of 16 words are not checked there.
Said beside the tables as well, from review 2: pm-clone-window's producer polls for acknowledgements where its user would wake on them, which understates that arm in Firefox; long
frames of the bounded arms include the harness's retry loop; writing (and in the full cells reading) the payload is a large part of the cost for every arm.

**C17, 2026-12-16, no timed run exists. Burns of the "-light" cells:** the same iterations as C15 gives the full cell, on every host. Calibration (300 ms, 5 runs per arm and direction,
host PRELIMINARY, log kept by the maintainer) read slow / mb-shared 0.55 to 0.74 there, and 0.50 to 0.69 in the full cells with every word read. Nearest to the edge of the aim:
Node S64-4K-full, worker -> main, 0.50. The rule of the pre-registration (below 0.90) is far from all of them.
Seen there: in Node and Chromium the shared lane itself was faster when its consumer read every word than when it read 1 of 16. Not looked into; C2 names the likely reason
(a consumer that is slower runs dry less often). The text does not explain it, it only shows both rows.

**C19, 2026-12-16, no timed run exists (C18 is kept for the commit and sha of the engine under test). A lane that sticks is no result.** records/s ends at the last stamp, so a lane that
stopped taking records early in the run still showed a high rate. New rule, flat-out cells, every bounded arm: the time from the producer's last stamp (go, if it has none) to go + T is its
tail. A tail above 50 ms, or above T / 2 where T is under 100 ms, makes the run invalid ("stuck"); rule 1 follows, and on a mailbox arm it stops the lane like a loss. Unbounded arms stop
by their byte or record cap and are not judged; FR has rule 5. Where 50 ms comes from: probes on the unchanged harness, 760 Node runs and 256 browser runs, 0 invalid: the longest tail of a healthy
lane was 1.3 ms in Node, 0.8 in Chromium, 4.3 in Firefox, the longest pause anywhere in a run 3.9, 6.3 and 20.1 ms (logs kept by the maintainer). Its control: a lane that takes no
record after the 20,000th must be caught as "stuck" and as nothing else. What the rule cannot see: a stall shorter than that at the end of a run. Every row carries its tail.
Also, nits b and c of review 3: a full log without its "-light" cells is left out with the reason (C16 wants the two together), and the P4 table says that the "-light" cells have no P4 row.

**C20, 2026-12-16, no timed run exists. One browser control sends longer.** The control "block-main-thread" holds the page's main thread for 120 ms. In a smoke run (T = 60 ms) with the consumer on the main thread that
makes the lane truly "stuck" by C19, so the control was caught for the wrong reason. It now sends for at least 300 ms. Full runs already do; the limit and the way the control is judged are unchanged.
An engine that takes nothing at all reads "empty" and "stuck", both, since C19 counts the tail from go when there is no stamp.

**C21, 2026-12-16, no timed run exists. A stall that recovers is shown, not judged.** Review of C19: a lane that stood still from its 20,000th record until 0.8 T and then went on reads valid, with a rate five times what it
delivered over T, because the standstill falls into the warm-up. So every flat-out row also carries pauseMs, the longest time between go and go + T in which the producer put down no stamp (from go to the first, between two, from the
last to go + T), and the report prints it for every arm as a plain range ("longest pause of the producer, worst round"): per run the LARGEST
over its rounds, not the median, which would hide it; with no ratio and no reading. There is no limit on it: a pause of the host looks the same as one of
the lane, and the longest seen in a healthy run was 20.1 ms. A published text does not quote a records/s whose row shows a pause above 50 ms without naming the pause.
Not seen by any rule: a standstill shorter than the producer's stamp grain can show.

**C18, 2026-12-17, no timed run exists. The engine under test** (C7) is commit 24cddcc, Worker.js sha256 6e2f80b2 (125,207 bytes): the fix of LEDGER F22, now B27. Its diff against ca947a41 has six hunks, all
in the ring producer of frameChannel(): the pool of returned buffers, the count at a hello, and produce(). The mailbox and the typed post / on path are byte for byte the same, and no arm of this bench uses frameChannel.
So the burns of C15 and C17 stand and are not calibrated again: C7 asked for that only if the diff touched one of those paths. The harness's checks passed on 6e2f80b2 on 2026-12-17 (Node 26.8.2, Chromium 151, Firefox 153).
The repository's HEAD at the runs is a later commit with the same Worker.js; every log carries both.

**Superseded lines, 2026-12-22, after the published runs. Pointers only: no rule, setting or number changes, and nothing above is edited.**
- The header, "Engine under test: HEAD 72136e0, Worker.js sha256 ca947a41": superseded by C18 (commit 24cddcc, 6e2f80b2), as C7 announced.
- Arms, pm-batch, "Fixed-record cells only": superseded by C8, it runs in the slab cells too.
