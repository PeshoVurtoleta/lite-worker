# mailbox-ab: the mailbox against postMessage

For records that must all arrive, in order, on another thread: records/s, CPU and garbage on a `mailbox` lane and on
`postMessage`. REPORTED tier: it gates nothing. The rules (arms, cells, statistic, what counts as no result) were fixed before
the first timed run and stand in [PREREG.md](PREREG.md), every later change with its date and reason; this file says how to run it and how to read it. No result numbers here.

## Run it (Node)

```
node bench/mailbox-ab/check.mjs                 # the harness itself, about 1 minute
node bench/mailbox-ab/run.mjs --smoke           # 1 round, 60 ms per run: does everything work here?
node bench/mailbox-ab/run.mjs --out <dir>       # one full run; prints its length first; quiet machine, at least 3 of them
node bench/mailbox-ab/report.mjs <dir>/*.jsonl  # the tables (--json for the data behind them)
```

It needs a Node with `v8.getHeapStatistics().total_allocated_bytes` (26.8 has it, 22 and 24 do not); `run.mjs` exits 2 without it.
A full run counts only if the host was quiet. In this suite: `node ~/.claude/hooks/quiet-lock.mjs run --strict "<label>" -- node
bench/mailbox-ab/run.mjs --out <dir>`; it tells the run the state of the host through `QUIET_LOCK_HOST`. Without it the run is
marked PRELIMINARY, and `report.mjs` leaves it out by name. On macOS `run.mjs` keeps the machine awake while it runs.

`run.mjs` options: `--engine <abs path>`, `--rounds 7`, `--cells F1,SC`, `--arms mb-shared,pm-batch`, `--dirs mw,wm`, `--ms 300`, `--out <dir>`,
`--smoke`. Anything but the defaults is a partial run, good for looking, not for a table: `report.mjs --smoke` shows it, headed
NOT A RESULT. Exit codes: 0 done, 1 a control was not caught or a run was invalid, 2 usage. `report.mjs` exits 1 when no run counts, or when a
mailbox arm lost records, took none, got stuck, stopped or died in any log it was given: that is a finding about the engine, and it says STOP.

## Run it (a browser)

By hand, in any browser. The numbers come from the browser you open, so the machine must be quiet here too:

```
node bench/mailbox-ab/serve.mjs --out <dir>     # prints the address: http://127.0.0.1:8377/bench/mailbox-ab/page.html
```

1. Close other tabs and programs. Open the address in the browser; it must be `127.0.0.1`, not `localhost`.
2. For a smoke run first, add `?smoke=1` to the address. For a full run open it as it is.
3. Click Run and keep the tab in front until it says done. While the tab is hidden the page waits, but a log whose tab was hidden at any moment
   is left out as a whole: start again.
4. The log is in `<dir>/run-<stamp>-<browser>.jsonl`. The same text is in the box on the page, with a Copy button.
5. Reload the page for the next full run; at least 3 per browser. Then stop the server with Ctrl-C.

In this suite, start the server through `quiet-lock.mjs run --strict "<label>" -- node bench/mailbox-ab/serve.mjs --out <dir>`: the lock is then
held until Ctrl-C, and the logs can count. Its verdict is taken when the server starts; later only load and busy `node` processes are
recorded, once per round.

Headless, with a playwright-core that is already on the machine (the bench neither installs nor imports one by name):

```
node bench/mailbox-ab/browsers.mjs --playwright <abs path to playwright-core/index.mjs> --browser chromium --smoke
node bench/mailbox-ab/browsers.mjs --playwright <abs path to playwright-core/index.mjs> --browser firefox --out <dir>
node bench/mailbox-ab/check.mjs --playwright <abs path to playwright-core/index.mjs>     # the browser part of the checks, about 2.5 minutes per browser
```

It takes the options of `run.mjs` (5 rounds here) and, for calibration, `--slow F1:40,SC:950`; the page takes `cells`, `arms`, `dirs`, `rounds`, `ms`, `slow` and `smoke=1` in its address. The page
refuses to start when it is not cross-origin isolated or when its tab is hidden. `report.mjs` reads these logs and never puts two
browsers, or a browser and Node, in one table. `serve.mjs` listens on 127.0.0.1 only and gives out the files of this folder, `Worker.js` and
the facts the first line of a log needs.

## Files

| File | Holds |
|---|---|
| `cells.mjs` | the cells, the settings, the burn tables of the slow control: Node, Chromium (and any other browser), Firefox |
| `side.mjs` | the producer and the consumer of one run, the same body for every arm |
| `arms/` | one file per arm or family; `arms/index.mjs` is the registry |
| `controls.mjs` | five controls per host, each with one known defect, and the check that each is caught for its own reason |
| `node-child.mjs` | one run in a fresh process: the main thread and one worker; prints one JSON line |
| `run.mjs` | controls, then rounds; writes `run-<stamp>.jsonl`, provenance first |
| `report.mjs` | logs in, tables out |
| `serve.mjs` | the page's server on 127.0.0.1, with COOP and COEP; writes the logs |
| `page.html`, `browser-side.mjs` | the page; one run = a fresh iframe and a fresh worker |
| `browsers.mjs` | drives the same page in a headless Chromium or Firefox |
| `check.mjs` | checks of all of the above |

`cells.mjs`, `side.mjs`, `controls.mjs`, `browser-side.mjs` and `arms/` import nothing from Node. What differs per platform comes in through `env`, described
at the top of `side.mjs`.

## Add an arm

A file in `arms/` that exports `arms = { "<name>": arm }`, and a line in `arms/index.mjs`:

```js
{
  name, bounded, transport,          // bounded: refuses when full; transport: "raw" (env.port) or "lite" (env.lite)
  slow: false, nodeOnly: false,      // slow: side.mjs burns the host's table value per record, on both threads
  supports(cell),
  consumer(env, cell, onRecord),     // -> { ready(), tick?(), dispose() }
  producer(env, cell)                // -> { buf, off, ready(), push(n), flush?(), dispose() }
}
```

- The harness writes each record into `buf` at `off`, then calls `push(n)`. An arm that sends fresh memory replaces `buf` after each push,
  so the record is built in place and the arm pays for no copy that its user would not write. `push` returns `false` when it did
  not take the record; the harness offers the same one again later and does not write it again, so `buf` and `off` stay as they are.
- Every word of a record is written with its id, in every cell. The payload an arm counts for is the record; a length word or any other
  framing is the arm's own cost.
- `onRecord(view, offset, n)` checks and sums one record. Call it directly, once per record, in order.
- `tick()` is called from the consumer's own loop in cell FR. `flush()` is called at the end of every turn of the producer.
- `finish()`, if the producer's end has one, may be async. It is called once, after the last record and before the end is announced: what `push()` has
  taken and the arm still holds goes out there.
- `awaited: true` on the producer's end: `push()` or `flush()` may return a promise. Then another loop runs, chosen before the clock starts: it
  awaits a promise and nothing else. The promise settles when the record is taken and rejects when it is not; `false` is a refusal, as above.
- `lib: "<name>"` on the arm: it needs a package, and gets its module as `env.libs.<name>`. No arm in this folder has one; see below.
- Write what a user of that API would write: no cost the others do not have, no shortcut they could not take.

## Arms from another folder

`bench/compare` runs its own arms through this harness. Without these options nothing here changes, and the commands above have none of them.

| Where | Option |
|---|---|
| a child's JSON (`runChild()`, `runControls()`) | `registry`: the address of a module with `ARMS` and `loadArm(name)`, like `arms/index.mjs`. `libs: { module, dir }`: the address of a module with `LIBS` and `loadLib(dir, name)`, and the folder of the packages. `libSha`: the sha256 the run must load |
| `startPage({ registry, libs, cells, search })` | the same two, the ids of the page's cells, and the query without what is that page's own |
| `startServer({ files, headers, page, facts })` | `files(path)`: an absolute path or null; the headers of every answer; the page's path; what `/host` says |
| `runBrowser({ serve })` | those four, passed on |

`loadArm(name, cfg)` in `side.mjs` loads an arm and its package, in the page and in Node. A package that `loadLib()` refuses, or another one than `libSha`, is an invalid run; the log
line of a good one has its `libSha`. With `libs` in the first line of a log, `report.mjs` leaves out a log with a row of another package, names the packages, and names each arm in
its reading. `notItsJob: { <name>: why }` there adds a row for a library that these cells are not made for.

## What the numbers are

- records/s: from the consumer's clock stamps, without the first 20% of the delivered records. An unbounded arm's rate mixes the time it is
  being sent to with the time after its producer stopped, which favours `postMessage`.
- `tailMs` in the log line of a run that came to its end (a crash or a timeout may leave none): from the producer's last clock stamp to the end of its time. The rate ends at the last stamp, so a lane that stopped
  taking records early would still show a high one. In a flat-out cell an arm that can refuse is `stuck`, and its run invalid, when `tailMs` is
  above 50 ms, or above half of the sending time where that is under 100 ms. A shorter stall at the very end is not seen. Unbounded arms stop
  by their cap and are not judged; FR has its own rule below.
- `pauseMs`, "longest pause of the producer, worst round": the longest time, from the start of the sending to the end of its time, without a clock stamp of the
  producer (one per 256 records, 16 in slab cells). Flat-out cells only. No rule judges it, so read it: a lane that stalls early, while the
  first 20% of the records are delivered, and then recovers keeps a high records/s, because the stall falls into the warm-up. Do not quote a
  rate beside a pause above 50 ms without naming the pause. For an unbounded arm it includes the time after its cap. A
  run's value in the table is the largest of its rounds, not their median, so a stall in one round shows.
- `pm-batch` sends 256 records in one message, or 16 full-size slab records, each slab record behind a word with its length. `pm-clone-window` is
  `pm-clone` with at most 64 records under way; it runs in the full-size slab cells only. Its producer polls for acknowledgements; its user
  would wake on them. In Firefox this understates the arm.
- `mb-shared-slow` burns the same number of iterations after each accepted record and in the consumer. The first line of each log names the
  burn table and the values that were used.
- CPU, GC events and bytes: from go to finish, warm-up included, on the producer's thread, the consumer's thread and the whole process.
- Bytes are the JS heap only, and the counter moves in steps: under 0.5 MB per run the table says "below what the counter can see".
- The producer gives the event loop a turn after 1,024 records or a refusal. In Node a turn itself allocates (a `setImmediate`), so an arm that
  takes more turns shows more bytes on the producer. `turns` in each log line is their number.
- Only records/s and the CPU of the whole process have a ratio and a reading. Everything else is a plain range, with the A/A copy (the same
  code under another name) beside `mb-shared` to show how far two equal arms differ.
- In FR the rate is the offered one, so the table says whether an arm kept up, not how fast it was: 95% of the records due must be there 50 ms
  after the producer's time is over. The consumer's stamps know that to less than 256 records; when 95% falls inside that gap the table says
  "may or may not have kept up", and the arm has no CPU ratio.
- `idle` (FR only) is a lane with the same two loops and no records. Its CPU is printed per record due, beside the others; nothing is
  subtracted, so the ratios there are pulled towards 1.
- In SC an unbounded arm stops after 1,048,576 records. `stop` in each log line says what ended the sending: `time`, `bytes` or `records`.
  A mailbox producer keeps trying again on FULL there until the time is over, and its CPU includes that.
- A record on a mailbox lane is only valid inside the callback. A consumer that keeps it pays for a copy; a `postMessage` consumer does not.
- The winner on full-size records can depend on how much of a record the consumer reads, so both ends are measured. In a `-full` cell it reads
  every word. In its `-full-light` twin it reads 1 word of 16 (one per 64 bytes); 15 of 16 words are written there but not checked.
  `report.mjs` prints the `-light` table directly after its full one, and leaves out a log that has only one of the two. Quote them together,
  never one alone.
- Writing the payload, and in the `-full` cells reading it, is a large part of the cost of a full-size record, for every arm.
- Browsers: records/s as above, and long frames: gaps of more than 50 ms between two `requestAnimationFrame` callbacks of the page, from go to
  the first callback after the finish. A control that blocks the main thread for 120 ms must show up in them. Long frames of bounded arms include
  the harness's retry loop. No CPU, GC or bytes there. The
  mailbox arms run on a `defineWorker()` handle and its `ctx`, the postMessage arms on a plain module Worker with `onmessage`.
- A browser's clock has steps (5 us in Chromium, 20 us in Firefox on an isolated page); the rate comes from the first and the last stamp.
- The largest backlog comes from the stamps of both threads. In Node it is too high by less than 256 records (16 in slab cells). In a browser
  the two clocks have coarse steps and it can read a few times the capacity of a lane, so `report.mjs` does not print it there.

## What it does not measure

Latency; several lanes at once; memory outside the JS heap, except through the growth of peak memory; other CPUs and systems than the
one named in the table. Every run is a young process with one lane: an application that has run for hours can behave differently.
In a browser the runs share one main thread and one heap, one after another; a page without COOP and COEP has no shared memory, there the
mailbox is the `mb-transfer` arm.
