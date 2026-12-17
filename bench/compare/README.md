# compare: lite-worker beside postMessage, Comlink, ringbuf.js and sabcom

Six scenarios, each library used as its own documentation shows it. REPORTED tier: it gates nothing. The rules (arms, settings, statistic, controls,
what counts as no result) were fixed before the first published run and stand in [PREREG.md](PREREG.md), every later change with its date and reason; this file says how to run it and how to read it. No result numbers here.
A row where lite-worker loses or ties is printed in the same table, in the same words, as one where it wins.

## Who, and what their own README says they are for

| Package | Version | Licence | Its own words | Where it does not fit |
|---|---|---|---|---|
| lite-worker | this repository | MIT | a worker made from a function: calls, and a bounded record lane (`mailbox`) | - |
| `postMessage` | the platform | - | the baseline, one record per message and in batches | - |
| comlink | 4.4.2 | Apache-2.0 | "an RPC implementation for `postMessage` and ES6 Proxies": calls | a stream of records (scenario 1: not its job) |
| ringbuf.js | 0.4.0 | MPL-2.0 | "A thread-safe wait-free single-consumer single-producer ring buffer for the web", with helpers for audio | calls (scenario 2: not its job) |
| sabcom | 0.1.232 | Apache-2.0 | "Bidirectional channels with synchronous and asynchronous APIs" on a `SharedArrayBuffer`; the caller encodes to bytes | - |

A scenario that is not what a library is made for is no defeat of that library. In scenarios 3 to 5 comlink runs with one awaited call per record, because that is what its user would
write; no comparison of speed is made of it. piscina and workerpool are pools, another job: see lite-worker-pool.

## Get the three packages

They are no dependencies and not in this repository. Fetch them by hand into one folder and give it as `--libs`. In a new empty folder, for each:

```
npm pack comlink@4.4.2
openssl dgst -sha512 -binary comlink-4.4.2.tgz | openssl base64 -A
tar -xzf comlink-4.4.2.tgz            # makes package/ ; rename it to <libs>/comlink
```

| Package, for `npm pack` | File | sha512 it must print | Folder |
|---|---|---|---|
| `comlink@4.4.2` | `comlink-4.4.2.tgz` | `OxGdvBmJuNKSCMO4NTl1L47VRp6xn2wG4F/2hYzB6tiCb709otOxtEYCSvK80PtjODfXXZu8ds+Nw5kVCjqd2g==` | `<libs>/comlink` |
| `ringbuf.js@0.4.0` | `ringbuf.js-0.4.0.tgz` | `Y3BCsmTw/Ns70UAz2oVyMlaga+Sxac+fW8sXgdyiW75+ZtG4xh3cCSfBArzDK/s2FFZ67KzjFOu5ggKqqLaKmg==` | `<libs>/ringbuf` |
| `sabcom@0.1.232` | `sabcom-0.1.232.tgz` | `dyIPy+wQyjNZlbjtyMxIVka+J2FhNMtAj4T8Tp1hTNwZCZF4ec9QFC3K2mRkHB7W8rOS2OONjInV5URiCtZKNA==` | `<libs>/sabcom` |

`libs.mjs` holds the sha256 of every file that is loaded. A missing or changed file is refused by name, and the text then says how to fetch the package.

## Run it

`--engine` is the absolute path of the `Worker.js` to measure, `--libs` the folder above. Neither has a default: what was measured is always named.

```
E="--engine <abs path of Worker.js> --libs <abs folder>"
P="--playwright <abs path to playwright-core/index.mjs>"

node bench/compare/run.mjs $E --out <dir>                                       # scenario 1, Node
node bench/compare/browsers.mjs $P --browser chromium $E --s 1 --out <dir>      # scenario 1, a browser
node bench/compare/browsers.mjs $P --browser chromium $E --s 2 --out <dir>      # scenario 2, browsers only
node bench/compare/stall.mjs $E --out <dir>                                     # scenario 3, Node
node bench/compare/browsers.mjs $P --browser chromium $E --s 3 --out <dir>      # scenario 3, a browser
node bench/compare/browsers.mjs $P --browser chromium $E --s 4 --out <dir>      # scenario 4, browsers only
node bench/compare/browsers.mjs $P --browser chromium $E --s 5 --out <dir>      # scenario 5, the page with the two headers: its control
node bench/compare/browsers.mjs $P --browser chromium $E --s 5 --plain --out <dir>   # scenario 5, the page without them
node bench/compare/size.mjs $E --esbuild <abs path of esbuild/lib/main.js>      # scenario 6: prints its own table

node bench/compare/report.mjs <dir>/*.jsonl                                     # the tables of 1 to 5 (--json for the data behind them)
```

(In zsh write `${=E}` and `${=P}`, or type the options out.) `--browser firefox` the same way. Every command of scenarios 1 to 5 takes `--smoke`: short, good for "does everything work here?", never for a table;
`report.mjs --smoke` shows it, headed NOT A RESULT. playwright-core and esbuild must already be on the machine; nothing here installs or downloads one.

| Command | More options |
|---|---|
| `run.mjs`, `browsers.mjs --s 1` | `--cells F1,FR`, `--arms`, `--dirs mw,wm`, `--rounds`, `--ms`; as in `bench/mailbox-ab` |
| `browsers.mjs --s 2` to `--s 5` | `--arms rb,sab`, `--reps 3`; `--s 2` also `--slow 20000`, the turns of the slow control's loop |
| `stall.mjs` | `--engine`, `--libs`, `--reps 3`, `--arms`, `--out`, `--smoke` |

By hand, in any browser: `node bench/compare/serve.mjs $E --out <dir>` prints two addresses on 127.0.0.1. Open the first with `?s=1` to `?s=5`, the second, the page without the headers, with
`?s=5`. Click Run and keep the tab in front until it says done; a run with a hidden tab does not count. Reload for the next one. Ctrl-C stops the server.

Scenarios 1 and 2 are timed: they need a quiet machine and at least 3 full runs per host. In this suite each command goes through
`node ~/.claude/hooks/quiet-lock.mjs run --strict "<label>" -- <command>`, which tells the run the state of the host; without it the log says so and is left out. The host's state is taken
when the command starts. Scenarios 3 to 6 are counts and sizes and may run on a busy machine. Each cell of 3, 4 and 5 needs 3 runs.

The harness checks itself: `node bench/compare/check.mjs $E --esbuild <abs path> $P`.

## The scenarios, and what each cannot see

**1. A steady stream of small records.** Records of 4 words, flat out (F1) and 1,000 every 4 ms (FR), in both directions: records/s, CPU, garbage. The method is that of `bench/mailbox-ab`; read its README first.
- Bytes per record contain the harness's loop and V8's warm-up, in every arm: 18 to 30 MB per run, with a producer that does nothing too. Compare two arms, never take one number as what a library allocates.
- rb's consumer polls, because ringbuf.js has no wake-up. Its CPU includes empty polls, and what a user pays while nothing arrives is not measured.
- A mailbox lane has no batch push, so rb-batch and sab-batch have no counterpart on it.
- sab-sync and sab-sync-batch block the main thread. Node allows that, a browser's page does not.
- It does not see latency, several lanes at once, or records of another size.

**2. One occasional call with a reply.** Main sends four numbers, the worker answers with their sum, one call every 5 ms. The code of each arm is in `snippets/`, as its user would write it; the same files are run and
counted. It does not see many calls at once, large arguments, transfer, errors in the handler, the time to start a worker, or how pleasant an API is. A browser's clock has steps, so a short time is coarse.

**3. The consumer stalls, the producer does not.** The worker is blocked for 6 s; the producer goes on offering, up to 1,000,000 records. It shows when an arm refuses, how its user is told, and in Node what the waiting
records cost in memory. The 6 s are more than sabcom's default timeout of 5 s, so that its own way of telling the producer is seen. The producer's own loop is in every number: an arm that refuses every record reads the same
growth as mb-shared and rb, an open call almost none. Small values are not a library's and do not compare; memory allocated before the stall is not counted. So the table prints a growth below 8 MB as "under 8 MB"; the numbers
are in the log and in `--json`. It does not see a consumer that is only slow, and the heap of a blocked worker cannot be read: the growth of RSS shows it. A sleeping machine reads as a timeout.

**4. The worker ends mid-stream.** 40,000 records. After 20,000 were taken the owner calls `terminate()` and starts a new worker (a); or the worker calls `close()` on itself at its 20,000th and tells nobody (b). Every arm uses
what its API offers and nothing hand-made on top. Way a: the mailbox is drained every 4 ms, so up to one such step more can be lost with it; ringbuf.js is drained the same way, but its new worker reads on in the same ring. postMessage, sabcom and Comlink
wake by themselves. Whether the producer is told rests on one record, offered after `terminate()`. A damaged record counts as lost as well, because its id cannot be trusted. An error that a library's own call or its worker
gives before the worker's end or after the new worker's start is a result: the row quotes it and says when it came, the producer stops there, and nothing is run again. An exception in this folder's own arm file on the main thread cannot be told from its library's and reads the same.
Whether each worker got its records in order is in the row. It does not see a worker that crashes or hangs, or which records were lost beyond their number.
"Lossless" is said of a mailbox lane only, and holds while both ends live: at an abrupt end of the consumer up to CAP records per path, 2 x CAP around a switch to messages, can be accepted and never delivered;
what was delivered is always a prefix. CAP is 16,384 in this scenario, and `mb-shared` and `mb-transfer` never switch, so for them it is one path.

**5. A page without COOP and COEP.** Each arm is built as its documentation shows and moves 1,000 records, or makes 100 calls. It works (everything arrived, whole, once and in order, and every call was answered), refuses with an
error, or breaks. It does not see speed on such a page, and not whether an application could have tested `crossOriginIsolated` first. A plain page without its control, the same arms with the headers, has no verdict.

**6. Cost to adopt.** Minified and gzipped sizes by one esbuild, runtime dependencies, what has to be set up. Comlink, ringbuf.js and sabcom ship an ESM build and a CommonJS or UMD build, lite-worker an ESM one only; the sizes
are of the ESM build of each. Another bundler gives other sizes.

## How to read a row

- A range is the lowest and the highest run, never an average. In 3 to 5 one number means that every run gave it; "x in 2 of 3 runs" means that they differ. "works" alone needs every run.
- Scenario 2: a run's value is the median of its rounds, its ratio the median of the ratios to `lw-call` round by round. "`<arm>` ahead" needs every run outside 0.80 to 1.25; anything else is "no clear difference". The
  A/A copy (the same code under another name) must stay inside that band and the slow control above it, or the host has no table.
- "not run": nobody ran that cell. "not its job": the library is not made for it. "no result (why)": it ran and does not count. No cell is empty.
- A loss, a damaged record, a refusal, an error is a result in 3 to 5, and an error is quoted as it came. An invalid run, one without a result, is named below the tables with its reason and is one to repeat.
  On a mailbox arm in 3 to 5 it is more than that: a mailbox run without a result is an engine finding until it is shown to be the harness's fault, as a hidden tab shows it.
- "Write timeout" from sabcom: a known possible cause is a wake-up that 0.1.232 can lose, when a writer begins to wait on a ring that is already empty. A reader that stopped gives the same text.
- `report.mjs` names every log it leaves out: a control that was not caught, another engine or harness than the other logs, no end line, a line it does not know,
  a result that contradicts itself, a result of an older harness. One report has one engine and one harness, those of most logs, scenario 1 included. Logs of two builds in equal number: none counts.
- It exits 1 when nothing counts in a scenario it was given (in 2: no host has a table), and 1 with a line STOP when a mailbox arm repeats, damages or reorders a record, loses one in 3 or 5, or more than CAP in 4, gives an error in 4, or has an
  invalid run in 3 to 5 for another reason than a hidden tab, in any log given: that is a finding about the engine.

## Files

| File | Holds |
|---|---|
| `libs.mjs` | the three packages: versions, sha512 and sha256, the loader that refuses a changed file |
| `arms/` | the arms of ringbuf.js and sabcom and the registry; the mailbox and postMessage arms are the files of `bench/mailbox-ab` |
| `run.mjs` | scenario 1 in Node, and the facts in the first line of every log |
| `serve.mjs`, `page.html`, `browsers.mjs` | the page on two ports, with and without the headers; the same page headless |
| `scenes.mjs` | the page of scenarios 2 to 5: controls, then runs, a fresh iframe each |
| `calls.mjs`, `snippets/` | scenario 2 |
| `stream.mjs` | scenarios 3 to 5 |
| `stall.mjs`, `stall-child.mjs` | scenario 3 in Node |
| `size.mjs` | scenario 6 |
| `report.mjs` | logs in, tables out |
| `check.mjs`, `checks/` | the checks of all of the above |
