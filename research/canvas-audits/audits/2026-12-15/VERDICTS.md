<!-- scrubbed copy: private folder name x1, nickname of an outside agent x9 replaced by a <placeholder>; nothing else changed -->
# VERDICTS -- audit-w6b, verify session

Engine under test: pkg/Worker.js at dcc4f35, sha 1e3403c5. Paths below are relative to <private>/audit-w6b/.
Line numbers without a file name are lines of pkg/Worker.js.

## 1. Verdict

1. The 50 findings (30 fable, 20 <antigravity>) are 39 rows. All 39 are CONFIRMED by a case or a reading of my own; 14 were found by both.
   One row from the UNPROVEN lists (V50) is CONFIRMED too, so 40 rows in all. No row is PLAUSIBLE, none is REJECTED as a whole.
2. Five rows are high: V01 (a call() that never settles), V03 (the worker's own array is emptied), V02, V04 and V05 (a
   frameChannel that is dead or frozen with no error). All five are in released 1.4.0 as well. None is a regression.
3. The mailbox core held: no lost, repeated or reordered record, with one exception, V50: when the fallback ring cannot be
   allocated, accepted records vanish. The other mailbox rows are getters, texts and typings.
4. 23 rows need code in Worker.js, 17 only text, typings or a comment. The smallest fix was tried on a private copy for 21 of the
   23 (section 7): 19 rows HELD, V50 failed closed as meant, V22 needs another base. V41 was not tried; V05 needs a design.
5. Before the mailbox ships I would fix V01 to V05, V50, V20, V25 and the texts about the mailbox. The canvas rows can follow.

## 2. Start checks

- All 10 files of pkg/ are byte-equal to `git show dcc4f35:<file>`. `git log dcc4f35..HEAD` is empty: nothing moved.
- Ends of the reports: fable 2026-12-15 17:08 UTC, <antigravity> 2026-12-15 18:21:35 UTC.
- old/Worker-1.4.0.js is byte-equal in sha to Worker.js of 7558bac ("1.4.0;").
- Controls K1 and K2: HELD on the frozen engine and VIOLATION on the broken one, on 3 Nodes, in each of the 3 batches.

## 3. Table

Evidence: "3/3" = VIOLATION on Node 22, 24 and 26. "B" = shown in real Chromium 151 and Firefox 153 with no kit.mjs.
My case has the row's number (cases/V01-*.mjs and so on). Theirs ran unchanged beside it in batch 1, and all of them read
VIOLATION 3/3 too, except F032 on Node 22 (see V30). "1.4.0": does the released version have it.

| Row | Their ids | Class | Severity | Verdict | 1.4.0 | Evidence |
|---|---|---|---|---|---|---|
| V01 call() to an async handler with no value never settles | FAB-01, F01 | ENGINE | high | CONFIRMED | yes | 3/3, B |
| V02 ring loses its pool to a late or replaced consumer | FAB-02 | ENGINE | high | CONFIRMED | yes | 3/3, B |
| V03 a returned or replied array is moved out of the worker | FAB-03, F05 | ENGINE | high | CONFIRMED | yes | 3/3, B |
| V04 a shared consumer takes one SAB in its life | FAB-04 | ENGINE | high | CONFIRMED | yes | 3/3, B |
| V05 the producer goes shared alone (count, opt-out) | FAB-05, FAB-06, FAB-28c | ENGINE | high | CONFIRMED | yes | 3/3, B |
| V07 adoptCanvas() before spawn() loses the canvas | FAB-07, F11 | ENGINE | medium | CONFIRMED | yes | 3/3, B |
| V08 onCanvas() after an await never runs | FAB-08 | ENGINE | medium | CONFIRMED | yes | 3/3, B |
| V09 a second adoptCanvas() loses the canvas | FAB-09 | ENGINE | medium | CONFIRMED | yes | 3/3, B |
| V10 unwatch() inside onRecord does not stop the delivery | FAB-10 | DOC | medium | CONFIRMED | new | 3/3, B |
| V11 a manual pause is undone by the tab, `visible` is false | FAB-11 | ENGINE | medium | CONFIRMED | yes | 3/3, B |
| V12 fps / interval of onCanvas() ignored | FAB-12, F09 | ENGINE | medium | CONFIRMED | yes | 3/3, B |
| V13 the first dt is negative | FAB-29 | ENGINE | medium | CONFIRMED | yes | a rate, B only |
| V14 a "shared" frame consumer degrades in silence | FAB-13, F12 | DOC | medium | CONFIRMED | yes | 3/3 |
| V15 destroy() leaves the adoptCanvas listeners | FAB-14 | ENGINE | medium (leak) | CONFIRMED | yes | 3/3, B |
| V16 a view over a SAB cannot be sent or replied | FAB-15, F04 | ENGINE | medium | CONFIRMED | yes, worse | 3/3, B |
| V17 ctl.canvas typed non-null | FAB-16, F14 | TYPES | medium | CONFIRMED | yes | tsc + run |
| V18 the quick start copies each buffer | FAB-17, F19 | DOC | medium | CONFIRMED | yes | 3/3 |
| V19 esbuild --keep-names breaks the helpers | FAB-30 | DOC | medium | CONFIRMED | yes | 3/3 |
| V20 mailbox() on a destroyed handle: FULL for ever | FAB-18 | ENGINE | low | CONFIRMED | new | 3/3, B |
| V21 hasNew is true for a frame already read | FAB-19 | ENGINE | low | CONFIRMED | yes | forced 3/3, a rate |
| V22 `dropped` misses frames before the first read | FAB-20, F08 | ENGINE | low | CONFIRMED | yes | 3/3, B |
| V23 a listener that removes itself skips the next | FAB-21, F10 | ENGINE | low | CONFIRMED | yes | 3/3, B |
| V24 an old stop function stops the new loop | FAB-22 | ENGINE | low | CONFIRMED | yes | 3/3, B |
| V25 `mode` of a later consumer stays as configured | FAB-23 (a), F07 | ENGINE | low | CONFIRMED | new | 3/3, B |
| V26 `attached` true on a SAB the producer gave up | FAB-23 (b), F03 | ENGINE | low | CONFIRMED | new | forced 4 of 4, B |
| V27 the quick start's snapshot works once | FAB-24 | DOC | low | CONFIRMED | yes | 3/3 |
| V28 WorkerHandle typed as an exported class | FAB-25 | TYPES | low | CONFIRMED | yes | tsc + run |
| V29 the quick start does not compile under strict | FAB-26 | TYPES | low | CONFIRMED | not run | tsc |
| V30 "a burst wakes it once", "51 waits" | FAB-27 | DOC | low | CONFIRMED | new | 3/3, B |
| V31 capacity 2^29 is impossible | FAB-28a, F18 | DOC | low | CONFIRMED | new | 3/3 |
| V32 dpr is cut at 2, the README does not say so | FAB-28b | DOC | low | CONFIRMED | yes | 3/3, B |
| V34 "timer-driven" comment is wrong | FAB-28d, F20 | DOC | low | CONFIRMED | yes | read; rAF seen in V12 |
| V35 the demo the README names is not in the package | FAB-28e | DOC | low | CONFIRMED | yes | read |
| V36 a thrown value with no string form ends other calls | F02 | ENGINE | medium | CONFIRMED | yes | 3/3, B |
| V37 3-argument pushSlab() accepted with words >= 1 | F06 | TYPES | low | CONFIRMED | new | tsc + run |
| V38 "ends that differ in capacity are refused" | F13 | DOC | medium | CONFIRMED | new | 3/3, B |
| V39 typed onRecord callbacks are rejected | F15 | TYPES | medium | CONFIRMED | new | tsc |
| V40 frameChannel(stride) without capacity compiles | F16 | TYPES | low | CONFIRMED | yes | tsc + run |
| V41 frame counters break at 2^31 | F17 | ENGINE | low | CONFIRMED, half KNOWN | yes | 3/3, B |
| V50 records vanish when the fallback ring cannot be allocated | fable U1 | ENGINE | medium | CONFIRMED | new | 3/3, Chromium 3/3 |

Parts of findings that I do not accept:
- F02 names a thrown Symbol as a trigger. REJECTED: `throw Symbol("s")` rejects its own call cleanly (V36, both browsers).
- F03 says high. It is low: no record is lost, two getters are wrong. The half about a "shared" producer that stays REJECTED is
  KNOWN: decisions/0002-mailbox.md:726 "stays REJECTED (5)", and the JSDoc of mailbox().
- F06 says high. It is low: the call throws at once, with the lane unchanged.
- U1 says "nothing says so". Half right: the page gets an uncaught RangeError, but neither end of the lane tells the program.

## 4. The UNPROVEN lists

| Item | Verdict | Evidence |
|---|---|---|
| fable U1, the fallback ring cannot be allocated | CONFIRMED, row V50 | V50 (emulated) 3/3; V52 (real memory, Chromium) 3/3 |
| <antigravity>, a sleeping consumer and Node's exit | the README sentence HOLDS | V51: a child process ends by itself, code 0, both modes, 3/3 |
| <antigravity>, thread rate of F03 | not measured at the exact window | see V26 |
| <antigravity>, real `onmessageerror` | KNOWN: LEDGER F13, consequence in E7 | - |
| <antigravity>, tsc for F06, F14, F15, F16 | done | V17, V37, V39, V40 with TypeScript 5.9.3 |
| Safari, a tab that is really hidden, GC cost of waits (U6) | not taken | no loss, hang or memory in question, or no browser here |

## 5. One paragraph for each row

How the shim was ruled out: rows marked B run in real browsers on real Workers, and browser.mjs does not load kit.mjs. Where
a row has no B, the paragraph says why the shim cannot be the cause. V53 repeats ten Node rows that way in one case.

**V01.** README.md:132 "return a value / resolving promise (auto-replies when `reply` wasn't called)" against line 110,
`if (!replied && v !== undefined) reply(v);`. The handler ran, 50 later calls were answered, the promise stayed pending, and so
did its `_pending` entry. `async () => 7` resolves. An async handler that keeps `reply` and uses it later works today, so "always
reply" would break it: Q-A1. A sync handler with no value also hangs, but Worker.d.ts:42 documents that ("non-`undefined`").
Root 110. Files: Worker.js, test/Worker.test.js, README, d.ts, llms.txt.

**V02.** README.md:190 "Construction order doesn't matter". On a page without isolation the producer sends its `count` buffers
to nobody and has none left: `free` 0, 1,422 produce() in a row false, 0 new frames in 1.5 s. A consumer that is replaced takes
its buffers with it, with the same end. On an isolated page both programs work. Root 293-297 (sends with no consumer), 426-433
(dispose() keeps `display`), and no "lw:fc:hello" listener on the ring producer.

**V03.** README.md:132 says "return a value"; lines 55-61 put the buffer of any returned view into the transfer list. After one
call() the worker's array has length 0, and a 64-element array is emptied by returning `subarray(0, 2)` of it. The second call
rejects with DataCloneError; on 1.4.0 it hangs. Worker.d.ts:65 documents this transfer for send() only. call() copies its
payload in the other direction. fable calls this ENGINE, <antigravity> DOC: that choice is Q-A2.

**V04.** README.md:190 "the producer re-sends", README.md:124 "handle stays re-spawnable". After terminate() + spawn(), or
after the producer is replaced, the consumer showed generation 1 while the new producer published about 1,400 frames; `hasNew`
was false. The same programs work with mode "transfer". Root 332: `hdr ||` drops every later offer. A trap for the fix: a
repeated offer brings a new wrapper object of the same memory, so identity cannot be tested with `===`; it needs a token.

**V05.** README.md:168 praises `count: 3` for the producer, and README.md:191 offers `mode: "transfer"` "to opt out entirely".
With either on one end only, on an isolated page, produce() said true about 1,400 times and no frame ever arrived. The producer
reads mode "shared", which is a constant (249), so README.md:187 is wrong there too. Root: 236-249 (shared at construction, no
answer awaited), 326 (a "transfer" consumer does not listen), 333 (a mismatch returns in silence). CHANGELOG 1.3.0 says such a
handshake "is ignored", not that the channel is dead, so this is not KNOWN.

**V07.** README.md:401 "does the transfer and both of those". Before spawn() the element is transferred (1878), the message
goes to a post() that does nothing (1787-1789), and the element is lost: adopting it again throws InvalidStateError.

**V08.** Worker.d.ts:88 "The callback runs once". If onCanvas() comes after one await, the only "lw:canvas" message has been
dropped (98-101): the callback ran 0 times, with no error. Called at once, it runs.

**V09.** A second adoptCanvas() on a live worker transfers the new element, the callback is not called again (1660), and
`ctl.canvas` then names a canvas that nobody draws on. No error. "Runs once" is documented for the worker side only. Q-A4.

**V10.** README.md:302 "Records stay for `drain()` or the next `watch()`", the same in Worker.d.ts:529, against 1463, which only
clears `watching`, and the loops at 1277 and 1524, which do not read it. unwatch() inside record 1 of 8: 8 delivered, 0 left, on
both paths. The JSDoc at 2191 has it right: "a drain() that is running finishes". Q-A5.

**V11.** Worker.d.ts:587 "Force the worker's render loop to pause." After pause(), hiding and showing the tab once starts the
loop again: 0 frames, then 37 in 300 ms in Chromium, 18 in Firefox. `ctl.visible` reads false with the tab visible. Root: one
variable for the tab and for the program (1653-1654, 1669, 1894-1895). Limit: document.hidden was set by hand, as fable did.

**V12.** Worker.d.ts:595 gives the options to frame() and to onCanvas(). `onCanvas(cb, { fps: 5 })` ran 121 frames in 1 s in
Chromium and 60 in Firefox; `frame(fn, { fps: 5 })` ran 4. Root 1645-1648: only frame()'s own options count as a rate.

**V13.** Worker.d.ts:623 "receives the delta time in ms". Start: line 1622 reads performance.now(), and 1611 subtracts it from
the rAF time stamp, which can lie earlier. Rate with frame() called at once in the callback: Chromium 70 of 75 starts, Firefox 15
of 75 (down to -7.9 and -4.3 ms). With a start at a random moment: Chromium 32 of 300, Firefox 125 of 300. After pause() and
resume() 0 to 12 ms apart: Chromium 8 of 300, Firefox 116 of 300. The frames after the first: 0 of 3,600 and more. Node has no rAF,
so it cannot show this.

**V14.** README.md:191 and llms.txt:90 say that "shared" throws instead of degrading. 206-214 ask only whether this side can
share; 345 installs the ring listener in every mode. A "shared" consumer read the frames of a "transfer" producer, `mode`
"transfer", no throw. No browser run. The shim only carries the buffer, and the ring with the same listener works in browsers
(V06). It cannot throw later, at a time of its own, so I class it DOC; if Q-A3 A is taken, the refusal comes with it.

**V15.** README.md:125 "idempotent full teardown". After destroy() a window resize measured the element once more, and so did the
ResizeObserver: they hold the element and the handle. After adoption.dispose() both are 0. Root 1936-1942.

**V16.** README.md:429 allows "ArrayBuffer views". 38-40, 56-58 and 1769-1770 put `view.buffer` into the transfer list without
asking whether it is an ArrayBuffer. For a view over a SAB the reply rejects and send() throws, both with DataCloneError. The same
view inside an object works. On 1.4.0 the call() hangs instead.

**V17.** Worker.d.ts:606 `readonly canvas: OffscreenCanvas` against 1595, `var canvas = null`. Strict accepts `ctl.canvas.width`
on the returned control; it is null until the adoption arrives. Inside the callback the type is right.

**V18.** README.md:77 "fill an incoming buffer and transfer it straight back" against README.md:79 and :89: main sends a
Float64Array, and `new Float64Array(typedArray)` is a copy by the language's rules, so neither engine nor shim matters. 8,192
bytes are left behind per frame. Sending the `.buffer` makes the example do what it says.

**V19.** README.md:427 "minifying the library itself is safe". With esbuild --keep-names, with or without --minify, frameChannel,
onCanvas and mailbox die in the worker with ReferenceError (`t` or `__name` is not defined); call() alone works, and so does
--minify alone. Root 1687-1694: toString() of functions into which the bundler wrote its own helper. A ReferenceError for a name
that the text uses and does not define cannot come from the shim.

**V20.** README.md:125 "handle becomes unusable". mailbox() on a destroyed handle does not throw, push() returns FULL 200 of 200
times and watch() returns true. spawn() throws and call() rejects there. Root 1855-1857. README.md:367 covers terminate() only.

**V21.** Worker.d.ts:302 "not yet been read". Root 260-261: SEQ turns even before FRAMES moves. Forced schedule: a reader between
the two steps gets frame 2, then hasNew is true and gives frame 2 again (no kit.mjs in that half). Two real threads, producer
without a pause: 436 to 1,127 of about 5.5 million reads on Node 22 and 24, 415 of 4.2 million and 6,223 of 7.6 million on Node 26.
fable saw it in both browsers. The fix below cures readInto(); read() can still give a frame twice, so the typings should say so.

**V22.** README.md:194 "`dropped` still counts frames the consumer never saw". 5 published, only the fifth read: dropped 0 in
shared mode, 4 on the ring. Root 377 and 403, `if (lastFrame >= 0 && ...)`.

**V23.** Worker.d.ts:615-618. A listener that calls its own off() is spliced out of the array that is being walked (1638, 1666;
1640, 1671), and the next listener misses that event: both onResize and onVisibility, at the adoption itself, in both browsers.

**V24.** Worker.d.ts:623 "Returns a stop function." The first loop's function stopped the second loop: 31 frames, then 0 in
Chromium; 16, then 0 in Firefox. Root 1651: one `loopFn` and `loopStopped` for all loops of a control.

**V25.** README.md:326 "as configured until the two ends have agreed, then "shared" or "transfer"". The producer was refused once,
or is "transfer". The next consumer got all 50 records as messages and still read "auto" or "shared". Root: 965 (an answered
producer offers no more) and 1426 (the generation is taken from the record, `mode` is not). A consumer with no one before it is right.

**V26.** README.md:327 "`true` while this end uses the shared memory". Forced over an in-order, lossless transport: the first
consumer refuses, the producer's repeated offer is still on its way, the next consumer takes it. It then reads `attached` true and
mode "shared", while all 12 records come as messages and the producer reads false and "transfer". 4 of 4 schedules, both browsers.
No record was lost. Rate on real threads: 0 of 3,000 replaced consumers (V56), but those runs do not aim at the exact window, so
this is no upper bound. Two numbers of mine are void: the "real threads" line in V26 asks the producer before the ack can have
arrived, and V57 builds the first consumer too early, so the producer never repeats its offer. Root 955-966 with 1342-1364: a
refusal does not mark the memory.

**V27.** README.md:75 `reply(state.buffer, [state.buffer])`. The second snapshot rejects with DataCloneError and `state.length` is
0. That is what a transfer list means; only the example is wrong. The same detach is seen in browsers in V53.

**V28.** Worker.d.ts:109 `export declare class WorkerHandle`. Strict accepts the value import and `instanceof`; the module exports
VERSION, default, defineWorker, frameChannel and mailbox.

**V29.** TypeScript 5.9.3, strict: TS2722 at README.md:75 (`reply` may be undefined, Worker.d.ts:52) and TS2769 at README.md:79
(`buf` may be a view). The 1.4.0 typings were not compiled.

**V30.** README.md:317 "a burst wakes it once", README.md:389 "take 51 `waitAsync` calls", also llms.txt:193 and CHANGELOG.md:48.
Root 1196-1202: the pass arms as soon as the ring is empty. With the producer on a real thread, 50 bursts took 386 to 697 waits on
Node 22, 3,978 to 4,418 on Node 24 and 26, 1,455 to 2,044 in Chromium and 292 to 445 in Firefox. All 50,000 records came in order.
F032 reads HELD on Node 22 (240 and 302 waits) only because its limit is higher. decisions/0003 L10 limits its count to one thread;
the public texts do not.

**V31.** README.md:264 "a power of two up to 2^29" against 744, `cap * w * elt > 0x40000000`. The largest that can be built is
2^28 (i32, 1 word). Also in Worker.d.ts:348 and :359, llms.txt:173, the JSDoc at 2051 and the engine's own message at 736.

**V32.** README.md:418 "in device pixels (with `dpr`)" against 1869 and 1873. At ratio 3 a 100 x 50 element gives 200 x 100 and
dpr 2. `maxDpr` is in Worker.d.ts:579 and llms.txt:243, not in the README.

**V34.** README.md:413 "timer-driven" against README.md:419 "prefers `requestAnimationFrame`" and 1648. V12 counted 121 frames a
second with no option. The comment at 1641-1642 has the old text as well.

**V35.** README.md:101 and llms.txt:299 name demo/oscilloscope.html; package.json `files` has five entries and not the demo.

**V36.** README.md:132 "Throwing rejects the caller's promise", README.md:134 "`onError` is not called". A handler that throws
`Object.create(null)` makes `String(err)` throw at 67 or 73. An unrelated call() in flight was rejected and onError ran, in both
browsers. From an async handler the call() just hangs. Rare in practice, so medium and not high. LEDGER B11 covers a name or
message that cannot be cloned, which is another consequence.

**V37.** Worker.d.ts:503 "only on a lane with `words` 0" is a comment, not a type. Strict accepts pushSlab(src, 0, 2) with words 1;
it throws a TypeError, and the lane goes on, on both paths.

**V38.** README.md:376 and llms.txt:229 "two ends that differ only in `capacity` are refused as a size mismatch" against README.md:373
"not told apart on the fallback". With "auto" and "transfer" every record was accepted and delivered; only "shared" ends REJECTED.
Medium, because the wrong sentence hides a way to lose records (a larger producer overflows the consumer).

**V39.** Worker.d.ts:344 makes the view a union. An f64 lane with `onRecord(view: Float64Array, offset: number)` is TS2769, as a
method and as an arrow. It is the natural way to write the callback.

**V40.** Worker.d.ts:232 `capacity?: number`. Strict accepts frameChannel(8, { role }), and it throws "needs a positive stride and
options.capacity".

**V41.** Past 2^31 frames: `received` falls from 2147483645 to 0, `published` is negative, `dropped` stops. That `hasNew` stays
false is KNOWN (LEDGER F3, F-09, line 1463); the rest is not written there. Root 261, 412, 422. 60 frames a second need 414 days.

**V50.** README.md:211 "every accepted record is delivered **once and in order**". Line 1418 allocates the ring inside the message
listener at the first record. In Chromium with its ArrayBuffer memory used up: 6 accepted, records 4, 5 and 6 delivered, 1 to 3
gone, and 3 of the producer's credits stay spent. Firefox could not be exhausted (800 buffers), so it says nothing. Nobody is
told at either end. Medium: rare, but it breaks the one hard promise of the mailbox, and "fail closed" is the suite's law.

## 6. The five sentences that neither auditor tested

| Case | README.md "mailbox" | Result |
|---|---|---|
| W1 | :283 "its length and values are not checked" | HELD 3/3: a short `src` gives 0 or NaN on both paths, no throw |
| W2 | :333 "one per `drain()` that delivered something", and one message per record | HELD 3/3: 201 drains, 201 acks |
| W3 | :365 "Up to `capacity` records on each path" | HELD 3/3: worst seen 8 = 2 x 4 in about 1.5 million rounds |
| W4 | :391 push() reads the consumer's position "only when its own copy of it shows no free slot" | HELD 3/3, fixed and slab |
| W5 | :300 drain() "never waits" | HELD 3/3: producer never stops, at most 256 records in one drain |

<antigravity> has a case on the first sentence of line 365, not on this one. The claim comments in W4 (:395) and V30 (:392) name wrong
lines; :391 and :389 are right.

## 7. FIX BRIEF

Tried once: verify/probe/Worker.probe.js (built by probe/make.py from the frozen engine, +1,478 bytes). It shows that an idea
works. It is not a patch to land. 20 cases that read VIOLATION on the frozen engine read HELD on it, 3/3. Seven cases for "nothing
else breaks" read HELD 3/3: fable F021 (fuzz), F022, F045, F062, <antigravity> N007, my W2 and W3. The package's own tests did not run on it.

Units 1 to 5 all edit Worker.js: one after the other. Every gate below must fail on 1e3403c5. My cases are the models.

**Unit 1. Replies** (V01, V03, V16, V36). Worker.js, test/Worker.test.js. Answers needed first: Q-A1, Q-A2.
- V01: at 110 reply also when `v` is undefined and `fn.length < 2` (the handler never asked for `reply`).
  Gate: an async handler with no value resolves; an async handler that replies later still gives its own value.
- V03: in __reply use `transfer || []`: with no list the reply is copied.
  Gate: a returned array and a returned subarray keep their length in the worker, and a second call() resolves.
- V16: at 39 and 1770 transfer `view.buffer` only if it is an ArrayBuffer (__reply is cured by V03).
  Gate: a view over a SAB through send() both ways and as a reply, on a real thread.
- V36: String() inside try / catch, with a fixed text, at 67 and 73; also guard the reads of name, message and stack.
  Gate: throw Object.create(null) in call(), post() and async: own call rejected, another call untouched, onError not called.

**Unit 2. frameChannel, small** (V02, V04, V21, V22, V41). Worker.js, test/Worker.test.js, ADR 0001, torture.
- V02: the ring producer listens for "lw:fc:hello" and tops `free` up to `count`; a returned buffer is kept only below `count`.
  Gate: consumer built late, and consumer replaced 4 times, with crossOriginIsolated false: frames go on.
- V04: put a random token into the offer; while attached, take an offer with another token and start the counts again.
  Gate: terminate() + spawn(), and a replaced producer: generation 2 is read. A repeated offer changes nothing.
- V21: raise FRAMES before the second SEQ add. Say in the typings that read() can still meet the window.
  Gate: the forced order of V21. Check frame-tear.mjs and test 32, which match source text and order.
- V22: use 0 as the last frame when nothing was read: `if (f > max(lastFrame, 0) + 1) dropped += ...`. The probe took the count at
  the attach instead, and gave 3 in place of 4 on Node 24 and 26, so do not use that. Not tried in the new form.
- V41: compare with `!==`, count with `(f - last) | 0`, show `>>> 0`. Optional. Not tried. Gate: FRAMES seeded near 2^31.

**Unit 3. frameChannel refusal** (V05, and V14 with it). Needs Q-A3 and a planner pass: this is a design, not tried.
- The consumer answers a refused offer, also in mode "transfer"; an "auto" producer then goes back to the ring, `mode` follows.
- Gate: count 3 on one end, and "transfer" on the consumer, isolated: frames arrive. The shared produce() stays at 0 allocations.

**Unit 4. Mailbox, before it ships** (V50, V20, V25, V26). Worker.js, test/mailbox.test.js, ADR 0002, LEDGER.
- V50: try / catch around the allocation at 1418: kill(), then throw again. The producer gets RETIRED, `pending` is null.
  Gate: V50 with "no gap": delivered is a prefix of accepted, and push() returns 4. In the probe: 3 accepted, 0 delivered, then 4.
- V20: throw in WorkerHandle.mailbox() when `_dead`. Gate: V20; a lane between terminate() and spawn() must still work.
- V25: in the record listener, `if (pv === null) mode = "transfer"`. Gate: the four pairs of V25.
- V26: a consumer that refuses real shared memory of at least 384 bytes stores 1 in word 65. Gate: the four schedules of V26.
  This writes into memory that the consumer does not accept: have the reviewer look at it, and run mb-orders --long.

**Unit 5. Canvas** (V07, V08, V09, V11, V12, V13, V15, V23, V24). Worker.js, test/Worker.test.js. Needs Q-A4.
- V07, V09: throw before transferControlToOffscreen() when there is no worker, or when this worker has a canvas.
- V08: the runtime keeps one early "lw:canvas" and gives it to onCanvas() in a microtask. Merge early size and visibility messages.
- V11: a flag of its own for the program's pause, with its own message from the adoption. pause() then no longer calls onVisibility.
- V12: a rate given to onCanvas() counts as a rate in frame(). V13: a first dt below zero becomes 0.
- V15: terminate() and destroy() dispose the adoption. V23: walk a copy of the list. V24: stop only its own loop.
- Gates: one test each after my cases. Tests 21 and 24 use stand-ins; V13 and V23 were shown in real browsers only.

**Unit 6. Typings** (V17, V28, V37, V39, V40, and V29 if wanted). Worker.d.ts and a new compile test; no engine.
- V17 `| null` on the returned control only; V28 `export type`; V37, V39 and V40 by overloads or a type parameter on `type`.
- Gate: a strict compile of good and bad snippets. `npm run check` compiles only Worker.d.ts itself, so it cannot see any of these.

**Unit 7. Texts** (V10, V14, V18, V19, V27, V30, V31, V32, V34, V35, V38), after the engine units. README, llms.txt, d.ts,
CHANGELOG; V31 and V34 also change a message and comments in Worker.js, so do those two with the last engine unit (parity pins).
- V10 "a drain() that is running finishes"; V30 "both ends on one thread"; V31 2^28; V38 "in mode "shared""; V19 name keepNames;
  V18 send `.buffer`; V27 reply with a copy; V32 name maxDpr; V34 drop "timer-driven"; V35 say "in the repository".
- Gate: a test that builds an i32 lane of capacity 2^28 and is refused 2^29, and one that asks the quick start's snapshot twice.

## 8. Questions for the maintainer

RULED by the maintainer in chat, 2026-12-15, after this report was written:

| Question | Ruling | Effect |
|---|---|---|
| Q-A1 | A: resolve with undefined if the handler declares no `reply` parameter | unit 1 is ready |
| Q-A2 | A: copy a reply that has no transfer list | unit 1 is ready; CHANGELOG names it as a visible change |
| Q-A5 | A: correct the README and the typings, no engine change | V10 stays a text |
| Q-A6 | A: units 1, 2 and 4 first, with the mailbox texts and typings | see "Release scope" |
| Q-A3, Q-A4 | not asked yet | they block units 3 and 5 only, which come later |

Release scope, in this order, because units 1, 2 and 4 all edit Worker.js:
1. Unit 1: V01, V03, V16, V36.
2. Unit 2: V02, V04, V21, V22 (V41 optional).
3. Unit 4: V50, V20, V25, V26, and the engine's own text of V31.
4. Mailbox typings: V37, V39. They touch no engine file, so they can run beside units 1 and 2.
5. Mailbox texts: V10, V30, V31, V38, and the texts that units 1, 2 and 4 change. After those units are approved.
Later: units 3 and 5, and the other typings and texts (V14, V17, V18, V19, V27, V28, V29, V32, V34, V35, V40).

The questions as they were put:

**Q-A1. What should an async call() handler that ends with no value do?**
- A (my pick): resolve the call() with undefined if the handler does not declare a `reply` parameter. A handler that declares it
  keeps full control, as today. Cost: `(...args)` and `arguments` count as "does not declare it".
- B: always reply when the promise resolves. Simpler to explain; breaks handlers that keep `reply` for later.
- C: change no code, and document that such a call() waits for its timeout.

**Q-A2. Should a reply without a transfer list move the array or copy it?**
- A (my pick): copy. Nobody loses state in silence, and call() copies in the other direction already. Cost: one copy per reply of a
  large array for callers that relied on the move; they add a transfer list. A visible change for 1.4.0 users.
- B: keep the move and document it in README, typings and llms.txt. No change for anyone; the trap stays.

**Q-A3. What should a frameChannel do when the two ends do not agree on count or mode?**
- A (my pick): the consumer answers, and an "auto" producer goes back to the ring. A producer with mode "shared" returns false from
  produce(). As the mailbox does it. Needs a planner pass and the gates of the hot path.
- B: document that count and mode must be equal on both ends, and that otherwise no frame arrives. No code; the silence stays.

**Q-A4. What should a second adoptCanvas() on a live worker do?**
- A (my pick): throw before the element is transferred. Small and safe. A remounted view needs terminate() + spawn().
- B: call the onCanvas() callback again with the new canvas. Serves remounted views; changes "runs once" and needs a design for the
  old loop and its listeners.

**Q-A5. Should unwatch() inside onRecord stop the delivery that is running?**
- A (my pick): no, correct the README and the typings. The JSDoc has been right all along.
- B: yes, the loops test `watching` after each record. One more read in the hot loop, and a drain() called by hand must not stop.

**Q-A6. What goes into the release that brings the mailbox?**
- A (my pick): units 1, 2 and 4, and the texts and typings of the mailbox. Units 3 and 5 follow in the next one.
- B: all seven units first. The release waits for a design (unit 3) and for a larger canvas change.
- C: only the mailbox rows (unit 4 and their texts). The five high rows stay in a second released version.

## 9. Provenance

- Model: claude-opus-5-5. 2026-12-15, 18:25 to 19:05 UTC. One session; its context was summarized once, after batch 1.
- Node 22.23.5, 24.22.3, 26.8.2. Chromium 151.0.7922.34 and Firefox 153.0, headless, through playwright-core 1.62.1.
  TypeScript 5.9.3. Both tools are the copies in LiteHeadless. Nothing was downloaded.
- Runs, all by run-batch.sh:

| Batch | UTC | Cases | Rows | HELD | VIOLATION | ERROR, TIMEOUT |
|---|---|---|---|---|---|---|
| 1, results-1.tsv: 45 of mine, 49 of theirs | 18:32:52 to 18:41:37 | 94 | 282 | 19 | 263 | 0 |
| 2, results-2.tsv: rates, browsers without the shim | 18:45:33 to 18:48:30 | 8 | 24 | 4 | 20 | 0 |
| 3, results-3.tsv: the probe engine, and V57 | 18:50:21 to 18:59:23 | 32 | 96 | see below | see below | 0 |

- Batch 3: 28 cases HELD 3/3. Four did not: P-V06 (the two programs of V05, not in the probe), P-V22 (see unit 2), P-V50 and P-V52
  (their check asks for no loss at all; the probe fails closed instead, which is the intent).
- Lock: free at each start, no wait. Host QUIET each time (load1 1.41, 1.69, 1.24; baseline 1.34; 12 cores).
- My cases were written before I read the code of theirs, but after I had read both reports, as the prompt asks.
- Between batch 2 and 3 I gave my own browser.mjs a switch for the probe engine. Its default is the frozen engine.
- Before batch 2 a syntax check of mine hung (an esbuild binary that waited for input). I stopped it and its shell, both mine, by
  PID. No case had started. esbuild is not Node; no Node ran outside the harness.
- At the end the six shipped files in the repository are equal to pkg/, HEAD is dcc4f35, and `git status` shows only `.idea/`,
  as before.
