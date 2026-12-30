# lite-worker -- the consolidated ledger

*Designs refused, defects found and fixed, gates that had to be given teeth, measurement traps,
and the short laws they produced. Nothing here is re-litigated without a **new mechanism** that
clears **every** gate the entry names.*

Scope: `@zakkster/lite-worker` (frameChannel, post / call / on, `mailbox()` since 1.5.0 and `mpmc()`
since 1.7.0); begun at ba40d8d (2026-12-13);
A11, B5, C4, D7 and F4 come from wave 2 (B3b-1, af7b911), A12 to A15, C5, D8 and F5 from wave 3.
A16, A17, B6, C6 to C9, D9, D10, E3 to E5 and F6 to F8 come from wave 3b (PR-1 ae59ab5, a24d22d).
A18, B7, B8, C10, D11, E6, E7 and F9 come from wave 3c, three commits of 2026-12-13, named here by
subject: W3C-1 "fix: frameChannel readInto() could return a torn frame on ARM", W3C-2 "fix: mailbox
fallback -- no record lost when post() delivers inside", W3C-3 "test: track M -- torture tier MO, the
thread-order checker".
A19, A20, B9, D12, E8 and F10 to F15 come from wave 3d (B3b-2, 9ce3052) and the first hosted CI runs.
A21, B10 to B12, D13 to D15, E9 and F16 come from wave 3e, two commits of 2026-12-14: 41ea17a (the handle
and the runtime) and W3E-G "test: the two hosted reds, and lite-gc-profiler 1.16.0".
B5a (slab lane, wave 4 lane I, c411d10, 2026-12-15): A2, C9, C11, D16, E4, E10 and F17 carry it.
C12, D17, D18, E11 and the D13 update come from wave 4 lane J (c5aa2c2: tier M7 and the reverse direction of L5). The
B7, D11 and D12 updates come from the hosted runs of 2026-12-14 on 723a789 (ci 49230746533, nightly 49230761520).
Wave 5 lane N folded these in (2026-12-15).
Wave 5, three commits of 2026-12-15: 1237b7a (this file, lane N), 03bbb99 (B6a, lane M: the slab legs of L3 to L6
and L9) and ac52340 (B5b, lane L: watch(), unwatch(), waitAsync). B13, C13 to C16, E12, F18, the B5b updates of A3,
A14, A15, C9 and C11, the updates of B4 and E11, and F17's closing come from them and from wave 6 lane O, folded in
on 2026-12-15. "B5b B2" is lane O's engine unit: comments and one fix in defer(), Worker.js 4ff6aa47, cbc2f4b.
C17, C18, D19, D20, the closing of C3 (2), the updates of C16, D11, D12 and E12 come from wave 6 (2026-12-15): 033870d (B6b,
lane P: tier M10, L5 d3 under a watched consumer, C10-r), ea1b8cd (the ci fix), bd2134c (the size budget) and the
hosted nightly and ci on ac52340; folded in by lane S. M5 was a design then; `mpmc()` is on main since
c047a70 (2026-12-23) and released in 1.7.0.
D21, the closing of D17 and the 2026-12-15 updates of C18, D10, D11, D15 and D18 come from wave 6 lane T (the torture
gates).
B14, C19, the closing of F18, the 2026-12-15 update of A5 and the end of C18 come from wave 6 lane R: 2032085 (test waits)
and 3c2fd5b (the F18 fix). The hybrid push() of A5 (c) was declined; no code came of it.
F19 and the 2026-12-15 updates of C3 and F3 (F-04) come from wave 6c lane V (typings and texts after the prerelease
audit, `.handoff/audit-w6b/`).
B15 to B22, C20, D22, E13, F20, the closing of B11's "Left over" and the citation in law 7 come from wave 6c: lane U's
d698aea (replies, send(), thrown values) and 67d4065 (mailbox), folded in by lane W.
A22, A23, B23 to B26, C21, D23, E14 to E17, F21, F22, the closing of F14 and V41 in F19 come from lane U's 72136e0 (frameChannel: replaced ends, lost
buffers, `dropped`), folded in by wave 7 lane D.
A24, B27, C22 and D24, the F22 closing and the 2026-12-16 update of E15 come from wave 7 lane F's 24cddcc (the fix of F22, Worker.js 6e2f80b2).
D25 to D31 come from the harness of wave 7 (lanes X, Y and V: da7217f, 8342cf0, 3581c41, 83cbd48), folded in by lane T1.
D32 and D33 come from the timed runs of wave 7 (lane T2, c812a5f), re-derived from its logs and folded in by lane Z.
F23 comes from the main session's probe of 2026-12-16 and lane T1's runs of 2026-12-17.
A25, A26, B28 to B30, C23, D34, E18, E19, the closing of F20, F21 and F23 (B30, B29, B28), the update of E15 and F24 come from
wave 8 lane A's 248426c (Worker.js a91fa9d2, 2026-12-19 and 2026-12-20). A27 to A30 and D35 come from wave 8 lane R's probes
of 2026-12-20 (no code of their own). B31, A31, C24, D36, E20, the updates of E14 (d) and E15, Q-A3 and the F19 rows V05, V41 and
V14 come from wave 8 lane E1's 5f02fe9 (Worker.js c176ce31). C25, the D22 update and the closing of F19's rows V17, V18, V19, V27 to
V29, V32, V34 (README), V35 and V40 come from wave 8 lane C's 14a1aff (tests, typings and the README texts). Folded in by lane E2 (2026-12-20).
B32, A32, A33, D39 to D41, E21, the closing of F19's nine canvas rows and V34's comment, and the rulings Q-E2-1, Q-E3-1 and Q-E4-1 come from the canvas fix of wave 8 lanes E2, E3 and E4 (Worker.js a33c42e0); folded in by lane E4.
A34, B33, B34 come from lane E5's aa3d5bc (R1, R12; DRAFTS.md), F25 to F28 from the audit-w8 verdicts of rows R8, R9, R13 and R15 (not fixed, Q-V1 / Q-V6 / Q-V7); B35, E22 and the correction of E21 come from the E-2 unit of lane E6 (Worker.js 80f542ed); folded in by lane E6.
B36 to B39, F29 and the closing of F25 to F28 come from wave 9 lane E's "fix: the frameChannel rows of the audit (R8 R9 R13 R15), mailbox F24" (Worker.js ab4be794, 2026-12-22).
B40, F30 to F35 and the closing of F24 come from the same commit (Worker.js 64dc30e0, 2026-12-22).
B41 comes from wave 9 lane E2 (Worker.js 8c37fbbe, 2026-12-22); C29, the updates of B34, B35, C28 and D40 from lane T's drafts; D42 and the update of D2 from lane D2's drafts; the corrected counts and wordings of that date from lane RV1's review (`.handoff/research-review/RV1/GAPS.md`); folded in by lane E2.
E23, F36 and the last limits of B41 come from the prerelease audit of 1.6.1 (`.handoff/audit-w9/final/verify/VERDICTS.md`); folded in by lane Z9.
F37 and F38 come from two rows that audit only read (U3, U5) and wave 10 lane T10's probes of 2026-12-23; the same lane corrected D39's title and the numbers and places of A8, A19, A22, B7, B28, C8, D32, D38 and E9.
C30, D43 and D44 come from wave 10 lane U1 (c047a70 and its review), the 1.6.1 runs of B28 and those of D44 from lane D10; the corrections of A33 and B28 and the logs named in C13 and C26 from lanes AR3 and AR4 (`.handoff/research-review/`); folded in by lane D10 (2026-12-23).
A35, C31, C32 and D45 come from the hand-backs of wave 10 lanes U2 (5cbf80d and its review) and DEP, F39 and the update of D43 from lane D11's probe, the correction of C10 from lane AR4; folded in by lane D11 (2026-12-23).
B42, C33, C34, D46, D47 and F40 to F42 come from the hand-backs of wave 10 lanes U3 (a81ca0b and its review) and WM; folded in by lane MQ (2026-12-24).
B43, B44, C35 to C39, D48 to D50, the updates of C3, C33 and D7 and the closing of F40 and F41 come from the hand-backs of wave 10 lanes U4 (264bf81, 6c0c679,
bf69be2) and T5 (8d59311); F43 and F44 from the same two, open; the run of F42 from lane D12; A36 to A38, C40, D51, E24 to E26 and the update of A4 from the design
of M5 (wave 9, lanes M and MP); folded in by lane D12 (2026-12-25).
C41 to C45, D52 to D54, F45, F46 and the updates of C35, D48, F43 and F44 come from the hand-backs of wave 10 lanes T6 (73fa709), BR (0f33f44) and U4c (parked, not
committed); folded in by lane D13 (2026-12-26).
B45 to B48 and the closing of F43 to F46, C46 to C48, D55, E27 to E30 and the updates of C42 and D48 come from the hand-backs of wave 10 lanes U4d (2f1f4f2),
U4e (345f313, 5dfa7a6) and D13, and from the probes of lane DQ; folded in by lane DQ (2026-12-26).
B49, C49, D56, E31, the closing of E30, and the updates of B45, C31, C39, C44, C47, D45, E26 and E28 come from the hand-backs of wave 10 lanes VM (the audit of mpmc(), re-run), DQ2 (07320cb),
C5 (5cb9dc5) and FX (5c78904), and from lane FD's own runs; folded in by lane FD (2026-12-27).
The 2026-12-27 updates of C3, C32, D2 and D42 come from wave 10 lane Z10 (the preparation of 1.7.0).
B50 and the closing of F42 come from wave 11 lane F42 (2026-12-28); the paths in B50 without a folder are under `.handoff/lanes-w11/F42/`.
B51, the closing of F39 and E32 come from wave 11 lanes F39 (2026-12-29) and F42 (E32, its qa runs); the paths in B51 without a folder are under `.handoff/lanes-w11/F39/`.
The 2026-12-30 updates of B50 and B51 come from the audit of 1.7.1 and wave 11 lane FA; their paths are given in full.
C50 and the 2026-12-30 updates of C32 and D42 come from wave 11 lane Z11 (the preparation of 1.7.1).
A39 and the ruling on a `vm` timeout in B50 (Q-F42-3) come from wave 12 lane IN (2026-12-30).
The B7 read-budget paragraph, C26 to C28, D37, D38 and the 2026-12-20 line of D11 come from wave 8 lane G's 5f9cd95 (tooling, no Worker.js); folded in by lane Z.

Sources: `git log`; `decisions/0001..0003`; `CHANGELOG.md`; `RESEARCH.md`; `ROADMAP.md`;
`.handoff/HISTORY.md` and `.handoff/archive/`; `.handoff/b3/plan.md`; `.handoff/b3l/`;
`.handoff/lanes-w1/`, `.handoff/lanes-w2/LANES.md`; `.handoff/audit-verify-2026-12-12/`;
`.handoff/probe-cacheline-2026-12-12/`. Everything under `.handoff/` is gitignored: those paths
exist only in the maintainer's main checkout. Tracked files were read at ba40d8d.

Commits cited: 73ee9e6 (1.3.1, 2026-08-09), ab45a4c (1.3.3, 2026-08-09), 816d7e2 (1.3.4,
2026-08-09), a6b5d46 (ADR 0002, 2026-10-18), b595f9e (ADR 0003, 2026-10-18), ba4e441 (parity tier
MP, 2026-10-19), f6b35ba (MP under npm test, 2026-10-19), 51c3260 (B1 mailbox lane, 2026-10-20),
751b19c (E6 off() fix, 2026-10-20), a3e6a3c (B2 torture tiers, 2026-10-20), 082daed (B3a-1 fallback,
2026-10-21), 01f788f (B3a-2 docs, 2026-10-21), ca4083c (B3a-3 cumulative ack, 2026-12-12), 1eb1be8
(lite-utils tooling, 2026-12-12), ba40d8d (B3-L cached HEAD, 2026-12-13), 248426c (wave 8 lane A, 2026-12-20), 14a1aff (wave 8 lane C, 2026-12-20), 5f02fe9 (wave 8 lane E1, 2026-12-20).

Path short forms: AV = `.handoff/audit-verify-2026-12-12`, DP = `.handoff/lanes-w1/D/probe`,
RA = `.handoff/lanes-w1/A`, W = `.handoff/lanes-w6c/W`, U = `.handoff/lanes-w6c/U`, w7 = `.handoff/lanes-w7`, w8 = `.handoff/lanes-w8` (lanes A, C, E1, G and R: `w8/A/`, ...),
`cases/` in B15 to B26 = `.handoff/audit-w6b/verify/cases/`,
plan.md = `.handoff/b3/plan.md` (its CURRENT section binds).

## How to read this file

- The laws first; each cites the entries that prove it.
- IDs: `A` refused, `B` engine defects fixed, `C` gates given teeth, `D` measurement and harness
  traps, `E` known limits, `F` open findings. `F-02` with a dash is an audit finding id from
  `AV/VERDICTS.md`, not an entry here. `AD`, `C-nn` and `M-nn` are ids in plan.md and the ADRs.
  Unit tests also use names like A3 or G1; the text says "test" or names the unit when it means one.
- Numbers are copied from the source with date, host and run count. Where the source gives none,
  the entry says "no provenance in the source". "By reading" means nothing was run.
- Unless an entry says otherwise the host is one Apple M4 Pro with Node v26.8.2. No mailbox number
  here covers a browser, except the runs in A14 (Safari 27.2, Chrome 158, Firefox 153.0), B19
  (Chromium 151), E2 (Chromium 156), B49, D53, D54, E26 and E31 (Chromium 151, Firefox 153), and B51 (Chromium 151). A number from Node 22 / 24 or another CPU appears only where
  its entry names that host (e.g. the "Hosted, 2026-12-14" paragraphs of B7, D11 and D12). Timings are REPORTED: they gate nothing.
  Correctness only: the three test files passed at ba40d8d on Linux arm64 with Node v22.23.5 and
  v24.23.0 (140 of 140 on each, two runs each, 2026-12-13).

## How to add an entry

1. Take the next free number in the section. Never renumber.
2. Say what was tried or found, the evidence, the verdict, the sources, and "Reopen only if".
3. A number enters only from a run log, with date, host and run count. Say "by reading" or
   "derived" when that is all there is. An accepted limit needs the run that shows it (law 2).
4. A fixed `F` entry moves to `B` with its commit; the `F` number stays and points there.

## The laws (read this first)

1. **No path loses a record silently.** A push that cannot be kept returns a code; a state that
   cannot be trusted retires the lane and writes nothing. The exceptions are recorded limits
   (E1, E2, E4, E5 and E7 among them); F33 is an open one. *(A1, A2, B1, B3, B4, E1)*
2. **A limit is accepted from a run, never from a prose trace.** The one time it was not, the
   "limit" was record loss. Once more only its reach was taken by reading, and that was wrong (B49). *(B1, B4, B49, E1, E2, E11, E16)*
3. **Publish, then look; arm, then look again.** Every lost-wake protocol here, and the lost records
   of B4, read a word on the wrong side of a store. *(A3, A4, A11, B4)*
4. **A gate is tested by its mutants.** A control must fail for its own reason, and a control that
   passes is reported as decorative. *(C1, C2, C3, A6, C13, C16, D26, D28)*
5. **Say what the gate cannot see.** Retention is not allocation, SAME covers only code that ran,
   a check that reads 0 proves nothing about the word. *(D1, D3, C2, C3, D17, D27, D30)*
6. **Bytes are not time, and a ratio without an A/A copy and a slow control is not a result.**
   *(A5, A10, D2, D4, D25, D26)*
7. **Check the proposed fix as hard as the finding.** Several confirmed findings came with a fix
   that was wrong. *(A3, A7, A8, A9, B37, B40, D6, D22, D24)*
8. **Finish your own teardown before you call foreign code, and clear the field first.**
   *(B2, B4)*

---

## A. Designs refused

### A1. Fallback: optimistic SAB write with a re-send, and an unbounded postMessage queue

**Tried.** (a) The producer writes to the SAB at once and re-sends after a nak. (b) Without
COOP / COEP, fall back to plain postMessage with no bound.
**Evidence.** Design decisions, no run. (a) lost to "start on the fallback, switch after the ack,
nothing is re-sent; lossless by construction" (maintainer Q2b, 2026-10-18). (b) lost because code
tested without COOP / COEP would never see FULL; the fallback keeps CAP through a credit window
(M-D6).
**Verdict.** Both REFUSED. The built order is gated by the FBN switch rule (082daed).
**Source.** `decisions/0003` T-07 and "Maintainer decisions"; `decisions/0002` M-08, A4.
**Reopen only if:** (a) a scheme shows 0 lost and 0 duplicated across a nak without a re-send
buffer; (b) the fallback can still return FULL at the same CAP.

### A2. Slab: one shared slab per main, and freeing slots once per drain()

**Tried.** (a) One slab on main for all its lanes. (b) The audit's split-bitmap sketch, which
frees a whole batch of slots after the drain.
**Evidence.** (a) By argument: a dead worker's slab must retire with its lane, and a thread that a
browser terminate() did not stop could still clear bits in a slab another lane uses. (b) Derived:
HEAD is stored after each record, so ring places open before the bits are freed, and with
`SLOTS = CAP + 1` a false SLAB_EXHAUSTED becomes reachable. The audit's prototype hid this: it used
`SLOTS = 2 x CAP` and never printed its `exhausted` count. With a per-record free the cost is 1.03
to 1.06 atomic updates per message, not the claimed 1 per 30.2 (2026-12-13, PRELIMINARY).
**Verdict.** (a) REFUSED (M-D5c). (b) DO NOT. The faster layouts themselves are not refused:
they need M-06 (and for the split, M-D5b and D3) reopened before B5a.
**Update 2026-12-13 (Q-S1 ruled).** An SPSC lane needs no bitmap: slot = record position, so
`SLOTS = CAP` is enough when FULL is checked first and the slot is free before the HEAD store.
**Update 2026-12-15 (B5a, wave 4).** BUILT: the slab is per lane (M-D5c), one slot per ring position, freed per record
(the HEAD store follows the callback), no bitmap, no CAS; code 2 is never returned. "Per-drain free" and (a) stay refused.
Gates: tests "A2" in test/mailbox-slab.test.js (headFirst, sealFrees must fail); npm test 376 -> 440, Node 26.8.2,
M4 Pro, one run, PRELIMINARY (376: `.handoff/lanes-w4/I/B1/logs/test.txt`; 440: `.handoff/lanes-w4/I/R2gate/test.log`).
**Source.** `decisions/0002` M-05, M-06; `AV/resources/RESULT.md` R-10, R-12, R-13;
`AV/laneb/RESULT.md` L-25, L-26, "Where the slab gain comes from".
**Reopen only if:** (a) a lane's slab can be retired alone and a late write cannot reach another
lane; (b) 0 SLAB_EXHAUSTED at `SLOTS = CAP + 1`, with every atomic update on both sides counted.

### A3. Wake-up: a library-owned frame loop, and "check STATE before waitAsync"

**Tried.** (a) `watch()` with a library rAF loop (audit Q-W1); earlier, a library setTimeout poll,
a postMessage doorbell, and a blocking `Atomics.wait` in workers. (b) The audit's order for a
consumer about to sleep (Q-W3): it checks STATE before it calls waitAsync.
**Evidence.** (a) By ruling: without waitAsync "the caller drives `drain()` once per frame" (M-07),
and the library ships no scheduler (M-D3a); a blocked worker stops its event loop. (b) 2026-12-13,
model on real threads: 8,738 of 20,000 retired lanes left a consumer asleep forever; the fixed
order 0 of 20,000. Scripted: a push and a retire between the two checks gave published 1,
delivered 0. Retirement does not change TAIL, so waitAsync's value check cannot see it. Also:
stop() then watch() in one tick left 2 live waiters.
**Verdict.** (a) REFUSED. (b) DO NOT AS WRITTEN. Order that passed: ARMED = 1, check TAIL,
waitAsync, THEN read STATE; if retired, disarm, notify yourself, drain once more.
**Update 2026-12-15 (B5b).** BUILT in that order in ac52340. Gates: test "B5b A2" in test/mailbox.test.js and tier
MO; the audit's order is their must-fail control docOrder.
**Source.** `decisions/0002` M-07; `AV/laneb/RESULT.md` L-10, L-11, L-12;
`AV/laneb/raw/p1-wake-model.txt`.
**Reopen only if:** (a) the maintainer amends M-07 and the API has an epoch against the second
waiter; (b) the new order gives 0 stranded and 0 skipped records on the same model and on threads.

### A4. MPMC (M5): waiting on enqPos, and the shifted stride formula

**Tried.** Audit proposals: (a) sleeping consumers wait on the enqueue position; (b) spread ring
cells with `((pos * STRIDE) + (pos >> shift)) & MASK`.
**Evidence.** (a) 2026-12-13, scripted: job published, 0 woken, 1 stranded. enqPos moves at the
claim, before the publish. (b) Derived: a ring needs `cell(pos + CAP) === cell(pos)`; with CAP
1024, STRIDE 32, shift 5, position 0 maps to cell 0 and 1024 to cell 32. The audit named folly as
the source; folly uses a small prime stride and has no shift term.
**Verdict.** Both DO NOT. An odd stride is a valid idea, but its claimed "no false sharing" window
was wrong too: 205 tickets, not 256 (CAP 1024, 32 B, stride 5).
**Source.** `AV/laneb/RESULT.md` L-41, L-42; `AV/resources/RESULT.md` R-44, R-45, R-46.
**Reopen only if:** (a) the waited word is written after the publish and 0 waiters strand;
(b) the map is one-to-one over each lap and a probe at CAP >= 64 beats plain padding.
**Update, 2026-12-25.** mpmc() (since 1.7.0) does neither. A sleeping worker waits on EPOCH, a word of its own that main bumps after the publish (only when WAITERS is not 0), and the worker looks at the ring again after it has read EPOCH. Ring cells are plain 8-byte pairs (seq, ticket), with no stride. Model P1, 2026-12-22, Node v26.8.2: the design leaves no job stranded on its presets; the bump before the publish does (`base markBumpEarly`, 49 steps, 40,153 states), and so does no second look (`base markNoRecheck`, 18 steps, 33,296 states) (`.handoff/lanes-w9/M/probes/p1-designC.txt`; `.handoff/m5/SPEC.md` C-7, C-15).

### A5. Two push() bodies, or a plain type branch, for i32 and f64

**Tried.** Both lane types share push()'s type feedback, so an f64 lane in the same isolate
deoptimizes the i32 lane ("wrong map"). Tried: (a) a second body, (b) one branch on the type, (c) a
branch only for f64 lanes of at most 8 words, its flag fixed at creation.
**Evidence.** One thread, 2026-12-13, host QUIET, K = 7: two bodies tie with today (1.008, 0.987)
and are slower than one branch in all 4 shared cells; they also double each splice anchor (0003 D1).
Two threads, host QUIET, K = 9, two runs, A/A and slow control in the run, f64 lane beside an i32
lane, time / today: (b) 0.80 / 0.77 at 4 words, 1.06 / 1.08 at 16, 0.95 / 0.93 at 32; (c) 0.81 /
0.78 at 4, 1.00 / 1.01 at 16. The i32 lane at 8 words: 0.67 / 0.66 (b), 0.66 / 0.69 (c). An isolate
with one lane type gains nothing up to 16 words. Both add 53 bytes to push() (251 -> 304).
**Verdict.** (a) and (b) REFUSED. (c) RULED IN for after B5b (2026-12-13), only if it still inlines
and shows no loss on x86. Lane B had measured (b) at 4 and 16 words only, the best and the worst
width: sweep the widths before ruling.
**Source.** `AV/laneb/RESULT.md` L-13 to L-23; `.handoff/research/b5/raw/p1-time.txt` and
`raw/run1/`; `.handoff/research/b5-hybrid/RESULT.md`.
**Update, 2026-12-15 (wave 6 lane R).** (c) DECLINED: it does not still inline. Spliced into 4ff6aa47 and 1e3403c5 it takes
push() from 251 to 304 bytes of bytecode, and TurboFan no longer inlines drain() into a function that calls both push() and
drain(): 1 call site -> 0 with i32 x 4, f64 x 4, f64 x 16 and both types, budget used 805 -> 490 of 920 (decision counts, 3
runs a side, Node v26.8.2, arm64). With push() in one function and drain() in another, as on two threads, no decision
changes (1e3403c5 only). What the lost inlining costs was not timed; nothing ran on x86. push() is unchanged.
Source: `.handoff/lanes-w6/hp/RESULT.md`.
**Reopen (c) only if:** the second copy loop fits and drain() keeps its place: a smaller push() or drain(), or another V8
budget.
**Reopen only if:** (a) or (b) beats (c) across two threads at every width from 2 to 32, A/A inside
its spread and the slow control caught, with every anchor still occurring once.

### A6. Half measures on the shared HEAD line (false sharing, 128-byte lines)

**Tried.** push() read HEAD, and after its TAIL store ARMED, both in the line the consumer writes
on every record. Candidates: cache HEAD only; move ARMED only; store HEAD once per drain or every
32 records; cache with a bare `=== cap`; cache in a closure variable.
**Evidence.** 2026-12-12 04:53Z, host QUIET, K = 9, 2,000,000 records, one run. Time per record
against the old build, W4 CAP 1024 spin: cached HEAD only 1.19, ARMED moved only 1.03, both 0.56,
HEAD once per drain 1.41, every 32 1.28. The bare `=== cap` variants overwrote an unread record on
a lane seeded at 2^31 - 4 (9 OK, 0 FULL; L0, 2026-12-12). The closure won nothing over a word in
the SAB and risks a boxed number. The trap underneath: hot words 64 bytes apart still share a line
on this CPU (`hw.cachelinesize` 128), so keep them 128 bytes apart.
**Verdict.** Only both changes together, with a guarded check, landed (ba40d8d). Spin .49 and .52
of the old time; with a sleeping consumer push() medians are 1.00 in four of five valid cells and
.92 in the fifth (Q4, one run, K = 9, synthetic waiter).
**Source.** `.handoff/LAYOUT-armed-head.md`; `.handoff/probe-cacheline-2026-12-12/out.txt`;
`.handoff/b3l/l0/RESULT.md`; `.handoff/b3l/q4/RESULT.md`; `decisions/0002` "Amendment B3-L";
`RESEARCH.md` 4.3.
**Reopen only if:** a variant beats the landed body in the spin cells, passes the seeded-wrap
check, and keeps the HEAD store after each callback (M-05).

### A7. AD14's fbDrain guard `if (pv === null) return c;`

**Tried.** Plan addendum AD14 used it to stop a fallback drain when a seal ran inside onRecord.
**Evidence.** `pv` is null on every transfer lane, sealed or not. With the literal guard 14 of 123
tests fail, one record per drain, no ack (2026-12-12). Lane D reproduced it (build guardLit: 14
more failures, drains [1,1], 0 acks, 2026-12-13). Never shipped.
**Verdict.** REFUSED. No guard is needed; without it seal in fbDrain delivers 1..5 in order.
**Source.** `AV/VERDICTS.md` F-01; `AV/findings/batch.out`; `DP/RESULT.md`; plan.md C-38.
**Reopen only if:** a guard tells "sealed" from "never attached", keeps 123 / 123, and guardLit
stays a must-fail control.

### A8. call(): post first, register the pending entry after

**Tried.** The obvious fix for the leak in F2: move `_pending.set` below `postMessage`.
**Evidence.** It cures the leak (pending 0) and the suite stays 123 / 123, but a transport that
replies inside postMessage finds no entry: the call HANGS (2026-12-12, mocked Worker). Register
first and clean up in catch / finally: pending 0, and the synchronous reply resolves.
**Verdict.** REFUSED. The suite does not catch this; a green run proves nothing about it.
**Source.** `AV/VERDICTS.md` F-03; `AV/findings/batch.out` "## variants" (123 of 123) and "## call" (the hang); tracked: `research/canvas-audits/audits/2026-12-12/batch.txt`.
**Reopen only if:** the variant resolves a synchronous reply and a test for that case exists.

### A9. Two one-for-one swaps: contentRect, threadCpuUsage

**Tried.** Audit proposals: (a) adoptCanvas reads the observer's `contentRect` instead of calling
`getBoundingClientRect`; (b) M4 reports `threadCpuUsage` instead of `cpuUsage`.
**Evidence.** (a) Under `scale(1.5)` the two differ: 300x150 against 200x100 (one
run in the app's built-in Chromium, 2026-12-12, no raw file kept; with a 4 px border and 10 px
padding 228x128 against 200x100). (b) By reading: threadCpuUsage leaves out GC and compiler
helper threads, which are part of what postMessage costs.
**Verdict.** (a) DO NOT. (b) Use it BESIDE cpuUsage, never in its place.
**Source.** `AV/VERDICTS.md` F-09 and "Wave 6"; `AV/resources/RESULT.md` R-34, A-08.
**Reopen only if:** (a) the canvas size is redefined as the untransformed box, with a migration
note; (b) helper-thread cost is counted some other way.

### A10. var to const / let in the factories, and the byte counts offered as proof

**Tried.** An outside study called const / let a regression "in all four tiers" from bytecode and
machine-code sizes (push 204 -> 238 bytes). The opposite cleanup was also on the table.
**Evidence.** The byte counts reproduce. The study timed nothing. Timed on 2026-12-12 / 13, 20
interleaved rounds, two runs (PRELIMINARY, then QUIET), default tiers: push const+let 1.012 /
1.016 with the A/A copy at 1.002 / 1.008; drain 1.004 / 1.000; slow control 1.497 / 1.507 and
2.571 / 2.560. Not resolved from noise. Sparkplug only: a real 2-5%. Counter-example to "bigger is
slower": in its moduleReads case the let / const side has larger code (348 -> 360 bytes) and is 15%
faster. Inside loops `var` also changes what closures capture.
**Verdict.** Change nothing, in either direction. Module constants stay `const`.
**Source.** `AV/tdz/RESULT.md` T-05, T-12, T-25, "Timing", R-1 to R-5.
**Reopen only if:** an interleaved timing on default tiers puts the whole spread on one side of 1,
with A/A inside noise and the slow control caught.

### A11. Wake-up: "if the queue was empty, notify"

**Tried.** The textbook producer rule: notify only if the ring was empty, with emptiness read before
the publish.
**Evidence.** 2026-12-13, exhaustive interleaving model (3 pushes, 1 consumer, Node v26.8.2):
was-empty read before the publish reaches 3 stuck end states, ARMED read before the publish 1,
publish then ARMED 0. The corrected code on two threads: 200,000 of 200,000 in order, 24,999 real
sleeps, one run.
**Verdict.** REFUSED. Publish, then load the waiter flag; push() already does this.
**Source.** `.handoff/lanes-w2/E/f3-wake-model.mjs`, `f3-thread.mjs`, `evidence/f3.log`.
**Reopen only if:** the emptiness test reads TAIL after the publish and the same model gives 0
stuck.

### A12. Slab: claim the slot, then copy

**Tried.** M-06's order: claim a bitmap bit, copy the payload, publish.
**Evidence.** One M4 Pro, Node v26.8.2, 2026-12-13. One thread, 4 slots, a source whose read throws:
after 4 throws every later push returned SLAB_EXHAUSTED for good. Copy first, then claim, then
publish: 0,0,0,0,1 after 6 throws. Claiming after the publish is wrong too: the consumer frees first
and the bit stays set (control orLate failed 5 of 5 on two threads).
**Verdict.** DO NOT AS WRITTEN. Copy, claim, publish.
**Source.** `.handoff/research/b5/raw/s1.txt`, `raw/s2.txt`.
**Reopen only if:** a claim-first order gives the slot back on every failed exit, shown by the same
throw test.

### A13. Wait: deliver inside the message listener

**Tried.** A watched lane on the fallback called drain() from its `lw:mb:rec` listener.
**Evidence.** One M4 Pro, Node v26.8.2, 2026-12-13. On a synchronous transport the ack arrives
before push() has spent its credit, so it credits nothing: 64 of 200 records, then FULL. From a
microtask: 200 of 200.
**Verdict.** DO NOT. Deliver from a microtask.
**Source.** `.handoff/research/b5/raw/w1-run2.txt`, control syncRec.
**Update, W3C-2.** slow() now spends the credit before post() and gives it back on a throw, so the "64
of 200" is history (B8). The verdict stays for another reason: the callback would run inside push().
**Reopen only if:** a run shows that user code inside push() is safe.

### A14. Wait: loop in place when TAIL moved while arming

**Tried.** Drain, arm, see a new TAIL, drain again, all in one turn.
**Evidence.** One M4 Pro, Node v26.8.2, 2026-12-13. Flat-out producer, 1 s, two runs: longest gap on
main 77.3 / 43.2 ms and 178 / 221 timer runs, against 1.4 / 1.1 ms and 999 timer runs for a wait on
the current TAIL that notifies itself.
**Verdict.** REFUSED: it blocks the thread the library exists to keep free.
**Source.** `.handoff/research/b5/raw/w1-run2.txt`, `raw/w1.txt`.
**Update, wave 3d.** Where a self-notify wakes in the same task (Firefox, by its design comment; run since, below)
the refused loop would come back. Ruled Q-W11: such a wake gets a task of its own (A20 is how not to).
Safari 27.2 and Chrome 158 wake in a later task, 20 of 20 on the page and 20 of 20 in a worker (2026-12-14,
`.handoff/research/browsers-2026-12-14/`).
**Update, 2026-12-15 (B5b).** Firefox run: Playwright's Firefox 153.0 build (headless, patched), one run: the wake
comes "at once, job 1", 20 of 20 on the page and 20 of 20 in a worker (`wake3d-firefox.txt` there). Stock Firefox
not run. With a flat-out producer for 600 ms, 3 runs per prototype, PRELIMINARY, the one with no task of its own
had longest timer gaps of 50.0 / 153.0 / 137.8 ms, the one with it 6.6 / 6.0 / 7.3 ms; 0 lost, 0 out of order in
all six. Q-W11's rule landed in ac52340 (defer()); gate: test "B5b A5: fairness, at-once wake", controls neverSet
and clearFirst.
**Reopen only if:** the loop has a bound per turn and the same probe shows every timer run.

### A15. Wait: stop watching as soon as STATE reads 1

**Tried.** The first watch() prototype stopped after one drain once the producer had retired.
**Evidence.** One M4 Pro, Node v26.8.2, 2026-12-13. Producer disposes with `lw:mb:rec` messages in
flight, main busy in short slices, 40 lanes per cell: 30 and 40 of 40 lanes were left with records;
0 of 40 with the rule below. The first suite had an idle main and missed it.
**Update 2026-12-13.** The first repair (teardown stores FBN, the consumer stops once fbHead has
reached it) is refused too. On a PR-1 build a watched consumer that stops when its producer ends
leaves the replacement at FULL: 30 of 40 chains of 10 producers stuck, in each of 3 cells, two runs,
no record lost. A consumer that keeps watching passed 40 of 40 (5,613 of 5,613 records). Keeping the
watch without the FBN store left 0 of 120 lanes short.
**Verdict.** DO NOT. The watch goes on across producers, with no waiter armed while there is none,
and teardown does not store FBN (rulings Q-W5, Q-W6).
**Source.** `.handoff/research/b5/raw/w1b.txt`, `review1/r4.out`; `.handoff/b5/probe/RESULT.md`
cell 5, `probe/raw/run1/t-c5.txt`, `raw/run2/t-c5.txt`, `t-w1b.txt`; `.handoff/b5/RULINGS-w3b.md`.
**Landed, 2026-12-15 (ac52340).** watch() stays on across producers. drop() stores STATE 1 and sends one notify; it
stores no FBN, so the first repair stays withdrawn. Gates: test "B5b A1" (the producer's end: 0 waiters, ARMED 0,
watching true, 0 waitAsync calls in 50 ms; controls dropNoNotify and armRetired) and "B5b A4" (stop and start; four
controls). The chains again, on ac52340: 40 of 40 in each of the 3 cells, 5,613 of 5,613 by watch, 0 at FULL; two
runs, host PRELIMINARY (`.handoff/b5/b5b/rerun/RESULT.md`, `frozen-512435bb-run1/t-c5.txt`,
`frozen-512435bb-run2/t-c5.txt`).
**Reopen only if:** a build that stops passes the replacement chains and leaves no lane short.

### A16. The lost-offer repair, first two forms

**Tried.** Two ways to let a producer recover when its offer or its answer is lost (PR-1b).
**Evidence.** 2026-12-13, deterministic transport, CAP 4. (1) The hello listener drops the whole SAB:
if the attaching ack is already behind that hello, the window opens with no SAB, 4 records go to
nobody, then FULL for ever (0,0,0,0,1,1), also after a second consumer exists. With only the offer's
SAB nulled the lane ends RETIRED (0,0,0,0,4,4). (2) Repeating the offer while there is no verdict
yet, instead of while the window has never opened: a remounted consumer attaches with FBN 4 against
0 delivered, 8 accepted, 0 delivered.
**Verdict.** REFUSED. Null the offer's SAB only, and repeat only while the window is closed: never opened,
or closed again by a bye with nothing sent (B3b-2: CAP 4, 3 modes, gen 1 and 2, 0 lost).
**Source.** `decisions/0002` Amendment PR-1; tests "PR-1b A22", "PR-1b A24" (mutants dropNow,
owedVd); `.handoff/lanes-w3b/A/b1/sched-new.log`; `.handoff/lanes-w3d/D/rvw2/run.log`.
**Reopen only if:** a mechanism strands no lane with an ack in flight and repeats nothing on a
generation that has tried to send a record.

### A17. Slab: the slot size in the header rounded up to 8 bytes

**Tried.** The slab prototype stored SLOT_BYTES rounded, as 0003 D3 had it.
**Evidence.** 2026-12-13, prototype on a PR-1 build. i32 `slotWords` 1 and 2 then both read 8: a
producer with 2 and a consumer with 1 attach with no nak, 8 records accepted, 0 delivered.
**Verdict.** DO NOT. The header holds the exact size; only the region is rounded.
**Source.** `.handoff/b5/probe/RESULT.md`, `probe/raw/run1/c3-c6.txt`.
**Reopen only if:** another header word tells the two layouts apart.

### A18. The consumer's `bye` with gen `cg || 1`

**Tried.** The B3b-2 plan as folded after PR-1: the bye carries the generation the consumer serves, or
1 while it knows none.
**Evidence.** 2026-12-13, prototype on 81ce2778. A consumer made in the block that disposed the one
before it has seen nothing of a generation 2 producer; its bye says 1 and is ignored: 4 records
accepted and lost, then FULL for good under a live consumer. Fuzz, no throw: 15 of 60,000 seeds end at
FULL, 34 lose records silently. With gen 0 = "not known": 0 and 0.
**Verdict.** REFUSED. The bye says 0 when it does not know (plan.md C-50).
**Source.** `.handoff/b3/bye/RESULT.md` 1, S8.
**Reopen only if:** a consumer can learn the generation before its first offer or record.

### A19. Failed start: "any error event", or an "up" message from the runtime

**Tried.** Two tests for "this worker never started", so that a later call() can reject at once.
**Evidence.** 2026-12-13, Chromium 156. An uncaught error in a live worker fires an error event too: the
first rule condemned 26 live cells. The "up" message condemned none (0 reorderings in 17,640 starts),
but no source guarantees that order, and it moves the MP golden.
**Verdict.** REFUSED, both. Use the kind of the event: a plain Event named "error" with no `message`;
0 of 210 live cells condemned. It misses a classic worker that does not parse: that one hangs as before in Chromium (Firefox: E9).
**Source.** `.handoff/lanes-w3d/E/r2/RESULT.md`.
**Reopen only if:** an engine fires a plain Event at a live worker (Firefox 153: not for an uncaught error, E9; Safari not run).

### A20. Wait: one kept MessageChannel, or setTimeout(0), for a deferred pass

**Tried.** Two ways to give watch()'s next pass a task of its own (Q-W11).
**Evidence.** 2026-12-13, host PRELIMINARY, the at-once wake emulated in Node, CAP 1024. The kept channel
left 76 to 88 timer runs of 600 and kept the process alive; setTimeout held to 4 ms gave 0.22 M
records/s against 43.
**Verdict.** REFUSED. A new channel per deferral, closed on arrival.
**Source.** `.handoff/b5/wake3d/RESULT.md`.
**Reopen only if:** a source without both faults exists in every context.

### A21. Wait: watch() inside a running pass that schedules nothing, or that restores the free retry

**Tried.** Two plan texts for a consumer whose onRecord or post() calls watch() while a pass runs.
**Evidence.** 2026-12-14, prototypes, Node v26.8.2; no engine code existed. (1) "schedules nothing": unwatch(),
then a record inside the ack's post(), then watch(): 1 of 3 delivered, watching true, ARMED 0, until a drain()
by hand. (2) "restores the free retry": a post() that calls watch() and throws every time used 1,000 of 1,000
attempts in one turn.
**Verdict.** REFUSED, both. An event's own schedule tests `watching || inPass`, and watch() inside a pass gives
no new retry (ruled Q-W13): 2 attempts. Review 4's fuzz missed (1): it ran no operation inside the ack's post().
**Source.** `.handoff/b5/port3e/rb/RESULT.md`; `.handoff/b5/RULINGS-w3e.md`.
**Reopen only if:** watch() changes outside a pass.

### A22. frameChannel: a token in the offer, to tell a new producer from a repeat

**Tried.** The prerelease audit's fix for V04: the offer carries a random token and an attached consumer takes any offer with a new one.
**Evidence.** 2026-12-15, main's case M4, Node 22, 24 and 26: with two channels of one size on a worker, the consumer of the first goes over to the second's
producer; the engine before kept it on its own (D22).
**Verdict.** REFUSED. A token says that an offer is new, not whose it is. The consumer asks whether its own producer has ended (B23).
**Source.** `.handoff/audit-w6b/main/batch-2.out`, rows M4-two-channels-probe (the case: `main/bodies/M4-two-channels.mjs`); tracked: `research/canvas-audits/audits/2026-12-15/token/batch-2.out`; `decisions/0001` W6C-F1; test U2-a6 (mutant m1-no-TAKEN).
**Reopen only if:** offers carry a channel name that the user sets on both ends.

### A23. frameChannel ring: fill the pool up to `count` at the hello

**Tried.** When a consumer says hello, allocate `count - free.length` buffers.
**Evidence.** 2026-12-16, mutant m3-topup-at-hello against the U2 tests, Node v26.8.2, one run: U2-a13, U2-a14 and U2-a23 fail. With two sizes on one transport every hello of the
other channel's consumer allocates again, because buffers in flight count as lost.
**Verdict.** REFUSED: at the hello nobody knows which buffers are on their way back. The mark asks (B24).
**Source.** `.handoff/lanes-w6c/U/u2/helper/runs/mutants.txt`; `decisions/0001` W6C-F3.
**Reopen only if:** never allocate on a guess about buffers in flight.

### A24. frameChannel ring, two producers that overlap: skip in produce(), or fix only the catch

**Tried.** (a) SKIP: `produce()` pops past detached buffers before `fill()`, one `byteLength` load per call. (b) CATCH: the `catch` does not put a detached buffer back, and the error still comes out of `produce()`.
**Evidence.** 2026-12-16, Node v26.8.2, 4 rows of 4,000 schedules (`w7/F/PLANNER-BRIEF.md`, table): dead in 16,000 schedules: SKIP alone 7 (1 / 2 / 3 / 1), with the hello rule 1, with eviction 2, with both 0. CATCH alone 21;
with the hello rule 1; with eviction 4; with both 0, but `produce()` still throws, after the old producer has ended too, in 1,961 of the 16,000.
**Verdict.** (a) REFUSED: with both other rules it gives 0 dead and no throw, but a lone producer would pay the load on every call; nothing was timed. (b) REFUSED: the caller gets an error it did not cause.
Built instead (B27): the `catch` takes the next buffer.
**Source.** `w7/F/PLANNER-BRIEF.md`; `w7/F/out/fuzz-*.txt`.
**Reopen only if:** a measurement shows the load costs a lone producer nothing, and the three rules still hold.

### A25. frameChannel ring: dispose() sends the frame back

**Verdict.** REFUSED: it detaches the frame the other consumer is reading (readInto() throws until the next frame) and a view read before dispose(); both work today. It would also have healed bare transports
(0 dead in the four bare rows of fuzz2c).
**Source.** `w8/A/probe/works.mjs`, `w8/A/probe/out/step2.txt`, `w8/A/probe/out/vars1.txt`.
**Reopen only if:** a frame can be returned without detaching it for the others.

### A26. frameChannel ring: a hello for every detached frame

**Verdict.** REFUSED: 396 typed messages in 100 frames while two consumers live, and it does not replace ASK (16 / 22 / 1 / 2 dead). It would have healed E18.
**Source.** `w8/A/probe/out/step4.txt`.
**Reopen only if:** the consumer can tell that its user sent the buffer away.

### A27. frameChannel: the consumer takes the producer's count, and nothing else

**Verdict.** REFUSED alone, right together with the follow rule (PROPOSAL Q-R1 A). It cures the `count` half of V05, but a consumer that now attaches cannot follow a later ring producer (E14 (d)).
**Evidence.** 2026-12-20, Node v26.8.2, one run, build ab5dcc10, 2,000 random schedules a row: "producers mixed" 532 dead on a91fa9d2, 231 with the fix, 100 of them alive before (`w8/R/out/r3/fmix-N.txt`). The 22 fixed rows of fc.mjs showed no harm.
**Reopen only if:** a consumer on ended memory follows a ring producer.

### A28. frameChannel: a strict producer clears the refusal bit

**Verdict.** REFUSED. Two producers of mode "shared" on one transport answer each other's hello for ever.
**Evidence.** 2026-12-20, Node v26.8.2, fz.mjs with 250 schedules a row: at least 87 floods against 0 on a91fa9d2, and three jobs stopped by hand after 5 minutes in a `sync shared` row (`w8/R/out/r1/`). Never cleared: 0 (`w8/R/out/r4/`). The lane's own 16 rows read 0 for the bad form: they have one producer at a time.
**Reopen only if:** offers carry a channel name (A22).

### A29. Canvas: a second adoptCanvas() throws

**Verdict.** REFUSED (Q-R4, maintainer, 2026-12-20). The audit's pick. It stops a loop that reads `ctl.canvas`, which draws on the second canvas today.
**Evidence.** 2026-12-20, Chromium 151 and Firefox 153, WT-canvas.mjs w7 (`w8/R/out/br/CA-WT.txt`).
**Reopen only if:** running the callback again breaks a program that works today.

### A30. Canvas: a new canvas drops every loop and listener

**Verdict.** REFUSED. A loop or listener set up on the returned control before the first canvas comes works today and would be gone. Only what the callback added is dropped.
**Evidence.** 2026-12-20, both browsers, `w8/R/review/cv.mjs` c1 to c4: 0 of 8 with it, 8 of 8 without (`w8/R/review/cv-CB.txt`, `w8/R/out/r7/cv.txt`). The lane's own 16 cases read OK for both (D22 again).

### A31. frameChannel: a consumer that follows a ring producer, but does not answer its mark

**Verdict.** REFUSED: lane R's rule as proposed. Ring frames that come while the consumer is attached are lost, the producer asks, nobody answers: produce() is false for good after one more frame.
**Evidence.** 2026-12-20: 51 of the 73 worse schedules of fz.mjs "shared prods"; one consumer, `count` 2, one frame in the overlap: 7 of 8 produce() refused (`w8/E1/classify/simple.mjs`); fov.mjs, one kept consumer: 80 to 125 dead of 3,000 a row, 0 with the answer (`w8/E1/CLASS.md`).
**Reopen only if:** never: a mark that nobody answers is a lost buffer.

### A32. Canvas: a late onCanvas() gets the last canvas even when another control took it

**Tried.** 2026-12-20, c11c1b23 (lane E3, rule P of `w8/E3/PLAN-DELTA.md`): every control made after the first canvas replayed the last canvas in a microtask.
**Evidence.** 2026-12-20, Chromium 151 and Firefox 153, one run each, `w8/E3/review-r1/b1.mjs` (repeated by main: `w8/E3/probe/out3/b1-*.txt`). Four programs that make one control per canvas work on c176ce31 and break:
P1 (`next = () => new Promise((r) => ctx.onCanvas((c, k) => { k.dispose(); r(c); }))`, two layers) gets the same canvas twice and the second element stays empty; P2 (a callback that disposes, awaits 0 and calls onCanvas() again) hangs the worker in microtasks;
P3 (the same in a timer) runs its callback 35 to 68 times, without end; P4 (a "scene" message, then its canvas) paints the second scene over the first canvas.
**Verdict.** REFUSED. RULED Q-E3-1, maintainer, 2026-12-21: "Only an untaken one": the replay serves only a canvas that no control has taken; else the control waits for the next adoptCanvas(), as on c176ce31.
It landed as rule O12b (`w8/E4/PLAN-DELTA.md`; cf007d30, then a33c42e0 after review r1). Same programs on a33c42e0, both browsers: P1 to P4 as on c176ce31 (`w8/E4/probe/out-b1-Worker-a33c42e0.txt` against `out-b1-Worker-c176ce31.txt`).
**Q-E4-1, RULED 2026-12-21 ("Wait").** A control made while another holds the canvas, also inside a callback (early ones too), gets the next canvas. Why it came up: P5, `draw = (c, k) => { k.dispose(); ctx.onCanvas(draw); }` called inside the callback, got the same canvas at once and looped without end,
50 of 50 capped calls on c176ce31, c11c1b23 and fixT 64f14d86 (`w8/E4/probe/out-b2-Worker-c176ce31.txt`, `-c11c1b23.txt`, `-64f14d86-fixT.txt`; both browsers, host QUIET). On a33c42e0: 1 call, then 2 after a second canvas (`out-b2-Worker-a33c42e0.txt`), W8-E4-5.
**P6, found by the planner and run by main.** A waiting control took the old adoption's pause, and `held` carried it into the next canvas: 0 frames on fixT after the second canvas; c176ce31 and a33c42e0 run frames (37 and 19 in Chromium and Firefox on a33c42e0, 37 and 18 on c176ce31; the counts are timer counts, not a gate). W8-E4-6.
**Cost, accepted with the rulings.** A splash control that disposes, then a main control, gets nothing until the next canvas; so does onCanvas() inside a callback; a waiting control does not take the pause of the old adoption.
**Reopen only if:** a program that works on c176ce31 needs a late control on a canvas that another control has taken.

### A33. Canvas: three ways for a late control to write the size (M, E, N)

**Tried.** 2026-12-20, both browsers, one or two controls on one canvas, width, red pixel and transform read back, the old engine beside each (`w8/E3/probe/MATRIX.txt`, builds in `w8/E3/probe/builds/`).
- M, one write per message whoever is first: two controls made before the canvas that both call scale(2,2) read 4 where c176ce31 reads 2, and a control that drew once and disposed itself loses its picture.
- E, compare with `canvas.width` (the reviewer's fix of review r2): a control that sets its own width loses its picture.
- N, a mark per message and a fresh-canvas flag: right on the plain V08 row, but a hole found by reading (planner): own width, the control disposed, then a late one.
- And E, M and the parked 7fd47700: a late control alone on its canvas got no reset between its callback and its first onResize, so a relative scale() read 4 (N reads 2 there). That is the plain V08 program. Two reviews had not seen it. With a control that only looks before the late one that draws, N reads 4 too.
**Verdict.** REFUSED; P (the last size the engine wrote, `kept.p` / `kept.q`, and a mark on the message) holds every row (`w8/E3/probe/out2/CELLS.txt`) and is what a33c42e0 has. P's replay of a taken canvas went with A32.
**Reopen only if:** a row of `w8/E3/probe/MATRIX.txt` reads wrong on the engine.

### A34. Dispatch: an exact "only the handlers there at the start" (a stamp per handler), and a snapshot

**Tried.** None built. The review of E-1 (`w8/E5/review-e1/`, r1) showed X1 is a count bound, not a set: a handler that removes one not yet
run and adds another gives the added one the same message (S3), a self re-register that also removes an unvisited one runs twice (S5),
and a view of two handlers that remounts itself from its first handler gives A1 B1 (frozen a33c42e0: A1 B1 B2). Two exact designs were
named: a snapshot of the Set (one array per message: refused, hot path) and a stamp per handler (Set -> Map fn -> gen in `__h`, `__raw`,
`_h`, `_raw`; a wrap policy at 2^30).
**Verdict.** Q-E5-1 RULED 2026-12-21 "(i) Keep X1, document it": the exact rule is in README "Dispatch rule", llms.txt and Worker.d.ts on().
Cost of X1: +8 B per message on Node 26.8.2 (one context slot; `w8/E5/review-e1/run1.log`, the reviewer's allocation probe, min over
windows 1 to 5; re-run 3 times on 80f542ed (the 1.6.0 code), the same B/op each run, QUIET host, 2026-12-21: `w8/Z/receipt/run-a.log`), every message including replies.
**Reopen only if:** a program needs "present at the start" exactly, and the stamp's cost per on() and per message is measured.

### A35. mpmc(): a budget of jobs counted per pass

**Design.** A worker's end takes at most 128 jobs, then gives its thread back to the event loop. The obvious place for the count is the pass: start it at 0 each time a pass begins.
**Why not.** With async jobs whose done() comes in a microtask, all places are taken, the pass ends, and each done() queues the next pass as a microtask. A count per pass starts again each time, so with jobs always waiting the thread never gets back to its event loop (the endless case is by reading).
**Evidence.** 2026-12-23, `test/mpmc-worker.test.js` check 34: 300 jobs whose done() comes in a microtask; the build runs 128, 256 and 300, one turn between. The variant that counts per pass (`usedPerPass`) passed the first 39 checks (`.handoff/m5/U2/review-r1/muttests.txt`) and fails check 34 (`review-r1/r2/r2m.txt`).
**Verdict.** The count runs over all passes of one task and starts again at a wake and at a turn. It counts jobs, not time. mpmc() came with 1.7.0.
**Source.** `.handoff/m5/U2/CONTRACT-U2.md`, section 12, pick 1.
**Reopen only if:** done() no longer queues a pass as a microtask.

### A36. mpmc(): the payload in the ring cell, the cell held for the length of the job, and recovery in place

**Tried.** (a) The job in the ring cell, read in place, so the worker holds its cell until the job ends. (b) Recovery that repairs the old memory, with no new SharedArrayBuffer. mpmc() came with 1.7.0.
**Evidence.** 2026-12-22, M4 Pro, Node v26.8.2. (a) Probe P4, scripted: while one job runs, a held cell accepts 7 of 80 pushes at capacity 8, 63 of 640 at 64 and 1,023 of 10,240 at 1,024; a released cell accepts all (`p4.txt`). (b) Model P1, `kill1 markInPlace`: FAIL, wrong payload, 34 steps, 76,815 states. Browsers, P7: a terminated worker can still write (E25).
**Verdict.** Both refused. The cell carries a ticket and is released at once; the job lies in a job table; a lost worker means a new memory, and main never writes the old job table again. A copy of the payload out of the cell before release passed the model with dedupe (design B); it lost on cost, by reasoning (PROPOSAL section 3).
**Source.** `.handoff/lanes-w9/M/PROPOSAL.md` P1, P4, P7, section 3; `.handoff/lanes-w9/M/probes/`; `.handoff/m5/SPEC.md` C-7, C-8.
**Reopen only if:** a held cell no longer makes a later lap wait, or no engine lets a terminated worker write.

### A37. mpmc(): wait for all survivors before the new generation, and free the slot at settle

**Tried.** (a) After a death, main waits until every survivor has answered, so no owner is unknown. (b) The slot of a settled job is free at once, with no finished mark from the worker. mpmc() came with 1.7.0.
**Evidence.** 2026-12-22, M4 Pro, Node v26.8.2. Probe P3, real threads, 3 runs a cell, 600 deaths a row: (a) 0.00 to 1.00 re-executions a death, 15 reads of a reused slot; unknown owner re-issued, slot freed at settle: 20; finished mark: 0 (`p3.txt`). Handler that reads on after its result, 2 runs, 80 deaths a policy: 6,776 and 6,603 wrong reads, 0 with the mark. Model P1: (a) `none` passes, and fails with a result settled after the re-issue (`kill1 lateLane`); (b) `markNoFree` fails. Threads MP3, `freeAtSettle`, 4 runs: 2,443 to 3,722 wrong reads (`threads.txt`).
**Verdict.** Both refused. Main waits for no survivor, and a slot is reused only after the finished mark, or when its ticket is not in the ring of the current generation.
**Source.** `.handoff/lanes-w9/M/PROPOSAL.md` P1, P3, section 3; `.handoff/m5/probes/threads.txt`; `.handoff/m5/SPEC.md` C-20, C-23.
**Reopen only if:** a design with no mark reads 0 wrong under P3 with the late-reading handler.

### A38. mpmc() without shared memory: the worker counts its own places ("want n")

**Tried.** The worker sends "want n", the number of free places it offers, and main posts that many jobs. mpmc() came with 1.7.0.
**Evidence.** 2026-12-22, a model of the fallback, Node v26.8.2, M4 Pro (`.handoff/m5/probes/mp2-wantn.txt`): 3 presets fail, each "a worker with a free place idles beside a job": `unwr` after 11 steps, 2,792 states; `thr3` after 14 steps, 5,916 states; `unwr2` after 14 steps, 16,102 states.
**Why.** By the spec: the worker cannot see the job that is already on its way to it, so its count is wrong.
**Verdict.** Refused. Main counts the places (jobs posted and not had back by done / back); the worker only says want / stop. The design so built passes 20 presets, and 11 broken variants fail (`mp2b-design.txt`, `mp2b-controls.txt`, SPEC EVIDENCE).
**Source.** `.handoff/m5/SPEC.md` C-28, addendum A2.
**Reopen only if:** the count travels with what the worker has already received, and the model passes `unwr`, `thr3` and `unwr2`.

### A39. Inlining: push() of mpmc() in two functions, `var` for its state, cold code out of the worker's end, drain() of mailbox() split, its slab loop outside the try block, post() under 100 bytes

**Tried.** Two reports of the audit of 1.7.1 proposed to bring hot functions under V8's inlining limits. Built on 1.7.1 (a639037b), each part apart and with its comments: M0 (top-level `const` / `let` of mpmc() to `var`), M1 (push() + publish()), M01 (both), M2 (worker: place(), run(), drain()), C2c (the report's own text of all of it), C1a and C1f (drain() of mailbox() split), C4b (post() and the reply of WorkerHandle).
**Evidence.** 2026-12-30, Apple M4 Pro, Node v26.8.2, host PRELIMINARY (load1 1.9 to 5.5 for mpmc(), 1.9 to 14.0 for mailbox(), 6.7 to 8.2 for C4b), real worker threads, a fresh process per value, 15 interleaved rounds (C4b: one thread, a stub Worker, 25), time / 1.7.1, medians. M01: 0.930 with 4 workers and 64 words, 0.984 in the second run; the other cells 0.939 to 1.041, inside the old build against itself. M0 and M1 alone: 0.962 to 1.030. M2: 1.156 and 1.178 in two runs with 1 worker and a handler that copies 64 words. C2c, one run: 0.948 to 1.064; with 4 workers and 64 words 0.949, below the old build against itself (1.012 to 1.089): a gain in one run, not run again. C1a and C1f: no gain in any cell that counts, and 1.190 and 1.229 on a fixed lane, 64 words copied, 64 records per drain() (one run). C4b: 0.999 to 1.084 in four cells, old against itself 0.989 to 1.071.
Correctness: no row on the unchanged text failed in the test files of mpmc() (M0, M1, M01, M2, C2c) and mailbox() (C1a, C1f); the red rows are mutants and text checks. The cut probe of B46: 0 red on M1, M01, M2 and C2c, 1,343 of 6,600 on its control.
**Why.** Fewer bytes gave no time (law 6). That push() is inlined after the split is the report's finding on b5aad7d9; no run here looked at it. C2c is 795 bytes smaller only because 1,114 bytes of comments were deleted; with them M01 is 315 and M2 658 bytes larger.
**Verdict.** REFUSED, all of them. The slab loop of mailbox() outside drain()'s try block (S1: called through Reflect.apply; S2: S1 and one more store of HEAD before the loop) was put to the maintainer, Q-IN-1, "What to do with the slab loop outside drain()'s try block?" RULED 2026-12-30, "Leave the engine". S2, onRecord copies the record, a consumer that calls drain() in a loop, host QUIET, 13 rounds, one run: 0.811 at 64 words, 0.437 at 256; Node 22.23.4 and 24.22.1 0.781 and 0.806, 0.479 and 0.393. Against it: no cell of S2 ran twice on Node 26; 1.205 at 32 words (17 rounds, too noisy to rule on); S1, not S2, gained nothing with watch() (0.973 to 1.016) or in Chromium 151 (0.995 to 1.030 on copies, two runs); 465 bytes more, 345 over the limit; the store turns test B5a A8 red. S1 without it gave a record twice at the stack limit (16 repeats in 142,461 throws, 1.7.1 none in 233,257). A tip for users, the copy in a function that onRecord calls through Reflect.apply, was measured the same day and is REFUSED too: on a slab lane, Node 26, two threads, two runs, it took 1.45 to 1.51 of a plain loop's time under watch() at 64 and 256 words (one of the four runs is void, two noisy) and 1.17 and 1.23 at 64 words with 64 records per drain(). In a loop on drain() it gains, 0.71 at 64 and 0.49 to 0.54 at 256, but README's `set(view.subarray(..))` took 0.63 to 0.64 and 0.41 to 0.42. It is ahead of `set()` at 32 words in that loop (0.80, 0.81; `set()` 1.06, 1.08), on a fixed lane at 64 words with 64 records per drain() (0.79, 0.79; 0.81, 0.82) and in Chromium 151 under watch() at 64 words (0.83, 0.84; 0.97, 0.97) (`.handoff/research/recipe/RESULT.md`).
**Limits.** arm64 only, and Node 26 only but for S1, S2 and the tip (Node 22 and 24 one run each, Chromium 151 two). Why S1 shows no gain in Chromium is open. Of eight mpmc() cells two ran twice and four once; one is void (its slow control read 1.049). The idle queue with 1 worker, and the second run of 1 worker with 64 words copied (M2's 1.178), were too noisy to rule on: M2 is refused for no gain, its loss stands in one run. C4b's 1.084 is from a void cell (the old build against itself 1.071).
**Source.** `.handoff/research/inlining/` (INTAKE.md, NEXT-IN.md, `build/mk.py`, `log/mq2.txt`, `mq3.txt`, `mb1.txt`, `c4.txt`, `oracle/`); `.handoff/audit-1.7.1/neon/INLINING.md`, `fable/INLINING.md`.
**Reopen only if:** V8 changes its inlining limits, or a run on real threads puts the whole spread of one of them, the tip not counted (it is there already and is refused for its losses), below 0.95 twice; for S2 also a Node program that calls drain() in a loop and reads slab records of 256 words or more.

---

## B. Engine defects found and fixed

### B1. The mailbox ack counted per drain: accepted records vanished

**Found.** 2026-10-21. The fallback ack carried the credit of one drain. When a transport's post()
delivered the ack and THEN threw, the next drain sent that credit again.
**Evidence.** In range: the producer was credited twice, pushed past CAP, and the consumer's
overflow check killed the lane. Probe on 082daed (Node v26.8.2, `probes-before.txt`): 8 accepted
where 4 fit, drain after 0. 12 records pushed OK after the throw, 0 delivered. Out of range: the
whole ack was ignored and the window stayed 6 of 8. First recorded as an accepted limit ("FULL
forever") from a prose trace; the trace was wrong.
**Verdict.** FIXED in ca4083c: the ack carries the cumulative `delivered` count and the producer
credits the difference, so a repeat adds 0. After: drain 8, window 8 / 8. 16 of the 83 mailbox
tests fail on 082daed. Gates G1, G2, G4a, G4b, G5, G6 with in-suite mutants.
**Source.** Commits 01f788f, ca4083c; plan.md AD7 (b), AD8, AD9; `decisions/0003` B3a note;
`.handoff/b3/b3a3/probes-before.txt`, `probes-after.txt`.
**Reopen only if:** a new ack format stays idempotent under a throw before AND after delivery, and
across the 2^31 wrap.

### B2. A throwing transport off() ran twice and burned the lane id

**Found.** 2026-10-20, review of 51c3260 (E6). off() was called before its field was cleared and
before the teardown.
**Evidence.** An off() that throws ran again from the constructor catch or dispose(), hid the
original error, and skipped the registry delete: the id stayed "already live" for good. The new
tests A1-A7 all fail on 51c3260 (33 of 40 pass there). Of 16 one-line mutants 11 were caught at
once, 3 needed test A7, 2 counted as equivalent (the commit says 15; its parts add up to 16).
**Verdict.** FIXED in 751b19c: the field is cleared first, and at the teardown sites off() runs
last. A constructor catch keeps the original error; dispose() lets off()'s error out.
**Source.** Commit 751b19c; `decisions/0003` "E6"; `.handoff/HISTORY.md` "M3 E6 burst".
**Reopen only if:** a new off() site is added: it must pass the A1-A7 shape (called once, id free).

### B3. push() wrote a record when HEAD or TAIL was corrupt

**Found.** 2026-12-12, planning B3-L. The FULL check was an equality, so any distance other than
CAP meant "room".
**Evidence.** Old build bdb10386: with TAIL forced to 2, 100 or -5 push() returned 0 and
overwrote the payload; the new build returns 4, payload unchanged, STATE 1. The `B3-L A4` unit
tests fail on bdb10386. A related hazard came with the cache itself: see the bare `=== cap` in A6.
**Verdict.** FIXED in ba40d8d: the distance is unsigned and compared `>= cap`; above CAP the lane
retires (Q3, maintainer, 2026-12-12). Lost: "refuse only", which looks like a slow consumer, and a
bare `=== cap`. What it still cannot see: E1.
**Source.** Commit ba40d8d; `decisions/0002` B3-L-Q3; `RA/rvw1/probe.log`; `RA/NEXT-A.md`.
**Reopen only if:** a corrupt lane must be resumable, with a proof that no unread record is lost.

### B4. Two retirement mechanisms that failed at the design stage (B3b, not shipped)

**Found.** 2026-12-13 by lane D's prototype, before any engine code. (1) The gap: a consumer
sealed with fewer fallback records than the producer's count (FBN) never read its SAB records and
said nothing. (2) The bye message retired the producer during a same-id remount.
**Evidence.** Real threads. (1) 200 of 200 rounds: 12,800 published records unread, `attached`
still true. (2) Remount in one task, 200 rounds, producer ended RETIRED: no bye 0, AD14's bye 200,
bye with a latch 199, ruled build 0. Reading FBN before TAIL in the seal also paired FBN 0 with
TAIL 1 (got [4], with 1..3 missing).
**Verdict.** Fixed IN THE PLAN (AD15, maintainer): deliver the prefix, then detach; a `sent` latch
plus a bye delayed by one microtask; seal reads TAIL before FBN. The code has not landed.
**Update 2026-12-15.** Landed since: the seal in af7b911 (B3b-1), the bye in 9ce3052 (B3b-2).
**Source.** `DP/RESULT.md`; `DP/hole.out`, `t0.out`, `final.out`; plan.md C-36, C-42, C-52, C-55.
**Reopen only if:** the B3b code contradicts the probe, or a mechanism delivers past the gap with
nothing missing. The limits that remain are E2.

### B5. A sealed consumer still took records through a leftover listener

**Found.** 2026-12-13, review 1 of B3b-1. terminate() seals a consumer and removes its listeners,
but the fallback `rec` listener checked only `dead`. When an overridden on() returns an off() that
throws and leaves the listener installed, the sealed lane took a later record (drain 1, got [7]),
and a malformed one killed the lane and dropped its sealed SAB records. A plain WorkerHandle is not
affected: its own off() removes the listener.
**Evidence.** Review run on Worker.js 9b41ad7d, 2026-12-13, node v26.8.2, one host.
**Verdict.** FIXED before landing: the listener checks `dead || sealed`. Gate "B3b hook: a throwing
off() that leaves its listener ...", control recUnsealed.
**Source.** `.handoff/lanes-w2/A/rvw1/`; `.handoff/b3/b3b/fix1/`.
**Reopen only if:** a listener is added to either role without the retired-state check.

### B6. A replacement producer never got going, and the consumer took any GEN (was F4 and F1)

**Found.** F1: 2026-12-12, audit F-02. F4: 2026-12-13, review 2 of B3b-1, widened by the main
session. A consumer gave one verdict per life and its counts did not restart, so a second producer
with the same id got FULL for ever. It also compared the SAB's GEN with `m.gen` only: offers with
gen 2, 0 and -1 attached.
**Evidence.** Main probe, CAP 4, on 626e4413: after a first producer had finished its handshake, the
second got FULL on all 12 pushes, in transfer and in shared mode. On 81ce2778 all 12 arrive in each
cell. PR-1 stopped once at review: the takeover lost nothing, but one lost handshake message left a
replacement at FULL for ever. Both such cases are repaired. Main's own run: 74 of the 215 tests in
test/mailbox.test.js fail on 626e4413, 0 on 81ce2778. The thread-order checker (C9) found 10,052 of
10,052 orders bad on 626e4413 and 0 of 21,482 on 81ce2778.
**Verdict.** FIXED in ae59ab5. GEN counts the producers that ended on the transport; the consumer
gives one verdict per generation and delivers the old producer's records first. A valid GEN is a
positive Int32 equal to the SAB word. The fix first planned for F1 ("also require m.gen === 1")
would refuse every replacement: never apply it (law 7). What stays open: E3, E5, F5, and a
replacement stays at FULL when a dead consumer's why-7 nak is lost (pinned by a test).
**Source.** `decisions/0002` Amendment PR-1; `decisions/0003` PR-1 note; tests "PR-1 A1" to
"PR-1b A29"; `.handoff/lanes-w3b/A/gate2/`, `fix1/run.log`.
**Reopen only if:** a replacement stays at FULL on a schedule that loses no message, or a gate of
those tests is dropped.

### B7. frameChannel readInto() could return a torn frame on ARM (was F6, shipped since 1.3.0)

**Found.** 2026-12-13, main session. readInto() copied with plain reads and then loaded SEQ. On ARM64
that load does not hold back earlier plain reads, so the check could run before the copy had ended.
**Evidence.** Two threads, 1 s per cell, two runs, torn frames returned as good: 16 floats, count 2,
producer with no pause, 123 of 12.3M and 279 of 11.5M; 64 floats 103 of 6.0M and 47 of 5.9M; 0 at 512
and 4,096 floats. With the fix, tier FT: 25 runs of 10M good reads, 0 torn; the old text tore in every
run, at the latest at good read 55,087, and so did a build with no re-check.
**Verdict.** FIXED in W3C-1: one Atomics.store between the copy and the SEQ re-check, to a word only this
consumer uses (one 256-byte SharedArrayBuffer per attach, made before the attach). It rests on ARM's
rules and V8's code, not on the JS spec: the copy still races with the fill. Never write "tear-free"
without that. Cost per call, host PRELIMINARY: x1.53 at 16 floats under a producer with no pause,
x1.04 at 4,096; there `false` goes from 13.8% to 29.2% of the calls at 16 floats. The cost was not measured
on x86; the tear run has run there since (Hosted, below).
mailbox() is not affected, by reading: its payload reads sit between two atomics.
**Hosted, 2026-12-14** (ci 49230746533 on 723a789, GitHub runners, one run per job). "At the latest at good read
55,087" holds for the M4 Pro only: on the 4 macOS arm64 jobs the old text tore first at good read 103,917 / 326,404 /
11,042 / 372,146 (Node 24 / 26 / 22 / 26.8.2). The control ran up to 20,000,000 good reads on arm64 (2,000,000 on x64;
`frame-tear.mjs:207` at 723a789 and f05e336; clock only since 2026-12-20, D38), so the latest hosted tear came at about 1/54 of it. On the 4 ubuntu
x64 jobs the old text tore 0 times in 2,000,000 good reads each (FT prints "not provable here (x64)"). Live: 0 torn in
10,000,000 good reads on all 8 jobs.
**Read budget, 2026-12-20 (ruling Q-G1).** ci 50562356204 (14a1aff, ubuntu x64, node 26) was red with 0 torn: 616,457 good reads of 511,902 different frames in the 20 s the live build had, floor 1,400,000. The
engine and the tier were those of 248426c, green on all jobs. FT keeps the floor; its live build now reads past 20 s, to 90 s at the most, while it has fewer than 1.4M different frames (good reads can not be fewer
than those). At that runner's rate the floor comes at about 55 s (derived). A producer that died costs 90 s now, not 0.6 s. Eight controls with a stub consumer and a stub clock hold the stop rule and the judge.
On 60,000 random schedules every run the old rule passed is the same run on the new one, and no tear was lost. Given up: a fault that only makes the reads slow has 90 s to reach the floor, no longer 20 s.
**Hosted, every run whose log is kept, to 2026-12-22.** arm64: the old text tore in 241 of 241 runs, the latest first tear at good read 7,082,414; the build with no re-check in 241 of 241. x64: the old text 0 of 106 (212,000,000 good reads), no re-check 106 of 106.
Live: 0 torn in 3,313,329,897 good reads of 347 runs. The machine code of the optimized readInto() on arm64 (builds 64dc30e0 and b2c8ebdd, Node 22, 24 and 26, one thread, one machine) keeps the order of the calls: load, load, load, copy, store, load; without the fix the store is not there.
**Source.** `research/torn-frame/tally/tally.txt`, `research/torn-frame/probes/asm/asm.txt`; `test/torture/frame-tear.mjs`; `test/Worker.test.js` 32 to 34; `.handoff/lanes-w3c/A/`
plan-P1.md, `p1/time.log`, `evidence/fc2.log`; `.handoff/research/resources-2026-12-13/RESULT.md` P1, P2; hosted:
`.handoff/lanes-w5/N/evidence/ci-49230746533.log` (`gh run view --log`).
**Reopen only if:** FT's live build tears, or its old-text control stops tearing on arm64.

### B8. Mailbox fallback: records lost when foreign code runs inside push() (was F5 and F8)

**Found.** F5: 2026-12-13, review 1 of PR-1. F8: the same day, review of the B5 plans. slow() posted a
record first and counted it after. (a) The attaching ack came inside that post(): FBN was stored one
short and up to CAP accepted records were lost. (b) The record's own ack came inside it and was ignored
as out of range: at CAP 1 FULL for ever. (c) A source that pushes while it is copied took the credit to
-1: 13 accepted, 0 delivered at CAP 4. A real postMessage and a typed-array source do none of this.
**Evidence.** 3,804,920 in-post and in-copy schedules on the landed file, 0 bad. 8 of the 14 new tests
fail on the engine before it, and each of 8 mutants fails its own test.
**Verdict.** FIXED in W3C-2. Credit and FBN are counted before post() and given back on a throw; an
attaching ack that comes inside a record's post() takes effect when the outermost one ends, so FBN is
stored once; gate and credit are read again after the copy. **Refused on the way:** storing FBN at the
ack and lowering it in the catch (a nested push in the SAB, a nested dispose(), then a throw: FBN stays
one too high and the consumer waits for ever), and re-checking the credit without the gate.
**Source.** `decisions/0002` Amendment F5 / F8; tests "FIX F5 ..." in `test/mailbox.test.js`;
`.handoff/lanes-w3c/A/plan-P2.md`, `p2/proof.log`, `evidence/t0-b.log` to `t0-e.log`.
**Reopen only if:** a schedule without a throw after a send loses an accepted record.

### B9. A consumer made a task later left the producer at FULL for good (was E3)

**Found.** 2026-12-13. A consumer ended, its producer sent to nobody, and a new consumer with the id came
a task later: it attached and waited for ever for records that were gone. 8 accepted, 1 delivered, FULL.
**Evidence.** Tier MO on the fixed engine: e1T1 86,735 orders, fbT 386, 0 bad; on the engine
before it 32 of 41,568 and all 90 were bad. 67 of the 71 new tests fail on 9f99d99d.
**Verdict.** FIXED in 9ce3052 (B3b-2): a consumer that ends posts `lw:mb:bye {id, gen}`. A producer that
attached or sent a record retires; one that did neither closes its window until the next hello. What
the bye cannot do: E2, E8, F9.
**Source.** `decisions/0002` Amendment B3b-2; tests "B3b-2 BY1" to "BY18"; `.handoff/b3/plan.md` AD18 to AD21;
`.handoff/lanes-w3d/D/`.
**Reopen only if:** either row ends at FULL with a microtask between dispose() and the new consumer.

### B10. call() left its entry, its timer and its payload when postMessage threw (was F2)

**Found.** 2026-12-12 (F2). A payload that cannot be cloned rejected the call and kept all three.
**Evidence.** 2026-12-14, 4,096 failing calls with a 60 s timeout, 3 runs. Before: 4,096 pending, 4,096 live
payloads, 4,096 timers; after: 0, 0, 0. Deleting the entry without the timer still leaves 4,096 payloads.
On a real thread the process now ends by itself. 22 of the 33 new tests fail on the old engine.
**Verdict.** FIXED in 41ea17a: try / catch / finally in call(), try / finally in post(), send() and the worker's
post, send, reply and error reply. The entry is still registered before the post (A8). post(), send() and
ctx.send() stay at 0 scavenges over 4,000,000 calls each; the time cost of the finally was not measured.
**Source.** `.handoff/lanes-w3d/E/plan-P3.md` P3-1; tests A1 to A5, A12, A13; `.handoff/lanes-w3e/F/b3/logs/`.
**Reopen only if:** a synchronous reply (test A3) stops resolving.

### B11. A reply that could not be cloned hung its call() (was F10)

**Found.** 2026-12-13 (F10).
**Evidence.** 2026-12-14, real thread. Returned, replied and resolved functions and a bad transfer list: each call
rejects with DataCloneError and the thread lives. Before: three timed out, the resolved one ended the thread.
**Verdict.** FIXED in 41ea17a: reply() sends an error reply and no longer throws into the handler. A post() handler
that rejects sends one "error" message to main, and the rejection is thrown again: an unhandledrejection in
the worker, also for a promise the handler had already caught. That ends a Node worker thread with default
flags. Ruled: keep it, and document it. Left over then: a rejection whose name or message cannot be cloned
hung its call. Closed by B18 (d698aea).
**Source.** tests A9, A9b, A9c; `.handoff/lanes-w3e/F/rvw1/logs/real.log`, `attack1.log`;
`.handoff/lanes-w3e/F/RULINGS-F.md`.
**Reopen only if:** another reply path leaves its call waiting.

### B12. _onErr rejected the new worker's calls (was F11)

**Found.** 2026-12-13 (F11).
**Evidence.** 2026-12-14. onError with terminate(), spawn(), call(): the new call was rejected with the old error,
now it is answered. A listener or an onError that throws left the old calls pending, now 0.
**Verdict.** FIXED in 41ea17a: the rejection loop is in a finally and runs only while the failed worker is the
current one (law 8).
**Source.** tests A10a to A10d; `.handoff/lanes-w3e/F/rvw1/logs/attack1.log`.
**Reopen only if:** a handler that swaps the worker leaves old calls pending.

### B13. defer() left its port open when postMessage threw (Q-O1)

**Found.** 2026-12-15, Review 1 of B5b. Where a self-notify wakes at once (A14), defer() gives the next pass a task
through a new MessageChannel. When its postMessage threw after onmessage was set, the empty catch went on to
setTimeout and left port1 open: the record came, but an open port keeps a Node process alive.
**Evidence.** 2026-12-15, M4 Pro, Node v26.8.2, one run per engine, at-once wake emulated. On ac52340 the two new
tests fail for that reason: port1 closed 0 times where 1 is wanted, and a child whose work was done was killed at
its 20 s limit. With the fix both pass.
**Verdict.** FIXED in cbc2f4b (B5b B2): the catch closes port1 in a try of its own, then setTimeout runs
the turn. Tests "B5b A5: defer() with a MessageChannel that fails ..." and "B5b A5: after defer()'s fallback the
process ends by itself"; controls deferNoClose (port1 stays open; the child is still there 5 s after its last
line), deferBareClose (record 2 not delivered) and dropReturn (the record comes before the timer). npm test 552 of
552, one run, host PRELIMINARY.
**Closed as not a defect, the same ruling.** options.wake is read more than once, so a getter could pass one read
and change. The value the engine uses is the one it validates; options.mode and options.id are read twice the same
way.
**Source.** `.handoff/b5/RULINGS-w6.md` Q-O1; `.handoff/b5/b5b/b2/w2-frozen.log`, `w2-new.log`, `fix1/npmtest.log`;
`.handoff/lanes-w6/O/rv/REVIEW-b2.md`. The handler's own close(): B14.
**Reopen only if:** a failure inside defer() loses the pass or leaves a port open (but see B14, Limit).

### B14. A port1.close() that threw in defer()'s handler stopped the deferred passes (was F18)

**Found.** 2026-12-15, round 1 of the review of B5b B2. Where a self-notify wakes at once (A14), defer() gives the next pass a
task through a MessageChannel. Its handler called close(), then turn(). A close() that threw skipped turn() and left `hop`
true, so no deferred pass ran on that lane again; what was pushed later waited for a drain() by hand or a new watch().
**Evidence.** 2026-12-15, M4 Pro, Node v26.8.2, host PRELIMINARY, at-once wake emulated, close() made to throw after it closed
the real port. Old handler: 1 of 4 records, 1 uncaught error. New: 4 of 4 through 3 channels, every port closed, 0 uncaught.
No record was lost, and no real close() is known to throw.
**Verdict.** FIXED in 3c2fd5b: the handler catches what close() throws and always runs turn(). The error is dropped on
purpose: the caller can do nothing about it, and an uncaught error ends a Node process by default. Test "B5b A5:
port1.close() throws in defer()'s handler ..."; control deferBareTurn, the old handler. npm test 554 of 554, torture 24
of 24 tiers, one run each, host PRELIMINARY.
**Limit.** By reading: a close() that throws BEFORE it closes leaves that port open, one for each deferral. The engine has no
other way to close it.
**Source.** `.handoff/lanes-w6/R/rv/r1-logs/`; `.handoff/lanes-w6/R/gate-R1/`; F18 for the first run.
**Reopen only if:** a failure inside that handler loses the pass.

### B15. A call() whose handlers give no value never settled (V01)

**Found.** 2026-12-15, prerelease audit, also in the released 1.4.0. The runtime replied only to a value that is not undefined.
An async handler with no value, or a sync one, left its call() pending until the timeout, for good without one.
**Verdict.** FIXED in d698aea (Q-A1, Q-M1). The call() resolves with undefined when every handler it started has finished,
none has replied and none declares `reply` (fn.length >= 2). A value, a reply() or an error still wins at once.
**What it costs.** A handler that replies later but hides the parameter worked before, and now its call() gets undefined
first: `(...args)`, `arguments[1]`, a default value on either parameter. Run on 1.4.0 and on 07098432, 2026-12-16, Node
v26.8.2, one run each (`W/probe/run-1.4.0.out`, `run.out`). CHANGELOG names it under "Changed". A handler that
declares `reply` and never calls it still leaves the call() pending.
**Source.** Tests U1-a to U1-i; `cases/V01-call-async-void.mjs`.
**Reopen only if:** a way to see that a handler took `reply`, other than fn.length, keeps U1-a to U1-i.

### B16. A reply moved the worker's own buffer away (V03)

**Found.** 2026-12-15, prerelease audit, also in the released 1.4.0. The buffer of a returned view went into the transfer list, so
the worker's array of 64 had length 0 after one call(), also when only `subarray(0, 2)` was returned. The next call() for
it hung (1.4.0) or was rejected.
**Verdict.** FIXED in d698aea (Q-A2): with no list the reply is copied. A visible change; `reply(view, [view.buffer])`
keeps the move. send() and ctx.send() still transfer by themselves.
**Source.** Tests U1-j (the second one holds the move); `cases/V03-returned-state.mjs`; `W/probe/run.out`, `run-1.4.0.out`.
**Reopen only if:** a reply with no list leaves the worker's array shorter.

### B17. A view over a SharedArrayBuffer could not be sent or replied (V16)

**Found.** 2026-12-15, prerelease audit, also in the released 1.4.0. `view.buffer` went into the transfer list unasked: send()
threw DataCloneError, a reply hung its call() (1.4.0) or rejected it.
**Verdict.** FIXED in d698aea: such a view is posted with an empty list and both sides see one memory. The test is
`instanceof ArrayBuffer` first, then Symbol.toStringTag. `instanceof` alone would stop transferring the buffers of another
realm (an iframe, vm), which works today: mutant xferInst, killed by U1-l.
**Source.** Tests U1-k, U1-l; `cases/V16-sab-view.mjs`; `W/probe/run.out`, `run-1.4.0.out`; `W/mut/run.out`.
**Reopen only if:** send() allocates (test A12), or a buffer of another realm is copied.

### B18. A thrown value with no text ended other calls (V36)

**Found.** 2026-12-15, prerelease audit, also in the released 1.4.0. `throw Object.create(null)` made String() throw inside
the error reply. From a sync handler the worker had an uncaught error, and every call() in flight was rejected with it; from an async
one its own call() hung.
**Verdict.** FIXED in d698aea: String() and the reads of name, message and stack are each guarded, and a value with no text gets a
fixed one. The three cross as strings, so one that cannot be cloned no longer hangs the call (B11's "Left over").
Ordinary errors keep their text (U1-o).
**Source.** Tests U1-m, U1-n, U1-o and the case added to A6; `cases/V36-null-proto-throw.mjs`; `W/probe/run.out`.
**Reopen only if:** a thrown value reaches any call() but its own.

### B19. Records vanished when the fallback ring could not be allocated (V50)

**Found.** 2026-12-15, prerelease audit; the mailbox was not released. A fixed lane's consumer allocates its ring at the first
fallback record, in the message listener. When that threw, the record was lost, the later ones were delivered behind the gap,
and neither end was told. Chromium 151.0.7922.34 with its ArrayBuffer memory used up, 3 runs: 6 records accepted, records
4, 5 and 6 delivered, records 1, 2 and 3 gone.
**Verdict.** FIXED in 67d4065 (law 1): the consumer fails closed, the same error goes on to the transport, the producer gets the
bye and push() returns RETIRED. What was accepted and not delivered is lost: with the failure forced, 20 accepted, 0
delivered, `pending` null on both ends (`W/probe/run.out`).
**Source.** Tests U4-a to U4-d; `decisions/0002` amendment W6C-4; `cases/V50-ring-alloc-fails.mjs`;
Chromium: `.handoff/audit-w6b/verify/cases-2/V52-ring-alloc-in-browser.mjs`, `verify/results-2.tsv`.
**Reopen only if:** a record is delivered behind a gap.

### B20. mailbox() on a destroyed handle gave a lane that was FULL for good (V20)

**Found.** 2026-12-15, prerelease audit, unreleased. push() returned FULL 200 of 200 times and watch() returned true.
**Verdict.** FIXED in 67d4065: handle.mailbox() and mailbox(handle, ...) throw what spawn() throws. A lane built before
spawn(), or between terminate() and spawn(), works as before. A handle from a second copy of the module is not recognised
(by reading). handle.frameChannel() on a destroyed handle did not throw then; fixed in B29 (F21).
**Source.** Test U4-e; `cases/V20-mailbox-on-destroyed.mjs`.
**Reopen only if:** a lane between terminate() and spawn() is refused.

### B21. `mode` of a later consumer stayed as configured (V25)

**Found.** 2026-12-15, prerelease audit, unreleased. A producer that has had its answer offers no more, so the next consumer took
all 50 records as messages and still read "auto" or "shared".
**Verdict.** FIXED in 67d4065: a fallback record taken while not attached sets "transfer"; an offer that attaches later sets
"shared". Mutants: always, and only while no generation is known; both are caught.
**Source.** Tests U4-f; `cases/V25-mode-after-replaced.mjs`.
**Reopen only if:** a consumer that has taken a record reads its configured "auto".

### B22. The capacity check named a bound that could not be built (V31)

**Found.** 2026-12-15, prerelease audit, unreleased. The check, its message and the texts said 2^29, which the 2^30-byte
bound on the payload refuses for every type and width. The largest is 2^28 (i32, 1 word), 2^27 for f64 and for an i32 slab lane, 2^26 for an
f64 slab lane.
**Verdict.** FIXED: the texts in 1df384e, the engine in 67d4065.
**Source.** Test U4-h and the one in test/mailbox-slab.test.js that builds the largest lanes; `cases/V31-capacity-2p29.mjs`.
**Reopen only if:** the payload bound changes.

### B23. A shared consumer stayed on a producer that had ended (V04)

**Found.** 2026-12-15, prerelease audit, also in the released 1.4.0. A shared consumer took one SharedArrayBuffer in its life. After the
producer's dispose(), or terminate() + spawn(), it gave the old last frame for good while produce() returned true.
**Verdict.** FIXED in 72136e0. The header's word [3] is LIFE (ENDED, TAKEN, MOVED). The consumer moves only when its own producer has ended, to
one that has not ended and that no consumer has taken. terminate() sets ENDED for the consumers on the handle: a dead worker cannot.
**Evidence.** 2026-12-16, Node v26.8.2, a worker's producer replaced under a consumer kept on main, 10 frames from the new one: 07098432 reads
frame 1, ca947a41 the newest (`w7/D/probe/out1/docs2-*.txt`). Chromium 151 and Firefox 153 too (`U/u2/coder/logs-r3/browser.txt`).
**Refused.** A token in the offer: A22. **Limits.** E14, E15.
**Source.** Tests U2-a1 to U2-a10b, U2-f3, U2-f10 to U2-f13; `decisions/0001` amendment 2026-12-16; `cases/V04-shared-consumer-one-sab.mjs`.
**Reopen only if:** a consumer leaves a producer that has not ended, or two channels that each have their own byte length mix.

### B24. Ring buffers lost with a consumer never came back (V02)

**Found.** 2026-12-15, prerelease audit, also in the released 1.4.0. A buffer held by a consumer that is gone, or on its way to it, was lost. With
all `count` lost, also when they were sent before the first consumer existed, produce() returned false for good.
**Verdict.** FIXED in 72136e0. On a hello the producer posts a mark behind the frames already sent; the answer says what the consumer holds, and
only what is neither back nor held is allocated. A mode "transfer" consumer posts a hello for this. produce() did not change.
**Evidence.** 2026-12-16, Node v26.8.2, one consumer replaced 50 times with a frame on its way, `count` 2 and 3: the new one reads and the pool is whole 50 of
50 times on ca947a41, 0 of 50 on 07098432 (`w7/D/probe/out1/docs-*.txt`, S10). 3,000 random schedules, two sizes: never above `count` (`p4.txt`, F1).
**Caught by review 1, never released.** The first build (34415794) took the mark for a bye. An ended shared consumer beside a live ring producer
answered it with a hello, which brought the next mark, without end: 80,354 messages to main in 1 s in Chromium 151 and 47,933 in Firefox 153, and 0
with the fix (`U/u2/coder/logs-r3/browser2*.txt`). Test U2-f16 holds it.
**Refused.** Top up at the hello: A23. **Limits.** E16, E17. **Later.** The overlap of two producers: B27.
**Source.** Tests U2-a11 to U2-a14, U2-a23, U2-f4 to U2-f9; `cases/V02-ring-late-consumer.mjs`; D22.
**Reopen only if:** free + in flight + held is above `count` under one producer, or a ring produce() posts for this.

### B25. readInto() gave one frame twice (V21)

**Found.** 2026-12-15, prerelease audit, also in the released 1.4.0. A publish was SEQ, PUB, SEQ, FRAMES. A readInto() between the last two copied the
new frame under the old number; `hasNew` then stayed true and the next call gave it again.
**Verdict.** FIXED in 72136e0: SEQ, PUB, FRAMES, SEQ, still five atomics per produce(). read() can still give a frame twice, at one point, between PUB and FRAMES.
Loading PUB first would hide a frame instead.
**Source.** Tests U2-a18 to U2-a20, U2-f14; `cases/V21-hasnew-again.mjs`; `w7/D/probe/out1/docs-*.txt`, S9.
**Reopen only if:** readInto() returns true with a frame that is not number `lastFrame`.

### B26. `dropped` left out the frames before the first read (V22)

**Found.** 2026-12-15, prerelease audit, also in the released 1.4.0. 5 frames published and 1 read gave `dropped` 0.
**Verdict.** FIXED in 72136e0: it counts from the attach, and goes on over a move with the old producer's unread frames (Q-U1, maintainer, 2026-12-15).
`lastFrame` and `received` start again. Counting from 0, the audit's fix, gave 10,001 for a late consumer (D22, M3).
**Evidence.** 2026-12-16, Node v26.8.2, one run: 100 frames, then a consumer, then 5 frames and 1 read: 4 on ca947a41, 0 on 07098432 (S7). The audit's own case
still reads 3 and not 4: frame 1 can precede the attach.
**Source.** Tests U2-a15 to U2-a17, U2-f3; `cases/V22-dropped-first-read.mjs`; `U/u2/coder/logs-r3/probe3.txt`.
**Reopen only if:** a consumer that read every frame since its attach has `dropped` above 0.

### B27. Two ring producers that overlap could stop for good (was F22)

**Found.** 2026-12-16, review of wave 7 lane D (F22). Two ring producers of one size on one transport share the buffers that come back. A buffer the old one has sent is detached in the new one's pool;
72136e0's `if (free.length < count)` then refused the good ones, and every `produce()` of the new one threw. 1.4.0 could stop too, with a new consumer in place of the kept one.
**Verdict.** FIXED in 24cddcc (wave 7 lane F, Worker.js 6e2f80b2), in three rules, none enough alone (D24): (1) `produce()` passes over a buffer that is detached when it takes it
(the view constructor throws and the catch takes the next one; a producer that is alone pays nothing, test U3-6); (2) when a buffer comes back to a full pool, detached ones make room; (3) a hello counts only live buffers.
A `fill()` that detaches its own buffer and throws: 1.4.0 and ca947a41 threw on every later `produce()` and a new consumer did not cure it; now the user's error comes out and the
buffer is replaced when the next consumer is built (`w7/F/probe/fill.mjs`, U3-7). A lone producer whose user kept a buffer from a throwing `fill()` and detaches it later: the same, at `count` 2 one more frame, then `false` until a new consumer (`w7/F/review1/edge-*.txt`).
**Before.** 2026-12-16, Node v26.8.2, MessageChannel, host QUIET (`w7/D/probe/out1/overlap-host.txt`), one run, `count` 2 and 3, 3 frames each in the overlap, then 20 from the new one: ca947a41 threw 20 of 20 and the consumer stayed on an old frame;
07098432 and 1.4.0 threw 0 of 20. With 1 frame each, or frames from one only, ca947a41 was right. A new consumer did not cure it, a new producer did. Without the cap of 72136e0 the kept consumer read again, but with a new consumer the channel was dead in 4 of the 24 cells (`overlap-nocap.txt`).
**Evidence.** 2026-12-16, Node v26.8.2, one run each, correctness only. Host QUIET for the browsers, the tests and torture (`out/b3.log`), PRELIMINARY for the fuzz in `out/` (`PLANNER-BRIEF.md`) and the real threads (`review1/r2.log`). overlap.mjs, 24 cells: ca947a41 4 DEAD, 6e2f80b2 0. q3.mjs "both", 300 schedules: 175 dead on ca947a41, 0 on 07098432, 0 dead and 0 throws on 6e2f80b2. Chromium 151.0.7922.34: 4 of 24 and 204 of 300
dead, now 0 and 0; Firefox 153.0: 4 of 24 and 203 of 300, now 0 and 0 (`w7/F/out/b3.log`). fuzz.mjs, 4 rows of 4,000 schedules, dead: 1.4.0 0 / 250 / 538 / 859; ca947a41 894 / 983 / 603 / 623; 6e2f80b2 0 / 0 / 0 / 0
(`w7/F/out/fuzz-*.txt`, `w7/F/B1/t0/fuzz-retry-purge.txt`). The reviewer's fuzz3.mjs, 11 rows of 4,000 with up to three producers: 0 dead on 6e2f80b2, 150 to 899 per row on ca947a41 (`w7/F/review1/fuzz3-*.txt`).
Real threads, 150 schedules each way: 0 dead on 6e2f80b2; 27 and 38 on ca947a41 (`review1/thread-*.txt`). Alone nothing changed: a golden of 500 schedules without an overlap is byte-identical (`probe/golden.mjs`; 1.4.0 differs in 500).
Tests U3-1 to U3-8: 7 fail on ca947a41, U3-6 is a guard; `npm test` 656 of 656; torture 24 tiers rc 0 (`w7/F/out/b3.log`).
**Mutants.** The plan's 15 plus the reviewer's 17; at first two rules held in one pool state only (C22). All 17 of `w7/F/out/fix1.log` now fail a test. Left alive, judged equivalent or not worth a test: a live buffer put at the
bottom of the pool, and a purge that skips `{bytes}` pools (the code has no such branch).
**Limits.** `produce()` still throws when the other producer's `produce()` is called inside its `fill()` and sends the same buffer, the old one in the new one's or the new one in the old one's; the next call is right again (`w7/F/review1/edge-6e2f80b2.txt`, `w7/F/review-docs/run.txt`). With `count` 10,000 and the whole pool sent by the other producer it throws a RangeError; at 4,000 it does not (`w7/F/review1/deep.txt`). `free` can count buffers the other producer has sent, also after that one's dispose(), until `produce()` passes over them or a return or a hello drops them (`w7/F/review-docs/run.txt`: `free` 2, none writable).
On a transport that delivers inside `send()` an overlap with one consumer gave 0 throws in 8,000 schedules (fuzz3.mjs, rows SYNC); with three or more consumers of one size alive, on both ends, it can throw; with at most two it did not in 8,000 schedules (`w7/F/review-docs/run3.txt`; E15).
**Refused.** A24. **Source.** `w7/F/PLAN.md`, `w7/F/PLANNER-BRIEF.md`; tests U3-1 to U3-8; D24.
**Reopen only if:** a schedule of ring producers of one size that overlap, with one consumer, leaves the last one dead on a transport that keeps the order, also one that delivers inside `send()` (overlap.mjs, q3.mjs, fuzz.mjs and fuzz3.mjs at 0 dead).

### B28. Two ring consumers alive at once could stop the channel (was F23)

**Found.** See F23.
**Verdict.** FIXED in 248426c (wave 8 lane A, Worker.js a91fa9d2), in three rules, none enough alone: a consumer does not send back a detached frame (SKIP); a detached frame is not "held" in the answer to a mark (HELD); dispose() of a ring
consumer that had a frame posts one plain hello after its teardown (ASK). The producer, read() and readInto() did not change.
**Evidence.** 2026-12-19, Node v26.8.2, one run each. oc.js, overlap row: 14 of 24 stopped on 9ee37b9a, 0 now; the row where both stay alive 24 -> 0; the other rows 0 before and after; the same counts in Node, Chromium
151.0.7922.34 and Firefox 153.0 (`w8/A/qa/oc-node-9ee37b9a.log`, `w8/A/qa/oc-node-a91fa9d2.log`; browsers before: `w8/A/probe/out/step4.txt`, now: `w8/A/combined/oc-browser-a91fa9d2.txt`). Real handle and worker, both browsers, both directions: 12 of 32 stopped (`w8/A/probe/out/b1c/oc-handle-9ee37b9a.txt`), now 0 (`w8/A/combined/oc-handle-a91fa9d2.txt`).
fuzz2c.mjs, 4 rows of 2,000 random schedules, up to three consumers, dead: 9ee37b9a 308 / 287 / 410 / 391; SKIP 15 / 34 / 1 / 0; SKIP + HELD 15 / 33 / 1 / 0; SKIP + ASK 0 / 3 / 0 / 1; all three 0 / 0 / 0 / 0
(`w8/A/probe/out/vars1.txt`). The reviewer's own fz.mjs (a real handle, handlers that build, dispose and throw, respawn): 48,000 ring schedules, 0 dead, 267 to 750 per 2,000 before (`w8/A/review-f23/r1/out/fz-2000.txt`, on 82727701, the same `frameChannel` code; on a91fa9d2 600 a row, the same counts: `w8/A/review-f23/r1/r2/out/fz-*.txt`).
Tests W8-F23-1 to -11 (10 fail on 9ee37b9a, -7 is a guard); torture T7 "F23 chain", 4,096 cycles.
**Limits.** E15 (update), E18; a bare transport (E17). Producers of different modes and one byte length on one transport: the extra hello can bring a live shared producer's offer again, and an "auto" consumer can take it after
that producer ended: 10 of 12,000 schedules stop only on the new build, 463 only on the old (`w8/A/review-f23/r1/out/fz-N.txt`, run on 82727701, the six fifo rows "shared prods", "... respawn", "... counts"; smallest case: `w8/A/review-f23/r1/min-stale.mjs`); the README asks for different byte lengths per channel. (That of 1.5.0 also asked for the same `mode` at both ends; since 1.6.0 the ends may differ, B31.) Ends of 1.4.0 and of this build on one transport (same log): 1.4.0 consumers the same on both builds; 1.4.0 producers: 24 of 16,000 stop only
on the new build, 4,807 only on 9ee37b9a (a 1.4.0 producer cannot answer a hello); one end mixed: 273 of 24,000 and 2,972.
The whole of that log, 48 rows, 96,000 schedules: 329 stop only on the new build, 9,984 only on the old, 33,907 on both. The 24 mixed rows of `fz-2000.txt`, 48,000 schedules: 255, 4,069 and 16,485. On a bare transport all three rules leave 170 / 214 / 17 / 24 of 2,000 dead (E17).
Of the 96,000, 64,000 are in the rows that use 1.4.0 (in the "mix" rows each end draws its version, so about 1,200 have no 1.4.0 end, derived: `.handoff/lanes-w10/D10/probe/emu.py`): 319 of them stop only on the new build and 21,719 on both; the other 32,000 mix modes of one version: 10 and 12,188.
**Run again on 1.6.1, 2026-12-23** (94848612, Node v26.8.2, one run, correctness only; `.handoff/lanes-w10/D10/probe/fz-N-161.txt`, the same 48 rows): in the rows that use 1.4.0 21,406 of 64,000 stop, in the others 3,745 of 32,000 (12,198 on 82727701); 3,488 of those 32,000 end with a "transfer" consumer and a "shared" producer, which gets no frame by the README. With one producer and one consumer, never replaced (`plain.txt`, 1,000 frames a cell):
a "transfer" consumer of an "auto" or "shared" producer reads none while produce() returns true, whichever end is 1.4.0, in 8 of 8 cells; the other 28 mixed cells read every frame.
RULED 2026-12-23 (maintainer, "One line"): llms.txt and README say to use one version at both ends.
**Source.** See F23; the sums: `research/canvas-audits/tally/tally.txt`.
**Reopen only if:** oc.js's overlap row above 0 of 24, or a random schedule of one ring producer and several consumers on a transport with post() and on() leaves the survivor dead.

### B29. frameChannel() on a destroyed handle did not throw (was F21)

**Found.** See F21.
**Verdict.** FIXED in 248426c (wave 8 lane A): the check sits in the export, as in mailbox(), and the method calls the export. Same error class and message as spawn(); it comes before the options errors.
**Evidence.** W8-F21-1 and -2 fail on 9ee37b9a; -3 (a channel built before the first spawn(), and between terminate() and spawn()) and -4 are guards. F21 alone did not change the worker's source (9ee37b9a against d98a8edc, `w8/A/probe-f20/out/step1.log`).
**Reopen only if:** a channel built between terminate() and spawn() stops working.

### B30. terminate() stopped half way when a consumer could not copy its positions (was F20)

**Found.** See F20.
**Verdict.** FIXED in 248426c (wave 8 lane A): the 96-word copy is made in the consumer's constructor, when the lane can share; seal() allocates no buffer. An allocation that fails is a RangeError out of mailbox(), with nothing registered or posted.
**Evidence.** 2026-12-19, Node v26.8.2: seal.mjs: no error, all ids free, STATE 1 on each, `destroyed` true (`w8/A/qa/seal-a91fa9d2.log`; 9ee37b9a: a RangeError, 2 ids taken, `w8/A/qa/seal-9ee37b9a.log`). Golden of 2,000 random schedules against the build before: 0 differ. The reviewer's
fault.mjs, 20,000 schedules with refused allocations: 0 violations (`w8/A/review-f20/r1/o5/`). W8-F20-1 to -6 fail on 9ee37b9a.
**Refused.** The allocation at the attach (a throw there sends no answer, and a later copy of that offer is ignored); carry on past a throwing lane (its STATE stays 0). By reading.
**Limits.** 384 bytes for every consumer that can share, also in the worker, where nothing seals it. At the stack limit terminate() / destroy() can still throw half way; calling it again ends the rest, but see E19. (Not true of `destroy()` from aa3d5bc to B41.)
**Reopen only if:** terminate() or destroy() throws for a failed allocation.

### B31. The two ends of a frameChannel differ: no frame, no error (V05); counters past 2^31 (V41)

**Found.** Audit 2026-12-15, also in 1.4.0.
**Verdict.** FIXED in 5f02fe9 (wave 8 lane E1, Worker.js c176ce31), seven rules (decisions/0001 W8E-F1 to -F5): the producer's count; refusal bit + hello; the switch to the ring with the newest frame sent again; the follow; the mark answered by a consumer whose producer has ended; listen before post; a second check of the memory after fill().
**Evidence.** 2026-12-20, Node v26.8.2, Chromium 151 and Firefox 153, one run each, correctness only. V05 HELD in Node, V06 HELD, 28 of 28, in Chromium 151 and Firefox 153, V41 HELD. Golden, 3,000 random schedules with equal options against a91fa9d2: 0 differ (`w8/E1/golden.mjs`). fov.mjs, one kept consumer, producers of mixed modes replaced with an overlap, 6 rows of 3,000: 1,739 to 1,993 dead on a91fa9d2, 0 now.
fmix2.mjs: 16 worse in 40,000, all dead on a91fa9d2 too with equal options (E14 (c)). oc.js 0 of 24 in every row and host. Shared produce(), read(), readInto(): 0.00 to 0.08 bytes a call, also past 2^31, control 40. The reviewer's own runs (`w8/E1/review-r1/`): 868 cells with a throw or a re-entry at each foreign call of the switch, 54,000 random schedules with FRAMES seeded at 0, 2^31 - 3 and -3, 37,908 join cells of 2 to 4 consumers: 0 endless, 0 lost, 0 dead outside E14 (c) (0 to 73 of 1,500 random schedules a row, by a heuristic); 48 of the 868 cells throw the TypeError of E20 (a).
HEAD beside a 1.4.0 end in one channel throws in 72 of 3,000 random schedules where a91fa9d2 did not; by the reviewer's reading, those that kept a stack go through the 1.4.0 end (its stale buffer sent twice, or a view on a detached buffer). llms.txt tells the user to use one version at both ends since 2026-12-23 (B28) (`w8/E1/review-r1/gates.txt`, row fz-shared).
**Refused.** A27, A28, A31.
**Limits.** E14 (c), E15, E20, costs 1 to 5 of `w8/R/PROPOSAL.md` section 2. At 2^32 frames the counters start again at 0 and read() gives null for that one frame, while `hasNew` is true: `while (c.hasNew) c.read()` spins until the next frame (`w8/E1/qa/boundary.test.mjs` QA-11; decisions/0001 W8E-F5).
**Source.** `w8/E1/PLAN.md`, `w8/E1/CLASS.md`; decisions/0001 W8E-F1 to -F5. Tests: `test/frame-switch.test.js` W8-G-1 to -10.
**Reopen only if:** V05, V06 or V41 fails, or a schedule of fov.mjs with one kept consumer is dead.

### B32. The canvas: nine ways to lose the picture, the loop or a listener (F19's V07 to V09, V11 to V13, V15, V23, V24)

**Found.** Audit 2026-12-15, all in 1.4.0 too. **Verdict.** FIXED (wave 8 lane E4, Worker.js a33c42e0, wave 8 lanes E2, E3 and E4). adoptCanvas() throws without a worker, before the transfer; the worker keeps the last canvas with its newest state for a late onCanvas();
a second adoptCanvas() runs the callback again (Q-R4); a pause has its own message and flag (Q-R5); an adoption is live while the handle's `_cv` is its token, and terminate() ends it last, after its own teardown (law 8); a loop has an id; listeners sit in a Set.
A late onCanvas() gets the canvas only if no control has used it; else it waits for the next adoptCanvas() (Q-E3-1, Q-E4-1: see A32).
**Rulings.** Q-R4 (the callback runs again), Q-R5 (a pause reaches onVisibility()), Q-E2-1 (keep the picture of a late second onCanvas(), maintainer, 2026-12-20), Q-E3-1 ("Only an untaken one", 2026-12-21), Q-E4-1 ("Wait", 2026-12-21).
**Evidence.** 2026-12-21, Node v26.8.2, Chromium 151 and Firefox 153, one run each, correctness only, host QUIET (`w8/E4/b2/gates-run/run.log`, files next to it): the nine case files HELD (`gates/V07.txt` and the eight next to it; VIOLATION on c176ce31, `w8/E2/base-run/`);
WT-canvas.mjs 32 checks, 0 bad (`gates/WT.txt`); cv.mjs c1 to c7 (`gates/cv.txt`). Order of callback, onVisibility, onResize for a late onCanvas(): as for an early one, both browsers (`order.txt`). Tests: 232 in test/Worker.test.js (190 on 5f9cd95), `npm test` 793 (751 on 5f9cd95; the docs helper's run on a private copy, 2026-12-21),
torture 24 tiers (`torture.log`), 70 mutants of the landed rules, 0 survived (`mutants-0.log` to `mutants-3.log`). Bytes per frame: step-alloc `raf` new 14.736 against base 14.735 (+0.5 allowed), `timer` new 14.611 against base 15.651; controls add 48.0 and 48.2 (`step-alloc.txt`); see D40 for what that probe cannot say.
Programs: P1 to P4 as c176ce31 (`w8/E4/probe/out-b1-Worker-a33c42e0.txt`), P5 and P6 in A32.
**Caught in review** (`w8/E2/review-r1/` (r1 and r2), `w8/E3/review-r1/`, `w8/E4/review-r1/`, `w8/E4/review-r2/`; four REJECTED rounds (E2 r1, E2 r2, E3 r1 on the design, E4 r1 with two LITERAL findings), then E4 r2 APPROVED). (1) E2 r1: a listener that takes itself off and registers again was walked without end by Set.forEach: the worker hung in both browsers, with lane R's probe build too, whose 32 cases had read OK (law 7 again). walk() bounds it.
(2) E2 r2: a late second onCanvas() wrote the size again and erased a picture that survives on c176ce31: ruled "Keep the picture" (Q-E2-1). The first fix, a replay that writes a size only if it differs, still erased it at the next resize or second canvas, and with a control that sets its own width.
Now a late control writes at a message only if no other control has written for it, and its replay writes only if the size differs from the last one the engine wrote (`w8/E3/PLAN-DELTA.md`, O9 to O11; A33).
(3) E3 r1, DESIGN: the replay of a canvas that another control had taken broke P1 to P4 (A32); ruled Q-E3-1, built as O12b. (4) E4 r1, two LITERAL REJECTs of cf007d30. RETAIN: `skip` was cleared only in adopt(), so a waiting control that was disposed and kept by the caller held the canvas it waited out through every later adoption
(shape 14 of `w8/E4/review-r1/shapes.mjs`: alive on cf007d30, freed on c176ce31); fixed (`dead = true; skip = null;`), gate W8-E4-14; it never shipped. GATE TEETH: the replay guard `if (late && !skip)` had been called equivalent by reading, and a mutant of it survived all 230 tests: the replay's tell(kept) gave a waiting control's onVisibility listener `true` and resumed its loop (D41); gate W8-E4-15.
(5) E4 r2 of a33c42e0 with test/Worker.test.js fcf7cef3: APPROVED. Also in review: one mutant that removed two rules at once was killed for the second only, and nine mutants of the landed rules passed all 206 tests then: one mutant per rule.
**Changed on purpose.** `ctl.visible` is the tab alone. resume() in a hidden tab waits for the tab. ctl.pause() before the first canvas, or inside the callback, holds: the first visibility message used to undo it. A late callback gets its first onVisibility and onResize calls (F6), and a late control alone on a canvas that draws only in its callback is cleared at its first onResize write, as an early one is (effect (c); `w8/E4/b2/gates-run/matrix.txt`, rows `early -, late cb` and `early cb, late -`; the W8-E3 tests).
onCanvas() inside a callback waits for the next canvas (Q-E4-1) and no longer loops.
**Tried for (2) and refused**, 2026-12-20: A33 (the matrix of one write per message, compare with `canvas.width`, a mark per message). **Tried and refused for A32:** the replay of a canvas that another control holds (A32). Law 7 again: put every candidate through one matrix, with the old engine beside it.
**Limits.** Two controls on one canvas (two late ones made in one run, or an early one and a waiting one at the next): a relative transform adds up in the later one (use setTransform()); two early controls each clear it at every resize. A listener added after an `await` in the callback counts as added outside. A worker that failed to start still takes the canvas and loses it. The worker keeps its last canvas until it ends.
Law 5, by the planner's reading, no test (`w8/E4/PLAN-DELTA.md` O12a): a setter that throws leaves `p` 0, so a late control replays and throws again (reported by fail), and no callback runs anywhere; a user who posts a reserved `lw:canvas` with `w` 0 breaks the "taken" test. By the reviewer's run: terminate() called from inside a ResizeObserver's own observe() or disconnect() leaves listeners (a stub or polyfill only; c176ce31 left more). walk(): E21.
**Refused.** A29, A30, A32, A33. **Source.** `w8/R/PROPOSAL.md` section 4; `w8/E2/PLAN.md`, `w8/E3/PLAN-DELTA.md`, `w8/E4/PLAN-DELTA.md`.
**Reopen only if:** one of the nine cases, WT-canvas.mjs or c1 to c7 fails.

### B33. R1: a handler that registers itself again was called without end for one message (fixed, E-1)

**Found.** Audit-w8 R1 (fable FA-1; MEDIUM, as old as 1.5.0): Set.forEach visits an entry deleted and added again, so `off(); on(fn)`
inside fn loops; the worker hangs (V17: no answer in 3 s). Six sites: worker raw, worker typed (call and post branch), handle raw,
handle typed, handle on("error") (`_onErr`).
**Verdict.** FIXED, aa3d5bc: X1 as a countdown `left = set.size` (Q-V2 (a), Q-E5-1 (i); A34 for what it does not do).
**Evidence.** Gates: handlers.test.js W8-E5-1a to 1h, 1c2, 1g (14 rows; 10 red on a33c42e0). Caught in review r1: `_onErr` had no gate (1g)
and `open++` before the guard survived (1c2): law 4 again.
**Reopen only if:** a handler site is added with no row of handlers.test.js.

### B34. R12: destroy() and the adoption teardown stopped half way on a foreign throw (fixed, E-3)

**Found.** Audit-w8 R12 (neon N-09; LOW, new in this release). destroy() called terminate() before `_dead = true`; me.end() had no
try/finally; a second adoptCanvas() whose old.end() threw never wired the new adoption.
**Verdict.** FIXED, aa3d5bc: X12b (Q-V8 (a)) and a guard found in review r1 (`w8/E5/review-e3/`): the new wiring runs only
`if (this._cv === me)`, because a foreign teardown that calls terminate(), destroy() or adoptCanvas() before it throws has already ended
the new adoption (without the guard: 1/1/1 listeners left that nothing removes; RETAIN).
**Evidence.** Gates: Worker.test.js W8-E5-3a to 3d, 3c2 (mutants A3, B2, C2 each killed by one row). Law 8 held: terminate() and what it
calls never read `_dead` (review-e3 r1, law-7 check). Mutant A2 (the clears before terminate()) is NOT equivalent (wave 9
lane T, by run): it empties `__lwFc` before terminate() walks it, so the memory a main consumer reads never gets ENDED (W8-E5-3e: 0 !== 1), and a handler that a foreign
`removeEventListener` registers during the teardown stays (W8-E5-3f: [1,1,0]). Each half alone is killed by its own test only.
**Update 2026-12-22.** `_dead` first, with `if (_dead) return` before it, made a destroy() that threw final: B41.
**Reopen only if:** a foreign throw in destroy() or an adoption teardown leaves a listener, a handler or a channel behind.

### B35. The canvas control rows R2 R4 R5 R6 R7 R10 R11 (fixed, E-2)

**Found.** Audit-w8 (`audit-w8/verify/VERDICTS.md` section 3): R2 (N-01) a walk of resize or visibility listeners followed a chain of additions to the cap (31 calls, V102); R4 (FA-3 a, N-05) a control made in a hidden tab read visible, and its loop ticked (V104); R5 (FA-3 b, N-06) `ctl.visible` true in the callback of a canvas adopted in a hidden tab, also the first (V105); R6 (FA-4, N-03) a new `frame()` left the old loop's pending frame or timer (V106, V116); R7 (FA-5, new in this release) a listener that B's callback puts on control A piled up, one per canvas (V107); R10 (N-04, MEDIUM) a rejected native promise from the callback never reached `h.on("error")` (V110); R11 (N-08) `frame()` on a disposed control ran a loop (V111). R2, R4, R5, R6, R10, R11 are as old as 1.5.0 (R5: for the first canvas); R7 is of this release.
**Verdict.** FIXED, Worker.js 80f542ed (frozen before: 3f837e6f): X2c (E21, E22), X3 (`visible = kept.visible !== false`), X4 (lw:canvas carries `visible`), X5 (`pauseLoop()` first), X7 (add() pushes its off function to the list of the control whose callback runs; adopt() runs and empties it), X10 (a native promise gets a `.then` that calls `fail` and throws again; the replay the same), X6 (Q-V5 a: a disposed control's frame() returns a no-op). Q-V4 (a) engine for R7.
**Limits of R7 (reviewer-verified, documented).** (1) `dispose()` of the control that added the listener does NOT remove it from the other control: `mine` is emptied, not called; the off function it returned does. (2) A listener added inside a resize or visibility listener, or after an `await` in the callback, is permanent, as in 1.5.0 (`kept.cur` is the list only while the callback runs, and `inCb` is false after it).
The same holds when the listener goes to ANOTHER control: pinned by W8-E6-limit-4 (added inside a listener) and limit-5 (after an `await`), 3 calls after 3 canvases; red when `kept.cur` is not restored after the callback.
**Evidence.** Gates: Worker.test.js W8-E6-2a to 2h (R2, R2 edge, R4, R5, R6, R7, R10, R11), W8-E2-14 (its last line now reads: frame() after dispose() runs nothing, Q-V5 a) and W8-E2-18 (interval line [40, 70, 70, 40, 40]). Review `w8/E6/review-e2` r1 REJECTED one blocker: X10's rethrow (M10) and native-only check (M18) survived; closed by 2g's added asserts; r2 APPROVED. Docs: README canvas bullets, Worker.d.ts, llms.txt, CHANGELOG Fixed (lane E6).
**Reopen only if:** a control row has no row of Worker.test.js, or R7's limits (1) or (2) bite a program.

### B36. frameChannel ring: dispose() inside fill() sent the frame, and a throw after it kept a buffer (was F25, R8)

**Found.** F25.
**Verdict.** FIXED, X8 (Worker.js ab4be794; before: ff9a4777). Commit "fix: the frameChannel rows of the audit (R8 R9 R13 R15), mailbox F24", wave 9 lane E: the ring `produce()` reads `disposed` after `fill()` and returns false; its catch rethrows without putting the buffer back.
**Evidence.** 2026-12-22, Node v26.8.2, one run each, correctness only. `test/frame-switch.test.js` W9-E-1 to -8: ff9a4777 21 of 28 in the file (red: W9-E-1 and -3 to -8), ab4be794 28 of 28. V08 and N021 HELD. Each half of X8 reverted alone turns a test red. W9-E-2 (a shared producer whose `fill()` loses the memory and disposes) is a guard: green on both builds.
**Source.** `.handoff/lanes-w9/E/NOTES-E4.md`, `.handoff/lanes-w9/E/probe/`, `.handoff/lanes-w9/E/review-e4/`.
**Reopen only if:** W9-E-1, W9-E-1b, V08 or N021 fails.

### B37. frameChannel ring: a consumer built after one whose onFrame throws got a TypeError from readInto() (was F26, R9)

**Found.** F26. The audit's fix (X9: `readInto()` false on a detached frame) left `hasNew` true, so `while (c.hasNew) c.readInto(d)` did not end (law 7).
**Verdict.** FIXED, X9 and X9b (Worker.js ab4be794). Commit "fix: the frameChannel rows of the audit (R8 R9 R13 R15), mailbox F24", wave 9 lane E: `readInto()` and `hasNew` are false while the held ring frame is detached (Q-E9-1, RULED by the maintainer, 2026-12-22). `dropped` still counts the frame, unless a `read()` took it (see Limits).
**Evidence.** 2026-12-22, Node v26.8.2, one run each. `probe/hasnew.log`: the loop on an unread frame ends on a TypeError on ff9a4777, ran 1,000 turns (the probe's cap) with the audit's fix alone. V09 and N022: `readInto()` false, no TypeError. Gates: W9-E-3 and W9-E-8; X9 and X9b reverted alone turn them red.
**Limits.** `read()` still gives an empty view until the next frame (pinned; V09 and N022 stay VIOLATION for it). Such a `read()` also marks the frame read, so `dropped` then does not count it (2026-12-22, one run each on ff9a4777 and b6418c41, `review-docs/out.log`).
**Source.** `.handoff/lanes-w9/E/NOTES-E4.md`, `.handoff/lanes-w9/E/probe/`, `.handoff/lanes-w9/E/review-e4/`, `.handoff/lanes-w9/E/review-docs/`.
**Reopen only if:** W9-E-3 or -8 fails, or a program needs `read()` to give null there.

### B38. frameChannel counters: the switch at exactly 2^32 frames, and a lag of 2^31 to 2^32 - 1 (was F27, R13)

**Found.** F27.
**Verdict.** FIXED, X13 and X13b (Worker.js ab4be794). Commit "fix: the frameChannel rows of the audit (R8 R9 R13 R15), mailbox F24", wave 9 lane E: a FRAMES difference takes `>>> 0` at both reads and both moves (RESENT is taken off after it), and the switch sets RESENT only when it sends a frame (`letGo(sent !== 0 ? 17 : 1)`). `>>> 0` is safe because FRAMES of one memory only goes up.
**Evidence.** 2026-12-22, Node v26.8.2, one run each. 2^31 and 2^32 frames are simulated: FRAMES set through the offered memory. N023's lag line reads 2,147,483,649 and V13's lag check passes; both stay VIOLATION for the frame not sent again. Gates: W9-E-4 to -6; each edit reverted alone turns a test red. torture rc 0, shared path 0.00 B/op in all four rows.
**Limits.** At exactly 2^32 published frames a switch to the ring sends nothing again (FRAMES reads 0; pinned, W9-E-6b). A lag of 2^32 or more counts mod 2^32.
**Source.** `.handoff/lanes-w9/E/NOTES-E4.md`, `.handoff/lanes-w9/E/probe/`, `.handoff/lanes-w9/E/review-e4/`.
**Reopen only if:** W9-E-4, -5 or -6 fails, or a program needs the newest frame at that switch.

### B39. frameChannel: a ring frame never read was not counted at the move to shared memory (was F28, R15)

**Found.** F28.
**Verdict.** FIXED, X15 (Worker.js ab4be794). Commit "fix: the frameChannel rows of the audit (R8 R9 R13 R15), mailbox F24", wave 9 lane E. It also counts a frame read in shared memory, sent again on the ring, not read there, then dropped at the move, as the ring already did when a newer frame replaced it.
**Evidence.** 2026-12-22, Node v26.8.2, one run each. V15 and N024 HELD; N025 counts 4 (was 3), and FX-N005's ring-unread-to-shared line 1 (was 0). Gate: W9-E-7; X15 reverted turns it red. Its `was === null` term is redundant (`display` is null while `hdr` is set), so no test can turn red without it. After the review W9-E-7 gained a detached-frame scene (`test/frame-switch.test.js` ee85ca39), which kills the mutant the review found alive.
**Source.** `.handoff/lanes-w9/E/NOTES-E4.md`, `.handoff/lanes-w9/E/probe/`, `.handoff/lanes-w9/E/review-e4/`.
**Reopen only if:** W9-E-7, V15 or N024 fails.

### B40. mailbox: a throw while the consumer handled an offer left null views, a FULL for good or a producer taken twice (was F24)

**Found.** F24. Probes on the same engine found more (p1, p2): a view of the shared memory that cannot be made at any of the three places left `push()` at FULL for good, fixed lanes too; a stack overflow as the offer came in could make the consumer adopt the producer it already served as a new one, with records lost or a `dispose()` that sent no bye.
**Verdict.** FIXED (Worker.js 64dc30e0, which differs from the b6418c41 of the runs below in one comment). Commit "fix: the frameChannel rows of the audit (R8 R9 R13 R15), mailbox F24", wave 9 lane E. `serve()` marks its answer unsent before the first thing that can throw and sets the header, payload and slab views together or not at all. `adopt()` answers the offer of the producer it already serves and keeps its counts. `dispose()` in that state posts its bye. RULED by the maintainer, 2026-12-22: Q-F24-1, a "shared" lane whose consumer cannot map the memory runs on messages; Q-F24-2, scope is F24 and the double adopt, the producer-constructor and `poke()` order defects are rows here (F30, F31).
**Evidence.** 2026-12-22, Node v26.8.2, one run each, correctness only, before on ff9a4777, after on b6418c41 (`probe-f24/logs/before`, `logs/final`). p1, 180 fault rows: on ff9a4777 HANG 92 (fault once) and 100 (always), null view 8 and 8; after, 0. p2 stack sweeps, bad of 496: same producer twice, manual 8 to 0, watched 8 and 8 to 0 and 0; `dispose()` without a bye, 8 and 12 to 0 and 0. slabview.mjs: null views 11 to 0 in the fault row, and no ack that says attached; in the stack sweep 11 to 0. Gates: W9-F24-1 to -10 and 10 controls in `test/mailbox-slab.test.js`. 0 in a sweep is not a proof: 8 frame sizes, one Node version.
**Law 7.** The plan's guard in `adopt()` without `poke()` left a watched lane with no pass queued (p2: 4 per 496; 0 with it). W9-F24-7.
**Source.** `.handoff/lanes-w9/E/NOTES-F24.md`, `.handoff/lanes-w9/E/probe-f24/`, `.handoff/lanes-w9/E/review-f24/`; `decisions/0002`, Amendment W9-F24.
**Reopen only if:** a W9-F24 test or slabview.mjs fails, or a `"shared"` lane has to say REJECTED when its consumer cannot map the memory (Q-F24-1).

### B41. A destroy() that threw could not be repeated (since B34)

**Found.** 2026-12-22, lane RV1 (P7) at the stack limit; RULED by the maintainer, "Fix in 9a engine" (Q-RV5). aa3d5bc (B34) marks the handle dead first, and destroy() returned on a dead handle: a throw before retireLanes() was final.
**Wider than found.** (a) No stack limit is needed: a Worker whose own terminate() throws once (a fake or a polyfill; the platform's does not throw) gives the same state. (b) The worker itself could stay running: 117 of 672 calls at the stack limit, a call() pending in 198 (`probe/e2b/stackx-old.log`; one run, the counts move with V8's compile state). (c) destroy()'s finally cleared `__lwFc`, so in 399 of those 672 a frameChannel consumer was never told, and a repeated terminate() had nobody to tell. (d) terminate() took `_cv` first, so no repeat of either call ended the canvas adoption. On 1.5.0 the second destroy() ended (a) to (c) (`probe/out/*-v1.5.0.log`), and terminate() never ended an adoption, thrown or not.
**Verdict.** FIXED (Worker.js 8c37fbbe, before: 64dc30e0; the runs below are of 3e485e4f, the same but for one comment), commit "fix: a destroy() that threw can be called again", wave 9 lane E2. The re-entry guard is `_ending` (a destroy() is running), not `_dead`; `__lwFc` is walked again in destroy()'s finally and cleared only when all are told; terminate() still takes `_cv` first (law 8) and puts it back, silent (`on = false`), only when it threw before the adoption's end() ran.
**Review.** One REJECT of this design: worker.postMessage() calls destroy() while adoptCanvas() runs, the adoption was wired on the dead handle, and a second destroy(), now a real one, called from window.addEventListener(), ended it in the middle of its wiring: one document listener stayed (`review-e2b/w/scen2.mjs`; 64dc30e0 left none after dispose()). adoptCanvas() now wires only while a worker is there; W10-T-5 (before wave 10: W9-E2-7 g), mutant 15.
**Refused.** The first design kept `_cv` until end() had run (10db9b0e, ae9d83de): a terminate() called from inside worker.terminate() then ran the canvas teardown early, and a spawn() in that teardown lost its worker, or its call(), lanes and channels, to the outer call. Law 7: the plan had not run it against re-entry; the reviewer's fuzz of old against new did.
**Law 8.** terminate() and what it calls read neither `_dead` nor `_ending`.
**Evidence.** 2026-12-22, Node v26.8.2, one run each, correctness only. `probe/det.mjs`, `probe/stackx.mjs` (logs `probe/e2b/fix/`; before: 64dc30e0; after: 3e485e4f): after a second destroy() that returns, nothing is open but the producer of E19. stack2.mjs, destroy rows with push() 0 after the second call: 405 before, 0 after (`stack2-old.log`, `stack2-new.log`). Gates: Worker.test.js W9-E2-1 to -8, all red on 64dc30e0 (since wave 10 also W10-T-4, a terminate() that threw and then destroy(), and W10-T-5, both red on 1.6.0); 15 mutants, all dead (`probe/mkmut3.mjs`, `probe/e2b/fix/mut-*.log`); mutant 12, no put-back when end() throws at its entry, dies only in W9-E2-8, at the stack limit (red in 10 of 10 runs, `review-e2b/NOTES.md`). Programs that behaved on 64dc30e0 and end with less open now: 5 of 69,888 (fuzz3.mjs, three new seeds x 40,000), none with more; all one kind: a post() that calls terminate(), with a spawn() later; 64dc30e0 then sent the next worker the size and visibility of a canvas it never got (`probe/wire3.mjs`).
**Limits.** E19. An onRaw() of the user's own that always throws keeps later consumers untold on every call. The first call that throws still leaves the rest open until the second. While the Worker's terminate() throws, each destroy() throws and the lanes stay open. A listener whose removal throws or runs out of stack inside the adoption's end() stays. An addEventListener() that calls destroy() during the wiring leaves one listener, as before. An adoptCanvas() made inside a worker.terminate() that then throws: the new adoption is the live one, and the one before it is never ended (its three listeners stay and post nothing), as before (`probe/clause_e.mjs`); the same when the new one is ended by its own dispose() inside that call. A clean destroy() writes the ENDED bit of each shared frameChannel a second time; a clean terminate() makes the same calls and writes in the same order as 64dc30e0 (`probe/calls2.mjs`). A repeated clean destroy() calls this.terminate() again (1.6.0 returned at once): seen only by a program that replaced terminate() on the handle (`.handoff/audit-w9/final/verify/cases/V201-destroy-twice-clean.mjs`, 3 of 3 Node versions; W10-T-6 pins the 3 calls of three destroy(), red on 1.6.0). Ruled 2026-12-22, ship and document; a guard is tested in `.handoff/audit-w9/final/verify/fix/Worker.D2.js`. Old, the same on 1.6.0, fake Workers only (`.handoff/audit-w9/final/verify/VERDICTS.md`, P3 and P7): a post() of the canvas that calls terminate() and spawn() wires the adoption to the next worker; a spawn() inside the Worker's own terminate(), after a nested terminate(), is lost.
**Source.** `.handoff/lanes-w9/E2/BRIEF-destroy.md`, `PLAN-destroy.md`, `NOTES-destroy.md`, `probe/out/`, `probe/c2/`, `probe/e2b/`, `NOTES-e2b.md`, `review-destroy/`, `review-e2b/`; `.handoff/research-review/RV1/UNIT-9a-destroy.md`.
**Reopen only if:** a W9-E2 test fails, or a second destroy() that returns leaves a worker, a call or a lane open (E19's producer aside).

### B42. mpmc(): a recovery was committed but its posts were not, and nobody could see it

**Found.** 2026-12-23, M5 unit U3 (recovery after a worker's death), by the main session before the review. Near the stack limit terminate() came back normally, the recovery was committed, the `lw:mq:gen` post to the survivor had thrown, and push() went on accepting jobs that no worker could take. No released version had it.
**Cause.** The commit was atomic, the announcement was not part of it and nothing remembered it. The contract said so: it was the contract that was wrong, not the code written from it.
**Evidence.** 2026-12-23, Node v26.8.2, correctness only, one run a build (`.handoff/m5/U3/probes/main/stack2.mjs`, `stack2.txt`): f0ab1084 left the queue silently stuck in 74 of 2,100 calls, 19b2b140 in 0. The landed build, 9ec45e31, with another probe: 0 of 1,200 (`.handoff/m5/U3/review-r1/r2/stack2-r.mjs`, `stack2-26.txt`; 300 of these runs join another worker first, which would repair a lost post, see C33).
**Verdict.** FIXED before the commit (a81ca0b, Worker.js 9ec45e31): a post that threw, or a round of posts cut short, is OWED (gate -2, set in the commit) until a round has reached everybody; push() repeats it. An atomic commit still needs its announcement owed.
**Source.** `.handoff/m5/U3/CONTRACT-U3.md`, section 6; `.handoff/m5/U3/NEXT-U3.md`; `test/mpmc-recovery.test.js`.
**Reopen only if:** stack2.mjs reads a silently stuck call, or a new post is added after the commit that nothing owes.

### B43. mpmc(): a push() cut short by the stack limit lost a slot, or stopped the queue (was F40)

**Found.** 2026-12-23, M5 unit U3 (F40). The unit that fixed it found the worse half: cut between the CAS on the ring position and the publish, push() left a position that no worker can pass, and the whole queue stood still. Cut after the publish, it threw although the job ran.
**Cause.** A call between a state write and its partner. Any call can throw at the stack limit, an Atomics call and one of our own functions included.
**Evidence.** 2026-12-24, correctness only, Node v26.8.2: a throw put in at each call of push() and settle(): 892 of 1,016 cases wrong on 9ec45e31, 0 of 952 on e4cf5a8f. The calls to Atomics of an undisturbed run are the same 177,822. On the real stack, 2026-12-23, one run a build, on 5cbf80d (e3c2b791), f0ab1084 and 19b2b140: with a sleeping worker 2 of 398 depths lost a slot, without one 0 (`.handoff/m5/U3/probes/run-19b2b140.txt`). Not run on 9ec45e31; by the lane's note its push() is byte-equal to that of 19b2b140.
**Verdict.** RULED 2026-12-23 "Fix both in U4". FIXED in 264bf81 (Worker.js e4cf5a8f, before the release of mpmc()). A push() that throws has queued nothing; one that has published returns 0, and a wake-up it could not send is owed (gate -2) and sent by the next push(), join() or lost worker. The writes that move a slot stand together with no call between them; a check reads the text for that, because no sweep of depths meets so narrow a window on every Node version.
**Source.** `.handoff/m5/U4/CONTRACT-U4a.md`, section 1; `.handoff/m5/U4/NEXT-U4.md`, Unit U4a; `test/mpmc.test.js`, the U4a rows.
**Reopen only if:** a push() that throws changes `pending`, `ticket` or the number of free slots. A loop can throw too: D48, B46.

### B44. mpmc(): a burial cut short left a handle that could never join again (was F41)

**Found.** 2026-12-23, review of M5 unit U3 (F41): an entry already taken off the list of the dead, but still in the registry of its handle.
**Verdict.** RULED 2026-12-23 "Fix both in U4". FIXED in 264bf81 (Worker.js e4cf5a8f, before the release of mpmc()), not with the reviewer's candidate (`{ const e = dead.pop(); unreg(e); hush(e, []); }` in the loop of bury(); 0 bad of 4,000 simulator runs against 27, `.handoff/m5/U3/review-r1/r2/sim-bury*.txt`): the entry stays in the list until it is out of the registry and its listeners are off, and leaves it by one assignment. A burial cut short is finished by the next one.
**Evidence.** 2026-12-24, the reviewer's sweep, 18,000 to 20,000 trials a run, one run a line (`.handoff/m5/U4/review-0b/out/bury3-*.txt`): 9ec45e31 is BAD on Node v22.23.4 and on v26.8.2 with two sets of compiler flags, and ok on v26.8.2 as it is; e4cf5a8f is ok in all four.
**Limit.** A listener whose own off() throws at once stays on the transport: it is foreign code that may have run half way, so it is not called again. It does nothing there. Seen from a run (30 to 154 cases a scenario in the two runs with compiler flags).
**Source.** `.handoff/m5/U4/CONTRACT-U4a.md`, section 2; `test/mpmc-recovery.test.js`.
**Reopen only if:** join() refuses a handle whose worker was let go.

### B45. mpmc(): a worker that delivered a job again kept a wake that was meant for another job (was F43)

**Found.** 2026-12-24, wave 10 lane T5, engine 9ec45e31, shared mode. A worker with a job whose handler threw was woken for a new job. It delivered the old one first and passed the wake on only when that handler had returned: until then the new job lay in the ring beside a free, sleeping worker. Nothing was lost. Real threads, 3 of 3 runs (`.handoff/m5/U5/work/B2/x1.log`).
**Verdict.** RULED 2026-12-24 "Fix it". FIXED in 345f313 (Worker.js 839aad35, before the release of mpmc()): step() passes the wake on before it completes or runs the job again. If that throws, the job and the wake both stay for the next call.
**Since 5c78904 (2026-12-27).** The hand-over is gone: a push() wakes every sleeping worker (B49), so no worker holds a wake that another one needs.
**Evidence.** 2026-12-26, correctness only (`.handoff/m5/U4e/NEXT-U4e.md`, Numbers). Orders with handlers that keep their thread: 0 of 1,394,688 wrong, 5 of 465,664 on the engine before; the reviewer's stricter judge 0 of 1,401,088 and 0 of 2,718,208. A probe that cuts every step of a redelivery: 0 bad, 3,680 before. The trace of the Atomics calls differs only at a redelivery with a wake owed.
**Limits.** E28.
**Source.** SPEC A17, replaced by A19; `.handoff/m5/U5/BATON-FIX.md`; `test/mpmc-wake.test.js`; `test/torture/mq-script.mjs`, row "delivered again" (until 5c78904 "debt in job").
**Reopen only if:** a job waits beside a sleeping worker while another one's handler runs for the second time.

### B46. mpmc() on shared memory: a loop or a call cut short by the stack limit gave two jobs one slot, or lost one (was F44)

**Found.** 2026-12-25, wave 10 lane U4, from D48: the commit of a recovery was built on "no call in it, so it cannot throw", but it was made of loops. Cut in the one that frees settled slots, the retry freed them a second time.
**Evidence of the fault.** 2026-12-25: "TWO JOBS IN SLOT 1", and "not settled 3, workers 0" (`.handoff/m5/U4/review-1/r3b.txt`). A probe that cuts every call, callback entry and loop of the shared text, one at a time: 1,343 of 6,600 cases red on c280b291 (`.handoff/m5/U4c/cuts-before4.txt`): a join() cut short took another, healthy end off the list; a worker that leaves was forgotten; a `left` after a cut dispose() opened the queue again; a job's finished mark and its free place were written in two steps. Whether V8 cuts there by itself was not seen; it was for a loop of the same shape in mode "transfer" (D48).
**Verdict.** FIXED in 2f1f4f2 (Worker.js 7db4f516, before the release of mpmc()). plan() builds everything new beside the old, and the commit is plain writes with no call and no loop; a claim that was cut short is finished by the next call; a cut ends the watch.
**Refused.** A guard in onGen() that called a function before it had saved the message: cut inside that call, the newer of two memories was lost. The guard was the reviewer's literal fix, and the coder found the hole before it went in (law 7). The line is written without a call now.
**Evidence.** 2026-12-26, on 7db4f516: 0 red of 7,324 cuts; the trace of the Atomics calls is equal, 55,876 lines; 0 collections in 3 x 4,000,000 jobs (`.handoff/m5/U4d/NEXT-U4d.md`).
**Limits.** E28, E29. V8 only.
**Source.** SPEC C-38, A13, A15, A16; `.handoff/m5/U4d/CONTRACT-U4d-a.md`; `test/mpmc-recovery.test.js`.
**Reopen only if:** a cut loses a job, puts two into one slot, or leaves a slot on two lists.

### B47. mpmc(): a late `lw:mq:end` ended the end of a new worker (was F45)

**Found.** 2026-12-25, review of wave 10 lane U4c. The message named the end it is for by the queue's id and by k, the number of the end in its thread. After terminate() and spawn() the new worker's end has the same k, so an `lw:mq:end` that was still owed to the old one ended the new one for good, and nobody was told.
**Evidence of the fault.** 2026-12-25, main's dispose() cut at one point, then terminate(), spawn() and a new join() (`.handoff/m5/U4c/review-a/r/h1.base.txt`): on c280b291 132 of 316 cases in shared mode, 269 of 292 in "transfer". On the real stack, shared mode, warm Node 22, dispose() left the end untold in 32 of 108 cuts on c280b291 (`ds.base.warm.22.txt`). No stack limit is needed: a post() of `lw:mq:end` that terminates its own handle and then throws does it too.
**Verdict.** FIXED in 2f1f4f2 (Worker.js 7db4f516, before the release of mpmc()): the message carries the worker id w, which is counted over the handle and never given twice. A `left` or `lw:mq:end` whose post() threw is owed, and a second dispose() sends it (RULED 2026-12-25 "Send it again, both modes (Recommended)").
**Refused.** A number per join(): two orders broke it in the plan. w counted per queue: two queues on one handle broke that. An owed state that is still set while its own post() runs: a call from inside that post() sends the message a second time; it is marked as being sent.
**Evidence.** 2026-12-26: 0 red of 1,748 on 7db4f516 (`.handoff/m5/U4d/NEXT-U4d.md`). dispose() with one post() that throws, both ends, both modes, on 0a95f4fe: the first call throws, the second sends the message, a third sends nothing (`.handoff/m5/U8/logs/p5.txt`).
**Seen by a caller.** An end that was not told refuses another queue with this id on that handle: join() succeeds, `workers` stays 0 for it, and the end is over (same log). The same when a join() fails after its end was connected, told or not, and join() is called again (`.handoff/m5/U8/review-a/r3.txt`; run with a transport that delivers inside on()).
**Source.** SPEC C-37, A15, A16; `.handoff/m5/U4d/CONTRACT-U4d-a.md`.
**Reopen only if:** an end hears an `lw:mq:end` of another join().

### B48. mpmc() without shared memory: an end whose request for jobs failed twice never asked again (was F46)

**Found.** 2026-12-25, by the model of wave 10 lane BR (preset `f2`), then on the engine c280b291. The post() of `lw:mq:want` threw when the end heard from main and again in the pass it had queued; the second error was swallowed. `watching` stayed true, `workers` 1, and the end got no job until watch() was called again. No job was lost (`.handoff/m5/U6/BR/C/tmp/limits.log`). The same held for `done`, `stop` and `back` in a pass.
**Verdict.** RULED 2026-12-25 "Fix it later (Recommended)". FIXED in 5dfa7a6 (Worker.js 0a95f4fe, before the release of mpmc()): a pass that could not say everything queues the next one. The fourth in a row ends the watch, and the post()'s error leaves the pass. The number 4 is the lane's.
**Evidence.** 2026-12-26 (`.handoff/m5/U4e/NEXT-U4e.md`, Numbers; `.handoff/m5/U4e/review-c/r/`): real main, real ends, a transport that fails at random, 0 bad of 30,000 walks; on the engine before 61 bad of 114. The replay: 50,000 walks, 0 differ. Mode "shared": a trace of 92,187 entries is equal.
**What the fourth failure does.** 2026-12-26, Node v26.8.2, Chromium 151, Firefox 153, one run each, real workers whose postMessage() throws (`.handoff/m5/U8/probes/node4.mjs`, `browser4.mjs`; `logs/node4.txt`, `browser4.txt`). Three failed passes: every job ran. Four: `watching` false, the jobs stay `pending`, `workers` stays 1, no "error" message and no onError on main. The Node thread ends (`error`, then `exit` with 1) unless it listens for unhandledRejection. In both browsers the worker lives, and watch() goes on when the transport works again. The same as for a throw in onJob under watch(), in both modes. After terminate(), spawn() and join() every job ran.
**Source.** SPEC C-39, A18; `.handoff/m5/U4e/CONTRACT-c.md`; `test/mpmc-fallback.test.js`.
**Reopen only if:** an end says `watching`, owes main something, has no pass to come, and nobody got an error.

### B49. mpmc() on shared memory: a push() woke only the worker that had slept longest, and its thread could be busy (was E30)

**Found.** 2026-12-26, by the audit of mpmc() (A1), run again by wave 10 lane VM. The end that has slept longest can have a thread that is busy with anything but the queue. push() woke that one only, so the job lay beside other workers that slept. Nothing was lost or run twice.
**Evidence.** On 0a95f4fe, Node 22.23.4, 24.22.1 and 26.8.2, 4 workers, one of them busy 20 of every 40 ms with a timer of its own: 74 to 77 of 400 single jobs started more than 5 ms late, 0 of 400 with none busy. With a worker that hangs, the job had not started after 3 s; the next push(), a join() or a lost worker freed it. Seen in Chromium 151 and Firefox 153 too (`.handoff/audit-m5/VERIFY.md` sections 1 and 2, `verify/log/browser.log`).
The same cause under E30's number: after a drain() by hand, or a second watch(), a job waited 498 or 499 ms for a handler of 600 ms. E30 said that with one watch() and no drain() by hand "it does not happen (by reading)". That was false (law 2).
**Refused, each run on a copy.** Waking two: 60 of 400 late when two of four are busy. Waking all only when older jobs wait: 76 of 400 late. Waking one, and a second look by main after 2 ms: at most 2.6 ms late, but it needs a timer on main, has a state that a cut call can leave set, and gives a bound instead of a rule.
**Verdict.** RULED 2026-12-26 "Wake all workers (Recommended)". FIXED in 5c78904 (Worker.js 5136851b, before the release of mpmc()). A sleeper that main has not notified has then seen an empty ring, so the hand-over of a wake (B45) had nothing left to do and is gone. Tier MQO without it: 55 rows, 0 bad orders (gate of 2026-12-27); its larger rows run with `--long` only and were not judged.
**Evidence of the fix.** `test/mpmc-wake.test.js`, real threads: 7 of 7 rows red on 0a95f4fe. 2026-12-27, Node v26.8.2, `.handoff/m5/U9/fd/log/facts.log`: 0 of 400 late, 2 runs, against 76 and 77; 0 of 400 with two of four busy; the second watch() 0 ms, 6 of 6.
**Cost, REPORTED.** 2026-12-27, Apple M4 Pro, Node v26.8.2, host PRELIMINARY (load1 2.3 to 3.1), 3 runs, 1,200 single pushes a cell and run, interleaved, all workers asleep before each (`.handoff/m5/U9/fd/log/cost.log`); lowest and highest of the 3 runs, 0a95f4fe -> 5136851b:

| Sleepers | push(), median | CPU of all workers per push | Waits begun per push |
|---|---|---|---|
| 2 | 3.8 to 4.0 -> 6.0 to 6.3 us | 21 to 22 -> 41 to 43 us | 1 -> 2 |
| 4 | 4.2 to 4.4 -> 13.3 to 14.2 us | 24 to 26 -> 109 to 118 us | 1 -> 4 |
| 8 | 2.5 to 4.0 -> 19.3 to 36.6 us | 20 to 29 -> 193 to 310 us | 1 -> 8 |

So 20 to 40 us of CPU for each worker that wakes for nothing. Under full load nobody sleeps: 60,000 jobs on 4 workers took 200 to 202 ms before and 198 to 202 ms after (medians of 7).
**Source.** SPEC C-15, C-16, A19; `.handoff/m5/U9/NEXT-FX.md`.
**Reopen only if:** a job waits beside a sleeping worker whose thread is free, or a load shows that the wakes cost more than the wait.

### B50. frameChannel: a fill() that called produce() on its own channel let a reader take a mixed frame (was F42)

**Found.** 2026-12-23, wave 10 lane WM, by reading; run on 2026-12-25 by lane D12. In every release with shared mode that was run: 1.6.1 (94848612) and 1.7.0 (10a202f5).
**What happened.** In shared mode the inner produce() got the slot of the outer one and published it. The outer fill() went on writing into the published slot. The sequence number did not move, so readInto() took half of each frame and `torn` did not count it. If the outer fill() then threw, the mixed frame stayed until the next produce(). A user met it by calling produce() in fill(), also through a callback that fill() set off. Mode "transfer" never mixed: the inner call takes another buffer, or returns false.
**Evidence of the fault.** 2026-12-25, Node v26.8.2, one run a build (`.handoff/m5/U7/probes/f42/out.txt`), frames of 4,096 values, a reader on a real thread, 20,000 produce() calls: 18,850 of 42,903 reads mixed on 1.6.1; without nesting 0 of 18,205. 2026-12-28, 1.7.0, 200 frames whose fill() waits for the reader (`coder/logs/attack-before.log`): 1,120 to 1,344 mixed reads of 4,001 to 4,425, 4 runs.
**Verdict.** RULED 2026-12-25 "Fix after M5 (Recommended)" and 2026-12-28 (Q-F42-1): the inner call returns false and its frame is dropped, which the caller sees (law 1). FIXED in 1.7.1 (first in Worker.js 6c6c1c2d): a flag that is up while fill() runs. The check is the first line of produce(), so a nested call returns false also when fill() has just moved the channel to the ring; 1.7.0 sent it there. Accepted: one rule, and the outer frame would have followed it, older after newer. The call of fill() was changed once more on 2026-12-30 (below): Worker.js 1a7bec74, 229,256 bytes of 229,376; 1.7.1 is that text with its VERSION line (a639037b).
**Refused: try / catch or try / finally around `fill(v, sab)`.** Both are right, and both cost a fill() that loops 1.4 to 2.9 times its time (REPORTED; 2026-12-28, host PRELIMINARY, load1 2.0 to 2.7; 9 rounds, Node v26.8.2, `coder/logs/ab2.log`; try / finally alone, 7 rounds, the same on Node 22.23.4 and 24.22.1, `ab2-node22-24.log`): 4,096 writes 1,086 -> 3,099 ns. V8 inlines fill() into the try block, where its loops are not peeled; with `--no-turbo-loop-peeling` 1.7.0 is as slow (`ab2-nopeel.log`). RULED 2026-12-28 "Reflect.apply (Recommended)": the call goes through Reflect.apply with one argument list made at construction, which V8 did not inline in these runs.
**Reflect.apply is read once (2026-12-30).** The audit of 1.7.1 found it before the release (F-AU-1 = F-FB-1, LOW: it takes foreign code on the same thread). b5aad7d9 looked up Reflect.apply on every frame and stored the view in the list before the try block. What a replacement put there after the producer was made then did (`.handoff/audit-1.7.1/verify/out/run1.txt`): a stub, produce() returned true, fill() did not run and the reader took an old slot as a new frame; a wrapper that emptied or changed the list, every later fill() got no buffer or a wrong one, also when the wrapper was gone; one that froze it, one TypeError, then false for good without an error, because the throw came after the flag went up and before the try; one that kept it, the SharedArrayBuffer stayed alive after dispose(). With Reflect deleted each produce() threw a ReferenceError. 1.7.0 had none of this. FIXED in two halves: Reflect.apply is read when the producer is made, and the view is stored inside the try. Each half alone leaves one test red: without the second F42-12, without the first F42-11 (`.handoff/lanes-w11/FA/coder/f42-L1.tap`, `f42-L2.tap`). Refused: a fallback for an engine without Reflect; it costs 147 bytes by the audit's count and does not fit.
**Cost of the shipped text, REPORTED.** 5 rounds, one process per build and fill, Apple M4 Pro, Node v26.8.2, load1 1.6 (`coder/logs/option.log`), medians, 1.7.0 -> now: one write 29.6 -> 34.6 ns, 64 writes 48.0 -> 53.3 ns, 4,096 writes 1,058 -> 1,072 ns. An earlier text with the same call (4cd2f334), 7 rounds, 1 and 64 writes: Node 22.23.4 25.9 -> 30.8 and 46.1 -> 56.7 ns, Node 24.22.1 26.7 -> 34.2 and 41.6 -> 47.7 ns (`coder/logs/ab2-node22-24.log`). 0 collections in 20,000,000 calls, plain and nested, against 611 of a control that allocates. `npm run gate`: 0.07 B per frame in shared mode, 0.65 on 1.7.0, 3 runs each.
Reading Reflect.apply once, 2026-12-30, host PRELIMINARY, Node v26.8.2, medians, b5aad7d9 -> 1a7bec74: 7 rounds, load1 2.6 to 3.0, one write 33.8 -> 33.9 ns, 64 writes 48.8 -> 55.5 ns, 4,096 writes 1,042 -> 1,032 ns (`.handoff/audit-1.7.1/verify/out/run6.txt`); the 64 writes were noisy, so again with 25 rounds, load1 2.4 to 2.5, 48.1 -> 48.4 ns, and one write 34.1 -> 34.0 ns (`run8.txt` there).
In browsers, 2026-12-29, 5 rounds, a fresh page per build and fill, host PRELIMINARY, load1 2.5 to 5.1 (`qa/logs/s3-chromium.log`, `s3-firefox.log`), 1.7.0 -> now, for 1, 64 and 4,096 writes: Chromium 151 25.6 -> 31.7, 43.5 -> 47.3 and 1,070 -> 1,085 ns; a direct call in the try block 26.2, 76.7 and 3,016. Firefox 153 6.7 -> 12.2, 25.4 -> 32.5 and 1,094 -> 1,092 ns; a direct call there 8.0, 27.7 and 1,092: Firefox does not have the cost that the ruling avoids, and pays 4 to 5 ns more per frame for it.
**Evidence of the fix.** Worker.test.js F42-1 to F42-12, 20 tests, all green on 1a7bec74: 10 red and 10 green on 1.7.0 (F42-12 red, F42-11 green); F42-11 and F42-12 both red on b5aad7d9, the other 18 green (2026-12-30, one run a build, `.handoff/lanes-w11/FA/coder/f42-*.tap`). The review of 2026-12-30 ran 10 engine mutants: three passed the first tests (Reflect.apply read at the first produce(), read after the hello listener is there, a type check before the flag) and now turn F42-12, F42-12 and F42-1 red; one, the list kept in letGo(), is left to the control in torture tier T7, which the review did not run (`.handoff/lanes-w11/FA/review/out/`). F42-11 has Reflect deleted, a stub, a list emptied and a list frozen; a list changed or kept has no row, F42-11 only checks that no replacement is called. The rest of this paragraph was run on texts before 2026-12-30. 0 mixed of 3,005 reads in the probe above, one run. 2026-12-29, Chromium 151 and Firefox 153, the producer in the worker or on the page, 2, 3 and 4 slots, 400 frames each (`qa/logs/s2-browsers.log`): 0 mixed of 4,844 to 5,334 reads a row in 12 rows; 1.7.0 3,727 to 4,226 mixed of 5,052 to 5,897. The three test files that hold F42's rows and their neighbours: 341 of 341 on Node 22 and 24, macOS and Linux arm64. No Safari and no x64 host was run. The stack limit swept across the call of fill(), interpreter only: 985 throws before fill() ran, the flag never stayed up (`coder/logs/attack-apply2.log`). 21 mutants of the review: 15 caught by the first 17 tests, five by F42-10, which was written for them, and one (the list not dropped in letGo()) by torture tier T7, a control of its own.
**Limits.** An async fill() is not covered: what it writes after its first `await` lands in a slot that is published (run on both builds); the documents say that fill must be synchronous. A `vm` timeout that stops fill() runs no `finally`: the producer then returns false for good, 1.7.0 went on (`rv1/logs-probe.txt`; found in review, accepted: no worker or page does that by itself). Q-F42-3, asked 2026-12-30: "Keep produce() returning false for good after a vm timeout stops fill()?" RULED 2026-12-30, "Keep". What stood in Reflect.apply when the producer was made stays in use, also when the page puts the real one back: with a stub fill() never runs, and a wrapper that changes, empties or keeps the list still reaches the channel (`.handoff/audit-1.7.1/verify/out/v1-fin-before.txt`). With no Reflect at that moment a "shared" producer, and an "auto" one that can share, throws a ReferenceError from the constructor and leaves no listener and no message (`v3-L12H.txt` there); 1.7.0 worked. Both accepted 2026-12-30: an engine with SharedArrayBuffer has Reflect.
**Trap.** Tier T7 quotes a line of letGo() that the fix changed, and only the review ran it. The tests that a change touches are also those that quote its text: grep the torture files for each line you change.
**Source.** `.handoff/lanes-w11/F42/` (`coder/`, `helper/`, `rv1/`, NEXT-F42.md), `.handoff/lanes-w11/proposal/VERDICT.md`; `.handoff/audit-1.7.1/verify/VERDICTS.md`, `.handoff/lanes-w11/FA/`; `.handoff/m5/U7/probes/f42/`; `.handoff/lanes-w10/WM/seqlock/RESULT.md`.
**Reopen only if:** a reader takes a mixed frame from a synchronous fill(), or a program shows that the 4 to 11 ns per frame matter, or V8 begins to inline through Reflect.apply (then the loops of fill() are slow again).

### B51. mailbox: past 2^30 records push(), pushSlab() and drain() allocated where a small integer has 31 bits (was F39)

**Found.** 2026-12-23, the lead of D43 (lane D11). No record was at risk from it: only garbage was made.
**What happened.** The positions of a shared lane ran through all 32 bits. A position outside [-2^30, 2^30) is a heap number on an engine with 31-bit small integers (V8 with pointer compression, as in Chromium), so from 2^30 records on a lane each push() and drain() could allocate. Node's small integers have 32 bits, so no gate in Node sees it (D43). A new producer brings new memory and starts from 0. Reach, derived: 2^30 records are 30 hours at 10,000 records a second, 18 minutes at 1,000,000.
**Evidence of the fault.** The released 1.6.1 (94848612), 2026-12-23, the V8 shell 15.7.37 with 31-bit small integers, capacity 1,024, 4 x i32, 2,000,000 records a row, 3 runs, all equal (`.handoff/lanes-w10/D11/probe/out.txt`): scavenges low, across 2^30 and past it: push() and pushSlab() 0, 23, 46; drain() and drain() on a slab lane 0, 34, 68; both ends 0, 57, 114; 100 records per drain() 0, 46, 92; control, one small object per record, 31. 1.7.0 (10a202f5), 2026-12-29, the same shell, 3 runs, across 2^30 (`s3/probe/out4.txt`): push() 23, pushSlab() 23, drain() 34 to 35, on a slab lane 34, both ends 57, 100 a drain 46. Chromium 151 (Playwright, one thread, 2026-12-29), collections per 2,000,000 records: 57 on b8e92c1 (3 runs, `s2/BB4/r1.log`) and 57 on the first new text (14067eb6, 10 runs) with the fix switched off. Node v26.8.2, 1.6.1, push(), drain() and both, low and past 2^30: 0; control 61. The harness must read positions from shared memory: a variable of its own, held across the call, added garbage (`.handoff/lanes-w10/D11/probe/first/`).
**The trap.** A plain wrap at 2^30 beside an end of 1.6.1 or 1.7.0 is not safe (2026-12-28, one realm, CAP 16, 400 records, one run, `probe/out1.txt`). New producer, old consumer: the lane ends when TAIL goes to 0 and the records in the ring are lost, up to 16, loudly. Old producer, new consumer that ignores the top bits: a fixed lane delivers old ring contents again without end (the probe stopped it at 1,600 deliveries); a slab lane delivers all, then push() returns RETIRED. With the top bits refused: the lane ends, up to 16 records lost.
**The fix.** An agreement in header word 71. The producer stores 1 at construction. A consumer that can wrap at 2^30 stores 3 after its views exist and before its ack. The producer reads bit 1 when it attaches. Both newer than 1.7.0: the positions stay in [0, 2^30). Else they are Int32, as before. One variable, `pmask` (-1 or 0x3FFFFFFF); the distance is `(x - y) & pmask | (x | y) & ~pmask`, so a word that is no position of the lane is never in [0, CAP] and fails closed.
**Verdict.** FIXED in 1.7.1 (first in Worker.js b5aad7d9, 229,267 bytes of 229,376, 2026-12-29). The engine review rejected one text (E2, the trap below); the text with its fix was APPROVED on re-review, 2026-12-29 (`s3/rev3/go2.log`, `go3.log`). Since 2026-12-30 Worker.js is 1a7bec74, 229,256 bytes; of mailbox() only the header comment changed. 1.7.1 is that text with its VERSION line (a639037b).
Q-F39-1, asked as a limit to name in the header comment and in decisions/0002: "The thread of a consumer that attached dies before the producer has handled its ack, and a consumer of another release then attaches to the same SAB." RULED 2026-12-28, "Accept, document it (Recommended)".
Q-F39-1 again, asked 2026-12-30, because the audit of 1.7.1 (F-FB-4) found a fourth order in which the producer has handled the ack: "Does ruling Q-F39-1 stand with the wider wording?" RULED 2026-12-30, "Yes". The wider wording leaves out "before the producer has handled its ack".
Q-F39-2: RULED 2026-12-28, "5% on push + drain (Recommended)": "Judged on push() and drain() working together, in two runs, beyond the old build's own spread. push() alone is reported. The present text passes."
Q-F39-3, asked when the one-function shape came out over 5 %: RULED 2026-12-29, "1" (`s3/hist/NEXT-F39-session2.md`), the first of three choices: "Take E2, and decide on a run with two real threads, old against E2 [...]: pass if it is below 5 %; the one-function shape is then documented as a cost." The run passed (at most 1.024), so the 6 to 10 % are documented.
**The limit of Q-F39-1.** It has four orders: the ack never sent; the ack overtaken by the next consumer's hello, new release then old; the same, old then new; the ack handled, with a repeated offer still on its way, new then old or old then new. The two ends then disagree on the wrap. The lane ends loudly when TAIL reaches 2^30 (STATE 1, bye, push() returns RETIRED), what was delivered is a prefix, and at most CAP accepted records are not delivered; 1.7.0 would keep them. It needs a transport of the user's own that outlives the consumer. Test "limit: a second consumer of another release on one SAB", test/mailbox-wrap.test.js: 209 accepted, 198 delivered, on both lane kinds and in all four orders (2026-12-30, `.handoff/lanes-w11/FA/coder/limit-new.tap`). A relay of the audit's own, capacity 4, one run on b5aad7d9: 6 of 64 rows lost records, 3 accepted and 0 delivered in each, four of the six in the fourth order; none with one release at both consumers, with dispose() instead of a death, or with a producer of 1.7.0 (`.handoff/audit-1.7.1/verify/out/run2.txt`).
**Refused.**
- `pbad` as a second variable for the refused bits. It is always `~pmask`; one variable is shorter, saves a closure read, and the pair can never be half set.
- A new field in the ack. decisions/0002 and a test fix the ack's fields, and a transport that rebuilds acks from that list would split every lane.
- A shift that cuts a position to 30 bits, the first lead. It drops the top bits, so TAIL 2^30 beside HEAD 0 reads as distance 0 while `h !== end` stays true, and drain() would never stop (by reading, `.handoff/lanes-w11/proposal/VERDICT.md`).
- A helper for the distance: V8 counts a callee's bytes too, and it would pass large numbers through a call on 32-bit lanes.
- The full-lane check in a function of its own (1.098 of the old time, and it was not inlined). Fewer reads.
- The catch block of drain() in a function of its own: a call can fail at the stack limit and leave `posting` or `watching` wrong.
- A counted loop in drain() with a local mask: 389 and 391 bytes of bytecode, drain() lost its inlining, 1.069 and 1.094 of the old time.
**Cost, REPORTED, PRELIMINARY** (the host was shared; Apple M4 Pro, Node v26.8.2, 2026-12-29; timed on E2, 130bc0b9, whose push(), pushSlab(), drain() and slabDrain() have the same text as in b5aad7d9). Two real threads (bench/mailbox-ab, mb-shared, 300 ms a run, interleaved, a fresh process each, F1 13 rounds, SC slow consumer 5 rounds, two runs, load1 3.1 to 4.3): time / old, medians 0.990 to 1.024; the old build against itself 0.948 to 1.024; slowed control 1.48 to 1.57. One function that calls both push() and drain() (bench/lite/mailbox/driver.mjs): 27 interleaved rounds, one process each, 23.50 -> 25.45 ns a record, ratio 1.098 (quartiles 1.03 to 1.14), old again 1.028; two runs of 9 rounds with the same code but for comments, 1.060 and 1.062; a later run of 27 rounds on a busy host 1.057, old again 0.974 (`s3/lu/`). Slab lanes, f64 and browsers were not timed on two threads.
**The inlining budget.** V8 inlines up to 920 bytes of bytecode into one caller, each candidate charged 1.2 x its size, callees counted. Bytecode, old -> new: push() 251 -> 270, pushSlab() 352 -> 371, drain() 368 -> 384, slabDrain() 144 -> 150. push() and drain() are still inlined together on Node 22, 24 and 26 (`s3/go5.log`). In the driver above about 3 of 920 are left (derived from the sizes): any later byte in push() or drain() can lose the inlining again. Measure it with ONE caller of both. The first text (24a379bb, 935 needed) lost the inlining of drain() and cost 1.140 (1.09 to 1.17); the A/B of separate loops did not show it (1.039, 0.999). lite-utils 1.9.0, old -> E2 (`s3/lu/go.log`, `go2.log`): optimised code push() 1,332 -> 1,340 bytes, drain() 2,000 -> 2,072, pushSlab() 2,040 -> 2,064, slabDrain() 1,308 -> 1,348; 5 checks more in push() (and one call less), 4 in drain(), no new allocation, call or write barrier; deopts and shapes the same. In one caller of both, a second drain() call and onRecord() are refused for the budget, on the old build too.
**Trap the engine review found.** The text before the last one (E2) was rejected: a foreign write made TAIL equal HEAD, a newer producer's offer came inside onRecord, adopt() took it at once and changed `pmask` under the running drain() loop, and drain() of a fixed lane could loop without end (50 of 392 cases, `s3/rev/run/eqs.mjs`). Now an offer that comes inside a pass over the SAB always waits: 0 of 392. A value that a running loop reads must not be changed by a callback of that loop.
**Evidence of the fix.** The same V8 shell, 2026-12-29, 3 runs (`s3/probe/out4.txt`): 0 scavenges in all 48 rows of the new build, control one object per record 31. Chromium 151, one thread, collections per 2,000,000 records: new 0 on the first text (14067eb6, its mailbox code is that of 24a379bb; 10 runs a row, `s2/BB4/r1.log`) and 0 on b5aad7d9 (one run, `s3/logs/browser.log`); the rows are a gate in `npm run browser` (test/browser/garbage.mjs, limits 0 to 2, and three rows that must collect). test/mailbox-wrap.test.js, 46 tests on Node 22.23.4, 24.22.1 and 26.8.2; it runs the text of 1.7.0's makeMailbox (that of 1.6.1) at the other end. Probes with 1.5.0, 1.6.0, 1.6.1 and 1.7.0 at either end, across 2^30 and 2^31, 2026-12-28, on an earlier text of the same protocol (`probe/out2.txt`): 108 of 108 kept all, replaced producers 36 of 36. The torture tiers that start at a wrap now run at both edges.
**Limits.** The two releases work together, but beside an end up to 1.7.0 the positions are Int32 and the garbage stays. The limit of Q-F39-1. HEADC written -1 by someone else on a full ring just after the wrap shows room and push() takes one record too many: 1.7.0 has it where its positions go from -1 to 0 (test "limit: HEADC -1 on a full ring just after the wrap shows room"). After a foreign write to TAIL, a newer producer whose offer waited is refused (nak 7) at the next drain(), because the lane fails closed; 1.7.0 served it.
**What each gate cannot see.** Tests in Node see the range of the words, not the garbage. The browser rows: one thread, Chromium only, no watch() and no fallback, no Firefox or Safari. The timing is REPORTED and gates nothing; the last engine text was not timed on two threads (its change is in a cold function).
**Source.** `.handoff/lanes-w11/F39/` (PLAN-F39.md, NEXT-F39.md, `s3/FACTS.md`, `probe/`, `s3/`); `.handoff/lanes-w10/D11/probe/`; `.handoff/audit-1.7.1/verify/VERDICTS.md`, `.handoff/lanes-w11/FA/`.
**Reopen only if:** a record is lost or delivered twice across 2^30, a browser shows garbage on a lane whose ends are both newer than 1.7.0, a program meets the limit of Q-F39-1, or V8 changes its inlining budget so that push() or drain() loses its inlining.

---

## C. Gates given teeth

### C1. Unit gates that passed their own mutants (B3-L A1-A4, and three earlier cases)

**Found.** Review round 1 of B3-L rejected the tests, not the engine: 10 mutants of push() and
retire survived A1-A4, 32 were caught. Among the survivors: the cache stored before the check,
HEAD read without Atomics, a notify count of 0 or Infinity, ARMED loaded plainly, ARMED accepted
only when `=== 1`.
**Evidence.** After the literal fixes 47 were caught and 3 survived (host QUIET, 2026-12-13). One
of the 3, `ARMED > 0`, was closed by arming with -1 instead of 2; the other two are `off*` fields
not nulled and `reg.delete` after offAll. Same pattern before: fake-SAB cases with TAIL 0 passed
whether or not the consumer attached (7 mutants, 2026-10-19); MP's retention check had no teeth
until WeakRef; a parity control keyed on "mailbox" would have gone blind when B1 added that name.
**Verdict.** FIXED in ba40d8d, 51c3260, ba4e441, f6b35ba.
**Source.** `RA/rvw1/mutants.log`, `RA/rvw1/r2/batch2.log`, `RA/NEXT-A.md`;
`.handoff/b3l/b2/run1/mutants.log`; `.handoff/archive/HISTORY-2026-10-18-to-2026-10-19.md`.
**Reopen only if:** a mutant of a gated line passes the suite: that is a finding, not a flake.

### C2. Torture tiers M1, M3, M4, MC: skipped callbacks, zero-reads, anchors, the pinned lane

**Found.** 2026-10-20, review of B2. (1) M1 trusted drain()'s return value: a drain that never
called onRecord passed. (2) M3 checked ARMED and FBN only by reading 0, so wrong word indexes
survived (LY4, LY5).
**Evidence.** (1) After the fix the mutant fails M1 with 15,372 mismatches. (2) Since ba40d8d M3
proves words by what they do: ARMED -> 2 gives "0 notifies != 1", FBN -> 34 reads 9.
What keeps these tiers honest: each anchor must occur exactly once, else MC says "source drifted"
(it does on bdb10386); a mutant that passes says "decorative"; C3 and C3c each run beside an
unmutated twin (9 accepted / 0 delivered against 32 / 32); M4's pinned lane must stay tracked
(size 1) or the retention gate "cannot fail". If `setPositions` also wrote word 34, C3c would pass
and MC would report it decorative, so it must not.
**Verdict.** FIXED in a3e6a3c (M1) and ba40d8d (M3, C3c). Two
later gaps are closed by tier M8 (2026-12-13): FBN -> 35 (cases 30, 31) and oracleOk's
`mismatches === 0` leg (control 40: 25 accepted, 25 delivered, 2 swapped).
**Source.** Commits a3e6a3c, ba40d8d; `.handoff/HISTORY.md` "M3 B2 burst"; `.handoff/NEXT.md`;
`.handoff/b3l/b2/run1/mutants.log`.
**Reopen only if:** an anchor's text changes: re-record it in `decisions/0003` and in
`mailbox.mjs` in the same unit, with the mutant shown failing.

### C3. The release gate: it once never ran, and its bundle guard was red until bd2134c

**Found.** (1) 1.3.1: `bench/gc-gate.mjs` imported `Worker.d.ts`, so `npm run gate` threw
SyntaxError and had never printed a number. (2) The guard allows 40 KiB and fails. `gate` is a
separate script: `npm test` and `npm run torture` do not run it, so their green says nothing here.
**Evidence.** (2) Run on bdb10386, 2026-12-12: "61.3 KiB exceeds budget", exit 1. By file size
(`git show <sha>:Worker.js | wc -c`): f6b35ba 34,678 bytes, 51c3260 51,223, ba40d8d 64,939. So it
has been red since the mailbox landed. The gate also has no mailbox lane, and `npm run check` exits
127 here because tsc is not installed.
**Verdict.** (1) FIXED in 73ee9e6. (2) RULED 2026-12-15 (maintainer), bd2134c: 128 KiB, the raw size of the file as
shipped. Reason: about two thirds of it is comments and whitespace (110.3 KiB at ac52340; minified 29.0 KiB). On
bd2134c's files the whole gate passes (2026-12-15, one run, correctness only).
**Update, 2026-12-21 (maintainer, "Raise it", "160 KiB").** The limit is 160 KiB (163,840 bytes raw), for the canvas fix of
wave 8 and the waves after it (F24, M5). The 128 KiB ruling above stays as history. Wave 8 lane E4 changed `bench/gc-gate.mjs`.
**Update, 2026-12-25 (maintainer, "Ok, as you recommend").** The limit is 224 KiB (229,376 bytes raw), for `mpmc()` without shared memory: Worker.js
is 216,226 bytes at 6c0c679. It was 208 KiB between (maintainer, 2026-12-22, "Raise to 208 KiB"; in the gate since c047a70). README still says 160 (M5's docs unit).
**Not in hosted ci, on purpose (by reading).** Its two retention readings are 10,000 ops, read once. torture left that
shape: one 256 KB page reads as 26 B/op (D9), and 1.16.0 gives no number when the heap shrank (D11), which fails here at
once. T6 holds the same 8 B line there. So the size, the file list and the empty `dependencies` are checked only when
somebody runs `npm run gate`.
**Update, 2026-12-27 (wave 10 lane Z10): a red of this gate on a busy host, compared.** 1.7.0 failed in 2 of 3 runs, both "inconclusive (bracket_inverted)". Then 12 rounds of 1.6.1 and 1.7.0 in turn, one process at a time, load average 10, with the
same gate, profiler and `frameChannel` text: 1.6.1 failed in 4 of 12 (3 inconclusive, one reading of 35.78 B in shared mode), 1.7.0 in 0 of 12. So the red says nothing about a build. Compare with the last release before you judge; do not repeat it for a green (`.handoff/lanes-w10/Z10/gate-ab.sh`, `m1/`, `ab1/`).
**Update, 2026-12-15 (wave 6c lane V).** `npm run check` has its compiler now: `typescript` 7.0.2, pinned (D11), and a ci
step on every leg but Node 18. It compiles `test/types/` too: the old command saw Worker.d.ts only, so it could not see a
correct program that is refused, or a wrong one that is not.
**Source.** `CHANGELOG.md` [1.3.1]; `AV/findings/gate.txt`, `check.txt`; `AV/VERDICTS.md` F-04;
`.handoff/lanes-w6/Q/NEXT-Q.md` D4; `.handoff/lanes-w6/main/gate/`.
**Reopen only if:** the number is raised without a stated reason, or `gate` is still outside every
routine run at release.

### C4. New gates marked `todo` could not fail

**Found.** 2026-12-13, B3b-1. The test batch marked 25 new tests and 2 existing controls `todo` so
the suite stayed green before the engine change. On the old engine all 27 failed and node:test still
reported fail 0.
**Verdict.** Markers removed before review: 27 failures on the old engine, 0 on the new one.
**Source.** `.handoff/lanes-w2/A/h/run-final-b3b0.log`;
`.handoff/lanes-w2/A/evidence/r1-revert-b3b0.log`.
**Reopen only if:** never use `todo` for a gate; a revert check reads the `fail` count.

### C5. A fuzz that spends its one throw on the outer post()

**Found.** 2026-12-13, review 1 of PR-1. The re-entrant fuzz armed one throwing post() per step, so
the throw always hit the outer call and never the nested one.
**Evidence.** It read 0 bad of 40,000 seeds while an answer lost in a nested post() left a producer
at FULL forever. The reviewer's fuzz, with throwing posts, found 12 and 8 bad seeds.
**Verdict.** Arm throws per post site and per depth, and show a mutant of each site being caught.
**Source.** `.handoff/lanes-w3/A/rvw1/probe.mjs` D1, `rvw1/fuzz.mjs`;
`.handoff/lanes-w3/A/NEXT-A.md`.
**Reopen only if:** never read "0 bad" from a fuzz that has no mutant per throw site.

### C6. Three repair mutants that the fuzz cannot reach

**Found.** 2026-12-13, PR-1b. Mutants owedAfter, owedVd and owedStays survive the re-entrant fuzz
(owedAfter: 0 bad of 20,000 seeds), although that fuzz arms its throws per post site and depth (C5).
**Verdict.** Directed tests kill them: A23, A24, A25, and A22 for dropNow. Keep those tests.
**Source.** tests "PR-1b A22" to "PR-1b A25"; `.handoff/lanes-w3b/A/fuzz2.mjs`, `b1/`.
**Reopen only if:** the fuzz arms those schedules and kills the three on its own.

### C7. A replacement hides a missing teardown notify

**Found.** 2026-12-13, B5 probe. The control for "the producer's teardown must notify TAIL" passed:
20 of 20 chains, twice in both runs. The next producer's adoption wakes the waiter by itself; only a
build without both wakes failed (15 and 13 of 20 chains short).
**Verdict.** Gate that notify on the waiter after the producer's end, with no replacement: without it
one waiter stays and ARMED reads 1.
**Source.** `.handoff/b5/probe/RESULT.md` cell 5, `probe/raw/run1/t-c5.txt`.
**Reopen only if:** adoption stops waking the waiter.

### C8. T3 is close to blind to the readInto() defect (F6)

**Found.** 2026-12-13. Torture tier T3 uses 512-float frames. On the shipped code two 16-cell probe
runs returned torn frames at 16 and 64 floats and none at 512 or 4,096. T3 itself failed 1 of 200
loaded torture runs of HEAD, with one torn frame in 418,754 (TORTURE_SEED=190056), and 1 of 10 at load1
about 40 on 7f7ba19. A seed does not replay a race between threads.
**Verdict.** A seqlock gate needs short frames, two slots and a producer with no pause, beside the
old text and a no-re-check build that must fail. Built in W3C-1 as tier FT (B7). On hosted arm64 its old text tore in 241 of 241 runs, on x64 in 0 of 106 (B7, to 2026-12-22): on x64 only the no-re-check build proves that the gate can fail.
**Source.** `.handoff/research/resources-2026-12-13/RESULT.md` P2;
`.handoff/lanes-w3b/C/evidence/m9-head-t3-torn-seed-190056.err`, `m9-head-torture-loaded.log`.
**Reopen only if:** the old text passes the new cell on ARM.

### C9. The thread-order checker, and what it cannot see

**Found.** 2026-12-13. Two threads run the module text with only `Atomics` rebound; a controller walks
every order of their shared operations up to a bound on forced switches.
**Evidence.** On 81ce2778, all exhausted, 0 bad: steady CAP 2 141,474 orders, steady CAP 1 71,390,
fallback to SAB 3,368,526, producer replaced 21,482 (22,207 since B5b, below), consumer disposes 21,415. terminate() during the
handover: 0 bad in 12,000,000, NOT exhausted. Must-fail builds, all caught: publishFirst 860 of
4,832, headFirst 197 of 1,567, noFbn 264,775 and sealFbnFirst 275 of 300,000.
**Update, W3C-3.** It is torture tier MO now, 19 rows and 20 controls; `npm run orders` walks the
handover (3,368,526 orders, 0 bad). terminate() during it, cut to fit: 18,850, 98,903, 238,406 (239,667
on 1.6.0) and 335,690 orders, exhausted, 0 bad. Throwing posts are covered: 23 arms at 12 post sites. A second,
independent enumerator found the same orders and verdicts on 24 rows.
**Update, B5a (2026-12-15).** The slab is walked now: five rows, 0 bad, all exhausted: sSteady2 4,832, sSteady1 1,567, sHandT 36,467,
stHand 18,232, sSealT 18,850 orders (`.handoff/lanes-w4/I/H2/logs/mo-slab.txt`; torture.log of R2gate, one run, PRELIMINARY). Four slab controls
fail: sPublishFirst, sHeadFirst, noFbn, noUndo (`mo-mut.txt`, R2gate/torture.log). sealFrees has no MO row; test "A2 row 2" kills it.
**Update, B5b (2026-12-15, ac52340).** Waiting is walked now. waitAsync and notify are modelled; the wake and the
deferred task are events of their own. 13 watched rows: 12 under both wakes (in a later task, and at once), wtRef
under one, because it never sleeps on a SAB. All exhausted, 0 bad, 91 orders (wArm) to 3,662 (wSeal); one run on
ac52340, host PRELIMINARY. Two new verdicts: "stranded" (a waiter still asleep on a SAB that has ended) and
"asleep" (quiet with a record missing). Controls, all failing: docOrder, dropNoNotify, armLate, noRetry, dropped.
`npm run orders` adds wHand, wtHand and wSealFb under both wakes: 22,895 to 46,299 orders, exhausted, 0 bad
(prototype 6abba481, one run, host QUIET). noRecPoke fails in MO only in such a row: 7,601 of 16,229
orders of wHand are bad (one run, PRELIMINARY). An older row can have more orders than above, since drop() has one more step (the notify):
replace 22,207, was 21,482. The walk had a defect of its own: C13. Sources:
`.handoff/lanes-w5/main/gate/torture.log`; `.handoff/b5/b5b/h3/long.log`, `a14-mutants-live.log`.
**Verdict.** It proves the order of the atomics within its bound, nothing more. Not covered: orders
that only weak memory allows (B7 was one), two transports, real message timing, and, for waiting, the
real timing of a wake and any browser (waiting itself is covered since B5b). The
first run was invalid (string lane ids): a setup error must abort, not count.
**Source.** `.handoff/research/resources-2026-12-13/xp.mjs`, `raw/xp.txt`, `raw/xp2.txt`.
**Reopen only if:** "exhausted" is claimed for a capped run, or a control stops failing.

### C10. A checker that lost orders passed its own tier

**Found.** 2026-12-13, review 1 of tier MO. Five faults put into the walk (bound one too low, every
switch counted as forced, late messages, throws only before the first forced switch, no park before a store) passed all rows and all 18
controls of that version, each row still printing "exhausted".
**Verdict.** A search tool needs a count from a second, independent search; "exhausted" is only the
walk's own word. FIXED before landing: MO first walks a small fixed text and compares with counts from
a second enumerator (100, 736, 3,034 and 12,244 orders); all five faults fail there. Still a limit: a
fault that shows only deep in an order or past 12,244 orders passes.
**Again, 2026-12-13.** Three broken watch() walks of the B5b prototype passed every row and every control
(`.handoff/b5/review3/out/b4.log`, `.handoff/b5/review4/out/b3.log`).
**Source.** `.handoff/lanes-w3c/C/rvw-mo/`, `evidence/mo-checker-mutants.log`, `mo-fix-mutants.log`.
**Reopen only if:** the fixed text or its constants are dropped, or taken from walk() itself.

### C11. Slab gates that passed their mutants (B5a, round 1 of review R1b)

**Found.** 2026-12-15. Three engine checks had no gate: the fallback slab record longer than words + slotWords (mutant noMaxLen),
the slotWords / words validation (slotZero, slotFrac), and the consumer's HEAD release store in slabDrain (plainHeadStore, Q-I1).
**Evidence.** Each mutant passed all 361 mailbox tests (`.handoff/lanes-w4/I/rvw1b/logs/t-noMaxLen.log`, `t-plainHeadStore.log`, `t-slotZero.log`).
**Verdict.** FIXED in the unit: each has its own gate and now fails alone (`rvw1b/logs/run2.log`: noMaxLen, slotZero, slotFrac, wordsFrac,
plainHeadStore each rc 1 with the named test; the reference rc 0, 64 of 64 on the full file), one run, PRELIMINARY. The fixed lane's drain() had the same HEAD blind spot: F17,
closed in ac52340.
**Source.** `.handoff/lanes-w4/I/rvw1b/`; `.handoff/b5/RULINGS-w4.md` Q-I1, Q-I2.
**Reopen only if:** a slab check is added with no mutant that fails it.

### C12. A respawned worker's messages are told apart by the handle, not by the gen

**Found.** 2026-12-15, wave 4 lane J, building tier M7. Every new worker builds a fresh transport, so its producer is gen
1 in every generation, and a record's own gen is not compared. For worker -> main messages the only line between
generation g and g + 1 is `w.onmessage = null` in terminate().
**Evidence.** Tier M7 control C-late (SPLICE: terminate() without that line) fails twice for its own reasons, "a late
lw:mb:hello of g1 ran a handler" and "M7 g2 mixed lane 72: record 0 is not the generator's" (`evidence/m7-x10.log`,
10 runs, host QUIET). Engine mutant a (terminate() keeps onmessage) fails M7 with the first text (`evidence/mutants.txt`,
`mutant-a-terminate-keeps-onmessage.log`, one run, host PRELIMINARY). M4 Pro, Node v26.8.2, 2026-12-15.
**Verdict.** Gated by M7. Main's own producer does count up (1, 2, 3): the handle keeps its registry, and engine mutant k
(retire leaves the gen) fails M7 with "gen of main's producer 1 != 2" (`mutant-k-retire-gen-stays.log`, one run, host QUIET).
**Source.** `test/torture/mailbox-respawn.mjs`; `.handoff/lanes-w4/J/evidence/` (paths above).
**Reopen only if:** a worker transport ever outlives its worker, or terminate() stops nulling the handler.

### C13. Tier MO's walk skipped orders with a wake in them (H-13)

**Found.** 2026-12-15, wave 5 lane L, by the second enumerator (`.handoff/b5/b5b/mo-fixed-enum.mjs`). While one
thread alone can move, the walk lets it run on (a RUSH). That did not stop at a notify() inside an operation, so
the consumer's wake was never offered between the producer's notify and its next atomic call.
**Evidence.** On a small text (one push, one message, one wake) the enumerator and the model gave 19 orders, the
walk 16 (`h3/enum2.log`). Fixed, all three agree on every text, 19 here (`h3/enum3-variants.log`, host QUIET). M4
Pro, Node v26.8.2.
**Verdict.** FIXED in ac52340, `if (t === 0) rush = false;` in test/torture/mb-orders-thread.mjs. MO's self-check
now holds four watched texts: 490, 1,220, 380 and 150 orders. The old walk (noRushStop) fails it with 487 of 490;
noWakeEvent and noTaskEvent fail it too (`h3/enum-final.log`, one run, PRELIMINARY).
On the files of 1.6.1 (7adb4fa; 2026-12-22, Node v26.8.2, one run, PRELIMINARY) enumerator, model, constant and walk agree on all ten texts;
with the line cut the walk finds 487 of 490 (`research/gates-that-fail/checker/wakes/enum-161.log`). By reading, no row count of
the engine moves: notify is the last atomic call of push() and of drop(). Law 4 holds for the checker too: compare
two walks of one model on texts small enough to enumerate (C10).
**Source.** `.handoff/b5/plan.md` H-13; `.handoff/b5/b5b/h3/`.
**Reopen only if:** a new event kind joins the model with no fixed text of its own.

### C14. L9 on a slab lane, across 5 isolates (B6a)

**Found.** 2026-12-15, wave 5 lane M. Retention per op was not gated for the slab: M9's GC rows count collections,
not what survives, M4 judges the ends after dispose(), and no pushSlab() or slab drain ran under L9.
**Evidence.** M9 windows 4 to 6: 3 runs of M9 and 1 full torture run, all green. Worst slab cell 0.17 B/op (limit
8); the control that keeps its records at least 19.51 (must be >= 12); largest n 2. Engine mutants fail exactly the
isolates that run the mutated side, one run each: a Set entry per pushSlab(); one per slab onRecord call; five per
slab drain of a len-2 record only. The first version of the windows missed the last one: its catch-up pushed len 4
only. T1 (slab ends not disposed) fails "lane ids after dispose() 2,2,2,2 != 0,0,0,0" (first version, one run, host
QUIET). M4 Pro, Node v26.8.2, 26bc3307, the rest PRELIMINARY.
**Verdict.** Gated by M9 since 03bbb99. A leak on pushSlab()'s FULL return failed 3 of 3 runs of the first version
(one host QUIET, two PRELIMINARY), but it is seen only as far as FULL happens: not claimed as gated. Not seen:
payload values, slots other than 4, len outside 0..4.
**Source.** `test/torture/mailbox-alloc.mjs`; `.handoff/lanes-w5/M/L9/logs/` (m9-r1-1 to 3, torture-r1),
`L9/mutants/` (E1-r1, E2-r1, RB, T1, E3-new to E3-new-3); `.handoff/lanes-w5/M/rvwL9/RB.log`, `REVIEW-r2.md`.
**Reopen only if:** the slab lane gains a path that allocates per record, or the slot or len range under test
changes.

### C15. L6, the slab stamp on a real thread (B6a)

**Found.** 2026-12-15, wave 5 lane M. headFirst and sealFrees were gated by unit tests on one thread (A2) and
headFirst by tier MO's walked orders; with a free-running producer thread only test "B5a A1" compared every word of
a slab record, and it holds no slot and runs neither mutant.
**Evidence.** Tier M6: 5 solo runs and 1 full torture run, all green: accepted = delivered = 32,832, 0 stamp
faults, a push while the first slot is held gives 1 (FULL), four after the seal give 4 (RETIRED). Controls, the
same text in 6 of 6 runs: headFirst "stamp: record 2048 carries id 2080", sealFrees "stamp: record 2080 carries id
2112". A planted fault (the payload read one word off) fails "stamp: record 1 carries id 0", one run. M4 Pro, Node
v26.8.2, 26bc3307, host PRELIMINARY.
**Verdict.** Gated by M6 since 03bbb99. The hold and the seal are deterministic; the free-running phase only
witnesses contention. Not seen: a stale copy of the same record, word order, f64 or other shapes, the wrap, the
fallback.
**Source.** `test/torture/mb-stamp.mjs`; `.handoff/lanes-w5/M/B3/logs/` (m6-final-1 to 5, final-torture,
plant-skipWord-2).
**Reopen only if:** slabDrain()'s publish order, seal() or the slab shape under test changes.

### C16. B5b A10 (b): a leg with no control that fails it (Q-L1)

**Found.** 2026-12-15, Review 1 of B5b. The leg: a post() throws inside adopt()'s answer, in drain()'s finally,
with 3 records of the old producer left; the next producer must get 0 from push() and every record must arrive.
**Evidence.** noRetry, adoptNoPoke and both together pass it as the engine does: push 0, 6 of 6, with the throw
before and after the send (`.handoff/b5/b5b/r1fix/probe.log`, one run, host QUIET, Node v26.8.2).
**Verdict.** Decorative, ruled Q-L1: kept as a reference check, never counted as a gate. A schedule a mutant can
fail was left to B6b, which landed without one (033870d; plan.md H-14 stays open). The two mutants fail elsewhere:
noRetry in A5 and A10 (a), adoptNoPoke in A6 (c).
**Source.** test "B5b A10 (b)"; `.handoff/b5/RULINGS-w5.md` Q-L1; `.handoff/b5/plan.md` H-14.
**Reopen only if:** a mutant fails the leg: it is a gate from then on.

### C17. A lost-wake control needs a ring that cannot heal it

**Found.** 2026-12-15, wave 6 lane P (C10-r). With CAP 16 / W 3 the engine that loads ARMED before its TAIL store fired in
0 of 10 runs of 3e5 records. At CAP >= 2 a later push of the burst sees ARMED and heals a lost wake, so only a burst's
last record can strand; the run cannot tell "never entered the race" from "healed". M10's free phase caught it in 0 of 10
too.
**Evidence.** CAP 1 and W 1024 (maintainer, Q-P1): 10 of 10, correct build 0 of 10; then the full set, 100 of 100 and 0 of
100, 0 INVALID (decisions/0003 T-06). At CAP 1 the next push is FULL and returns before its notify, so every record can
strand. The width makes it reliable: CAP 1 / W 3 fired 4 of 5, CAP 16 / W 1024 0 of 5 (PRELIMINARY). M4 Pro, Node v26.8.2,
512435bb; trials and set host QUIET at the start.
**Verdict.** Gated by mb-firing.mjs with that shape since 033870d. "0 fired" never proves that an engine is right. Laws 4
and 5.
**Source.** `.handoff/lanes-w6/P/evidence/firing/trial-*.log`, `night/C10-r.jsonl`; `.handoff/lanes-w6/P/rvwB/logs/b2.log`;
`.handoff/lanes-w6/P/logs/A1/t4-mutants.log`.
**Reopen only if:** push() gets a wake path on its FULL return.

### C18. An exact loop count read inside a fixed time window

**Found.** 2026-12-15, hosted ci. Two controls of "B5b A10 (f)", armOnHead and failArmNoState, run a broken engine that must
retry exactly 1001 times, one waitAsync task each, and the test read the count after a fixed 20 ms. Local runs passed.
**Evidence.** ci red on ac52340 (49448946576, 49448990998), 033870d (49463539720) and 91105e3 (49467839479): 161 to 987
attempts where 1001 are wanted, on Linux and macOS, and no other npm test failure. Throttled on one M4 Pro the old text
failed both controls in 3 of 3 runs.
**Beside it, not this fault.** One job of 49448946576 (macOS, Node 22) was also red in torture: M9 "L9 slab push/drain",
isolate 2, no number in 3 readings. That is the n=3 red D11 warns of; cause found the same day,
see D11; the change has not run on hosted yet.
**Verdict.** FIXED in ea1b8cd: the leg a control reads waits until the count passes 1000 (30 s at most), then 20 ms more.
Throttled, 10 of 10 runs pass; with one attempt too many planted all three controls fail in 10 of 10 ("1002 !== 1001");
with the real engine in place of the mutant they fail too. The window is for the attempt too many only. On the first
hosted run with the fix (49467888107, bd2134c) both controls passed in all 8 jobs that run npm test.
**Same class, in other tests.** That run was red in 1 of 9 jobs (Linux, Node 26.8.2) by another test, "B5b A8": C19.
**Source.** `.handoff/lanes-w6/main/a10f/logs/run2.out`, `logs1/run.out`; `.handoff/lanes-w6/S/ci/`.
**Reopen only if:** a test reads, after a fixed number of ms, an exact count that needs one event-loop task per step, or
expects an attached lane then. (The control retryAlways may: it loops in microtasks.)

### C19. A fixed sleep taken for "the lane is attached"

**Found.** 2026-12-15, hosted ci 49467888107 (bd2134c, ubuntu-latest, Node 26.8.2): 551 of 552, "B5b A8" read drain() 0 where 5
is wanted. The next run on the same commit (49468540965) was green in all 9 jobs. The engine is not at fault.
**Cause.** The test pushed 5 ms after it made the lane. The test transport b5bWire("auto") delivers each message through a
setImmediate of its own, and the handshake needs 2 turns of the event loop. After a stall of the host the 5 ms timer is due
before those turns have run. Pushed after 0 turns, 5 of 5 pushes return FULL; after 1 turn all 5 are accepted over the
fallback. drain() gives 0 in both, and the 5 accepted ones come 20 turns later, in order (one run).
**Evidence.** M4 Pro, Node v26.8.2, 2026-12-15, the thread kept busy in every sleep until its timer is due: the old text fails
20 of the 112 B5b tests (2 runs, the same 20), the new one 0 of 112 in 5 runs. Two of the 20 are A11 and its control, through
a 60 ms clock in A11's producer thread. mailbox.test.js without the stall: 412 of 412.
**Verdict.** FIXED in 2032085, tests only: b5bSleep() takes 20 turns of the event loop after its timer; three tests that counted
200 deliveries in 50 or 120 ms wait for the count; A11's producer thread ends when the main thread tells it to. Not changed,
safe by reading: byNap and the two 20 ms waits in "worker side: ctx.mailbox round-trip" (their stand-in delivers in a
microtask, before any timer), and the GC settle in mailbox-slab-copy.test.js.
**Beside it: not inside a memory window.** The same 20 turns in A12's own sleep spoiled its reading. Without them 10 of 10 runs
read 0.447 to 0.451 B per message on the shared lane; with them 6 runs read -9.8 to 13.7, and one of the 6 failed. A12 keeps
its plain sleep.
**Source.** `.handoff/lanes-w6/R/a8/` (the ci log); `.handoff/lanes-w6/main/a8/`; `.handoff/lanes-w6/R/r1b/` (gate.out,
gate-round1.out, logs/, logs-round1/, late.log);
`.handoff/lanes-w6/R/rv/r1-logs/a8run.log`.
**Reopen only if:** a test takes a number of ms for an event it can wait for, or extra turns go into a memory window.

### C20. Rules of the reply fix that no test could fail

**Found.** 2026-12-15, review round 1 of d698aea. The engine was right, but five mutants of it passed the first version of the
tests: len0 (one declared parameter counts as `reply`), valueWaits (a value waits for the other handlers), failTwice (an error
after the reply sends a second one), rawStack (`stack` is not made a string), xferInst (B17).
**Evidence.** 2026-12-16, Node v26.8.2, one run each, host QUIET, test/Worker.test.js as committed, 87 tests. The engine: 0
fail. len0 2, the other four 1 each: U1-a and U1-i, U1-i, U1-i, U1-n, U1-l. The engine before the fix: 13 fail, 12 of the
19 new tests and A6.
**Verdict.** FIXED before the commit. The seven new tests that the old engine passes are guards: they hold what a wrong fix breaks.
**Source.** `.handoff/lanes-w6c/U/u1/mut/`; `W/mut/run.sh`, `W/mut/*.log`.
**Reopen only if:** never land a rule of a fix with no mutant of that rule.

### C21. Thirteen mutants that the first frameChannel tests let through

**Found.** 2026-12-16, review round 1 of unit 2. The tests written from the assertions passed 13 of the reviewer's mutants: a constant mark; `known` not closed by the
answer; returns not counted; no cap on `free`; both size checks gone; the unread frames not added at a move; `lastFrame` not restarted; a bye whose throw
escapes; the consumers' ends called after retireLanes(); a disposed consumer left in the handle's list; read()'s loads swapped; a "transfer" consumer that takes shared
memory; a ring produce() that waits for the answer.
**Evidence.** 2026-12-16, Node v26.8.2, one run each, test/Worker.test.js and test/parity.test.js, 148 tests: ca947a41 0 fail; each of the 13 fails 1 or 2; 34415794 (the endless
loop, B24) fails 3; 07098432 fails 30.
**Verdict.** FIXED before the commit: tests U2-f1 to U2-f17. The same lesson as C20, one unit later.
**Source.** `.handoff/lanes-w6c/U/u2/helper/runs/f-final.txt`, `helper/mut3/`, `review1/mk.py`.
**Reopen only if:** never land a rule of a fix with no mutant of that rule.

### C22. Tests of the overlap fix that held a rule in one pool state only

**Found.** 2026-12-16, the mutant run and review round 1 of wave 7 lane F. Three mutants that a test had to fail passed the first U3 tests. One of the plan's: "purge at every return" (11-purge-every-return: U3-6 ran with `count` 2,
where the pool is empty at every return, so a purge there does nothing). Two of the reviewer's: hello rules that were right in one pool state only (m08, the hello purges only a full pool; m13, a second hello does not purge).
**Evidence.** 2026-12-16, Node v26.8.2, one run each: before the test fix 11-purge-every-return reads rc 0 (`w7/F/out/b3.log`); after it U3-6 fails it and U3-4 fails m08 and m13. All 17 mutants of `w7/F/out/fix1.log` fail a test.
**Verdict.** FIXED before the commit, in U3-4 and U3-6 (`w7/F/review1/Worker.test.fix1.js`). The same lesson as C20 and C21: a rule needs a mutant in each pool state it acts in.
**Source.** `w7/F/out/fix1.log`, `w7/F/review1/mutlog/`, `w7/F/review1/fuzz3-m*.txt`.
**Reopen only if:** never land a rule of a fix with a test that runs it in one pool state.

### C23. A fix that would have made two tests weak without failing them

U3-4 (a) and (b) count on the new consumer's hello being the first. With B28 the disposed consumer says hello itself, so, by reading, both would have passed with mutant 14 in the engine. The three schedules now drop that message;
mutants 13, 14, 15, m08, m13 and m14 still fail U3-4. Also: the first ten W8-F23 tests held each rule in mode "transfer" and for a frame that was read; 7 mutants of the reviewer passed (the lesson of C22 again); W8-F23-11 holds six of them, the third block of W8-F23-6 the seventh.

### C24. Eight rules of the new code had no failing test

The first 16 W8-E1 tests came from the plan's assertions and killed 27 of the 29 mutants of `w8/E1/b2/mutants.mjs` (25 from the plan, 4 more); the reviewer removed 69 rules one by one and eight groups stayed green, among them the old guard that a live attachment never moves (B23). Law 4: the mutant list has to come from the code as landed too, not only from the plan. `w8/E1/review-r1/mutants.txt`, `w8/E1/b2/mutants.log`.

### C25. A control that fails before it reaches the gate

README-2 checks the copy (V18) and the snapshot (V27). Its first two controls, the old README and the old README with the proposed fix, both stopped at the snapshot's error,
so neither said anything about the copy. Put back one line at a time, each fails at its own assertion (`w8/C/out/run5.log`). **Verdict.** One control per claim.

### C26. Rules of the stop rule and the judge that the first controls let through

The first seven controls of FT's read budget passed six wrong builds: a judge with a floor of 600,000, a tear ignored past 1.4M reads or on a repeated frame, a refused read counted as good, readInto()'s answer ignored, and
a clock asked on good reads only, which never ends on a reader that gets nothing. Cause: the tear came early and on a new frame, the dying producer died far below the floor, no read was ever refused. Moved to the edge (1,399,999
frames; a tear in the last 8,192 reads on a repeated frame) and one control added (every read refused): all six are caught (`G/ft/r2/mutants.txt`; the first round: `G/review2/work/log/ctl-r*.log`, the six verdicts in `research/gates-that-fail/todo/tear/first-round.txt`). **Verdict.** Put a control's value next to the limit it holds.

### C27. A red test that never ends

W8-G-6 to 8 asked a real thread with `call()` and no timeout. On an engine whose worker spins, never replies or throws at start the file ran on for ever and printed no failing test (150 s each, stopped by hand). `until()` did not
help: it looks at its limit only after its probe settles. **Verdict.** Every `call()` of a test has a timeout (30 s), so `finally` ends the thread (`G/review1/work/`). The first async form of import-audit.mjs had the same fault:
its 120 s limit ended bash, not a child that held the pipes.

### C28. A control list that nobody counts

`npm run browser` pinned the number of its rows by hand, not of its controls: with an empty control list, or one control lost to a typo in its page name, it printed "every control failed as it should" and
ended 0 (review of wave 8 lane G). Then 25 and 18 controls were due on the isolated and the plain page (36 and 29 since wave 9 lane T; 34 and 27 with the nine canvas rows of 1.6.0), and both faults end 1 (`G/br/r2/`). **Verdict.** "0 of 0" is a failure: pin the count of the controls too.

### C29. A check inside a row with no control

**Trap.** The browser row "canvas: no frame() delta is below 0" also checks that the first delta is not above 0; with that check made vacuous (`d > 1e12`) and an engine whose resume() keeps the old loop start, the row passed (fix-v13 review, R8). The row had a control, for its other check.
**Verdict.** A control belongs to a check, not to a row. Added (2026-12-22): "resume() sets no new loop start"; and "a throw of the old adoption leaves the new one unwired" for the second half of R12, whose only witness was the old build a33c42e0. With each check made vacuous in turn, only its own control passes, in all 4 browser and page pairs (`.handoff/lanes-w9/T/B1/mustfail-*.log`).
**Reopen only if:** a check of rows.mjs is made vacuous and every control still fails. (Not every check has one: controls.mjs:2 says so.)

### C30. A mutant table with every row red, and three orders that no test held

**Trap.** The first test file of `mpmc()` (M5 unit U1) had 25 broken variants of the engine, each red for its stated reason. The table shows that the tests hold those 25 rules; it does not say which rules have no row.
**Evidence.** 2026-12-23, Node v26.8.2, correctness only. The reviewer wrote 22 variants of its own from the code: 20 passed the 43 tests run on each (`.handoff/m5/U1/review-r1/run1.log`). Among them the publish order (payload, length, owner and ticket before the cell's
sequence word: three variants), the seal order of dispose() (STATE first) and the first-in, first-out list of free slots. The engine was right in all of them. With the tests that the reviewer proposed 6 of the 22 still passed (`run5.log`).
**Verdict.** Law 4, as in C24: a second table, written from the code by someone who did not write the first. The file has 39 variants since c047a70; the five named here are among them. `npm test` does not run the file yet (U2 adds it).
**Source.** `.handoff/m5/U1/NEXT-U1.md`; `test/mpmc.test.js`, MUTANTS.
**Reopen only if:** one of those five variants passes `test/mpmc.test.js`.

### C31. A second mutant table with every row red, and fifteen gaps

**Trap.** C30 again, on the worker's end of `mpmc()` (M5 unit U2): the first test file had 49 broken variants, each red, and the reviewer's own 50 found 22 that no test caught.
**Evidence.** 2026-12-23, Node v26.8.2, correctness only (`.handoff/m5/U2/review-r1/muttests.txt`, both mpmc files run on each). 15 of the 22 were real gaps, 7 equal to the original or minor. Seven were of three kinds: races that the end under test LOSES (another worker acts between two of its steps, 5); a payload shorter than `words` (1); and a check whose 0 came from another rule (1: drain() inside onJob returned 0 because `inflight` was 1 and the place was taken, not because it was nested).
The other eight were rules that no check held: a second claim of a held ticket (4), unwatch() inside onJob, an older generation, the budget over passes (A35), and a sealed memory that is polled. With 10 more checks all 15 are red; the other 7 still pass (`review-r1/r2/r2m.txt`).
**Verdict.** Law 4. For every compareExchange, a test in which it fails. For every "returns 0", a set-up in which only the rule under test can give the 0. The table has 66 rows since 5cbf80d.
**Source.** `.handoff/m5/U2/NEXT-U2.md`; `test/mpmc-worker.test.js`, checks 27 to 36 (27 went with 5c78904).
**Reopen only if:** one of those 15 variants passes `npm test`.

### C32. A consumer's suite that passes on a dead engine

**Trap.** "Our packages' tests pass on the new lite-worker" says nothing when the tests never start it.
**Evidence.** 2026-12-23, Node v26.8.2 (`.handoff/lanes-w10/DEP/logs/*-dead-*.log`). In copies, lite-worker 1.6.1 was given a defineWorker() that throws. All the same: LiteAmbientFX 319 of 319 tests and its torture, LiteWorkerPool 77 of 77 and its gate, torture and torture:set, LitePick live 56 of 56, smoke and shutdown:real, rc 0 each.
Only LitePick live's browser smoke failed, as it should. Browser rows written for that lane found the one behavior that got worse for LiteAmbientFX between 1.2.0 and 1.6.1; its own suite passes on both.
**Verdict.** Law 5. Before a consumer's suite counts as evidence for a version, run it once on an engine that throws; it must fail. **2026-12-27:** two do now. On 1.7.0 with such a defineWorker() LiteWorkerPool 1.2.0 fails 7 of 225 tests and LiteAmbientFX 1.9.0 52 of 371, and no row of their browser runners holds. The pool's torture, torture:set and torture:shared still pass there: they say nothing about the engine. LitePick live was not run again. On 1.6.1 and on 1.7.0 all pass (`.handoff/lanes-w10/Z10/consumers/REPORT.md`). **2026-12-30:** the same on 1.7.1. With the throwing defineWorker() LiteWorkerPool 1.3.0 (f62d6cf) fails 7 of 335 tests and LiteAmbientFX 1.9.0 52 of 371, and no row of their browser runners holds; the pool's three torture scripts pass there. On 1.7.0 and on 1.7.1 all pass; the pool skips one test on each. With 1.7.1 minified by esbuild both `npm test` runs pass and every browser row holds, but 66 of the 130 controls of LiteAmbientFX's runner could not be built, because they splice readable text, and the pool's torture was not run (`.handoff/lanes-w11/Z11/consumers/REPORT.md`). The rule stays.
**Source.** `.handoff/lanes-w10/DEP/NEXT-DEP.md`.
**Reopen only if:** those suites fail on the throwing engine: then they do start lite-worker, and their pass counts.

### C33. Two green stack-limit tests, each blind because it repaired before it looked

**Trap.** Both tests of the recovery near the stack limit passed on an engine that had the fault. The first joined a new worker before it looked: join() sends lost posts again, so a lost post was repaired before the check (B42). The second always called terminate() twice: the second call recorded the loss that the first one had swallowed.
**Evidence.** 2026-12-23, Node v26.8.2, correctness only, M5 unit U3. Behind the first: 74 of 2,100 stack depths (B42). Behind the second: on 19b2b140 terminate() returned normally at 13 of 1,800 depths with the loss not recorded and the dead worker's jobs never run (4 + 5 + 4 with 1, 2 and 3 ends on the dead handle; `.handoff/m5/U3/review-r1/stack-r.txt`, `stack-r.mjs`). On 9ec45e31 it throws there (`r2/stack-26.txt`: 0).
**Verdict.** Look first; do only the steps the caller would really take, and repeat a call only if the first one reported a failure. The check does so since a81ca0b: a second terminate() only after a throw, then pushes alone (`test/mpmc-recovery.test.js`, "7 terminate() near the stack limit").
**Source.** `.handoff/m5/U3/NEXT-U3.md`; `.handoff/m5/U3/review-r1/`.
**Update, 2026-12-25 (lane U4).** A third form of it: a probe that lets results which the dead worker had already sent settle their jobs hides that those jobs were lost. Stop its results at the moment of the death.
**Reopen only if:** that check joins or calls terminate() again before it has read the state.

### C34. An order walk without clocks would pass a ticket read after its cell is released

**Trap.** A claim of `mpmc()` that gives its cell back and only then reads the ticket is wrong: main may write the next job's ticket into that cell. Its verdicts on wrong values do not show it. With one worker every order passes, and with two it showed only as a data race, never as a wrong ticket in the rows that ran.
**Evidence.** 2026-12-23, wave 10 lane WM, the walk over the real text of 5cbf80d (e3c2b791) with happens-before clocks, Node v26.8.2 (`.handoff/lanes-w10/WM/walk/`), the variant `ticketAfterRelease`. An earlier pass over 22 rows, without the row `lap2`, let it survive (`muts1.txt`). In the final pass it is red at `lap2` (two workers, a second lap of the ring): "main writes ticket 0, unordered with a plain read by W1", after 62 ends, 1,036 states (`muts-final.txt`); that pass stops at the first red row.
**Verdict.** An interleaving check needs a race check beside it, or a test that writes between the two steps. The unit tests hold this rule that second way: `test/mpmc-worker.test.js` check 29, "the ticket is read before the cell is released", with the variant of the same name. The walk is a lane tool, not a gate; the engine is right.
**Source.** `.handoff/lanes-w10/WM/NEXT-WM.md`.
**Reopen only if:** check 29 passes the variant.

### C35. A limit on major collections whose counts arrive after the reading

**Trap.** `maxMajorsPerKOp: 0` stood beside the byte limit in several retention gates and could never fail: the counts of the collections reach the profiler after the reading is over, so it always read 0.
**Evidence.** 2026-12-25, wave 10 lane U4, while it repaired the red Linux job (D49). Taken out of two checks of `test/mpmc-fallback.test.js` in bf69be2. Still there at bf69be2: `test/torture.mjs:97`, `test/torture/mailbox-alloc.mjs:194`, `bench/gc-gate.mjs:79` and `:106` (round 5, lane T6).
**Closed** in 73fa709 (2026-12-25): the limit is out of all four. It could not fail: an op that calls gc() passed, with 108 major collections in the run. "0 major" is judged where nothing is allocated, by the GC lanes of T6, M9 and M15, whose events are read after they have arrived.
**Verdict.** A limit needs a control of its own that is red because of that limit. A control that is red through the byte limit says nothing about the one beside it. Laws 4 and 5.
**Source.** `.handoff/m5/U4/NEXT-U4.md`, last section; `.handoff/m5/U5/NEXT-U5b.md`, task 4.
**Reopen only if:** a control that keeps no byte and forces a major collection turns the gate red.

### C36. A fix with two halves, and checks for only one

**Trap.** One unit fixed push() (B43) and the burial (B44). Its new checks were red on the old engine, and that looked like proof of the unit. None of them was red because of the burial.
**Evidence.** 2026-12-24, review of M5 unit U4a: the tests were REJECTED for it and closed with the reviewer's own diff (`.handoff/m5/U4/review-0b/fix-tests.diff`); after that 18 of the new checks are red on 9ec45e31.
**Verdict.** Each part of a fix gets a variant of its own in which only that part is the old text. "Red on the old engine" proves the sum. Law 4.
**Source.** `.handoff/m5/U4/NEXT-U4.md`, Unit U4a.
**Reopen only if:** (a rule, nothing to reopen).

### C37. Two holes in the oracle of the first mpmc() tiers

**Trap.** Tiers M11 to M13 had a table of broken engines, all red, and the reviewer's own faults still got through. (1) A bound with one side: "at most" was checked and "at least" was not, so an engine that does less passes. (2) A check that threw inside a callback which the engine calls: terminate() swallowed the throw, as it must, and the check was lost.
**Evidence.** 2026-12-24, review of wave 10 lane T5, rejected in round 1 for these and two more: 43 own faults, 33 caught by the tiers, the other 10 red in the unit tests.
**Verdict.** Closed in 8d59311: bounds have two sides, and a throw inside such a callback is kept and comes out of the harness after the call. An oracle must not report through the code under test.
**Source.** `.handoff/m5/U5/NEXT-U5a.md`; `.handoff/m5/U5/LIB-API.md`.
**Reopen only if:** a check in those tiers throws from a callback of the engine and is not kept.

### C38. A row whose expected order was the only one possible

**Trap.** The row `taken back` of tier M12 says that jobs taken back from a dead generation come first, in their old order. In its first form the scene had one possible order, so no engine could fail it.
**Evidence.** 2026-12-25, review round 2 of lane T5: the variant `takenLast` passed. With three jobs in slots 2, 3, 0 it is red: "ring, re-issued [[1,2,3,4],1], not [[2,3,4,1],1]" (`.handoff/m5/U5/work/r3/out/mut-takenLast.log`).
**Left.** Ring order still equals ticket order there, so an engine that sorts them by ticket passes M11 to M13 and the unit tests. It breaks first in, first out only; no job is lost.
**Verdict.** For a rule about order, first write down the wrong order that the scene allows, then the row. Law 4.
**Source.** `.handoff/m5/U5/NEXT-U5a.md`, Open items.
**Reopen only if:** a row about order has no variant that gives another order.

### C39. A broken variant called harmless, until a search and a blocked handler found its order

**Trap.** `unwatchKeepsDebt` (unwatch() does not pass a wake on) was called harmless by reading: at rest the wake is always paid. 6,902,272 random orders agreed. The argument had left out one moment: a wake is also owed while a handler runs a job for the second time.
**Evidence.** 2026-12-24, wave 10 lane T5, engine 9ec45e31: with a handler that keeps its thread the variant leaves a job beside a sleeping worker in 3 of 3 runs on real threads, the engine in 0 of 3 (`.handoff/m5/U5/work/EQ/RESULT.md`). The same scene without unwatch() showed a delay in the engine itself: F43, now B45.
**Verdict.** "Harmless" is a claim and needs the list of moments it covers. The search had no handler that blocks, and a search says nothing of what it cannot build. `payNoBump` was called equivalent, by reading and by 6,919,424 orders: a search, not a proof. Laws 2 and 5. Both variants went with the code that they broke (5c78904, B49).
**Source.** `.handoff/m5/U5/work/EQ/RESULT.md`; `test/torture/mq-script.mjs`.
**Reopen only if:** (a rule, nothing to reopen).

### C40. mpmc(): two controls that fire too rarely on real threads

**Trap.** `markFirst` (a ticket claimed again keeps its mark on the old memory) and `unwatchKeeps` (unwatch() keeps the jobs that have not started) can pass a soak on real threads. mpmc() came with 1.7.0.
**Evidence.** 2026-12-22, prototype probes on real threads, M4 Pro, Node v26.8.2, one JSON line a run (`.handoff/m5/probes/threads.txt`): `markFirst` left a slot held in 1 of 2 runs (by the spec, a later death heals it); `unwatchKeeps` was red in 0 of 2 runs (4,000 settled, 0 missing, 3 unwatch() calls each). The later runs in `threads-f2.txt` do not hold `unwatchKeeps`.
**Verdict.** Each is held by one scripted order, not by a rate. By reading `test/`, not run for this entry: `markFirst` by check `a2SameTicket` in `test/mpmc-recovery.test.js`, check `secondGen` in `test/mpmc-worker.test.js` and row "mark moves" of torture tier M12 (`test/torture/mq-script.mjs`); `unwatchKeeps` by check `a2Unwatch` in `test/mpmc-fallback.test.js`, its row in `test/mpmc-fallback-mutants.test.js`.
**Source.** `.handoff/m5/SPEC.md`, GATE RULES.
**Reopen only if:** one of these checks passes its variant.

### C41. A window that does not prove which branch it ran

**Trap.** Tier M15 (allocation of `mpmc()`) has a window in which every job ends later, by done(). In its first form nothing in the window said so: with that branch swapped for the plain one, all readings stayed good.
**Evidence.** 2026-12-25, review round 1 of M15, blinded row `r-asyncissync`: "async" passes on all 5 isolates while it runs the sync op (`.handoff/m5/U5/T6/review/M15-out/logs/blind.log`).
**Verdict.** Closed in 73fa709: each worker counts its done() calls, 51,000 before the result and 51,000 after it in the async window and none in the others, and the GC rows count that each op took its branch. A gate that reads "nothing happened" needs a count of what did happen. Laws 4 and 5.
**Source.** `test/torture/mq-alloc.mjs`, header "Pins"; `.handoff/m5/U5/NEXT-U5b.md`.
**Reopen only if:** the async window passes without a done().

### C42. A test's ledger that is fed by the engine's own message moves with the fault

**Trap.** Tier M14 keeps a ledger of jobs, ends and places and compares the queue with it after every event. Its count of the places in use went down when the worker's `done` message arrived. An engine that sends `done` too early moves the ledger as well, and both agree.
**Evidence.** 2026-12-25, review round 1 of M14: the variant `asyncDoneAtOnce` (a job that goes on after onJob frees its place at once) passed the tier; tier MF and four unit tests were red (`.handoff/m5/U5/T6/review/M14-out/mut1.log`, `surv.log`).
**Verdict.** Closed in 73fa709: the worker counts its own open jobs and says when it has more than places. For each word that a verdict reads, ask who writes it. Laws 4 and 5.
**Left.** Three edits of mode "transfer" pass MF and the unit tests: `doneSaysOne` (two places are freed, the message says one), `oneEndDies` (only the first end of a lost handle counts for maxReissues), `passFlushOnlyWatching` (an end that does not watch does not try an owed `back` again by itself). M14 passes the last two. On `doneSaysOne` it stops with "source drifted" (the edit is in the text of one of its anchors); by its header no `done` for more than one place comes there, so its rows would not see it. CLOSED in 5dfa7a6: test/mpmc-fallback.test.js has a check for each, and test/mpmc-fallback-mutants.test.js a variant that must be red (`doneSaysOne`, `twoEndsDie`, `passFlushOnlyWatching`).
**Source.** `.handoff/m5/U5/NEXT-U5b.md`, Open items; the edits in `.handoff/m5/U5/T6/review/M14-out/`.
**Reopen only if:** a verdict of M14 rests on a word that only the engine writes.

### C43. A control that was red only when the timing helped

**Trap.** The control `asyncDoneAtOnce` of tier M14 first ran in the plain load. There the fault shows only when a worker gets a further job while the earlier ones still run, and the event loop decides that.
**Evidence.** 2026-12-25, wave 10 lane T6, 28 runs: red each time, but after anything from 3 to 155 of 300 settled jobs (`.handoff/m5/U5/T6/work/M14/runs2/`). In a load of its own, `C_SLOW` in `test/torture/mq-fallback.mjs`, 31 runs: after 0 to 5 (`runs3/`).
**Verdict.** A control that is red in every run so far can still be red by luck. How far the run got before it was red shows it: a wide spread is timing. Law 4; compare C40.
**Source.** `.handoff/m5/U5/NEXT-U5b.md`, LEDGER candidates.
**Reopen only if:** (a rule, nothing to reopen).

### C44. The proof of a jam needs two words of the memory, not one

**Trap.** C5-r runs a build whose claim is racy on purpose. Now and then it jams the ring before a job runs twice, and such a run may be counted as "retired" only with proof in memory. "The cell at DEQ is not published" looks like that proof, but a ring that is simply drained shows the same: its next cell is not published either.
**Evidence.** By reading, and held by canned reports of the self-check: DEQ 98, ENQ 100, seq 102 is "stuck"; DEQ 100, ENQ 100, seq 100 and 102 are INVALID, and so is a published cell at DEQ (`test/torture/mq-firing.mjs`). A host that stopped the workers, a lost wake and a job claimed and never run, 4 runs of each on real threads, 2026-12-25: INVALID.
**Verdict.** The proof is both: DEQ is not ENQ, and the seq of the cell at DEQ is not DEQ + 1. It is read after the threads have ended. For a proof by state, list the healthy states that look the same.
**A second state, "late".** 2026-12-27, wave 10 lane C5. The first hosted run gave 6 INVALID rows in 200 mutant runs, and the job was red. Two workers claim one ticket, and the second one goes on after main has used the slot and the cell again: it gives the cell back with an old seq, and it runs the ticket once more with what lies in the slot by then (D56). Counted as retired only with proof, on the mutant only; 5cb9dc5.
**Why the local runs had called it rare.** One process at a time on 12 cores: 0 of 2,100 runs at 4 workers x capacity 4, 1 of 2,500 at 8 x 2. With 6 to 12 processes at once: 55 of 1,840. Run a control that depends on timing also with several processes at once, before a hosted runner does it.
**Source.** `.handoff/m5/U6/NEXT-BR.md`, unit B and item 7; `.handoff/m5/C5/NEXT-C5.md`; decisions/0003 T-06.
**Reopen only if:** the correct build leaves such a state.

### C45. A scene for a duplicate ticket that never claimed the duplicate

**Trap.** Checks of done() with one ticket held twice need a worker that has claimed both. With fewer places than jobs the second claim never happens, and the check passes on any engine.
**Evidence.** By the hand-back of wave 10 lane U4c, 2026-12-25: the scene had 3 places and needs 4. No log of it was found, and the tests are parked, not reviewed.
**Verdict.** A scene first shows that it is set up (here: how many jobs are held), then judges. Same class as C25 and C41.
**Source.** `.handoff/m5/U4c/NEXT-U4c.md`, "For other lanes".
**Reopen only if:** (a rule, nothing to reopen).

### C46. A probe that cut only one of the two modes, and was green

**Trap.** The probe that cuts every call of the engine once had to cover both modes of `mpmc()`. For a while it never cut in one of them, and its result, 0 red, looked the same.
**Evidence.** By the hand-back of wave 10 lane U4d, 2026-12-26; no log of it was found.
**Verdict.** A sweep prints how many points it cut, per mode and per function, and has a floor for each. Same class as C41 and C45. Laws 4 and 5.
**Source.** `.handoff/m5/U4d/NEXT-U4d.md`, "For other lanes".
**Reopen only if:** (a rule, nothing to reopen).

### C47. New checks that all used one place per worker

**Trap.** The checks of B45's fix all built their ends with `inflight` 1. A variant that passes the wake on only when every place is full, `else if (nheld === inflight) pay();`, stayed green. At `inflight` 2 it leaves a job beside a sleeping worker.
**Evidence.** 2026-12-26, review round 1 of wave 10 lane U4e, unit b (`.handoff/m5/U4e/BRIEF-6-testfix-b.md`, item 1). Closed in 345f313: the check runs with 1 and 2 places. Both went with the hand-over in 5c78904 (B49); row a of `test/mpmc-wake.test.js` runs at 1 and 2 places.
**Verdict.** A check of a rule with a bound runs at the smallest value and at one above it: at 1, "full" and "holds a job" are the same state. Law 4.
**Source.** `.handoff/m5/U4e/NEXT-U4e.md`; `test/mpmc-worker.test.js`.
**Reopen only if:** (a rule, nothing to reopen).

### C48. A comparison whose expected value came from the other side

**Trap.** The replay (test/tools/mq-replay.mjs) walks the fallback's model beside the real ends. What it expected of one step, "threw in the call", was set from what the engine had just done. So an engine that ran a job inside the message that brings it, and not in a pass, agreed with the model.
**Evidence.** 2026-12-26, review round 1 of wave 10 lane D13, unit b, the reviewer's own mutants, 57 engines and 9 models (`.handoff/m5/U7/NEXT-D13.md`). Closed in c3fc547 with a control of its own.
**Verdict.** In a comparison of two sides neither may write the other's expected value. Same question as in C42: who writes each word that the verdict reads? Law 4.
**Source.** `.handoff/m5/U7/NEXT-D13.md`; `test/tools/mq-replay.mjs`.
**Reopen only if:** (a rule, nothing to reopen).

### C49. A rig that wrote errors down, and no row that read them

**Trap.** The rig of test/mpmc-edges.test.js caught thrown errors and unhandled rejections in lists. A row that did not look at them passed, whatever was in them. In a real Node thread such a rejection ends the worker.
**Evidence.** 2026-12-26, wave 10 lane DQ2. Review round 1: an engine that raised one unhandled rejection at each turn stayed green (`.handoff/m5/U8/review-b/mutants.md`, S11). The repair had one "looked at" flag for both lists, so a look at one hid the other; round 2 found that. Closed in 07320cb.
**Verdict.** The rig fails a row at its end for every error that the row did not read, counted per list. Errors in the clean-up after that check are still not seen. Law 4.
**Source.** `.handoff/m5/U8/NEXT-DQ.md`; `test/mpmc-edges.test.js`.
**Reopen only if:** (a rule, nothing to reopen).

### C50. Handlers for stray errors that also took the failure of the file to load

**Trap.** test/mailbox-wrap.test.js set its `unhandledRejection` and `uncaughtException` handlers at the top, before it imported the engine. With an engine that throws on import the import failed, the handlers took the error, and node:test reported the file as passed: rc 0, "1 test", and none of its 46 tests had run.
**Evidence.** 2026-12-30, qa of wave 11 lane Z11, on a copy. Then three texts of the file on Node 22.23.4, 24.22.1 and 26.8.2, one run each, the same on all three (`.handoff/lanes-w11/Z11/t1/p1/table.txt`). With an engine that does not parse, throws, or has no makeMailbox: the old text rc 0, the new one rc 1. Handlers moved only to just after the imports still gave rc 0 when a later line of the file threw before the first test. In the last place, before the last test, that is red too, and a stray rejection, exception and timer error in the first test are still found.
**Verdict.** Set such handlers after the last line that can throw while the file loads. Nothing then passes unseen if the file awaits nothing after its imports: an error that Node reports during them ends the file, red (`.handoff/lanes-w11/Z11/t1/review/r2/table.txt`, imp-micro and slow-*). A pass count is read together with the number of tests. Laws 4 and 5; see C49, and C32 for the same fault in a consumer's suite.
**Source.** `.handoff/lanes-w11/Z11/t1/probe.sh`; `test/mailbox-wrap.test.js`.
**Reopen only if:** (a rule, nothing to reopen).

---

## D. Measurement and harness traps

False sharing and 128-byte lines: A6. Byte size is not time: A10.

### D1. The retention gate does not see transient allocation

**Trap.** The 8 B/op gate measures what SURVIVES a GC. A box or an object per op passes it.
**Evidence.** 2026-12-12 23:59, host PRELIMINARY (load1 8.16), one run, 8M ops: clean i32 and f64
0 scavenges, a boxed double per op 122, an object per op 305, and the gate read 0.00 B/op "pass"
for all four. In the audit's repro a 40 B/op object read 0.27, "pass". The first version of the
probe read 122 scavenges for the CLEAN lanes too: its own callback summed into a number that outgrew
int32 and was boxed on every record. Making that sum `| 0` was the only change to the clean op, and
it read 0. So the probe needs a clean lane that reads 0 before its other rows mean anything.
**Verdict.** Say "retains" or "0 GC events", never "allocates 0", on this gate's word. The limit was
already in 0003 T-04, yet the tooling batch declined `alloc-per-op` because "the torture GATE
already covers it": it does not. F-07 is CLOSED by tier M9 (a24d22d, 2026-12-13): 4,000,000 ops on
each of 7 branches, in main and one worker, 0 GC events; one boxed double per op gives 30 to 61 minor
GCs and still passes the retention gate. M9 does not cover the fallback, a notify that wakes a real
waiter, seal / kill, or widths other than 4.
**Source.** `AV/findings/batch2.out`, `batch.out`, `alloc.mjs`; `decisions/0003` T-04;
`.handoff/TOOLING-lite-utils.md`; `AV/resources/RESULT.md` A-07.
**Reopen only if:** a lane fails on one boxed double per op and reads clean on the shipped body in
repeated runs.

### D2. Throughput is never quoted as a tight range

**Trap.** Frames/s moves with the machine. Any narrow published range is breached by a later run.
**Evidence.** About 30 runs on 2026-08-09: ring ~4.5M-5.4M frames/s, shared ~7.1M-8.3M, ratio
~1.34x-2.1x. Retention held in every run (ring ~0, shared ~0.2-0.3 B/frame). Before that the README
carried numbers the gate never printed (556K and 758K frames/s); the CHANGELOG calls them
"overstated by roughly 8x", but they are about 8x BELOW the later runs. Across hosts the queue's
lead over postMessage moved from 7.5-9x to about 3.2x.
**Update 2026-12-22 (wave 9, lane D2).** The kept gate logs of 2026-12-12 to 2026-12-22 (some 40 readings, one Apple M4 Pro, load not controlled, several builds) read 1.17x to 1.69x, a few of them
below 1.3x: "typically ~1.3-2.1x", the wording until then, was itself breached. The logs of August were not kept.
**Update 2026-12-27 (wave 10 lane Z10).** 27 readings on a busy machine (12 of 1.6.1, 15 of 1.7.0; load average 8 to 10) read 0.97x to 1.70x, 5 of them below 1.2x (`.handoff/lanes-w10/Z10/m1/`, `ab1/`).
**Verdict.** Retention is the claim, as "under 8 B/frame", with a reading only beside its build and date. Throughput is worded "several million frames/s", "usually faster than the ring",
reported, with the runs it comes from; "re-run it yourself".
**Source.** 816d7e2, `CHANGELOG.md` [1.3.4] W-01; auto-memory note
`gate-throughput-is-not-a-tight-range` (private); `RESEARCH.md` 7.2; `ROADMAP.md` "Gates".
**Reopen only if:** a STATISTICAL gate exists (interleaved A/B, K rounds, control, host verdict).

### D3. suite-run says SAME about code its driver never ran

**Trap.** The staged driver keeps ARMED at 0, so push()'s notify branch never executes. Deopt,
shape and inlining verdicts are silent about it.
**Evidence.** By reading the driver, stated with the 1eb1be8 shakedown (2026-12-12): push SAME in
all four tools, drain DIFF only in bytecode length, 272 -> 273. The verdict is true and covers the
unarmed path only.
**Verdict.** Name the branches the driver skips beside every SAME. REPORTED, never a gate. Changes
to ARMED need unit test `B3-L A3` and the M3 conformance step.
**Source.** `.handoff/HISTORY.md` 2026-12-13 "Stage reached"; commit 1eb1be8; `ROADMAP.md`
"Gates".
**Reopen only if:** the driver runs an armed round and still reads SAME on an identical pair.

### D4. poly.mjs: a probe whose sink nobody reads

**Trap.** The probe behind "an i32 lane is ~10% slower beside an f64 lane" sums into `s` and never
reads it, so the compiler may drop that work. It has no A/A copy and no slow control.
**Evidence.** 2026-12-12, host QUIET, 3 process pairs: 31.49 / 31.41 / 31.53 against 28.54 / 29.79 /
27.59 ns per record. Found by reading; what the dead sink does to the number was not measured.
**Verdict.** Treat the 10% as a lead only. The later measurement with controls is A5.
**Source.** `.handoff/probe-cacheline-2026-12-12/poly.mjs`, `out.txt`;
`.handoff/lanes-w2/LANES.md` lane B item 4.
**Reopen only if:** the sink is printed and an A/A pair and a slow control are in the same run.

### D5. A finite waitAsync timeout stalls Node later, even when every wait was woken

**Trap.** Waits that were already notified still cost their timer at the deadline.
**Evidence.** 2026-12-13, host QUIET. 40,000 woken waits with a 1000 ms timeout froze main for
450.7 / 456.3 / 448.1 ms (3 runs) and 421.6 [402.7..440.5] (K = 5). No timeout, or Infinity: longest
gap 1.6-2.0 ms. Growth is about quadratic (10k 48.8 ms, 80k 1704.4 ms). Chromium 156: not seen (one
run, hidden tab). It matches the Q4 cell that went NOT VALID (sleep share 80.8%), but that harness
was never re-run without its timeout.
**Verdict.** Pass no timeout. Word it as a Node finding, not a platform one.
**Source.** `AV/laneb/RESULT.md` L-01, L-02, L-06, L-07; `.handoff/b3l/q4/RESULT.md` "Limits".
**Reopen only if:** Node's timer removal changes and 40,000 waits show no gap at the deadline.

### D6. The M4 retention flake: the lanes were never the survivors

**Trap.** "2 of 2048 tracked objects survived gc" reads like a lane leak. The first diagnosis
(2026-10-20) blamed a worker that errored earlier in the process.
**Evidence.** 2026-12-12, host PRELIMINARY, 20 processes in parallel: today's code failed 29 of 200,
15 of 100 WITHOUT an earlier error and 14 of 100 with one. Every survivor is a `pt` / `ct` pair
(the test's own transports) from scattered cycles, never a producer or consumer. Run one at a
time: 30 of 30 pass. One more `await settle()`: 0 of 200. Yield first: 1 of 200.
**Verdict.** Symptom confirmed; the audit's cause is refuted, and the errored-worker cause does not
fit the 15 clean failures. True cause unknown.
**Update 2026-12-13.** Fixed by count in the B4 torture unit: three settles, in the lane and in its
pinned control. 20 processes in parallel, builds interleaved: two settles failed 24 of 200, three
0 of 200, which only says the rate is below about 1.5 percent.
**Again, 2026-12-13.** The count was fixed in one place only. Six tests in test/mailbox.test.js still settle
twice, and "B3-L A4 retention" went red once on a hosted macOS runner (3 cores), 1 object left. Same script
here, one at a time beside 12 busy processes: 6 of 200 kept 1 object after two settles, 0 of 200 after
three; idle 0 of 200 after one. The object goes by itself: late collection, not a leak.
**Closed again, 2026-12-14 (W3E-G).** One shared count of three, `settleAll()` in test/torture/harness.mjs, for the
six tests, M4, MP part (e) and frame-tear A4. Old and new text interleaved beside 12 busy processes: 39 of 200
runs failed with two settles, 0 of 200 with three. The survivors looked at (PR-1b, 4 runs) were the
test's transports and messages. T7 keeps two settles: it untracks by hand.
**Source.** `AV/VERDICTS.md` F-08; `AV/findings/batch2.out`, `flake2-*.txt`; `.handoff/research/ci-red-2026-12-13/`;
`.handoff/lanes-w3e/G/evidence/1a/`;
`.handoff/HISTORY.md` "M3 B2 burst" (the older, narrower claim: cycles 502-503, clean order 0 of
25); `.handoff/lanes-w2/LANES.md` lane C.
**Reopen only if:** a producer or consumer is ever among the survivors: that is a leak, not this.

### D7. Worker.js piped to a child through spawnSync `input` hangs once it is over 64 KiB

**Found.** 2026-12-13. Test helpers (two on ba40d8d, a third in B3b-1's draft) piped the Worker.js
text into a child's stdin. With the text above 65,536 bytes a child sometimes hung until its 60 s
timeout, so the suite would have turned flaky with B3b-1.
**Evidence.** One run, 2026-12-13, node v26.8.2, M4 Pro, macOS, host PRELIMINARY, 12 tries per cell,
2.5 s limit: old engine 64,939 B 0 hung; old engine padded to 68,092 B 1 hung; new engine 68,092 B 1
hung; new engine with comments stripped, 44,534 B, 0; both 68,092 B texts given as a file 0 and 0.
Before the fix, each of five runs of test/mailbox.test.js on a 66,148 B build had at least one 60 s
hang (host QUIET).
**Verdict.** A harness fault, not the engine: the old engine hangs too. The helpers now pass a temp
file as stdin (spawnText). The mechanism inside node was not found.
**Source.** `.handoff/lanes-w2/A/evidence/pipe/`; `.handoff/lanes-w2/A/h/run-*.log`.
**Update, 2026-12-25 (wave 10 lane U4).** It came back in new tests. 60 tries a cell, 6 cells a version: piped 1 of 360 hung on Node v24.15.0 and 1 of 360 on v26.8.2, from a file 0 of 720 (`.handoff/m5/U4/review-2/pipe.txt`). Mended in the two mpmc files of that unit; the one left in `test/mpmc-worker.test.js` was mended in 2f1f4f2.
**Reopen only if:** a child hangs with file stdin.

### D8. A window check that only counts turns a bug into a timeout

**Trap.** The first M8 tier counted broken windows and read the count at the end.
**Evidence.** 2026-12-13, engine mutant `credit = cap`: the lane stopped making progress, so the
tier failed only at its 30 s limit, with a message about progress. Throwing at the end of the first
broken burst fails in 33 ms and names the broken rule.
**Verdict.** A per-operation rule is checked per operation and is fatal within the same burst.
**Source.** `.handoff/lanes-w3/C/evidence/coder-mutants.log`, `window-count-only.log`.
**Reopen only if:** a tier needs the count of all breaks, not the first.

### D9. One short retention reading, and the two wrong cures

**Trap.** `measureOps` over 10,000 ops can read 27 to 45 B/op with nothing retained: one 256 KB page
that V8 adds between the two GCs is 26 B/op.
**Evidence.** 2026-12-13, host PRELIMINARY. Lowest of 3 readings: the control that retains on purpose
read as low as 9 B/op. Middle of 5: a `Set.add` per push passed 13 of 20 runs, because a Set
allocates only when it grows. One reading of 100,000 ops caught it 20 of 20, with 0 false fails in
150 loaded runs.
**Verdict.** Make the window longer; do not vote over short ones. The control must grow the way real
leaks do: a Set, not only a linked list. A leak under 8 B/op on average still passes.
**Update, 2026-12-14.** The second reading of D11's rule is not a vote: it follows only a window that gave no number.
**Source.** `.handoff/lanes-w3b/C/evidence/m9-residue.log`, `m9-min-of-3-rejected.log`,
`m9-fix1-mutants.log`; `.handoff/lanes-w3b/C/rvw-m9/b1.log` to `b3.log`.
**Reopen only if:** a Set entry per op passes, or a clean run reads over 8 B/op.

### D10. A sleeping Mac reads as a 30 s timeout

**Trap.** 11 of 60 loaded M9 runs failed at their 30 s limit, and T3 timeouts were first put down to
load.
**Evidence.** `pmset -g log`, 2026-12-13: maintenance sleeps from 07:47 to 08:34, one of 688 s. Awake,
60 of 60 passed.
**Verdict.** Long batches run under `caffeinate -i`; read that log before blaming load.
**By reading, 2026-12-15:** a run that is suspended for 30 s (SIGSTOP, a debugger) reads the same way in until() and
blockOn(), which compare wall-clock times. Left as it is. That log does not show it: ask whether the run was
stopped.
**Source.** `.handoff/lanes-w3b/C/evidence/m9-fix1-clean-host-slept.log`, `m9-fix1-clean.log`.
**Reopen only if:** a 30 s fail shows up with no sleep in that log, and the run was not suspended.

### D11. A version range on a dev tool changes the gate

**Trap.** `"^1.11.0"` with no lockfile: a fresh install takes lite-gc-profiler 1.16.0, while every local
run had used 1.15.0.
**Evidence.** 2026-12-13, HEAD 7f7ba19, host PRELIMINARY (load1 39.94), 5 torture runs per arm. 1.15.0:
9 of 10 ok over two lite-leak versions, the one fail is F6. 1.16.0: 0 of 5 (T3's gate "inconclusive"),
and with 100,000-op windows 1 of 5 (M9, bytesPerOp null). 1.16.0 gives no number for a window in which
the heap shrank.
**Verdict.** Dev tools are pinned exactly in package.json. Moving to 1.16.0 is its own unit, with the
controls shown failing; "inconclusive" is never counted as a pass.
**Moved to 1.16.0, 2026-12-14 (W3E-G),** with one rule, `retention()` in test/torture/harness.mjs: read again only after
a window that ended below its start, at most 2 more times, never after a pass or a fail; still no number is a
fail. One host, PRELIMINARY: 20 of 20 full torture runs green, 7 readings repeated, none twice; the old gates
on 1.16.0 were red in 2 of 5.
**What it cannot see.** A shrink that leaves the reading at 0 or more is subtracted. With 295 KB freed inside the
window (the largest seen) a planted leak of 10 B/op passed 5 of 5, one of 11.5 failed 5 of 5.
**A false red** can come from three shrunk windows in a row: never in 75 natural repeats, but 2 of 5 clean T6
cases did it after a forced first shrink. A red with n=3 in T6 or M9: look here first.
**Hosted, 2026-12-14** (ci 49230746533 on 723a789, one run per job, all green). A reading was repeated in 3 of the 8
torture jobs: ubuntu Node 22, T6 shared n=2; macOS Node 22, T6 shared n=2 and M9 "GC box under L9's gate" n=2/3 (two
windows; the second needed n=3); macOS Node 26.8.2, M9 "L9 push/drain" n=2 on its first window. The n=3 is the last
reading the rule allows: one more shrunk window in that row is a false red. So "none twice" and "never in 75 natural
repeats" above speak of the M4 Pro only; on hosted macOS Node 22 a row reached n=3 in its first run. A hosted red with
n=3 there: this risk first, then the engine.
**Hosted, 2026-12-15** (ci 49448946576 on ac52340): it happened, macOS Node 22, M9 "L9 slab push/drain", isolate 2, n=3;
see C18.
**Cause found, 2026-12-15 (wave 6 lane T).** The shrink comes with the JIT, not from the op. On Node 24 and 26 it is mostly
V8's own compiled code: code or trusted space fell in 42 of the 50 readings below. On Node 22 it fell in 3 of 24; in the
other 21 old space fell. Readings with no number, clean readings only, Linux arm64 VM, 3 cores, Node 22 / 24 / 26.8.2: 24 of
684, 27 of 687 and 23 of 683 with the JIT (30 runs each), 0 of 1,175 each without it (47 runs each; their 611 control
readings had none either). Hosted, 5 ci runs with the JIT, controls included: 14 of 186 on macOS Node 22, 0 to 8 of 175 to
183 in each of the other 7 jobs. So every retention() reading is now taken in a child process with --no-opt --no-maglev
--no-sparkplug, and retention() refuses to read without them. The rule above stays. 0 of 1,175 supports a rate under about
0.3 % per version, not "never". With no shrink, clean readings are at most 0.01 B/op (VM and M4 Pro), so "What it cannot
see" and "A false red" above are history; what optimized code keeps is not seen now. Not yet run on hosted: an n > 1 there
is a new finding.
**Source.** `.handoff/lanes-w6/T/RESULT-why.md`, `.handoff/lanes-w6/T/evidence/`; `.handoff/lanes-w3c/CI/versions.sh`,
`versions.out`; `.handoff/lanes-w3e/G/evidence/2/`, `evidence/rvw2/`; hosted:
`.handoff/research/ci-2026-12-14/ci-readings.txt`, `.handoff/lanes-w5/N/evidence/ci-49230746533.log`.
**2026-12-20.** A fifth pinned dev tool: playwright-core 1.62.1 (core has no dependencies of its own). Its version also names the browser builds, so moving it changes what the browser job tests.
**Reopen only if:** a lockfile is committed, or the rule needs a fourth reading.

### D12. A control the engine stops in time reads as a broken run

**Trap.** C1-r puts two writers on one lane. The first hosted nightly runs went red on macOS: 9, then 6 of 100
INVALID (exit 2); Linux 0. The correct build never fired: 0 of 100 in each of the 4 sets.
**Evidence.** 2026-12-13, 9ce3052, M4 Pro, node v26.8.2, N = 100 per cell. Idle: 0 INVALID. Beside 12 busy
processes: 2, beside 30: 1. All three are the mutant, both writers stopped with code 4 (RETIRED) after 359 to
4,688 records, 0 missing, 0 dup. The hosted rows themselves were not read: the log gives no reason.
**Verdict.** Not an engine fault: push() saw a TAIL it cannot trust and retired the lane before a record was
lost. decisions/0003 had it "possible by reading, not seen so far". The mutant needs an outcome of its own for
it, and an INVALID row must print its reason; on the correct build it stays red.
**Fixed, 2026-12-14 (W3E-G).** The outcome "retired": C1-r mutant only, a writer stopped by code 4, nothing lost, doubled
or torn. Exit 0, not a fire, blocks DETERMINISTIC. Shown with a forced retirement (N = 100: fired 99, retired
1, exit 0; on the correct build exit 2). Not shown then: one that came by itself, and a hosted run (both since, below).
**Hosted, 2026-12-14** (nightly 49230761520 on 723a789, one run per job, 4 of 4 jobs green, N = 100 per cell). C1-r macOS: mutant fired
87, retired 13, correct fired 0, INVALID 0 (REPORTED). C1-r Linux and C2-r on both: fired 100, retired 0, correct fired
0, INVALID 0. So 13 of 100 hosted macOS rows came out "retired" by themselves, none INVALID: the open point is closed.
It supports the cause found above for the earlier 9 and 6; those rows were never read and stay unread.
**Hosted, 2026-12-15** (nightly 49449006844 on ac52340, N = 100 per cell). C1-r Linux fired 99, retired 1 (the first seen
there), macOS fired 88, retired 12; C2-r 100 on both; correct build 0 of 100 in all four, INVALID 0.
**Source.** `.handoff/research/ci-red-2026-12-13/c1r-*.jsonl`, `run.log`; hosted:
`.handoff/research/ci-2026-12-14/nightly-summary.txt`, `RESULT.md`, `.handoff/lanes-w6/S/ci/nightly-49449006844.log`.
**Reopen only if:** the correct build retires, or an INVALID row has another reason.

### D13. A suspended async frame keeps the last loop variable alive (Node 22; Node 26 too, see the update)

**Trap.** A retention gate that awaits in a loop read 1 object alive: the last payload.
**Evidence.** 2026-12-14, 4 of 4 runs on Node v22.23.5, Linux arm64; Node 24 and 26 read 0. A loop that never
calls the engine gives the same 1.
**Verdict.** A harness trap, not a leak. Build the payload in a function of its own and await that. Never raise the
limit to 1: that hides a real one.
**Source.** `.handoff/lanes-w3e/F/rvw1/` probe13, `probe22*`; test A13.
**Update, 2026-12-15 (wave 4 lane J): not Node 22 only.** In M7's cycle loop `const c = await retainCycle(...)` kept the
last cycle's consumer alive on Node v26.8.2: lane J reports the pinned control read 4 where 2 were pinned. No run log of
that reading was kept; the number is lane J's report (`.handoff/lanes-w4/J/DRAFTS.md`). The cure is the one above: no
cycle returns anything, the pin is kept inside the cycle. After it the pinned control reads size=2 of 192 tracked in 10
of 10 runs (`.handoff/lanes-w4/J/evidence/m7-alone-10.log`, 8 runs host QUIET, 2 PRELIMINARY, Node v26.8.2). So the title's "on Node 22" is
too narrow (renamed in wave 5): treat any awaited loop variable as possibly alive. Since wave 6 the pinned control keeps
both lanes and reads 3 of 256.
**Reopen only if:** the payload has its own function and one still stays alive.

### D14. A WeakRef probe that keeps its own target alive

**Trap.** To name the survivors, a probe read deref() after each settle. Every object was alive in every run.
**Evidence.** 2026-12-14, 300 of 300 runs: 1,792 of 1,792 alive after six settles, where the test itself reads 0.
`new WeakRef(o)` and `deref()` keep the target until the current job ends, and settle() calls gc() inside that job.
**Verdict.** The runs are void. Count with a FinalizationRegistry, or leave a macrotask before the next gc().
**Source.** `.handoff/lanes-w3e/G/evidence/1a/tags/`.
**Reopen only if:** never; it is language semantics (KeepDuringJob).

### D15. Tracking an object the engine does not hold

**Trap.** tracker.size() on the consumer object read 0 with 256 lanes asleep.
**Evidence.** 2026-12-14, B5b prototype: tracking each lane's onRecord function read 256 for the control that keeps
them, and 0 for the four clean ends.
**Verdict.** Track what the engine holds. A control that keeps the lanes must read their number.
**Source.** `.handoff/b5/port3e/rb/out/a12b.txt`, `ret.txt`, `ret2.txt`.
**Reopen only if:** a new retention gate has no such control.

### D16. In torture M4 tracker.size() reads 0 on a leaking slab lane

**Trap.** Each cycle untracks its objects, so `tracker.size()` stays 0 even when the engine keeps the lane alive; only the WeakRef count sees it.
**Evidence.** 2026-12-15, Node 26.8.2, M4 Pro, one run each, PRELIMINARY: mutant keepProd 1,536 of 2,560 alive, keepSab 512 alive, size 0 on both
(`.handoff/lanes-w4/I/H2/logs/b1.log`); clean build alive=0; pinned control size=1.
**Verdict.** Judge M4 retention by the alive count (law 5). The gate does.
**Source.** `.handoff/lanes-w4/I/H2/logs/b1.log`.
**Reopen only if:** the gate stops reading the alive count.

### D17. A retention gate that tracks the SAB cannot see a retired producer

**Trap.** M7's retention tracks main's onRecord functions and both SABs. retire() drops the producer's SAB (723a789
Worker.js:797) and the lane holds no other object of the test's, so a retired producer that stays held leaves nothing
tracked behind.
**Evidence.** 2026-12-15, wave 4 lane J, review 1: engine mutant R2 (retireLanes keeps every retired producer on hold)
read size=0 collected=12288, and M7 passed. Test mutants T1 (pin p beside c: the pinned control still reads 2 of 192)
and T2 (track {} as the M2W SAB) passed too. The numbers are the reviewer's report: no run log was kept, and the review gives no host, Node version
or run count (no provenance in the source).
**Verdict.** Named as a limit in M7's header ("What M7 cannot see"). By reading, the same holds for unit B3b A4 (it
tracks SABs and onRecord functions). A producer control needs an object the producer keeps after retire: the offer it
posts (`meta`) is one candidate, untested. Laws 4 and 5; D15.
**Reopened and closed, 2026-12-15 (wave 6 lane T).** M7 now tracks the offer too, the object a producer keeps after
retire(). An engine whose retireLanes() keeps every retired producer fails M7 with 4096 of 16384 objects still held (M2W
offer 0, ...), and a control does the same in 64 cycles (64 of 256); one run, M4 Pro, Node v26.8.2. B3b A4 still has
this limit.
**Source.** `.handoff/lanes-w6/T/evidence/3-small/a3-live-retireLanes.txt`; `.handoff/lanes-w4/J/rvw1/REVIEW.md` blocker
1; `.handoff/lanes-w4/J/NEXT-J.md` Leftovers.
**Reopen only if:** retire() also drops the offer, or the offer is no longer one object per lane.

### D18. lite-leak counts a collected, never-untracked object as a leak

**Trap.** With no untrack (the B3b A4 shape), onLeak fires once for every tracked object that is collected, so "0
leaks" fails on a clean run. Lane J reports the first M7 run read leaks=12288 with size=0; no log of that run was kept.
By reading, lite-leak 1.8.1 `Leak.js` onCollect calls onLeak for every collected record it still holds.
**Evidence.** Under the rule below M7's retention read tracked=12288 size=0 collected=12288 findings=0 warnings=0 in 10
of 10 runs (`.handoff/lanes-w4/J/evidence/m7-alone-10.log`, 2026-12-15, M4 Pro, Node v26.8.2, 8 runs host QUIET, 2 PRELIMINARY).
**Verdict.** The rule is size 0 and collected (the onLeak count) === tracked, plus 0 findings and 0 warnings. Since wave 6
M7 tracks 4 objects per cycle, 16384.
**Source.** `test/torture/mailbox-respawn.mjs`; `.handoff/lanes-w4/J/evidence/m7-alone-10.log`, `.handoff/lanes-w4/J/DRAFTS.md`.
**Reopen only if:** lite-leak changes what onLeak reports.

### D19. A waiter count after dispose() is masked by the consumer's own bye

**Trap.** A dispose() that leaves its waiter asleep can pass "0 waiters after dispose()": the bye reaches the producer, whose
teardown notifies TAIL and wakes it.
**Evidence.** 2026-12-15, wave 6 lane P (B6b), M4 Pro, Node v26.8.2, one run each, host PRELIMINARY. Engine mutant settle()
without its notify: with the bye delivered M10 passes (t02), with the bye dropped it fails, "1 waiters" (e12).
**Verdict.** Drop (or hold) the bye before counting. Same trap in test "B5b A12" (control disposeNoSettle: at least 1 waiter
while the bye is queued, 0 once it arrived).
**Source.** `.handoff/lanes-w6/P/rvwA1/logs/mut.log` (t02, e12), `.handoff/lanes-w6/P/logs/A1/m10-extra.log`.
**Reopen only if:** the producer's teardown stops notifying.

### D20. The wake of the last push can deliver a record written raw after it

**Trap.** A test that writes a record and TAIL by hand, with no notify, must first let the consumer come to rest: the last
push()'s own notify can still be queued, and its pass then takes the raw record too.
**Evidence.** 2026-12-15, wave 6 lane P (M5 d3w), M4 Pro, Node v26.8.2. Without the rest: 20 of 20 runs green on an idle main
thread (host PRELIMINARY), 5 of 5 red ("delivered 8 != 7") with main kept busy. With it: 5 of 5 green under the same load.
**Verdict.** Count turns of the consumer's event loop, not ms. A notify, from either thread, was followed by the pass within
1 turn in 25,000 of 25,000 rounds per row, 5 rows (one run, host QUIET); the tests allow 64.
**Source.** `.handoff/lanes-w6/P/logs/A2/m5-mutants.log`, `m5-mutants2.log`; `.handoff/lanes-w6/P/logs/A1/t0-turns.log`.
**Reopen only if:** a host needs more than 16 turns (the probe's stop gate; the tests' 64 leave room above it).

### D21. A GC count is the bytes allocated over the size of new space

**Trap.** M9's GC lane counts scavenges in a window of 4,000,000 ops. One box per op is 64 MB, and new space can be that
large: then the window has no scavenge, the control goes blind, and "0 events" on a clean row proves nothing.
**Evidence.** 2026-12-15, wave 6 lane T, Linux arm64 VM, 3 cores, Node 24.23.0, 12 full runs per arm in turn. Earlier
tiers grow new space past 50 MB in every run (--trace-gc). With L9 moved to a child (D11) it was still 51 to 64 MB at
the lane in 3 of 12 runs: the box control read 0 on main and the tier went red. HEAD d54c70f: 0 of 12; there L9's forced
GCs ran on main first, and new space was at 1 MB.
**Verdict.** The lane runs in a child of its own with --max-semi-space-size=1 and the JIT on. With the pin the box reads 61
or 62 and the object 122 or 124, on main and the worker, in 96 of 96 runs on Node 22, 24 and 26.8.2. The box must read
41 or more (2 MB reads 30), so a lost pin fails by its reading too. Arm64 only: hosted x64 is still to be read.
**Source.** `.handoff/lanes-w6/T/RESULT-gclane.md`; `.handoff/lanes-w6/T/evidence/4-gclane/`, `5-a7/`, `6-r1fix/`.
**Reopen only if:** the box control reads another count with the pin on.

### D22. A fix that was tried only on the failing case

**Trap.** The prerelease audit tried most of its fixes on one probe engine: the cases that had failed now held, and so did
those meant to show a side effect. Four were still wrong or incomplete. Three broke a schedule that worked, one left a
second mode as broken as before, and no case of the audit covered either.
**Evidence.** 2026-12-15, main's cases M1 to M4, Node 22, 24 and 26, the same on each:

| Row | The fix | The case it was not tried on | Engine then | With the fix |
|---|---|---|---|---|
| V01 | undefined when `fn.length < 2` | M1: a logging handler beside one that gives a value | 7 | undefined |
| V02 | the producer listens for the hello | M2: mode "transfer", where nobody says hello | stuck | stuck |
| V22 | 0 as the last frame | M3: a consumer built after 10,000 frames | dropped <= 2 | dropped 10,001 |
| V04 | take an offer with a new token | M4: two channels of one size on a worker | reads its own | reads the other |

The audit itself called V22's form untried. A fifth, `instanceof ArrayBuffer` alone for V16, was caught by reading (B17).
**Verdict.** Before a proposed fix is planned: list what works today around it, and run the fix on that as well (law 7). V01
landed in another form (B15).
**Source.** `.handoff/audit-w6b/main/bodies/`, `results-1.tsv`, `results-2.tsv`; `.handoff/lanes-w6c/LANES.md`.
**Reopen only if:** never hand on a fix whose only run is the case that failed.

**Update 2026-12-20 (wave 8 lane C, 14a1aff).** Another fix of the audit was wrong: V18 "send `.buffer`". It was tried on the first frame only. The worker answers with a view, main sends that view back, and rounds 2 to 4 copy all 8,192 bytes
(`w8/C/docs/run1.log`; as a test: `w8/C/out/run5.log`). What was not listed around it: the loop the README itself describes ("send it back next frame").

### D23. A text match that every entry passes

**Trap.** The parity trace of the live build has one message more than the golden, the new hello. The first filter looked for the fc call with mode "transfer" by the word
`transfer` in the entry. Every entry of the log has a key `transfer`, so it removed another entry.
**Verdict.** Match the value (`"mode":"transfer"` in the call's data), and throw unless exactly one entry fits. The golden was not recut.
**Source.** `test/torture/parity-trace.mjs` dropTransferHello(); test U2-p (0 or 2 fits throw); `.handoff/lanes-w6c/U/u2/BRIEF-B3.md`.
**Reopen only if:** never filter a trace by a word without counting what it matched.

### D24. Gates written from the failing case read 0 for a fix that was not enough

**Trap.** The brief of lane F named two gates, overlap.mjs (24 cells) and q3.mjs (300 schedules), both written from the case that had failed. Every variant read 0 dead in them, also the one with the `catch` alone, and so they could not
say that the hello rule and the eviction were needed.
**Evidence.** 2026-12-16, Node v26.8.2: a fuzz of random schedules, 4 rows of 4,000, the consumer replaced inside the overlap in two of them, told them apart: dead in 16,000 schedules, `catch` alone 21; with the hello rule 1; with eviction 4;
hello and eviction with the old catch 1; all three rules 0 (`w7/F/PLANNER-BRIEF.md`, `w7/F/out/fuzz-*.txt`).
**Verdict.** Law 7 again (D22): before a fix is called enough, run it on random schedules it was not written from, with the end replaced and with it kept: without eviction the one dead schedule had its consumer kept (`w7/F/out/fuzz-catch-hello.txt`, row 1). Each rule of B27 has a mutant (C22).
**Source.** `w7/F/PLANNER-BRIEF.md`; `w7/F/probe/fuzz.mjs`.
**Reopen only if:** never accept a fix because the gates written from the failing case read 0.

### D25. What the consumer reads decides who wins a large-record bench

**Trap.** One cell, "full-size records flat out", can be won by either side: a lane is a pipeline, and the slower thread sets the rate. How much of a record the consumer reads
moves the limit from one thread to the other, and the same probe turned the rows around.
**Evidence.** 2026-12-16, host PRELIMINARY, probes of 3 to 5 rounds (never results), Node, cell S64-16K-full, pm-clone against the mailbox (mb-shared), the two directions mw / wm as review 2 gives them. Payload not written (as built): 0.69 / 0.71.
Written in full, 1 word of 16 read: 1.87 / 1.53. Written and read in full: 0.81 / 0.74. Firefox 153, S64-16K-full, pm-batch: 1.89 / 2.21 with 1 of 16 read, 0.84 / 0.91 with all read. Worker.js ca947a41 (review 1 names it; review 2 names no sha).
**Verdict.** Publish the consumer's work beside the number, or both ends of it: the four full cells read every word, four "-light" cells read 1 of 16, a "-light" row stands under its full row, and no text quotes one without the other
(w7/X/PREREG.md C16, ruled by the maintainer: "Publish both"). Never change the setting after a look at the ratios without saying so.
**Source.** `w7/X/evidence/review-2.md` (table), `w7/X/evidence/rv2/` (probe logs, not re-read here); `w7/X/PREREG.md` C9, C16; `w7/X/evidence/review-1.md` point 2.
**Reopen only if:** the same order holds at both ends in every host.

### D26. A slow control that burns on the wrong thread is blind

**Trap.** A burn in the consumer alone did not slow a lane whose rate is set by the producer's copy.
**Evidence.** 2026-12-16, Firefox 153, S64-4K-full (4 KiB records), review 1's probes of 3 to 5 rounds, host PRELIMINARY: a burn of 390 in the consumer left the lane at 0.89 to 0.95 of its rate, the same burn in the producer at 0.57 to 0.58. In the calibration of C2 a burn
of 20 iterations in F1 made mb-shared about 1.2 times FASTER (5 runs per arm, 300 ms, host PRELIMINARY): the consumer then runs dry less often.
**Verdict.** The control burns on both threads, with its own table per host (Node, Chromium, Firefox), by calibration. The first tables are void (C12); calibrated again (C15, C17): slow / mb-shared 0.50 to 0.74 in the cells read. A burn small enough makes the lane faster, so every control is read in its own host's table (law 4: a control that
does not slow is reported as decorative).
**Source.** `w7/X/PREREG.md` C2, C12, C15, C17; `w7/X/evidence/review-1.md` point 5; `w7/X/evidence/b1/burn.txt`, `b3/burn.txt`, `b4/burn.txt` (not re-read here).
**Reopen only if:** a control on one thread reads slower on every host.

### D27. "Kept up" that an unbounded arm cannot fail

**Trap.** "Delivered 95% of what was due" holds for every arm whose queue has no bound: all of it arrives some day.
**Evidence.** By reading, no run: review 1 point 3 (`report.mjs:128`) and C10. The rule had no time in it. The check of the new rule is in `bench/mailbox-ab/check.mjs` ("report: FR, an arm under 95% of the records due has no CPU ratio"): 94.9% reads "did not keep up", and
a share whose stamp bounds lie on both sides of 95% reads "may or may not have kept up" with no CPU ratio.
**Verdict.** The share is taken at a point in time (go + T + 50 ms, that is the end of sending + 50 ms) from the consumer's stamps, with the stamps' grain as two bounds.
**Source.** `w7/X/PREREG.md` C10, C15 (as built); `bench/mailbox-ab/check.mjs`.
**Reopen only if:** never without a deadline in the rule.

### D28. A rate that ends at the last stamp hides a lane that stopped

**Trap.** records/s was taken from the first to the last stamp. A lane that took 20,000 records and then nothing read as valid with a high rate.
**Evidence.** 2026-12-16, Worker.js ca947a41, Node v26.8.2: the control "stick" (takes nothing after the 20,000th record) read valid in 4 of 4 runs on the old harness, "stuck" in 4 of 4 on the new one (T 60 and 300 ms, both directions). Healthy lanes, probes on the unchanged harness: 760 Node runs
and the browser runs (C19 says 256), 0 invalid; the longest tail 1.3 ms in Node, 0.8 in Chromium, 4.3 in Firefox 153, the longest pause anywhere in a run 3.9, 6.3 and 20.1 ms. (The browser count is unproven: the plan was 156 runs per browser, and their logs were not kept.)
**Verdict.** A bounded arm whose last stamp lies more than 50 ms before the end (more than T / 2 where T is under 100 ms) is no result. A stall that recovers inside the warm-up is shown (pauseMs, worst round), not judged: a pause of the host looks the same (C21).
**Source.** `w7/X/PREREG.md` C19 to C21; `w7/Y/evidence/tail/`, `w7/Y/evidence/u1/old-new-stick.txt`.
**Reopen only if:** a rule tells a pause of the lane from a pause of the host.

### D29. A timeout chosen by the harness became the competitor's cost

**Trap.** sabcom's reader waits with a timeout the harness picks. 20 ms would have lost a message split across a pause (healthy runs pause up to 20.1 ms); 250 ms from the start kept the worker blocked before go and after the last record, while the harness polled inside the CPU
window and charged it to sabcom. Both values looked harmless when they were written down (P2's "it only delays the end of a run" was false).
**Evidence.** 2026-12-16, probes on a busy host (P3), no published run: sab-batch's CPU per record in FR read about twice what it costs with the 250 ms wait. No source shows the effect of a pause before go on the mailbox arm, so none is claimed.
**Verdict.** 20 ms until the first message has arrived, 250 ms after it, and finish() closes so the reader wakes. A check holds every arm's start (ready to go) and end (last record to finish) under 120 ms (46 runs: longest start 32 ms, longest end 29 ms; no host in that line). A reviewer is asked by name: which setting handicaps a competitor?
**Source.** `w7/compare/PREREG.md` P1 to P3; `w7/V/evidence/b2/check.txt` line 11; `w7/Y/evidence/u2/b1c/mutants-gap.txt`.
**Reopen only if:** never.

### D30. The harness's own garbage in a column of library costs

**Trap.** Scenario 3 showed the growth of memory during a stall. mb-shared and ringbuf.js read about 1.7 MB of V8 heap, Comlink under 0.1 MB, and the table invited the comparison.
**Evidence.** 2026-12-17, Worker.js 6e2f80b2, Node v26.8.2, one smoke run per arm (not a published run), growth of V8 heap, MB = 1,048,576 bytes: mb-shared 1.69 (1,771,864 B), rb 1.70, mb-shared with one record dropped (control "drop-500"; it refuses when full, like the other two) 1.71, one promise left open (comlink) 0.07 (75,320 B).
The arms that refuse when full read the same, and so does an arm that refuses EVERY record after the first: 1.66 to 1.67 MB, beside 1.69 to 1.70 for mb-shared and rb and 0.09 for Comlink (2026-12-17, 3 runs of each, host QUIET, `w7/T/p9/out.txt`). So the number was the producer's retry loop. The log says "under 0.1 MB" only for Comlink; the other cells are not under it.
**Verdict.** Before a resource column is shown, run the arm with the library's work taken out. A growth under 8 MB prints as "under 8 MB" (the raw numbers stay in the log and in --json), and the text says the producer's own loop is in every number.
**Source.** `w7/compare/PREREG.md` P9; `w7/V/evidence/b3/rows.txt` lines 1 to 8; `w7/T/p9/run.sh`; `w7/V/BRIEF-B3fix.md` item 4.
**Reopen only if:** the loop's share is measured per run and taken off.

### D31. A fault of the harness published as the library's error

**Trap.** Scenario 4 counts a library's error as a result. The consumer's count runs inside the library's callback, so a bug in the count was reported under the library's name, in a valid row. The check for library errors injected its error from the same file and passed.
**Evidence.** 2026-12-17, by reading the reviewer's own patch (`reviewer-own.patch`, taken as written) and the check that now holds it: a fault "harness" thrown inside the count at ids 500, 30000 or 50 must read "the harness failed in the worker", for scenario 4 (rb, comlink, mb-shared) and 5 (rb, comlink),
in each browser the check's loop covers. The check passed in Chromium 151.0.7922.34 and Firefox 153.0 (`w7/V/evidence/final/check.txt` lines 152, 162). No log of the reviewer's own mutant or of the quoted error text ("countIt is not defined") is in the folder: neither is claimed here.
**Verdict.** The harness's own callback catches and reports its own faults on another channel; such a run is invalid. An exception in an arm file on the main thread still cannot be told apart; the README says so.
**Source.** `w7/V/evidence/b3fix/reviewer-own.patch`; `bench/compare/checks/stream.mjs` line 261; `bench/compare/README.md` line 97.
**Reopen only if:** never.

### D32. A lane makes more garbage than batches once its consumer waits

**Trap.** The lane's brief (`w7/X/NEXT-X.md` line 41) lists, among "what the lane has and batching does not", "no garbage per record on shared memory", and says the README should lead with it. Published as an advantage over batching it would have been false: on Node the lane allocates more JS heap per record than `pm-batch`, in every flat-out cell. The cost is in the consumer, which allocates each time `watch()` waits; `push()` and `drain()` allocate nothing themselves.
**Evidence.** 2026-12-17, logs 2026-12-17 (Node v26.8.2, 3 runs of 7 rounds, Apple M4 Pro, HEAD 8eae805, Worker.js 6e2f80b2; the Node and Chromium logs say "quiet", Firefox's was not checked); the verbatim report `bench/results/mailbox-ab.md`, Node section, row "bytes allocated per record" (producer, consumer), each a range of the three run medians. Producer + consumer, lowest + lowest .. highest + highest, mb-shared against pm-batch, B per record:
F1 main -> worker: 18.8 .. 19.5 against 5.4 .. 5.5. F1 worker -> main: 19.8 .. 20.2 against 5.4 .. 5.5. F2 main -> worker: 18.6 .. 19.1 against 5.4 .. 5.6. F2 worker -> main: 19.9 .. 20.3 against 5.3 .. 5.6.
In F1 and F2 the producer sides are level (mb-shared 2.3 .. 3.0, pm-batch 2.5 .. 2.9); the gap is the consumer (15.8 .. 17.9 against 2.6 .. 2.9). The other 24 flat-out Node cells (S64 and S1024, 4K and 16K, "-8", "-full", "-full-light", both directions): in every one the lane's range lies wholly above pm-batch's (28 of 28 cells; SC and FR are not flat-out and were left out, P4 is another table). The smallest gap is S1024-4K-full, worker -> main: 190.5 .. 196.8 against 127.8 .. 133.0 (about 1.5 times; 1.43 from the lane's lowest to the batch's highest). With "-8" records the lane reads 16.8 .. 42.9 against 5.7 .. 6.0. The README line "5 to 6 bytes ... the lane 19 to 20" (`README.md`, "Garbage") agrees with F1 and F2 above (19 to 20 rounds the lowest, 18.6, up). Browsers were not read for this entry; their tables are in the same report.
The derivation is `w7/Z/ledger/alloc.py` (parses the report; prints every cell). Bytes allocated per record contain the harness's own loop and V8's warm-up in every arm, so only large differences are read (`bench/RESULTS.md` line 410).
**Verdict.** The lane is not claimed to make less garbage than batching; the docs say the opposite where they say anything (`README.md`, "Garbage", `bench/RESULTS.md` "Node: garbage and memory"). What the lane has that batching does not is a bound and a producer that is told; "no garbage per record" is true only of `push()` and `drain()`, not of a consumer that waits. A claim that a lane is "garbage-free" needs the consumer's `watch()` allocations in the same sentence.
**Source.** `w7/X/NEXT-X.md` line 41; `w7/T/NEXT-T2.md` (the "Garbage" note); `bench/RESULTS.md` lines 408 to 423; `bench/results/mailbox-ab.md` (Node); `README.md`, "Garbage"; `w7/Z/ledger/alloc.py`.
**Reopen only if:** the consumer's wait is made allocation-free (a gate that reads 0 B on the consumer in the flat-out cells).

### D33. The harness's own cap reads as a pause of postMessage

**Trap.** The longest pause of a producer, for an arm without a bound (`pm-clone`, `pm-transfer`, `pm-batch`), includes the time after the producer reached its cap (1 GiB or 1,048,576 records) and stopped: the run ends at the clock, the producer is idle, and the report reads that idle stretch as a pause. Quoted as a pause of postMessage ("batches stall for 180 ms") it is the harness's own stop.
**Evidence.** 2026-12-17, logs of 3 runs per host (Node v26.8.2, Chromium 151.0.7922.34, Firefox 153.0, Apple M4 Pro, HEAD 8eae805, Worker.js 6e2f80b2). `bench/RESULTS.md` line 163 said at c812a5f (before lane Z's fold; now line 201: 2,027 of 2,037, the other 10 adding 1 `pm-transfer` in Safari): "In 1,410 of the 1,419 single runs above 50 ms it is only that; the other 9 are `pm-batch` in Firefox." The count is typed in `w7/T/mkresults.py` line 127, not computed there (a re-run of mkresults cannot change it). Re-derived here from the raw logs `w7/T/raw/mailbox-ab/{node,chromium,firefox}/*.jsonl` (9 files; T2's report had no Safari or Chrome log): records of type "run" with pauseMs above 50 ms: 1,419 (Node 924, Chromium 268, Firefox 227), all of them in the unbounded arms (pm-batch 680, pm-clone 468, pm-transfer 271). Of those, 1,410 stopped on a cap (stop "bytes" or "records") with pauseMs equal to tailMs (the pause is exactly the stretch after the cap; sendMs + pauseMs = 300 ms). The other 9 are all `pm-batch` in Firefox: 2 in F2 worker -> main, round 3, stop "time" (pause 57.0 and 56.1 ms, tail 0 and -34.9 ms), and 7 in S64-4K-full worker -> main, stop "bytes", sendMs 249 to 259, tail 41 to 51 ms against a pause of 75 to 84 ms (the pause is longer than the tail, so part of it came before the cap; the cause is not known). So 1,410 / 1,419 / 9 are reproduced exactly. The rule (cap stop and pause equal to tail) is this entry's, applied to the logs; the original derivation is not on file, and mkresults.py does not contain one. The script is `w7/Z/ledger/pauses.py`. The sha of the raw files is `w7/T/report/raw.sha`; it was not re-checked for this entry.
**Verdict.** A pause above 50 ms of an unbounded arm is no result of postMessage until its tail is taken off. The table "Pauses of a producer above 50 ms" prints the worst round and says so. The 10 runs that are not the cap (9 `pm-batch` in Firefox, 1 `pm-transfer` in Safari, S64-4K-full, stop "time") are the only ones with a pause that may be the arm's own, and they are shown, not judged.
**Source.** `bench/RESULTS.md` line 201; `w7/Z/fold/mkresults.py` (pausecount); `w7/T/mkresults.py` line 127; `w7/T/raw/mailbox-ab/`; `w7/T/report/raw.sha`; `w7/Z/ledger/pauses.py`.
**Reopen only if:** a rule tells the lane's own pause from the harness's stop in the unbounded arms. Since lane Z's fold, `w7/Z/fold/mkresults.py` computes the count from the 15 logs and asserts T2's 1,419 / 1,410 / 9.

### D34. A test bus that drops what a real transport throws for

**Trap.** p10.mjs returns in silence when a detached buffer is sent. Its count (256 of 16,384) did not move for B28, and was the lane's stop gate; on a bus that throws, 0 became 64.
**Verdict.** A bus throws where the real transport throws.

### D35. A control that the collector empties

**Trap.** alloc.mjs reads heapUsed around 200,000 calls. Only the largest size of new space was set, so it started small and was collected inside the loop: the control, which allocates on every call, read 3.6 bytes.
**Verdict.** Set the smallest size of new space too, and state what the control must read before the run.
**Source.** `w8/R/probe/alloc.mjs`, `w8/R/out/r5/alloc-*.txt`, `w8/R/out/r6/alloc2.txt`.

### D36. A fuzz row whose handlers draw from the same random stream

**Trap.** In fz.mjs's "acts" rows a handler that builds or disposes draws the next numbers. Two engines that deliver differently then keep different ends, and "worse" compares two different schedules: 16 of the 73 (65 of 93 in 30,000) ended with a strict "shared" producer and a "transfer" consumer on the new engine only, a pair no engine can serve.
**Verdict.** Compare the ends that survive before counting a schedule as worse (`w8/E1/classify/final.mjs`). And classify from the state at the end and the attach log: the prose guess for all 73 was E14 (c) or E15, and it was right for 6.

### D37. A fixed read floor under a fixed time cap measures the runner

**Trap.** FT asked for 1.4M good reads in 20 s. Of 21 hosted x64 runs, 2026-12-17 to 20, 20 gave 3.18M to 9.96M different frames and one 0.51M: red, 0 torn, no engine fault. (An older one gave 1.70M good reads, da7217f.)
**Verdict.** The floor is the proof (it sets the chance to miss a tear), the cap is only a hang guard: let the cap move, never the floor. The line "not enough reads" is no verdict on tearing.
**Source.** `.handoff/lanes-w8/G/evidence/ft-hosted.txt`, `G/ft/`, `G/review2/work/`.
**Reopen only if:** a runner stays under the floor for 90 s (under about 15,600 different frames a second).

### D38. A read limit on a must-tear control is a false red on a loaded host (FIXED, Q-G2)

**Found.** 2026-12-20, review of the read budget; older than it. The control stopped at 20,000,000 good reads. Alone on the M4 Pro 390 of 390 runs tore, the latest at 2.9M; with 8 busy threads 46 of 990 did not tear, and the
tier said "decorative" with no fault. Hosted arm64: 20 of 20 tore, the latest at 1,448,584; with the new limit 4 of 4 (ci 50603016247), the latest at 2,393,214. With the clock (20 s) as the only bound, 300 of 300 tore under the same load, the latest at 51.7M reads and 6.5 s (a probe loop, not the tier).
Under another load, 4 pairs that start and stop together, 240 of 240 runs of the old limit tore, the latest at 204,931; 4 pairs that read 30M each and do not stop at a tear, 120 of 120, one first at 20,014,280, past the old limit. So it is the kind of load that decides, not that there is one.
**Also.** "1.4M gives 8e-7" (frame-tear.mjs header) holds at 10 tears per million. Under that load 260 of 840 old-text runs passed 1.4M good reads with no tear: the floor proves less on a loaded host.
**Verdict.** RULED 2026-12-20, "Fix it now": on arm64 only the 20 s clock ends the control. In the tier's own text 346 of 346 loaded runs tore, one first at 27,288,457 good reads (4.6 s), which the old limit called
"decorative". A control that never tears still goes red, after 20 s (mutant: the live text in its place). A must-fail control is bounded by time, not by a count measured on an idle host.
**Source.** `G/review2/work/` (go2.sh to go8.sh, logs), `G/ft/r3/`; the sums: `research/torn-frame/tally/tally.txt`. Host PRELIMINARY in part.

### D39. Three of the four REJECTs of the canvas unit came from a program with more than one control

**Trap.** Engine REJECTs of one unit (wave 8, E2 r1 and r2, E3 r1, E4 r1), each found by a program that nobody had run: a listener that registers again (E2 r1), two controls on one canvas (E2 r2), two canvases, a control each, made in turn (E3 r1), a waiting control that is disposed and kept (E4 r1, `w8/E4/review-r1/shapes.mjs` shapes 1, 10 and 14). The spec, its tests and the audit cases were written from
one-control programs (the V rows). The later ones came from the same new path, the replay of a late onCanvas() (F6, V08): every widening of who may take a canvas broke a program shape that works today.
**Verdict.** For a change to who owns a shared resource, the planner writes the lifecycle matrix first (controls x canvases x time: early, late, disposed, re-made) and every candidate runs it, old engine beside it, before the coder starts. Main's matrix did this for the write rule
(A33) and caught three wrong candidates in one run; the reviewer's own program set (`w8/E3/review-r1/sim.mjs`, `meta.mjs`, `rnd.mjs`, `b1.mjs`) found A32. Both belong in the next canvas brief as gates.
**Reopen only if:** a change to who owns the canvas passes its lifecycle matrix and still breaks a program that works on c176ce31.

### D40. step-alloc's timer lane: the minimum over windows is not a stable statistic

**Trap.** 2026-12-21, `w8/E2/probe/step-alloc.mjs` (min B/step over 6 windows of 200,000 steps, gate new <= base + 0.5). Main's run of cf007d30 read FAIL on the timer lane: base c176ce31 min 13.895
in one window, new 15.655; every steady window read 16.016 on both builds (`w8/E4/b1/gates-run/step-alloc.txt`). The coder's run of the same pair HELD (`w8/E4/b1/step-alloc.txt`).
**Control.** Reviewer's A/A (c176ce31 against a copy of itself), two runs: timer-lane minimum 14.804 vs 15.651, a spread of 0.85 B/step, above the 0.5 margin (`w8/E4/review-r1/aa/`). The run of a33c42e0 held (`w8/E4/b2/gates-run/step-alloc.txt`: 14.611 against 15.651), and the windows there ran from 14.611 to 32.108: the number is a fact of the window, not of the build.
Cause (reviewer, by reading the probe): the minimum is taken over the sum of all heap spaces; a window that overlaps sweeping in another space reads below steady state.
**Verdict.** The probe, not the build (the unit did not touch step / schedule / resumeLoop). Fix for the next canvas or loop unit: count new_space only, or gate on the median of windows 1..n-1,
and add an A/A lane that must pass with the same margin. Law 6.
**Fixed** 2026-12-22, `.handoff/lanes-w9/T/tools/step-alloc.mjs` (a .handoff tool): new_space + new_large_object_space only, the median of windows 1 to 9, an A/A pair that must hold twice in every run, and a planted allocation the gate must reject.
c176ce31 against a33c42e0, and 1.5.0 against 1.6.0: 3 of 3 runs HELD on each pair, every A/A median 16.021 (raf) and 16.020 (timer) B/step, planted +32. The old probe, run 6 times in the same session on each pair, failed 2 of 6 on both, its minima from 13.664 to 16.017. Cannot see: pretenured or old-space allocation (printed as "all", not gated).
**Reopen only if:** an A/A lane of the fixed probe fails its own margin.

### D41. A mutant called "equivalent" by reading survived for a reason the reader did not trace

**Trap.** 2026-12-21, lane E4 helper: the replay guard `if (late && !skip)` was marked EQUIVALENT, because adopt(kept) returns at its own skip check. The replay's forEach still calls
tell(kept), which gives a waiting control's onVisibility listener `true` and resumes its loop. The mutant survived all 230 tests; review r1 caught it (`w8/E4/review-r1/shapes.mjs` shapes 1 and 10, cell R1-A).
**Verdict.** An "equivalent" mutant needs a run that shows no observable difference over every step the mutated line guards, not a trace of the first one. Law 4, law 7. Gate: W8-E4-15.
**Reopen only if:** W8-E4-15 passes with the replay guard mutated.

### D42. The retained-bytes figure of the gate belongs to the profiler as much as to the engine

**Trap.** README said shared mode retains ~0.2-0.3 B/frame; the 1.6.0 gate read 0.65. That looks like an engine regression.
**Evidence.** 2026-12-13, one `Worker.js` (86.0 KiB), 10 kept runs per version: lite-gc-profiler 1.15.0 read 0.00 B/frame on the ring in 9 of 10 (0.30 once) and 0.26 to 0.28 in shared
mode; 1.16.0 read 0.13 and 0.62 in 10 of 10 (`.handoff/lanes-w3d/E/prof/logs/gate/115-*.out`, `116-*.out`). On 1.16.0 every kept run of 2026-12-15 to -18 read 0.62 in shared mode and
every one of 2026-12-20 to -22 up to Worker.js 64dc30e0 read 0.65 (a build padded to the size limit read 0.42); why 0.62 became 0.65 was not looked into. The gate on 8c37fbbe (2026-12-22) read 0.52, and
1.6.1 (94848612, the same file but for the `VERSION` string) 0.65 in 3 of 3 runs the same evening: so the figure moves by 0.13 with no change of the engine.
**1.7.0, 2026-12-27** (10a202f5, `frameChannel` text of 1.6.1, load average 10): 0.65 in 12 of 12 runs, the ring 0.00 to 0.15 (`.handoff/lanes-w10/Z10/ab1/sum.log`). Right after another lane's benchmark (load 8) it read 1.18 on the ring once and 1.25 in shared mode once (`Z10/m1/gate-1.log`, `gate-2.log`). The 1.18 meets the condition below (the 12 runs read at most 0.15), as does 35.78 in shared mode on 1.6.1 (C3); the 1.25 does not. Looked at, and closed again: in its other 11 runs that evening 1.6.1 read 0.52 to 0.65 in shared mode, and 1.7.0 has the same `frameChannel` text.
**1.7.1, 2026-12-30** (a639037b, load average 2.9): the ring 0.13 and shared mode 0.07 in 3 of 3 runs (`.handoff/lanes-w11/Z11/m1/gate-1.log` to `gate-3.log`).
**Verdict.** Compare two readings only on one profiler version. Quote a reading with its build and date; the claim is the 8 B limit.
**Source.** `.handoff/lanes-w3d/E/prof/BRIEF.md`; `.handoff/lanes-w8/Z/gate1/gate.log`; `.handoff/lanes-w9/E/gate/gate.log`; `.handoff/lanes-w9/E2/gate/gate.log`; `.handoff/lanes-w9/Z9/m1/gate-1.log` to `gate-3.log`; README "What it actually buys you".
**Reopen only if:** the figure moves by more than 1 B/frame on one profiler version.

### D43. An allocation gate in Node cannot see what a position past 2^30 costs in another engine

**Trap.** The first ring of `mpmc()` (c047a70, before its release) let its positions run through all 32 bits. push() and settle() read 0 GCs in 1,000,000 jobs a row on Node v26.8.2, at positions from 0 (`.handoff/m5/U1/probes/alloc.txt`, run on 40997725, the same code). Where a small integer has 31 bits, a value past 2^30 is a heap number, and each
atomic that returns one can allocate. Node's small integers have 32 bits, so past 2^30 it would read 0 too (by reading for `mpmc()`; run for `mailbox()`, B51: 0).
**Evidence.** 2026-12-23, the V8 shell 15.7.37 with 31-bit small integers, capacity 1,024, 2,000,000 jobs a row, 3 runs, all equal (`.handoff/m5/U1/probes/pos30/out.txt`): 0 scavenges at low positions, 91 across 2^30, 184 past it. With positions that wrap at 2^30 in push(): 0, 0 and 0.
Control, one object per job: 31. The reviewer's own program read 0, 183 past 2^30, 183 past -2^30 and 31 (`review-r1/run3.log`, one run). No browser was run.
**Verdict.** RULED 2026-12-23: positions wrap at 2^30 (M5 unit U2). A gate that runs in Node asserts the range of the words, not the allocation. Law 5.
**The same in `mailbox()`.** Its positions run through all 32 bits too, and allocate past 2^30 records on such an engine: F39 (2026-12-23). Tier M9 runs in Node and cannot see it. Since 2026-12-29 (B51) they wrap at 2^30 when both ends can, and a row in `npm run browser` counts the collections in Chromium.
**Source.** `.handoff/m5/SPEC.md` C-7, A8.
**Reopen only if:** the 31-bit shell shows a scavenge with every position below 2^30 and no object per job.

### D44. On Node 22 a test that awaits a pending waitAsync ends the whole file

**Trap.** Nothing but the wait was pending. The event loop ran empty, and `node --test` cancelled that test and every one after it.
**Evidence.** 2026-12-23, two tests, the first awaiting `Atomics.waitAsync` with a timeout of 300 ms that nobody wakes, 3 runs each (`.handoff/lanes-w10/D10/probe/out.txt`). Node v22.23.4: 0 passed, both cancelled ("Promise resolution is still pending but the event loop has already resolved"), 3 of 3;
with a timer beside the wait 2 of 2 passed, 3 of 3. Node v24.22.1 and v26.8.2: 2 of 2 without the timer, 3 of 3 each. A wait without a timeout was not run.
**Verdict.** Hold a timer until the verdict is in, and clear it (`verdicts()` in `test/mpmc.test.js`). Read "cancelled" in the summary, not only "fail": it says 0 fail here.
**Source.** Found in M5 unit U1 (`.handoff/m5/U1/NEXT-U1.md`).
**Reopen only if:** the first test of that probe passes on Node 22 without the timer.

### D45. A wake counter costs the same past 2^30, and its wrap needed a compareExchange while workers moved it too

**Trap.** D43 looked at positions. The wake counter of `mpmc()` (EPOCH, one bump per wake) was an Atomics.add over all 32 bits, and has the same cost where a small integer has 31 bits.
**Evidence.** 2026-12-23, the V8 shell 15.7.37, 2,000,000 wakes a row, 3 runs, all equal (`.handoff/m5/U2/probes/pos30/epoch.txt`): 0 scavenges low, 11 across 2^30, 23 past it; control, one object per job, 31. With positions and counter kept below 2^30, 0 in every row but the control (`u2.txt`). No browser was run.
**The wrap.** Atomics.add cannot wrap at 2^30. A load and a store can undo another thread's bump, and a worker that goes to sleep on the old value then misses its wake. One compareExchange without a retry is right: when it fails, someone else bumped after our publish, and that is all a sleeper needs.
Until 5c78904 the variants that bump with a load and a store were red: main's two in `test/mpmc.test.js`, the worker's in check 27 of `test/mpmc-worker.test.js` (it passed the first 39 checks). Since then only main moves EPOCH (B49), a plain store would do the same, and those variants are gone; the two that bump with Atomics.add stay red (`putEpochAdd`, `sealEpochAdd`).
**Verdict.** The counter wraps at 2^30 since 5cbf80d (before the release of mpmc()). Look at every word that only grows, not only at positions. Laws 3 and 5.
**Source.** `.handoff/m5/SPEC.md` C-7, A10.
**Reopen only if:** a run shows a lost wake with the single compareExchange.

### D46. A reviewer's fix that was right for its finding still left a double entry

**Trap.** Round 1 of the review of the recovery found that terminate() could return without the loss recorded (C33) and gave a literal fix. Law 7: by the lane's note that fix alone could put one registry entry into the list of the dead twice.
**Evidence.** 2026-12-23, Node v26.8.2, correctness only. A probe throws at the k-th call of a built-in inside the registry's end function (`.handoff/m5/U3/probes/killfault.mjs`): on e3c6cdf1, a build of that fix round that was not frozen, 8 of 52 runs are bad, among them "in dead 2x"; on 19b2b140 20 of 52; on 9ec45e31, the fix as landed, 0 of 48 (`probes/run-9ec45e31.txt`, one run each).
**Verdict.** FIXED before the commit (a81ca0b): the take-out from the live list comes first and no call stands behind it, so it is all or nothing. Run a fix against faults of its own, even a literal one.
**Source.** `.handoff/m5/U3/NEXT-U3.md`; `test/mpmc-recovery.test.js`, "7 a terminate() that throws leaves the entry whole".
**Reopen only if:** killfault.mjs reads a bad run.

### D47. A thread test whose events come from a poll is flaky on a right engine

**Trap.** The real-thread test of the recovery (20 deaths, 2,000 jobs) triggered a death only when the test polled. On a slow or loaded event loop the jobs ran out before the 20th death, and the test failed on an engine with no fault.
**Evidence.** 2026-12-23, Node v26.8.2, review round 3 of U3. The lane reports 2 failures in 48 runs; one failure text is kept, 19 deaths of 20 (`.handoff/m5/U3/review-r1/r3/f-three-8.txt`). With the poll slowed from 1 ms to 25 ms the old test failed 5 of 5 and the fixed one passed 5 of 5 (`r3/slow.log`, `slow.sh`).
**Verdict.** The event that the test counts triggers the next death: the result handler calls it in the task that settles every 90th job (`r3/threads-fix.diff`, in a81ca0b). A test drives its events from the events, not from a poll.
**Source.** `.handoff/m5/U3/NEXT-U3.md`; `test/mpmc-recovery.test.js`, "12 real threads".
**Reopen only if:** that test fails on a right engine.

### D48. A loop can throw the stack-limit error, although nothing is called in it

**Trap.** Code was made safe at the stack limit by the rule "no call between the writes that belong together". V8 also checks the stack at the back edge of a loop, so a loop without any call can be left between two turns.
**Evidence.** 2026-12-25, wave 10 lane U4, mpmc() without shared memory, the loop that takes back the jobs of a lost end. Check A12, whole test file, cold code: red in 7 of 10 runs on Node v24.22.1 before; after, in 0 of 30 (10 each on v24.15.0, v24.22.1, v26.8.2; one of the 30 was red in another check, A5 tracker.size(), not explained). With a name filter it did not show. Seen on v24.15.0 and v26.8.2 in other runs (`.handoff/m5/U4/OPEN-ITEMS.md`); in these runs the old build was red in 0 of 10 on each. A probe that throws between two turns of each loop, by a change of the text, needs no luck: 114 of its cases red before, 0 of 828 after.
**Verdict.** The rule is "no call and no loop". A flag that says "done" is written after the loop, and a call that was cut short can be made again. Mode "transfer" holds it since 6c0c679, shared mode since 2f1f4f2 (B46).
**Source.** `.handoff/m5/SPEC.md` A13; `.handoff/m5/U7/evidence/d48-ten.log`; `.handoff/m5/U4/review-1/edge.mjs`; `test/mpmc-fallback.test.js`, A12.
**Reopen only if:** a text in this engine rests on "it has no call, so it cannot throw".

### D49. A gate on the NUMBER of major collections judges V8's timing

**Trap.** Tier MF allowed no major collection in its second window (80,000 jobs of 2 KB). It was measured on macOS only. The first hosted run on Linux with Node 22 was red: "MF kept worker: major GC in the window".
**Evidence.** 2026-12-25, ci run 51725288114: 0.00 B kept per job, and one major collection among 14 minor ones. V8 had started it ("allocation limit") because its new space had grown. The control that keeps its jobs had 3 and 393 B per job.
**Verdict.** FIXED in bf69be2: the tier measures what is alive after forced collections, at most 8 B of heap and 8 B of array data per job. 22 or 23 readings each on Linux and macOS with Node 22, 24 and 26: at most 0.01 B, and at least 241 B in the builds that leak on purpose. A new retention gate runs on Linux with Node 22 before it lands. See C35, D21, D42.
**Source.** `.handoff/m5/U4/NEXT-U4.md`, last two sections; `test/torture/mpmc-fallback.mjs`.
**Reopen only if:** the tier is red with nothing kept.

### D50. The text of a mutant list goes stale with the engine, and says so only if it checks its anchors

**Trap.** The order walk of `mpmc()` (029e5a2) was reviewed on one engine and landed after another one: the names it looks for in the text had moved.
**Evidence.** 2026-12-25, wave 10 lane MQ: it refused to run on HEAD's Worker.js, by its own check, instead of walking the wrong text. ff0a7fd moved the anchors; 50 rows, 54 controls, 0 bad on c280b291, and no pin moved.
**Verdict.** A tool that cuts or splices the engine's text counts its anchors and stops when one is missing. After a rebase run it once on the engine it lands on.
**Source.** `.handoff/m5/U6/NEXT-MQ.md`, "The follow-up".
**Reopen only if:** such a tool passes on a text it does not know.

### D51. A model that writes where the program never does reports a hole that is not there

**Trap.** The model of `mpmc()` failed its own design on `kill2s`: "WRONG PAYLOAD: job 0 read -1". Its `freeSlot()` wrote into the job table of the generation it had just sealed; the design never does that.
**Evidence.** 2026-12-22, M4 Pro, Node v26.8.2. Two runs failed `mark`, 39 steps: 201,374 states (`p1-designC-artifact.txt`) and 202,054 states (`p1-designC-artifact2.txt`, the trace in `p1-trace.txt`). After the fix in `freeSlot()`: PASS, 370,695 states (`p1-designC.txt`).
**Cost.** The first correction did not remove the FAIL; only the re-run showed it. The number of hours or runs lost has no provenance in the source.
**Verdict.** Read the trace before believing a FAIL, and re-run after a fix. The old behaviour stays as the control `markWriteSealed` (red on `kill2s`, 201,374 states): after the seal, main writes nothing into that job table.
**Source.** `.handoff/lanes-w9/M/PROPOSAL.md` P1; `.handoff/lanes-w9/M/NEXT-M.md`; `.handoff/lanes-w9/M/probes/p1-model.mjs`.
**Reopen only if:** the engine writes a sealed job table.

### D52. In code that is not optimized yet, a gate on collections counts numbers

**Trap.** A gate that wants 0 collections runs its op 4,000,000 times with the JIT on. Until V8 has optimized the op, reading a float from a typed array makes a number object of 16 B. That can be the test's own check, or the engine's copy loop. A slow compiler thread makes the window red with nothing wrong.
**Evidence.** 2026-12-25, wave 10 lane T6, one run each with `--concurrent-recompilation-delay`. The frame row of T6 read back f32 values in its check: red on Node v22.23.4 at 100 ms (14 minor collections), on v22.23.4 and v24.22.1 at 500 ms (62; 7 on main); green at 20 ms on v22, v24 and v26 (`.handoff/m5/U5/T6/review/A-out/run2.log`). With the check changed: 0 at 0, 100 and 500 ms (`run5.log`).
**Left.** The rows of tier M9 with an f64 lane go red at 100 and 500 ms too, on the unbroken engine: push() reads each f64 element as a number in its copy loops. For `mpmc()` that is 128 B per job of 4 words, twice 16 B an element, until the loop is optimized, 0 afterwards; i32 makes none. Garbage, nothing is kept. Without the flag no run was red.
**Verdict.** Run a new gate on collections once with that flag at 100 and 500 before it lands. A check inside the window compares integers. M15 has no f64 row, because it would judge how fast V8 compiles.
**Source.** `.handoff/m5/U5/NEXT-U5b.md`; `test/torture/mq-alloc.mjs`, "What it cannot see".
**Reopen only if:** such a row is red without the flag.

### D53. A browser row that ends while its workers still start loses the page

**Trap.** Playwright's Firefox can lose the whole page when a worker is ended while another one starts. The row then says "the page crashed", which reads like a fault of the engine.
**Evidence.** 2026-12-25, review of wave 10 lane BR, Firefox 153, control "watch() always says no" of the row "every job once", which ends at its first look: 17 of 200 runs lost the page. With all three workers up before anything is judged: 0 of 200 (`.handoff/m5/U6/BR/A/review-1/tmp/logs/m8.log`).
**Verdict.** A row judges, and ends, only when every worker that it started has answered. When `ctx.mpmc()` itself throws the page can still be lost: red either way, only the text is wrong.
**Source.** `.handoff/m5/U6/NEXT-BR.md`, unit A; `test/browser/rows.mjs`.
**Reopen only if:** a page is lost with all workers up.

### D54. "300 looks" were timer ticks, not answers

**Trap.** The browser rows for `mpmc()` give up when nothing new comes in 3 s and in 300 looks, so that a slow host is not taken for a queue that stopped. In two rows a look was a timer tick of the page. The page ticks on while the worker is held up.
**Evidence.** 2026-12-25, the same review: with a worker held up for 4 s and the engine unbroken, the row "a dead worker's late writes" was red in Chromium and Firefox, "ran 0 of 8 jobs" (`.handoff/m5/U6/BR/A/review-1/tmp/logs/m5.log`). After the fix it is green with the same 4 s (`m7.log`).
**Verdict.** A look counts only when it is a round trip with every worker that the row waits for. A worker in an endless task answers nothing: that row waits without a count. A test of the give-up rule holds up the worker, not the page.
**Source.** `.handoff/m5/U6/NEXT-BR.md`, unit A; the comment at `JOBS` in `test/browser/rows.mjs`.
**Reopen only if:** a correct engine is red because a worker was slow.

### D55. A sentence of the reviewer's was wrong twice, until a table of runs stood behind it

**Trap.** The rule "a reviewer gives the literal fix" also holds for one sentence of documentation. The sentence said which calls of a worker's end give the error of a post() to their caller, and which try again.
**Evidence.** 2026-12-26, wave 10 lane U4e, unit c: rounds 2 and 3 rejected the text that the round before had dictated. The third text was checked against 43,102 run cases (`.handoff/m5/U4e/review-c/r/sent.log`) and stands in the header of mpmc() in Worker.js.
**Verdict.** A sentence with "every", "always" or "only" over several calls and states is a table. Run the table first, then write the sentence. Law 7 holds for a reviewer's fix too: B46's "Refused" is another one of that week.
**Source.** `.handoff/m5/U4e/NEXT-U4e.md`, Verdicts.
**Reopen only if:** (a rule, nothing to reopen).

### D56. mpmc(): a refused push() leaves its payload in a free slot

**Trap.** On shared memory push() writes the payload into a free slot before it finds the ring full and returns 1. So the job table can hold a job that was never accepted. A probe that finds it there, or a worker that reads it, seems to show a job that came from nowhere.
**Evidence.** 2026-12-27, wave 10 lane C5: five of the six INVALID rows of the first hosted C5-r were "1 executions beyond it", a ticket run twice, the second time with that payload; the same shape in local runs, with the ring and the results in the report (`.handoff/m5/C5/NEXT-C5.md`). The payloads of the hosted rows were not looked at.
**Verdict.** Harmless in the engine: no ticket names that slot, and the next job in it is read to its own length only. Only a claim without a CAS, the broken build of that control, lets a worker read it. A tool that judges by payload asks first whether push() accepted the job.
**Source.** `.handoff/m5/C5/NEXT-C5.md`; decisions/0003 T-06, "late".
**Reopen only if:** a worker of the unbroken engine reads such a payload.

---

## E. Known limits

### E1. A wrong HEAD or TAIL that is still in range is not noticed (shipped)

**Limit.** push() checks HEAD only when it re-reads it. A wrong value that lies inside
[TAIL - CAP, TAIL] by then, or a wrong TAIL that still shows room, passes, and unread records can be
overwritten.
**The run.** Lane A review 2 (NEXT-A, 2026-12-13, host QUIET). HEAD in range: pushes 0,0,0,0, STATE
0, payload 12,13,10,11. TAIL 3 -> 1: push 0, drain 2, got 1,9. HEAD 0 -> 3 at TAIL 1: six pushes
return 0, drain 4, got 4,5,6,7. The old build gives the same in that last case.
**Verdict.** RECORDED as a limit in 0002 beside the Q3 ruling; not ruled on by itself. The guard
covers only distances outside [0, CAP] at the moment of the re-read.
**Source.** `decisions/0002` B3-L-Q3; `RA/rvw2/probe.log`, `probe2.log`, `probe3.log`.
**Reopen only if:** a check sees it with no read of HEAD's line on the push OK path (A6).

### E2. What a consumer's end can lose

**Limit.** (a) Behind a fallback gap the SAB records are dropped; what was delivered is always a
prefix. (b) Up to CAP records per path, so 2 x CAP around the switch, can be accepted and never
delivered. (c) A remount one microtask later, against a producer that already sent, retires the
lane. (d) A transport closed in the block that called dispose() loses the delayed bye.
**The run.** Prototype builds, 2026-12-13, host QUIET. (a) 200 of 200 rounds now show `attached`
false. (b) CAP 4: 8 records accepted around the end, then 4. (c) pushes [0,4], got [1]. (d) pushes
[0,0,0,0,1,1]: the producer runs to FULL and stays there. The landed engine gives the same (9ce3052).
**Verdict.** ACCEPTED by the maintainer (AD15 Q1, Q2, Q4) and to be documented. A real worker
that calls dispose() and then self.close() loses no bye: 20 of 20 in each of 12 cells (Chromium 156,
2026-12-13, prototype). Firefox and Safari not run.
**Source.** plan.md C-42, C-54, C-55, AD15; `DP/RESULT.md`; `DP/rv.out`, `r2.out`, `final.out`.
(c) was first accepted on a wrong reason ("it ran to FULL before"): after one record the old engine carried
on. Asked again with the right facts, the ruling stands (plan.md AD21).
**Reopen only if:** the landed code shows another loss, or the self.close() check loses more.

### E3. A consumer made a task later under a producer that already sent

Moved to B9 (9ce3052, 2026-12-13). What stays, ruled 2026-12-13: with no microtask between dispose() and
the new consumer the lane still ends at FULL. That needs a transport that delivers inside one
synchronous block: accepted, up to 2 x CAP records.

### E4. A source that pushes while it is being copied (SAB)

**Limit.** A getter or Proxy in the source that pushes on the same lane mid-copy: both calls return
0 and only the outer record arrives. A typed array cannot do this. The fallback case is F8.
**The run.** 2026-12-13, one run, shared mode, CAP 4, push() with the tokens of the PR-1 base:
inner 0, outer 0, the inner record never arrives.
**Update, 2026-12-14, 1aa1f9f3, words 3.** Larger than that run showed. A push inside the read of word 1 or 2: the one
record that arrives is a mix of both. If the consumer drains during the copy, the outer record is lost with
every code 0. With two nested pushes and that drain HEAD passes TAIL and the lane fails closed (code 4).
**Verdict.** ACCEPTED by the maintainer (Q-R7, Q-R7a). The docs say the source must be a typed array.
**Source.** `.handoff/b5/review1/out-c.txt`; `.handoff/b5/port3e/ra/out-torn.txt`, `out-torn2.txt`;
`.handoff/b5/RULINGS-w3b.md`, `RULINGS-w3e.md`.
**Update, B5a (2026-12-15).** `pushSlab()` copies then publishes in the same way; the same limit holds by reading. The prototype run
(port3e/ra out-torn.txt) covered fixed and slab alike; the landed gate pins the first-read case only (test "B5a A4 (pin of a known limit)").
**Reopen only if:** a repair adds no work to push()'s hot body.

### E5. Two transport objects over one channel, with one lane id

**Limit.** The generation is counted per transport object, so two producers of one id on two of them
are not told apart.
**The run.** 2026-12-13, CAP 4: up to 8 of one producer's 8 accepted records lost, 2 x CAP, on
626e4413 and 81ce2778 alike; 60,000 random schedules per cell show no more. Different ids: 0 lost.
**Verdict.** ACCEPTED by the maintainer at 2 x CAP (it was first accepted as "up to CAP"). Use one
transport object per channel, or different ids.
**Source.** `decisions/0003` PR-1 note; `.handoff/lanes-w3b/A/rvw2/claims.log` A, A2, B.
**Reopen only if:** a run loses more than 2 x CAP.

### E6. A fallback post() that sends and then throws

**Limit.** The producer takes the record out of its count, but the consumer gets it. At the switch the
consumer has more records than FBN says and fails closed: accepted records are lost.
**The run.** 2026-12-13, CAP 1, 2 and 4. The loss has no fixed bound: with one such throw up to
2 x CAP + 1 where both ends share the SAB, CAP + 1 on the fallback; there each further throw can cost
one more (64 throws: 68 lost at CAP 4). The thread-order checker, CAP 2: 3,727 of 8,372 orders bad, the
same on 81ce2778 and on W3C-2. A first version said "2 x CAP": its schedules had one throw, never
nested, so the run could not see more (law 2).
**Verdict.** Outside the transport contract: a post() may throw only if it did not send. ACCEPTED by
the maintainer, 2026-12-13. A real postMessage throws before it sends.
**Source.** `decisions/0002` Amendment F5 / F8; tests "FIX F5 A5b" and "A5c";
`.handoff/lanes-w3c/A/rvw2/inv.mjs`, `rvw2/out/inv-lt.log`; `.handoff/lanes-w3c/C/evidence/mo-fix-laneA.log`.
**Reopen only if:** a shipped transport sends and then throws.

### E7. A lost fallback record with nothing behind it is not reported at a replacement

**Limit.** The transport drops one fallback record, no SAB record is behind it, the producer ends and a
new one follows: the new one is served and nothing reports the loss. With a SAB record behind the gap
the consumer fails closed.
**The run.** 2026-12-13, lane B, on 81ce2778, CAP 4, one run per cell: "transfer", got 1, 2, 9.
**Verdict.** ACCEPTED by the maintainer, 2026-12-13: document that a transport must deliver every
message, once and in order. Others do not report it either, by reading their source: Comlink leaves the
call pending, ringbuf.js has no closed state. A real postMessage can lose a message one way: the
receiver cannot deserialize it and gets `messageerror`, the sender is not told.
**Source.** plan.md C-66; `.handoff/lanes-w3c/B/rv1/p.log`; `.handoff/b3/bye/out4/probe-base.log` S11;
`.handoff/research/loss-2026-12-13/RESULT.md`.
**Reopen only if:** a shipped transport drops a message, or `messageerror` is seen for a record.

### E8. Where the bye does not help: foreign code in post(), before the send

**Limit.** (a) A malformed record delivered inside the consumer's own hello, nak or ack post() kills the
lane before that message is sent. (b) The next consumer is made inside the delayed bye's own post().
(c) A bye whose post() throws is not repeated. (d) Anyone who knows the id and gen can send a bye.
**The run.** 2026-12-13, deterministic transport, CAP 4. (a) pushes 000011, then 1 for good, 4 lost.
(b) FULL for good, 0 lost; the engine before 9ce3052 does not do this one. (c), (d): tests BY7, BY9.
**Verdict.** ACCEPTED by the maintainer (AD18 Q3, AD19 Q2, AD20). A real postMessage runs no foreign code.
**Source.** `decisions/0002` Amendment B3b-2; tests BY7, BY9, BY16, BY17; `.handoff/lanes-w3d/D/b1/out/`.
**Reopen only if:** a shipped transport runs its listeners inside post().

### E9. A failed start is recognised only by a plain error event

**Limit.** A classic worker (the default) that does not parse sends an ErrorEvent in Chromium: later calls wait for
their timeout. The same after self.close().
**The run.** 2026-12-13, Chromium 156: a plain Event with no message condemned 0 of 210 live cells, "any error"
would have condemned 26 (A19). The browser was the Claude desktop app's pane (Chrome/156.0.8078.129).
**Run again, 2026-12-15** (the prerelease audit, Worker.js 1e3403c5, Playwright's Chromium 151 and Firefox 153 builds, 3 rounds each, all the same): a CSP that blocks the worker and a module worker that does not parse: later calls
reject at once in both. A classic worker that does not parse: they time out in Chromium and reject at once in Firefox, which sends a plain Event there. A live worker's uncaught error is an ErrorEvent in both (1 round). After self.close(): Chromium 156 only. Safari not run.
**Verdict.** ACCEPTED, landed in 41ea17a. The docs tell the caller to give the first call() a timeout.
**Source.** `.handoff/lanes-w3d/E/r2/RESULT.md`; `.handoff/audit-w6b/fable/browser/results-browser.tsv` (failed-start-csp, failed-start-parse), `.handoff/audit-w6b/neon/results-browser.tsv` (B17, B18).
**Reopen only if:** an engine sends a plain Event for a live worker.

### E10. Slab lane limits (B5a)

**Limits.** (a) A BigInt or Symbol length throws TypeError; the lane is unchanged. (b) `words: -0` is accepted and reported as -0; delivery is correct.
(c) Two slab ends with different capacity nak why 1, not 2. (d) A fixed lane reports slotWords 0, which is rejected as input. (c), (d): `.handoff/lanes-w4/I/rvw2/logs/probe.log` (P1, P2; 2026-12-15, Node 26.8.2, one run, host QUIET).
**The run.** (a) `.handoff/lanes-w4/I/B1/logs/attack.txt` ("bad len ... T TypeError", lane state unchanged). (b) same file ("reported words is -0: true"); 12,000,000 push+drain pairs
with a 1 MB semi space, no scavenge line between the marks (`rvw1a/logs/al-i32neg.txt`, `al-f64neg.txt`). One run each, 2026-12-15, M4 Pro, Node 26.8.2.
**Verdict.** ACCEPTED limits, ruled by the maintainer 2026-12-15 (.handoff/b5/RULINGS-w4.md Q-I3); the docs state all four.
**Reopen only if:** a run shows loss or a throw outside (a).

### E11. A consumer thread that dies inside onRecord leaves its producer at FULL until terminate()

**Limit.** process.exit(0) in a worker does not return, and no finally runs (probe: before=1 after-exit-call=0
finally=0 exit-handler=1). The record in flight is not counted: HEAD stays at start + j. No STATE store, no bye: main's
producer gives OK for the j free slots, then FULL, and stays FULL until terminate() on the handle; then RETIRED.
**The run.** Tier M5 reverse (L5R), 2026-12-15, M4 Pro, Node v26.8.2: cases j = 0 / 3 / 7 / 3 wrapped / 3 fallback / 3
room gave callbacks 1/4/8/4/4/4, HEAD start +0/+3/+7/+3/-/+3, OK before terminate() 0/3/7/3/0/-, RETIRED after it on
all six, 0 byes. The same line in 24 of 24 runs over four logs (21 host QUIET, 3 PRELIMINARY). Fallback: no ack, 0 OK
before terminate(). Controls fail for their own reasons in every run: `after` "HEAD start + 8 != start + 7", noHook "the
push after terminate() gave FULL, not RETIRED".
**Verdict.** Known since B3b-1 (decisions/0003 T-03 note); now gated. The pin is named in decisions/0002 M-09, the
"Out of scope" item, and in decisions/0003 T-02 (row L5) and T-03 (reverse direction), added in wave 6
(2026-12-15). A full() that ignores STATE is not seen here (a dead thread never stores STATE 1); unit B3b A3 holds
it. Not seen either: a thread the host kills, a death inside a slab record, a browser's Worker.
**Source.** `test/torture/mailbox-death.mjs` m5Reverse; `.handoff/lanes-w4/J/evidence/exit-probe.log` (host QUIET),
`m5-first.log`, `m5-fix-alone-3.log`, `m5-alone-10.log`, `m5-x10.log`.
**Reopen only if:** the engine learns of a dead peer by itself, or a host's worker exit runs JS after the call.

### E12. A producer that dies with no teardown leaves a watching consumer asleep

**Limit.** No STATE store, no notify and no bye come from a dead thread. The consumer keeps its one waiter:
watching true, ARMED 1, for good. A record whose TAIL was stored but whose notify never ran stays in the ring,
nothing lost, until someone asks. What delivers it: drain(), watch() again, or terminate() on the handle. drain()
leaves the watch on, terminate() ends it.
**The run.** 2026-12-15, real worker_threads behind a real WorkerHandle, M4 Pro, Node v26.8.2, prototype 6abba481,
one run, host QUIET. 5 records, then exit: 200 ms later delivered 5, watching true, ARMED 1, 1 waiter. A sixth
written raw with no notify, then exit: delivered 5, pending 1; then drain() gives 1 and watching stays true,
watch() delivers 6, terminate() delivers 6 with watching false and 0 waiters. With both wakes taken out of seal(),
terminate() leaves 5 and 1 waiter.
**Verdict.** KNOWN limit (plan.md of B5b, rule C13); the remedy is the owner's, terminate() as in E11. Gated on
ac52340 by test "B5b A11" (exit, drain(), terminate(); control sealNeither), and since 033870d by tier M5's d3w at K = 0,
1, 7 and 7 wrapped. The watch() leg is in the run only.
**Source.** `.handoff/b5/b5b/dead.txt`; test "B5b A11"; `.handoff/lanes-w5/main/gate/npm-test.log`.
**Reopen only if:** the engine learns of a dead peer by itself.

### E13. A later consumer can read `attached` on memory its producer gave up (V26)

**Limit.** The first consumer refuses an offer and ends; a repeat of that offer is still on its way, and the next consumer takes it.
It reads `attached` true and mode "shared" while the producer reads false. The records of an "auto" producer come as messages; a
"shared" one returns REJECTED, as after any refusal.
**The run.** 2026-12-15, Node v26.8.2, one run, host QUIET: 20,000 seeded schedules, 6,865 of them in that state, 0 lost and 0 out
of order.
**The cure, declined.** Marking the refused memory as retired. From runs: after a nak whose post() throws, the next consumer
attaches today and never does with the mark; with two transport objects over one channel (E5) it ends a lane that works; and it writes
into the memory of a spoofed offer.
**Verdict.** KNOWN limit, in the README, llms.txt and the typings. Test U4-g holds every refusal to no write.
**Source.** `.handoff/lanes-w6c/U/u4/probe/` (fz26.mjs, fz26-r2.log, v26.mjs, v26.out); `decisions/0002` amendment W6C-4.
**Reopen only if:** a run shows a record lost in that state, or a cure that does not write.

### E14. frameChannel: when a kept shared consumer does not follow its producer

**Limit.** It stays on its last frame when (a) the old producer had neither dispose() nor terminate(), or the transport is an object of the user's own around the handle and
the worker was terminated; (b) the new producer was built, used and disposed in one turn (the next one is taken); (c) another consumer took the new producer while
the old one was live, also when that consumer is gone: TAKEN is never cleared; (d) the new producer has mode "transfer" (V05, F19; closed by B31, see the update below).
**The run.** 2026-12-16, Node v26.8.2, worker_threads or a MessageChannel, 3 runs ((c)'s second form, a consumer built beside the offer: 1 run), on ca947a41. In every one 07098432
stays too: there no consumer ever moved. After (c) a consumer built again reads the new producer. No browser has run these limits, nor E15 to E17.
**Verdict.** KNOWN limit, in the README, llms.txt and `decisions/0001`; the typings name (a) and point to the README.
**Source.** `w7/D/probe/out1/limits-*.txt` (L1, L5, A11, L6), `docs-*.txt` (S2), `docs2-*.txt`.
**Reopen only if:** offers carry a channel name (A22).

**Update 2026-12-20 (B31, Worker.js c176ce31).** (d) is closed by B31: the consumer follows at the first ring frame. (c) stays, and is now reached in setups where the counts differ: before, such a consumer never attached.

### E15. frameChannel: two channels of one byte length on one transport

**Limit.** Messages carry no channel name. *Shared:* a new consumer takes the first offer, so the second channel's consumer can attach to the first one's producer; a kept one whose
producer ended takes the next producer that nobody has taken, also one meant for a new consumer, and both read it; two channels rebuilt in the other order are swapped.
*Ring:* two such channels do not work, in one direction or in opposite ones.
**The run.** 2026-12-16, Node v26.8.2, on ca947a41 and 07098432. Shared, four build orders, at once and one after the other: the second consumer reads the first producer in 8
of 8, on both builds and on 1.4.0 (S3). It reads its own only when its producer's first offer reaches it before the answer to its hello (L2a). Ring: the second consumer reads nothing, with uncaught
DataCloneErrors and produce() throwing on a detached buffer (L4); in opposite directions raw buffers go back and forth without end in 256 of 16,384 grids, the same 256 on both builds
(`p10.txt`, directions in `p10b.txt`), or send() throws (`p11.txt`). New in ca947a41: the ring's pool no longer grows past `count` there (`free` was 13 for `count` 2 after 12 frames, now 2; L4). One size in opposite directions in shared mode, and two sizes in
either mode: every frame right, 100 of 100 (S4).
**Verdict.** KNOWN limit. The docs say: a byte length of its own for every channel on a transport.
**Source.** `w7/D/probe/out1/docs-*.txt`, `limits-*.txt`, `p10.txt`, `p11.txt`; `.handoff/lanes-w6c/U/u2/review2/`.
**Reopen only if:** offers and raw buffers can be told apart by channel with no envelope on the ring.

**Update 2026-12-16 (B27, Worker.js 6e2f80b2).** Opposite directions: the same 256 of 16,384 grids endless, send() still throws (`w7/F/review1/p10bx.txt`, G1; `w7/F/B1/t2/p11.txt`). Random schedules of up to 4 producers and 5 consumers on the FIFO bus: 1,438 endless on ca947a41, 1,446 on 6e2f80b2 (G2 fifo, 4,000 schedules; all need consumers of one size on both ends).
Same direction, two consumers of one size (L4, `w7/F/B1/t2/limits-*.txt`): 2026-12-16, Node v26.8.2, 3 runs, `count` 2 and 3, the same each time. The second consumer still reads nothing; the first reads the other channel's frames, 201 to 212 (ca947a41: 201, then its own 102 to 112, because the other producer was throwing);
produce() no longer throws there (11 errors on ca947a41, 0 on 6e2f80b2; on a transport that delivers inside send() it still can with three or more consumers of one size, on both ends, 455 times in the 4,000 schedules of G2 sync, `w7/F/review1/p10bx.txt`); uncaught DataCloneErrors in the consumer side 12 on ca947a41, 23 on 6e2f80b2. Still a limit: a byte length of its own for every channel.

**Update 2026-12-19 (B28, Worker.js a91fa9d2; accepted by the maintainer, 2026-12-19: "Accept and document").** Two rings of one size in opposite directions. On a transport that throws for a detached buffer, as a real one does, 64 of 16,384 scripted grids now pass raw buffers back and forth without end after a producer's dispose();
9ee37b9a: 0, with uncaught DataCloneErrors instead. Over a real MessageChannel those 64: 64 endless, 0 before (`w8/A/qa/p10real-9ee37b9a.log`, `w8/A/qa/p10real-a91fa9d2.log`). Random schedules on the FIFO bus: 1,257 of 4,000 endless, 1,093 before
(`w8/A/qa/p10t-a91fa9d2.log`, both builds). The "256 of 16,384" above came from a bus that drops a detached send in silence, so it could not see this (D34). Cause: SKIP; the error used to end the exchange.

**Update 2026-12-20 (B31, Worker.js c176ce31; accepted by the maintainer, 2026-12-20: "Keep it, documented").** An "auto" and a "transfer" channel of one size in the same direction: the "auto" consumer reads the other channel's frames, 20 of 20, produce() true, no error; 20 of 20 right on a91fa9d2 and 1.5.0 (`w8/E1/qa/costs.mjs`, one run).
And "wm fifo shared prods respawn" #440 (two live producers of one size, the younger one ends before its offer arrives): the ring producer is one buffer short until the next hello.

**Update 2026-12-22 (re-run on ff9a4777, the engine of 1.6.0; Node v26.8.2, one run each, `.handoff/research-review/RV1/check/runs/logs/p6-*.log`).** It replaces the counts of the updates above. Opposite directions, a bus that throws for a detached buffer: 124 of 16,384 grids endless (64 on a91fa9d2);
random schedules on the FIFO bus 1,411 of 4,000 (1,257; 1,093 on 9ee37b9a); with synchronous delivery 8 of 4,000 (0 on 9ee37b9a). Over a real MessageChannel the 64 grids of B28: 64 endless. Same direction, two consumers of one size (3 runs): both now read the second channel's frames, 201 to 212 (the first should read its own, 101 to 112), with no produce() error and no uncaught error.

### E16. frameChannel ring: a producer replaced under a kept consumer adds its buffers

**Limit.** The consumer sends the old producer's buffers back to the new one. At rest `count` + 1; while a fast producer runs, up to `count` more with every replacement.
**The run.** 2026-12-16, Node v26.8.2, `count` 3, 200 rounds between replacements: 5, 13 and 43 buffers after 1, 5 and 20 of them, the same on 07098432 (`p4.txt`, S3b). A slow producer: `count` + 1
after each of 5 (A9). First written as "at most `count` + 1"; review 1 ran the fast producer and corrected it (law 2).
The same `count` + 1 comes from a mode "transfer" consumer built inside fill() on a transport that delivers synchronously (A10), which a Worker does not.
**Verdict.** ACCEPTED by the maintainer as a documented limit, 2026-12-16 ("Yes, document it"; no engine change).
**Source.** `w7/D/probe/out1/p4.txt`, `limits-*.txt`; `.handoff/lanes-w6c/U/u2/SPEC.md` A-9, A-10, A-15.
**Reopen only if:** a run shows growth without a replacement.

### E17. frameChannel ring on a bare { send, onRaw }: lost buffers stay lost

**Limit.** Without post() and on() nobody can ask. A consumer built in time reads every frame. Each one replaced costs at least the buffer it held, and one built after `count` produce() calls gets
nothing.
**The run.** 2026-12-16, Node v26.8.2, the same on ca947a41 and 07098432: `count` 2, the first replaced consumer reads one frame, the second none; `count` 3, the third none (`limits2-*.txt`). The late
consumer: 3 runs (L3).
**Verdict.** KNOWN limit, in the README, llms.txt, the typings and `decisions/0001`.
**Source.** `w7/D/probe/out1/limits2-*.txt`, `limits-*.txt`; test U2-a24.
**Reopen only if:** never put an envelope on the raw stream for it.

### E18. frameChannel ring: a user who transfers a frame's buffer away

**Limit.** The buffer is lost until the next consumer is built, or one of two (one that had a frame) is disposed: with `count` 3, 3 frames are read, then produce() is false, no error. 9ee37b9a: 1 frame, an uncaught error at each of the next 2, then produce() is false. The consumer always holds one buffer, so with `count` - 1 gone one more frame arrives and then produce() is false; with `count` - 2 gone all frames arrive.
**Evidence.** `w8/A/probe/works.mjs` C: `w8/A/qa/works-9ee37b9a.log`, `w8/A/qa/works-a91fa9d2.log`; W8-F23-10. The dispose() of one that never had a frame brings nothing back: `w8/A/qa/boundary.test.mjs` QA-11. `count` - 1, for `count` 2, 3 and 4: V120, `.handoff/audit-w9/final/verify/cases/`, 3 of 3 Node versions, 2026-12-22; pinned by W10-T-3 (frame-switch.test.js).

### E19. mailbox: a producer that terminate() or destroy() was ending at the stack limit stays half ended

**Limit.** Called within a few frames of the stack limit, terminate() or destroy() can throw while it ends a producer built on the handle. The second call does not finish that producer: its id stays taken, its STATE 0, and after
terminate() its 4 listeners stay; a producer with that id cannot be built on the handle again. Consumers are ended by the second call. Old: 1.5.0 does it too.
**Evidence.** 2026-12-19, Node v26.8.2, one run, 672 calls a row: 104 terminate() and 29 destroy() on 2f506166 (a91fa9d2 without the F23 unit), 85 and 23 on 9ee37b9a (`w8/A/review-f20/r1/stack2.mjs`, `w8/A/review-f20/r1/o7/stackb-*.txt`). The numbers depend on how V8 has compiled the code.
2026-12-22, one run on 3e485e4f (B41): 84 terminate() and 24 destroy() (`.handoff/lanes-w9/E2/probe/e2b/fix/stack2-new.log`). From aa3d5bc to B41 a second destroy() did nothing at all: 460 of 672 on ff9a4777 left lanes open.
By reading: retire() sets `gate = 4` before drop(), so a drop() that overflows is never repeated.
**Reopen only if:** a fix is tried with stack2.mjs as its gate (a design change of retire()).

### E20. frameChannel: three small limits of the switch to the ring

**Limit.** (a) A transport of the user's own whose on() or onRaw() delivers a hello, or calls the producer's dispose(), while the pool is built at the switch: the hello handler throws a TypeError; after the producer's dispose() two listeners stay on its side (48 of 48 such cells, `w8/E1/review-r1/faults.txt`).
The handle and the worker's ctx only add to a Set. (b) With an ended consumer registered before a ring consumer that holds the frame, the producer builds one buffer more than `count`, and it stays; never more than one (`w8/E1/review-r1/probe.txt`). (c) `dropped` can count one frame that was read: read, the producer switches, the next frame arrives before the next read (same file).
**Verdict.** (a) accepted by the maintainer, 2026-12-20 ("Document it"); (b) and (c) from the same review.
**Reopen only if:** a transport that a program uses re-enters like this, or the surplus passes one.

### E21. walk(): a listener that registers itself again while another one adds a third, in one walk

**Limit (as first written, wrong in part).** In one walk of a resize or visibility set, A that registers itself again and B that adds X gave the calls A B A on the first message. The first text said that a33c42e0's walk ended on a chain of additions; it did not: audit V102 counted 31 calls in one walk at the cap (N125: 500 calls on a chain of 500), so a33c42e0 and c176ce31 both have it (E2 r1, B32).
**Verdict.** FIXED in lane E6 (E-2, X2c, Q-V3; Worker.js 80f542ed): a walk calls the entries there at its start and those they add, one level; what an added one adds, and a function that takes itself off and registers again, wait for the next message. A throw ends the walk. Gates: Worker.test.js W8-E6-2a (a chain ends after 2 calls, resize and visibility; one additive registration 1 call; E21's scene is now "A B X") and W8-E6-2b (the ruled edge, E22); B35.
**Evidence.** Reading of walk() in a33c42e0 was wrong about the chain; V102 / N125 run on the frozen build (`w8/E6/e2/`), 31 calls and 500 calls. Fixed build: 2 calls and 1 call (E22).
**Reopen only if:** a program needs each listener once per message.

### E22. walk(): a listener that takes another one off and registers it again runs twice in one walk (the ruled edge of X2c)

**Limit.** Listeners `[P, Q]` where Q takes P off and registers it again: two messages give P1 Q1 P1 Q2 P2 (letter and message number): the new P entry was added by Q during the walk, so it is called once more in that walk. The frozen a33c42e0 gave P1 Q1 Q2 P2. A function that takes itself off and registers again waits for the next message; only one that another listener re-registers is called twice. It is documented in README (canvas, Visibility), Worker.d.ts (`onResize`) and llms.txt.
**Evidence.** Worker.test.js W8-E6-2b (pins the order). On a copy, step 0 of lane E5 (`w8/E5/e2/Worker.X2c.js` 8e7e63bc: W8-E2-13 and -17 green, Worker.test 235/235; V102 31 -> 2 calls, N125 500 -> 1 on Chromium 151 and Firefox 153, host QUIET; F104 c3 {f:1}). Then Worker.js 80f542ed (E-2 unit); gates W8-E6-2a to 2h; review `w8/E6/review-e2`: r1 REJECTED one blocker, a LITERAL gate-teeth one (X10's rethrow, mutant M10, and its native-only check, M18, survived), closed by 2g's added asserts; r2 APPROVED.
**Verdict.** Q-E5-2 RULED 2026-12-21 "Yes, document it".
**Reopen only if:** a program needs the re-registered P to wait for the next message.

### E23. frameChannel: `dropped` misses what an old ring producer sends after the move to shared memory

**Limit.** The consumer stops listening on the raw stream when it attaches to the next, shared producer; a frame the old ring producer sends later reaches nobody and is not counted. Of 12 cells (from ring or shared, to ring or shared, 0, 1 or 2 late frames) only ring to shared is short, by 1 for one late frame and by 2 for two. The same on 1.6.0. Nor is a held ring frame that was sent away counted, if read() was called on the empty view before the next frame (V130: 0 with a read(), 1 without; pinned for a buffer the user sent away, W10-T-1).
**Evidence.** 2026-12-22, audit-w9 row FB-2 on 8c37fbbe: `.handoff/audit-w9/final/verify/cases/` V110b (3 of 3 Node versions) and V305 (Chromium 151, Firefox 153). Going on listening (`verify/fix/Worker.FB2.js`) counts right, but 8 of the 275 tests of Worker.test.js fail, among them the guards that a consumer attached to live memory ignores ring frames.
**Verdict.** RULED 2026-12-22 "Ship and document": README, llms.txt and Worker.d.ts say it at `dropped`. The sent-away frame (V130, 3 of 3 Node versions) was not put to the maintainer; README and llms.txt say it, Worker.d.ts does not.
**Reopen only if:** a design counts it and keeps W8-E1-17 and -18 green (`verify/fix/Worker.FB2.js` does not).

### E24. mpmc(): the value of a ticket comes back

**Limit.** A ticket is slot and use counter, below 2^30. A slot gives the same value again after 2^30 / capacity uses. A duplicate result that arrives later than that settles the wrong job. mpmc() came with 1.7.0.
**Evidence.** 2026-12-22, scripted, no threads, M4 Pro, Node v26.8.2 (`.handoff/m5/probes/p8b.txt`): with all other slots stuck the value repeats after 1,048,576 pushes at capacity 1,024 and 16,384 at 65,536; with the other slots free, not within 5,000,000. Control with 31 bits: 2,097,152 and 32,768.
**Also, by reading.** A worker that still holds that value takes the new job for the held one and does not run it. maxReissues is counted per ticket value: a new job with the same value inherits the old count, unless another job of that slot was counted in between (`.handoff/m5/U4/OPEN-ITEMS.md`; Worker.js c280b291).
**Verdict.** ACCEPTED 2026-12-22, "Accept, document". Holding the slot longer would not be exact: a leaver or a late result lane has no bound.
**Source.** `.handoff/m5/SPEC.md` C-9, its CORRECTIONS; `.handoff/lanes-w9/M/PROPOSAL.md` P8.
**Reopen only if:** a run settles the wrong job with fewer uses of the slot than 2^30 / capacity.

### E25. A worker can go on writing after terminate()

**Limit.** In a browser, terminate() can return while the worker still writes to shared memory, and a released Web Lock does not show that the writes have stopped.
**Evidence.** 2026-12-22, headless Playwright, M4 Pro, a worker in a tight loop (`.handoff/lanes-w9/M/probes/p7.txt`, `p7-first.txt`). Chromium 151: 10 of 10 runs, last write after about 2.03 s (median and max), up to 404,816,545 writes; the lock was granted within 2 ms of terminate(). Firefox 153: 2 of 60 and 6 of 60 runs, one write each. After an uncaught throw the lock was not granted. No WebKit, and no worker that returns to its event loop.
**Verdict.** A fact of the host. For mpmc(): a lost worker means a new memory; main never writes the old job table again and never uses the memory for a new generation. A survivor that still holds a job goes on reading it there (by reading). A lock is not the death signal.
**Source.** `.handoff/lanes-w9/M/PROPOSAL.md` P7, D-3; `.handoff/m5/SPEC.md` C-6, C-22.
**Reopen only if:** a run shows no write after terminate() in Chromium.

### E26. mpmc() without shared memory differs from shared mode

**Limit.** Of mpmc() (1.7.0). In mode "transfer" each job is a message with a copy of the payload (offset 0), `held` is 0, a first drain() normally returns 0, and a worker driven by drain() that stops calling keeps up to `inflight` jobs, also ones pushed after it stopped, until drain(), unwatch(), dispose() or its death. unwatch() does not free a job whose onJob threw.
**Evidence.** 2026-12-24, model MP2c, Node v26.8.2, every order, untimed (`.handoff/m5/U4/model/RESULT.md`). "No job waits beside a free watching worker" FAILS on all 12 presets with a hand-drained worker beside another one; "no job waits in main's queue beside a wanting worker with a free place" passes. Prototype on threads, 2026-12-22: 3 runs each of exit, terminate, leave, unwatch: 0 twice, 0 missing, 0 wrong payload, never over `inflight` (`.handoff/m5/probes/threads-f2.txt`).
**Jobs behind a long one.** Main posts up to `inflight` jobs to a worker, also while its handler runs. Two workers, `inflight` 2, six jobs pushed in one turn, the first of 700 ms in a handler that returns nothing: one job waited 700 ms behind it, at `inflight` 4 two jobs, at 1 none; on shared memory none. With a handler that returns `true` at once none waits. 2026-12-27, 5136851b, one run a row (`.handoff/m5/U9/fd/log/facts.log`). The same in Chromium 151 and Firefox 153, `inflight` 2: 900 and 901 ms (audit A3, 2026-12-26, 0a95f4fe).
**Verdict.** ACCEPTED; documented. By reading: maxReissues also counts a job that was posted and not started. A3: RULED 2026-12-26 "A sentence (Recommended)", README and Worker.d.ts at `inflight`; an engine that sends less ahead is A38's ground.
**Source.** `.handoff/m5/SPEC.md` C-27, C-31, addendum A12; `.handoff/m5/U7/CONTRACT-U7a.md` F8; `.handoff/audit-m5/VERIFY.md` section 3.
**Reopen only if:** main learns that a hand-driven worker has stopped calling.

### E27. mpmc(): an end built before join() whose answer to it is lost never joins

**Limit.** An end says `lw:mq:hello` when it is built and again in answer to `lw:mq:join`. If the post() of that answer throws, nobody says it again: if main was not listening when the first one came (the end was built before join()), it never learns of the end, `workers` does not count it, and it gets no job, though its watch() returns true. The error goes to the listener that got the message.
**Evidence.** 2026-12-26, 0a95f4fe, Node v26.8.2, one run in each mode, a transport whose second hello throws (`.handoff/m5/U8/probes/p5.mjs`, `logs/p5.txt`, rows a): `workers` 0, 0 of 2 jobs ran, also after another watch(); join() again throws, as the handle is in the queue. A new end in the same worker joined and ran both jobs. With join() first the end is counted and both jobs ran, both modes (`.handoff/m5/U8/review-a/r1.txt`).
**Verdict.** Documented: README, llms.txt and Worker.d.ts say to look at `workers`, and what to do. No job is lost, they stay `pending`.
**Source.** `.handoff/m5/U4e/NEXT-U4e.md`, Open items.
**Reopen only if:** a real Worker loses that message.

### E28. mpmc() on shared memory: an end whose wake is cut by the stack limit before its first line stays deaf

**Limit.** The wake of a sleeping worker arrives as a call of woke(). If the stack limit cuts that call itself, before its first line, the end does not know of the wake and still counts on that wait: `watching` stays true, no push() wakes it, and another watch() does not revive it. It is back when a lost worker brings a new memory. The error is an unhandled rejection, so a Node thread ends instead. No other job waits for it: a push() wakes the other sleepers too (B49; until 5c78904 the job of that wake could lie beside one of them).
**Evidence.** By a throw put in at that point. 2026-12-27, 5136851b, Node v26.8.2, two real threads, 3 runs (`.handoff/m5/U9/fd/log/facts.log`): the other worker ran the job of the cut wake and the 8 after it; the end took none, also after watch(); after a lost worker it ran the next one. drain() on such an end is by reading: it takes what is there at that moment. Not known whether a real stack reaches it: a promise's callback starts on an almost empty stack.
**Verdict.** An old limit. There is no line in that call in which to repair it. One more line in watch() would let watch() revive the end (tried on a copy, `.handoff/audit-m5/VERIFY.md` section 2): RULED 2026-12-26 "Leave it documented (Recommended)".
**Source.** `.handoff/m5/U4e/NEXT-U4e.md`, Open items; SPEC C-16.
**Reopen only if:** a run without an injected throw leaves an end deaf.

### E29. mpmc(): what a failed join() leaves when its clean-up is cut short too

**Limit.** A join() that throws takes back what it did. If the stack limit cuts that clean-up behind the step that takes the handle out of the registry, the queue's entry and up to three listeners stay on the handle until the next join(), recovery or dispose() of that queue. `workers` can count the handle's end until then.
**Evidence.** 2026-12-26, the reviewer's fuzzer, seed 6300, Node v26.8.2, on 0a95f4fe: "DEAD STAYS", "COUNTS A DEAD HANDLE" (`.handoff/m5/U8/logs/worldfix-6300.txt`; the fuzzer is `.handoff/m5/U4d/review-b/r/world2.mjs`). By the hand-back of lane U4d no job is lost there, and c280b291 is worse. The first judge called 14 of 1,500 seeds red (`world-1500.txt`): 11 "DEAD STAYS", 6300 among them, and three others, none of them red with the corrected judge (`worldfix-*.txt`).
**Verdict.** ACCEPTED by wave 10 lane U4d.
**Source.** `.handoff/m5/U4d/NEXT-U4d.md`, Open items.
**Reopen only if:** a job is lost by it, or a handle cannot join again.

### E30. mpmc() on shared memory: an end that takes a job while its own wait is outstanding can keep a wake

Moved to B49 (5c78904, 2026-12-27).

### E31. mpmc() on shared memory: an old memory stays until every thread that used it collects garbage

**Limit.** A lost worker costs a new shared memory. JavaScript cannot free the old one: it goes when each thread that used it, main too, has collected garbage or ended. A worker that is idle or allocates nothing may not collect for as long as it lives. The last memory stays in the same way after dispose().
**Evidence.** Node v26.8.2, MB of array buffers after gc() on main, over the state before the queue; one worker replaced again and again, the other one idle. One run a row. 2026-12-27, 5136851b (`.handoff/m5/U9/fd/log/facts.log`): queue of 8 MB, 16 after the join, 176 after 20 replacements; 32 MB, 64, 384 after 10. 2026-12-26, 0a95f4fe: 8 MB, 417 after 50, no bound seen. It is garbage, not a leak: one collection in the idle worker brought back 16 and 64.
What the process really used was less, 44 and 107 MB in the two rows of 5136851b: only pages that were written count, so a queue that is kept full pays in full.
In browsers, 2026-12-26, 0a95f4fe, 32 MB with nearly all pages written, all processes of the browser: from 426 to 804 MB in Firefox 153 and from 122 to 500 MB in Chromium 151 after 12 replacements. Chromium's main thread was a holder too: with no idle worker it also grew, 118 to 497 MB, and stayed at about 120 when main collected. A meter that calls gc() on main first cannot see that.
**Refused.** Replacing the views of the old memory with a large array that is thrown away, to provoke a collection: 72 MB at most where it was 176, but the process used more, 181 MB for 50, and nothing changed for dispose().
**Verdict.** RULED 2026-12-26 "Document it (Recommended)": README, llms.txt, Worker.d.ts at dispose().
**Source.** `.handoff/audit-m5/VERIFY.md` section 3 (A2).
**Reopen only if:** the engine can use an old memory again after every end has said that it left it (a design, not tried), or the language can free one.

### E32. frameChannel: a worker killed inside a publish leaves readInto() false until a new producer attaches

**Limit.** In shared mode terminate() can stop the producer's thread in the middle of a publish, which leaves the sequence number of that slot odd. A consumer that stays then gets false from readInto() until a new producer attaches; read() gave a whole frame each time. In every release with shared mode that was run: 1.7.0 and the build after it.
**Evidence.** Seen in runs; no test pins it. 300 random kills, one run a build, Node v26.8.2, 2026-12-29 (the log lines say 2026-12-28 22:25 UTC): readInto() false, sequence odd, 18 times on 1.7.0 (10a202f5) and 15 on 6c6c1c2d; a new producer cured 10 of 10. No mixed frame, and read() gave a whole frame each time (`.handoff/lanes-w11/F42/qa/logs/edge2-copy-red.log`, `edge2-copy.log`).
**Verdict.** RULED 2026-12-29 (Q-F42-2) "Document it": no engine change. What a user does: call spawn() on the same handle and build the producer again (a consumer that stays hears only its own handle), or use read() meanwhile.
**Reopen only if:** a program meets it and can do neither, or read() is seen to give a torn frame after such a kill.

---

## F. Open findings (not fixed after wave 3e)

### F1. The consumer accepts any GEN that matches its own message (F-02)

Moved to B6 (ae59ab5, 2026-12-13).

### F2. call() leaks its entry when postMessage throws (F-03)

Moved to B10 (41ea17a, 2026-12-14).

### F3. The rest of the audit list

| Finding | State at ba40d8d | Evidence | Full entry |
|---|---|---|---|
| F-04 gate red, no mailbox lane, no tsc | budget RULED 2026-12-15, 128 KiB raw (bd2134c), raised to 160 KiB 2026-12-21, gate green; tsc: CLOSED (wave 6c); no mailbox lane in it: OPEN | run | C3 |
| F-05 i32 / f64 lanes share feedback | DECLINED 2026-12-15: the branch costs drain() its inlining | run, two threads; inlining counts | A5 |
| F-06 drain() check can be one compare | OPEN, optional | below | - |
| F-07 gate blind to transient allocation | CLOSED by tier M9 (a24d22d) | run | D1 |
| F-08 M4 flake | FIXED by count, cause unknown | run | D6 |
| F-09 frameChannel: `hasNew` past 2^31 frames | FIXED in 5f02fe9 | run | B31, F19 (V41) |
| F-09 frameChannel: a forged prototype upgrades | OPEN, low priority | below | - |

- F-06: the shorter check is equivalent (7,140 cases, 0 mismatches; 123 / 123) and saves 7 bytes,
  273 -> 266. drain() was not inlined at ba40d8d, so it bought nothing measured (for 4ff6aa47 see A5). "CONFIRMED, little value."
- F-09: past 2^31 published frames `hasNew` stayed false while `read()` worked (fixed, B31). And a plain
  ArrayBuffer with a forged prototype still upgrades a frameChannel to shared mode, past the check
  added in ab45a4c; the mailbox refuses the same buffer (nak why 6). Both shown by a run,
  2026-12-12. The rest of F-09 was read only.

**Source.** `AV/VERDICTS.md`; `AV/findings/batch.out`, `batch2.out`.
**Reopen only if:** a row is closed without its run: a fix lands with a gate that fails on ba40d8d.

### F4. A replacement producer on a live consumer never gets going (PR-1)

Moved to B6 (ae59ab5, 2026-12-13).

### F5. FBN is stored one short when a post() delivers the attaching ack

Moved to B8 (W3C-2, 2026-12-13).

### F6. frameChannel readInto() can return a torn frame on ARM (shipped since 1.3.0)

Moved to B7 (W3C-1, 2026-12-13).

### F7. Torture tier T6 fails now and then on a loaded host

**Found.** 2026-12-13, 20 runs in parallel: T6 "transfer: retention gate" failed 1 of 200 on HEAD and
13 of 220 with M9 in the tree (9 to 24 B/op). Run one at a time it did not fail.
**Change, W3C-3.** T6, and its copy in T3, judge one reading of 100,000 ops instead of 10,000 (D9); T9
has a Set control on the same window. 20 in parallel, old and new text side by side: new 0 fails in 200,
the control failed the gate in all 200 (25.79 to 26.34 B/op).
**State.** CLOSED by its rule, cause NOT proven: the old text also gave 0 of 200 that day.
**Source.** `.handoff/lanes-w3c/C/evidence/t6-ab.log`, `t6-read.log`; `.handoff/lanes-w3b/C/evidence/m9-loaded.log`.
**Reopen only if:** T6 or T3's copy fails again. Keep that run's B/op and `pmset -g log`.

### F8. Fallback: a source that pushes during the copy takes the credit below zero

Moved to B8 (W3C-2, 2026-12-13).

### F9. A producer replaced inside its own fallback post(), before the send

**Found.** 2026-12-13, planner of W3C-2. P1's record post() disposes P1 and builds P2 on the same id,
then sends. P1's record follows P2's offer and the consumer counts it as P2's: it does not compare the
gen of a record.
**Evidence.** CAP 4, on 81ce2778 and on W3C-2 alike. "auto": P2 loses 4 accepted records, then
RETIRED. "transfer": 0 lost, FULL for good. If that post() throws instead of sending, or P1 is replaced
after the send: 0 lost.
**State.** OPEN. The cure is on the consumer's side: compare a record's gen with the one it serves. It
needs a transport whose post() runs foreign code before it sends; a real postMessage does not.
**After 9ce3052.** Not cured by the bye. "transfer" still ends at FULL, 0 lost; "auto" loses 1 record, not 4.
**Source.** `.handoff/lanes-w3c/A/evidence/t0-b.log` "itemE", `p2/proof.log`.
**Reopen only if:** fixed without a gate for this schedule in both modes.

### F10. A reply that cannot be cloned hangs its call()

Moved to B11 (41ea17a, 2026-12-14).

### F11. _onErr rejects the new worker's calls

Moved to B12 (41ea17a, 2026-12-14).

### F12. A transfer list whose iterator calls post()

**Found.** 2026-12-13. The iterator runs before the clone and swaps the shared envelope: the outer payload is
lost, and a call() hangs.
**State.** OPEN, not planned: it takes a transfer list with user code in its iterator.
**Source.** `.handoff/lanes-w3d/E/rvp3/REPORT.md`.
**Reopen only if:** fixed with an envelope per post(): that allocates on a hot path.

### F13. `w.onmessageerror =` on a Worker does nothing in Chromium

**Found.** 2026-12-13, Chromium 156: a dispatched messageerror reaches addEventListener only. So the sender
of a message that cannot be read back is told by nobody (E7).
**State.** OPEN. A real messageerror could not be made.
**Source.** `.handoff/lanes-w3d/E/r2/RESULT.md`, Adjacent 2.
**Reopen only if:** closed without a real messageerror.

### F14. frameChannel dispose() calls off() before it clears its fields

**Found.** By reading, 2026-12-13, both ends (law 8).
**State.** FIXED. The consumer's half in 41ea17a (P3-7, tests A11a to A11d), the producer's in 72136e0 (tests U2-a21 and
U2-a22, which fail on 07098432).
**Source.** `.handoff/lanes-w3d/E/plan-P3.md` P3-7.
**Reopen only if:** fixed without a throwing off().

### F15. A constructor that fails after it answered an offer sends no bye

**Found.** 2026-12-13, review R1a of B3b-2. on("lw:mb:sab") replays the offer, then on("lw:mb:rec") throws: no
bye. CAP 4, "transfer": 4 lost, then FULL; the same on the engine before it.
**State.** OPEN, recorded and not ruled (AD20). It needs a transport that replays old messages.
**Source.** `.handoff/lanes-w3d/D/rvw1/a/legs.log` O1.
**Reopen only if:** fixed without that leg as a gate.

### F16. A Promise subclass that ignores or counts its executor

**Found.** Review of 41ea17a, 2026-12-14. For a returned subclass the native then() builds a second instance: its
executor runs twice, and a constructor that ignores its executor makes a resolved promise report an error.
**State.** OPEN, not planned. `r.constructor === Promise` should stop it (not run), but then a plain subclass that
rejects is not reported.
**Source.** `.handoff/lanes-w3e/F/rvw1/logs/attack1.log`, "countingSubclassOk" and "naiveDeferredOk".
**Reopen only if:** fixed without both cases gated.

### F17. The fixed lane's drain() HEAD release store has no gate

**Found.** 2026-12-15, review R1b of B5a (Q-I1). No test sees `Atomics.store(hv, 0, ...)` made plain in the fixed drain(); the slab drain now has its gate (C11).
**State.** CLOSED in ac52340 (2026-12-15). A gap in the gates, not an engine defect, so it has no B entry. Test
"B5b F17": a drain of 3 stores HEAD 1, 2, 3 through Atomics.store. Its control plainHeadStore, the fixed-lane
mutant (`hv[0] = h;`), shows none. Both ran in npm test on ac52340, 546 of 546, one run, host PRELIMINARY.
**Source.** `.handoff/b5/RULINGS-w4.md` Q-I1; `.handoff/lanes-w4/I/rvw1b/logs/t-plainHeadStore.log`;
`.handoff/lanes-w5/main/gate/npm-test.log`.
**Reopen only if:** that test or its control is dropped.

### F18. A port1.close() that throws inside defer()'s onmessage stops the deferred passes

**Found.** 2026-12-15, round 1 of the review of B5b B2. The handler calls close() and then turn(). If close()
throws, turn() is skipped and `hop` stays true, so every later defer() returns at once: no deferred pass runs on
that lane again. watch() delivers what waits, through a pass of its own; by reading, it does not clear `hop`.
**Evidence.** One run, Node v26.8.2, at-once wake emulated, close() made to throw: 1 delivered, 1 pending, 1
uncaught error; another push, still 1; watch() again, all 3 in order. The same on ac52340 and on
B5b B2 (38a6aff9, the same code tokens as 4ff6aa47).
**State.** Moved to B14 (3c2fd5b, 2026-12-15). No real close() is known to throw. No record was lost.
**Source.** `.handoff/lanes-w6/O/rv/REVIEW-b2.md` round 1, NITS and answer 1;
`.handoff/lanes-w6/O/rv/probes/probe2.log`.
**Reopen only if:** fixed without this schedule as a gate.

### F19. The prerelease audit's rows left for a later release

**Found.** 2026-12-15: 40 rows, all confirmed. The ones here are not in the release that brings the mailbox (Q-A6). All
are in the released 1.4.0 too, except that V29 was not run there.
**The high one, V05: the producer goes shared alone, and the channel is dead with no error.** On an isolated page, with
`count` 3 on one end only, or `mode: "transfer"` on the consumer only, the producer takes shared memory when it is built
and waits for no answer. produce() returns true, no frame ever arrives, and nobody is told.
**Evidence.** 0 frames: `cases/V05-producer-shared-alone.mjs` on Node 22, 24 and 26 (about 1,400 produce() calls),
`cases/V06-frames-in-browsers.mjs` in Chromium 151 and Firefox 153 (calls not counted). The quiet half is V14: a
`"shared"` consumer reads a `"transfer"` producer's frames and does not throw (`cases/V14-shared-consumer-degrades.mjs`,
Node only).
README said that both ends must pass the same `count` and `mode`. Q-A3 is closed (Q-R1, wave 8): the consumer answers a refused
offer and an "auto" producer goes to the ring; see B31.
**The others.** Case files, here and above: `.handoff/audit-w6b/verify/cases/`.

| Row | What | Case file |
|---|---|---|
| V07 | CLOSED, B32. adoptCanvas() before spawn(): the canvas is transferred and lost | V07-canvas-before-spawn.mjs |
| V08 | CLOSED, B32. onCanvas() called after an await never runs | V08-canvas-late-oncanvas.mjs |
| V09 | CLOSED, B32. a second adoptCanvas() loses the new canvas | V09-canvas-second.mjs |
| V11 | CLOSED, B32. a pause() is undone when the tab is hidden and shown | V11-canvas-manual-pause.mjs |
| V12 | CLOSED, B32. `fps` / `interval` given to onCanvas() are ignored | V12-canvas-fps-option.mjs |
| V13 | CLOSED, B32. the first `dt` of a loop can be negative (browsers only) | V13-canvas-negative-dt.mjs |
| V15 | CLOSED, B32. destroy() leaves the listeners of adoptCanvas() | V15-canvas-destroy-listeners.mjs |
| V23 | CLOSED, B32. a listener that removes itself skips the next one | V23-canvas-self-off.mjs |
| V24 | CLOSED, B32. an old stop function stops the new loop | V24-canvas-old-stop.mjs |
| V17 | CLOSED. typings: `ctl.canvas` is null before the adoption | V17-types-ctl-canvas.mjs |
| V28 | CLOSED. typings: WorkerHandle is declared as an exported class | V28-types-workerhandle.mjs |
| V29 | CLOSED. typings: the README quick start does not compile under strict | V29-types-quickstart.mjs |
| V40 | CLOSED. typings: frameChannel(8, { role }) compiles and throws | V40-types-capacity.mjs |
| V18 | CLOSED. README: the quick start copies each buffer | V18-quickstart-copies.mjs |
| V19 | CLOSED. README: esbuild --keep-names breaks the worker helpers | V19-keep-names.mjs |
| V27 | CLOSED. README: the quick start's snapshot works once | V27-snapshot-twice.mjs |
| V32 | CLOSED. README: `dpr` is cut at 2 and the text does not say so | V32-canvas-dpr3.mjs |
| V34 | CLOSED. "timer-driven" in the README and a comment, where it is requestAnimationFrame | none, by reading (README: wave 8 lane C; Worker.js: grep 2026-12-21, no "timer-driven" in a33c42e0, it was in c176ce31) |
| V35 | CLOSED. README and llms.txt name a demo that is not in the package | none, by reading |
| V41 | CLOSED. frameChannel: FRAMES wraps past 2^31 published frames (F-09); `hasNew` stays false, the wrap itself loses `dropped` | V41-frames-2p31.mjs |

**Closed, 2026-12-20** (wave 8 lane C, 14a1aff, no engine change, Worker.js a91fa9d2, Node 26.8.2; logs under `.handoff/lanes-w8/C/`):
- V17, V28, V40: Worker.d.ts. Their cases: VIOLATION before, HELD after (`types/gates2.log`). Gates: `test/types/api-types.ts`
  (what must not compile; 16 of its lines compile on the old typings) and `api-keeps.ts` (what must go on compiling), with
  TypeScript 7.0.2 and 5.9.3. V17 has a cost: `const c: CanvasControl = ctx.onCanvas(...)` no longer compiles, because
  `T | null` cannot be a `T`; the type to name is `PendingCanvasControl`. Nor does code that reads `canvas` from the returned
  control without a check, also inside the callback, where it works today: use the callback's control there. Left over in V40: options typed as plain
  `FrameChannelOptions`, `capacity: undefined` and a `FrameLayout` variable that holds a number still compile and throw.
  V40's first form refused a helper generic over the layout whose options do not declare `capacity`, because its conditional type stays open for a type parameter; the
  reviewer found it (law 7 again) and a plain overload per role cures it. Still refused, though correct: a helper generic over the
  options, over a layout that may be a number, or one that spreads a type parameter (`review-r1/types-matrix.log`: g08, g04, g40).
  Both costs ruled by the maintainer, 2026-12-20: "Overload fix", "Keep it".
- V18, V27, V29: the README's quick start. **The audit's fix for V18 was wrong** (law 7, D22): with the first `send()` given a
  `.buffer`, round 1 copies nothing and rounds 2 to 4 copy all 8,192 bytes, because the worker answers with a view and main
  sends that view back. The worker body now wraps the buffer it got: 0 bytes left behind in 4 of 4 rounds (`docs/run1.log`,
  real threads). Gates: `test/readme.test.js` runs the README's text; `test/types/readme.ts` holds it for `npm run check`.
- V19: the text says to leave `keepNames` off. The run also showed that it breaks the user's own body when that has a named
  inner function, which the row did not say (`docs/run2.log`, esbuild 0.28.2).
- V32: the text names `maxDpr`. A 100 x 50 element at ratio 3 gives 200 x 100 by default and 300 x 150 with `maxDpr: 3`, in
  Chromium 151 and Firefox 153 (`docs/run2.log`). V35, and V34's README half: by reading.
V19 and V32 are texts: their case files still show the behaviour, as they should.
**Closed, 2026-12-20** (wave 8 lane E1, 5f02fe9, Worker.js c176ce31):
- V05 and V41: FIXED, B31. Gate: the two case files HELD, V06 HELD in both browsers.
- V14 (a "shared" consumer reads a "transfer" producer's frames and does not throw): text (Q-R3), not a code change. The README says that `mode: "shared"` throws when THIS side cannot share and does not check the other end; read `mode` of a consumer after the first frame.
  A "shared" producer that only "transfer" consumers heard keeps `mode` `"shared"` and gets `false` from `produce()`.
**Closed, 2026-12-21** (wave 8 lane E4, Worker.js a33c42e0): the nine canvas rows (V07, V08, V09, V11, V12, V13, V15, V23, V24), by B32. Gates: their nine case files HELD (`w8/E4/b2/gates-run/gates/V07.txt` and the eight next to it), WT-canvas.mjs 32 checks, 0 bad (`WT.txt`), cv.mjs c1 to c7, and the W8-E2, W8-E3 and W8-E4 tests of test/Worker.test.js. V34's comment in Worker.js: closed by the same file.
**State.** OPEN for the rows not marked CLOSED. No canvas row is OPEN any more. Q-A4 is closed by Q-R4 (the onCanvas() callback runs again; A29, A30, B32), Q-R5 holds (a pause reaches onVisibility()).
**Source.** `.handoff/audit-w6b/verify/VERDICTS.md` sections 3, 5, 7 and 8.
**Reopen only if:** a row is closed without its case, or a test after it, as the gate; for V05 that is both of its
programs, with produce() in shared mode still at 0 allocations.

### F20. terminate() stops half way when a consumer cannot copy its positions

**Found.** 2026-12-15, by reading, the review of 67d4065. seal() allocates 384 bytes (`new Int32Array(96)`)
for each attached consumer on the handle, after it has freed the id. If that throws, the error leaves terminate() and the
lanes behind it are not retired.
**Evidence.** 2026-12-16, Node v26.8.2, one run, host QUIET, three attached consumers, the first such allocation made to
throw: RangeError out of terminate(). The worker is stopped and the pending call() rejected; the ids of the other two lanes stay taken. destroy() throws
the same way and `destroyed` stays false. Calling either one again finishes it. Each consumer still delivered its record.
**State.** FIXED, B30 (wave 8 lane A, 248426c, Worker.js a91fa9d2). Gate: the schedule of seal.mjs: terminate() and destroy() finish, every lane is retired, `destroyed` is true. It was OPEN, left for the next release (Q-T2, maintainer, 2026-12-16): it takes a failed allocation of 384 bytes. By reading, the first lane's listeners stayed on the handle
until destroy() had finished, and its STATE word was not set.
**Source.** `.handoff/lanes-w6c/W/probe/seal.mjs`, `seal.out`, `run.out` (section "seal"); `.handoff/lanes-w6c/U/NEXT-U.md`; see B30.
**Reopen only if:** see B30.

### F21. frameChannel() on a destroyed handle does not throw

**Found.** 2026-12-16, lane W (B20). spawn() and mailbox() throw there.
**Evidence.** 2026-12-16, Node v26.8.2, ca947a41, one run: handle.frameChannel() after destroy() returns a producer whose produce() is true, and a consumer (S8).
**State.** FIXED, B29 (wave 8 lane A, 248426c). Gate: W8-F21-1 to -4; a channel built between terminate() and spawn() works (W8-F21-3). It was OPEN, left for the next release (Q-T2, maintainer, 2026-12-16).
**Source.** `w7/D/probe/out1/docs-ca947a41.txt`; `.handoff/lanes-w6c/W/probe/run.out`; see B29.
**Reopen only if:** see B29.

### F22. A ring producer built before the old one's dispose() can stop for good (regression of 72136e0)

**Found.** 2026-12-16, review of wave 7 lane D; reproduced by its own probe. Two ring producers of one size on one transport, the consumer kept: both send frames, then the old
one is disposed. From then on every produce() of the new one threw "Cannot perform Construct on a detached ArrayBuffer".
**State.** FIXED, B27 (wave 7 lane F, Worker.js 6e2f80b2; RULED by the maintainer, 2026-12-16: fixed before the release). The first evidence: `w7/D/probe/overlap.mjs`, `w7/D/probe/out1/overlap-*.txt`, `w7/D/probe/rv2/`.
**Source.** See B27.
**Reopen only if:** see B27.

### F23. Two ring consumers alive at once on one transport can stop the channel

**Found.** 2026-12-16, main session, beside F22: the other end's case. Both consumers get every frame, and at the next one both send the last buffer back. The second send meets a detached buffer and throws, uncaught,
in the message handler, before it takes the new frame: that consumer stays on the detached one and throws at every later frame, and once the old one is disposed nobody sends a buffer back and `produce()` soon returns `false`.
With `count` 2 it also stops when no frame arrived while both lived (`w7/T/q1/b.txt`), with no error: the old one's `dispose()` loses the buffer it held, and the next one has already said hello (B24). The mechanism is by reading.
**Evidence.** 2026-12-17, Node v26.8.2, Chromium 151.0.7922.34 and Firefox 153.0, one run each, the same counts in all three, correctness only (`w7/T/probe/oc.js`, `out/oc-node.txt`, `out/oc-browser.txt`). 24 cells: `count` 2 and 3; 0, 1 or 3 frames before; 0, 1, 3 or 8 frames while both
live; then the old one is disposed and 20 frames follow. Stopped: 14 of 24 on 6e2f80b2, ca947a41 and 1.4.0, 2 of the 14 with no error. The old one never disposed: the new one stays on a detached frame in 24 of 24 on all three builds, while `produce()` refuses nothing and the old one reads on (`w7/T/q1/a.txt`, Node). The old one disposed BEFORE the next is built: 0 of 24 on
6e2f80b2 and ca947a41 (8 on 1.4.0: the lost buffers of B24). Every consumer disposed and another built: works in 14 of the 14 on 6e2f80b2 and ca947a41, in 0 of 14 on 1.4.0; with a new producer as well 24 of 24 on 1.4.0. On a bare `{ send, onRaw }` 6e2f80b2
reads like 1.4.0 (`out/oc-more.txt`, Node only). Consumers that run shared: 0 of 24 stopped in each row, with mode "shared" in all three hosts, with "auto" in Node.
Over a real handle and worker, 6e2f80b2, both browsers, both directions, 16 cells each: the same; consumers in the worker: each error also reaches `onError` and rejects the pending `call()` (`out/oc-handle.txt`). Main's first run of 2026-12-16 (`w7/main/overlap-consumer*.txt`), run again: the same.
The advice in the docs, tried on random schedules, Node only, 6e2f80b2: both disposed, then another built, 0 bad of 3,000; the old one disposed before each build, 0 bad of 2,000 (`w7/T/q1/a.txt`).
**State.** FIXED, B28 (wave 8 lane A, 248426c, Worker.js a91fa9d2). Gate: the overlap row of oc.js at 0 of 24 in Node, Chromium and Firefox. It was OPEN, fix in the next release (Q-C1, RULED by the maintainer, 2026-12-16: "Warn now, fix next").
**Source.** `w7/T/probe/`; `w7/main/overlap-consumer.mjs`, `overlap-consumer-cure.mjs`; see B28.
**Reopen only if:** see B28.

### F24. mailbox slab lane: after a failed slabView() the consumer gets records without their payload

**Found.** 2026-12-19, by reading (F20 planner), then run by QA. Not from wave 8: 9ee37b9a (1.5.0) gives the same output. When the slab view cannot be made at the attach, the error reaches the transport, but `pv` is
already set and `sv` is null. The consumer says `attached` true, the first record comes over the fallback, its ack says attached, and the producer goes over to shared memory. From then on `onRecord` gets `view === null`.
**What the user sees.** A callback that reads the view: every drain() throws, the record is not consumed, push() returns FULL after 4 (capacity 4). A callback that reads only the fixed words: 11 of 12 payloads lost, no error.
It also comes without a patched constructor, when the offer is handled near the stack limit: 11 of 496 tries on a91fa9d2, 9 on ff9a4777 (1.6.0, 2026-12-22); the count moves with V8's compile state.
**Evidence.** Node v26.8.2, one run each: `w8/A/qa/slabview.mjs`, `w8/A/qa/slabview-a91fa9d2.log`, `w8/A/qa/slabview-9ee37b9a.log`. No browser was run.
**State.** FIXED, B40 (wave 9 lane E, Worker.js 64dc30e0). Gate: W9-F24-1 to -10 and slabview.mjs. It was OPEN, fix in the next wave (RULED by the maintainer, 2026-12-20).
**Gate of a fix.** slabview.mjs: no null view in either row, and no ack that says attached.
**Reopen only if:** see B40.

### F25. frameChannel ring: dispose() inside fill() still sends the frame, and a throw after it keeps a buffer (R8, N-07)

**Found.** 2026-12-21, audit-w8 round 3 (R8, VERY LOW; "transfer" the same in 1.5.0). decisions/0001 W8E-F4 and Worker.d.ts said a dispose() inside fill()
makes that produce() false. The ring producer's produce() sends after fill() without reading `disposed`, and its catch puts the buffer
back into the emptied pool. A shared producer returns false (F024 HELD).
**Evidence.** `.handoff/audit-w8/verify/cases/V08-ring-dispose-in-fill.mjs`, `N021-fc-ring-dispose-in-fill-reduced.mjs`: a "transfer" producer and an "auto" one that
went to the ring: produce() true and the consumer gets the frame after dispose() inside fill(); dispose() then a throw: the disposed producer keeps 1 buffer. 3 of 3 Node versions
(VERDICTS.md section 3, R8).
**State.** FIXED, B36 (wave 9 lane E, Worker.js ab4be794). Gate: W9-E-1 and W9-E-1b. It was OPEN, shipped as a limit (Q-V6, 2026-12-21).
**Gate of a fix.** V08 / N021: produce() false and no frame after dispose(); no buffer kept on a throw. Candidate X8 in `.handoff/audit-w8/verify/fix/mkfix.py`
(`if (disposed) return false;` before the send, the catch rethrows without keeping the buffer when disposed); tested in Worker.fixall.js: V08 and N021 HELD.
**Reopen only if:** see B36.

### F26. frameChannel ring: a consumer built after one whose onFrame throws loses the frame it holds (R9, N-02)

**Found.** 2026-12-21, audit-w8 round 3 (R9, LOW; 1.5.0 is worse: DataCloneError, no recovery). The first consumer's take() recycles the shared buffer before its onFrame
throws and the throw ends the dispatch, so the next consumer keeps a detached buffer: read() has length 0 and readInto() throws a TypeError until the next frame.
**Evidence.** `V09-overlap-onframe-throw.mjs` (a transport that stops the walk at a throw, as WorkerHandle._onMessage does), 3 of 3 Node versions;
N128 shows it over a real Worker in both browsers, so it is not the transport; frame 3 reaches both again (VERDICTS.md section 3, R9).
**State.** FIXED, B37 (wave 9 lane E, Worker.js ab4be794). Gate: W9-E-3 and -8. It was OPEN, shipped as a limit (Q-V6, 2026-12-21).
**Gate of a fix.** V09 / N022 readInto: false, no TypeError. Candidate X9 in `.handoff/audit-w8/verify/fix/mkfix.py`
(`if (display === null || display.byteLength === 0) return false;` in readInto()); tested in Worker.fixall.js: V09 and N022 HELD. read() would still return an empty view.
**Reopen only if:** see B37.

### F27. frameChannel counters: the switch to the ring at exactly 2^32 frames, and a lag of 2^31 to 2^32 - 1 (R13, N-10)

**Found.** 2026-12-21, audit-w8 round 3 (R13, VERY LOW), by simulation: FRAMES set through the offered memory, then only engine code. (a) toRing() takes "a frame was
published" as `sent !== 0` with sent = FRAMES: at exactly 2^32 frames nothing is sent again, yet RESENT is set, so a shared consumer that follows counts one dropped frame too few
(N023: dropDelta 2 for 3 missed). (b) read() and readInto() take `(f - base) | 0`: a consumer whose lag is 2^31 to 2^32 - 1 frames (mod 2^32) adds nothing to `dropped`.
**Evidence.** `V13-frames-2p32.mjs`: control (1 frame) and 2^31 resend, 2^32 does not; dropped 0 for a lag of 2^31 + 2. `N023-fc-2p32-toRing-and-lag-reduced.mjs` (VERDICTS.md section 3, R13).
Reach: a lag of 2^31 frames, 36 min at 1 M frames per second (a lag of 2^32 or more reduces mod 2^32 first).
**State.** FIXED, B38 (wave 9 lane E, Worker.js ab4be794). Gate: W9-E-4 to -6b. It was OPEN, shipped as a limit (Q-V6 / Q-V7, 2026-12-21).
**Gate of a fix.** V13's lag line (dropped 0 for 2^31 + 2), N023. Candidate X13 in `.handoff/audit-w8/verify/fix/mkfix.py` (`(f - base) >>> 0` in both reads; `letGo(sent !== 0 ? 17 : 1)`);
tested in Worker.fixall.js: frame-switch 20 of 20, boundary 11 of 11. X13 does not make a switch at exactly 2^32 frames send the frame: FRAMES is 0 then.
**Reopen only if:** see B38.

### F28. frameChannel: a ring frame never read is not counted in `dropped` at the move to shared memory (R15, N-12)

**Found.** 2026-12-21, audit-w8 round 3 (R15, VERY LOW; 1.5.0 the same). On the move from the ring to shared memory the consumer drops `display` without counting it when it was
never read; the shared-to-shared move and the shared-to-ring follow do count.
**Evidence.** `V15-ring-unread-to-shared.mjs`, `N024-fc-ring-unread-to-shared.mjs`: dropped 0, want 1 (VERDICTS.md section 3, R15).
**State.** FIXED, B39 (wave 9 lane E, Worker.js ab4be794). Gate: W9-E-7. It was OPEN, shipped as a limit (Q-V7, 2026-12-21).
**Gate of a fix.** V15 / N024. Candidate X15 in `.handoff/audit-w8/verify/fix/mkfix.py` (before `display = null` at the move to shared: `if (was === null && display !== null && !readSinceSwap) dropped++;`);
tested in Worker.fixall.js: V15 and N024 HELD. N025's count moves 3 -> 4 (correct, x15 run).
**Reopen only if:** see B39.

### F29. frameChannel: produce() inside the bye of a producer that never published sends an all-zero frame

**Found.** 2026-12-22, review of wave 9 lane E. `toRing()` reads `sent` again after `letGo()`. User code that calls `produce()` during a synchronous bye raises it from 0, and the switch then sends slot 0, a frame nobody produced.
**Evidence.** 2026-12-22, `.handoff/lanes-w9/E/review-e4/cases.mjs` row byeProduce, one run: the consumer gets the user's frame, then an all-zero one; the same on ff9a4777 (1.6.0) and ab4be794. Seen on a synchronous bus only. By reading, a real Worker does not reach it.
**State.** OPEN, VERY LOW.
**Gate of a fix.** byeProduce: the consumer ends on the user's frame and the producer sends one buffer.
**Reopen only if:** a program calls `produce()` from a listener of a transport whose `post()` delivers inside the call.

### F30. mailbox: a producer constructor whose view throws leaves its id "already live"

**Found.** 2026-12-22, wave 9 lane E (F24): a view that the producer constructor cannot make throws with the id still taken: every later producer with that id on that transport is refused.
**Evidence.** 2026-12-22, Node v26.8.2, `probe-f24/p3.mjs`: seen with patched views. A lead: 1 of 1475 ids stayed taken in one unpatched stack sweep whose log was overwritten; not seen again (law 5).
**State.** OPEN, VERY LOW. Left out of B40 (Q-F24-2).
**Gate of a fix.** after a failed constructor the same id can be built again.
**Source.** `.handoff/lanes-w9/E/NOTES-F24.md`, `.handoff/lanes-w9/E/probe-f24/`, `.handoff/lanes-w9/E/review-f24/`.
**Reopen only if:** it is seen with the native views.

### F31. mailbox: a `then()` that throws before it queues stops a watched lane for good

**Found.** 2026-12-22, wave 9 lane E (F24): a `Promise.prototype.then` that throws before it queues its callback leaves `due` true: that watched lane never wakes by itself again.
**Evidence.** 2026-12-22, Node v26.8.2, `probe-f24/p2.mjs det watched`: no wakeup in 32 of 32 rows, on ff9a4777 and after B40. Not seen with the native `then`.
**State.** OPEN, VERY LOW. Left out of B40 (Q-F24-2).
**Gate of a fix.** after one such throw the lane still delivers without a `drain()`.
**Source.** `.handoff/lanes-w9/E/NOTES-F24.md`, `.handoff/lanes-w9/E/probe-f24/`, `.handoff/lanes-w9/E/review-f24/`.
**Reopen only if:** it is seen with the native `then`.

### F32. mailbox: a stack overflow before the first line of the offer handler loses the offer

**Found.** 2026-12-22, wave 9 lane E (F24): the offer is lost and `push()` stays FULL for a producer whose window is closed.
**Evidence.** 2026-12-22, Node v26.8.2, p2, one run per build: 16 of 496 in each C (hello lost) and G (second producer) push group, manual and watched, on ff9a4777 and on b6418c41.
**State.** OPEN, VERY LOW.
**Gate of a fix.** the p2 rows "offer handler never entered" read 0.
**Source.** `.handoff/lanes-w9/E/NOTES-F24.md`, `.handoff/lanes-w9/E/probe-f24/`, `.handoff/lanes-w9/E/review-f24/`.
**Reopen only if:** it is seen away from the stack limit.

### F33. mailbox: a stack overflow before the first line of the `lw:mb:rec` handler loses one record

**Found.** 2026-12-22, wave 9 lane E (F24): one accepted record is lost while `push()` returned 0.
**Evidence.** 2026-12-22, Node v26.8.2, p2, one run per build, 1,476 tries each: ff9a4777 8 manual and 10 watched, b6418c41 10 and 9.
**State.** OPEN, VERY LOW.
**Gate of a fix.** every record that `push()` accepted arrives, or the lane fails closed (law 1).
**Source.** `.handoff/lanes-w9/E/NOTES-F24.md`, `.handoff/lanes-w9/E/probe-f24/`, `.handoff/lanes-w9/E/review-f24/`.
**Reopen only if:** it is seen away from the stack limit.

### F34. mailbox: a watched lane whose `poke()` itself has no stack needs one `drain()`

**Found.** 2026-12-22, wave 9 lane E (F24): no pass is queued, so the lane does not wake by itself until a `drain()` is called.
**Evidence.** 2026-12-22, Node v26.8.2, p2, one run per build: 4 of 496 on b6418c41 and 8 on ff9a4777 (frame sizes, by reading) in the watched groups C (hello lost) and G (second producer).
**State.** OPEN, VERY LOW.
**Gate of a fix.** those rows need no `drain()`.
**Source.** `.handoff/lanes-w9/E/NOTES-F24.md`, `.handoff/lanes-w9/E/probe-f24/`, `.handoff/lanes-w9/E/review-f24/`.
**Reopen only if:** it is seen away from the stack limit, or one `drain()` does not heal it.

### F35. mailbox (a lead): with no microtask between the operations a lane can end FULL for good

**Found.** 2026-12-22, wave 9 lane E (F24): by the review of B40: a consumer is disposed, `push()` returns 0 with nobody listening, a new consumer is built in the same turn, so the delayed bye is skipped and that credit never returns. `decisions/0002` said that in the same block the lane is kept; its item 6 now names this case.
**Evidence.** 2026-12-22, Node v26.8.2, `review-f24/`: 42 of 20,000 fault-free random schedules ended FULL for good, the same on ab4be794 (1.6.0's mailbox code); 2 were traced. Hand-pumped and synchronous buses only.
**State.** OPEN, a lead, VERY LOW.
**Gate of a fix.** the traced seeds (900188, 900194) do not end FULL.
**Source.** `.handoff/lanes-w9/E/NOTES-F24.md`, `.handoff/lanes-w9/E/probe-f24/`, `.handoff/lanes-w9/E/review-f24/`.
**Reopen only if:** it is seen over a real Worker.

### F36. frameChannel: a consumer that cannot make its views reads nothing, and the producer is not told

**Found.** 2026-12-22, the prerelease audit of 1.6.1 (audit-w9, FB-1, U1, U2), re-derived by its verify session: the consumer's constructor of a view of the shared memory throws where the offer arrives, before the consumer has answered; only a consumer that refuses makes an `"auto"` producer go to the ring, or a `"shared"` one return false, so here produce() returns true and nobody reads. The throw also ends the handle's walk, so a second consumer built before the offer misses it.
**Evidence.** 8c37fbbe, the same on 1.6.0: `.handoff/audit-w9/final/verify/cases/` V101 (a producer in a real thread: produce() true 20 of 20, read 0 of 20), V304 (the same in Chromium 151 and Firefox 153), V105 (the second consumer, 0 of 5), V104 (at a move, 0 of 10): all with a simulated fault. V103b, no patched constructor, at the stack limit on a transport that keeps a listener's error: 22 of 548 channels dead with the producer built last, 53 of 557 with the consumer last (Node 26). The way back, dispose() and build again, works in 18 of 18 rows (V102).
**State.** OPEN, LOW, shipped as a limit: RULED 2026-12-22 "Ship and document"; README, llms.txt and Worker.d.ts name the failure and the cure.
**Gate of a fix.** V101, V105 and V304.
**Candidate, not reviewed.** `.handoff/audit-w9/final/verify/fix/Worker.FB1.js` (eea8ffc6, 9 lines more): the consumer refuses the memory as a "transfer" consumer does and throws the same error. V101, V105 and V304 hold with it. It does not cure a header view that fails every time (V106) or at a move (V104), nor the stack limit (22 of 548, unchanged).
**Source.** `.handoff/audit-w9/final/verify/VERDICTS.md`, section 3.
**Reopen only if:** a program meets it without a failed allocation or the stack limit.

### F37. mailbox: after a failed attach to a replacement producer the consumer's `mode` still reads "shared"

**Found.** 2026-12-22, the prerelease audit of 1.6.1 (audit-w9, U3), by reading: PLAUSIBLE. serve() throws before it sets `mode`, so the value of the producer before stays.
**Evidence.** 2026-12-23, 94848612, Node v26.8.2, one run with a simulated view fault: an "auto" consumer reads `mode` "shared" with `attached` false after the fault and after a drain(), until the first record comes as a message; then "transfer". Its producer reads "auto" all the time. No record is lost (2 of 2). With mode "shared" the same values, and "shared" is then also the configured one.
**State.** OPEN, VERY LOW, a question of wording: Worker.d.ts says "the configured mode until the two ends have agreed", which does not speak of a second producer. Not put to the maintainer.
**Gate of a fix.** a ruling on what `mode` reads there; then W9-F24-2's rows ask for it.
**Source.** `.handoff/audit-w9/final/verify/VERDICTS.md`, section 3; `.handoff/lanes-w10/T10/probe/u3.mjs`, `ev/u3.log`.
**Reopen only if:** a program decides by `mode` and not by `attached`.

### F38. mailbox: when onRecord and a late answer both throw in one drain(), the user's error is replaced

**Found.** 2026-12-22, the same audit (U5), by reading: PLAUSIBLE. An offer whose handler threw before serve() waits; the next drain() answers it in its `finally` (B40), and an error there replaces the one that onRecord threw.
**Evidence.** 2026-12-23, 94848612, Node v26.8.2, one run with two simulated faults: drain() throws the second error and not the user's; the record was not consumed, so the next drain() gives it, and the user's error, again; no record is lost (2 of 2). Without the second fault the user's error comes out at once. Not seen without simulated faults (law 5): no stack sweep was run.
**State.** OPEN, VERY LOW: an error comes one drain() late. New since 1.6.0 (the branch is B40's).
**Gate of a fix.** the probe: the first drain() throws the user's error, and the producer still gets its answer.
**Source.** `.handoff/audit-w9/final/verify/VERDICTS.md`, section 3; `.handoff/lanes-w10/T10/probe/u5.mjs`, `ev/u5.log`.
**Reopen only if:** a program meets it without a simulated fault, or a record is lost by it.

### F39. mailbox: past 2^30 records push(), pushSlab() and drain() allocate where a small integer has 31 bits

FIXED in 1.7.1 (2026-12-29): see B51.

### F40. mpmc(): a push() that hits the stack limit after it has registered the ticket throws and loses its slot

FIXED in 264bf81: see B43.

### F41. mpmc(): a burial that the stack limit cuts short leaves a handle that can never join again

FIXED in 264bf81: see B44.

### F42. frameChannel: a fill() that calls produce() on its own channel lets a reader take a mixed frame

FIXED in 1.7.1 (2026-12-28): see B50.

### F43. mpmc(): a worker that delivers a job again keeps a wake that was meant for another job

FIXED in 345f313: see B45.

### F44. mpmc() on shared memory: a loop cut short by the stack limit can give two jobs one slot

FIXED in 2f1f4f2: see B46.

### F45. mpmc(): a late `lw:mq:end` can end the end of a new worker

FIXED in 2f1f4f2: see B47.

### F46. mpmc() without shared memory: an end whose request for jobs fails twice never asks again

FIXED in 5dfa7a6: see B48.
