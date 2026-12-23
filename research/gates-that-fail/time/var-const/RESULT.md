<!-- scrubbed copy: nickname of an outside agent x1 replaced by a <placeholder>; nothing else changed -->
# TDZ-VAR-STUDY: verification result (2026-12-12 / 13)

Target: audit/2026-12-12/<antigravity>/TDZ-VAR-STUDY.md (private copy, HEAD 1eb1be8, Worker.js sha256 bdb10386).
Node v26.8.2, V8 14.6, Apple M4 Pro, lite-utils 1.5.2. No file outside this folder and the private copy was changed.

Summary: the byte counts are right. The study never timed anything, and calls bytes "wins" and "regressions". Timed, the
mailbox difference at TurboFan is not resolved from A/A noise. Its advice for Worker.js today (change nothing) is right.

## Commands (R = private copy, O = this folder; all under ql-wait-run.sh)
    bash O/scripts/batch1.sh R O          untimed; host PRELIMINARY (load1 17.06), irrelevant to byte counts
    bash O/scripts/batch2.sh R O          untimed; host PRELIMINARY (load1 10.96)
    bash O/scripts/timed-inner.sh R O     timed run 1; host PRELIMINARY (load1 2.84)  -> raw/timing.txt
    bash O/scripts/timed2-inner.sh R O    timed run 2; host QUIET (load1 2.05)        -> raw/timing2.txt
Summaries: raw/run-all.out, raw/bytecode-summary.txt, raw/opt-summary.txt, raw/size-summary.txt, raw/inl-crosstf.txt.
Timing method: one fresh process per sample, variants interleaved with rotated order, paired ratio to live `var`,
byte-identical A/A copy, must-fail CONTROL (two redundant Atomics.load per record per side). One host only.

## Re-run against RESULTS.txt
Every number is equal. One verdict differs: crossTF code size read SAME here and NO-VERDICT there (so EXP 1c ends DIFF, not
NO-VERDICT). In 3 more tries it read NO-VERDICT 3 times; the drift is in TurboFan too (376 / 368 B), not only Maglev.

## Claims
| id | claim | verdict | measured vs theirs | reason |
|---|---|---|---|---|
| T-01 | uncaptured locals: 0 B in all tiers | PARTLY | 59/59, 36/36, 55/55 equal; but `let x;` 22->24, in a loop 50->52, switch-case let 29->43 (1 hole check) | true for the 3 shapes tested, not "0 B" as a rule |
| T-02 | 2 B per distinct captured name per path, repeats elided | CONFIRMED | push 7 names = +14; drain 12 = +24 | names read from bytecode |
| T-03 | closureBefore / Hoisted 66->78, Maglev and TF equal | CONFIRMED | same | |
| T-04 | closureAssign 55->63, ML 952->1224, TF 328->624 (+90.2%) | CONFIRMED, overstated | same | code up to `ret` grows 200->240 B; the other +256 B come after `ret` (mostly cold throw stubs). Time +4% / +6% |
| T-05 | push 204->238 = 14 TDZ + 20 BlockContext | CONFIRMED | same; 10 widened reads | |
| T-06 | push SP 1336->1792, ML 1644->1872, TF 1068->1304 | CONFIRMED | same | code up to `ret` 668->704 B |
| T-07 | drain 273->297, SP 1792->2480, ML 2880->3392, TF 1696->2312, 8 live checks | CONFIRMED | same; 8 names + `seen` | |
| T-08 | flat `let` isolates PURE TDZ (push TF +360) | REFUTED | clean TDZ-only variant: push 216 B, ML 1856, TF 1296 (+228) | flat also makes `slow` mutable; that alone costs +48 B TF in var code |
| T-09 | nested BlockContext = DOUBLE penalty | PARTLY | TDZ-only -> const: Ignition +22, SP +96, ML +16, TF +8 B | real in bytecode, nearly gone in TF |
| T-10 | (implied) `const` rather than `let` matters inside the factory | REFUTED | all-`let` in place: push identical in every tier; drain equal but ML 3400 / TF 2304 | V8 looks at reassignment, not the keyword |
| T-11 | module const beats module var: 48->54, ML 428->368, TF 292->216 | CONFIRMED | same; constants folded, no context loads | time -29% (1.555 -> 1.109 ns) |
| T-12 | moduleReads TF 348->360, so a mutable module `let` is worse | PARTLY | size same; but the let/const side is 15% FASTER | mixes 3 consts with 1 let. Isolated (2 mutable): let +7.3% (1.645 -> 1.766 ns, 20/20) |
| T-13 | loopCapture 52->113 | CONFIRMED, not a fair pair | same | different programs: var gives [4,4,4,4], let [0,1,2,3] |
| T-14 | crossMaglev 93->103 flips a Maglev inline | CONFIRMED | same; caller ML 1324->1056 | made to sit on the limit; TF inlines both sides, 708 = 708 |
| T-15 | crossTF crosses the TF 75 B limit | PARTLY | 75->85 | no decision changes at one call site (int or double); the HeapNumber rule never applied (has_heapnum_param 0). With 15 sites 12 vs 10 inlined, from the 920 B budget |
| T-16 | crossTF jitter is Maglev, from ASLR | PARTLY | ML 612/620 and TF 368/376 | cause not shown by the study or by me |
| T-17 | round budget 748->806, same decisions | CONFIRMED | same; trace shows push + one drain inlined | |
| T-18 | 0 deopts on both sides | CONFIRMED | same | |
| T-19 | fbGate 56->65, makeMailbox 2296->2449/2471 | CONFIRMED | same | omits fbDrain 114->139 |
| T-20 | mailbox and frameChannel have 0 hole checks | CONFIRMED | 0 in push, drain, produce x2, read, readInto; 0 let/const lines | also 0 in the worker-side runtime source |
| T-21 | every other check is module const or a cold WorkerHandle method | REFUTED | 26 checks in Worker.js; two are `(fn) => fn(data)` and `(fn) => fn(data.d)` in _onMessage | that is the main-thread receive path. `bindCanvas` does not exist (it is adoptCanvas) |
| T-22 | send 125->123, post 74->72 (ML +16), call 189->175, on 84->81, buildSource 130->128, defineWorker 58 | CONFIRMED | same; post ML +16 also over 10 runs | |
| T-23 | const NO_TRANSFER is folded | CONFIRMED | TF embeds the array; var loads it from the module context; both 888 B | var post 1.147->1.405 ns with a stub worker (+22%, 20/20) |
| T-24 | driver `let seen` leaks a check into drain | CONFIRMED | `var seen`: drain TF 1696->1596 | bench driver only |
| T-25 | const/let "regresses all four tiers across the board" | PARTLY | bytes yes; time below | |

## Timing (median ns per record; paired ratio to var; run 1 / run 2)
| lane | var ns (run 2) | A/A | const+let | CONTROL |
|---|---|---|---|---|
| push, default tiers, 20 rounds | 18.50 | 1.002 / 1.008 | 1.012 / 1.016 | 1.497 / 1.507 |
| drain, default tiers, 20 rounds | 5.96 | 0.997 / 1.003 | 1.004 / 1.000 | 2.571 / 2.560 |
| push, Maglev top, 8 / 16 rounds | 21.64 | 1.050 / 1.001 | 1.067 / 1.031 | - |
| drain, Maglev top | 6.43 | 1.002 / 1.001 | 1.003 / 1.005 | - |
| push, Sparkplug top | 97.57 | 0.997 / 1.001 | 1.052 / 1.040 | - |
| drain, Sparkplug top | 38.12 | 0.996 / 1.004 | 1.020 / 1.020 | - |
Default tiers: not resolved (run 2 10-90% bands: const push 0.976..1.067, A/A 0.957..1.065). Sparkplug-only: a real 2-5%.
post(): the A/A copy itself reads 2% faster in both runs, so that lane has a ~2% placement bias.
Same-thread lanes, stub transport. No cross-thread run and no real postMessage cost was measured.

## Recommendations
| id | recommendation | verdict | why |
|---|---|---|---|
| R-1 | change nothing in mailbox / frameChannel | DO IT (no work) | 0 checks left |
| R-2 | keep NO_TRANSFER and WORKER_RUNTIME `const` | DO IT (no work) | var post is slower in both runs |
| R-3 | do not convert factories from var to const/let in a cleanup | DO IT, reason corrected | no benefit, larger code, 2-5% in Sparkplug-only code; NOT a measurable TurboFan loss |
| R-4 | use `var` for ALL captured bindings in hot factories, above all inside if / for | ONLY IF no closure captures a per-iteration loop binding | in loops var changes behaviour; a var set in a loop or assigned after declaration also loses the immutable slot |
| R-5 | module constants `const` | DO IT | T-11 |
| R-6 | mutable module state on hot paths `var` | ONLY IF a hot function reads it | +7% on a 1.6 ns micro; Worker.js has no such binding |
| R-7 | `var seen` in bench driver.mjs | DO NOT, for now | changes the code-size reading of drain and the driver hash old results carry; bytecode of push / drain is unchanged, so no gate gains |
| R-8 | plain locals: write what is clearest | DO IT | costs at most a few bytes (T-01) |

## Errors and overstatements, most important first
1. No timing anywhere, yet bytes are reported as wins and regressions. moduleReads shows why that fails: larger code, 15% faster.
2. Rule 4.1 recommends var inside `for` without saying it changes what closures capture.
3. The "pure TDZ" variant is not pure (T-08).
4. The TurboFan percentages are mostly cold throw stubs after the return (push: +36 of +236 B come before `ret`).
5. The list of remaining checks misses the receive path and names a method that does not exist (T-21).
6. "Double penalty" holds for bytecode only (T-09).
7. The 75 B TurboFan limit is flagged repeatedly but never shown to change a decision (T-15).

## Not verified
Cross-thread throughput, real postMessage, other Node versions, other CPUs, the cause of the 8 B jitter.
