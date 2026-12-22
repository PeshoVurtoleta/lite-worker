<!-- scrubbed copy: nickname of an outside agent x1 replaced by a <placeholder>; nothing else changed -->
# Verdicts on audit/2026-12-12/<antigravity> (checked 2026-12-12/13)

Worker.js bdb10386, HEAD 1eb1be8, node v26.8.2, M4 Pro. No package source, test or doc was changed.
Detail: findings/ (batch.out, batch2.out, b3l.out, t-*.txt), tdz/RESULT.md, laneb/RESULT.md, resources/RESULT.md.
Findings batches ran on a PRELIMINARY host (correctness only). Lane B timing and TDZ run 2 ran QUIET.
All timing here is one host: PRELIMINARY as evidence, never a doc claim.

## FINDINGS.md
| id | verdict | what I measured | action |
|---|---|---|---|
| F-01 | CONFIRMED (plan defect, not shipped) | literal AD14 guard in the real fbDrain: 14 of 123 tests fail, 1 record per drain, no ack | delete the guard (123/123) or `dead || spv !== null` (123/123). AD14 already nulls hc/spv on dispose |
| F-02 | CONFIRMED | gen 2 / 0 / -1 attach; fix naks them, 123/123. Today's producer sends only gen 1 | adopt, outside B3-L |
| F-03 | CONFIRMED | pending 1, payload pinned, event loop held 2001 ms | adopt the catch/finally variant. NOT post-before-register: hangs on a synchronous reply. Real DataCloneError, mocked Worker; worker-side half read only |
| F-04 | CONFIRMED | gate rc 1 (61.3 > 40 KiB); check rc 127 (no tsc); gc-gate has no mailbox lane | maintainer sets the budget |
| F-05 | CONFIRMED | push wrong map (@71; audit says 51), drain @133, @166 | see Q-P1 |
| F-06 | CONFIRMED, little value | push 204, drain 273, round@TF 748/920; the new check is equivalent, 273 -> 266, drain still not inlined | optional tidy-up |
| F-07 | CONFIRMED | boxed double per op: gate 0.00 B/op pass, 122 scavenges in 8M ops (clean 0). Limit already stated in 0003 T-04 | adopt a transient lane with a must-fail control |
| F-08 | symptom CONFIRMED, cause REFUTED | survivors are only pt/ct pairs from scattered cycles, never prod/cons. Old 29/200 fail; yield-first 1/200; extra settle() 0/200 | use the extra settle(); combining both is untested |
| F-09 | CONFIRMED by repro (forgery, FRAMES wrap) and reading (rest) | past 2^31 hasNew stays false while read() works | low priority. Do NOT swap getBoundingClientRect for contentRect (300x150 vs 200x100 under scale 1.5) |
| F-10 | CONFIRMED by reading | constant: fillStyle, strokeStyle, shadowColor, lineWidth. shadowBlur toggles in each frame and must stay | adopt for Bd |
| F-11 | CONFIRMED by reading | README 80 tests / 11 tiers -> 123 / 15; CHANGELOG 40 -> 83; WorkerPool swallows terminate() throws | adopt for Bd |

## ADVICE.md
| wave / item | verdict |
|---|---|
| Lane A: watch 460 / 920 budgets | CHECKED: B3-L push 204 -> 251, round@TF 795/920, no inline lost |
| Lane A: keep F-02 out of B3-L | ADOPT |
| Lane B: split slab | ONLY IF M-06 / M-D5b / D3 are reopened BEFORE B5a. 0.29-0.36 of CAS time in spin, ~0.75 slow. Word-at-a-time claim: 0.39-0.43 / 0.74-0.77 inside D3's regions |
| Lane B: free once per drain | DO NOT: HEAD advances per record, the producer can see SLAB_EXHAUSTED |
| Lane B: transfer [buf] above 64 B | ONLY IF B5 copies into a fresh buffer anyway; the "no externalization" reason is wrong on Node (source reading) |
| Lane B: no waitAsync timeout | ADOPT as a Node finding: 448-456 ms stall there, none seen in Chromium 156 (one hidden-tab run) |
| Lane B: --cpu-prof of Q4 | ONLY IF a timeout / no-timeout A/B leaves doubt |
| Lane B: open-loop pacing | ADOPT (Q4 already does) |
| Lane B: Q-P1 one type branch in push() | ADOPT: i32-only 0.99-1.02; mixed 0.76-0.93 of today's time; ties or beats two bodies |
| Lane B: Q-W3 retire wake | DO NOT AS WRITTEN: 8,738 of 20,000 lanes asleep forever, and a last record skipped. Fixed order 0 / 20,000: ARMED=1, check TAIL, waitAsync, THEN read STATE; if retired: disarm, self-notify, drain once more |
| Lane B: Q-W1 watch() | ONLY IF it has an epoch (stop + watch leaves 2 waiters) and M-07 is amended for a library-owned loop |
| Lane B: Q-W4, Q-B4 | ADOPT, by reading only |
| Lane C: rejected-GEN case in L8 | ADOPT with F-02 |
| Lane D: fix F-01, record AD12 claims, 0 deopts on hc | ADOPT; 0 deopts confirmed on the real drain() |
| Lane E: references, sole-writer plain read | ADOPT, corrected: Rossberg is not an author of the PLDI 2020 paper; races are ECMA-262 29.8-29.10 |
| Wave 2: F-02, F-06, F-03 | F-02 and F-03 ADOPT; F-06 optional |
| Wave 3-5: B6 L9 lane, d8 at 2^30 / 2^31 | ADOPT, d8 opt-in |
| Wave 3-5: L6 slab patterns | already planned in substance |
| Wave 6: gate budget, mailbox gate | ADOPT, maintainer sets the number |
| Wave 6: threadCpuUsage | ADOPT BESIDE cpuUsage, not instead (it omits GC and compiler helper threads) |
| Wave 6: HPC checklist, browser matrix, Node 22 / 24 | ADOPT; NOT run here |
| Q-CI 3-tier CI | ONLY IF 0003 T-06 / Q4 is reopened |
| M5: index stride | (pos*STRIDE)+(pos>>shift) REFUTED (breaks Vyukov). Odd stride only after a probe, CAP >= 64 |
| M5: wait on enqPos | DO NOT: job published, consumer asleep |
| M5: remoteFree with N freeing consumers | stayed correct with 3; otherwise as the split slab |
| TDZ study | change nothing in Worker.js. Bytes reproduce; timed var vs const/let is inside noise in default tiers |

## Not verified
Q4 harness without its timeout; Q-P1 across two threads; slab with a sleeping consumer or > 32 B; Safari, Firefox;
Node 22 / 24; F-03 on a real worker thread; CI-runner variance figures (no source found).
