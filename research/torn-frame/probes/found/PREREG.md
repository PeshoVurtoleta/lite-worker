# Probes from the enriched Learning/Resources.md (main session, 2026-12-13)
Build: HEAD 894371c, Worker.js sha256 626e4413. Correctness runs may share a busy host; timings need QUIET.

P1 load-load order behind frameChannel.readInto().
  lit.mjs: writer stores SEQ=i (atomic), loads PUB (atomic), then plain data=i. So data=x implies SEQ>=x.
  Reader: x=data, s=SEQ. Violation = x > s.
  plain  (plain read, atomic SEQ) : the shape readInto uses. Question: > 0 ?
  atomic (both atomic)            : must be 0, else the harness is wrong.
  fence  (atomic store to a private word between) : expected 0.
  swapped (SEQ first, then data)  : must be > 0, else the harness cannot see a violation.
P2 the shipped code, two real threads, count 2 and 3.
  fc.mjs: every lane of frame n holds n. Torn = readInto() returned true and lanes differ.
  shipped: question. noCheck (SEQ re-check removed): must be > 0. fence: expected 0.
  Verdict "defect" only if shipped > 0 in two runs while fence = 0 in both.

P3 every interleaving (up to a preemption bound) of the REAL mailbox code (xp.mjs).
  Two threads run the module text unchanged except that `Atomics` is bound to a shim that parks before every
  shared operation and after every store. A controller grants one step at a time and walks the schedules by
  depth-first search (CHESS-style preemption bound). Messages are delivered only between operations, as a task.
  Covers sequentially consistent orders only. That is enough for data-race-free code (PLDI 2020); it says
  nothing about frameChannel's racing reads (P1, P2).
  Checks: delivered is an exact prefix of accepted, payload words agree; with a live consumer everything accepted
  arrives and a later push is accepted and delivered.
  Must fail: publishFirst, headFirst, noFbn, and sealFbnFirst (the LEDGER B4 order, found by hand then).
  A build passes only if each scenario ends without hitting the execution cap; a capped one is "not exhausted".

P4 slab slots whose size is a large power of two (amh-code cpu-cache/strides.cc, book "Cache Associativity").
  str.mjs on lane B's prototype b5-keep (no slab engine code exists). Records use 8 words of a big slot.
  Slot sizes 1024 / 4096 i32 words (4 / 16 KiB) against +32 words (one 128 B line more). An identical copy of
  each power-of-two cell (A/A). One thread: fill CAP, drain CAP. Two threads: free-running.
  K = 9 interleaved rounds, median of the per-round ratio power-of-two / +32.
  "Matters" if a two-thread ratio >= 1.15 in both runs, with A/A inside 0.95..1.05. PRELIMINARY unless QUIET.
