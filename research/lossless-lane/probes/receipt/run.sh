#!/bin/bash
# scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
# Lane Z: the receipt-dispatch B/op probe (E5/review-e1/alloc.mjs, unchanged), 3 runs per build. Untimed: counts heap bytes per op.
cd <suite>/LiteWorker/<private>/lanes-w8/Z/receipt
uptime; node --version; date -u
for r in 1 2 3; do for e in Worker-1.5.0-9ee37b9a.js Worker-d91ca26-80f542ed.js; do
  echo "== run $r alloc $e"; node --expose-gc --min-semi-space-size=64 --max-semi-space-size=64 alloc.mjs ./$e 2>&1 | head -6
done; done
uptime; date -u
