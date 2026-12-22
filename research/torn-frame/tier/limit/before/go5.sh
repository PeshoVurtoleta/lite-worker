#!/bin/bash
# scrubbed copy: checkout path x1, temporary path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
S=<tmp>/ftr2; W=<suite>/LiteWorker/<private>/lanes-w8/G/review2/work
# one measured pair beside 3 pairs that never stop (8 busy threads, steady)
L=$W/log; rm -f $L/steady-*.log $L/sfirst.log
echo "start $(uptime)"; bg=""
for p in 1 2 3; do node --expose-gc $S/h/test/torture/fx-tears.mjs bg$p 1 1e15 420000 > $L/bg-$p.log 2>&1 & bg="$bg $!"; done; sleep 2
for i in $(seq 120); do for d in b h; do (cd $S/$d && node --expose-gc test/torture/fx-old.mjs) >> $L/steady-$d.log 2>&1; echo "rc=$?" >> $L/steady-$d.log; done; done
echo "steady tier done $(uptime)"
node --expose-gc $S/h/test/torture/fx-first.mjs sfirst 300 1e15 20000 > $L/sfirst.log 2>&1
echo "steady first done $(uptime)"; for p in $bg; do kill -0 $p 2>/dev/null && echo "bg $p still ran" || echo "bg $p had ENDED"; kill $p 2>/dev/null; done; wait
