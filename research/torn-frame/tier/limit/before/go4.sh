#!/bin/bash
# scrubbed copy: checkout path x1, temporary path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
S=<tmp>/ftr2; W=<suite>/LiteWorker/<private>/lanes-w8/G/review2/work
L=$W/log; rm -f $L/live-*.log $L/first-*.log
node $W/make2.mjs $S/h $S/b || exit 9
echo "start $(uptime)"
for i in $(seq 70); do for d in b h; do (cd $S/$d && node --expose-gc test/torture/fx-live.mjs) >> $L/live-$d.log 2>&1; echo "rc=$?" >> $L/live-$d.log; done; done
echo "live alone done $(uptime)"
for p in 1 2 3 4; do node --expose-gc $S/h/test/torture/fx-first.mjs first$p 300 100000000 20000 > $L/first-$p.log 2>&1 & done; wait
echo "first loaded done $(uptime)"
