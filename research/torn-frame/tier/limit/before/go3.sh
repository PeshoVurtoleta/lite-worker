#!/bin/bash
# scrubbed copy: checkout path x1, temporary path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
S=<tmp>/ftr2; W=<suite>/LiteWorker/<private>/lanes-w8/G/review2/work
# 4 pairs of threads at once (8 busy threads), as in the coder's b2
L=$W/log; rm -f $L/load-*.log $L/tl-*.log
echo "start $(uptime)"
for p in 1 2 3 4; do node --expose-gc $S/h/test/torture/fx-tears.mjs load$p 30 30000000 20000 > $L/tl-$p.log 2>&1 & done; wait
echo "tears loaded done $(uptime)"
o() { for i in $(seq 60); do (cd $S/$1 && node --expose-gc test/torture/fx-old.mjs) >> $L/load-$1$2.log 2>&1; echo "rc=$?" >> $L/load-$1$2.log; done; }
o b 1 & o h 1 & o b 2 & o h 2 & wait
echo "old loaded done $(uptime)"
