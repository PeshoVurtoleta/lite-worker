#!/bin/bash
# scrubbed copy: checkout path x1, temporary path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
S=<tmp>/ftr2; W=<suite>/LiteWorker/<private>/lanes-w8/G/review2/work
# replication of go5's tier part, head first
L=$W/log; rm -f $L/steady2-*.log; echo "start $(uptime)"; bg=""
for p in 1 2 3; do node --expose-gc $S/h/test/torture/fx-tears.mjs bg$p 1 1e15 600000 > $L/bg-$p.log 2>&1 & bg="$bg $!"; done; sleep 2
for i in $(seq 150); do for d in h b; do (cd $S/$d && node --expose-gc test/torture/fx-old.mjs) >> $L/steady2-$d.log 2>&1; done; done
echo "done $(uptime)"; kill -0 $bg && echo "bg still ran"; kill $bg; wait 2>/dev/null
