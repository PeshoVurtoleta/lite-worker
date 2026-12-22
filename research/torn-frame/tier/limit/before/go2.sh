#!/bin/bash
# scrubbed copy: checkout path x1, temporary path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
S=<tmp>/ftr2; W=<suite>/LiteWorker/<private>/lanes-w8/G/review2/work
# alone: the unchanged tier of base and of head, interleaved; then oldText only, interleaved; then every tear of oldText
L=$W/log; rm -f $L/full-*.log $L/old-*.log $L/tears-*.log
echo "start $(uptime)"
for i in $(seq 25); do for d in b h; do (cd $S/$d && node --expose-gc test/torture/frame-tear.mjs) >> $L/full-$d.log 2>&1; echo "rc=$?" >> $L/full-$d.log; done; done
echo "full done $(uptime)"
for i in $(seq 100); do for d in b h; do (cd $S/$d && node --expose-gc test/torture/fx-old.mjs) >> $L/old-$d.log 2>&1; echo "rc=$?" >> $L/old-$d.log; done; done
echo "old alone done $(uptime)"
node --expose-gc $S/h/test/torture/fx-tears.mjs alone 12 30000000 20000 > $L/tears-alone.log 2>&1
echo "tears alone done $(uptime)"
