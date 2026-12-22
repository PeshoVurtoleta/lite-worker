#!/bin/bash
G=$1; O=$G/ft/r3; D=$($G/mk-copy.sh $(cat $G/files.txt) test/browser) || exit 9; cd $D; node $O/make.mjs $D || exit 9; rm -f $O/*.log
N="node --expose-gc test/torture"
echo "start $(uptime)"
for i in 1 2 3 4 5; do $N/frame-tear.mjs >> $O/tier-alone.log 2>&1; echo "rc=$?" >> $O/tier-alone.log; done
$N/fx-mut.mjs > $O/mutant.log 2>&1; echo "rc=$?" >> $O/mutant.log
npm run torture > $O/torture.log 2>&1; echo "torture rc=$?"
bg=""; for p in 1 2 3; do $N/fx-bg.mjs > $O/bg$p.log 2>&1 & bg="$bg $!"; done; sleep 2
for i in $(seq 120); do $N/fx-old.mjs >> $O/old-load.log 2>&1; echo "rc=$?" >> $O/old-load.log; done; echo "old done $(uptime)"
for i in 1 2 3 4 5 6; do $N/frame-tear.mjs >> $O/tier-load.log 2>&1; echo "rc=$?" >> $O/tier-load.log; done; echo "tier done $(uptime)"
for p in $bg; do kill -0 $p && echo "bg $p still ran"; kill $p; done; wait 2>/dev/null; rm -rf $D
