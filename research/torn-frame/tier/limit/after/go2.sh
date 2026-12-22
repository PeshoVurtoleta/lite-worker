#!/bin/bash
# more oldText runs beside 3 pairs that never stop: two lanes, the tier's text (old) and the same without loopControls() first (oldn)
G=$1; O=$G/ft/r3; D=$($G/mk-copy.sh) || exit 9; cd $D; node $O/make.mjs $D || exit 9
perl -0pe 's/const wrong = loopControls\(\);/const wrong = [];/ or die' test/torture/fx-old.mjs > test/torture/fx-oldn.mjs
N="node --expose-gc test/torture"; bg=""; echo "start $(uptime)"
for p in 1 2 3; do $N/fx-bg.mjs > /dev/null 2>&1 & bg="$bg $!"; done; sleep 2
lane() { rm -f $O/r2-$1.log; for i in $(seq 220); do $N/fx-$1.mjs >> $O/r2-$1.log 2>&1; echo "rc=$?" >> $O/r2-$1.log; done; }
lane old & a=$!; lane oldn & b=$!; wait $a $b; echo "done $(uptime)"
for p in $bg; do kill -0 $p && echo "bg still ran"; kill $p; done; wait 2>/dev/null; rm -rf $D
