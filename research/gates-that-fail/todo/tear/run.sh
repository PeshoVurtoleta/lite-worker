#!/bin/bash
# scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
G=<suite>/LiteWorker/<private>/lanes-w8/G; O=$G/ft/r2; D=$($G/mk-copy.sh test/torture/frame-tear.mjs) || exit 9; uptime
node $O/mut.mjs $D $G/review2/work/make.mjs > $O/mutants.txt 2>&1; cat $O/mutants.txt
r=0; for i in 1 2 3 4 5; do node --expose-gc $D/test/torture/frame-tear.mjs > $O/tier-$i.txt 2>&1; c=$?; echo "tier run $i rc $c: $(grep -E 'FT live' $O/tier-$i.txt)"; [ $c = 0 ] || r=1; done
rm -rf $D; exit $r
