#!/bin/bash
# scrubbed copy: checkout path x2, private folder name x1 replaced by a <placeholder>; nothing else changed
D=<suite>/LiteWorker/<private>/lanes-w8/E2/review-r1/r2; E=$D/../..; unset NODE_OPTIONS
mk() { T=$(mktemp -d); rsync -a --exclude node_modules $E/review/head/ $T/; ln -s <suite>/LiteWorker/node_modules $T/node_modules; cp $1 $T/Worker.js; cp $D/Worker.test.r2.js $T/test/Worker.test.js; cp $D/probe.r2.mjs $T/test/; }
OLD=$E/frozen/Worker-c176ce31.js; NEW=$E/review/head/Worker.js; tm() { perl -e 'alarm 120; exec @ARGV' "$@"; }
echo "== browsers, old / head / fixE"; for f in $OLD $NEW $D/fixE.js; do VERIFY_ENGINE=$f tm node $D/br.r2.mjs 2>&1 | cut -c1-700; done
for f in $NEW $D/fixE.js; do echo "== probes $(shasum -a 256 $f | cut -c1-8)"; mk $f; (cd $T && tm node test/probe.r2.mjs 2>&1 | grep '^P' | cut -c1-400); rm -rf $T; done
echo "== W8-E2-15 and -19 on old, head, fixE, m1 (early second skips), m2 (no mark)"; for f in $OLD $NEW $D/fixE.js $D/m1.js $D/m2.js; do mk $f; echo "$(basename $f) $(cd $T && node --test --test-reporter=tap --test-name-pattern='W8-E2-1[59]' test/Worker.test.js 2>&1 | grep -E '^ *(not )?ok [0-9]+ - W8' | cut -c1-24 | tr '\n' ' ')"; rm -rf $T; done
echo "== fixE gates"; mk $D/fixE.js; (cd $T; for t in Worker parity boundary handlers readme; do echo "$t $(node --test --test-reporter=tap test/$t.test.js 2>&1 | grep -E '^# (tests|pass|fail) |^ *not ok' | tr '\n' ' ')"; done); rm -rf $T
VERIFY_ENGINE=$D/fixE.js tm node $E/../R/cases/WT-canvas.mjs 2>&1 | tail -1
echo "cv $(VERIFY_ENGINE=$D/fixE.js tm node $E/../R/review/cv.mjs 2>&1 | grep '| c[1-4]' | grep -c 'true\]$') of 8"
VERIFY_ENGINE=$D/fixE.js tm node $D/../br.r1.mjs 2>&1 | cut -c1-420
for v in V08 V09 V11 V15; do echo "$v $(VERIFY_ENGINE=$D/fixE.js AUDIT_ENGINE=$D/fixE.js tm node $E/../../audit-w6b/verify/cases/$v-*.mjs 2>&1 | tail -1)"; done
echo "== DONE"
