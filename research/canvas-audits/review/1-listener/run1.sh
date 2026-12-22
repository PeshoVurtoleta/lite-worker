#!/bin/bash
# scrubbed copy: checkout path x3, private folder name x1 replaced by a <placeholder>; nothing else changed
# one lock hold: probes on 4 engines (node), then the mutants
D=<suite>/LiteWorker/<private>/lanes-w8/E2/review-r1; T=$(mktemp -d); unset NODE_OPTIONS
for e in old=$D/../review/base/Worker.js new=$D/../review/head/Worker.js fixA=$D/fixA-cut.js fixB=$D/fixB-cut.js; do n=${e%%=*}; f=${e#*=}
  mkdir -p $T/$n/test; cp $f $T/$n/Worker.js; cp $D/../review/head/package.json $T/$n/; ln -s <suite>/LiteWorker/node_modules $T/$n/node_modules; cp $D/probe.r1.mjs $T/$n/test/probe.r1.mjs
  echo "== $n $(shasum -a 256 $f | cut -c1-8) $(wc -c < $f)"; (cd $T/$n && perl -e 'alarm 60; exec @ARGV' node test/probe.r1.mjs 2>&1 | grep -v '^#' | cut -c1-330)
done
rm -rf $T
echo "== mutants of the landed code"; node $D/mutants.r1.mjs
echo "== browsers"; for f in $D/../review/base/Worker.js $D/../review/head/Worker.js $D/fixA-cut.js $D/fixB-cut.js; do VERIFY_ENGINE=$f perl -e 'alarm 120; exec @ARGV' node $D/br.r1.mjs 2>&1 | cut -c1-420; done
for x in fixA-cut fixB-cut; do echo "== $x: WT-canvas, cv, Worker.test.js"
  VERIFY_ENGINE=$D/$x.js perl -e 'alarm 120; exec @ARGV' node $D/../../R/cases/WT-canvas.mjs 2>&1 | tail -1
  VERIFY_ENGINE=$D/$x.js perl -e 'alarm 120; exec @ARGV' node $D/../../R/review/cv.mjs 2>&1 | grep '| c[1-4]' | grep -c 'true\]$'
  T=$(mktemp -d); rsync -a --exclude node_modules $D/../review/head/ $T/; ln -s <suite>/LiteWorker/node_modules $T/node_modules; cp $D/$x.js $T/Worker.js
  (cd $T && for t in Worker parity boundary handlers; do node --test --test-reporter=tap test/$t.test.js 2>&1 | grep -E '^# (tests|pass|fail) ' | tr '\n' ' '; done; echo); rm -rf $T
done; echo "== DONE"
