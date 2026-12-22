#!/usr/bin/env bash
# scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
# batch.sh : everything under ONE quiet-lock hold. Logs under p1h/batch/.
A=<suite>/LiteWorker/<private>/lanes-w3c/A
H=$A/p1h; O=$H/batch; mkdir -p $O
W=$A/p1/Worker.P1-4bad1d4b.js
mut() { node $H/mut.mjs "$@" || { echo "MUT FAILED: $1"; exit 1; }; }
echo "date $(date -u +%FT%TZ) node $(node --version) arch $(uname -m) load $(uptime)" > $O/prov.txt
ps -axo pid,pcpu,command | grep -E " node " | grep -v grep >> $O/prov.txt
shasum -a 256 $W $A/../../../test/torture/frame-tear.mjs $A/../../../test/Worker.test.js >> $O/prov.txt
# (a) the three unit files, and the fence word moved off byte 128 (test 32 must fail)
T=$($A/mkcopy.sh $W test/Worker.test.js test/torture/frame-tear.mjs decisions/0002-mailbox.md); echo $T > $O/u.copy
(cd $T && node --check Worker.js && node --test test/Worker.test.js test/mailbox.test.js test/parity.test.js > $O/unit.log 2>&1; echo "exit $?" >> $O/unit.log)
node $A/p1/parity.mjs $A/p1/b/new.js $W > $O/parity-5c0442ff-vs-new.log 2>&1
mut $T/Worker.js 'new SharedArrayBuffer(256), 128, 1)' 'new SharedArrayBuffer(256), 0, 1)'
(cd $T && node --test --test-reporter=tap test/Worker.test.js > $O/u-byte0.log 2>&1; echo "exit $?" >> $O/u-byte0.log)
# controls first (short)
T=$($A/mkcopy.sh $W test/torture/frame-tear.mjs); echo $T > $O/c1.copy
mut $T/test/torture/frame-tear.mjs 'text: liveText, maxGood: LIVE_GOOD, stop: false, store: true' 'text: oldText, maxGood: LIVE_GOOD, stop: false, store: false'
(cd $T && node --expose-gc test/torture/frame-tear.mjs > $O/c1-live-is-old.log 2>&1; echo "exit $?" >> $O/c1-live-is-old.log)
T=$($A/mkcopy.sh $W test/torture/frame-tear.mjs); echo $T > $O/c2.copy
mut $T/Worker.js 'sab = null; fence = null;' 'sab = null;'
(cd $T && node --expose-gc test/torture/frame-tear.mjs > $O/c2-no-fence-null.log 2>&1; echo "exit $?" >> $O/c2-no-fence-null.log)
T=$($A/mkcopy.sh $W test/torture/frame-tear.mjs); echo $T > $O/c3.copy
mut $T/Worker.js '        Atomics.store(fence, 0, 0);\n' '    Atomics.store(fence, 0, 0);\n'
(cd $T && node --expose-gc test/torture/frame-tear.mjs > $O/c3-drift.log 2>&1; echo "exit $?" >> $O/c3-drift.log)
# c4: the live producer stops at frame 1000; its thread stays up
T=$($A/mkcopy.sh $W test/torture/frame-tear.mjs); echo $T > $O/c4.copy
mut $T/test/torture/frame-tear.mjs 'transport.post("go", CFG);' 'transport.post("go", { ...CFG, halt: text.includes(PAIR) });'
mut $T/test/torture/frame-tear.mjs 'for (;;) { id++; chan.produce(fill); }' 'for (;;) { id++; chan.produce(fill); if (cfg.halt && id === 1000) return; }'
(cd $T && node --expose-gc test/torture/frame-tear.mjs > $O/c4-live-stops.log 2>&1; echo "exit $?" >> $O/c4-live-stops.log)
# 20 standalone
T=$($A/mkcopy.sh $W test/torture/frame-tear.mjs); echo $T > $O/s.copy
for i in $(seq 1 20); do
  (cd $T && node --expose-gc test/torture/frame-tear.mjs > $O/s$i.log 2>&1; echo "exit $?" >> $O/s$i.log)
done
# 5 inside torture (registration in the private copy only)
T=$($A/mkcopy.sh $W test/torture/frame-tear.mjs); echo $T > $O/t.copy
mut $T/test/torture.mjs 'import { m9Tier } from "./torture/mailbox-alloc.mjs";' 'import { m9Tier } from "./torture/mailbox-alloc.mjs";\nimport { ftTier } from "./torture/frame-tear.mjs";'
mut $T/test/torture.mjs '  { name: "M8", run: m8Tier },' '  { name: "M8", run: m8Tier },\n  { name: "FT", run: ftTier },'
for i in 1 2 3 4 5; do
  (cd $T && node --expose-gc test/torture.mjs > $O/t$i.log 2>&1; echo "exit $?" >> $O/t$i.log)
done
shasum -a 256 $A/../../../test/torture/frame-tear.mjs $A/../../../test/Worker.test.js >> $O/prov.txt
for c in $O/*.copy; do d=$(cat $c); case "$d" in */lw-w3cA.*) rm -rf "$d";; esac; done
echo done > $O/DONE
