#!/bin/bash
# scrubbed copy: checkout path x1 replaced by a <placeholder>; nothing else changed
# HEAD's torture, 5 runs each, under four sets of devDependency versions (1.16.0 / 1.10.0 / 1.6.0 / 1.1.0 from the siblings' HEAD).
set -u; R=<suite>/LiteWorker; S=$R/..; N=$R/node_modules/@zakkster; unset NODE_OPTIONS NODE_ENV
T=$(mktemp -d "${TMPDIR:-/tmp}/lw-ver.XXXXXX"); new() { mkdir -p "$T/new/$2"; git -C $S/$1 archive HEAD | tar -x -C "$T/new/$2"; }
new LiteLeak lite-leak; new LiteGcProfiler lite-gc-profiler; new LiteSignal lite-signal; new LiteCleanup lite-cleanup
arm() { # name profiler leak window
  D=$T/$1; mkdir -p "$D/node_modules/@zakkster"; git -C $R archive HEAD | tar -x -C "$D"; M=$D/node_modules/@zakkster
  for p in lite-signal lite-cleanup; do cp -R "$T/new/$p" "$M/"; done
  [ $2 = 1.16 ] && cp -R "$T/new/lite-gc-profiler" "$M/" || cp -RL $N/lite-gc-profiler "$M/"
  [ $3 = 1.10 ] && cp -R "$T/new/lite-leak" "$M/" || cp -RL $N/lite-leak "$M/"
  cp -RL $N/lite-utils "$M/"; [ $4 = long ] && sed -i '' 's/{ ops: 10000, warmup: 2000, stabilize: true }/{ ops: 100000, warmup: 2000, stabilize: true }/' "$D/test/torture.mjs"
  ok=0; cd "$D"; for i in 1 2 3 4 5; do node --expose-gc test/torture.mjs > o.txt 2> e.txt && ok=$((ok+1)) || grep -E 'FAIL' e.txt | cut -c1-200; done; echo "$1: torture ok $ok of 5"; }
arm pinned 1.15 1.8 short; arm leak-only 1.15 1.10 short; arm prof-only 1.16 1.8 short; arm both-long 1.16 1.10 long
rm -rf "$T"
