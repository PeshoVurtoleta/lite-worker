#!/bin/bash
# asm.sh <folder of Worker-*.js> <out> <node>...: the optimized code of readInto(), per build and Node version
D=$(cd "$(dirname "$0")" && pwd); B=$1; O=$2; shift 2; mkdir -p "$O"
for n in "$@"; do v=$("$n" --version); for w in b2c8ebdd 64dc30e0; do for b in live oldText; do
  perl -e 'alarm 60; exec @ARGV' "$n" --print-opt-code --print-opt-code-filter=readInto "$D/asm.mjs" "$B/Worker-$w.js" $b > "$O/raw-$v-$w-$b.txt" 2>&1; echo "$v $w $b rc=$?"
done; done; done
