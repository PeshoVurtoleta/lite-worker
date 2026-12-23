#!/bin/bash
# The second enumerator (mo-fixed-enum.mjs) on tier MO's two files as they are in 1.6.1 (7adb4fa), then on the same files with the line of the H-13 fix removed.
# $1: a folder with ok/ and mut/ (each holds test/torture). $2: the enumerator.
date -u +%FT%TZ; uptime; node --version
for d in ok mut; do echo "== $d"; shasum -a 256 $1/$d/test/torture/mb-orders.mjs $1/$d/test/torture/mb-orders-thread.mjs | sed "s#$1/##"; perl -e 'alarm 300; exec @ARGV' node $2 $1/$d; echo "rc=$?"; done
