#!/bin/bash
# scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
# run.sh <runs>: the probe beside 12 busy loops, one run at a time
cd "$(dirname "$0")"; H=file://<suite>/LiteWorker/<private>/lanes-w3e/G/before/test/torture/harness.mjs
node gen.mjs ../../../before/test/mailbox.test.js child.mjs || exit 1
pids=(); for ((i=0;i<12;i++)); do node -e 'for(;;);' & pids+=($!); done; trap 'kill "${pids[@]}" 2>/dev/null' EXIT
uptime; for ((i=0;i<$1;i++)); do node --expose-gc child.mjs free "$H" < Worker-1aa1f9f3.js; done | sort | uniq -c | sort -rn; uptime
