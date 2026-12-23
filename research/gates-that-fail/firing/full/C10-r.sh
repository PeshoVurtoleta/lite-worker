#!/bin/bash
# scrubbed copy: checkout path x1, tool path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
# The G4 set of C10-r (decisions/0003 T-06): N = 100 at 3e5 ops, once, on a private copy of 033870d, host QUIET at the start.
# Waits while the lock is held (75) or the host is not quiet (76, refused before anything ran), up to 3 h. Never re-runs a set.
set -u; unset NODE_OPTIONS NODE_ENV TORTURE_SEED
H=<suite>/LiteWorker/<private>/lanes-w6/P/evidence/firing/night
D=$(cat "$H/copy-dir.txt"); cd "$D" || exit 1
end=$(( $(date +%s) + 10800 ))
while :; do
  node "<tools>/hooks/quiet-lock.mjs" run --strict "lite-worker w6P C10-r night" -- node --expose-gc test/torture/mb-firing.mjs --control C10-r --runs 100 --out "$H/C10-r.jsonl" > "$H/stdout.log" 2> "$H/stderr.log"; rc=$?
  if [ -e "$H/C10-r.jsonl" ]; then echo "exit $rc" > "$H/exit.txt"; date >> "$H/exit.txt"; exit $rc; fi
  case $rc in 75|76) ;; *) echo "exit $rc, nothing ran" > "$H/exit.txt"; exit $rc;; esac
  [ "$(date +%s)" -lt $end ] || { echo "gave up: $rc" > "$H/exit.txt"; exit $rc; }
  sleep 20
done
