#!/bin/bash
# scrubbed copy: checkout path x1, tool path x1, private folder name x1 replaced by a <placeholder>; nothing else changed
# B7: the G4 sets of C1-r and C2-r (decisions/0003 T-06), N = 100 at 3e5 ops, each once, on a private copy of bd2134c, host QUIET at the start.
# Waits while the lock is held (75) or the host is not quiet (76, refused before anything ran), up to 2 h a set. Never re-runs a set.
set -u; unset NODE_OPTIONS NODE_ENV TORTURE_SEED
H=<suite>/LiteWorker/<private>/lanes-w6/S/firing
cd "$(cat "$H/copy-dir.txt")" || exit 1
for C in C1-r C2-r; do
  end=$(( $(date +%s) + 7200 ))
  while :; do
    node "<tools>/hooks/quiet-lock.mjs" run --strict "lite-worker w6S $C" -- node --expose-gc test/torture/mb-firing.mjs --control $C --runs 100 --out "$H/$C.jsonl" > "$H/$C.stdout" 2> "$H/$C.stderr"; rc=$?
    if [ -e "$H/$C.jsonl" ]; then echo "$C exit $rc $(date)" >> "$H/exit.txt"; break; fi
    case $rc in 75|76) ;; *) echo "$C exit $rc, nothing ran" >> "$H/exit.txt"; break;; esac
    [ "$(date +%s)" -lt $end ] || { echo "$C gave up: $rc" >> "$H/exit.txt"; break; }
    sleep 15
  done
done
cat "$H/exit.txt"; tail -n 1 "$H"/C?-r.stderr
