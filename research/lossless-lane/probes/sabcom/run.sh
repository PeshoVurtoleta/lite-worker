#!/bin/bash
# scrubbed copy: temporary path x1 replaced by a <placeholder>; nothing else changed
cd <tmp>/sabcom; for k in 1 2 3; do for v in orig fixed; do echo "== $v, run $k"; (cd $v && node lost-wakeup.mjs); echo "exit $?"; done; done; echo "== fixed, reader drains after the look"; (cd fixed && node after-look.mjs)
