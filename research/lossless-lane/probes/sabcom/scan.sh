#!/bin/bash
# scrubbed copy: temporary path x1 replaced by a <placeholder>; nothing else changed
cd <tmp>/sabcom; for v in orig fixed; do echo "== $v"; (cd $v && node scan.mjs); done
