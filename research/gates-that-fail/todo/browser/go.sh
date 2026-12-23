#!/bin/bash
# scrubbed copy: checkout path x1 replaced by a <placeholder>; nothing else changed
# Fix round 1: the job, and three faults in the control list that must turn it red.
G=$1; O=$G/br/r2; export LW_PLAYWRIGHT=<suite>/LiteHeadless/node_modules/playwright-core/index.mjs
F="test/browser package.json .github/workflows/ci.yml"
A=$($G/mk-copy.sh $F) && B=$($G/mk-copy.sh $F) && C=$($G/mk-copy.sh $F) || exit 9
cd $A && node --input-type=module -e '
import { rows } from "./test/browser/rows.mjs"; import { controls } from "./test/browser/controls.mjs";
const on = (i, p) => i.on === "both" || i.on === p;
for (const p of ["isolated", "plain"]) { const r = rows.filter((x) => on(x, p)), c = controls.filter((x) => on(x, p));
  console.log(p, "rows", r.length, "controls", c.length, "rows without a control:", JSON.stringify(r.filter((x) => !c.some((y) => y.row === x.name)).map((x) => x.name))); }' > $O/cover.log 2>&1
# B: no control at all. C: one control dropped by a typo in `on`.
perl -0pi -e 's/export const controls = \[/export const controls = [];\nconst unused = [/' $B/test/browser/controls.mjs
perl -pi -e 's/on: "isolated"/on: "isolatd"/ if /a shared frame is not counted/' $C/test/browser/controls.mjs
r() { (cd $1 && t=$SECONDS; npm run browser > $O/$2.log 2>&1; echo "$2 rc=$? $((SECONDS-t)) s" ) ; }
uptime > $O/rc.log; (r $A green; r $A green2) >> $O/rc.log & r $B none >> $O/rc.log & r $C typo >> $O/rc.log & wait
rm -rf $A $B $C
