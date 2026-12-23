# What was scrubbed

Made here, not copied: `INDEX.md`, this file and `tally/`. A row that says `made here` is a list of lines taken from logs, or what a script printed from them.

Every file below is a copy of a log or script kept outside this repository. Local paths, process ids, the private folder's name, the name of a virtual machine and the nickname of one outside agent (`<antigravity>`) were
replaced by a `<placeholder>`, and a changed text file says so in a line added at its top (line numbers in INDEX.md count that line; for a `.gz` they are those of the unpacked text). Columns: the file, sha256 (first 16) of
the original, of the copy (archives: the whole sum), what changed.

| file | original | copy | scrubbed |
|---|---|---|---|
| `checker/faults/before-1.log` | f7cd05c0916a0627 | f7cd05c0916a0627 | unchanged |
| `checker/faults/before-2.log` | 6a4f2a2eb8e940ab | b46504ac983e561a | scrubbed copy: checkout path x2, process id x2, private folder name x2 replaced by a <placeholder>; nothing else changed |
| `checker/faults/after.log` | ed8a52c7924403de | 6a57f8e19eec67d0 | scrubbed copy: temporary path x1 replaced by a <placeholder>; nothing else changed |
| `checker/faults/mut.mjs` | 9df75e8938b9ad36 | 9df75e8938b9ad36 | unchanged |
| `checker/wakes/enum2.log` | a46b0857f8895afb | a46b0857f8895afb | unchanged |
| `checker/wakes/enum3-variants.log` | 4a03a3434e6022c5 | 4a03a3434e6022c5 | unchanged |
| `checker/wakes/enum-final.log` | 99318435da2d41c9 | 99318435da2d41c9 | unchanged |
| `checker/wakes/mo-fixed-enum.mjs` | 89eafdecbf7ff527 | 89eafdecbf7ff527 | unchanged |
| `checker/wakes/enum-161.log` | 0f970a7d26a5d7c8 | 0f970a7d26a5d7c8 | unchanged |
| `checker/wakes/enum-161.sh` | 5470261af7eeef4d | 5470261af7eeef4d | unchanged |
| `checker/first/xp.txt` | f685599d4029a33b | f685599d4029a33b | unchanged |
| `checker/first/xp2.txt` | c6338243c4ceb369 | c6338243c4ceb369 | unchanged |
| `checker/first/xp.mjs` | d6fbc9a1f1895824 | d6fbc9a1f1895824 | unchanged |
| `firing/full/C1-r.stderr` | a6371d8f037a04e5 | a6371d8f037a04e5 | unchanged |
| `firing/full/C2-r.stderr` | ab89925c50e88900 | ab89925c50e88900 | unchanged |
| `firing/full/rates.sh` | e58e6ec6471b9344 | cc6020abdd871dd3 | scrubbed copy: checkout path x1, tool path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `firing/full/runs.tar.gz` | - | 7a499e5a64cd7527e33fd8c3b1099af0de4a326800cfeaa5b328482d35468448 | 3 files; unchanged |
| `firing/full/C10-r.stderr` | aa8e1c7733c30a21 | aa8e1c7733c30a21 | unchanged |
| `firing/full/C10-r.sh` | 72b52eaf496e6be1 | 910c402bf2878daf | scrubbed copy: checkout path x1, tool path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `firing/shape/trial-plain-cap16-w3.log` | e014437fe0139b5d | e014437fe0139b5d | unchanged |
| `firing/shape/trial-cap1-w1024.log` | 3249f21643aa6c46 | 3249f21643aa6c46 | unchanged |
| `firing/shape/plain-shape.diff` | c8fa9ff324d33404 | c8fa9ff324d33404 | unchanged |
| `firing/shape/other-shapes.log` | 1d1c37966151397d | 3c65ff53e3514daf | scrubbed copy: process id x1 replaced by a <placeholder>; nothing else changed |
| `firing/hosted.txt` | - | 7272a2acbcb5afa3 | made here: the verdict lines of two hosted nightly runs, one heading per run; no line changed |
| `jit/readings.tar.gz` | - | 26ae033f695f9b205cbd0c2e71836ba896854cfc7bf5eef08222d4ae59e10fa1 | 90 files, the readings of 30 runs per Node version with the JIT; unchanged |
| `jit/patch.py` | f0c913387d4b137b | f0c913387d4b137b | unchanged |
| `jit/count.py` | 08d44b372b719ef5 | 08d44b372b719ef5 | unchanged |
| `jit/hosted.txt` | da3931332f35f66c | da3931332f35f66c | unchanged |
| `jit/no-jit-tier.txt.gz` | - | e5c9c097378de61913d111661988cf7c14ea7614bb62d4fa0db09dc4efca2d14 | made here: every verdict line of the retention readings in 47 runs per Node version of the tier without the JIT; batch, run | the line, otherwise not changed |
| `probes/await/probe13.test.mjs` | 32533770697130bf | 32533770697130bf | unchanged |
| `probes/await/node-26-and-24.log` | 16ab18d485075f09 | 329876b4f12e8986 | scrubbed copy: checkout path x2, private folder name x2, name of a virtual machine x2 replaced by a <placeholder>; nothing else changed |
| `probes/await/node-22-1.txt` | c591271a7ac69427 | c591271a7ac69427 | unchanged |
| `probes/await/node-22-2.txt` | 87e4434609145d9e | 87e4434609145d9e | unchanged |
| `probes/await/node-22-3.txt` | 8ee866ad94fcafe8 | 8ee866ad94fcafe8 | unchanged |
| `probes/await/node-22-4.txt` | a3d392acd63a456a | a3d392acd63a456a | unchanged |
| `probes/await/after-10-runs.log` | c9b2a0bc1ef5efd2 | f6b288c85ad5ec15 | cut copy: the line of the pinned control in each of 10 runs; no line changed |
| `probes/weakref/void.log` | 8f6150386f532c32 | 8f6150386f532c32 | unchanged |
| `probes/weakref/registry.log` | 34ea25ced6c976ea | 34ea25ced6c976ea | unchanged |
| `probes/weakref/child.mjs` | b9b9089b45f2df0a | b9b9089b45f2df0a | unchanged |
| `probes/weakref/gen.mjs` | c336b620877549e1 | c336b620877549e1 | unchanged |
| `probes/weakref/run.sh` | b8640178b1dd5fc1 | 8fdf6e8d203ff303 | scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `probes/range/versions.log` | 796dabbe4c7c9737 | 796dabbe4c7c9737 | unchanged |
| `probes/range/versions.sh` | 3f71c717732b5f9d | 72f2ec5c91b92fe5 | scrubbed copy: checkout path x1 replaced by a <placeholder>; nothing else changed |
| `counts/new-space/before-after.txt` | cafccd388877d430 | cafccd388877d430 | unchanged |
| `counts/new-space/pin-1.txt` | b180439e37a22c90 | b180439e37a22c90 | unchanged |
| `counts/new-space/pin-2MB.err` | a140d61c817b85f9 | a140d61c817b85f9 | unchanged |
| `counts/new-space/an.py` | 38c25f11e9859dd3 | 38c25f11e9859dd3 | unchanged |
| `counts/new-space/scavenges.txt.gz` | - | 9a291316fd1ec4e81e457d8c6e5dc0876b7242b8c39fa17c06498d9cbc9b56d0 | made here: the last ten groups of collections of the main thread in each of the 24 traces of before-after.txt, printed by an.py. S: a scavenge, F: forced by the gate; alloc-since-last in MB. head: the L9 lane moved to a child; base: d54c70f |
| `counts/new-space/pin-2.txt` | - | 904a8adc85034852 | made here: the two control lines of the 75 later runs with the pinned new space; batch, run | the line, otherwise not changed |
| `counts/minimum/pair-fail.txt` | 4aa2c8236c69aa07 | 4aa2c8236c69aa07 | unchanged |
| `counts/minimum/pair-held.txt` | d1194a05655dbd40 | d1194a05655dbd40 | unchanged |
| `counts/minimum/same-build-1.txt` | 6d4d98efe45951ed | 6d4d98efe45951ed | unchanged |
| `counts/minimum/same-build-2.txt` | a9be2b7e614c350f | a9be2b7e614c350f | unchanged |
| `counts/minimum/again.tar.gz` | - | 19e079bd824ac9397600bb0664ffdcee0d5c97469121599e5a90d29a247d2e06 | 12 files; unchanged |
| `counts/minimum/step-alloc-median.mjs` | b66714814838d343 | b66714814838d343 | unchanged |
| `counts/burn/review-point-5.txt` | 0c1f076acd66a251 | e534c8dcc6bfc6bc | cut copy: point 5 of a review of the bench, its two lines. Probes of 3 to 5 rounds, host PRELIMINARY; the probes' own output was not kept; no line changed |
| `todo/marked-old-engine.log.gz` | 0cc62c3080b9668e | 66364456ce3b22b701144675ed09a3d81ebb63ca00707b1c461172f35274903a | scrubbed copy: temporary path x75 replaced by a <placeholder>; nothing else changed |
| `todo/unmarked-old-engine.log.gz` | 2da473e32f2f9c42 | 76828e91fe871afbebba1a5627a2964c7848e486280da222da5bfcd9b9ba3575 | scrubbed copy: temporary path x75 replaced by a <placeholder>; nothing else changed |
| `todo/new-engine.log.gz` | 8585a1744ce6009f | 09e320c5580961f7941b9f2d84607a42c7beb434f532b1db813090007ebc176c | unchanged |
| `todo/browser/go.sh` | 4e4891e7a5a6f9a5 | 73e7a43859dd00d7 | scrubbed copy: checkout path x1 replaced by a <placeholder>; nothing else changed |
| `todo/browser/rc.log` | a468173cc3206732 | a468173cc3206732 | unchanged |
| `todo/browser/cover.log` | e354ac56866e8fc7 | e354ac56866e8fc7 | unchanged |
| `todo/browser/none.log` | 99171ab67fbd9fe5 | 794ed9aed39c0736 | cut copy: the page headings, every FAIL line, the counts and the end; no line changed |
| `todo/browser/typo.log` | 9c5371d2c5676f56 | 28b73b3f38631d1e | cut copy: the page headings, every FAIL line, the counts and the end; no line changed |
| `todo/browser/green.log` | 536b4c882bfa6e70 | d4cf94f27ed04f2f | cut copy: the page headings, every FAIL line, the counts and the end; no line changed |
| `todo/tear/mut.mjs` | 98857d9a60cf7e18 | 98857d9a60cf7e18 | unchanged |
| `todo/tear/mutants.txt` | 62a1b6c17475b8a8 | 62a1b6c17475b8a8 | unchanged |
| `todo/tear/run.sh` | a162166da47abb06 | 251f63d7bd5f5d6c | scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `todo/tear/first-round.txt` | - | 57d1c3325ff134f1 | made here: the count and the verdict of the first seven controls on the six wrong builds; build | the line, otherwise not changed |
| `time/var-const/RESULT.md` | 59f75c14cc8a4e7f | d117aafda056455a | scrubbed copy: nickname of an outside agent x1 replaced by a <placeholder>; nothing else changed |
| `time/var-const/timing.txt` | a79e85503494d6f8 | a79e85503494d6f8 | unchanged |
| `time/var-const/timing2.txt` | b8f878eecaa63c6d | b8f878eecaa63c6d | unchanged |
| `time/var-const/time-run2.mjs` | 9a0f86855266fecf | 9a0f86855266fecf | unchanged |
| `time/var-const/time-mb.mjs` | 8d61df4bbc9f3d6c | 8d61df4bbc9f3d6c | unchanged |
| `time/cache-line/out.txt` | 2920b52e84eaa455 | 2920b52e84eaa455 | unchanged |
| `time/cache-line/run.mjs` | cf31bf963d74fafc | cf31bf963d74fafc | unchanged |
| `time/cache-line/gen.mjs` | 1a6983b2b17808db | 1a6983b2b17808db | unchanged |
| `time/loop/w1.txt` | 7885f5df9bcd6fa7 | 7885f5df9bcd6fa7 | unchanged |
| `time/loop/w1-run2.txt` | d42720c673f09769 | d42720c673f09769 | unchanged |
| `time/loop/w1-watch.mjs` | bc103c4becb21a84 | bc103c4becb21a84 | unchanged |
| `limits/ack/probes-before.txt` | 86bf9ce3cd043fb7 | 86bf9ce3cd043fb7 | unchanged |
| `limits/ack/probes-after.txt` | dab0626396c2cf92 | dab0626396c2cf92 | unchanged |
| `limits/sends-then-throws/orders.log` | f7caab9878a63aa8 | 95bdbeb1b1ae7982 | cut copy: the host and build lines, the self-check and the rows of a post() that sends and then throws; scrubbed copy: checkout path x1, temporary path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `limits/sends-then-throws/schedules.log` | 518954d94f2073ca | 518954d94f2073ca | unchanged |
| `limits/sends-then-throws/inv.mjs` | 6129bed1eccb416a | 6129bed1eccb416a | unchanged |
