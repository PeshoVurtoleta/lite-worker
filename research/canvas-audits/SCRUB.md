# What was scrubbed

Made here, not copied: `INDEX.md`, this file, `tally/`, and `hosted/controls.txt` (lines taken from GitHub's logs).

Every file below is a copy of a log or script kept outside this repository. Local paths, process ids, the private folder's name and the nickname of one outside agent (`<antigravity>`) were
replaced by a `<placeholder>`, and a changed text file says so in a line added at its top (line numbers in INDEX.md count that line; for a `.gz` they are those of the unpacked text). Columns: the file, sha256 (first 16) of
the original, of the copy (archives: the whole sum), what changed.

| file | original | copy | scrubbed |
|---|---|---|---|
| `audits/2026-12-12/VERDICTS.md` | b502607331b5e4a4 | d63432826a96df13 | scrubbed copy: nickname of an outside agent x1 replaced by a <placeholder>; nothing else changed |
| `audits/2026-12-12/call.mjs` | ab13664829bb66c9 | ab13664829bb66c9 | unchanged |
| `audits/2026-12-12/seal.mjs` | 8ffaa7cdd06dc65b | 8ffaa7cdd06dc65b | unchanged |
| `audits/2026-12-12/batch.txt` | b0fe4dc1ae53cf2e | b05aadcfd7c6f321 | cut copy: the host lines and the sections variants, seal and call; left out: the output of the outside agent's own scripts and seven other sections, and eight lines of `variants` that hold only a temporary path; scrubbed copy: nickname of an outside agent x7 replaced by a <placeholder>; nothing else changed |
| `audits/2026-12-15/VERDICTS.md` | 03758286dba06cfa | 78cd18e34fcc7160 | scrubbed copy: private folder name x1, nickname of an outside agent x9 replaced by a <placeholder>; nothing else changed |
| `audits/2026-12-15/cases/V07-canvas-before-spawn.mjs` | fa54c6b5ea647228 | fa54c6b5ea647228 | unchanged |
| `audits/2026-12-15/cases/V08-canvas-late-oncanvas.mjs` | 5747ed33af59d9e8 | 5747ed33af59d9e8 | unchanged |
| `audits/2026-12-15/cases/V09-canvas-second.mjs` | 4e83a0813cb39fad | 4e83a0813cb39fad | unchanged |
| `audits/2026-12-15/cases/V11-canvas-manual-pause.mjs` | 6b9fb381537a2b60 | 6b9fb381537a2b60 | unchanged |
| `audits/2026-12-15/cases/V12-canvas-fps-option.mjs` | 913926adbe621d7a | 913926adbe621d7a | unchanged |
| `audits/2026-12-15/cases/V13-canvas-negative-dt.mjs` | f14eaf15b26c51f9 | f14eaf15b26c51f9 | unchanged |
| `audits/2026-12-15/cases/V15-canvas-destroy-listeners.mjs` | ccc05d450f196697 | ccc05d450f196697 | unchanged |
| `audits/2026-12-15/cases/V23-canvas-self-off.mjs` | 88ebc02237349333 | 88ebc02237349333 | unchanged |
| `audits/2026-12-15/cases/V24-canvas-old-stop.mjs` | 64eac860ff49b213 | 64eac860ff49b213 | unchanged |
| `audits/2026-12-15/token/batch-2.out` | b18a9f1dc62a0c66 | 10fe43691c231a14 | scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `audits/2026-12-15/token/results-2.tsv` | e81198b72ee5c04d | e81198b72ee5c04d | unchanged |
| `audits/2026-12-15/token/M4-two-channels.mjs` | 2a936ba1d8985409 | 2a936ba1d8985409 | unchanged |
| `audits/2026-12-21/VERDICTS.md` | 9b76de78e918047c | d440e4ab61942dde | scrubbed copy: private folder name x1, nickname of an outside agent x9 replaced by a <placeholder>; nothing else changed |
| `audits/2026-12-21/cases/V01-handler-reregister.mjs` | 1c67f1aa67087c3e | 1c67f1aa67087c3e | unchanged |
| `audits/2026-12-21/cases/V102-walk-chain.browser.mjs` | daf1dbd05180b9c3 | daf1dbd05180b9c3 | unchanged |
| `audits/2026-12-21/cases/V16-error-handler-reregister.mjs` | cba172aa6ab214c2 | cba172aa6ab214c2 | unchanged |
| `audits/2026-12-21/cases/V17-reregister-never-ends.mjs` | 9e4b75739b325566 | 9e4b75739b325566 | unchanged |
| `audits/2026-12-21/runs/V102.log` | bb56ff1a1f36530a | bb56ff1a1f36530a | unchanged |
| `audits/2026-12-21/runs/V01.22.log` | f2c1a305c9ff9f56 | f2c1a305c9ff9f56 | unchanged |
| `audits/2026-12-21/runs/V17.22.log` | cc3e79ca452f4f48 | cc3e79ca452f4f48 | unchanged |
| `audits/2026-12-21/runs/V16.22.log` | 5bc611fe06b2e19c | 5bc611fe06b2e19c | unchanged |
| `audits/2026-12-21/runs/V01.24.log` | f2c1a305c9ff9f56 | f2c1a305c9ff9f56 | unchanged |
| `audits/2026-12-21/runs/V17.24.log` | cc3e79ca452f4f48 | cc3e79ca452f4f48 | unchanged |
| `audits/2026-12-21/runs/V16.24.log` | 5bc611fe06b2e19c | 5bc611fe06b2e19c | unchanged |
| `audits/2026-12-21/runs/V01.26.log` | f2c1a305c9ff9f56 | f2c1a305c9ff9f56 | unchanged |
| `audits/2026-12-21/runs/V17.26.log` | cc3e79ca452f4f48 | cc3e79ca452f4f48 | unchanged |
| `audits/2026-12-21/runs/V16.26.log` | 5bc611fe06b2e19c | 5bc611fe06b2e19c | unchanged |
| `audits/2026-12-22/VERDICTS.md` | 7f6dda28b5c0dd15 | 23e719995de24055 | scrubbed copy: private folder name x2 replaced by a <placeholder>; nothing else changed |
| `audits/2026-12-22/cases/V101-fb1-attach-fault.mjs` | 2af397a3d8b8b0e0 | 2af397a3d8b8b0e0 | unchanged |
| `audits/2026-12-22/cases/V102-fb1-way-back.mjs` | dda214394a53c7ac | dda214394a53c7ac | unchanged |
| `audits/2026-12-22/cases/V304-fb1-real-worker.browser.mjs` | deabfbfa838f1fe9 | deabfbfa838f1fe9 | unchanged |
| `audits/2026-12-22/cases/V305-fb2-real-worker.browser.mjs` | 42034cb010f686f2 | 42034cb010f686f2 | unchanged |
| `audits/2026-12-22/cases/V103b-fb1-real-stack-limit.mjs` | 849fc3997c3438b4 | 849fc3997c3438b4 | unchanged |
| `audits/2026-12-22/cases/V110b-fb2-overlap.mjs` | 7484a971760424d7 | 7484a971760424d7 | unchanged |
| `audits/2026-12-22/cases/v.mjs` | b9e565987dbe4d03 | b9e565987dbe4d03 | unchanged |
| `audits/2026-12-22/runs/V101.26.log` | 8d2aaf0c3b9ceda0 | 8d2aaf0c3b9ceda0 | unchanged |
| `audits/2026-12-22/runs/V102.26.log` | 021042c8706ed71a | 021042c8706ed71a | unchanged |
| `audits/2026-12-22/runs/V103b.26.log` | 9d0c419b9478a60e | 9d0c419b9478a60e | unchanged |
| `audits/2026-12-22/runs/V110b.26.log` | 8d883e8aaacd1dbc | 8d883e8aaacd1dbc | unchanged |
| `audits/2026-12-22/runs/T-FB2-Worker.26.log` | 1ff5796aeef40798 | 1ff5796aeef40798 | unchanged |
| `audits/2026-12-22/runs/V304.log` | 969b0e3fde05b4ba | 969b0e3fde05b4ba | unchanged |
| `audits/2026-12-22/runs/V305.log` | a2e2ac14094df59f | a2e2ac14094df59f | unchanged |
| `audits/2026-12-22/results-1.tsv` | b9c061556b625d57 | f5a3c36788c2c23e | cut copy: only the rows of the cases in this folder, and of Worker.test.js on the fix for FB-2 and on the build under test; no line changed |
| `audits/2026-12-22/results-2.tsv` | 33e75864ef1dfc67 | 1f18d4519f860909 | cut copy: only the rows of the cases in this folder, and of Worker.test.js on the fix for FB-2 and on the build under test; no line changed |
| `review/1-listener/probe.r1.mjs` | 20c823712162b19f | 20c823712162b19f | unchanged |
| `review/1-listener/run1.sh` | 5ff5201f12201771 | a936596ea8f3298c | scrubbed copy: checkout path x3, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `review/1-listener/run1.log` | 1aebddcbe999de70 | 1aebddcbe999de70 | unchanged |
| `review/2-size/probe.r2.mjs` | 8736aa53cc18ef9f | 8736aa53cc18ef9f | unchanged |
| `review/2-size/br.r2.mjs` | f7ba29e524b1d5a5 | c8ea84aa84564bef | scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `review/2-size/run.sh` | d775f552b98b4f4c | 3aff19128a328de3 | scrubbed copy: checkout path x2, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `review/2-size/run.log` | fdf883dfbc2e263b | fdf883dfbc2e263b | unchanged |
| `review/3-replay/b1.mjs` | 7a7cae2d15d4726f | d4666dc5d5e7fe66 | scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `review/3-replay/b1.sh` | 45831c6abb824247 | 45831c6abb824247 | unchanged |
| `review/3-replay/out-b1-Worker-c11c1b23.txt` | 13aaf1eb4ce2a7a0 | 13aaf1eb4ce2a7a0 | unchanged |
| `review/3-replay/out-b1-Worker-c176ce31.txt` | 23c77dfd20129d59 | 23c77dfd20129d59 | unchanged |
| `review/3-replay/again/b1-c11c.txt` | f064439ffa7a0c90 | f064439ffa7a0c90 | unchanged |
| `review/3-replay/again/b1-c176.txt` | 23c77dfd20129d59 | 23c77dfd20129d59 | unchanged |
| `review/4-waiting/shapes.mjs` | 9d0dca3a7357bb82 | 9d0dca3a7357bb82 | unchanged |
| `review/4-waiting/out-shapes.txt` | 9a7827ccbe246389 | 9a7827ccbe246389 | unchanged |
| `review/4-waiting/cells.js` | 0c5ab2094670d317 | 0c5ab2094670d317 | unchanged |
| `review/4-waiting/out-cells-cf007d30.txt` | 42a7c87e956e7cf6 | bd4bb82b4684f69e | scrubbed copy: temporary path x3 replaced by a <placeholder>; nothing else changed |
| `review/4-waiting/out-cells-mNoSkip.txt` | 0aaede6e9473a817 | a6284045954d8e97 | scrubbed copy: temporary path x6 replaced by a <placeholder>; nothing else changed |
| `review/4-waiting/out-tests-mNoSkip.txt` | af48cee26d57f50f | af48cee26d57f50f | unchanged |
| `review/4-waiting/out-shapes-a33c42e0.txt` | dbcfac03baeff4a8 | dbcfac03baeff4a8 | unchanged |
| `review/4-waiting/out-cells-Worker-a33c42e0.txt` | 46c2d7160dcf1363 | 46c2d7160dcf1363 | unchanged |
| `refused/WT-canvas.mjs` | 55bc9cb3456ce46a | 55bc9cb3456ce46a | unchanged |
| `refused/A29-CA-WT.txt` | 4afda6040a8dee39 | 4afda6040a8dee39 | unchanged |
| `refused/cv.mjs` | 43f46cc6bfb8bb03 | 0e42e81f4221d116 | scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `refused/A30-CB-cv.txt` | f534d055248748ce | f534d055248748ce | unchanged |
| `refused/A30-FIN-cv.txt` | 6501ac4516814ee0 | 6501ac4516814ee0 | unchanged |
| `refused/A32-b2.mjs` | 78931da0b798ee2f | 10547fcc210deb47 | scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `refused/A32-b2-c176ce31.txt` | 2099e72858183433 | 2099e72858183433 | unchanged |
| `refused/A32-b2-c11c1b23.txt` | 5b703dda991494a7 | 5b703dda991494a7 | unchanged |
| `refused/A32-b2-64f14d86-fixT.txt` | ca09f3cd68829168 | ca09f3cd68829168 | unchanged |
| `refused/A32-b2-a33c42e0.txt` | a1106a7d791f3a28 | a1106a7d791f3a28 | unchanged |
| `refused/A32-b1-c176ce31.txt` | 23c77dfd20129d59 | 23c77dfd20129d59 | unchanged |
| `refused/A32-b1-a33c42e0.txt` | efc8127f55953567 | efc8127f55953567 | unchanged |
| `refused/A33/matrix.mjs` | 3283ffade7eecd95 | c5d7a1fc38f4b06b | scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `refused/A33/mk-models.py` | 0682e45f509979a7 | 0682e45f509979a7 | unchanged |
| `refused/A33/show.py` | 1fe6bc30c47e17ac | 1fe6bc30c47e17ac | unchanged |
| `refused/A33/MATRIX.txt` | b99492d8b7dd7c09 | b99492d8b7dd7c09 | unchanged |
| `refused/A33/CELLS.txt` | c2b21b691b700bd3 | c2b21b691b700bd3 | unchanged |
| `gates/c176ce31/V07.txt` | bc6952c4e1e0763b | bc6952c4e1e0763b | unchanged |
| `gates/c176ce31/V08.txt` | ca4b3c43f151015b | ca4b3c43f151015b | unchanged |
| `gates/c176ce31/V09.txt` | a06d087975439d72 | a06d087975439d72 | unchanged |
| `gates/c176ce31/V11.txt` | 8f9e704786d3e280 | 8f9e704786d3e280 | unchanged |
| `gates/c176ce31/V12.txt` | 452dba3e9fca707c | 452dba3e9fca707c | unchanged |
| `gates/c176ce31/V13.txt` | b5cacfce1215ca8a | b5cacfce1215ca8a | unchanged |
| `gates/c176ce31/V15.txt` | 16ae034d50c2d860 | 16ae034d50c2d860 | unchanged |
| `gates/c176ce31/V23.txt` | b35cedee293e84ca | b35cedee293e84ca | unchanged |
| `gates/c176ce31/V24.txt` | 6522c30b6b1d6a49 | 6522c30b6b1d6a49 | unchanged |
| `gates/c176ce31/WT.txt` | fa7ef4562fbf8add | fa7ef4562fbf8add | unchanged |
| `gates/c176ce31/head.txt` | 117d0832a3e13ac6 | 117d0832a3e13ac6 | unchanged |
| `gates/a33c42e0/V07.txt` | 4c892f5f8332ad26 | 4c892f5f8332ad26 | unchanged |
| `gates/a33c42e0/V08.txt` | 7ad9a5c11836fc27 | 7ad9a5c11836fc27 | unchanged |
| `gates/a33c42e0/V09.txt` | 37b57553fd76a2a8 | 37b57553fd76a2a8 | unchanged |
| `gates/a33c42e0/V11.txt` | 83f4962c750e5661 | 83f4962c750e5661 | unchanged |
| `gates/a33c42e0/V12.txt` | 3daeeb3dd33c0076 | 3daeeb3dd33c0076 | unchanged |
| `gates/a33c42e0/V13.txt` | e52ba40c7d8094ab | e52ba40c7d8094ab | unchanged |
| `gates/a33c42e0/V15.txt` | b96396deed2d4365 | b96396deed2d4365 | unchanged |
| `gates/a33c42e0/V23.txt` | 404903cdfb76673e | 404903cdfb76673e | unchanged |
| `gates/a33c42e0/V24.txt` | a3cbc69de11dcc4c | a3cbc69de11dcc4c | unchanged |
| `gates/a33c42e0/WT.txt` | f8e0c3a3debb3145 | f8e0c3a3debb3145 | unchanged |
| `gates/a33c42e0/cv.txt` | aea56fabb49a5839 | aea56fabb49a5839 | unchanged |
| `gates/a33c42e0/head.txt` | 9c824a26acee9998 | 9c824a26acee9998 | unchanged |
| `gates/a33c42e0/run.log` | 0a0db0955feca8af | 4edbcb345b57fb99 | scrubbed copy: checkout path x3, private folder name x3 replaced by a <placeholder>; nothing else changed |
| `gates/a33c42e0/step-alloc.txt` | d119eacf5032e40a | d119eacf5032e40a | unchanged |
| `gates/a33c42e0/mutants-0.log` | c37fd7dd049b746b | fa0d30fbf8685794 | scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `gates/a33c42e0/mutants-1.log` | 805f3e40a0f72334 | 2b604035c9c00323 | scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `gates/a33c42e0/mutants-2.log` | 53dbb4403c315188 | 79321e3e6d051e89 | scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `gates/a33c42e0/mutants-3.log` | 5de8b59e462be78a | f4dec3274a0dcfb6 | scrubbed copy: checkout path x1, private folder name x1 replaced by a <placeholder>; nothing else changed |
| `gates/step-alloc.mjs` | 056be3c4f022fb5d | 056be3c4f022fb5d | unchanged |
| `handlers/tests-a33c42e0.txt` | 96fd011f9a32f345 | 7b1a536a0c4bc78b | scrubbed copy: temporary path x11 replaced by a <placeholder>; nothing else changed |
| `handlers/tests-fixed.txt` | d9c8e4d3a8c49184 | d9c8e4d3a8c49184 | unchanged |
| `handlers/review-run1.log` | 0787198d743dd32a | c9d4cefbfbfd883f | scrubbed copy: tool path x1 replaced by a <placeholder>; nothing else changed |
| `handlers/bytes.log` | 2ad2faa2cab058fa | 2ad2faa2cab058fa | unchanged |
| `handlers/alloc.mjs` | 3c7723036094369e | 3c7723036094369e | unchanged |
| `consumers/oc.js` | 834ac92b5338efdf | 834ac92b5338efdf | unchanged |
| `consumers/oc-node.mjs` | 8bf1a0978b5ef703 | 8bf1a0978b5ef703 | unchanged |
| `consumers/oc-node-9ee37b9a.log` | 0be196d2b4e0e89b | 0be196d2b4e0e89b | unchanged |
| `consumers/oc-node-a91fa9d2.log` | 0b93dab50a39653d | 0b93dab50a39653d | unchanged |
| `consumers/oc-browser-a91fa9d2.txt` | 70ad9f83de3aadb8 | 70ad9f83de3aadb8 | unchanged |
| `consumers/oc-handle.mjs` | 560d4951fd87be7b | ec13db1177807478 | scrubbed copy: checkout path x1 replaced by a <placeholder>; nothing else changed |
| `consumers/oc-handle-9ee37b9a.txt` | e28b6a5052098bc8 | e28b6a5052098bc8 | unchanged |
| `consumers/oc-handle-a91fa9d2.txt` | 7072be9db26f1324 | 7072be9db26f1324 | unchanged |
| `consumers/fuzz2c.mjs` | 81c8096351ea2df7 | 81c8096351ea2df7 | unchanged |
| `consumers/fuzz2c-variants.txt` | 7f10eb793e62a932 | 7f10eb793e62a932 | unchanged |
| `consumers/fz.mjs` | b11d3125fb2bb81d | b11d3125fb2bb81d | unchanged |
| `consumers/fz-2000.txt` | 325402dd05dc65e6 | 325402dd05dc65e6 | unchanged |
| `consumers/fz-N.txt` | 3427ed0388ac67da | 3427ed0388ac67da | unchanged |
| `producers/fuzz.mjs` | 24cce29c10d76f1a | 24cce29c10d76f1a | unchanged |
| `producers/mkvar.py` | 88510e54774f47ce | 88510e54774f47ce | unchanged |
| `producers/fuzz-skip.txt` | 695679a70913cfdd | 695679a70913cfdd | unchanged |
| `producers/fuzz-skip-hello.txt` | 15021e48ee4e75eb | 15021e48ee4e75eb | unchanged |
| `producers/fuzz-skip-evict.txt` | 3778a6c39e7c9ee7 | 3778a6c39e7c9ee7 | unchanged |
| `producers/fuzz-skip-hello-evict.txt` | a85ad9cb6cd4e67c | a85ad9cb6cd4e67c | unchanged |
| `producers/fuzz-catch.txt` | 3d4d77ffe778a777 | 3d4d77ffe778a777 | unchanged |
| `producers/fuzz-catch-hello.txt` | 6c2060a8b2842daf | 6c2060a8b2842daf | unchanged |
| `producers/fuzz-catch-evict.txt` | bc7d07fd19f6da86 | bc7d07fd19f6da86 | unchanged |
| `producers/fuzz-catch-hello-evict.txt` | 1cb664d2edb67623 | 1cb664d2edb67623 | unchanged |
| `hosted/ci-50896386215-browser.log.gz` | ab607636b96ae67a | 91baec17a736731f4e7e8f06635da69a543e918b90602e57d1bc7c1343c11b11 | scrubbed copy: runner id x11 replaced by a <placeholder>; nothing else changed |
