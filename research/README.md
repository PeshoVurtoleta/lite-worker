# research: the evidence behind the articles

Articles about lite-worker cite measurements, probes and models. This folder holds what they cite, one subfolder per article, so that a reader can follow a number to the line it came from.

| folder | article |
|---|---|
| [`lossless-lane/`](lossless-lane/INDEX.md) | "My lossless worker lane loses to plain batching in 48 of 60 cases. I ship it anyway." |
| [`torn-frame/`](torn-frame/INDEX.md) | "One missing store: the torn frame only ARM could see" |
| [`canvas-audits/`](canvas-audits/INDEX.md) | "Two canvases, one control each: what four audits found in a finished worker library" |
| [`gates-that-fail/`](gates-that-fail/INDEX.md) | "Test the test: gates that could not fail, and how I made them" |

- **INDEX.md** in each folder has one row per number: the claim, the file and line, the build, and whether a test asserts it on every run or it is a measurement on one machine.
- **SCRUB.md** lists what was changed in each copy. The logs are copies: local paths, process ids and the private folder's name are replaced by a `<placeholder>`, and a changed text file says so in its first lines. No number was changed.
- Builds are named by commit and by the first 8 characters of the sha256 of `Worker.js`, never by a version alone.
- The design research is in [`RESEARCH.md`](../RESEARCH.md), the defects and refused designs in [`LEDGER.md`](../LEDGER.md), the benchmarks in [`bench/`](../bench/RESULTS.md). None of this folder ships to npm.
