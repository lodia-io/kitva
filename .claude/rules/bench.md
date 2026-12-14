---
paths:
  - "test/bench/**"
  - ".github/workflows/ci.yml"
  - ".github/workflows/nightly-bench.yml"
  - "Makefile"
---

# The benchmark

What it measures, its bounds and why they stand where they do are in [docs/decisions/speed-and-cost.md](../../docs/decisions/speed-and-cost.md); a change to a workload, a bound or the way noise is handled changes that file in the same commit.

- A bound moves only with the measurement that moves it, written in the decision's file, and the reason in the commit's message.
- A bound is never loosened to let a change through without the owner's word.
- The workflow `nightly-bench.yml` runs on demand, on a pull request that changes it, `test/bench/**` or the Makefile, and every night; never add a path of Kitva's own code to its triggers.
