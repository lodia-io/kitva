---
paths:
  - "lab/*"
  - ".github/workflows/nightly-lab.yml"
---

# The lab

What its nightly run does and what fails it are in [docs/decisions/proving-it.md](../../docs/decisions/proving-it.md); a change to either changes that file in the same commit.

- A scenario puts what it saw into its result, and what of it is a fault is decided in `lab/faults.py` alone, with a row in `lab/faults_test.py` for each.
- What a lost write would change is read before the client can write again.
- The workflow runs at night, on demand, and on a pull request that changes the lab's own files, never on Kitva's code.
