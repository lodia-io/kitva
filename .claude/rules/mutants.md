---
paths:
  - "test/mutants/**"
---

# The mutants

How `make mutants` runs a patch, and which breaks have one, is in [docs/decisions/proving-it.md](../../docs/decisions/proving-it.md); a change to either changes that file in the same commit.
What a patch breaks is its first line.

- A patch's header names the tests it must fail: one line saying what it breaks, then `Fails: <package> <tests>` lines, run under `-race`, and `Fails without -race: <package> <tests>` lines, as the simulation's is; a package may have one of each, and nothing in the header starts like a diff.
- A timeout does not count as caught, nor does a run killed from outside: a test that hangs under its mutant is not named.
- A patch names a test only when the test failed under it in each of 50 runs alone at one core, at two and at four, under `-race`: a mutant gets half the machine's cores, and some tests fail only where two goroutines run side by side.
- A mutant that a change leaves alive is fixed by a test.
  A patch goes when the rule it breaks goes, or when it no longer fits the rule for adding one.
- A patch is added only for a break that harms data or the lock, stays silent, and is caught by a few tests that rest on timing or interleaving, since such a test can go weak unseen.
  A break that many tests catch, that an ordinary test plainly catches, or that only costs requests or time has no patch.
- A patch is named by what it breaks, without a number, and its first line says in full what it breaks.
- A patch applies to the tree as it stands: when the code a patch breaks moves, the patch is carried to where the same rule lives now, and its first line says what it breaks there.
