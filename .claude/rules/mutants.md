---
paths:
  - "test/mutants/**"
---

# The mutants

What each mutant breaks and which tests it must fail is in [docs/decisions/proving-it.md](../../docs/decisions/proving-it.md); a change to what the mutants run changes that file in the same commit.

- A patch's header names the tests it must fail: one line saying what it breaks, then `Fails: <package> <tests>` lines, run under `-race`, and `Fails without -race: <package> <tests>` lines, as the simulation's is; a package may have one of each, and nothing in the header starts like a diff.
- A timeout does not count as caught, nor does a run killed from outside: a test that hangs under its mutant is not named.
- A mutant that a change leaves alive is fixed by a test, or named in the decision with the reason; it is never dropped from `patches/`.
- A patch applies to the tree as it stands: when the code a patch breaks moves, the patch is carried to where the same rule lives now, and the decision says so where the break changed shape.
