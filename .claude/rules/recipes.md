---
paths:
  - "docs/recipes/**"
  - "hack/recipes/**"
  - ".github/workflows/nightly-recipe-*.yml"
  - ".github/workflows/image.yml"
  - "Dockerfile"
---

# Recipes

The decision is in [docs/decisions/recipes.md](../../docs/decisions/recipes.md).

- A recipe runs from its document: `hack/recipes/run.sh` runs every block fenced ```` ```sh ```` at the start of a line, in order, as one script; a block a reader runs by hand is fenced ```` ```sh skip ````.
- Every `kubectl` and `helm` command names its kubeconfig, and `kind` writes its kubeconfig to a file of the recipe's own; nothing reads or switches the current context.
- The blocks run alike in bash and zsh, and every wait has a bound.
- A recipe's workflow runs at night, on demand, and on a pull request that changes the recipe's own files or `hack/recipes/run.sh`, never on Kitva's code.
- A check fails on every claim of its document that it can test; a number it only prints is not a check.
- A number in a recipe is one that ran, with its date and where it ran.
- A recipe's secrets are random, never written in the document; on a host others share they live in files only root, or the user who runs the recipe, reads.
- The image is built from the binaries `make binaries` cross-compiles, with no emulation, and stays private on GHCR until the first release, so the recipes build `kitva:dev`.
