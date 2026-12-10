---
paths:
  - "docs/recipes/**"
  - "hack/recipes/**"
  - ".github/workflows/recipe-*.yml"
---

# Recipes

The decision is in [docs/decisions/recipes.md](../../docs/decisions/recipes.md).

- A recipe runs from its document: `hack/recipes/run.sh` runs every block fenced ```` ```sh ```` at the start of a line, in order, as one script; a block a reader runs by hand is fenced ```` ```sh skip ````.
- Every `kubectl`, `helm` and `kind` command names its kubeconfig; nothing reads or switches the current context.
- The blocks run alike in bash and zsh, and every wait has a bound.
- A recipe's workflow runs at night, on demand, and on a pull request that changes the recipe's own files or `hack/recipes/run.sh`, never on Kitva's code.
- A number in a recipe is one that ran, with its date and where it ran.
