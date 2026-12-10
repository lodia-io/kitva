#!/usr/bin/env bash
# Runs every sh block of a recipe document, fenced at the start of a line, in order, as one script from the
# repository's root, so that CI runs the document as a reader would.
set -euo pipefail
doc=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
cd "$(dirname "$0")/../.."
script=$(awk '/^```sh[[:space:]]*$/ { on = 1; next } /^```[[:space:]]*$/ { on = 0 } on' "$doc")
if [ -z "$script" ]; then
  echo "$1 has no sh block" >&2
  exit 1
fi
exec bash -euxo pipefail -c "$script"
