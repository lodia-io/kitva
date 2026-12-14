#!/bin/bash
# setup.sh and run.sh in a Linux container of its own, for a Mac, and then report.py on the run. The container, named
# kitva-kwok-<name>, gets CPUS cores and MEMORY, the repository read-only at /src and the work directory at /work, and
# is removed when the run ends, fails or is interrupted. A file:// journal goes on the container's own disk, as etcd's
# data directory does, so that both stores write to the same kind of disk: file:///tmp/<name>.
# usage: docker.sh <name> etcd|<journal URL>
#   CPUS (default 4), MEMORY (default 8g), WORK, and STEPS and QUIET as for run.sh
set -u

LAB=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$LAB/../.." && pwd)
WORK=${WORK:-$LAB/.work}
CPUS=${CPUS:-4}
MEMORY=${MEMORY:-8g}

if [ $# -ne 2 ]; then
  echo "usage: docker.sh <name> etcd|<journal URL>" >&2
  exit 2
fi
NAME=$1
CONTAINER=kitva-kwok-$NAME
IMAGE=golang:$(awk '$1 == "toolchain" { sub(/^go/, "", $2); print $2 }' "$REPO/go.mod")
mkdir -p "$WORK"

trap 'docker rm -f "$CONTAINER" > /dev/null 2>&1' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

docker run --rm --init --name "$CONTAINER" --cpus "$CPUS" --memory "$MEMORY" --memory-swap "$MEMORY" \
  -v "$REPO:/src:ro" -v "$WORK:/work" -e WORK=/work -e STEPS -e QUIET \
  "$IMAGE" bash -c '/src/lab/kwok/setup.sh && /src/lab/kwok/run.sh "$@"' bash "$@" &
wait $!
code=$?

if [ -f "$WORK/runs/$NAME/result.tsv" ]; then
  python3 -I "$LAB/report.py" "$WORK/runs/$NAME"
fi
exit "$code"
