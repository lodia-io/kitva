#!/bin/bash
# setup.sh and run.sh in a Linux container of its own, for a Mac that has only Docker, and report.py on the run in the
# same container. The container, named kitva-kwok-<name>, gets CPUS cores and MEMORY, the repository read-only at /src
# and the work directory at /work. It is created before it is started and removed by its id when the run ends, fails or
# is interrupted, so that a name another container has ends with Docker's message and leaves that container alone; a
# name whose run directory exists is refused before anything is made. A file:// journal goes on the container's own disk,
# as etcd's data directory does, so that both stores write to the same kind of disk: file:///var/tmp/<name>.
# usage: docker.sh <name> etcd|<journal URL>
#   CPUS (default 4), MEMORY (default 8g), WORK, and STEPS and QUIET as for run.sh
#   AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN and AWS_REGION, those that are set, reach an s3:// or dynamodb:// journal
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
if [ -e "$WORK/runs/$NAME" ]; then
  echo "docker.sh: $WORK/runs/$NAME exists" >&2
  exit 1
fi
IMAGE=golang:$(awk '$1 == "toolchain" { sub(/^go/, "", $2); print $2 }' "$REPO/go.mod")

TMP=
GOT=
cleanup() {
  trap '' INT TERM HUP
  if [ -s "$TMP/id" ]; then
    set -m
    docker rm -fv "$(cat "$TMP/id")" > /dev/null 2>&1 < /dev/null &
    set +m
    wait $!
  fi
  rm -rf "$TMP"
}
# A trap only notes the signal, and the script polls where it would wait: bash 3.2, macOS's, runs a trap from inside its
# wait, and two signals at once crashed it there, hung it or left the container.
trap 'GOT=${GOT:-130}' INT
trap 'GOT=${GOT:-143}' TERM
trap 'GOT=${GOT:-129}' HUP
TMP=$(mktemp -d) || exit 1
mkdir -p "$WORK" && WORK=$(cd "$WORK" && pwd) || { cleanup; exit 1; }

# The client runs in a process group of its own, as the cleanup's does, so that a signal to ours does not cut it between
# Docker's creating the container and its writing the id, and the script waits for it, whatever signal came, before it
# removes what it made.
set -m
docker create --cidfile "$TMP/id" --init --name "$CONTAINER" --cpus "$CPUS" --memory "$MEMORY" --memory-swap "$MEMORY" \
  -v "$REPO:/src:ro" -v "$WORK:/work" -e WORK=/work -e STEPS -e QUIET \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN -e AWS_REGION \
  "$IMAGE" bash -c '/src/lab/kwok/setup.sh && /src/lab/kwok/run.sh "$@"; code=$?
    [ ! -f "/work/runs/$1/result.tsv" ] || python3 -I /src/lab/kwok/report.py "/work/runs/$1"
    exit "$code"' bash "$@" > /dev/null < /dev/null &
set +m
pid=$!
while kill -0 $pid 2> /dev/null; do sleep 0.05; done
wait $pid
code=$?
if [ -z "$GOT" ] && [ $code -eq 0 ]; then
  docker start -a "$(cat "$TMP/id")" &
  pid=$!
  while [ -z "$GOT" ] && kill -0 $pid 2> /dev/null; do sleep 0.2; done
  [ -n "$GOT" ] || { wait $pid; code=$?; }
fi
cleanup
exit "${GOT:-$code}"
