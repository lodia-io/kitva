#!/usr/bin/env bash
# Runs Kubernetes' conformance suite on kind with kube-apiserver's only store on a Kitva container, then checks the
# artifacts it saved. Needs docker, go, make, curl, python3, yq (mikefarah's), and kind and hydrophone at the versions below.
#   run.sh [--parallel N] [--output DIR]   the run, then the checks; DIR must be empty or absent
# Every container, volume, cluster and image tag a run makes carries an id of its own, so that two runs on one Docker host
# never touch each other's, and a run removes only what bears its id.
#   run.sh check DIR                       the checks alone, on the artifacts of a run
set -euo pipefail

KIND_VERSION=v0.33.0
HYDROPHONE_VERSION=v0.8.0
# A bump of KUBERNETES_VERSION changes the three lines together: the node image's digest and the SHA-256 of
# test/conformance/testdata/conformance.yaml at that tag.
KUBERNETES_VERSION=v1.37.0
NODE_DIGEST=sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5
CONFORMANCE_SHA256=e0d4721c3fcc3e36200638cdeda3aa11500d3dfdfba3f903602eb1864b34a1c7
NETWORK=kind
MANIFESTS=/etc/kubernetes/manifests

here=$(cd "$(dirname "$0")" && pwd)

die() {
  echo "FAILED: $*" >&2
  exit 1
}

need() { command -v "$1" >/dev/null || die "$1 is not installed"; }

retry() {
  local tries=$1 n=1
  shift
  until "$@"; do
    [ "$n" -lt "$tries" ] || return 1
    n=$((n + 1))
    sleep 1
  done
}

say() { echo "== $(date -u +%H:%M:%S) $*"; }

sha256() { python3 -I -c 'import hashlib, sys; print(hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest())' "$1"; }

failures=0
bad() {
  echo "FAIL: $*" >&2
  failures=$((failures + 1))
}
good() { echo "ok: $*"; }

status_of() { head -n 1 "$1" 2>/dev/null || true; }

check_list() {
  if [ "$(sha256 "$dir/conformance.yaml" 2>/dev/null || true)" != "$CONFORMANCE_SHA256" ]; then
    bad "conformance.yaml is missing or is not the file of $KUBERNETES_VERSION (SHA-256 $CONFORMANCE_SHA256)"
    return
  fi
  if ! names=$(yq '.[].codename' "$dir/conformance.yaml") || [ -z "$names" ]; then
    bad "conformance.yaml holds no codenames"
    return
  fi
  count=$(printf '%s\n' "$names" | grep -c .)
  good "$count specs on the conformance list of $KUBERNETES_VERSION"
}

check_nodes() {
  if [ "$(status_of "$dir/nodes.txt.exit")" != 0 ]; then
    bad "the nodes' versions were not listed: nodes.txt.exit is not 0"
  elif [ "$(sort "$dir/nodes.txt" 2>/dev/null | uniq -c | awk '{ $1 = $1 } 1')" != "3 $KUBERNETES_VERSION" ]; then
    bad "the nodes are not three at $KUBERNETES_VERSION: $(tr '\n' ' ' <"$dir/nodes.txt" 2>/dev/null)"
  else
    good "three nodes at $KUBERNETES_VERSION"
  fi
}

check_hydrophone() {
  if [ "$(status_of "$dir/hydrophone.exit")" = 0 ]; then
    good "hydrophone exited 0"
  else
    bad "hydrophone did not exit 0: hydrophone.exit is $(status_of "$dir/hydrophone.exit")"
  fi
}

check_specs() {
  local report status=0
  [ -n "$names" ] || return 0
  report=$(printf '%s\n' "$names" | python3 -I "$here/junit.py" "$dir"/junit_*.xml) || status=$?
  if [ "$status" -eq 0 ]; then
    good "$report"
  else
    printf '%s\n' "$report" | while IFS= read -r line; do echo "FAIL: specs: $line" >&2; done
    failures=$((failures + 1))
  fi
}

check_summary() {
  local log=$dir/e2e.log before=$failures last ran passed
  if [ ! -s "$log" ]; then
    bad "e2e.log is missing or empty"
    return
  fi
  last=$(awk 'NF { line = $0 } END { print line }' "$log")
  ran=$(sed -n 's/^Ran \([0-9]*\) of [0-9]* Specs in .*$/\1/p' "$log")
  passed=$(sed -n 's/^SUCCESS! -- \([0-9]*\) Passed | 0 Failed | 0 Pending | [0-9]* Skipped$/\1/p' "$log")
  [ "$last" = "Test Suite Passed" ] || bad "e2e.log ends with \"$last\", not ginkgo's \"Test Suite Passed\""
  [ -n "$count" ] && [ "$ran" = "$count" ] || bad "ginkgo ran \"$ran\" specs, not the \"$count\" of the list"
  [ -n "$count" ] && [ "$passed" = "$count" ] || bad "ginkgo's summary is not \"SUCCESS! -- $count Passed | 0 Failed | 0 Pending\": \"$passed\""
  [ "$failures" -ne "$before" ] || good "ginkgo ran $ran specs and ends with Test Suite Passed"
}

check_manifests() {
  if [ "$(status_of "$dir/manifests.txt.exit")" != 0 ]; then
    bad "the manifest directory was not listed: manifests.txt.exit is not 0"
  elif [ "$(sort "$dir/manifests.txt" 2>/dev/null | tr '\n' ' ')" != "kube-apiserver.yaml kube-controller-manager.yaml kube-scheduler.yaml " ]; then
    bad "the manifest directory does not hold kube-apiserver, kube-controller-manager and kube-scheduler alone: $(tr '\n' ' ' <"$dir/manifests.txt" 2>/dev/null)"
  else
    good "the manifest directory holds kube-apiserver, kube-controller-manager and kube-scheduler alone"
  fi
}

check_flags() {
  local file=$dir/kube-apiserver.yaml endpoint flags
  endpoint=$(head -n 1 "$dir/endpoint.txt" 2>/dev/null || true)
  if [ "$(status_of "$dir/kube-apiserver.yaml.exit")" != 0 ] || [ ! -s "$file" ] || [ -z "$endpoint" ]; then
    bad "kube-apiserver's manifest or Kitva's endpoint was not saved"
  elif grep -q -- '--etcd-servers-overrides' "$file"; then
    bad "kube-apiserver has --etcd-servers-overrides"
  else
    flags=$(grep -- '--etcd-servers' "$file" | sed 's/^[[:space:]]*//' || true)
    if [ "$flags" = "- --etcd-servers=$endpoint" ]; then
      good "kube-apiserver has --etcd-servers=$endpoint alone"
    else
      bad "kube-apiserver's --etcd-servers is not $endpoint alone: $(printf '%s' "$flags" | tr '\n' ' ')"
    fi
  fi
}

check_kitva_log() {
  local log=$dir/kitva.log info='^time=[^ ]+ level=INFO '
  if [ ! -s "$log" ]; then
    bad "kitva.log is missing or empty"
    return
  fi
  if grep -qvE "$info" "$log"; then
    bad "Kitva's log has a line that is not slog's at INFO: $(grep -vE "$info" "$log" | head -n 3)"
  else
    good "Kitva's log holds slog's lines at INFO alone"
  fi
  if [ "$(grep -cF 'msg="the lock is taken"' "$log" || true)" = 1 ] && [ "$(grep -cF 'msg="the lock is taken" term=1 ' "$log" || true)" = 1 ]; then
    good "Kitva took the lock once, at term 1"
  else
    bad "Kitva did not take the lock exactly once at term 1: $(grep -F 'msg="the lock is taken"' "$log" | tr '\n' ' ')"
  fi
}

check_container() {
  local before after
  before=$(head -n 1 "$dir/container-start.txt" 2>/dev/null || true)
  after=$(head -n 1 "$dir/container-end.txt" 2>/dev/null || true)
  if ! printf '%s\n' "$before" | grep -qE '^running=true restarting=false restarts=0 exit=0 started=[0-9][0-9TZ:.+-]*$'; then
    bad "the container did not run when it was started: \"$before\""
  elif [ "$after" != "$before" ]; then
    bad "the container restarted or stopped: \"$before\" at the start, \"$after\" at the end"
  else
    good "the container ran from its start to the end of the run, never restarted"
  fi
}

check_journal() {
  local config
  config=$(head -n 1 "$dir/container-config.txt" 2>/dev/null || true)
  case $config in
    "cmd=run -journal file:///data?"*" mounts=volume:/data ") good "Kitva's journal is file:///data, in a volume mounted at /data" ;;
    *) bad "Kitva's journal is not file:///data in a volume mounted at /data alone: \"$config\"" ;;
  esac
}

check_metrics() {
  local served
  served=$(awk '
    /^grpc_server_handled_total\{/ && /grpc_code="OK"/ && /grpc_service="etcdserverpb.KV"/ {
      if (/grpc_method="Range"/) range += $NF
      if (/grpc_method="Txn"/) txn += $NF
    }
    END { printf "%.0f %.0f", range, txn }' "$dir/metrics.txt" 2>/dev/null || true)
  case $served in
    '' | '0 '* | *' 0') bad "Kitva's metrics count no Range or no Txn call served: \"$served\"" ;;
    *) good "Kitva served ${served% *} Range and ${served#* } Txn calls" ;;
  esac
}

check() {
  dir=$1
  [ -d "$dir" ] || die "$dir is not a directory"
  names=
  count=
  failures=0
  check_list
  check_nodes
  check_hydrophone
  check_specs
  check_summary
  check_manifests
  check_flags
  check_kitva_log
  check_container
  check_journal
  check_metrics
  [ "$failures" -eq 0 ] || die "$failures of the checks of $dir failed"
  echo "all checks of $dir passed"
}

cleanup() {
  local status=$?
  trap - EXIT
  set +eu
  if [ "$status" -ne 0 ] || [ -z "$finished" ]; then
    docker logs "$NAME" >"$out/kitva.log" 2>&1
    kind export logs "$out/kind-logs" --name "$NAME" >/dev/null 2>&1
  fi
  kind delete cluster --name "$NAME" --kubeconfig "$KCFG"
  docker rm -f -v "$NAME" >/dev/null 2>&1
  docker volume rm -f "$NAME" >/dev/null 2>&1
  docker rmi "$IMAGE" >/dev/null 2>&1
  rm -rf "$work"
  exit "$status"
}

# Saves what a command prints, what it prints on stderr and its exit status, which the checks read.
capture() {
  local file=$1 status=0
  shift
  "$@" >"$file" 2>"$file.err" || status=$?
  echo "$status" >"$file.exit"
}

run() {
  local parallel=4 status=0 admin ip id
  out=conformance-out
  while [ $# -gt 0 ]; do
    case $1 in
      --parallel)
        [ $# -ge 2 ] || die "--parallel needs a value"
        parallel=$2
        shift 2
        ;;
      --output)
        [ $# -ge 2 ] || die "--output needs a value"
        out=$2
        shift 2
        ;;
      *) die "unknown argument $1" ;;
    esac
  done
  case $parallel in '' | *[!0-9]* | 0) die "--parallel is not a positive number" ;; esac
  [ -n "$out" ] || die "--output is empty"
  # A command that is not given the cluster's kubeconfig fails instead of reading the current context.
  export KUBECONFIG=/nonexistent

  need docker
  need go
  need make
  need curl
  need python3
  need yq
  need kind
  need hydrophone
  grep -q 'mikefarah/yq' <<<"$(yq --version)" || die "yq is not mikefarah's"
  [ "$(kind version | awk '{ print $2 }')" = "$KIND_VERSION" ] || die "kind is not $KIND_VERSION: $(kind version)"
  grep -qE "^[[:space:]]+mod[[:space:]]+sigs.k8s.io/hydrophone[[:space:]]+$HYDROPHONE_VERSION[[:space:]]" <<<"$(go version -m "$(command -v hydrophone)")" ||
    die "hydrophone is not $HYDROPHONE_VERSION"
  docker info >/dev/null 2>&1 || die "docker does not answer"
  id=$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')
  NAME=kitva-conformance-$id
  IMAGE=kitva:conformance-$id
  mkdir -p "$out"
  [ -z "$(ls -A "$out")" ] || die "$out is not empty"
  out=$(cd "$out" && pwd)
  cd "$here/../.."

  work=$(mktemp -d)
  KCFG=$work/kubeconfig
  finished=
  trap cleanup EXIT

  say "the conformance list of $KUBERNETES_VERSION"
  curl -fsSL --retry 3 --max-time 60 -o "$out/conformance.yaml" "https://raw.githubusercontent.com/kubernetes/kubernetes/$KUBERNETES_VERSION/test/conformance/testdata/conformance.yaml"
  dir=$out
  check_list
  [ "$failures" -eq 0 ] || die "the conformance list is not the one pinned"

  say "Kitva's image $IMAGE"
  make image IMAGE="$IMAGE" >/dev/null

  say "Kitva $NAME on the network $NETWORK"
  docker network inspect "$NETWORK" >/dev/null 2>&1 ||
    docker network create -d bridge -o com.docker.network.bridge.enable_ip_masquerade=true "$NETWORK" >/dev/null
  docker volume create "$NAME" >/dev/null
  docker run -d --name "$NAME" --network "$NETWORK" --restart no -p 127.0.0.1::9090 -v "$NAME":/data \
    "$IMAGE" run -journal 'file:///data?prefix=conformance/' -listen :2379 -admin :9090 >/dev/null
  admin=$(docker port "$NAME" 9090/tcp | head -n 1 | sed 's/^.*://')
  retry 30 curl -sf --max-time 2 "http://127.0.0.1:$admin/readyz" >/dev/null || die "Kitva was not ready after 30 tries"
  ip=$(docker inspect -f "{{(index .NetworkSettings.Networks \"$NETWORK\").IPAddress}}" "$NAME")
  [ -n "$ip" ] || die "Kitva has no address on $NETWORK"
  echo "http://$ip:2379" >"$out/endpoint.txt"
  docker inspect -f 'running={{.State.Running}} restarting={{.State.Restarting}} restarts={{.RestartCount}} exit={{.State.ExitCode}} started={{.State.StartedAt}}' "$NAME" >"$out/container-start.txt"
  docker inspect -f 'cmd={{join .Config.Cmd " "}} mounts={{range .Mounts}}{{.Type}}:{{.Destination}} {{end}}' "$NAME" >"$out/container-config.txt"

  say "kind $KIND_VERSION with $NODE_DIGEST, one control plane and two workers, etcd at $(cat "$out/endpoint.txt")"
  cat >"$out/kind.yaml" <<EOF
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
- role: control-plane
- role: worker
- role: worker
kubeadmConfigPatches:
- |
  kind: ClusterConfiguration
  etcd:
    external:
      endpoints:
      - $(cat "$out/endpoint.txt")
EOF
  # Without --retain kind deletes the nodes of a failed create, and the cleanup has no logs of them to export.
  kind create cluster --name "$NAME" --retain --image "kindest/node:$KUBERNETES_VERSION@$NODE_DIGEST" --config "$out/kind.yaml" --kubeconfig "$KCFG" --wait 300s
  say "the cluster is ready after $SECONDS s"

  capture "$out/nodes.txt" docker exec "$NAME-control-plane" kubectl --kubeconfig /etc/kubernetes/admin.conf get nodes -o 'jsonpath={range .items[*]}{.status.nodeInfo.kubeletVersion}{"\n"}{end}'
  capture "$out/manifests.txt" docker exec "$NAME-control-plane" ls -1 "$MANIFESTS"
  capture "$out/kube-apiserver.yaml" docker exec "$NAME-control-plane" cat "$MANIFESTS/kube-apiserver.yaml"
  failures=0
  check_nodes
  check_manifests
  check_flags
  [ "$failures" -eq 0 ] || die "the control plane does not run on Kitva as designed"

  say "hydrophone $HYDROPHONE_VERSION --conformance --parallel $parallel"
  hydrophone --kubeconfig "$KCFG" --conformance --parallel "$parallel" --output-dir "$out" 2>&1 | tee "$out/hydrophone.log" || status=$?
  echo "$status" >"$out/hydrophone.exit"
  say "hydrophone exited $status after $SECONDS s"

  curl -sf --max-time 10 "http://127.0.0.1:$admin/metrics" >"$out/metrics.txt" || true
  docker logs "$NAME" >"$out/kitva.log" 2>&1
  docker inspect -f 'running={{.State.Running}} restarting={{.State.Restarting}} restarts={{.RestartCount}} exit={{.State.ExitCode}} started={{.State.StartedAt}}' "$NAME" >"$out/container-end.txt"

  say "the checks"
  check "$out"
  finished=1
  say "done after $SECONDS s"
}

case ${1:-} in
  check)
    need yq
    need python3
    [ $# -eq 2 ] || die "usage: run.sh check DIR"
    check "$2"
    ;;
  *) run "$@" ;;
esac
