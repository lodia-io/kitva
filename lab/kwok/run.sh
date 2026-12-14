#!/bin/bash
# One store, a Kubernetes control plane on it and KWOK's simulated nodes and pods, grown in steps and measured at each.
# At a step, once every node is Ready, every pod available and a minute has passed, it records the nodes not Ready, the
# resident memory of the store and of the API server, the store's size, 50 creates through the API server, 200 puts
# straight to the store and, on Kitva, QUIET seconds of the journal's request counters at rest; then the store is
# stopped and started again, which a mem:// journal cannot be, for what it holds ends with the process. The figures are
# appended to $WORK/runs/<name>/result.tsv, which report.py reads. A step that does not settle in its limit ends the
# run with exit 1; what the run started is stopped by process id when it ends, fails or is interrupted.
# usage: run.sh <name> etcd|<journal URL>
#   STEPS  the steps NODES:PODS, each a cluster of that size and larger than the one before (default "100:3000"); PODS a multiple of 100, at most 110 a node
#   QUIET  seconds of request counters at rest at each step (default 180)
#   WORK   the directory setup.sh filled (default: .work beside this script)
# A file:// journal's directory is made if it is missing and must be empty; an s3:// journal's prefix must hold nothing.
# It listens on 127.0.0.1, ports 27960 to 27964, and refuses to start when one is in use.
set -u -o pipefail

LAB=$(cd "$(dirname "$0")" && pwd)
WORK=${WORK:-$LAB/.work}
BIN=$WORK/bin
PKI=$WORK/pki
STEPS=${STEPS:-100:3000}
QUIET=${QUIET:-180}
STORE_PORT=27960
ADMIN_PORT=27961
PEER_PORT=27962
API_PORT=27963
KWOK_PORT=27964

die() {
  echo "run.sh: $*" >&2
  exit 1
}

[ $# -eq 2 ] || die "usage: run.sh <name> etcd|<journal URL>"
NAME=$1
JOURNAL=$2
[[ $NAME =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || die "the name $NAME is not letters, digits, '.', '_' and '-'"
case $JOURNAL in
  etcd) KIND="etcd" ;;
  mem://*) KIND="mem" ;;
  file://*) KIND="file" ;;
  *) KIND="kitva" ;;
esac
[[ $QUIET =~ ^[0-9]+$ ]] || die "QUIET $QUIET is not a number of seconds"

read -ra STEP_LIST <<< "$STEPS"
last_n=0
last_p=0
for step in "${STEP_LIST[@]}"; do
  [[ $step =~ ^([1-9][0-9]*):([1-9][0-9]*)$ ]] || die "the step $step is not NODES:PODS"
  n=${BASH_REMATCH[1]}
  p=${BASH_REMATCH[2]}
  [ "$n" -gt "$last_n" ] && [ "$p" -gt "$last_p" ] || die "the step $step does not grow both nodes and pods"
  [ $((p % 100)) -eq 0 ] || die "the step $step: PODS is not a multiple of 100"
  [ "$p" -le $((n * 110)) ] || die "the step $step: more than 110 pods a node"
  last_n=$n
  last_p=$p
done

busy() { (exec 3<> "/dev/tcp/127.0.0.1/$1") 2> /dev/null; }
for port in $STORE_PORT $ADMIN_PORT $PEER_PORT $API_PORT $KWOK_PORT; do
  ! busy "$port" || die "port $port is in use"
done
for f in kitva etcd benchmark kube-apiserver kube-controller-manager kube-scheduler kubectl kwok; do
  [ -x "$BIN/$f" ] || die "$BIN/$f is missing: run setup.sh"
done

if [ "$KIND" = file ]; then
  dir=${JOURNAL#file://}
  dir=${dir%%\?*}
  mkdir -p "$dir"
  [ -z "$(ls -A "$dir")" ] || die "$dir is not empty: a run starts from an empty journal"
fi
RUN=$WORK/runs/$NAME
mkdir -p "$WORK/runs"
mkdir "$RUN" 2> /dev/null || die "$RUN exists"
DATA=
if [ "$KIND" = etcd ]; then
  DATA=$(mktemp -d "${TMPDIR:-/tmp}/kitva-kwok-etcd.XXXXXX")
fi
export KUBECONFIG=$RUN/kubeconfig
STEP=-

say() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$RUN/run.log"; }
record() {
  [ -n "$2" ] || fail "no value for $1"
  printf '%s\t%s\t%s\n' "$STEP" "$1" "$2" >> "$RUN/result.tsv"
  say "$STEP $1 $2"
}
fail() {
  say "$*"
  printf '%s\t%s\t%s\n' "$STEP" failed "$*" >> "$RUN/result.tsv"
  exit 1
}
now() { date +%s.%N; }
since() { awk -v a="$1" -v b="$(now)" 'BEGIN{printf "%.1f", b-a}'; }
kc() { "$BIN/kubectl" --kubeconfig "$KUBECONFIG" "$@"; }
store_curl() { curl -s --cacert "$PKI/ca.crt" --cert "$PKI/etcd-client.crt" --key "$PKI/etcd-client.key" "$@"; }

PIDS=()
NAMES=()
STORE_PID=
# spawn <name> <command>...: starts it, its output appended to $RUN/<name>.log, and leaves its pid in $PID.
spawn() {
  local name=$1
  shift
  "$@" >> "$RUN/$name.log" 2>&1 < /dev/null &
  PID=$!
  PIDS+=("$PID")
  NAMES+=("$name")
}
# forget <pid>: the process is no longer one whose exit fails the run.
forget() {
  local i pids=() names=()
  for i in "${!PIDS[@]}"; do
    if [ "${PIDS[i]}" != "$1" ]; then
      pids+=("${PIDS[i]}")
      names+=("${NAMES[i]}")
    fi
  done
  PIDS=("${pids[@]}")
  NAMES=("${names[@]}")
}
# halt <pid>: SIGTERM, SIGKILL after 60 s, and waits until it is gone.
halt() {
  local i
  kill -TERM "$1" 2> /dev/null
  for ((i = 0; i < 600; i++)); do
    kill -0 "$1" 2> /dev/null || break
    sleep 0.1
  done
  kill -KILL "$1" 2> /dev/null
  wait "$1" 2> /dev/null
  return 0
}
check() {
  local i
  for i in "${!PIDS[@]}"; do
    kill -0 "${PIDS[i]}" 2> /dev/null || fail "${NAMES[i]} exited"
  done
}
finish() {
  local code=$? i
  trap '' INT TERM
  trap - EXIT
  for ((i = ${#PIDS[@]} - 1; i >= 0; i--)); do
    [ "${PIDS[i]}" = "$STORE_PID" ] || halt "${PIDS[i]}"
  done
  [ -z "$STORE_PID" ] || halt "$STORE_PID"
  if [ -n "$DATA" ]; then
    rm -rf "$DATA"
  fi
  exit "$code"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# wait_for <function> <target> <limit s> <interval s>: until the function prints at least target.
wait_for() {
  local t0=$SECONDS
  while [ $((SECONDS - t0)) -lt "$3" ]; do
    [ "$("$1")" -ge "$2" ] && return 0
    check
    sleep "$4"
  done
  return 1
}
# nap <seconds>: sleeps, and fails once a process of the run has exited.
nap() {
  local i
  for ((i = 0; i < $1; i++)); do
    check
    sleep 1
  done
}
ready_nodes() { kc get nodes --no-headers 2> /dev/null | awk '$2=="Ready"' | wc -l; }
available() { kc get deploy -n load -o jsonpath='{range .items[*]}{.status.availableReplicas}{"\n"}{end}' 2> /dev/null | awk '{s+=$1} END{print s+0}'; }
rss_mib() { echo $(($(ps -o rss= -p "$1") / 1024)); }

store_start() {
  if [ "$KIND" = etcd ]; then
    spawn store "$BIN/etcd" --name s --data-dir "$DATA" --quota-backend-bytes 8589934592 --log-level warn \
      --listen-client-urls "https://127.0.0.1:$STORE_PORT" --advertise-client-urls "https://127.0.0.1:$STORE_PORT" \
      --listen-peer-urls "http://127.0.0.1:$PEER_PORT" --initial-advertise-peer-urls "http://127.0.0.1:$PEER_PORT" \
      --initial-cluster "s=http://127.0.0.1:$PEER_PORT" \
      --cert-file "$PKI/store.crt" --key-file "$PKI/store.key" --trusted-ca-file "$PKI/ca.crt" --client-cert-auth
  else
    spawn store "$BIN/kitva" run -journal "$JOURNAL" -listen "127.0.0.1:$STORE_PORT" -admin "127.0.0.1:$ADMIN_PORT" \
      -cert-file "$PKI/store.crt" -key-file "$PKI/store.key" -trusted-ca-file "$PKI/ca.crt" -client-cert-auth
  fi
  STORE_PID=$PID
}
store_ready() {
  local i
  for ((i = 0; i < $1 * 10; i++)); do
    if [ "$KIND" = etcd ]; then
      store_curl -f -o /dev/null "https://127.0.0.1:$STORE_PORT/health" && return 0
    else
      [ "$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$ADMIN_PORT/readyz")" = 200 ] && return 0
    fi
    kill -0 "$STORE_PID" 2> /dev/null || return 1
    sleep 0.1
  done
  return 1
}
store_bytes() {
  if [ "$KIND" = etcd ]; then
    store_curl "https://127.0.0.1:$STORE_PORT/metrics" | awk '$1=="etcd_mvcc_db_total_size_in_bytes"{print $2}'
  else
    curl -s "http://127.0.0.1:$ADMIN_PORT/metrics" | awk '$1=="kitva_live_bytes"{print $2}'
  fi
}
requests() {
  curl -s "http://127.0.0.1:$ADMIN_PORT/metrics" | sed -n 's/^kitva_bucket_requests_total{op="\([a-z]*\)"} \(.*\)$/\1 \2/p'
}

control_plane_start() {
  local i
  cat > "$KUBECONFIG" << EOF
apiVersion: v1
kind: Config
clusters:
- name: kwok
  cluster: {server: "https://127.0.0.1:$API_PORT", certificate-authority: $PKI/ca.crt}
users:
- name: admin
  user: {client-certificate: $PKI/admin.crt, client-key: $PKI/admin.key}
contexts:
- name: kwok
  context: {cluster: kwok, user: admin}
current-context: kwok
EOF
  {
    cat << EOF
apiVersion: config.kwok.x-k8s.io/v1alpha1
kind: KwokConfiguration
options:
  nodeLeaseParallelism: 16
  nodePlayStageParallelism: 16
  podPlayStageParallelism: 16
---
EOF
    cat "$WORK/stage-fast.yaml"
  } > "$RUN/kwok.yaml"
  spawn apiserver "$BIN/kube-apiserver" --etcd-servers="https://127.0.0.1:$STORE_PORT" --etcd-cafile="$PKI/ca.crt" \
    --etcd-certfile="$PKI/etcd-client.crt" --etcd-keyfile="$PKI/etcd-client.key" --secure-port="$API_PORT" \
    --bind-address=127.0.0.1 --client-ca-file="$PKI/ca.crt" --tls-cert-file="$PKI/apiserver.crt" \
    --tls-private-key-file="$PKI/apiserver.key" --service-account-issuer=https://kubernetes.default.svc \
    --service-account-key-file="$PKI/sa.pub" --service-account-signing-key-file="$PKI/sa.key" \
    --authorization-mode=Node,RBAC --service-cluster-ip-range=10.96.0.0/16 --endpoint-reconciler-type=none \
    --enable-priority-and-fairness=false --max-requests-inflight=0 --max-mutating-requests-inflight=0
  APISERVER_PID=$PID
  for ((i = 0; i < 120; i++)); do
    kc get --raw /readyz > /dev/null 2>&1 && break
    check
    sleep 1
  done
  kc get --raw /readyz > /dev/null 2>&1 || fail "the API server was not ready in 120 s"
  spawn kcm "$BIN/kube-controller-manager" --kubeconfig="$KUBECONFIG" --service-account-private-key-file="$PKI/sa.key" \
    --root-ca-file="$PKI/ca.crt" --kube-api-qps=5000 --kube-api-burst=10000 --secure-port=0
  spawn scheduler "$BIN/kube-scheduler" --kubeconfig="$KUBECONFIG" --kube-api-qps=5000 --kube-api-burst=10000 --secure-port=0
  spawn kwok "$BIN/kwok" --kubeconfig="$KUBECONFIG" --config="$RUN/kwok.yaml" --manage-all-nodes=false \
    --manage-nodes-with-annotation-selector=kwok.x-k8s.io/node=fake --node-lease-duration-seconds=40 \
    --server-address="127.0.0.1:$KWOK_PORT"
  kc create namespace load > /dev/null || fail "the namespace load was not created"
}

say "store $JOURNAL, steps $STEPS"
record store "$JOURNAL"
store_start
store_ready 120 || fail "the store was not serving in 120 s"
control_plane_start

have_n=0
have_d=0
for step in "${STEP_LIST[@]}"; do
  STEP=$step
  n=${step%%:*}
  p=${step##*:}
  poll=$((1 + n / 1000))
  t0=$(now)
  python3 -I "$LAB/load.py" nodes "$have_n" "$n" | kc create -f - > /dev/null || fail "the nodes were not created"
  wait_for ready_nodes "$n" 900 "$poll" || fail "$(ready_nodes) of $n nodes Ready after 900 s"
  record nodes_ready_s "$(since "$t0")"
  t0=$(now)
  python3 -I "$LAB/load.py" deployments "$have_d" $((p / 100)) | kc create -f - > /dev/null || fail "the deployments were not created"
  have_n=$n
  have_d=$((p / 100))
  wait_for available "$p" 2400 "$poll" || fail "$(available) of $p pods available after 2400 s"
  record pods_available_s "$(since "$t0")"
  nap 60

  record nodes_not_ready "$((n - $(ready_nodes)))"
  record store_rss_mib "$(rss_mib "$STORE_PID")"
  record apiserver_rss_mib "$(rss_mib "$APISERVER_PID")"
  record store_bytes "$(store_bytes)"
  out=$(python3 -I "$LAB/load.py" probe "$API_PORT" "$PKI" "n$n" 50) || fail "the creates through the API server failed: $out"
  read -r median p90 <<< "$out"
  record create_p50_ms "$median"
  record create_p90_ms "$p90"
  "$BIN/benchmark" --endpoints="https://127.0.0.1:$STORE_PORT" --cacert "$PKI/ca.crt" --cert "$PKI/etcd-client.crt" \
    --key "$PKI/etcd-client.key" --conns=1 --clients=1 --precise put --key-size=8 --val-size=1024 --sequential-keys \
    --key-space-size=200 --total=200 > "$RUN/put-$n.txt" 2>&1 || fail "the puts straight to the store failed: see $RUN/put-$n.txt"
  record put_p50_ms "$(awk '/ 50% in /{printf "%.1f", $3 * 1000}' "$RUN/put-$n.txt")"

  if [ "$KIND" != etcd ]; then
    before=$(requests)
    t0=$(now)
    nap "$QUIET"
    after=$(requests)
    [ -n "$before" ] && [ -n "$after" ] || fail "the store's request counters could not be read"
    record quiet_s "$(since "$t0")"
    while read -r op count; do
      record "requests_$op" "$count"
    done < <(join <(sort <<< "$before") <(sort <<< "$after") | awk '{print $1, $3 - $2}')
  fi

  if [ "$KIND" = mem ]; then
    say "$step: no restart, since a mem:// journal ends with the process"
    continue
  fi
  forget "$STORE_PID"
  t0=$(now)
  halt "$STORE_PID"
  record stop_s "$(since "$t0")"
  t0=$(now)
  store_start
  store_ready 300 || fail "the store did not serve in 300 s after the restart"
  record serve_s "$(since "$t0")"
  t0=$(now)
  if ! wait_for ready_nodes "$n" 600 1 || ! wait_for available "$p" 600 1; then
    fail "the cluster was not whole 600 s after the store served"
  fi
  record whole_s "$(since "$t0")"
done
STEP=-
say "done, results in $RUN"
