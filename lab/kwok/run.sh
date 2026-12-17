#!/bin/bash
# One store, a Kubernetes control plane on it and KWOK's simulated nodes and pods, grown in steps and measured at each.
# At a step, once every node is Ready, every pod available and a minute has passed, it records the nodes not Ready, the
# resident memory of the store and of the API server, the store's size, 50 creates through the API server, 200 puts
# straight to the store and, on Kitva, QUIET seconds of the journal's request counters at rest; then the store is
# stopped and started again, which a mem:// journal cannot be, for what it holds ends with the process. The figures are
# appended to $WORK/runs/<name>/result.tsv, which report.py reads. A step that does not settle in its limit, a command
# that outlasts its own and a process of the run that exits each end the run with exit 1. What the run started is stopped
# by process id when it ends, fails or is interrupted, and an interrupted run says so in result.tsv as a failed one does.
# usage: run.sh <name> etcd|<journal URL>
#   STEPS  the steps NODES:PODS, each a cluster of that size and larger than the one before (default "100:3000"); PODS a multiple of 100, at most 110 a node
#   QUIET  seconds of request counters at rest at each step, 1 or more (default 180)
#   WORK   the directory setup.sh filled (default: .work beside this script)
#   TMPDIR where etcd's data goes (default /var/tmp)
# A file:// journal's directory is made if it is missing and must be empty; an s3:// journal's prefix must hold nothing.
# Neither etcd's directory nor a file:// journal's may be a tmpfs, which would measure memory and not a disk.
# It listens on 127.0.0.1, ports 27960 to 27964, and refuses to start when one is in use.
set -u -o pipefail

die() {
  echo "run.sh: $*" >&2
  exit 1
}

LAB=$(cd "$(dirname "$0")" && pwd)
dir=${WORK:-$LAB/.work}
WORK=$(cd "$dir" 2> /dev/null && pwd) || die "$dir is not a directory: run setup.sh"
BIN=$WORK/bin
PKI=$WORK/pki
STEPS=${STEPS:-100:3000}
QUIET=${QUIET:-180}
STORE_PORT=27960
ADMIN_PORT=27961
PEER_PORT=27962
API_PORT=27963
KWOK_PORT=27964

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
[[ $QUIET =~ ^[1-9][0-9]*$ ]] || die "QUIET $QUIET is not a number of seconds, 1 or more"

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

# disk_only <directory> <what>: a tmpfs keeps its files in memory, so what a store writes there costs no disk time.
disk_only() {
  local type
  type=$(stat -f -c %T "$1") || die "cannot tell what file system $1 is on"
  [ "$type" != tmpfs ] || die "$1 holds $2 and is a tmpfs: the run would measure memory and not a disk, so use a directory on a disk"
}
if [ "$KIND" = file ]; then
  dir=${JOURNAL#file://}
  dir=${dir%%\?*}
  mkdir -p "$dir"
  disk_only "$dir" "the journal"
  [ -z "$(ls -A "$dir")" ] || die "$dir is not empty: a run starts from an empty journal"
fi
if [ "$KIND" = etcd ]; then
  disk_only "${TMPDIR:-/var/tmp}" "etcd's data"
fi
RUN=$WORK/runs/$NAME
mkdir -p "$WORK/runs"
mkdir "$RUN" 2> /dev/null || die "$RUN exists"
DATA=
export KUBECONFIG=$RUN/kubeconfig
STEP=-

say() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$RUN/run.log"; }
record() {
  [ -n "$2" ] || { check; fail "no value for $1"; }
  printf '%s\t%s\t%s\n' "$STEP" "$1" "$2" >> "$RUN/result.tsv"
  say "$STEP $1 $2"
}
# end <status> <message>: the run is over, and result.tsv says how.
end() {
  trap '' INT TERM HUP
  say "$2"
  printf '%s\t%s\t%s\n' "$STEP" failed "$2" >> "$RUN/result.tsv"
  exit "$1"
}
fail() { end 1 "$*"; }
now() { date +%s.%N; }
since() { awk -v a="$1" -v b="$(now)" 'BEGIN{printf "%.1f", b-a}'; }
KUBECTL=("$BIN/kubectl" --kubeconfig "$KUBECONFIG" --request-timeout=20s)
kc() { "${KUBECTL[@]}" "$@"; }
store_curl() { curl -s --max-time 5 --cacert "$PKI/ca.crt" --cert "$PKI/etcd-client.crt" --key "$PKI/etcd-client.key" "$@"; }
admin() { curl -s --max-time 5 "http://127.0.0.1:$ADMIN_PORT$1" "${@:2}"; }

PIDS=()
NAMES=()
STORE_PID=
JOB=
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
# halt <pid> [limit s]: SIGTERM, SIGKILL after the limit (60 s), and waits until it is gone; returns 1 if it sent SIGKILL.
halt() {
  local i status=0
  kill -TERM "$1" 2> /dev/null
  for ((i = 0; i < ${2:-60} * 10; i++)); do
    kill -0 "$1" 2> /dev/null || break
    sleep 0.1
  done
  ! kill -0 "$1" 2> /dev/null || status=1
  kill -KILL "$1" 2> /dev/null
  wait "$1" 2> /dev/null
  return "$status"
}
check() {
  local i
  for i in "${!PIDS[@]}"; do
    kill -0 "${PIDS[i]}" 2> /dev/null || fail "${NAMES[i]} exited"
  done
}
# bounded <limit s> <what> <output file> <command>...: runs the command in the background, its output in the file, while
# the run's processes are checked and its signals heard; returns its status. Past the limit it is stopped by its pid.
bounded() {
  local limit=$1 what=$2 out=$3 i status
  shift 3
  "$@" > "$out" 2>&1 < /dev/null &
  JOB=$!
  for ((i = 0; i < limit * 10; i++)); do
    kill -0 "$JOB" 2> /dev/null || break
    check
    sleep 0.1
  done
  ! kill -0 "$JOB" 2> /dev/null || fail "$what did not finish in $limit s"
  wait "$JOB"
  status=$?
  JOB=
  [ "$status" -eq 0 ] || check
  return "$status"
}
finish() {
  local code=$? pid
  trap '' INT TERM HUP
  trap - EXIT
  for pid in $JOB "${PIDS[@]}"; do
    [ "$pid" = "$STORE_PID" ] || kill -TERM "$pid" 2> /dev/null
  done
  [ -z "$JOB" ] || halt "$JOB" 10
  for pid in "${PIDS[@]}"; do
    [ "$pid" = "$STORE_PID" ] || halt "$pid" 10
  done
  [ -z "$STORE_PID" ] || halt "$STORE_PID"
  if [ -n "$DATA" ]; then
    rm -rf "$DATA"
  fi
  exit "$code"
}
trap finish EXIT
trap 'end 130 "interrupted by SIGINT"' INT
trap 'end 143 "interrupted by SIGTERM"' TERM
trap 'end 129 "interrupted by SIGHUP"' HUP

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
rss_mib() { local kb; kb=$(ps -o rss= -p "$1") && [ -n "$kb" ] && echo $((kb / 1024)); }
# not_ready <nodes>: of that many, those not Ready, or nothing when the nodes could not be read.
not_ready() { local nodes; nodes=$(kc get nodes --no-headers) && echo $(($1 - $(awk '$2=="Ready"' <<< "$nodes" | wc -l))); }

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
store_serving() {
  if [ "$KIND" = etcd ]; then
    store_curl -f -o /dev/null "https://127.0.0.1:$STORE_PORT/health" && echo 1 || echo 0
  else
    [ "$(admin /readyz -o /dev/null -w '%{http_code}')" = 200 ] && echo 1 || echo 0
  fi
}
store_bytes() {
  local metrics
  if [ "$KIND" = etcd ]; then
    metrics=$(store_curl "https://127.0.0.1:$STORE_PORT/metrics") || return 1
    awk '$1=="etcd_mvcc_db_total_size_in_bytes"{print $2}' <<< "$metrics"
  else
    metrics=$(admin /metrics) || return 1
    awk '$1=="kitva_live_bytes"{print $2}' <<< "$metrics"
  fi
}
requests() {
  local metrics
  metrics=$(admin /metrics) || return 1
  sed -n 's/^kitva_journal_requests_total{op="\([a-z]*\)"} \(.*\)$/\1 \2/p' <<< "$metrics"
}
apiserver_ready() { kc get --raw /readyz > /dev/null 2>&1 && echo 1 || echo 0; }

# By default the controller manager and the scheduler exit once the store is away for 10 s; these outlast its restart.
LEASE=(--leader-elect-lease-duration=400s --leader-elect-renew-deadline=390s)
control_plane_start() {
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
    python3 -I "$LAB/load.py" ready-again "$WORK/stage-fast.yaml"
  } > "$RUN/kwok.yaml" || fail "KWOK's configuration was not written"
  spawn apiserver "$BIN/kube-apiserver" --etcd-servers="https://127.0.0.1:$STORE_PORT" --etcd-cafile="$PKI/ca.crt" \
    --etcd-certfile="$PKI/etcd-client.crt" --etcd-keyfile="$PKI/etcd-client.key" --secure-port="$API_PORT" \
    --bind-address=127.0.0.1 --client-ca-file="$PKI/ca.crt" --tls-cert-file="$PKI/apiserver.crt" \
    --tls-private-key-file="$PKI/apiserver.key" --service-account-issuer=https://kubernetes.default.svc \
    --service-account-key-file="$PKI/sa.pub" --service-account-signing-key-file="$PKI/sa.key" \
    --authorization-mode=Node,RBAC --service-cluster-ip-range=10.96.0.0/16 --endpoint-reconciler-type=none \
    --enable-priority-and-fairness=false --max-requests-inflight=0 --max-mutating-requests-inflight=0
  APISERVER_PID=$PID
  wait_for apiserver_ready 1 120 1 || fail "the API server was not ready in 120 s"
  spawn kcm "$BIN/kube-controller-manager" --kubeconfig="$KUBECONFIG" --service-account-private-key-file="$PKI/sa.key" \
    --root-ca-file="$PKI/ca.crt" --kube-api-qps=5000 --kube-api-burst=10000 --secure-port=0 "${LEASE[@]}"
  spawn scheduler "$BIN/kube-scheduler" --kubeconfig="$KUBECONFIG" --kube-api-qps=5000 --kube-api-burst=10000 --secure-port=0 "${LEASE[@]}"
  spawn kwok "$BIN/kwok" --kubeconfig="$KUBECONFIG" --config="$RUN/kwok.yaml" --manage-all-nodes=false \
    --manage-nodes-with-annotation-selector=kwok.x-k8s.io/node=fake --node-lease-duration-seconds=40 \
    --server-address="127.0.0.1:$KWOK_PORT"
  bounded 30 "the namespace load" "$RUN/namespace.txt" "${KUBECTL[@]}" create namespace load ||
    fail "the namespace load was not created: $(tail -n 1 "$RUN/namespace.txt")"
}

say "store $JOURNAL, steps $STEPS"
record store "$JOURNAL"
if [ "$KIND" = etcd ]; then
  DATA=$(mktemp -d "${TMPDIR:-/var/tmp}/kitva-kwok-etcd.XXXXXX") || fail "no directory for etcd's data under ${TMPDIR:-/var/tmp}"
fi
store_start
wait_for store_serving 1 120 0.1 || fail "the store was not serving in 120 s"
control_plane_start

have_n=0
have_d=0
for step in "${STEP_LIST[@]}"; do
  STEP=$step
  n=${step%%:*}
  p=${step##*:}
  poll=$((1 + n / 1000))
  t0=$(now)
  python3 -I "$LAB/load.py" nodes "$have_n" "$n" > "$RUN/nodes-$n.json" || fail "load.py did not list the nodes"
  bounded 900 "the creation of the nodes" "$RUN/create-nodes-$n.txt" "${KUBECTL[@]}" create -f "$RUN/nodes-$n.json" ||
    fail "the nodes were not created: $(tail -n 1 "$RUN/create-nodes-$n.txt")"
  wait_for ready_nodes "$n" 900 "$poll" || fail "$(ready_nodes) of $n nodes Ready after 900 s"
  record nodes_ready_s "$(since "$t0")"
  t0=$(now)
  python3 -I "$LAB/load.py" deployments "$have_d" $((p / 100)) > "$RUN/deployments-$n.json" || fail "load.py did not list the deployments"
  bounded 900 "the creation of the deployments" "$RUN/create-deployments-$n.txt" "${KUBECTL[@]}" create -f "$RUN/deployments-$n.json" ||
    fail "the deployments were not created: $(tail -n 1 "$RUN/create-deployments-$n.txt")"
  have_n=$n
  have_d=$((p / 100))
  wait_for available "$p" 2400 "$poll" || fail "$(available) of $p pods available after 2400 s"
  record pods_available_s "$(since "$t0")"
  nap 60

  record nodes_not_ready "$(not_ready "$n")"
  record store_rss_mib "$(rss_mib "$STORE_PID")"
  record apiserver_rss_mib "$(rss_mib "$APISERVER_PID")"
  record store_bytes "$(store_bytes)"
  bounded 120 "the creates through the API server" "$RUN/probe-$n.txt" python3 -I "$LAB/load.py" probe "$API_PORT" "$PKI" "n$n" 50 ||
    fail "the creates through the API server failed: $(tail -n 1 "$RUN/probe-$n.txt")"
  read -r median p90 < "$RUN/probe-$n.txt"
  record create_p50_ms "$median"
  record create_p90_ms "$p90"
  bounded 300 "the puts straight to the store" "$RUN/put-$n.txt" "$BIN/benchmark" --endpoints="https://127.0.0.1:$STORE_PORT" \
    --cacert "$PKI/ca.crt" --cert "$PKI/etcd-client.crt" --key "$PKI/etcd-client.key" --conns=1 --clients=1 --precise put \
    --key-size=8 --val-size=1024 --sequential-keys --key-space-size=200 --total=200 ||
    fail "the puts straight to the store failed: see $RUN/put-$n.txt"
  record put_p50_ms "$(awk '/ 50% in /{printf "%.2f", $3 * 1000}' "$RUN/put-$n.txt")"

  if [ "$KIND" != etcd ]; then
    before=$(requests)
    t0=$(now)
    nap "$QUIET"
    after=$(requests)
    [ -n "$before" ] && [ -n "$after" ] || { check; fail "the store's request counters could not be read"; }
    record quiet_s "$(since "$t0")"
    while read -r op count; do
      record "requests_$op" "$count"
    done < <(join <(sort <<< "$before") <(sort <<< "$after") | awk '{print $1, $3 - $2}')
  fi

  check
  if [ "$KIND" = mem ]; then
    say "$step: no restart, since a mem:// journal ends with the process"
    continue
  fi
  forget "$STORE_PID"
  t0=$(now)
  halt "$STORE_PID" || fail "the store did not stop in 60 s"
  record stop_s "$(since "$t0")"
  t0=$(now)
  store_start
  wait_for store_serving 1 300 0.1 || fail "the store did not serve in 300 s after the restart"
  record serve_s "$(since "$t0")"
  t0=$(now)
  if ! wait_for ready_nodes "$n" 600 1 || ! wait_for available "$p" 600 1; then
    fail "the cluster was not whole 600 s after the store served"
  fi
  record whole_s "$(since "$t0")"
  check
done
STEP=-
say "done, results in $RUN"
