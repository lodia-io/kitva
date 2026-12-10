#!/usr/bin/env bash
# Checks the cluster that docs/recipes/vcluster.md leaves: the seconds to the next acknowledged write after a stop in
# order and after a kill of the writer, and the requests each Kitva sends the bucket at rest. Every wait has a bound.
set -euo pipefail
cd "$(dirname "$0")/../.."

TENANT=(kubectl --kubeconfig vcluster.kubeconfig --namespace tenant-a)
KITVA=(kubectl --kubeconfig vcluster.kubeconfig --namespace tenant-a-kitva)
VIRTUAL=(kubectl --kubeconfig tenant-a.kubeconfig)
NODE=kitva-control-plane
REST=${REST:-180}
WORK=$(mktemp -d)

now() { python3 -c 'import time; print(f"{time.time():.3f}")'; }
since() { awk -v to="$(now)" -v from="$1" 'BEGIN { printf "%.1f", to - from }'; }
fail() { echo "FAIL: $*" >&2; exit 1; }

retry() {
  local tries=$1 n=1
  shift
  until "$@"; do
    [ "$n" -lt "$tries" ] || return 1
    n=$((n + 1))
    sleep 1
  done
}

# The writer is the one Kitva pod that is ready; a standby serves nothing and is never ready.
writer() { "${KITVA[@]}" get pods -l app=kitva -o jsonpath='{.items[?(@.status.containerStatuses[0].ready==true)].metadata.name}'; }
one_writer() {
  case $(writer) in '' | *' '*) return 1 ;; esac
}
pods() {
  "${KITVA[@]}" get pods -l app=kitva --field-selector status.phase=Running \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.metadata.deletionTimestamp}{"\n"}{end}' | awk -F'\t' '$2 == "" { print $1 }'
}
metrics() { "${KITVA[@]}" get --raw "/api/v1/namespaces/tenant-a-kitva/pods/$1:9090/proxy/metrics"; }
gauge() { metrics "$1" | awk -v name="$2" '$1 == name { print $2 }'; }
requests() { metrics "$1" | sed -n 's/^kitva_bucket_seconds_count{op="\([a-z]*\)"} \([0-9]*\)$/\1 \2/p'; }

# Two pods run, one is the writer, and the other has opened the journal and read as far as the writer's log.
settled() {
  local running a b
  running=$(pods)
  set -- $running
  [ "$#" -eq 2 ] || return 1
  one_writer || return 1
  a=$(gauge "$1" kitva_log_index) && b=$(gauge "$2" kitva_log_index) || return 1
  [ -n "$a" ] && [ "$a" = "$b" ]
}

write() { "${VIRTUAL[@]}" --request-timeout=5s create configmap "check-$(now)" --from-literal=at=now >/dev/null 2>&1; }

acknowledged() {
  local deadline=$(($(date +%s) + 120))
  until write; do
    [ "$(date +%s)" -lt "$deadline" ] || fail "no write was acknowledged in 120 s"
    sleep 0.2
  done
  since "$1"
}

"${TENANT[@]}" get secret vc-tenant-a -o go-template='{{index .data "config" | base64decode}}' > tenant-a.kubeconfig
"${TENANT[@]}" port-forward svc/tenant-a 8443:443 >/dev/null &
forward=$!
trap 'kill "$forward" 2>/dev/null || true; rm -rf "$WORK"' EXIT
retry 60 "${VIRTUAL[@]}" get --raw /readyz >/dev/null 2>&1 || fail "the virtual cluster does not answer on 127.0.0.1:8443"

"${VIRTUAL[@]}" delete configmap check-roundtrip --ignore-not-found >/dev/null
"${VIRTUAL[@]}" create configmap check-roundtrip --from-literal=at=first >/dev/null
[ "$("${VIRTUAL[@]}" get configmap check-roundtrip -o jsonpath='{.data.at}')" = first ] || fail "a ConfigMap written through the virtual cluster is not read back"
echo "a ConfigMap written and read back through the virtual cluster"

retry 120 settled || fail "two Kitva pods, one of them the writer, did not settle in 120 s"
"${KITVA[@]}" get deployment kitva
"${KITVA[@]}" get pods -l app=kitva

old=$(writer)
start=$(now)
"${KITVA[@]}" delete pod "$old" --wait=true --timeout=120s >/dev/null
gone=$(since "$start")
acked=$(acknowledged "$start")
echo "stop in order: $old was gone after $gone s; the first write acknowledged after it came $acked s after the stop began"
retry 120 settled || fail "the Kitva pods did not settle in 120 s after the stop"
echo "stop in order: $(writer) is the writer"

old=$(writer)
id=$("${KITVA[@]}" get pod "$old" -o jsonpath='{.status.containerStatuses[0].containerID}')
docker exec "$NODE" crictl stop --timeout 0 "${id#containerd://}" >/dev/null
start=$(now)
acked=$(acknowledged "$start")
echo "kill: $old was killed; the first write acknowledged after it came $acked s later"
retry 120 one_writer || fail "no Kitva pod became the writer in 120 s"
echo "kill: $(writer) took over from $old"
retry 120 settled || fail "the Kitva pods did not settle in 120 s after the kill"

leader=$(writer)
follower=$(pods | grep -vx "$leader")
requests "$leader" > "$WORK/writer.before"
requests "$follower" > "$WORK/standby.before"
sleep "$REST"
requests "$leader" > "$WORK/writer.after"
requests "$follower" > "$WORK/standby.after"
echo "requests to the bucket in $REST s at rest, by call:"
for role in writer:"$leader" standby:"$follower"; do
  awk -v label="${role%%:*} ${role#*:}" 'NR == FNR { before[$1] = $2; next } { calls = calls sprintf(" %s %d", $1, $2 - before[$1]); total += $2 - before[$1] } END { printf "%s:%s (total %d)\n", label, calls, total }' \
    "$WORK/${role%%:*}.before" "$WORK/${role%%:*}.after"
done
