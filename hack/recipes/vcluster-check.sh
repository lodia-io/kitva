#!/usr/bin/env bash
# Checks the cluster that docs/recipes/vcluster.md leaves: that Kitva and its scratch each refuse a client without a
# certificate and one whose certificate another CA signed, and answer one with the client certificate, that the scratch
# holds keys and leases and takes an Event made through the virtual cluster, the seconds to the next acknowledged write
# after a stop in order and after a kill of the writer, a ConfigMap written before each read back after it, that the stop
# handed the lock over released and the kill left it to the standby within 10 s, and the requests each Kitva sends the
# bucket at rest, of which a standby that the writer answers sends none. Every wait has a bound.
set -euo pipefail
cd "$(dirname "$0")/../.."

TENANT=(kubectl --kubeconfig vcluster.kubeconfig --namespace tenant-a)
KITVA=(kubectl --kubeconfig vcluster.kubeconfig --namespace tenant-a-kitva)
VIRTUAL=(kubectl --kubeconfig tenant-a.kubeconfig)
NODE=kitva-control-plane
REST=${REST:-180}
MAX_APPENDS=6
# Within 10 s is the standby that asked the writer; one that cannot ask takes up to 38 s.
MAX_TAKEOVER=10
# One answer of the writer may come too late on a busy node, and makes one challenge, one write of the lock by each.
MAX_LOCK_WRITES=1
ETCD_PORT=12379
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

# A pod that is being deleted is neither a writer nor one of the two that settle. The writer is the one Kitva pod that is
# ready; a standby serves nothing and is never ready.
listed() {
  "${KITVA[@]}" get pods -l app=kitva \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.phase}{"\t"}{.metadata.deletionTimestamp}{"\t"}{.status.containerStatuses[0].ready}{"\n"}{end}'
}
writer() { listed | awk -F'\t' '$3 == "" && $4 == "true" { printf "%s%s", sep, $1; sep = " " }'; }
one_writer() {
  case $(writer) in '' | *' '*) return 1 ;; esac
}
pods() { listed | awk -F'\t' '$2 == "Running" && $3 == "" { print $1 }'; }
metrics() { "${KITVA[@]}" get --raw "/api/v1/namespaces/tenant-a-kitva/pods/$1:9090/proxy/metrics"; }
gauge() { metrics "$1" | awk -v name="$2" '$1 == name { print $2 }'; }
# A count prints in exponent form from a million on, so it is read as a number.
requests() { metrics "$1" | awk '/^kitva_journal_seconds_count\{op="/ { op = $1; sub(/^[^"]*"/, "", op); sub(/".*$/, "", op); printf "%s %.0f\n", op, $2 + 0 }'; }

# How many of the calls $2 a Kitva made between its two snapshots.
sent() { awk -v op="$2" 'NR == FNR { before[$1] = $2; next } $1 == op { n = $2 - before[$1] } END { printf "%.0f", n }' "$WORK/$1.before" "$WORK/$1.after"; }

# Prints what a Kitva sent the bucket between its two snapshots, and fails if a count went down or nothing was counted,
# if the log took more appends than $3 or the lock more writes than $4, if the call named as $5 was not sent, or if all
# calls are more than $6, where they are given.
table() {
  awk -v label="$1 $2" -v max="$3" -v locks="$4" -v must="${5:-}" -v most="${6:-}" '
    NR == FNR { before[$1] = $2; next }
    {
      delta = $2 - before[$1]
      calls = calls sprintf(" %s %.0f", $1, delta)
      total += delta
      n++
      if (delta < 0) down = 1
      if ($1 == must) sent = delta
      if ($1 == "append") appended = delta
      if ($1 == "replace") replaced = delta
    }
    END {
      printf "%s:%s (total %.0f)\n", label, calls, total
      if (n == 0 || down || (must != "" && sent <= 0) || appended > max || replaced > locks || (most != "" && total > most)) exit 1
    }' "$WORK/$1.before" "$WORK/$1.after"
}

# Two pods run, one is the writer, and the other has opened the journal and read as far as the writer's log.
settled() {
  local names=() a b
  read -r -a names <<< "$(pods | tr '\n' ' ')" || true
  [ "${#names[@]}" -eq 2 ] || return 1
  one_writer || return 1
  a=$(gauge "${names[0]}" kitva_log_index) && b=$(gauge "${names[1]}" kitva_log_index) || return 1
  [ -n "$a" ] && [ "$a" = "$b" ]
}

mark() {
  "${VIRTUAL[@]}" delete configmap "$1" --ignore-not-found >/dev/null
  "${VIRTUAL[@]}" create configmap "$1" --from-literal=value="$2" >/dev/null
}
kept() { [ "$("${VIRTUAL[@]}" --request-timeout=10s get configmap "$1" -o jsonpath='{.data.value}' 2>/dev/null)" = "$2" ] || fail "the ConfigMap $1, acknowledged before the $3, is missing or wrong after it"; }

write() { "${VIRTUAL[@]}" --request-timeout=5s create configmap "check-$(now)" --from-literal=at=now >/dev/null 2>&1; }

# A deleted writer goes on serving until the kubelet sends it SIGTERM, so a write is counted only once it has stopped.
stopped() {
  local serving
  if serving=$(gauge "$1" kitva_writer 2>/dev/null); then
    [ "$serving" != 1 ]
  else
    [ -z "$("${KITVA[@]}" get pod "$1" --ignore-not-found -o name 2>/dev/null)" ]
  fi
}

restarts() {
  local pod
  for pod in "$@"; do
    "${KITVA[@]}" get pod "$pod" -o jsonpath='{.status.containerStatuses[0].restartCount}{" "}'
  done
}
# A restart resets a Kitva's counts, so the count after it is of a shorter time than the rest.
unrestarted() {
  [ "$(restarts "$leader" "$follower")" = "$restarted" ] || fail "a container of $leader or $follower restarted during the rest: restartCount was $restarted, is $(restarts "$leader" "$follower")"
}

# Exits 0 if the server on 127.0.0.1:$1, dialled as $2 and trusted by the CA file $3, sends its first bytes to a client
# with the pair $4 and $5 (or none), 1 if it answers with a TLS alert, and 2 on anything else, a connection that ends
# during the handshake without an alert included. gRPC's server enforces ALPN, so the client offers h2.
probe() {
  python3 - "$@" <<'PY'
import socket, ssl, sys

port, name, ca, *pair = sys.argv[1:]
try:
    context = ssl.create_default_context(cafile=ca)
    context.set_alpn_protocols(["h2"])
    if pair:
        context.load_cert_chain(*pair)
except Exception as err:
    print(f"the probe could not load its CA or pair: {err}", file=sys.stderr)
    sys.exit(2)
try:
    with socket.create_connection(("127.0.0.1", int(port)), timeout=10) as raw:
        with context.wrap_socket(raw, server_hostname=name) as tls:
            if not tls.recv(1):
                print("the server closed the connection and sent nothing", file=sys.stderr)
                sys.exit(2)
except ssl.SSLCertVerificationError as err:
    print(err, file=sys.stderr)
    sys.exit(2)
except (ssl.SSLEOFError, ssl.SSLZeroReturnError) as err:
    print(f"the connection ended during the handshake without a TLS alert: {err}", file=sys.stderr)
    sys.exit(2)
except ssl.SSLError as err:
    print(err, file=sys.stderr)
    sys.exit(1 if "ALERT" in (err.reason or "") else 2)
except OSError as err:
    print(err, file=sys.stderr)
    sys.exit(2)
PY
}

refused() {
  local what=$1 status=0
  shift
  "${dial[@]}" "$@" 2>"$WORK/probe" || status=$?
  [ "$status" -eq 1 ] || fail "$service did not refuse a client $what with a TLS alert (probe exit $status): $(cat "$WORK/probe")"
  echo "$service refused a client $what: $(cat "$WORK/probe")"
}

acknowledged() {
  local deadline=$(($(date +%s) + 120))
  until write; do
    [ "$(date +%s)" -lt "$deadline" ] || fail "no write was acknowledged in 120 s"
    sleep 0.2
  done
  since "$1"
}

(umask 077 && "${TENANT[@]}" get secret vc-tenant-a -o go-template='{{index .data "config" | base64decode}}' > tenant-a.kubeconfig)
"${TENANT[@]}" port-forward svc/tenant-a 8443:443 >/dev/null &
forward=$!
etcd=
trap 'kill "$forward" ${etcd:+"$etcd"} 2>/dev/null || true; rm -rf "$WORK"' EXIT
retry 60 "${VIRTUAL[@]}" get --raw /readyz >/dev/null 2>&1 || fail "the virtual cluster does not answer on 127.0.0.1:8443"

"${VIRTUAL[@]}" delete configmap check-roundtrip --ignore-not-found >/dev/null
"${VIRTUAL[@]}" create configmap check-roundtrip --from-literal=at=first >/dev/null
[ "$("${VIRTUAL[@]}" get configmap check-roundtrip -o jsonpath='{.data.at}')" = first ] || fail "a ConfigMap written through the virtual cluster is not read back"
echo "a ConfigMap written and read back through the virtual cluster"

retry 120 settled || fail "two Kitva pods, one of them the writer, did not settle in 120 s"
"${KITVA[@]}" get deployment kitva
"${KITVA[@]}" get pods -l app=kitva

for file in ca.crt tls.crt tls.key; do
  "${TENANT[@]}" get secret kitva-client -o go-template="{{index .data \"$file\" | base64decode}}" > "$WORK/$file"
done
openssl req -x509 -newkey rsa:2048 -nodes -subj /CN=other -days 1 -addext extendedKeyUsage=clientAuth -keyout "$WORK/other.key" -out "$WORK/other.crt" 2>"$WORK/probe" || fail "openssl made no certificate of another CA: $(cat "$WORK/probe")"
for service in kitva kitva-scratch; do
  "${KITVA[@]}" port-forward "svc/$service" "$ETCD_PORT":2379 >/dev/null &
  etcd=$!
  dial=(probe "$ETCD_PORT" "$service.tenant-a-kitva.svc" "$WORK/ca.crt")
  retry 30 "${dial[@]}" "$WORK/tls.crt" "$WORK/tls.key" 2>"$WORK/probe" || fail "$service did not answer a client with the client certificate: $(cat "$WORK/probe")"
  echo "$service answered a client with the client certificate"
  refused "without a certificate"
  refused "with a certificate that another CA signed" "$WORK/other.crt" "$WORK/other.key"
  kill "$etcd"
  wait "$etcd" || true
  etcd=
done

scratch=$("${KITVA[@]}" get pods -l app=kitva-scratch -o jsonpath='{.items[0].metadata.name}')
keys=$(gauge "$scratch" kitva_keys)
leases=$(gauge "$scratch" kitva_leases)
echo "the scratch $scratch holds ${keys:-no} keys and ${leases:-no} leases"
awk -v keys="$keys" 'BEGIN { exit !(keys > 0) }' || fail "the scratch holds no keys, so the overrides did not reach it"
awk -v leases="$leases" 'BEGIN { exit !(leases > 0) }' || fail "the scratch holds no leases, so the overrides of the Events, the Leases and /apiServerPeerIPInfo did not reach it"
"${VIRTUAL[@]}" create -f - >/dev/null <<'EVENT'
apiVersion: v1
kind: Event
metadata:
  generateName: kitva-check-
  namespace: default
involvedObject:
  kind: Namespace
  name: default
reason: KitvaCheck
message: written by hack/recipes/vcluster-check.sh to see that /events reaches the scratch
type: Normal
EVENT
scratch_took_the_event() { awk -v now="$(gauge "$scratch" kitva_keys)" -v before="$keys" 'BEGIN { exit !(now > before) }'; }
retry 10 scratch_took_the_event || fail "the scratch held $keys keys before an Event was made through the virtual cluster and held no more 10 s after, so /events does not reach it"
echo "the scratch holds $(gauge "$scratch" kitva_keys) keys after an Event"

stop_value=stop-$(now)
mark before-stop "$stop_value"
old=$(writer)
start=$(now)
"${KITVA[@]}" delete pod "$old" --wait=false >/dev/null
{ "${KITVA[@]}" wait --for=delete pod/"$old" --timeout=120s >/dev/null && since "$start" > "$WORK/gone"; } &
waiter=$!
deadline=$(($(date +%s) + 120))
until stopped "$old"; do
  [ "$(date +%s)" -lt "$deadline" ] || fail "$old still served 120 s after the delete was sent"
  sleep 0.2
done
acked=$(acknowledged "$start")
wait "$waiter" || fail "$old was not gone in 120 s"
echo "stop in order: the first write acknowledged came $acked s after the delete was sent; $old was gone after $(cat "$WORK/gone") s"
retry 120 settled || fail "the Kitva pods did not settle in 120 s after the stop"
new=$(writer)
[ "$new" != "$old" ] || fail "the writer after the stop is the pod that was stopped"
taken=$("${KITVA[@]}" logs "$new" | grep -F 'msg="the lock is taken"') || fail "$new did not log that it took the lock"
case $taken in
  *' released=true'*) ;;
  *) fail "$new took the lock after the stop only when it had run out, not released: $taken" ;;
esac
kept before-stop "$stop_value" "stop"
echo "stop in order: $new took the lock that $old had released, and read back what was written before the stop"

# The standby asks a new writer for the first time up to 5 s after that took the lock, and replaces one killed before that
# later than within 10 s.
sleep 5
kill_value=kill-$(now)
mark before-kill "$kill_value"
old=$(writer)
id=$("${KITVA[@]}" get pod "$old" -o jsonpath='{.status.containerStatuses[0].containerID}')
killed=$(docker exec "$NODE" date +%s.%N)
docker exec "$NODE" crictl stop --timeout 0 "${id#containerd://}" >/dev/null
start=$(now)
acked=$(acknowledged "$start")
echo "kill: $old was killed; the first write acknowledged after it came $acked s later"
retry 120 one_writer || fail "no Kitva pod became the writer in 120 s"
new=$(writer)
[ "$new" != "$old" ] || fail "the container that the kubelet started again in $old took the lock, and not the standby"
took=$("${KITVA[@]}" logs "$new" | python3 -c '
import datetime, re, sys
taken = re.findall(r"^time=(\S+) .*msg=.the lock is taken.", sys.stdin.read(), re.M)[-1]
at = datetime.datetime.fromisoformat(taken.replace("Z", "+00:00")).timestamp()
print("%.1f" % (at - float(sys.argv[1])))' "$killed") || fail "$new did not log that it took the lock"
echo "kill: $new, the standby, took the lock $took s after the kill"
awk -v took="$took" -v most="$MAX_TAKEOVER" 'BEGIN { exit !(took <= most) }' || fail "the standby took the lock more than $MAX_TAKEOVER s after the kill, as one that cannot ask the writer does"
retry 120 settled || fail "the Kitva pods did not settle in 120 s after the kill"
kept before-stop "$stop_value" "kill"
kept before-kill "$kill_value" "kill"
echo "kill: what was written before the stop and before the kill reads back"

leader=$(writer)
follower=$(pods | grep -vx "$leader")
restarted=$(restarts "$leader" "$follower")
requests "$leader" > "$WORK/writer.before"
# The standby reads what the writer appended before this count up to 2.5 s after it.
sleep 3
requests "$follower" > "$WORK/standby.before"
sleep "$REST"
unrestarted
[ "$(writer)" = "$leader" ] || fail "the writer was $leader before the rest and is $(writer) after it, so the counts are of the wrong roles"
requests "$follower" > "$WORK/standby.after"
requests "$leader" > "$WORK/writer.after"
unrestarted
echo "requests to the bucket in $REST s at rest, by call:"
table writer "$leader" "$MAX_APPENDS" "$MAX_LOCK_WRITES" get || fail "a count of the writer went down, nothing was counted, its log took more than $MAX_APPENDS appends, it wrote its lock more than $MAX_LOCK_WRITES times, or it sent no get"
# A standby that is answered reads only what the log grew by, up to four calls for an append; a late answer costs 25 more.
most=$((4 * $(sent writer append) + 25 * $(sent standby replace)))
table standby "$follower" 0 "$MAX_LOCK_WRITES" "" "$most" || fail "a count of the standby went down, nothing was counted, or it sent the bucket more than $most calls, where it was to ask the writer"
