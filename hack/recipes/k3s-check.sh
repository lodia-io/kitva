#!/usr/bin/env bash
set -euo pipefail

K=(kubectl --kubeconfig k3s.kubeconfig)
Q=("${K[@]}" --request-timeout=10s)
PKI=/etc/kitva-k3s
JOURNAL=http://127.0.0.1:9090
SCRATCH=http://127.0.0.1:9091
OLD=registry.k8s.io/pause:3.10
NEW=registry.k8s.io/pause:3.9
MAX_APPENDS=6

fail() {
  echo "FAILED: $*" >&2
  exit 1
}

waitfor() {
  local seconds=$1 start=$SECONDS
  shift
  while [ $((SECONDS - start)) -lt "$seconds" ]; do
    "$@" && return 0
    sleep "${POLL:-1}"
  done
  fail "gave up after $((SECONDS - start)) s waiting for: $*"
}

elapsed() { awk -v start="$1" -v now="$(date +%s.%N)" 'BEGIN { printf "%.1f", now - start }'; }

metric() { curl -sf --max-time 10 "$1/metrics" | sed -n "s/^$2 //p"; }

echo "== the node"
node_exists() { [ -n "$("${Q[@]}" get nodes -o name)" ]; }
waitfor 120 node_exists
"${K[@]}" wait --for=condition=Ready node --all --timeout=180s

echo "== a Deployment rolled from $OLD to $NEW"
"${K[@]}" create deployment check --image="$OLD" --replicas=2
"${K[@]}" rollout status deployment/check --timeout=180s
"${K[@]}" set image deployment/check "*=$NEW"
"${K[@]}" rollout status deployment/check --timeout=180s
image=$("${K[@]}" get deployment check -o jsonpath='{.spec.template.spec.containers[0].image}')
[ "$image" = "$NEW" ] || fail "the Deployment runs $image, not $NEW"
revisions=$("${K[@]}" rollout history deployment/check | grep -c '^[0-9]')
[ "$revisions" -eq 2 ] || fail "the Deployment has $revisions revisions, not 2"

echo "== the scratch"
keys=$(metric "$SCRATCH" kitva_keys)
leases=$(metric "$SCRATCH" kitva_leases)
echo "the scratch holds $keys keys and $leases leases"
awk -v keys="$keys" 'BEGIN { exit !(keys > 0) }' || fail "the scratch holds no keys, so the overrides did not reach it"
awk -v leases="$leases" 'BEGIN { exit !(leases > 0) }' || fail "the scratch holds no leases, so the overrides of the Events and of the API server's records did not reach it"
"${Q[@]}" create -f - <<'EVENT'
apiVersion: v1
kind: Event
metadata:
  generateName: kitva-check-
  namespace: default
involvedObject:
  kind: Namespace
  name: default
reason: KitvaCheck
message: written by hack/recipes/k3s-check.sh to see that /events reaches the scratch
type: Normal
EVENT
scratch_took_the_event() { awk -v now="$(metric "$SCRATCH" kitva_keys)" -v before="$keys" 'BEGIN { exit !(now > before) }'; }
waitfor 10 scratch_took_the_event
echo "the scratch holds $(metric "$SCRATCH" kitva_keys) keys after an Event"

echo "== TLS: a client without a certificate or with one from another CA is refused, one with the client certificate is served"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
made=$(openssl req -x509 -newkey rsa:2048 -nodes -subj /CN=other -days 1 -addext extendedKeyUsage=clientAuth \
  -keyout "$tmp/other.key" -out "$tmp/other.crt" 2>&1) || fail "openssl made no certificate of another CA: $made"
tls_status() {
  local port=$1
  shift
  sudo curl -s -o /dev/null -w '%{http_code}' --max-time 10 --cacert "$PKI/ca.crt" "$@" "https://127.0.0.1:$port/" || true
}
for port in 2379 2381; do
  without=$(tls_status "$port")
  with=$(tls_status "$port" --cert "$PKI/client.crt" --key "$PKI/client.key")
  foreign=$(tls_status "$port" --cert "$tmp/other.crt" --key "$tmp/other.key")
  echo "127.0.0.1:$port answered HTTP $without without a certificate, HTTP $with with the client certificate and HTTP $foreign with one from another CA"
  [ "$with" != 000 ] || fail "127.0.0.1:$port did not serve a client with the client certificate"
  [ "$without" = 000 ] || fail "127.0.0.1:$port served a client without a certificate"
  [ "$foreign" = 000 ] || fail "127.0.0.1:$port served a client whose certificate another CA signed"
done

echo "== Kitva restarted in order"
began=$(date +%s.%N)
docker restart k3s-kitva
POLL=0.1 waitfor 60 curl -sf --max-time 5 "$JOURNAL/readyz"
echo "Kitva was the writer again $(elapsed "$began") s after the restart began"
taken=$(docker logs --since "$(docker inspect -f '{{.State.StartedAt}}' k3s-kitva)" k3s-kitva 2>&1 | grep 'the lock is taken' || true)
case $taken in
  *" released=true"*) echo "the new start took the lock: $taken" ;;
  *) fail "the new start did not take a released lock: ${taken:-no log line saying it took the lock}" ;;
esac
POLL=0.1 waitfor 120 "${Q[@]}" get --raw /readyz
POLL=0.1 waitfor 120 "${Q[@]}" annotate deployment/check restarted=yes --overwrite
echo "the cluster accepted a write $(elapsed "$began") s after the restart began"
[ "$("${K[@]}" get deployment check -o jsonpath='{.metadata.annotations.restarted}')" = yes ] || fail "the write was not read back"
"${K[@]}" rollout status deployment/check --timeout=60s

echo "== at rest: the requests the journal's Kitva sent the bucket, per minute"
sample() {
  curl -sf --max-time 10 "$JOURNAL/metrics" | sed -n 's/^kitva_journal_seconds_count{op="\([a-z]*\)"} \(.*\)$/\1 \2/p' > "$1"
  [ -s "$1" ] || fail "$JOURNAL/metrics has no kitva_journal_seconds_count"
}
sample "$tmp/0"
for minute in 1 2 3; do
  sleep 60 # the window to measure, not a wait for anything
  sample "$tmp/$minute"
done
awk -v max="$MAX_APPENDS" '
  FNR == 1 { file++ }
  { if (!($1 in seen)) { seen[$1] = 1; calls[++n] = $1 } count[$1, file] = $2 }
  END {
    printf "%-10s %9s %9s %9s\n", "call", "minute 1", "minute 2", "minute 3"
    for (i = 1; i <= n; i++) {
      printf "%-10s", calls[i]
      for (m = 2; m <= 4; m++) {
        d = count[calls[i], m] - count[calls[i], m - 1]
        total[m] += d
        if (calls[i] == "append") appends += d
        printf " %9d", d
      }
      printf "\n"
    }
    printf "%-10s %9d %9d %9d\n", "total", total[2], total[3], total[4]
    printf "appends in the three minutes: %d, at most %d allowed\n", appends, max
    exit (appends > max)
  }
' "$tmp/0" "$tmp/1" "$tmp/2" "$tmp/3" || fail "the journal's log took more than $MAX_APPENDS appends in three minutes at rest, so a resource that the overrides name no longer reaches the scratch"
