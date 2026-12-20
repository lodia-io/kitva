#!/bin/bash
# One tenant, up to three sites, one journal, with Kitva as the store.
# A site is what a management cluster gives a tenant: a ledger (Kitva, whose only durable form is the journal),
# a scratch (Kitva with -memory, or an etcd in memory, for Leases and Events), an API server,
# a controller manager and a scheduler. Nothing of a site is on a volume. The sites share the journal and the
# tenant's name, api.ll, which a door holds. The tenant's node is a real kubelet in a container.
# It never touches a kube context: kubectl is given .work/admin.kubeconfig, which points at 127.0.0.1:27910.
# Every Kitva and every etcd the lab starts serves TLS with a certificate of its own and asks clients for one; the
# API servers, k3s and lltool hold the one client certificate, etcd-client, under .work/pki.
#
# usage: lab.sh init                      keys, certificates, kubeconfigs, the door, the buckets
#        lab.sh ledger-up <site>          the site's ledger alone, from whatever the journal holds under PREFIX
#        lab.sh site-up <site>            scratch, API server, controller manager, scheduler, on the site's ledger
#        lab.sh apiserver-restart <site>  the site's API server alone is removed and started again
#        lab.sh rotate <site>             a new certificate and key written over the site's ledger's, which the ledger
#                                         serves from its next handshake: the serial before and after, and the container
#                                         not restarted
#        lab.sh k3s-up                    a Kitva on the bucket under the prefix k3s/ (its admin port on 127.0.0.1:27951),
#                                         and k3s on it, kubeconfig in .work/k3s.kubeconfig, API server on 127.0.0.1:27950,
#                                         returned once the node's kubelet of this start has reported
#        lab.sh k3s-down                  both removed; k3s/ stays in the journal, and the next k3s-up continues from it
#        lab.sh scratch-restart <site>    the site's scratch is removed and started again, empty
#        lab.sh etcd-site-up <site>       the same site on one etcd with a volume, for comparison
#        lab.sh site-kill <site>          the site is gone: every container of it, and with them every byte it held
#        lab.sh site-stop <site>          a stop on purpose: the API server ends in order, then the ledger
#        lab.sh silence <site>            the site loses its path to the journal and to the tenant's clients
#        lab.sh freeze <site>             the site hangs: its processes stop running, its connections stay open
#        lab.sh door <site>               api.ll now leads to that site
#        lab.sh node-up                   the node: a kubelet that knows api.ll, the CA and its own certificate
#        lab.sh fork <id>                 a fork of PREFIX as the journal holds it now, under PREFIX-<id> in TO_BUCKET: its log,
#                                         then the times the command began and ended at inside its container
#        lab.sh s3 <curl arguments>       a signed request to the bucket
#        lab.sh clean
#        APISERVER_FLAGS adds flags to the API servers the lab starts, as --feature-gates=EtcdRangeStream=false;
#        K3S_IMAGE names k3s's image.
#        PREFIX names the tenant's prefix in the journal (default t1) and FROM_BUCKET its bucket, which ledger-up and
#        fork read (default tenants, or S3_BUCKET); TO_BUCKET the bucket fork writes to (default FROM_BUCKET); init makes a second bucket
#        on RustFS beside the first, tenants2 or S3_BUCKET2, which on AWS is the lab's own beside S3_BUCKET and which
#        clean empties as it does the first; SPLIT=0 puts Leases and Events into the
#        ledger too; SCRATCH=etcd makes the scratch an etcd in memory; LWI is the seconds between two reads of the
#        lock (default 2), and the lock is valid for three times that; HELD=1 starts a site without a controller
#        manager and a scheduler; PEERINFO=1 sends the record the API server keeps of itself every ten seconds to
#        the scratch as well; S3_BUCKET names a bucket on AWS in S3_REGION (default eu-central-1) in place of
#        RustFS, reached with the machine's own credentials, and the lab owns every key in it but test/;
#        DYNAMODB_TABLE beside it keeps the objects in that table instead, the lab's own, and in the bucket only
#        those too large for an item; JOURNAL=file keeps the journal in the Docker named volume sl-journal, which
#        every ledger and every fork mounts at /journal, in place of a bucket, and makes silence refuse; the second bucket
#        is then the directory tenants2 of that volume
set -euo pipefail
LAB="$(cd "$(dirname "$0")" && pwd)"
WORK="$LAB/.work"
P="$WORK/pki"
NET=slnet
K8S=${K8S:-v1.37.0}
KITVA_IMAGE=${KITVA_IMAGE:-kitva:dev}
S3_IMAGE=${S3_IMAGE:-rustfs/rustfs@sha256:b81d16a90ee25bd9511280127ca1471788c6e874cf0f0da759645f46b2dc1d74}
ETCD_IMAGE=quay.io/coreos/etcd:${ETCD:-v3.5.27}
K3S_IMAGE=${K3S_IMAGE:-rancher/k3s:v1.37.3-k3s1}
NODE_IMAGE=${NODE_IMAGE:-kindest/node@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5}
PREFIX=${PREFIX:-t1}
SPLIT=${SPLIT:-1}
LWI=${LWI:-2}
SCRATCH=${SCRATCH:-kitva}
S3_BUCKET=${S3_BUCKET:-}
DYNAMODB_TABLE=${DYNAMODB_TABLE:-}
JOURNAL=${JOURNAL:-}
S3_REGION=${S3_REGION:-eu-central-1}
FIRST=${S3_BUCKET:-tenants}
FROM_BUCKET=${FROM_BUCKET:-$FIRST}
TO_BUCKET=${TO_BUCKET:-$FROM_BUCKET}
SECOND=${S3_BUCKET2:-tenants2}
S3_KEY=lladmin
S3_SECRET=lladmin12345

# How Kitva's container reaches its journal: RustFS on the lab's network, AWS with the machine's role, or a volume.
J_MOUNT=""
if [ "$JOURNAL" = file ]; then
  S3_ENV=""
  J_MOUNT="-v sl-journal:/journal"
elif [ -n "$S3_BUCKET" ]; then
  S3_ENV="-e AWS_REGION=$S3_REGION -e AWS_DEFAULT_REGION=$S3_REGION"
  case "$S3_BUCKET" in *--x-s3) S3_ENV="$S3_ENV -e AWS_S3_EXPRESS=true" ;; esac
else
  S3_ENV="-e AWS_ACCESS_KEY_ID=$S3_KEY -e AWS_SECRET_ACCESS_KEY=$S3_SECRET -e AWS_REGION=us-east-1"
fi

# The journal's URL for a prefix of it, in the bucket of the second argument or FROM_BUCKET; on a volume only the second
# bucket is a directory of it.
journal_url() {
  local bucket=${2:-$FROM_BUCKET}
  if [ "$JOURNAL" = file ]; then
    echo "file:///journal$([ "$bucket" != "$SECOND" ] || echo "/$bucket")?prefix=$1/"
  elif [ -n "$S3_BUCKET" ] && [ -n "$DYNAMODB_TABLE" ]; then
    echo "dynamodb://$DYNAMODB_TABLE?bucket=$bucket&prefix=$1/"
  elif [ -n "$S3_BUCKET" ]; then
    echo "s3://$bucket?prefix=$1/"
  else
    echo "s3://$bucket?endpoint=http://sl-bucket:9000&prefix=$1/"
  fi
}

client_cert() {
  local name=$1 subj=$2
  openssl genrsa -out "$P/$name.key" 2048 2>/dev/null
  openssl req -new -key "$P/$name.key" -subj "$subj" -out "$P/$name.csr"
  openssl x509 -req -in "$P/$name.csr" -CA "$P/ca.crt" -CAkey "$P/ca.key" -CAcreateserial -days 3650 \
    -extfile "$P/client.ext" -out "$P/$name.crt" 2>/dev/null
}

server_cert() {
  local name=$1
  cat > "$P/$name.cnf" <<EOF
[req]
distinguished_name = dn
req_extensions = v3
prompt = no
[dn]
CN = $name
[v3]
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:$name, DNS:localhost, IP:127.0.0.1
EOF
  openssl genrsa -out "$P/$name.key.new" 2048 2>/dev/null
  openssl req -new -key "$P/$name.key.new" -config "$P/$name.cnf" -out "$P/$name.csr"
  openssl x509 -req -in "$P/$name.csr" -CA "$P/ca.crt" -CAkey "$P/ca.key" -CAcreateserial -days 3650 \
    -extensions v3 -extfile "$P/$name.cnf" -out "$P/$name.crt.new" 2>/dev/null
  chmod 644 "$P/$name.key.new" "$P/$name.crt.new"
  mv "$P/$name.key.new" "$P/$name.key"
  mv "$P/$name.crt.new" "$P/$name.crt"
}

tls_flags() {
  echo "--cert-file /pki/$1.crt --key-file /pki/$1.key --trusted-ca-file /pki/ca.crt --client-cert-auth"
}

kubeconfig() {
  local file=$1 server=$2 name=$3
  cat > "$file" <<EOF
apiVersion: v1
kind: Config
clusters:
  - name: ll
    cluster:
      server: $server
      tls-server-name: api.ll
      certificate-authority-data: $(base64 < "$P/ca.crt" | tr -d '\n')
users:
  - name: $name
    user:
      client-certificate-data: $(base64 < "$P/$name.crt" | tr -d '\n')
      client-key-data: $(base64 < "$P/$name.key" | tr -d '\n')
contexts: [{name: ll, context: {cluster: ll, user: $name}}]
current-context: ll
EOF
}

net() { docker network inspect "$1" >/dev/null 2>&1 || docker network create "$1" >/dev/null; }

# A site's ports on 127.0.0.1: 269<n>0 the ledger (or the comparison's etcd), 269<n>1 the ledger's metrics,
# 269<n>2 the scratch, 269<n>5 the API server past the door; n is 2, 3, 4 for a, b, c.
port() { case "$1" in a) echo "2792$2" ;; b) echo "2793$2" ;; c) echo "2794$2" ;; esac; }

init() {
  mkdir -p "$P" "$WORK/bin" "$WORK/ctl" "$WORK/src"
  net $NET; net $NET-a; net $NET-b; net $NET-c
  if [ ! -f "$P/ca.crt" ]; then
    openssl genrsa -out "$P/ca.key" 2048 2>/dev/null
    openssl req -x509 -new -nodes -key "$P/ca.key" -subj "/CN=sl-ca" -days 3650 -out "$P/ca.crt"
    cat > "$P/apiserver.cnf" <<EOF
[req]
distinguished_name = dn
req_extensions = v3
prompt = no
[dn]
CN = kube-apiserver
[v3]
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:api.ll, DNS:kubernetes, DNS:kubernetes.default, DNS:kubernetes.default.svc, DNS:kubernetes.default.svc.cluster.local, DNS:localhost, IP:127.0.0.1, IP:10.96.0.1
EOF
    openssl genrsa -out "$P/apiserver.key" 2048 2>/dev/null
    openssl req -new -key "$P/apiserver.key" -config "$P/apiserver.cnf" -out "$P/apiserver.csr"
    openssl x509 -req -in "$P/apiserver.csr" -CA "$P/ca.crt" -CAkey "$P/ca.key" -CAcreateserial -days 3650 \
      -extensions v3 -extfile "$P/apiserver.cnf" -out "$P/apiserver.crt" 2>/dev/null
    printf 'keyUsage = critical, digitalSignature, keyEncipherment\nextendedKeyUsage = clientAuth\n' > "$P/client.ext"
    client_cert admin "/O=system:masters/CN=sl-admin"
    client_cert node "/O=system:nodes/CN=system:node:sl-node"
    client_cert kcm "/CN=system:kube-controller-manager"
    client_cert scheduler "/CN=system:kube-scheduler"
    openssl genrsa -out "$P/sa.key" 2048 2>/dev/null
    openssl rsa -in "$P/sa.key" -pubout -out "$P/sa.pub" 2>/dev/null
    cat > "$P/encryption.yaml" <<EOF
apiVersion: apiserver.config.k8s.io/v1
kind: EncryptionConfiguration
resources:
  - resources: ["secrets"]
    providers:
      - secretbox:
          keys:
            - name: key1
              secret: $(head -c 32 /dev/urandom | base64)
      - identity: {}
EOF
    kubeconfig "$WORK/admin.kubeconfig" https://127.0.0.1:27910 admin
    for site in a b c; do
      kubeconfig "$P/kcm-$site.kubeconfig" "https://sl-$site-apiserver:6443" kcm
      kubeconfig "$P/scheduler-$site.kubeconfig" "https://sl-$site-apiserver:6443" scheduler
    done
    chmod 644 "$P"/*
  fi
  if [ ! -f "$P/etcd-client.crt" ]; then
    client_cert etcd-client "/CN=sl-etcd-client"
    chmod 644 "$P/etcd-client.key" "$P/etcd-client.crt"
  fi
  for name in sl-{a,b,c}-{ledger,scratch,etcd} sl-k3s-kitva; do
    [ -f "$P/$name.crt" ] || server_cert "$name"
  done
  if [ ! -x "$WORK/bin/door" ]; then
    cp "$LAB/door/main.go" "$WORK/src/main.go"
    (cd "$WORK/src" && { [ -f go.mod ] || go mod init sldoor >/dev/null 2>&1; } \
      && GOOS=linux GOARCH="$(docker version --format '{{.Server.Arch}}')" CGO_ENABLED=0 go build -o "$WORK/bin/door" .)
  fi
  if [ ! -x "$WORK/bin/lltool" ]; then
    (cd "$LAB/.." && go build -o "$WORK/bin/lltool" ./lab/tool)
  fi
  if ! docker inspect sl-door >/dev/null 2>&1; then
    : > "$WORK/ctl/backend"
    docker run -d --name sl-door --network $NET --network-alias api.ll -p 127.0.0.1:27910:6443 \
      -v "$WORK/bin:/tool:ro" -v "$WORK/ctl:/ctl:ro" --entrypoint /tool/door $ETCD_IMAGE >/dev/null
  fi
  if [ "$JOURNAL" = file ]; then
    docker volume create sl-journal >/dev/null
    docker run --rm $J_MOUNT --entrypoint mkdir "$NODE_IMAGE" -p "/journal/$SECOND"
  elif [ -z "$S3_BUCKET" ] && ! docker inspect sl-bucket >/dev/null 2>&1; then
    docker run -d --name sl-bucket --network $NET -p 127.0.0.1:27911:9000 -e RUSTFS_ACCESS_KEY=$S3_KEY -e RUSTFS_SECRET_KEY=$S3_SECRET \
      -v sl-bucket:/data $S3_IMAGE >/dev/null
    for n in a b c; do docker network connect $NET-$n sl-bucket; done
    until [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:27911/health)" = 200 ]; do sleep 0.2; done
    # RustFS answers /health before it can make a bucket.
    for b in "$FIRST" "$SECOND"; do
      until curl -s -o /dev/null -w '%{http_code}' --aws-sigv4 aws:amz:us-east-1:s3 --user $S3_KEY:$S3_SECRET -X PUT "http://127.0.0.1:27911/$b" | grep -qE '200|409'; do sleep 0.3; done
    done
  fi
  echo "lab initialised in $WORK"
}

ledger_up() {
  local s=$1 prefix=$2
  docker run -d --name "sl-$s-ledger" --network "$NET-$s" -v "$P:/pki:ro" \
    -p "127.0.0.1:$(port "$s" 0):3379" -p "127.0.0.1:$(port "$s" 1):9090" \
    $S3_ENV $J_MOUNT $KITVA_IMAGE run --listen :3379 --admin :9090 --journal "$(journal_url "$prefix")" \
    --lock-renew "${LWI}s" --lock-ttl "$((LWI * 3))s" $(tls_flags "sl-$s-ledger") >/dev/null
}

apiserver_up() {
  local s=$1 store=$2 overrides=${3:-}
  docker run -d --name "sl-$s-apiserver" --network "$NET-$s" -p "127.0.0.1:$(port "$s" 5):6443" -v "$P:/pki:ro" \
    "registry.k8s.io/kube-apiserver:$K8S" kube-apiserver -v=4 ${APISERVER_FLAGS:-} \
    --etcd-servers="$store" ${overrides:+--etcd-servers-overrides="$overrides"} --secure-port=6443 \
    --etcd-cafile=/pki/ca.crt --etcd-certfile=/pki/etcd-client.crt --etcd-keyfile=/pki/etcd-client.key \
    --client-ca-file=/pki/ca.crt --tls-cert-file=/pki/apiserver.crt --tls-private-key-file=/pki/apiserver.key \
    --service-account-issuer=https://kubernetes.default.svc --service-account-key-file=/pki/sa.pub \
    --service-account-signing-key-file=/pki/sa.key --authorization-mode=Node,RBAC --enable-admission-plugins=NodeRestriction \
    --allow-privileged=true --encryption-provider-config=/pki/encryption.yaml --endpoint-reconciler-type=none \
    --service-cluster-ip-range=10.96.0.0/16 >/dev/null
  docker network connect $NET "sl-$s-apiserver"
}

controllers_up() {
  local s=$1
  if [ "${HELD:-0}" = 1 ]; then return; fi
  docker run -d --name "sl-$s-kcm" --network "$NET-$s" -v "$P:/pki:ro" "registry.k8s.io/kube-controller-manager:$K8S" \
    kube-controller-manager --kubeconfig="/pki/kcm-$s.kubeconfig" --service-account-private-key-file=/pki/sa.key \
    --root-ca-file=/pki/ca.crt --use-service-account-credentials=true \
    --controllers='*,bootstrap-signer-controller,token-cleaner-controller' >/dev/null
  docker run -d --name "sl-$s-sched" --network "$NET-$s" -v "$P:/pki:ro" "registry.k8s.io/kube-scheduler:$K8S" \
    kube-scheduler --kubeconfig="/pki/scheduler-$s.kubeconfig" >/dev/null
}

scratch_up() {
  local s=$1
  if [ "$SCRATCH" = etcd ]; then
    docker run -d --name "sl-$s-scratch" --network "$NET-$s" -p "127.0.0.1:$(port "$s" 2):2379" -v "$P:/pki:ro" --tmpfs /scratch $ETCD_IMAGE etcd --name scratch \
      --data-dir /scratch/d --unsafe-no-fsync --listen-client-urls https://0.0.0.0:2379 \
      --advertise-client-urls "https://sl-$s-scratch:2379" --heartbeat-interval=10 --election-timeout=100 \
      --quota-backend-bytes=268435456 --auto-compaction-retention=5m $(tls_flags "sl-$s-scratch") >/dev/null
  else
    docker run -d --name "sl-$s-scratch" --network "$NET-$s" -p "127.0.0.1:$(port "$s" 2):2379" -v "$P:/pki:ro" \
      $KITVA_IMAGE run --memory --listen :2379 $(tls_flags "sl-$s-scratch") >/dev/null
  fi
}

site_apiserver() {
  local s=$1
  if [ "$SPLIT" = 1 ]; then
    apiserver_up "$s" "https://sl-$s-ledger:3379" "/events#https://sl-$s-scratch:2379,coordination.k8s.io/leases#https://sl-$s-scratch:2379${PEERINFO:+,/apiServerPeerIPInfo#https://sl-$s-scratch:2379}"
  else
    apiserver_up "$s" "https://sl-$s-ledger:3379"
  fi
}

site_up() {
  local s=$1
  if [ "$SPLIT" = 1 ]; then scratch_up "$s"; fi
  site_apiserver "$s"
  controllers_up "$s"
}

node_up() {
  docker run --detach --tty --name sl-node --hostname sl-node --network $NET --privileged \
    --security-opt seccomp=unconfined --security-opt apparmor=unconfined --cgroupns=private --tmpfs /tmp --tmpfs /run \
    --volume /var --volume /lib/modules:/lib/modules:ro --init=false "$NODE_IMAGE" >/dev/null
  until docker exec sl-node test -S /run/containerd/containerd.sock 2>/dev/null; do sleep 0.5; done
  local ip
  ip=$(docker inspect -f "{{(index .NetworkSettings.Networks \"$NET\").IPAddress}}" sl-node)
  mkdir -p "$WORK/node"
  cat > "$WORK/node/kubelet.conf" <<EOF
apiVersion: v1
kind: Config
clusters:
  - name: ll
    cluster:
      server: https://api.ll:6443
      certificate-authority-data: $(base64 < "$P/ca.crt" | tr -d '\n')
users:
  - name: node
    user:
      client-certificate: /var/lib/kubelet/pki/kubelet-client.crt
      client-key: /var/lib/kubelet/pki/kubelet-client.key
contexts: [{name: ll, context: {cluster: ll, user: node}}]
current-context: ll
EOF
  cat > "$WORK/node/config.yaml" <<EOF
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
authentication:
  anonymous: {enabled: false}
  webhook: {enabled: false}
  x509: {clientCAFile: /etc/kubernetes/pki/ca.crt}
authorization: {mode: AlwaysAllow}
cgroupDriver: systemd
cgroupRoot: /kubelet
clusterDomain: cluster.local
clusterDNS: [10.96.0.10]
failSwapOn: false
rotateCertificates: false
serverTLSBootstrap: false
containerRuntimeEndpoint: unix:///run/containerd/containerd.sock
imageGCHighThresholdPercent: 100
evictionHard: {nodefs.available: "0%", nodefs.inodesFree: "0%", imagefs.available: "0%"}
EOF
  printf 'KUBELET_KUBEADM_ARGS="--node-ip=%s --hostname-override=sl-node"\n' "$ip" > "$WORK/node/kubeadm-flags.env"
  cat > "$WORK/node/10-ll.conflist" <<EOF
{"cniVersion": "0.3.1", "name": "ll", "plugins": [
  {"type": "ptp", "ipMasq": false, "mtu": 1500,
   "ipam": {"type": "host-local", "dataDir": "/run/cni-ipam-state", "routes": [{"dst": "0.0.0.0/0"}], "ranges": [[{"subnet": "10.244.1.0/24"}]]}},
  {"type": "portmap", "capabilities": {"portMappings": true}}]}
EOF
  docker exec sl-node mkdir -p /etc/kubernetes/pki /var/lib/kubelet/pki /etc/cni/net.d
  docker cp "$P/ca.crt" sl-node:/etc/kubernetes/pki/ca.crt
  docker cp "$P/node.crt" sl-node:/var/lib/kubelet/pki/kubelet-client.crt
  docker cp "$P/node.key" sl-node:/var/lib/kubelet/pki/kubelet-client.key
  docker cp "$WORK/node/kubelet.conf" sl-node:/etc/kubernetes/kubelet.conf
  docker cp "$WORK/node/config.yaml" sl-node:/var/lib/kubelet/config.yaml
  docker cp "$WORK/node/kubeadm-flags.env" sl-node:/var/lib/kubelet/kubeadm-flags.env
  docker cp "$WORK/node/10-ll.conflist" sl-node:/etc/cni/net.d/10-ll.conflist
  docker exec sl-node systemctl restart kubelet
}

served_serial() {
  # LibreSSL's s_client exits 1 when the server closes after the handshake; x509 fails on a handshake that gave no certificate.
  { openssl s_client -connect "127.0.0.1:$(port "$1" 0)" -CAfile "$P/ca.crt" -cert "$P/etcd-client.crt" -key "$P/etcd-client.key" \
      -alpn h2 </dev/null 2>/dev/null || true; } | openssl x509 -noout -serial
}

rotate() {
  local s=$1 name="sl-$1-ledger" before after="" failed=0 started now
  before=$(served_serial "$s")
  started=$(docker inspect -f '{{.State.StartedAt}} restarts={{.RestartCount}}' "$name")
  server_cert "$name"
  # Docker Desktop's bind mount can show a file replaced by a rename as missing for a moment, so the first handshake
  # can fail with "no such file" and is logged; a client retries, as this does.
  until after=$(served_serial "$s" 2>/dev/null); do
    failed=$((failed + 1))
    [ "$failed" -lt 50 ] || break
    sleep 0.1
  done
  now=$(docker inspect -f '{{.State.StartedAt}} restarts={{.RestartCount}}' "$name")
  echo "$name served $before before, and $after at the first handshake that completed after the files were replaced ($failed failed before it)"
  echo "$name started $started before, $now after"
  [ -n "$after" ] && [ "$before" != "$after" ] && [ "$started" = "$now" ]
}

K3S_PORT=27950
K3S_ADMIN=27951
# k3s encrypts its bootstrap data in the datastore under its token: a start over an earlier one's journal needs the same.
K3S_TOKEN=sl-lab

k3s_running() {
  local c=${1:-sl-k3s}
  [ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null)" = true ] && return
  docker logs --tail 5 "$c" >&2
  echo "$c is not running" >&2
  return 1
}

# A node kept in the journal from an earlier start answers at once; its Ready heartbeat is new only once this start's
# kubelet has reported.
k3s_node_reported() {
  local started heartbeat
  started=$(docker inspect -f '{{.State.StartedAt}}' sl-k3s)
  heartbeat=$(kubectl --kubeconfig "$WORK/k3s.kubeconfig" get node sl-k3s \
    -o jsonpath='{.status.conditions[?(@.type=="Ready")].lastHeartbeatTime}' 2>/dev/null)
  [[ -n $heartbeat && $heartbeat > ${started%%.*}Z ]]
}

k3s_up() {
  docker run -d --name sl-k3s-kitva --network $NET -v "$P:/pki:ro" -p "127.0.0.1:$K3S_ADMIN:9090" \
    $S3_ENV $J_MOUNT $KITVA_IMAGE run --listen :2379 --admin :9090 --journal "$(journal_url k3s)" \
    --lock-renew "${LWI}s" --lock-ttl "$((LWI * 3))s" $(tls_flags sl-k3s-kitva) >/dev/null
  until curl -sf "http://127.0.0.1:$K3S_ADMIN/readyz" >/dev/null; do k3s_running sl-k3s-kitva || return 1; sleep 0.2; done
  docker run -d --name sl-k3s --hostname sl-k3s --network $NET --privileged --tmpfs /run --tmpfs /var/run \
    -v "$P:/pki:ro" -p "127.0.0.1:$K3S_PORT:6443" "$K3S_IMAGE" server \
    --datastore-endpoint=https://sl-k3s-kitva:2379 --datastore-cafile=/pki/ca.crt \
    --datastore-certfile=/pki/etcd-client.crt --datastore-keyfile=/pki/etcd-client.key --token=$K3S_TOKEN \
    --disable=traefik --disable=servicelb --disable=metrics-server --disable=local-storage \
    --write-kubeconfig-mode=644 >/dev/null
  until docker exec sl-k3s sh -c 'test -s /etc/rancher/k3s/k3s.yaml' 2>/dev/null; do k3s_running || return 1; sleep 1; done
  docker cp sl-k3s:/etc/rancher/k3s/k3s.yaml "$WORK/k3s.kubeconfig"
  sed -i.bak "s#https://127.0.0.1:6443#https://127.0.0.1:$K3S_PORT#" "$WORK/k3s.kubeconfig"
  rm "$WORK/k3s.kubeconfig.bak"
  until kubectl --kubeconfig "$WORK/k3s.kubeconfig" get --raw /readyz >/dev/null 2>&1; do k3s_running || return 1; sleep 1; done
  until k3s_node_reported; do k3s_running || return 1; sleep 1; done
  echo "k3s answers on 127.0.0.1:$K3S_PORT: kubectl --kubeconfig $WORK/k3s.kubeconfig"
}

k3s_down() {
  docker rm -f -v sl-k3s sl-k3s-kitva >/dev/null 2>&1 || true
  rm -f "$WORK/k3s.kubeconfig"
}

s3() { curl -s --aws-sigv4 aws:amz:us-east-1:s3 --user $S3_KEY:$S3_SECRET "$@"; }

case "${1:-}" in
  init) init ;;
  ledger-up) ledger_up "$2" "$PREFIX" ;;
  site-up) site_up "$2" ;;
  scratch-restart)
    docker rm -f "sl-$2-scratch" >/dev/null
    scratch_up "$2" ;;
  etcd-site-up)
    docker run -d --name "sl-$2-etcd" --network "$NET-$2" -p "127.0.0.1:$(port "$2" 0):2379" -v "sl-$2-data:/var/lib/etcd" -v "$P:/pki:ro" $ETCD_IMAGE etcd --name "$2" \
      --data-dir /var/lib/etcd/d --listen-client-urls https://0.0.0.0:2379 --advertise-client-urls "https://sl-$2-etcd:2379" \
      --heartbeat-interval=10 --election-timeout=100 $(tls_flags "sl-$2-etcd") >/dev/null
    apiserver_up "$2" "https://sl-$2-etcd:2379"
    controllers_up "$2" ;;
  apiserver-restart)
    docker rm -f "sl-$2-apiserver" >/dev/null
    site_apiserver "$2" ;;
  rotate) rotate "$2" ;;
  k3s-up) k3s_up ;;
  k3s-down) k3s_down ;;
  site-kill)
    docker rm -f -v "sl-$2-apiserver" "sl-$2-ledger" "sl-$2-scratch" "sl-$2-kcm" "sl-$2-sched" "sl-$2-etcd" >/dev/null 2>&1 || true
    docker volume rm "sl-$2-data" >/dev/null 2>&1 || true ;;
  site-stop)
    docker stop -t 2 "sl-$2-apiserver" >/dev/null
    docker rm -f "sl-$2-sched" "sl-$2-kcm" >/dev/null 2>&1 || true
    docker stop -t 10 "sl-$2-ledger" >/dev/null ;;
  silence)
    if [ "$JOURNAL" = file ]; then
      echo "silence cuts a network, which a volume does not cross: run it on a bucket" >&2
      exit 1
    fi
    docker network disconnect $NET "sl-$2-apiserver" >/dev/null 2>&1 || true
    if [ -n "$S3_BUCKET" ]; then
      # Docker's networks are all in 172.16.0.0/12 here: everything past them, S3 and the instance's
      # metadata among it, is dropped without an answer.
      sudo iptables -I DOCKER-USER -s "$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "sl-$2-ledger")" \
        ! -d 172.16.0.0/12 -j DROP
    else
      docker network disconnect "$NET-$2" sl-bucket >/dev/null 2>&1 || true
    fi ;;
  freeze)
    for c in apiserver ledger scratch kcm sched; do docker pause "sl-$2-$c" >/dev/null 2>&1 || true; done ;;
  door) printf 'sl-%s-apiserver:6443\n' "$2" > "$WORK/ctl/backend" ;;
  node-up) node_up ;;
  fork)
    docker run --name "sl-fork-$2" --network $NET $S3_ENV $J_MOUNT $KITVA_IMAGE fork --from "$(journal_url "$PREFIX")" \
      --to "$(journal_url "$PREFIX-$2" "$TO_BUCKET")" 2>&1 || failed=$?
    docker inspect -f 'ran {{.State.StartedAt}} {{.State.FinishedAt}}' "sl-fork-$2" 2>/dev/null || true
    docker rm "sl-fork-$2" >/dev/null 2>&1 || true
    exit "${failed:-0}" ;;
  s3) shift; s3 "$@" ;;
  clean)
    docker ps -a --format '{{.Names}}' | grep '^sl-' | xargs -r docker rm -f -v >/dev/null 2>&1 || true
    docker volume ls --format '{{.Name}}' | grep '^sl-' | xargs -r docker volume rm >/dev/null 2>&1 || true
    rm -f "$WORK/k3s.kubeconfig"
    for n in $NET-a $NET-b $NET-c $NET; do docker network rm $n >/dev/null 2>&1 || true; done
    if [ -n "$S3_BUCKET" ]; then
      sudo iptables -S DOCKER-USER | sed -n 's/^-A \(.* -j DROP\)$/-D \1/p' | while read -r rule; do sudo iptables $rule; done
      for b in "$FIRST" ${S3_BUCKET2:+"$S3_BUCKET2"}; do
        aws s3 rm "s3://$b/" --recursive --exclude 'test/*' --only-show-errors --region "$S3_REGION"
      done
    fi
    if [ -n "$DYNAMODB_TABLE" ]; then
      T=(--region "$S3_REGION" --table-name "$DYNAMODB_TABLE")
      aws dynamodb delete-table "${T[@]}" >/dev/null && aws dynamodb wait table-not-exists "${T[@]}"
      aws dynamodb create-table "${T[@]}" --billing-mode PAY_PER_REQUEST --tags Key=purpose,Value=kitva-lab \
        --attribute-definitions AttributeName=d,AttributeType=S AttributeName=n,AttributeType=S \
        --key-schema AttributeName=d,KeyType=HASH AttributeName=n,KeyType=RANGE >/dev/null
      aws dynamodb wait table-exists "${T[@]}"
    fi ;;
  *) awk 'NR > 1 && !/^#/ { exit } NR > 1' "$0" >&2; exit 2 ;;
esac
