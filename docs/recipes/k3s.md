# k3s on Kitva, on one host

This recipe runs k3s on one Linux host with Kitva as its datastore and the journal in a bucket.
Kitva is a draft and not for production ([README](../../README.md)).
CI runs the `sh` blocks of this document in order, every night, and then [`hack/recipes/k3s-check.sh`](../../hack/recipes/k3s-check.sh) ([`nightly-recipe-k3s.yml`](../../.github/workflows/nightly-recipe-k3s.yml)).
A block fenced as `sh skip` is shown and not run.

## What runs

| what | how | listens on |
|---|---|---|
| the bucket | RustFS in the container `k3s-bucket`, for trying | `127.0.0.1:9000` |
| the secret and the certificates | files that `openssl` makes in `/etc/kitva-k3s`, which only root reads | no port |
| the journal's Kitva | the container `k3s-kitva` | `127.0.0.1:2379` over TLS, admin `127.0.0.1:9090` |
| the scratch | the container `k3s-kitva-scratch`, which is `kitva run -memory` | `127.0.0.1:2381` over TLS, admin `127.0.0.1:9091` |
| k3s | the systemd service `k3s`, installed by `get.k3s.io` | its own ports |

Both Kitva containers use the host's network and restart with Docker (`--restart unless-stopped`).
Kitva authenticates a client only by its TLS certificate, so the recipe serves TLS even on one host.
The admin ports stay in plain HTTP: they serve metrics, health and the checkpoint trigger, none of the cluster's data.
The scratch holds what the cluster writes in volume and can lose, as [leases](../decisions/leases.md) describes.

## Before you start

- A Linux host with systemd and Docker, where your user may run `docker`.
- This repository checked out, with Go of the version in `go.mod`, `make`, `openssl` and `curl` 7.75 or newer.
- `127.0.0.1:9000`, `2379`, `2381`, `9090` and `9091` free.
- `sudo`, which the directory of the secret and the certificates needs, k3s's installer calls itself, the copy of k3s's kubeconfig needs, and the check uses to read the certificates.

Run the blocks from the repository's root, in order, in one shell, since they share variables.
They run alike in bash and zsh.

## Settings

`waitfor` retries a command once a second until the seconds it is given have passed, and then fails and says how long it waited.
`K` is how every `kubectl` call names `k3s.kubeconfig`, the copy of k3s's kubeconfig that the block after the installer makes in the repository's root.
`PKI` is the directory that holds the bucket's secret and the certificates.

```sh
KITVA_IMAGE=kitva:dev
BUCKET=kitva-k3s
S3_KEY=kitva
PKI=/etc/kitva-k3s
K=(kubectl --kubeconfig k3s.kubeconfig)

waitfor() {
  local seconds=$1 start=$SECONDS
  shift
  while [ $((SECONDS - start)) -lt "$seconds" ]; do
    "$@" && return 0
    sleep 1
  done
  echo "gave up after $((SECONDS - start)) s waiting for: $*" >&2
  return 1
}
```

## The image

Kitva has no public image yet, so the recipe builds `kitva:dev` for the host's architecture.

```sh
make image
```

## The bucket

The bucket holds every key and value of the cluster, Secrets among them, so its secret is random and lives in a file that only root reads.
`openssl` makes it in `/etc/kitva-k3s`, beside the certificates below, as a file of mode 600 in a directory of mode 700.
RustFS reads it from the file `RUSTFS_SECRET_KEY_FILE` names, and Kitva from a credentials file in the AWS SDK's shared format, which `AWS_SHARED_CREDENTIALS_FILE` names ([README](../../README.md#run-it)).
RustFS's image runs as the user 10001, who cannot read a file that only root reads, so its container runs as root.
No command puts the secret on its command line or prints it: it travels in files, pipes and standard input.

```sh
sudo install -d -m 700 "$PKI"
openssl rand -hex 20 | sudo sh -c 'umask 077; cat > "$0/s3-secret"' "$PKI"
sudo sh -c 'umask 077; printf "[default]\naws_access_key_id = %s\naws_secret_access_key = %s\n" "$1" "$(cat "$0/s3-secret")" > "$0/s3-credentials"' "$PKI" "$S3_KEY"
```

RustFS is pinned by the digest the lab uses, and the bucket is made as the lab makes it, with a signed `PUT` for which `curl` reads the login from its standard input.
RustFS answers before it can make a bucket, so the block repeats the `PUT` until the answer is 200 or 409.

```sh
docker run -d --name k3s-bucket --restart unless-stopped --user root -p 127.0.0.1:9000:9000 \
  -e RUSTFS_ACCESS_KEY="$S3_KEY" -e RUSTFS_SECRET_KEY_FILE=/run/secrets/s3-secret \
  -v "$PKI/s3-secret:/run/secrets/s3-secret:ro" -v k3s-bucket:/data \
  rustfs/rustfs@sha256:b81d16a90ee25bd9511280127ca1471788c6e874cf0f0da759645f46b2dc1d74

bucket_made() {
  sudo sh -c 'printf "user = \"%s:%s\"\n" "$1" "$(cat "$0/s3-secret")"' "$PKI" "$S3_KEY" |
    curl -s -o /dev/null -w '%{http_code}' --aws-sigv4 aws:amz:us-east-1:s3 --config - \
      -X PUT "http://127.0.0.1:9000/$BUCKET" | grep -qE '^(200|409)$'
}
waitfor 60 bucket_made

JOURNAL="s3://$BUCKET?endpoint=http://127.0.0.1:9000&prefix=k3s/"
KITVA_ENV=(-e AWS_SHARED_CREDENTIALS_FILE=/pki/s3-credentials -e AWS_REGION=us-east-1)
```

For AWS S3 leave the two blocks above out and set the two variables the later blocks read.
Kitva reads credentials and the region as the AWS SDK reads them ([README](../../README.md#run-it)).
This was not run against AWS.

```sh skip
JOURNAL='s3://<bucket>?prefix=k3s/&region=<region>'
KITVA_ENV=(-e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY)
```

## The certificates

Kitva serves no authentication but a client's TLS certificate ([serving Kubernetes](../decisions/serving-kubernetes.md)), so without TLS any process on the host could read and write every key, the cluster's Secrets among them.
So both Kitvas serve TLS and refuse a client without a certificate that the CA below signed.
`openssl` makes the CA, one server certificate for `127.0.0.1` and `localhost` that both Kitvas use, and one client certificate that k3s presents to both.
The files go in `/etc/kitva-k3s`, a directory only root reads, with the keys at mode 600.
The containers mount it read-only, and k3s, which runs as root, reads it in place.

```sh
sudo install -d -m 700 "$PKI"
sudo test -e "$PKI/ca.key" || {
  sudo openssl genrsa -out "$PKI/ca.key" 2048
  sudo openssl req -x509 -new -key "$PKI/ca.key" -subj /CN=kitva-k3s-ca -days 3650 -out "$PKI/ca.crt"
}

issue() {
  local name=$1 subject=$2 days=$3
  shift 3
  sudo openssl genrsa -out "$PKI/$name.key" 2048
  sudo openssl req -new -key "$PKI/$name.key" -subj "$subject" -out "$PKI/$name.csr"
  printf '%s\n' "$@" | sudo openssl x509 -req -in "$PKI/$name.csr" -CA "$PKI/ca.crt" -CAkey "$PKI/ca.key" \
    -CAcreateserial -days "$days" -extfile /dev/stdin -out "$PKI/$name.crt"
}
issue server /CN=kitva 365 'subjectAltName = IP:127.0.0.1, DNS:localhost' 'extendedKeyUsage = serverAuth'
issue client /CN=k3s 365 'extendedKeyUsage = clientAuth'
sudo chmod 600 "$PKI/ca.key" "$PKI/server.key" "$PKI/client.key"
```

The CA lasts ten years and the other two certificates one year.
The block makes the CA only when `ca.key` is absent, so running the block again issues the server and the client certificate again from the same CA.
In a new shell, set `PKI=/etc/kitva-k3s` first, as the settings block does.
Kitva reads `-cert-file` and `-key-file` again at every handshake and `-trusted-ca-file` once, at its start.
So a renewed server certificate needs no restart: the next handshake is served from the new pair, and since the two files are replaced one after the other, a handshake between them can fail and its client retries.
Run in Docker on a Mac on 2026-12-10, in bash and in zsh, running the block again left `ca.crt` as it was, and the next handshake of both Kitvas was served the new server certificate while Kitva's start time had not changed.
A renewed client certificate is presented after `sudo systemctl restart k3s`.
A new CA, which Kitva takes only at its start, means removing `ca.key` and `ca.crt`, running the block again, and a restart of both Kitvas and of k3s.

## The lock

Kitva keeps a lock in the journal and reads it with one `get` request each time; one that nobody waits beside writes it only when it starts, when it stops and when it deletes what a checkpoint made needless ([the lock](../decisions/the-lock.md)).

| choice | flags | reads of the lock | a start after a crash waits |
|---|---|---|---|
| the defaults | `-lock-renew 2s -lock-ttl 6s` | 30 a minute | 6 s |
| a quiet cluster | `-lock-renew 20s -lock-ttl 60s` | 3 a minute | 60 s |

Both counts ran on 2026-12-13 on a Mac without k3s, with an idle Kitva on a directory, which wrote nothing in those three minutes.
The last column is each row's `-lock-ttl`, the lock's validity ([the lock](../decisions/the-lock.md)), and CI did not time it.
On the same Mac, at the defaults, a Kitva started right after `kill -9` of the one before it was the writer 6.2 and 6.3 s later, and the 60 s was timed nowhere.
A Kitva that crashed, was killed or lost its host leaves the lock held, and the one that starts after it asks in the lock whether the holder lives and serves once that has stood unanswered for the lock's validity.
Until then the API server cannot write.
A stop in order, as `docker stop` and `docker restart` make it, releases the lock, and the next start takes it at once.
It takes Kitva up to 7 s: up to 2 s for its streams to end and up to 5 s to release the lock ([node.go](../../internal/server/node.go)).
So both containers take `--stop-timeout 10`: Docker Desktop 29.1.3 on a Mac gave a container 1 s, killed Kitva before the release, and the next start waited out the lock.
The recipe uses the defaults.

```sh
LOCK=(-lock-renew 2s -lock-ttl 6s)
```

## Kitva and its scratch

Both mount `/etc/kitva-k3s` read-only, which holds the bucket's credentials for the journal's Kitva too, and take etcd's TLS flags ([README](../../README.md#run-it)).
`/readyz` passes on the writer only, so the blocks wait for it before k3s starts.

```sh
TLS=(-cert-file /pki/server.crt -key-file /pki/server.key -trusted-ca-file /pki/ca.crt -client-cert-auth)
docker run -d --name k3s-kitva-scratch --restart unless-stopped --stop-timeout 10 --network host -v "$PKI:/pki:ro" \
  "$KITVA_IMAGE" run -memory -listen 127.0.0.1:2381 -admin 127.0.0.1:9091 "${TLS[@]}"
docker run -d --name k3s-kitva --restart unless-stopped --stop-timeout 10 --network host -v "$PKI:/pki:ro" "${KITVA_ENV[@]}" \
  "$KITVA_IMAGE" run -listen 127.0.0.1:2379 -admin 127.0.0.1:9090 -journal "$JOURNAL" "${LOCK[@]}" "${TLS[@]}"

waitfor 120 curl -sf http://127.0.0.1:9090/readyz
waitfor 60 curl -sf http://127.0.0.1:9091/readyz
```

## k3s

The installer runs `sudo` itself, so it runs in your shell and not under `timeout`, which would move it out of the terminal's foreground and stop a password prompt.
It installs k3s and its service and does not start it; the block after it starts the service, copies its kubeconfig and waits for the node, each with a bound.
If the node does not appear, `journalctl -u k3s` shows why, as it does when Kitva is not serving.

- `INSTALL_K3S_VERSION=v1.37.3+k3s1` pins k3s.
- `INSTALL_K3S_SKIP_START=true` makes the installer stop once the service is enabled ([`install.sh`](https://github.com/k3s-io/k3s/blob/v1.37.3%2Bk3s1/install.sh#L1173-L1183)).
  It also skips the step before the start that removes an earlier k3s's `KUBE-` and flannel rules from iptables ([`install.sh`](https://github.com/k3s-io/k3s/blob/v1.37.3%2Bk3s1/install.sh#L1185-L1195)), so the recipe expects a host where k3s has not run, or one that `k3s-uninstall.sh` cleaned.
  The unit is `Type=notify` with `TimeoutStartSec=0` ([`install.sh`](https://github.com/k3s-io/k3s/blob/v1.37.3%2Bk3s1/install.sh#L1049-L1062)), so a plain `systemctl start` waits without a bound until k3s reports ready, which it does once its API server answers; `sudo systemctl start --no-block k3s` returns at once.
- `--datastore-endpoint=https://127.0.0.1:2379` becomes the API server's `--etcd-servers`, and `--datastore-cafile`, `--datastore-certfile` and `--datastore-keyfile` become its `--etcd-cafile`, `--etcd-certfile` and `--etcd-keyfile` ([`pkg/daemons/control/server.go`](https://github.com/k3s-io/k3s/blob/v1.37.3%2Bk3s1/pkg/daemons/control/server.go#L343-L359)).
- `--kube-apiserver-arg=etcd-servers-overrides=…` sends four resources to the scratch.
  The format is `group/resource#servers`, overrides separated by commas; the core group is empty, so its resources start with a slash.
  An override changes only the servers, so the files above serve the scratch too.
  At rest the log took 0.4 appends a minute with the four and 158 without them ([what the scratch saves](#what-the-scratch-saves)).
  - `/events` and `coordination.k8s.io/leases` are the Events and the Leases of an idle cluster.
  - `/apiServerIPInfo` and `/apiServerPeerIPInfo` are the records the API server keeps of itself every 10 s, each with an etcd lease: k3s keeps the lease endpoint reconciler, which writes the first, and the peer reconciler writes the second.
  - A scratch that restarts loses all four; what that does to the control plane's own leader elections is not measured ([leases](../decisions/leases.md)).
- `--disable` turns off traefik, servicelb, metrics-server and local-storage, as the lab runs k3s, and `gateway-api-crd`: the node starts with fewer images to pull and fewer objects written, and the requests counted at rest are the cluster's own.
  A cluster you use may keep them.
  - `gateway-api-crd` is a HelmChart that k3s bundles ([`manifests/gateway-api-crd.yaml`](https://github.com/k3s-io/k3s/blob/v1.37.3%2Bk3s1/manifests/gateway-api-crd.yaml)), one of the items `--disable` takes ([`pkg/cli/cmds/stage.go`](https://github.com/k3s-io/k3s/blob/v1.37.3%2Bk3s1/pkg/cli/cmds/stage.go#L9)); `--disable=traefik` does not cover it.
    A Job installs the Gateway API's CRDs once the node's network is up and the Job's image is pulled, which is later on a slow host, and the API server registers them.
    In CI on 2026-12-10 the API server registered them 4 s after the check began to restart Kitva, and the log took 41 appends in the first minute at rest and none in the next two.
- `--write-kubeconfig-mode` is left out, so k3s writes its kubeconfig, `/etc/rancher/k3s/k3s.yaml`, at mode 600 ([`server.go`](https://github.com/k3s-io/k3s/blob/v1.37.3%2Bk3s1/pkg/server/server.go#L442-L451)), and only root reads the admin certificate in it.
  The block after the installer copies it with `sudo install -m 600` to `k3s.kubeconfig` in the repository's root, owned by you, so that `kubectl` needs no `sudo`.
  The repository's `.gitignore` lists `*.kubeconfig`, so the copy stays out of a commit.

```sh
SCRATCH=https://127.0.0.1:2381
curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION=v1.37.3+k3s1 INSTALL_K3S_SKIP_START=true sh -s - server \
  --datastore-endpoint=https://127.0.0.1:2379 \
  --datastore-cafile="$PKI/ca.crt" --datastore-certfile="$PKI/client.crt" --datastore-keyfile="$PKI/client.key" \
  --kube-apiserver-arg="etcd-servers-overrides=/events#${SCRATCH},coordination.k8s.io/leases#${SCRATCH},/apiServerIPInfo#${SCRATCH},/apiServerPeerIPInfo#${SCRATCH}" \
  --disable=traefik --disable=servicelb --disable=metrics-server --disable=local-storage --disable=gateway-api-crd
```

The installer links a `kubectl` into `/usr/local/bin` when the host has none.
The service starts here, k3s writes its kubeconfig, and the node registers a moment after the API server answers.

```sh
sudo systemctl start --no-block k3s
kubeconfig_written() { sudo test -s /etc/rancher/k3s/k3s.yaml; }
waitfor 300 kubeconfig_written
sudo install -m 600 -o "$(id -u)" -g "$(id -g)" /etc/rancher/k3s/k3s.yaml k3s.kubeconfig
node_exists() { [ -n "$("${K[@]}" get nodes -o name)" ]; }
waitfor 300 node_exists
"${K[@]}" wait --for=condition=Ready node --all --timeout=180s
```

## A Deployment, rolled

```sh
"${K[@]}" create deployment web --image=registry.k8s.io/pause:3.10 --replicas=2
"${K[@]}" rollout status deployment/web --timeout=180s
"${K[@]}" set image deployment/web '*=registry.k8s.io/pause:3.9'
"${K[@]}" rollout status deployment/web --timeout=180s
"${K[@]}" rollout history deployment/web
```

## Where the state is

The journal's Kitva holds the cluster's objects and the scratch holds the four resources; each counts its keys.

```sh
curl -sf http://127.0.0.1:9090/metrics | grep -E '^kitva_(keys|revision) '
curl -sf http://127.0.0.1:9091/metrics | grep -E '^kitva_(keys|leases) '
```

## What the scratch saves

Run on 2026-12-10, before the recipe served TLS, with k3s v1.37.3+k3s1 in Docker on a Mac: two clusters side by side, each on a bucket of its own, the lock at the defaults, ten minutes at rest after the node had been Ready for two.

| | appends to the log a minute |
|---|---|
| without the scratch | 158 |
| with the scratch and the four overrides | 0.4 |

On 2026-12-10 on the arm64 runner in CI, with the scratch, the log took 1 append in three minutes before TLS and 2 with it ([run 48545700327](https://github.com/lodia-io/kitva/actions/runs/48545700327)).
Each append is a conditional `PUT` and each read of the lock a `GET`, and S3 Standard charged $5.40 and $0.43 a million of them in eu-central-1 on 2026-12-06 ([pricing](https://aws.amazon.com/s3/pricing/)).
So at rest the log costs about $37 a month without the scratch and $0.09 with it, and the reads of the lock $0.56 at the defaults and $0.06 at one every 20 s, which is computed from the counts of [the lock](#the-lock).

## The check

[`hack/recipes/k3s-check.sh`](../../hack/recipes/k3s-check.sh) runs from the repository's root on the cluster these blocks made, and each of its waits has a bound.
It checks that

- the node is Ready;
- a Deployment is created, rolled from `registry.k8s.io/pause:3.10` to `3.9` and has two revisions;
- the scratch holds keys and leases, and holds one key more after the check creates an Event, so that `/events` reaches it;
- the journal's Kitva and the scratch refuse a client without a certificate and a client whose certificate another CA signed, a throwaway one that the check makes, and serve one with the client certificate, on `127.0.0.1:2379` and `127.0.0.1:2381`, which the check tries with `sudo curl`;
- Kitva restarts in order with `docker restart k3s-kitva`, the log of the new start says it took a lock that was released, and the cluster answers and accepts a write after it;
- the journal's log took no more than 6 appends in the three minutes at rest; with the override of `/apiServerIPInfo` alone left out, it took 18 appends a minute (in Docker on a Mac on 2026-12-10, with TLS).

It prints the seconds, to a tenth, from the start of the restart to Kitva being the writer again, and to the cluster accepting a write; it tries every tenth of a second.
Then it leaves the cluster alone for three minutes and prints the requests the journal's Kitva sent the bucket in each minute, by call, from `kitva_bucket_seconds_count`.
At rest the `get` calls are the reads of the lock, and each `append` is a segment of the log.

## Remove it

k3s encrypts its bootstrap data in the datastore under the server token and asks that the token be kept with the datastore ([k3s](https://docs.k3s.io/cli/token)), so a new install over an earlier install's journal needs that token.
Remove the bucket's volume, the directory of the secret and the certificates, and the copy of the kubeconfig with k3s, and everything starts from nothing.

```sh skip
/usr/local/bin/k3s-uninstall.sh
docker rm -f -v k3s-kitva k3s-kitva-scratch k3s-bucket
docker volume rm k3s-bucket
sudo rm -rf /etc/kitva-k3s
rm -f k3s.kubeconfig
```

## What was not run

- AWS S3 as the bucket.
- The renewal of the client certificate and of the CA.
- The k3s installer asking `sudo` for a password.
- A Kitva killed rather than stopped: it was killed only in Docker on a Mac on 2026-12-10, with `docker restart -t 0`, where the check failed by design on `released=false`, and never in CI.
- A reboot of the host.
- amd64: CI runs this recipe on arm64.
