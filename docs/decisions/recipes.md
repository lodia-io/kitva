# A recipe is a document that CI runs every night, and the image is private on GHCR until the first release

Decided 2026-12-10, changed 2026-12-13.
Built; `docs/recipes/`, `hack/recipes/` and the workflows `image.yml`, `nightly-recipe-k3s.yml` and `nightly-recipe-vcluster.yml` hold it.

## Decision

- **A recipe is a document in `docs/recipes/` that CI runs as it stands.**
  `hack/recipes/run.sh` runs every block fenced ```` ```sh ```` at the start of a line, in order, as one script under `bash -euxo pipefail` from the repository's root; a block fenced ```` ```sh skip ```` is shown and not run.
  A script `hack/recipes/<name>-check.sh` then checks the cluster the document left, fails on what the document claims and the cluster does not do, and prints what it measured.
  The blocks run alike in bash and zsh, name the kubeconfig in every `kubectl` and `helm` command, have `kind` write its kubeconfig to a file of the recipe's own, and wait with a bound.
- **Each recipe has a workflow of its own** that runs every night, on demand, and on a pull request that changes the recipe's document, its files, its check, `run.sh` or the workflow; never on Kitva's code, which `ci.yml` covers.
  The k3s recipe runs on an arm64 runner and the vCluster recipe on an amd64 one, so that each architecture runs a recipe every night.
- **The image** is built on one amd64 runner from binaries cross-compiled for amd64 and arm64, which the Dockerfile copies by `TARGETARCH`, and pushed to `ghcr.io/lodia-io/kitva`: `:main` and `:sha-<12 hex>` from `main`, `:pr-<number>` from a pull request that changes the `Dockerfile`, the `Makefile`, `go.mod`, `go.sum` or the workflow; one from a fork builds no image, since its token cannot push.
  The pushed image is then started on an amd64 and an arm64 runner, each of which must pull its own architecture and see `/readyz` pass.
  The package is private and linked to the repository; until the first release the recipes build `kitva:dev` with `make image`.
- **Every Kitva of a recipe serves TLS and asks for a client certificate.**
- **k3s on one host**: Kitva and a scratch run as containers on `127.0.0.1`, with a CA, a server certificate and a client certificate for k3s that openssl makes in a directory only root reads, and a stop timeout of 10 s.
  k3s keeps its admin kubeconfig at its default mode, readable by root only, and the recipe copies it to `k3s.kubeconfig`, mode 600, owned by the user who runs it.
  The bucket's secret is random and kept in that directory too; RustFS and Kitva read it from files there.
  k3s is installed without starting it and started with `systemctl start --no-block`, so that neither waits without a bound, and `--disable` takes `gateway-api-crd` beside traefik, servicelb, metrics-server and local-storage.
  k3s's API server sends `/events`, `coordination.k8s.io/leases`, `/apiServerIPInfo` and `/apiServerPeerIPInfo` to the scratch with `--etcd-servers-overrides`.
- **vCluster**: two Kitvas, a writer and a standby, behind a Service that selects the ready pod, as a Deployment with `strategy: Recreate` and no PodDisruptionBudget.
  Kitva, the scratch and the bucket run in a namespace of their own, `tenant-a-kitva`, apart from the namespace `tenant-a` that vCluster is installed in.
  cert-manager makes the certificates from a CA that a ClusterIssuer holds; `/events`, `coordination.k8s.io/leases` and `/apiServerPeerIPInfo` go to the scratch; the distro is vCluster's default, Kubernetes v1.36.6.

## Why

- **A document that CI does not run drifts from what works**, and a reader runs the document, not the test.
- **A recipe run on every pull request would no longer be nightly**, and would hold every change to Kitva's code behind a cluster's start; the gate for each pull request is `ci.yml`.
- **A check that only prints lets a recipe pass while its claim fails.**
  So each check fails on a lock that a new writer waited out instead of taking it released; on a client that Kitva serves without a certificate or with one another CA signed, or refuses with the recipe's own, tried on the journal's Kitva and on the scratch; on the scratch holding no keys or no leases, or not taking an Event the check makes; and on more than 6 appends to the log in three minutes at rest.
  The vCluster check reaches each Kitva by a port-forward to one ready pod of its Service, not through the Service's endpoints, and also fails on a write acknowledged before a takeover that does not read back after it, on a standby that did not take the lock within 10 s of a kill, on a writer that sent no `get` of the lock, on a standby that sent the bucket more than the log's growth explains, on more than one write of the lock at rest, and on a writer that changed or a Kitva that restarted during the count at rest.
  In Docker on a Mac, with the override of `/apiServerIPInfo` alone left out, the k3s log took 18 appends a minute; with `/events` alone left out the scratch still held keys and leases in both recipes, and each check failed only at the Event it makes.
- **Kitva authenticates a client only by its TLS certificate**, so a Kitva in plain text answers every process that reaches its port, with every key, Secrets among them.
  On one host that is every process of every user; so the k3s recipe serves TLS too, and keeps the bucket's secret where only root reads it, since a secret in the document would give every local user the log; kine v0.17.8 passes an `https://` endpoint and k3s's three datastore files through unchanged (`pkg/drivers/remote/remote.go`, `pkg/endpoint/endpoint.go`).
  vCluster's external etcd is always `https://` (`pkg/k8s/k8s.go` at v0.38.0).
- **A standby opens port 2379 but serves gRPC only once it is the writer, and `/readyz` passes on the writer only** (`internal/server/node.go`, `cmd/kitva/main.go`).
  A client must reach the writer through a Service that selects ready pods; a list of endpoints would lead it to a standby whose handshake hangs.
  Vault, CloudNativePG and Patroni route to their leader by a label the leader sets on its own pod and keep their standbys ready; that needs a Kubernetes client and RBAC in Kitva, which it has not.
- **With one ready pod of two a rolling update never moves**: the default `maxUnavailable` of 25 % of 2 pods rounds down to 0 and `maxSurge` up to 1, so the rollout adds a pod, which stays unready as a standby, and must keep both old ones.
  A PodDisruptionBudget of `minAvailable: 1` refuses the eviction of the writer, the only pod that is ready.
  Both were tried by hand on 2026-12-10, with no log kept.
  `Recreate` stops the writer in order, which releases the lock, and a new pod takes it after it has read the log.
- **vCluster syncs the pods of the virtual cluster into the host namespace it is installed in and keeps their labels** (`pkg/util/translate/single_namespace.go` at v0.38.0), and a Service selects the pods of its own namespace only.
  With Kitva's Services in `tenant-a`, a tenant's pod labelled `app: bucket` would join the bucket's Service and see the log; in a namespace of their own no synced pod can.
  This was read from the sources and not run.
- **A stop in order takes Kitva up to 7 s**: up to 2 s for its streams to end and up to 5 s to release the lock (`internal/server/node.go`, `internal/ledger/lock.go`).
  Docker Desktop 29.1.3 on a Mac gave a container 1 s, killed Kitva before the release, and the next start waited the lock out; a pod's grace period is 30 s by default.
- **What a quiet cluster writes** (Kubernetes v1.37.4): the lease endpoint reconciler keeps `/masterleases/` under `apiServerIPInfo`, the peer reconciler keeps `/peerserverleases/` under `apiServerPeerIPInfo` behind a gate that is on since 1.36, each every 10 s with an etcd lease, and both are routed by the overrides like any resource (`pkg/controlplane/instance.go`, `pkg/controlplane/apiserver/peer.go`).
  k3s keeps the lease reconciler; vCluster passes `--endpoint-reconciler-type=none`.
  An override changes only the servers, so the scratch takes the same TLS as the journal's Kitva.
- **vCluster 0.38.0 does not start on Kubernetes v1.37**: its controller manager is given `-cloud-node-lifecycle`, which 1.37 refuses ([vcluster#4286](https://github.com/loft-sh/vcluster/issues/4286)); v1.36.6 has no `EtcdRangeStream` and pages its lists.
- **The image**: kine copies a binary built for each architecture into its image the same way; Kitva's binary needs no cgo and its base image takes only a `COPY`, so nothing runs under emulation.
  GitHub makes a package first published from a workflow with `GITHUB_TOKEN` private and links it to the repository ("Working with the Container registry").

## Consequences

- **Measured in CI on 2026-12-10**: the k3s recipe took 4 minutes on arm64, the vCluster recipe 6.8 on amd64.
- **vCluster, on the amd64 runner**, three runs: after a stop in order the first write the virtual cluster acknowledged came 5.2 s, 6.1 s and 6.0 s after the delete of the writer's pod was sent, and the pod was gone after 3.5 s or 3.6 s; after a kill it came 8.3 s, 5.5 s and 6.4 s later, while the writer still renewed its lock by writing it.
  So a stop in order was not reliably sooner than a kill there, 5.2–6.1 s against 5.5–8.3 s, and its first write came 1.7–2.5 s after the old pod was gone.
- **vCluster, on an arm64 Mac** on 2026-12-13, two runs, with the standby asking the writer: the first write came 3.5 s and 3.7 s after a stop in order, and 8.2 s after a kill in both, where the standby took the lock 7.2 s and 6.6 s after the command for the kill was sent.
  At rest for 180 s the writer sent the bucket its 92 reads of the lock, and one write of it in the first run, and the standby nothing.
  With `-advertise` left out the check failed at rest, where the writer answered six challenges in the 180 s.
- **k3s, on the arm64 runner, with TLS**: after a restart in order Kitva was the writer again 2.6 s after the restart began, with the lock released, and the cluster accepted a write 2.8 s after it; at rest the log took 2 appends in three minutes.
  Before `gateway-api-crd` was disabled, k3s registered the Gateway API's resources 4 s after the restart, and the log took 41 appends in the first minute at rest.
- **What the scratch saves**, k3s v1.37.3+k3s1 in Docker on a Mac, two clusters side by side for ten minutes at rest, before the recipe served TLS: the log took 158 appends a minute without the scratch and 0.4 with it, about $37 and $0.09 a month at S3 Standard's price for a `PUT`, $5.40 a million in eu-central-1 on 2026-12-06; the reads of the lock add 30 a minute, $0.56 at $0.43 a million `GET`, at the defaults.
- `READY 1/2` is a Kitva Deployment's steady state; `kubectl rollout status` never reports it done, and after the progress deadline, 600 s by default, the Deployment's `Progressing` turns `False` with `ProgressDeadlineExceeded`, so it reads as a stalled rollout.
  The vCluster recipe waits for `readyReplicas` of 1.
- A rollout stops the writer before a new pod has read the log, so it costs a start from the journal, where a takeover by the standby would not.
- A scratch that restarts loses what it holds, its leases among them: the API server reuses a lease it granted for up to 60 s ([lease_manager.go](https://github.com/kubernetes/kubernetes/blob/v1.36.6/staging/src/k8s.io/apiserver/pkg/storage/etcd3/lease_manager.go)), and on a Mac on 2026-12-10 Events made within about 20 s after a scratch restarted failed with `etcdserver: requested lease not found`, and ones made more than 60 s after it succeeded.
  What a restart does to the control plane's leader elections is not measured ([leases](leases.md)).
- Every `:pr-<n>`, `:sha-<12 hex>` and earlier `:main` stays on GHCR, with its provenance; nothing removes them.
- Not run: kubeadm's external etcd, which follows; AWS S3 as the bucket, with its keys; a node lost rather than a process killed; a tenant's pod joining a Service of Kitva's; the renewal of a client certificate and of a CA; the k3s installer asking `sudo` for a password; the k3s recipe on amd64 and the vCluster recipe on arm64 in CI.

## Code

- `docs/recipes/k3s.md`, `docs/recipes/vcluster.md` and `docs/recipes/vcluster/` — the recipes; `hack/recipes/run.sh` — runs a document; `hack/recipes/k3s-check.sh`, `hack/recipes/vcluster-check.sh` — the checks.
- `.github/workflows/nightly-recipe-k3s.yml`, `.github/workflows/nightly-recipe-vcluster.yml` — the nightly runs; `.github/workflows/image.yml`, `Dockerfile`, `Makefile` (`binaries`) — the image.
