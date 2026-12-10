# A recipe is a document that CI runs every night, and the image is private on GHCR until the first release

Decided 2026-12-10.
Built; `docs/recipes/`, `hack/recipes/` and the workflows `image.yml`, `recipe-k3s.yml` and `recipe-vcluster.yml` hold it.

## Decision

- **A recipe is a document in `docs/recipes/` that CI runs as it stands.**
  `hack/recipes/run.sh` runs every block fenced ```` ```sh ```` at the start of a line, in order, as one script under `bash -euxo pipefail` from the repository's root; a block fenced ```` ```sh skip ```` is shown and not run.
  A script `hack/recipes/<name>-check.sh` then checks the cluster the document left, and prints what it measured.
  The blocks run alike in bash and zsh, name the kubeconfig in every `kubectl` and `helm` command, have `kind` write its kubeconfig to a file of the recipe's own, and wait with a bound.
- **Each recipe has a workflow of its own** that runs every night, on demand, and on a pull request that changes the recipe's document, its files, its check, `run.sh` or the workflow; never on Kitva's code, which `ci.yml` covers.
  The k3s recipe runs on an arm64 runner and the vCluster recipe on an amd64 one, so that each architecture runs a recipe every night.
- **The image** is built on one amd64 runner from binaries cross-compiled for amd64 and arm64, which the Dockerfile copies by `TARGETARCH`, and pushed to `ghcr.io/lodia-io/kitva`: `:main` and `:sha-<12 hex>` from `main`, `:pr-<number>` from a pull request that changes the `Dockerfile`, the `Makefile`, `go.mod`, `go.sum` or the workflow.
  The pushed image is then started on an amd64 and an arm64 runner, each of which must pull its own architecture and see `/readyz` pass.
  The package is private and linked to the repository; until the first release the recipes build `kitva:dev` with `make image`.
- **k3s on one host**: Kitva and a scratch run as containers on `127.0.0.1` in plain text, and k3s's API server sends `/events`, `coordination.k8s.io/leases`, `/apiServerIPInfo` and `/apiServerPeerIPInfo` to the scratch with `--etcd-servers-overrides`.
- **vCluster**: two Kitvas, a writer and a standby, behind a Service that selects the ready pod, as a Deployment with `strategy: Recreate` and no PodDisruptionBudget; TLS from certificates cert-manager makes; `/events`, `coordination.k8s.io/leases` and `/apiServerPeerIPInfo` to the scratch; vCluster's default distro, Kubernetes v1.36.6.

## Why

- **A document that CI does not run drifts from what works**, and a reader runs the document, not the test.
- **A recipe run on every pull request would no longer be nightly**, and would hold every change to Kitva's code behind a cluster's start; the gate for each pull request is `ci.yml`.
- **A standby opens port 2379 but serves gRPC only once it is the writer, and `/readyz` passes on the writer only** (`internal/server/node.go`, `cmd/kitva/main.go`).
  A client must reach the writer through a Service that selects ready pods; a list of endpoints would lead it to a standby whose handshake hangs.
  Vault, CloudNativePG and Patroni route to their leader by a label the leader sets on its own pod and keep their standbys ready; that needs a Kubernetes client and RBAC in Kitva, which it has not.
- **With one ready pod of two a rolling update never moves**: tried with the default strategy and `kubectl rollout restart`, the new pod stayed unready and both old pods ran on.
  A PodDisruptionBudget of `minAvailable: 1` refused the eviction of the writer.
  `Recreate` stops the writer in order, which releases the lock, and a new pod takes it after it has read the log.
- **What a quiet cluster writes** (Kubernetes v1.37.4): the lease endpoint reconciler keeps `/masterleases/` under `apiServerIPInfo`, the peer reconciler keeps `/peerserverleases/` under `apiServerPeerIPInfo` behind a gate that is on since 1.36, each every 10 s with an etcd lease, and both are routed by the overrides like any resource (`pkg/controlplane/instance.go`, `pkg/controlplane/apiserver/peer.go`).
  k3s keeps the lease reconciler; vCluster passes `--endpoint-reconciler-type=none`.
  An override changes only the servers, so the scratch takes the same TLS as the journal's Kitva.
- **vCluster's external etcd is always `https://`** (`pkg/k8s/k8s.go` at v0.38.0), so its recipe serves TLS; k3s passes an `http://` endpoint through kine unchanged (kine v0.17.8, `pkg/drivers/remote/remote.go`), and on one host TLS on loopback protects nothing the host does not hold.
- **vCluster 0.38.0 does not start on Kubernetes v1.37**: its controller manager is given `-cloud-node-lifecycle`, which 1.37 refuses ([vcluster#4286](https://github.com/loft-sh/vcluster/issues/4286)); v1.36.6 has no `EtcdRangeStream` and pages its lists.
- **The image**: kine copies a binary built for each architecture into its image the same way; Kitva's binary needs no cgo and its base image takes only a `COPY`, so nothing runs under emulation.
  GitHub makes a package first published from a workflow with `GITHUB_TOKEN` private and links it to the repository ("Working with the Container registry").

## Consequences

- **Measured in CI on 2026-12-10**: the k3s recipe took 4 minutes on arm64, the vCluster recipe 6.6 on amd64.
  GitHub Free gives a private repository's organization $12 of runner time a month, about 2,000 minutes on Linux x64; the two recipes take about 330 a month.
- **vCluster, on the amd64 runner**: the first write the virtual cluster acknowledged came 5.0 s after a stop in order began and 6.0 s after a kill; at rest for 180 s the writer sent 89 requests, all renewals, the standby 716, half reads of the lock and half reads of the log's next index, and the log took no append.
- **k3s, on the arm64 runner**: after a restart in order Kitva was the writer again and the cluster accepted a write within 3 s; at rest the journal took 1 append in 3 minutes and 30 renewals a minute.
- **What the scratch saves**, k3s v1.37.3+k3s1 in Docker on a Mac, two clusters side by side for ten minutes at rest: the log took 158 appends a minute without the scratch and 0.4 with it, about $37 and $0.09 a month at S3 Standard's price for a `PUT`, $5.40 a million in eu-central-1 on 2026-12-06; the renewals add 30 a minute, $7.00, at the defaults.
- `READY 1/2` is a Kitva Deployment's steady state and `kubectl rollout status` never ends; the vCluster recipe waits for `readyReplicas` of 1.
- A rollout stops the writer before a new pod has read the log, so it costs a start from the journal, where a takeover by the standby would not.
- A scratch that restarts loses what it holds; what that does to the control plane's leader elections is not measured ([leases](leases.md)).
- Every `:pr-<n>` and `:sha-<12 hex>` stays on GHCR; nothing removes them.
- Not run: kubeadm's external etcd, which follows; AWS S3 as the bucket; a node lost rather than a process killed; the k3s recipe on amd64 and the vCluster recipe on arm64 in CI.

## Code

- `docs/recipes/k3s.md`, `docs/recipes/vcluster.md` and `docs/recipes/vcluster/` — the recipes; `hack/recipes/run.sh` — runs a document; `hack/recipes/k3s-check.sh`, `hack/recipes/vcluster-check.sh` — the checks.
- `.github/workflows/recipe-k3s.yml`, `.github/workflows/recipe-vcluster.yml` — the nightly runs; `.github/workflows/image.yml`, `Dockerfile`, `Makefile` (`binaries`) — the image.
