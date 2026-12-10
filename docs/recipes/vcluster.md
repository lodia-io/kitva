# Kitva under a vCluster

A virtual cluster of [vCluster](https://www.vcluster.com) keeps its state in the etcd API of a Kitva, and Kitva keeps it in a bucket.
Two Kitvas serve one tenant, a writer and a standby behind one Service, and a third, with `-memory`, takes the Events and the Leases that a quiet cluster writes most.

The workflow [`recipe-vcluster.yml`](../../.github/workflows/recipe-vcluster.yml) runs this document every night as it stands: `hack/recipes/run.sh` runs each `sh` block in order, as one script from the repository's root, and `hack/recipes/vcluster-check.sh` then measures what is below.
A block fenced as `sh skip` is shown and not run.
Run the blocks in one shell, since each uses what the one before it set.
They run alike in bash and zsh.
Every `kubectl`, `helm` and `kind` command names its kubeconfig file, so nothing reads or changes the current kube context.

It needs Docker, Go, `make`, `kind`, `kubectl`, `helm`, `openssl` and `python3`.
It ran with kind v0.33.0, kubectl v1.34.1 and Helm v4.2.4 on Docker Desktop (arm64) on 2026-12-10, and CI pins kind v0.33.0 and Helm v4.3.3.

## The host cluster

A kind cluster on Kubernetes v1.37.0, pinned by its digest, is the host that the tenant's control plane runs on.
`--kubeconfig` makes kind write the cluster's credentials to `vcluster.kubeconfig` instead of `~/.kube/config`.

```sh
kind create cluster --name kitva --image kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5 --kubeconfig vcluster.kubeconfig --wait 180s
KUBE=(kubectl --kubeconfig vcluster.kubeconfig)
TENANT=("${KUBE[@]}" --namespace tenant-a)
```

## The image

The image is private until the first release, so the recipe builds it and loads it into the node.
The manifests name `kitva:dev`.

```sh
make image
kind load docker-image kitva:dev --name kitva
```

## The certificates' issuer

cert-manager v1.21.3 makes every certificate below.
The second command waits until the cainjector has put its CA bundle into the webhook's configuration, which the webhook needs before it answers.

```sh
"${KUBE[@]}" apply -f https://github.com/cert-manager/cert-manager/releases/download/v1.21.3/cert-manager.yaml
"${KUBE[@]}" wait --for=condition=Available deployment --all --namespace cert-manager --timeout=180s
"${KUBE[@]}" wait --for=jsonpath='{.webhooks[0].clientConfig.caBundle}' validatingwebhookconfiguration/cert-manager-webhook --timeout=60s
```

## The tenant's namespace and its bucket

The tenant lives in the namespace `tenant-a`.
Its journal is the prefix `tenant-a/` of a bucket.
RustFS is the bucket here, for trying: it is pinned as the lab pins it, keeps its data in an `emptyDir`, and a Job makes the bucket `tenants` once RustFS can.
The access key is made here and kept in a Secret.

```sh
"${KUBE[@]}" create namespace tenant-a
"${TENANT[@]}" create secret generic bucket --from-literal=access-key=kitva --from-literal=secret-key="$(openssl rand -hex 16)"
"${TENANT[@]}" apply -f docs/recipes/vcluster/bucket.yaml
"${TENANT[@]}" wait --for=condition=Complete job/bucket-make --timeout=180s
```

A bucket on AWS S3 takes RustFS's place by a different `-journal` URL in `kitva.yaml` (see "Run it" in the README); that was not run here.

## The certificates

vCluster's external etcd is always reached over `https://`, and its API server needs the CA, a client certificate and its key as three files in the pod.
So Kitva serves TLS and refuses a client without a certificate that its CA signed.
One CA, made by cert-manager, signs a server certificate that both Kitvas share, and the one client certificate that vCluster's API server presents.
A Secret that cert-manager writes holds `ca.crt`, `tls.crt` and `tls.key`, which are the three files, and Kitva's `-trusted-ca-file`, `-cert-file` and `-key-file` read them from the Secret's mount.
The CA lasts ten years, since Kitva reads `-trusted-ca-file` once, at its start, and a new CA needs a restart ([serving Kubernetes](../decisions/serving-kubernetes.md)).
The other two certificates last cert-manager's default of 90 days and are renewed before they end; Kitva reads its pair again at every handshake, and a renewal inside the cluster was not run here.

```sh
"${TENANT[@]}" apply -f docs/recipes/vcluster/pki.yaml
"${TENANT[@]}" wait --for=condition=Ready certificate --all --timeout=120s
```

## Kitva and its scratch

`kitva.yaml` is a Deployment of two pods and a Service on port 2379.
`scratch.yaml` is a Deployment of one pod that runs `kitva run -memory`, which keeps nothing, and its own Service.

```sh
"${TENANT[@]}" apply -f docs/recipes/vcluster/kitva.yaml -f docs/recipes/vcluster/scratch.yaml
"${TENANT[@]}" wait --for=jsonpath='{.status.readyReplicas}'=1 deployment/kitva deployment/kitva-scratch --timeout=180s
"${TENANT[@]}" get deployment kitva kitva-scratch
```

### Why `READY` is 1/2

Only one of the two Kitvas writes: the one that holds the lock in the journal.
The other, the standby, opens port 2379 but does not serve etcd's API until it has taken the lock, and `/readyz` answers 200 on the writer only.
So the writer is the only ready pod, and the Service, which sends traffic only to ready pods, leads a client to it and never to the standby, where a handshake would hang.
`READY 1/2` is therefore the steady state, and `kubectl rollout status deployment/kitva` does not end: the Deployment is never available by its own count, and its condition `Available` stays `False`.
The block above waits for `readyReplicas` of 1 instead.

The readiness probe asks every second, so that a new writer is in the Service within a second of taking the lock.
The liveness probe uses `/livez`, which passes on a standby and on a start that is still opening the journal.

### Why `Recreate`, and no PodDisruptionBudget

A rolling update starts a new pod before it stops an old one, and that new pod is a standby that is not ready.
Tried on 2026-12-10 with the default strategy and `kubectl rollout restart`: 45 seconds later the new pod was still `0/1`, both old pods still ran, and the rollout had not moved.
With `Recreate` a rollout stops both old pods first, the writer in order, which releases the lock, and a new pod takes the lock at once after it has read the log.

A PodDisruptionBudget of `minAvailable: 1` was tried too: it allowed no disruption, and the eviction of the writer was refused with `TooManyRequests`, since the writer is the only pod that counts as available.
A drain of the writer's node would wait for that, so the recipe has none.

### What the scratch holds

A quiet cluster keeps writing Events, the Leases of its controllers and the API server's record of itself for its peers, `/apiServerPeerIPInfo`, every 10 s with an etcd lease.
vCluster's values route `/events`, `coordination.k8s.io/leases` and `/apiServerPeerIPInfo` to the scratch with `--etcd-servers-overrides`, and the scratch takes the same TLS files, so one CA and the one client certificate serve both.
vCluster runs its API server with `--endpoint-reconciler-type=none`, so `/apiServerIPInfo`, which the k3s recipe also routes, is not written here.
A scratch that restarts loses all three; what that does to the control plane's own leader elections is not measured ([leases](../decisions/leases.md)).

## vCluster

vCluster 0.38.0 is installed with Helm from `https://charts.loft.sh`, as the release `tenant-a`.
`values.yaml` sets the backing store to an external etcd at `kitva:2379` with the three files, mounts the client certificate's Secret at `/kitva-pki`, and passes the overrides to the API server.
The distro is vCluster's default, Kubernetes v1.36.6.

```sh
helm --kubeconfig vcluster.kubeconfig upgrade --install tenant-a vcluster --repo https://charts.loft.sh --version 0.38.0 --namespace tenant-a --values docs/recipes/vcluster/values.yaml --wait --timeout 5m
```

The recipe uses Helm and `kubectl port-forward` and not the `vcluster` command, so that every command names its kubeconfig.
With an external etcd the chart deploys a Deployment, not a StatefulSet, and no volume.

Kubernetes v1.37 has the gate `EtcdRangeStream` and streams its lists; v1.36.6 does not have it, and pages them.
v1.37.3 was tried too, as `controlPlane.distro.k8s.version`: vCluster 0.38.0 starts its controller manager with `-cloud-node-lifecycle` in `--controllers`, which that controller manager refuses (`"cloud-node-lifecycle" is not in the list of known controllers`), and the pod went into `CrashLoopBackOff` ([vcluster#4286](https://github.com/loft-sh/vcluster/issues/4286)).

## The virtual cluster

vCluster writes the virtual cluster's kubeconfig into the Secret `vc-tenant-a`, and its server is `https://localhost:8443`, which `kubectl port-forward` serves.

```sh
"${TENANT[@]}" wait --for=create secret/vc-tenant-a --timeout=120s
"${TENANT[@]}" get secret vc-tenant-a -o go-template='{{index .data "config" | base64decode}}' > tenant-a.kubeconfig
VIRTUAL=(kubectl --kubeconfig tenant-a.kubeconfig)
"${TENANT[@]}" port-forward svc/tenant-a 8443:443 >/dev/null &
FORWARD=$!
for i in $(seq 60); do "${VIRTUAL[@]}" get --raw /readyz >/dev/null 2>&1 && break; sleep 1; done
"${VIRTUAL[@]}" get --raw /readyz
"${VIRTUAL[@]}" create configmap hello --from-literal=where=kitva
"${VIRTUAL[@]}" get configmap hello -o jsonpath='{.data.where}'
kill "$FORWARD"
```

That ConfigMap is in Kitva's log, and the bucket holds the log.

## What a stop and a kill cost

`hack/recipes/vcluster-check.sh` forwards the port again and measures, each time as the seconds to the first write that the virtual cluster acknowledges:

- a stop in order, by deleting the writer's pod, which sends it SIGTERM: Kitva writes the lock as released, and the standby takes it at once;
- a kill, by `crictl stop --timeout 0` in the kind node, which is SIGKILL: the standby takes the lock once it has seen the same renewal for the lock's whole validity, 6 s at the defaults ([the lock](../decisions/the-lock.md)).

Then it leaves the cluster at rest and reads each Kitva's `/metrics` before and after three minutes: `kitva_bucket_seconds_count` by call is the number of requests it sent the bucket.
The writer renews the lock every 2 s, one `replace` each.
A standby reads the lock every twelfth of the lock's validity, 0.5 s at the defaults, and reads the log's next index as often, so that it is at the log's end when the lock runs out.

Run on 2026-12-10 on Docker Desktop (arm64) with kind v0.33.0: after a stop in order the first write came 3.6 s after the stop began, and the pod was gone after 2.5 s.
After a kill it came 8.2 s later.
In 180 s at rest the writer sent 89 requests, all `replace`, which are the renewals, and the standby sent 714, 357 `get` of the lock and 357 `read` of the log's next index.
The log took no `append`.
At S3 Standard's prices in eu-central-1 on 2026-12-06, $5.40 a million `PUT` and $0.43 a million `GET` ([pricing](https://aws.amazon.com/s3/pricing/)), the writer's renewals cost about $7.00 a month and the standby's reads about $4.40.
In CI on 2026-12-10, on amd64, the first write came 5.0 s after a stop in order and 6.0 s after a kill, and the requests at rest differed by at most one per call.

The workflow runs the check after this document, and it is run by hand as follows.

```sh skip
hack/recipes/vcluster-check.sh
```

## Clean up

```sh skip
kind delete cluster --name kitva --kubeconfig vcluster.kubeconfig
rm -f vcluster.kubeconfig tenant-a.kubeconfig
```
