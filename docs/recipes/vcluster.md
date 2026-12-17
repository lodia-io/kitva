# Kitva under a vCluster

A virtual cluster of [vCluster](https://www.vcluster.com) keeps its state in the etcd API of a Kitva, and Kitva keeps it in a bucket.
Two Kitvas serve one tenant, a writer and a standby behind one Service, and a third, with `-memory`, takes the Events and the Leases that a quiet cluster writes most.

The workflow [`nightly-recipe-vcluster.yml`](../../.github/workflows/nightly-recipe-vcluster.yml) runs this document every night as it stands: `hack/recipes/run.sh` runs each `sh` block in order, as one script from the repository's root, and `hack/recipes/vcluster-check.sh` then measures what is below.
A block fenced as `sh skip` is shown and not run.
Run the blocks in one shell, since each uses what the one before it set.
They run alike in bash and zsh.
Every `kubectl` and `helm` command names a kubeconfig file of the recipe's own: `vcluster.kubeconfig` for the host cluster, which `kind` writes, and `tenant-a.kubeconfig` for the virtual cluster.
`kind load` names the cluster and has no kubeconfig flag.
So nothing reads or changes the current kube context.

It needs Docker, Go, `make`, `kind`, `kubectl`, `helm`, `openssl` and `python3`.
It ran with kind v0.33.0, kubectl v1.34.1 and Helm v4.2.4 on Docker Desktop (arm64) on 2026-12-10, and CI pins kind v0.33.0 and Helm v4.3.3.

## The host cluster

A kind cluster on Kubernetes v1.37.0, pinned by its digest, is the host that the tenant's control plane runs on.
`--kubeconfig` makes kind write the cluster's credentials to `vcluster.kubeconfig` instead of `~/.kube/config`.

```sh
kind create cluster --name kitva --image kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5 --kubeconfig vcluster.kubeconfig --wait 180s
KUBE=(kubectl --kubeconfig vcluster.kubeconfig)
TENANT=("${KUBE[@]}" --namespace tenant-a)
KITVA=("${KUBE[@]}" --namespace tenant-a-kitva)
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

## The namespaces and the bucket

The tenant's control plane runs in the namespace `tenant-a`, and Kitva, its scratch and the bucket run in the namespace `tenant-a-kitva`.
The tenant's journal is the prefix `tenant-a/` of a bucket.
RustFS is the bucket here, for trying: it is pinned as the lab pins it, keeps its data in an `emptyDir`, and a Job makes the bucket `tenants` once RustFS can.
The access key is made here and kept in a Secret.

```sh
"${KUBE[@]}" create namespace tenant-a
"${KUBE[@]}" create namespace tenant-a-kitva
"${KITVA[@]}" create secret generic bucket --from-literal=access-key=kitva --from-literal=secret-key="$(openssl rand -hex 16)"
"${KUBE[@]}" apply -f docs/recipes/vcluster/bucket.yaml
"${KITVA[@]}" wait --for=condition=Complete job/bucket-make --timeout=180s
```

A bucket on AWS S3 takes RustFS's place by a different `-journal` URL in `kitva.yaml` (see "Run it" in the README), and by the Secret `bucket` holding the keys of an AWS identity that may write the prefix, which `kitva.yaml` passes to the pods as `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.
That was not run here.

### Why the namespaces are apart

vCluster syncs the pods of the virtual cluster into the host namespace it is installed in, `tenant-a`, and keeps their labels:
`release` and its own three marker labels are rewritten ([`LabelsToTranslate`](https://github.com/loft-sh/vcluster/blob/v0.38.0/pkg/util/translate/single_namespace.go#L138-L148)), every pod goes to the one namespace ([`HostNamespace`](https://github.com/loft-sh/vcluster/blob/v0.38.0/pkg/util/translate/single_namespace.go#L150-L156)), and every other label is copied as it is ([`HostLabelsMap`](https://github.com/loft-sh/vcluster/blob/v0.38.0/pkg/util/translate/labels.go#L43-L55), used for a pod by [`HostMetadata`](https://github.com/loft-sh/vcluster/blob/v0.38.0/pkg/controllers/resources/pods/translate/translator.go#L216)).
A Service takes the pods of its own namespace that match its selector ([`endpointslice_controller.go:407`](https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/controller/endpointslice/endpointslice_controller.go#L407)).
So with the Services `kitva`, `kitva-scratch` and `bucket` in `tenant-a`, whose selectors hold only `app`, a pod that the tenant made in its virtual cluster with `app: bucket` and a container port named `s3` would join the Service `bucket`, and a share of the requests that Kitva sends the bucket, the log among them, would go to it.
vCluster keeps its own Service apart with a selector on `release` ([`chart/templates/service.yaml:47-51`](https://github.com/loft-sh/vcluster/blob/v0.38.0/chart/templates/service.yaml#L47-L51)), a label that a synced pod does not carry as it was.
A Service never selects across namespaces, so in `tenant-a-kitva` no pod that vCluster syncs can match these Services.
This was read from the sources and not run.

## The certificates

vCluster's external etcd is always reached over `https://`, and its API server needs the CA, a client certificate and its key as three files in the pod.
So Kitva serves TLS and refuses a client without a certificate that its CA signed.
One CA, made by cert-manager, signs a server certificate that both Kitvas share, and the one client certificate that vCluster's API server presents.
The CA's Secret is in the namespace `cert-manager`, where a ClusterIssuer looks for it ([the cluster resource namespace](https://cert-manager.io/docs/configuration/#cluster-resource-namespace)).
The server certificate is in `tenant-a-kitva` and names the Services as the API server dials them, `kitva.tenant-a-kitva.svc` and `kitva-scratch.tenant-a-kitva.svc`.
The client certificate is in `tenant-a`, where vCluster mounts it.
A Secret that cert-manager writes holds `ca.crt`, `tls.crt` and `tls.key`, which are the three files, and Kitva's `-trusted-ca-file`, `-cert-file` and `-key-file` read them from the Secret's mount.
The CA lasts ten years, since Kitva reads `-trusted-ca-file` once, at its start, and a new CA needs a restart ([serving Kubernetes](../decisions/serving-kubernetes.md)).
The other two certificates last cert-manager's default of 90 days and are renewed before they end; Kitva reads its pair again at every handshake, and a renewal inside the cluster was not run here.

```sh
"${KUBE[@]}" apply -f docs/recipes/vcluster/pki.yaml
"${KUBE[@]}" wait --for=condition=Ready certificate --all --all-namespaces --timeout=120s
```

## Kitva and its scratch

`kitva.yaml` is a Deployment of two pods and a Service on port 2379.
`scratch.yaml` is a Deployment of one pod that runs `kitva run -memory`, which keeps nothing, and its own Service.

```sh
"${KUBE[@]}" apply -f docs/recipes/vcluster/kitva.yaml -f docs/recipes/vcluster/scratch.yaml
"${KITVA[@]}" wait --for=jsonpath='{.status.readyReplicas}'=1 deployment/kitva deployment/kitva-scratch --timeout=180s
"${KITVA[@]}" get deployment kitva kitva-scratch
```

### Why `READY` is 1/2

Only one of the two Kitvas writes: the one that holds the lock in the journal.
The other, the standby, opens port 2379 but does not serve etcd's API until it has taken the lock, and `/readyz` answers 200 on the writer only.
So the writer is the only ready pod, and the Service, which sends traffic only to ready pods, leads a client to it and never to the standby, where a handshake would hang.
`READY 1/2` is therefore the steady state, and the Deployment is never complete by its own count: `kubectl rollout status deployment/kitva` never reports it done, and its condition `Available` stays `False`.
After the Deployment's progress deadline, 600 s by default and left as it is here, its condition `Progressing` turns `False` with the reason `ProgressDeadlineExceeded`, so the steady state reads as a stalled rollout ([Failed Deployment](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/#failed-deployment)).
`kubectl rollout status` then ends with `error: deployment "kitva" exceeded its progress deadline` and a non-zero exit.
On Docker Desktop on an arm64 Mac, 2026-12-10, the condition turned `False` 601 s after its last update, which came during the check, and `rollout status` printed that error.
The block above waits for `readyReplicas` of 1 instead.

### How the standby watches the writer

Each Kitva takes its own pod's address from the downward API and tells it to the other with `-advertise=$(POD_IP):9090`.
The standby asks the writer there twice a second whether it lives, so it sends the bucket nothing while nothing is written, and misses a dead writer within a second.
A NetworkPolicy that keeps the two pods from each other's port 9090 takes that away: the standby then challenges the writer in the lock, every 30 s in the end, and takes over up to 38 s after a kill ([the lock](../decisions/the-lock.md)).
On a pod network of IPv6 addresses alone the flag is `-advertise=[$(POD_IP)]:9090`.

### The probes

The readiness probe asks every second, so that a new writer is in the Service within a second of taking the lock.
The liveness probe uses `/livez`, which passes on a standby and on a start that is still opening the journal.

### Why `Recreate`, and no PodDisruptionBudget

A rolling update starts a new pod before it stops an old one, and that new pod is a standby that is not ready.
The default `maxUnavailable` of 25 % of 2 pods rounds down to 0, and the default `maxSurge` of 25 % rounds up to 1 ([Max Unavailable](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/#max-unavailable), [Max Surge](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/#max-surge)).
So the rollout adds one pod and keeps both old ones, since it must keep 2 pods available at all times and only the writer is.
Tried by hand on 2026-12-10, with no log kept: with the default strategy and `kubectl rollout restart` the new pod stayed `0/1`, both old pods ran on, and the rollout did not move.
With `Recreate` a rollout stops both old pods first, the writer in order, which releases the lock, and a new pod takes the lock at once after it has read the log.

A PodDisruptionBudget of `minAvailable: 1` would refuse the eviction of the writer.
An eviction is allowed only if it leaves `minAvailable` healthy pods behind, a pod is healthy when its `Ready` condition is true ([Healthiness of a Pod](https://kubernetes.io/docs/tasks/run-application/configure-pdb/#healthiness-of-a-pod)), and the writer is the only ready pod.
The refusal is a `429 Too Many Requests` ([API-initiated eviction](https://kubernetes.io/docs/concepts/scheduling-eviction/api-eviction/#how-api-initiated-eviction-works)); tried by hand on 2026-12-10, with no log kept, it came back as `TooManyRequests`.
A drain of the writer's node would wait for that, so the recipe has none.

### What the scratch holds

A quiet cluster keeps writing Events, the Leases of its controllers and the API server's record of itself for its peers, `/apiServerPeerIPInfo`, every 10 s with an etcd lease.
vCluster's values route `/events`, `coordination.k8s.io/leases` and `/apiServerPeerIPInfo` to the scratch with `--etcd-servers-overrides`, and the scratch takes the same TLS files, so one CA and the one client certificate serve both.
vCluster runs its API server with `--endpoint-reconciler-type=none`, so `/apiServerIPInfo`, which the k3s recipe also routes, is not written here.
A scratch that restarts loses all three; what that does to the control plane's own leader elections is not measured ([leases](../decisions/leases.md)).

## vCluster

vCluster 0.38.0 is installed with Helm from `https://charts.loft.sh`, as the release `tenant-a`.
`values.yaml` sets the backing store to an external etcd at `kitva.tenant-a-kitva.svc:2379` with the three files, mounts the client certificate's Secret at `/kitva-pki`, and passes the overrides to the API server.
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
The file holds the virtual cluster's credentials, and `kubectl port-forward` listens on the host's loopback addresses ([`--address`](https://github.com/kubernetes/kubectl/blob/v0.34.1/pkg/cmd/portforward/portforward.go#L118)), which every user of the host reaches, so the file is written under `umask 077`, as kind writes `vcluster.kubeconfig` with mode 600 ([`write.go:40`](https://github.com/kubernetes-sigs/kind/blob/v0.33.0/pkg/cluster/internal/kubeconfig/internal/kubeconfig/write.go#L40)).

```sh
"${TENANT[@]}" wait --for=create secret/vc-tenant-a --timeout=120s
(umask 077 && "${TENANT[@]}" get secret vc-tenant-a -o go-template='{{index .data "config" | base64decode}}' > tenant-a.kubeconfig)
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

`hack/recipes/vcluster-check.sh` forwards the port again.
It fails unless Kitva and its scratch each serve a client that presents the client certificate and refuse with a TLS alert a client that presents none and one that presents a self-signed certificate that the check makes, which the recipe's CA did not sign.
A connection that ends during the handshake without an alert is neither a refusal nor a service, and fails the check.
The check dials `kitva.tenant-a-kitva.svc` and `kitva-scratch.tenant-a-kitva.svc` through `kubectl port-forward svc/kitva` and `svc/kitva-scratch`, with the CA and the client pair that it reads from the Secret `kitva-client`.
For a Service `kubectl port-forward` takes the pods that its selector names, ranks them with the ready ones first ([`attachablepodforobject.go`](https://github.com/kubernetes/kubectl/blob/v0.34.1/pkg/polymorphichelpers/attachablepodforobject.go#L51-L52), [`ActivePods`](https://github.com/kubernetes/kubectl/blob/v0.34.1/pkg/util/podutils/podutils.go#L133-L147)) and forwards to the first one, so the probe reaches one ready pod, which is the writer, and does not go through the Service's endpoints.
It fails unless the scratch holds keys and leases, which it reads from the scratch's `/metrics`, and unless its keys grow within 10 s of an Event that the check makes through the virtual cluster, which is what tells a scratch that `/events` does not reach apart.
On Docker Desktop on an arm64 Mac, 2026-12-10, with `/events` left out of `values.yaml`, the scratch still held 15 keys and 3 leases, and the check failed at the Event.
Then it measures, each time as the seconds to the first write that the virtual cluster acknowledges:

- a stop in order, by deleting the writer's pod, which sends it SIGTERM: Kitva stops being ready, waits up to 2 s for its connections to drain, and then writes the lock as released ([`Serve`](../../internal/server/node.go)), and the standby takes the released lock within half a second;
- a kill, by `crictl stop --timeout 0` in the kind node, which is SIGKILL: the standby misses the writer's next answer and challenges the lock at once, and takes it once the challenge has stood unanswered for the lock's whole validity, 6 s at the defaults, so 6 to 7 s after the kill ([the lock](../decisions/the-lock.md)).
  The kubelet starts the killed container again in the same pod meanwhile, and that Kitva waits longer, since it finds that another waits for the lock.

For the stop the check sends the delete without waiting for the pod and waits until the old writer's `kitva_writer` is no longer 1 or its pod is gone, since a writer that is deleted goes on serving until its container has the signal.
Then it writes in a loop and times the first acknowledged write from the moment the delete was sent, and the pod's disappearance apart from it.
It fails unless the new writer's log says that it took a lock that was released, so that a standby which waited the lock out is not taken for a hand-over.
It kills the new writer 5 s after the hand-over at the soonest, since the standby has asked that one by then.
After the kill it fails unless the standby took the lock, and not the container started again, within 10 s of the kill by the time in its log.
Before the stop and before the kill it writes a ConfigMap with a value of its own, and after each takeover it reads the ConfigMaps back and fails if one is missing or wrong.

Then it leaves the cluster at rest and reads each Kitva's `/metrics` before and after three minutes: `kitva_journal_seconds_count` by call is the number of requests it sent the bucket.
It fails if the writer is another pod after the rest, if a container of either Kitva restarted during it, which resets its counts, if a count went down, if the writer sent no `get`, its log took more than 6 `append` or it sent more than one `replace`, or if the standby sent anything that the log's growth does not explain.
The writer reads the lock every 2 s, one `get` each, and has no reason to write it.
The standby sends nothing, but for up to four calls when the writer appends: it reads the new segment and the lock.
One answer of the writer that comes later than half a second, as on a busy node, makes one challenge; the check allows one, and 25 calls for it.

On Docker Desktop on an arm64 Mac, with kind v0.33.0, on 2026-12-13, the check ran twice.
After a stop in order the first write came 3.5 s and 3.7 s after the delete was sent, and the pod was gone after 3.2 s and 2.5 s.
The standby took the lock 7.2 s and 6.6 s after the check had sent the command that kills the writer, which takes a part of that itself, and the first write came 8.2 s after the kill both times.
In 180 s at rest, and the few seconds between the counts, the writer sent 92 `get` each time, and one `replace` the first time; the standby sent nothing.
At S3 Standard's price in eu-central-1 on 2026-12-06, $0.43 a million `GET` ([pricing](https://aws.amazon.com/s3/pricing/)), that costs about $0.56 a month of 30 days for the writer and nothing for the standby.
A standby that cannot ask the writer costs about $1.80 a month at rest, and the answers to it $0.46 more for the writer.

The runs in CI below were made while the writer kept its lock by writing it every 2 s and a standby took it 6 s after the last of those writes.
In CI on 2026-12-10, on amd64, in the three runs of [48535197761](https://github.com/lodia-io/kitva/actions/runs/48535197761), [48536737976](https://github.com/lodia-io/kitva/actions/runs/48536737976) and [48545700475](https://github.com/lodia-io/kitva/actions/runs/48545700475): after a stop in order the first write came 5.2 s, 6.1 s and 6.0 s after the delete was sent, while the pod was gone after 3.5 s or 3.6 s; after a kill it came 8.3 s, 5.5 s and 6.4 s later.
So on the runner a stop in order was not reliably sooner than a kill: its first write came after 5.2 to 6.1 s and the kill's after 5.5 to 8.3 s.
The first write after a stop came 1.7 to 2.5 s after the old pod was gone, and where that time goes is not measured.

The workflow runs the check after this document, and it is run by hand as follows.

```sh skip
hack/recipes/vcluster-check.sh
```

## Clean up

```sh skip
kind delete cluster --name kitva --kubeconfig vcluster.kubeconfig
rm -f vcluster.kubeconfig tenant-a.kubeconfig
```
