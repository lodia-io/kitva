# Leases are records of the log whose expiry is kept in memory, and an instance with `-memory` keeps Leases and Events apart

Decided 2026-12-07, changed 2026-12-17 and 2026-12-18.
Built; `internal/server/lease.go` and `internal/mvcc` hold it, and `kitva run -memory` the scratch.

## Decision

- **A grant and a revocation are records of the log.**
  A lease's expiry deletes its keys in one revision, as a transaction of the log with its events, in the order etcd sorts them.
- **A grant's TTL is bounded as etcd's lessor bounds it** (`server/lease/lessor.go` of etcd v3.7.5): one above 9,000,000,000 s is refused with etcd's "too large lease TTL", and one below 2 s, etcd's least at its default election timeout, is raised to 2 s, which the grant answers and the log keeps.
- **When a lease ends is kept in memory only**, as in etcd.
  A start gives every lease its full time again, since nobody kept time between the writer before it and this one, so a lease may end late but never early.
- **A lease's end is judged when its revoke is evaluated**, not when the revoke is put into a batch: a lease renewed while its batch waits for a segment before it lives on ([the log and the revision](the-log-and-the-revision.md)).
- **A lease that lives weighs 256 bytes against the quota**, and a grant is refused once it would pass the quota and a sixteenth; a keepalive and a revoke never are ([watch and compaction](watch-and-compaction.md)).
- **`kitva run -memory` is a scratch**: the same binary with no journal, no lock and an empty state at every start.
  It holds what `kube-apiserver` writes in volume and can lose: with `--etcd-servers-overrides=/events#<scratch>,coordination.k8s.io/leases#<scratch>`, a cluster's Events and Leases stay out of the log.

## Why

- **`kube-apiserver` only grants leases**, one lease shared by many objects with a similar TTL, never `LeaseKeepAlive` and never `LeaseRevoke` ([lease_manager.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apiserver/pkg/storage/etcd3/lease_manager.go)), and only for objects with a TTL: Events, and the API server's records of itself, which the lease endpoint reconciler ([lease.go](https://github.com/kubernetes/kubernetes/blob/v1.37.4/pkg/controlplane/reconcilers/lease.go)) and the peer reconciler ([peer_endpoint_lease.go](https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/reconcilers/peer_endpoint_lease.go)) write every 10 s.
- **Events and `coordination.k8s.io` Leases are most of an idle cluster's writes.**
  In the lab a cluster at rest wrote about 6 revisions a minute with its Leases and Events in a scratch and about 78 with them in the log.
- **etcd guarantees** that a key attached to a lease is deleted when the lease ends and that a lease never ends early ([API guarantees](https://github.com/etcd-io/website/blob/main/content/en/docs/v3.6/learning/api_guarantees.md)); a start that gives every lease its full time again keeps the second.

## Consequences

- A scratch that restarts loses its Leases and Events.
  An Event written under a lease the API server granted before the restart then fails with `requested lease not found`, for up to the 60 s the API server reuses a lease ([lease_manager.go](https://github.com/kubernetes/kubernetes/blob/v1.36.6/staging/src/k8s.io/apiserver/pkg/storage/etcd3/lease_manager.go)), and client-go does not send again an Event the server rejected ([event.go](https://github.com/kubernetes/kubernetes/blob/v1.36.6/staging/src/k8s.io/client-go/tools/record/event.go)), so the Events that client-go's recorders send in that minute are lost ([recipes](recipes.md)).
  What a restart does to a cluster's own leader elections is not measured.
- A lease granted before a start may live longer than its TTL says by the whole TTL again and by the time in which nobody served.

## Code

- `internal/server/lease.go` — the lease calls; `internal/mvcc/mvcc.go` — `GrantLease`, `RevokeLease`, `DropLease`; `cmd/kitva/main.go` — `-memory`.
- `internal/server/server_test.go` — `TestALeaseTakesItsKeysWithIt`; `internal/server/differential_test.go` — leases among the random operations, and `TestALeaseIsGrantedAsEtcdGrantsIt`; `internal/server/segments_test.go` — `TestALeaseRenewedWhileTheSegmentBeforeItsRevokeIsSentKeepsItsKeys`; `internal/server/quota_test.go` — `TestAGrantIsRefusedASixteenthPastTheQuotaAndAKeepaliveAndARevokeAreTakenThere`.
