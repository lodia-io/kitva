# Kitva serves `kube-apiserver` and k3s as etcd does: TLS from files, `RangeStream`, `/metrics`, `/livez`

Decided 2026-12-10, changed 2026-12-18.
Built; `cmd/kitva/main.go`, `cmd/kitva/metrics.go`, `internal/server/kv.go` and `internal/server/node.go` hold it, and the tests under Code check it.

## Decision

- **Of etcd's API, Kitva serves** `KV`, `RangeStream` among it, `Watch` and `Lease`, `Status`, `Alarm` and `Defragment` of `Maintenance`, and `MemberList` of `Cluster`.
  The rest of `Maintenance` and `Cluster` answers `Unimplemented`, and `Auth` is not served.
- **TLS for clients takes etcd's flags with etcd's meaning**: `-cert-file`, `-key-file`, `-trusted-ca-file`, `-client-cert-auth`.
  Clients must present a certificate once `-trusted-ca-file` is given or `-client-cert-auth` is set; the CA file is read once, at the start, by etcd's own `tlsutil.NewCertPool`, so every PEM block in it must parse.
  `-client-cert-auth` without `-trusted-ca-file` verifies clients against the system's roots, as etcd's does.
  The certificate and key are read at the start, so a bad file stops it, and again at every handshake through `GetCertificate`, with `Certificates` left empty so that a client sending no server name still gets the fresh pair; a handshake whose files cannot be read fails and is logged at warning.
  Where Kitva differs: `-listen` takes no scheme, so TLS is on whenever `-cert-file` and `-key-file` are both given, where etcd turns it on by an `https://` client URL and serves an `http://` one in plain text, ignoring the TLS flags; one of the two files without the other, or `-trusted-ca-file` or `-client-cert-auth` without both, stops the start, as etcd's does under `https://`.
  A `-trusted-ca-file` with no certificate in it stops the start too, where etcd starts and then refuses every client.
- **`RangeStream` answers from one read.**
  `serving()`, then under the state's read lock the revision's check and the same walk as `Range`, the header taken there; the lock is released, and the answer is sent in chunks that end where the next key would take a chunk past 1.5 MiB, etcd's default request size, the last one carrying the header, `more` and `count`.
  Where Kitva differs: etcd reads each chunk afresh at the pinned revision, so a compaction during a stream ends it with "compacted"; Kitva's chunks come from one read that nothing cuts short.
  Kitva also refuses sort order none with a target other than the key, which etcd answers sorted by that target and, past its first chunk, wrongly.
- **`/metrics` comes from a registry of the process's own** through `client_golang`: the Go and process collectors, gRPC counters registered as etcd registers them by default (no handling-time histogram), the node's gauges read at each scrape, and the journal's requests and their times as `kitva_journal_seconds`.
- **`/livez` passes once the state's read lock can be taken** before the request's context ends, and answers 503 when it cannot; it passes on a standby and while the journal is still opening too, and `/readyz` passes on the writer only.
  Both stay on the admin port in plain HTTP, as kubeadm probes etcd's metrics port.
  A start whose admin port cannot be bound ends with that error, as etcd's does.

## Why

- **etcd's flags are what operators and k3s already write.**
  etcd v3.7.0 requires client certificates on either flag and reads the server's pair at every handshake ([`client/pkg/transport/listener.go`](https://github.com/etcd-io/etcd/blob/v3.7.0/client/pkg/transport/listener.go)); k3s passes `--datastore-cafile`, `--datastore-certfile` and `--datastore-keyfile` to its API server as `--etcd-cafile`, `--etcd-certfile` and `--etcd-keyfile` for an `https://` endpoint, which kine passes through without a backend ([`pkg/drivers/remote/remote.go`](https://github.com/k3s-io/kine/blob/v0.17.8/pkg/drivers/remote/remote.go)).
- **`kube-apiserver` 1.37 streams its lists.**
  The gate `EtcdRangeStream` is beta and on; a first answer `Unimplemented` marks the feature unsupported for ten minutes and falls back to pages ([`etcd3/store.go`](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go), `feature/feature_support_checker.go`), and a stream that ends with no header is an error, so an empty range still sends one chunk.
- **One read is sound in Kitva** because a stored `KeyValue` is never changed after it is written: `mvcc.write` appends and `Compact` copies the slice, which is also why `Range` already lets gRPC marshal its answer after the lock is released.
- **A stream is lighter than pages.**
  In the lab, 5,000 ConfigMaps of 10 KiB listed with the gate off and on took the same time, and Kitva's peak resident memory was 177 to 188 MiB with pages against 136 to 144 MiB streamed.
- **kubeadm probes etcd's liveness on `/livez` and its readiness and start on `/readyz`** ([`phases/etcd/local.go`](https://github.com/kubernetes/kubernetes/blob/v1.37.0/cmd/kubeadm/app/phases/etcd/local.go)); etcd's `/livez` is a serializable read, which needs no leader, and its `/readyz` a linearizable one ([`etcdhttp/health.go`](https://github.com/etcd-io/etcd/blob/v3.7.0/server/etcdserver/api/etcdhttp/health.go)).
  Neither `kube-apiserver` nor k3s reads an etcd endpoint over HTTP.

## Consequences

- The CA file is not read again: a new CA needs a restart, as in etcd.
- A rotation that replaces the two files one after the other can fail the handshakes between the two writes; a client retries.
  In the lab on Docker Desktop the first handshake after the pair was replaced by renames failed in four of the six rotations recorded during pass 3's verification, the certificate file briefly absent inside the container, as Docker Desktop's bind mount shows a file replaced by a rename.
- A slow reader of a stream holds the answer's keys alive until it has read them, as a slow reader of `Range` does.
- No flags choose TLS versions or ciphers; TLS 1.2 is the oldest served.

## Code

- `cmd/kitva/main.go` — the flags, `serverTLS`, `loadPair`, the admin mux; `cmd/kitva/metrics.go` — the registry and the node's collector; `internal/journals/counted.go` — the journal's requests.
- `internal/server/kv.go` — `RangeStream`; `internal/server/node.go` — the TLS credentials, the gRPC interceptors and `Livez`.
- `cmd/kitva/tls_test.go`, `cmd/kitva/main_test.go`, `internal/journals/counted_test.go`, `internal/server/rangestream_test.go`, `internal/server/livez_test.go`, `internal/server/differential_test.go` — the tests; `lab/lab.sh` — the lab over TLS, `rotate`, `k3s-up`; `lab/run.py stream` — the list both ways.
