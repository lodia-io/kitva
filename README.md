# Kitva

Kitva is an etcd v3 API server for Kubernetes whose state lives in a journal.
A `kube-apiserver` talks to it as it talks to etcd; Kitva keeps the state in memory and writes every change to a journal, and nowhere else: a bucket (S3, S3 Express One Zone), a DynamoDB table, a directory on this machine, or a provider of its own that serves a Unix socket.

**It is a draft and not for production.**
It has no followers and no `RangeStream`, a checkpoint is built in memory before it is sent, and nothing bounds the memory a long history takes.

## What it gives

- **A control plane that stops to nothing and starts from the journal in seconds.**
  Nothing but the journal holds state: a site lost with everything on it is replaced from the journal alone.
- **A fork of a cluster's state, served within seconds of being asked for, with nothing copied.**
  A branch is a prefix that names its source, a checkpoint and a segment of it, and reads them in place.
- **A second writer beside a living one never writes.**
  The log is a row of segments, each appended at the next index, which succeeds only if that index is absent, so a writer whose next index is taken has been replaced.
  A takeover is itself a write to the log, and a lock replaced under its tag keeps a second writer from trying and carries the floor that every collection raises before it trims, so that no answer, acknowledgement or start rests on any value at an index but the first one written there, two branches whose names flatten alike excepted.

## What it is not

It is not a faster or cheaper etcd for a busy cluster.
Kitva holds every key and its history back to the compacted revision in memory, which is right for a state of tens to hundreds of MiB and wrong past a few GiB.
A write waits for one conditional append to the journal, which on S3 is a conditional `PUT` and is slower than a local disk.

Prior art: [etcd](https://etcd.io) and [kine](https://github.com/k3s-io/kine), which serves etcd's API over SQL.
Why Kitva is built as it is, and where it differs, is in [docs/decisions](docs/decisions/).

## Build and test

Go is the version in `go.mod`; `buf` is needed only to regenerate the protobuf code.

```sh
go build -o bin/kitva ./cmd/kitva
make test        # the unit tests under the race detector, the differential test against an embedded etcd among them
make generate    # the protobuf code, after a change in proto/kitva
make image       # the image kitva:dev, which needs Docker
```

The tests run on a journal in memory.
`KITVA_TEST_JOURNAL`, a URL as `-journal` takes it (see "Run it"), runs the server's tests and the conformance kit on that journal instead.
Each server test works under a prefix of its own, `test/<time>/<test name>/`, below the URL's `prefix`, and the run leaves those objects where they are, since a journal lists no log and so cannot clear one.
`file:///tmp/kitva?prefix=ci/` needs no service, and CI runs `make test` a second time that way.
`KITVA_TEST_SCALE` multiplies the lock's times for a journal a network away, and `KITVA_TEST_LOG` shows the server's log.
The DynamoDB journal's own test runs only when `KITVA_TEST_JOURNAL` is a `dynamodb://` URL.

## Run it

```sh
kitva run -journal 's3://tenants?endpoint=http://bucket:9000&prefix=t1/'   # serves what the journal holds under t1/
kitva run -memory                                                          # keeps nothing
kitva fork -from 's3://tenants?endpoint=http://bucket:9000&prefix=t1/' -to 's3://tenants?endpoint=http://bucket:9000&prefix=t1-x/'
kitva journal test -journal 'file:///var/lib/kitva'                        # checks a journal against the rules of its contract
```

A journal is named by a URL, with Kitva's prefix in the journal as the parameter `prefix`, empty or ending in a slash:

| journal | URL | parameters besides `prefix` |
|---|---|---|
| S3, or an S3-compatible store with conditional writes | `s3://<bucket>?prefix=t1/` | `endpoint`, `region` |
| S3 Express One Zone | `s3://<name>--<zone>--x-s3?prefix=t1/` | the same |
| DynamoDB | `dynamodb://<table>?bucket=<bucket>&prefix=t1/` | `bucket`, required, for what an item cannot hold; `endpoint` for the table; `bucket_endpoint` for the bucket; `region` for both |
| a directory on this machine | `file:///var/lib/kitva?prefix=t1/` | |
| memory, for tests | `mem://?prefix=t1/` | |
| a provider of its own | `unix:///run/kitva/journal.sock?prefix=t1/` | |

Credentials and the region are read as the AWS SDK reads them, and `region` overrides the region.
An `endpoint` names a store that is not AWS and is reached by path style.
A URL with a path on `s3://`, `dynamodb://` or `mem://`, a host on `file://` or `unix://`, a parameter the scheme does not take, a repeated parameter, a fragment, user information, or a prefix that does not end in a slash, is longer than 100 bytes or has a segment that is empty, starts with a dot or holds anything but ASCII letters, digits, `.`, `_` and `-` is refused; the prefix is a parameter, not a path, so that two tenants never share one by a mistake of spelling.
The directory of a `file://` journal must exist, its filesystem must be local and have hard links (ext4, XFS, btrfs, APFS, tmpfs; not NFS, SMB or FUSE), and several processes may share it.
A provider is a process that serves `kitva.journal.v1` ([`proto/kitva/journal/v1`](proto/kitva/journal/v1/journal.proto)) on the socket, which Kitva dials and never starts.

`kitva run` serves `/metrics`, `/livez` and `/readyz` first, then opens the journal and checks it against the contract, which takes 27 requests; it stays unready and tries again, pausing from 100 ms and doubling up to 2 s, while the answers are not known: a store that cannot be reached, a socket nobody serves, a directory that does not exist yet.
It exits on a journal that breaks a rule of the contract, on a prefix whose `root` is not a root, on a provider that does not serve `kitva.journal.v1` and on one whose `Info` names no store, which no wait mends.
`kitva fork` takes two URLs of one journal and refuses two journals; it opens the journal in three tries.
`kitva journal test` runs the kit on one or two `-journal`s of one prefix, two being two provider processes on one store, writes only under `<prefix>journaltest/`, prints what each check found, and exits non-zero when any failed; it refuses `mem://`, which no other process reaches.

`:2379` serves etcd's API; `:9090` serves `/metrics`, `/livez` (200 once the process can read its state, a standby and a start still opening the journal included), `/readyz` (200 while this process is the writer) and `POST /checkpoint`, in plain HTTP.
Point `kube-apiserver` at it with `--etcd-servers=http://<host>:2379`, or over TLS with `https://` and `--etcd-cafile`, `--etcd-certfile` and `--etcd-keyfile`.

etcd's flags serve its API over TLS, with etcd's meaning:

| flag | what |
|---|---|
| `-cert-file`, `-key-file` | the server's certificate and key, read at the start, so that a file that cannot be read or parsed stops it, and again at every handshake, so that a pair replaced on disk is served from the next one without a restart; a handshake whose files cannot be read fails and is logged |
| `-trusted-ca-file` | the CAs, read once at the start, one of which must have signed a client's certificate; a client without one is refused |
| `-client-cert-auth` | a client must present a certificate that `-trusted-ca-file`, or else the system's roots, verify |

Without `-cert-file` and `-key-file` the API is served in plain text; one of them without the other, or `-trusted-ca-file` or `-client-cert-auth` without both, stops the start, where etcd would serve plain text.
TLS 1.2 is the oldest version served, and neither the versions nor the ciphers have flags.

Starting a second `kitva run` on a prefix a first one holds leaves the second waiting; it takes over once the lock runs out, or at once after the first stopped in order.

## The lab

```sh
make image && python3 lab/run.py lost r1
```

builds the image and runs one scenario from zero: a real `kube-apiserver` and kubelet on Kitva, on a RustFS bucket in Docker; the serving site is removed with everything it held and another starts from the bucket alone.
`JOURNAL=file python3 lab/run.py lost r1` keeps the journal on a Docker named volume that every site mounts, as a `file://` journal.
It needs Docker, Go, `kubectl`, `python3`, `curl` and `openssl`, listens on `127.0.0.1` only (ports 27910 to 27945), and never reads a kube context: every `kubectl` call names `lab/.work/admin.kubeconfig`.
`lab/run-all.sh <label>` runs every scenario and `lab/sequences.sh` the five takeover sequences.
`lab/lab.sh` also starts etcd in Kitva's place for the comparisons.

## Layout

| path | what |
|---|---|
| `cmd/kitva` | the binary |
| `internal/mvcc` | the state in memory |
| `internal/ledger` | the lock, the log, checkpoints and branches in the journal |
| `internal/server` | etcd's services, the committer, the watch streams; the tests |
| `internal/journals` | the URLs of journals and how they are opened; `s3`, `dynamodb`, `file` and `mem` are the journals built in |
| `journal` | the contract every journal keeps; `journaltest` is its conformance kit, `remote` carries a journal over a Unix socket and `journalpb` is the generated code of `kitva.journal.v1` |
| `examples/journal-sqlite` | an example provider, a journal in one SQLite file served on a socket, in a Go module of its own |
| `internal/kitvapb` | the generated code of `proto/kitva/v1`, the format of the log and of a checkpoint |
| `proto` | `kitva/v1` is Kitva's own, `kitva/journal/v1` is the service of a provider; `etcd` is etcd's API at v3.7.0, stripped by `proto/vendor.py` |
| `lab` | the lab, and `lab/tool`, a small client of it |
| `docs/decisions` | the decisions behind the code |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[Apache License 2.0](LICENSE).
