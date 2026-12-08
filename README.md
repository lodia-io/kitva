# Kitva

Kitva is an etcd v3 API server for Kubernetes whose state lives in an object store.
A `kube-apiserver` talks to it as it talks to etcd; Kitva keeps the state in memory and writes every change to a bucket (S3, S3 Express One Zone, or DynamoDB), and nowhere else.

**It is a draft and not for production.**
It has no TLS, no followers and no `RangeStream`, a checkpoint is built in memory before it is sent, and nothing bounds the memory a long history takes.

## What it gives

- **A control plane that stops to nothing and starts from the bucket in seconds.**
  No volume holds anything: a site lost with everything on it is replaced from the bucket alone.
- **A fork of a cluster's state, served within seconds of being asked for, with nothing copied.**
  A branch is a prefix that names its source, a checkpoint and a segment of it, and reads them in place.
- **A second writer beside a living one never writes.**
  The log is a row of segments, each created with `If-None-Match: *` at the next index, so a writer whose next index is taken has been replaced.
  A takeover is itself a write to the log, and a lock renewed with `If-Match` keeps a second writer from trying and carries the floor that every collection raises before it deletes, so that no answer, acknowledgement or start rests on any value at an index but the first one written there, two branches whose names flatten alike excepted.

## What it is not

It is not a faster or cheaper etcd for a busy cluster.
Kitva holds every key and its history back to the compacted revision in memory, which is right for a state of tens to hundreds of MiB and wrong past a few GiB.
A write waits for one conditional `PUT` to the bucket, which is slower than a local disk.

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

The tests run against a bucket in memory with S3's conditional semantics.
`KITVA_TEST_S3_BUCKET` (and `KITVA_TEST_S3_ENDPOINT` for an S3-compatible server) runs them on a real bucket under a prefix of their own, `KITVA_TEST_SCALE` multiplies the lock's times for a bucket a network away, and `KITVA_TEST_DYNAMODB_TABLE` runs them on a DynamoDB table.

## Run it

```sh
kitva run -s3-endpoint http://bucket:9000 -s3-bucket tenants -s3-prefix t1/   # serves what the bucket holds under t1/
kitva run -memory                                                             # keeps nothing
kitva fork -s3-endpoint http://bucket:9000 -s3-bucket tenants -from t1/ -to t1-x/
```

Credentials and the region are read as the AWS SDK reads them; leave `-s3-endpoint` empty for AWS.
A directory bucket of S3 Express One Zone is named like any other, its name ending in `--x-s3`.
`-dynamodb-table` keeps the objects in a DynamoDB table and sends to the bucket only what is too large for an item.

`:2379` serves etcd's API; `:9090` serves `/metrics`, `/readyz` (200 while this process is the writer) and `POST /checkpoint`.
Point `kube-apiserver` at it with `--etcd-servers=http://<host>:2379`.

Starting a second `kitva run` on a prefix a first one holds leaves the second waiting; it takes over once the lock runs out, or at once after the first stopped in order.

## The lab

```sh
make image && python3 lab/run.py lost r1
```

builds the image and runs one scenario from zero: a real `kube-apiserver` and kubelet on Kitva, on a RustFS bucket in Docker; the serving site is removed with everything it held and another starts from the bucket alone.
It needs Docker, Go, `kubectl`, `python3`, `curl` and `openssl`, listens on `127.0.0.1` only (ports 27910 to 27945), and never reads a kube context: every `kubectl` call names `lab/.work/admin.kubeconfig`.
`lab/run-all.sh <label>` runs every scenario and `lab/sequences.sh` the five takeover sequences.
`lab/lab.sh` also starts etcd in Kitva's place for the comparisons.

## Layout

| path | what |
|---|---|
| `cmd/kitva` | the binary |
| `internal/mvcc` | the state in memory |
| `internal/ledger` | the lock, the log, checkpoints and branches in the bucket |
| `internal/server` | etcd's services, the committer, the watch streams; the tests |
| `internal/bucket` | the bucket: S3, DynamoDB, and one in memory for tests |
| `internal/kitvapb` | the generated code of `proto/kitva`, the format of the log and of a checkpoint |
| `proto` | `kitva/v1` is Kitva's own; `etcd` is etcd's API at v3.7.0, stripped by `proto/vendor.py` |
| `lab` | the lab, and `lab/tool`, a small client of it |
| `docs/decisions` | the decisions behind the code |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[Apache License 2.0](LICENSE).
