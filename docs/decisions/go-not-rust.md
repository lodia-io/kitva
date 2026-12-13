# Kitva is written in Go

Decided 2026-12-07.
Built; every package under `internal/` and `cmd/kitva` is Go.

## Decision

- **Go**, on `google.golang.org/grpc` with the server interfaces generated in `go.etcd.io/etcd/api/v3`, and `aws-sdk-go-v2` for S3 and DynamoDB.
- **The objects in the journal name no language.**
  They are protobuf messages (`proto/kitva/v1`) and one object format per kind, so another implementation can read and write the same objects, as a Rust build of this design did byte for byte.

## Why

- **Speed does not choose.**
  The same design was written twice, in Go and in Rust, and both ran the same lab: a real `kube-apiserver` v1.37.0 and a real kubelet on each.
  Takeovers, starts and branches took the same time to a tenth of a second, a write through the API server took the same within the runs' spread, and a 10 ms timer was never more than 18 ms late in either, against the 2 s between two calls that keep the lock, so the garbage collector is no threat to the lock.
- **Memory is a small reason.**
  Rust held about 22 MiB less at rest for an instance and its scratch, a tenth of the API server beside it, and saved nothing under load.
- **What surrounds the code decides.**
  `go.etcd.io/etcd/api/v3` has the server interfaces generated, where Rust has no published server stubs for etcd's API and Kitva would carry them.
  The checkers run in Kitva's own test binary: etcd itself embedded (`go.etcd.io/etcd/server/v3/embed`), porcupine, and `testing/synctest` for a test's own clock.
  One language is one toolchain, base image, lint, vulnerability feed and release path.
  `aws-sdk-go-v2` takes `IfNoneMatch` and `IfMatch` on `PutObject`.

## Rejected

- **Rust** on `tonic`, `prost` and `object_store`: it ran, at the same speed and safety, and costs a second toolchain and porting the tests, a fake journal and a harness that starts and kills instances.
- **SlateDB** as the layer under the log, which a Rust Kitva could have used, for three reasons read in its source at `8b68800`.
  Its fence is "the newest writer wins": a writer bumps `writer_epoch` in the manifest and the older one halts ([RFC 0001](https://github.com/slatedb/slatedb/blob/8b68800252064164397ca6ce53e5883dcfbc37b9/rfcs/0001-manifest.md)), the opposite of a second writer beside a living one never writing.
  A durable write waits for a timer, `flush_interval`, 100 ms by default ([config.rs](https://github.com/slatedb/slatedb/blob/8b68800252064164397ca6ce53e5883dcfbc37b9/slatedb/src/config.rs)), not for the previous upload to end.
  And it is an LSM read through a block cache, where Kitva answers every read and watch from memory and needs from the journal only a log and a checkpoint.

## Consequences

- A fleet where 20 MiB an instance decides the bill would reopen this, as would a state that must outgrow memory, which is another design and would start from an LSM in object storage.
- The choice can change later, even instance by instance, since the objects are the same.
