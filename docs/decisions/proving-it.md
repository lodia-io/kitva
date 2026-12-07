# Kitva is proved against etcd itself, with a bucket that fails on command, and by breaking it

Decided 2026-12-07.
The tests are built in `internal/server/*_test.go`; the mutants were run by hand on the draft and are not in the repository, and what else is not built yet is under Consequences.

## Decision

- **The same answers as etcd.**
  1,800 random operations, among them puts, transactions with six kinds of compare, range deletes, ranges at old revisions with limits, leases and compactions, go to an embedded etcd 3.7.0 and to Kitva; every answer and the whole watch stream with `prev_kv` must be equal, revision for revision.
  Kitva implements `Txn`, `Range` and `Watch` as etcd defines them and does not match the shapes `kube-apiserver` sends today.
- **A bucket in memory with S3's conditional semantics**, whose tags are digests of the content and which can fail any call on command, so that a test can stop a writer at any call of its own.
  Among the tests: a kill at every call to the bucket, through a checkpoint and a collection, after which the next instance must hold every acknowledged write and at most one more, and a third must agree; a second instance beside a living one never writes; a writer that wakes after a takeover writes nothing, its reads are refused once its window ended, and it stops; a write in flight at a takeover is not acknowledged when the new writer has already answered a read without it.
- **Linearizability across takeovers.**
  Six clients read and compare-and-set one key through five takeovers (two kills, two writers frozen and woken, one stop in order); porcupine checks the history, with unanswered operations allowed either outcome.
- **Mutants.**
  Each property that carries safety is checked by breaking the code, one line at a time, and the break must fail a test: no term segment, a held lock taken at once, reads outside the lock's window, an answer before the upload, a renewal that writes the same bytes, a taken index ignored, a collection past the checkpoint, a replay without `prev_kv`, a progress answer one revision ahead, a lease's keys deleted in another order.
  A mutant that survives is named, not ignored.
  Ten of eleven failed a test when run by hand.

## Why

- **The risk of Kitva is correctness and not speed.**
  The tools that find its bugs are Go libraries that run in its own test binary, with a bucket that fails on command.
- **The API's shapes change between minors**: the `kubernetes` client interface and `RangeStream` are newer than kine's matcher ([kine's `pkg/server`](https://github.com/k3s-io/kine/tree/f82bd25164a393b333815f41746ef89de0d5ae20/pkg/server) answers by matching `create.go`, `update.go`, `delete.go`).
  An implementation of what etcd defines, checked against etcd, needs no list of shapes to keep current.
- **The tests found faults before any lab run did**: a stop in order that never released the lock, since handlers waited on proposals nobody would answer; a keys-only range that carried the lease and a revoked lease's keys deleted in map order where etcd sorts them; an empty instance that answered revision 0 where etcd answers 1.

## Rejected

- **Matching request shapes**, as kine does.

## Consequences

- **The mutants are not yet a harness in the repository, and one survives**: with the check of the highest term in the log removed, every test still passes.
  It guards liveness, since a writer that was replaced before it began would otherwise fence its replacer, and no test covers it.
- **Not built yet, in this order**:
  1. etcd's [robustness tests](https://github.com/etcd-io/etcd/tree/v3.7.0/tests/robustness) against Kitva's binary, which drive etcd's own process management and need an adapter;
  2. Kubernetes' storage tests, `k8s.io/apiserver/pkg/storage/testing`, the suite the etcd3 store itself runs;
  3. a deterministic simulation under `testing/synctest` of every interleaving of two writers' bucket calls, in place of one kill per run;
  4. the lab's scenarios every night for a week at each release.
- The tests run against a bucket in memory by default; `KITVA_TEST_S3_BUCKET` and `KITVA_TEST_DYNAMODB_TABLE` run them on a real one.

## Code

- `internal/server/differential_test.go` — `TestTheSameAnswersAsEtcd`; `internal/server/linearizable_test.go` — `TestLinearizableAcrossTakeovers`.
- `internal/server/takeover_test.go` — the takeover, kill, checkpoint and branch tests; `internal/server/harness_test.go` — nodes that start, stop and die, and the bucket's faults.
- `internal/bucket/memory.go` — the bucket in memory, with `Before` and `After` hooks that fail a call or lose its answer.
- `lab/` — the scenarios against a real `kube-apiserver`, a kubelet and a bucket.
