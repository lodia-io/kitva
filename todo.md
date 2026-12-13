# Todo

Findings that lie outside the change that found them, and every workaround, by area.
A workaround also has a `// @todo` comment at its site that says what to undo.
The rule is in [CONTRIBUTING.md](CONTRIBUTING.md).

## `kitva run` and `kitva fork`

- A prefix placed inside another prefix's `checkpoint/`, `pins/`, `log/` or `probe/` breaks that tenant.
  `kitva fork -from t/ -to t/checkpoint/` puts the branch's `root` among the source's checkpoints, and the source's later starts fail.
  On the directory journal a prefix `t/lock/` or `t/root/` beside the prefix `t/` does it too: one's key is the other's directory, and whichever starts second never serves.
  Whether `journals.Parse` refuses a prefix with such a segment is open.
- A prefix is at most 100 bytes, since `kitva fork` names a branch's prefix, less its last slash, in one segment: `<namespace>/<name>/` of two DNS labels of 63 bytes is 128.
  A pin named otherwise would lift it to what a name's 300 bytes leave.
- `Fork` refuses a branch's prefix that holds a lock, but not a node that starts on that prefix while the fork runs: one that read `root` as absent serves the prefix's own log, and the next node there reads the source's log through `through` in place of it.
- A node whose `Begin` fails after it took the lock, on a stop among others, leaves the lock to run out: `Release` returns at once when the renewals never started, so the next node waits one validity.
- A stop that cuts a renewal short on a store that may still apply it, S3, DynamoDB or a provider's socket, can leave the lock renewed under a tag `Release` does not know: its write is refused, it logs at warning that the lock was not released, and the next node waits one validity.
  `Release` could settle that refusal by reading the lock against the renewal it cut short, as a renewal settles its own.
  A stop that cuts short the take of the lock, the create or replace `Acquire` sends, is the same class: the store may still apply it, `Serve` returns from `Acquire` without a release, and the next node waits one validity.
  The directory journal looks at no context, so the storage tests do not meet it.
- `-lock-ttl` and `-lock-renew` take any duration: with a validity of zero or less no node ever serves, and the probe's cleanup is sent under a context that has ended, so it removes nothing where the journal looks at its context; the directory journal does not.
- The provider's name and version are logged once, when the journal is open.
  Its store's identity is not logged, and none of the three is in `/metrics`.
- A node whose writes of the lock land and are never answered, while its reads, its refusals and its appends are, holds the lock and has it valid a quarter of the time: each renewal is settled only after its deadline, 3 s, and no standby sees the same tag for a whole validity.
  Only a store or a path that loses successes alone does it.

## The server

- Unary `Range` ignores the sort order and target, and answers a request with an empty key where etcd refuses it with "key is not provided"; etcd's election and mutex helpers in `clientv3/concurrency` ask for ranges sorted by create revision.
- A range inside a `Txn` at revision -1 answers "compacted" on a store never compacted, where etcd reads the newest: etcd's `checkRange` refuses a revision below its first, which starts at -1, and Kitva's compacted revision starts at 0.
  Below -1, or after any compaction, both answer "compacted"; the differential test sends no negative revision inside a `Txn`.
- `Txn`, and unary `Put` and `DeleteRange`, which go through it, skip etcd's checks of a request's shape (`checkTxnRequest` with the checks of each operation, and `checkIntervals`) but for a put with an empty key in the branch that runs: Kitva answers, among others, more than 128 compares or operations in one branch, a key put twice or put and deleted, and `ignore_value` with a value, which etcd refuses.
- `Txn` refuses with `Unimplemented` a transaction inside a transaction in the branch that runs and a compare over a range that it reaches, both of which etcd serves.
- A range inside a `Txn` ignores the sort order and target, as unary `Range` does; the mutex of `clientv3/concurrency` reads its owner by a range sorted by create revision inside a `Txn`.
- Nothing `kube-apiserver` or k3s sends has the shapes of the five lines above.
- A watch from a negative revision on a store never compacted nor restored from a checkpoint is cancelled with a compacted revision of 0, which `clientv3` takes as a plain close, where etcd cancels it as compacted.
- A progress request on a watch stream with no watches is answered; etcd answers through the first watch of the stream (`progressIfSync` in `server/storage/mvcc/watchable_store.go`), so with none it sends nothing.
- A periodic progress notification goes to every watch that asked for them, where etcd skips a watch that got events since the last tick.
- `Compact` at revision 0 on a store never compacted is refused as compacted, where etcd, whose compacted revision starts at -1, accepts it; neither Kubernetes nor etcd's robustness traffic sends 0.
- The header of a `Txn`'s answer, and so of unary `Put`'s and `DeleteRange`'s, and of a watch response that carries events as they commit, has no `raft_term`, which etcd sets in every answer's header.
- A node of `TestANodeWhoseFirstLoadLosesItsCheckpointServes` still releases its lock after the suite's last test has returned: a test leaves a node running past its end.
- `LeaseTimeToLive`, `LeaseLeases` and `LeaseKeepAlive` answer from the state as evaluated and not as durable: while a revoke's or a grant's append is in flight they show its outcome, and if the writer dies and the append never lands, the next writer holds the lease they said was gone, or not the one they showed.

## The probe

- A start killed inside the probe leaves the probe's objects, up to 400 KiB, under `<prefix>probe/<id>/`.
  Nothing sweeps `probe/`, whose levels are deeper than any directory Kitva lists.
- The probe's cleanup, one `Delete` and one `Trim`, is sent once: a cleanup whose answer is not known leaves the probe's objects under `<prefix>probe/<id>/` as well.

## The AWS SDK

- `awsclient.Plain` in `internal/journals/awsclient` hides the `WriteTo` of every request body the S3 and DynamoDB journals send, since `safeWriteToReadCloser.WriteTo` of `github.com/aws/smithy-go` v1.28.11 returns `io.EOF` once the body is closed ([smithy-go#719](https://github.com/aws/smithy-go/issues/719), [smithy-go#751](https://github.com/aws/smithy-go/issues/751)).
  `net/http` drains a body after it has sent it, takes that `io.EOF` for a failed write and closes the connection: when the store's answer has begun before the drain, the rest of it is lost, and a call that needs it ends not known, with `use of closed network connection`.
  Undo it once a release of smithy-go returns no error there ([smithy-go#741](https://github.com/aws/smithy-go/pull/741) and [smithy-go#752](https://github.com/aws/smithy-go/pull/752) are open): move `go.mod` to it, see `TestABodyDrainedAfterItsCloseIsNoError` pass with the wrapping in `Plain.Do` removed, delete `Plain`, its two tests and this item, have `New` return its client itself and the two journals' tests look for that, and run `TestAValueOfItemMaxUnderTheLongestKeyIsAnItemAndOneByteMoreIsABody` on Linux 36,000 times with no failure.
- A `credential_process` whose child outlives it stops every later call of the S3 and DynamoDB journals for good: the SDK's `processcreds` kills the process after a minute and then waits for its output to close, which the child still holds.
  Every source of credentials that is asked over HTTP has 5 s a request.

## The S3 journal

- `List` goes through the SDK's paginator without `StopOnDuplicateToken`: a store that repeats its continuation token loops until the context ends.
- A per-key `NoSuchKey` inside the answer of a `DeleteObjects`, which S3 never sends and an S3-compatible store might, is reported as a key not deleted.
- A 2xx with no body from something that is not the store reads as the store's answer: an empty listing, and a delete that landed.
- The fake in `internal/journals/s3/s3_test.go` answers 409 only to two `If-Match` writes in flight together.
  It does not answer AWS's 409 for an `If-None-Match` write beside a delete, nor its 404 for an `If-Match` write beside one.
  Its code for a cut body, `IncompleteBody`, is not checked against AWS's list.

## The DynamoDB journal

- Nothing of its layout, its trims' adaptive mode or its spellings of errors has run against AWS.
- A body is left in the bucket, named by no item, when a `DeleteItem`'s answer is lost after it landed, when a large write's `PutItem` never landed, when a `Replace`'s answer is lost after it landed, when the delete of a replaced body fails, and when the process dies between an item's write or delete and the delete of the body it replaced or named.
  A body whose delete fails three times is named in the error and left.
  Nothing sweeps `large/`.
- A 2xx with no body from something that is not the store reads as the store's answer: an absent item, an empty listing, and a write that landed.
- A run of the kit leaves in the bucket the bodies its cancelled writes staged, 96 MiB on the fake.
- The lab's `bucket_list` in `lab/run.py` reads the table's items by attribute name, unchecked against the layout of an entry's item, and the lab runs on DynamoDB only in AWS.

## The directory journal

- It never removes a directory.
  Each start's probe leaves four empty ones under `<prefix>probe/<id>/`, and a deleted tenant's tree stays as empty directories.
- A root renamed away under a running process goes on answering from its own tree, creates, appends and a replace under a held tag among them, while a journal opened at the path answers from another.
  Only an answer from an absence checks the root, and closing this needs a `stat` before every answer.
- A file that an outsider replaces with an empty directory between a delete's `Lstat` and its `Remove` is removed, since `os.Root.Remove` falls back to `rmdir`.
- A directory removed from outside under a running journal makes the creates into it not known until the journal is opened again, and one made again by a deeper first use leaves its entry in its parent unsynced.
- A process stopped while it holds a directory's `flock` blocks every replace, delete and trim there until it resumes or dies.
- No test names a filesystem, and none loses power: ext4, XFS, btrfs, APFS and the durability of a write through a power loss are not tested.
- `kitva fork` on this journal can make its pin and the branch's `root` durable over a checkpoint of the source that a power loss then loses, on a filesystem that does not order directory syncs.
  The branch then never starts and its pin holds the source's log; suspected, not shown, and btrfs and APFS are the ones not shown to order them.
- A failed directory sync fails only the later calls of the same journal value: a call in flight beside it, and other processes on the directory, do not learn of it.
  The test of it makes the directory unopenable by its mode and does not make `fsync` fail, and a first use of a directory that syncs no parent has no test.

## Providers and the kit

- A server on the socket that speaks no gRPC at all reads as not known, so `kitva run` waits on it.
- `List` over the socket is one message, so a listing past about 4 MiB, gRPC's default limit, is not known; Kitva lists small directories.
- The reconnect backoff's cap of a second in `remote.Dial` has no test.
- The kit cannot remove a write, cancelled or answered not known, that lands after it has ended.
- A check of the kit that finds something after a write whose answer was not known ends with `error` and no verdict, and the provider runs the kit again.
  A model of every check's calls that ends a write not known at the read that settles it, as `create-race`, `append-race` and `replace-race` have, would give one.

## The example provider

- A file replaced at its path under a running `journal-sqlite` is served under the identity taken at start, since `database/sql` may open its next connection to the new file.
- A body past SQLite's limit of 1 GB, an index at or above 2^63, which `database/sql` does not bind, a `Delete` of more than 32,766 keys and a `Trim` of more than 32,765 indexes answer not known.
- The provider processes its test starts outlive a `go test` killed by its timeout, whose cleanups do not run.
- Only the writes of one `journal-sqlite` process take turns: a writer in another process on the file waits by SQLite's sleeps, up to 100 ms at a time, and a renewal of the lock can wait past its deadline there.
- On the CI runner a write of the lock through it took up to about 300 ms, half the test lock's TTL, so its job runs the server suite with the lock's times scaled by 4; what of that is the sync on Linux, the runner's two cores or `modernc.org/sqlite` under the race detector is not measured apart.
- Two `journal-sqlite` processes started at the same instant on a new file: one stops with `SQLITE_BUSY` at its open, when it switches to WAL; started one after the other, both serve.

## Recipes

- The recipes build and load `kitva:dev`, since the image is private; at the first release they name `ghcr.io/lodia-io/kitva:<version>`.
  Nothing pushes a version's tag yet, and the package is made public by hand in its settings.
- The vCluster recipe runs vCluster's default distro, Kubernetes v1.36.6, which pages its lists: on v1.37.3 vCluster 0.38.0's controller manager does not start ([vcluster#4286](https://github.com/loft-sh/vcluster/issues/4286)); 1.37 once a release carries the fix.
- Every `:pr-<n>`, `:sha-<12 hex>` and earlier `:main` image stays on GHCR; nothing removes old ones.
  Each carries the provenance build-push-action adds by default, which holds the build's whole GitHub event: a pull request's title and body, a push's commit messages and their authors' names and addresses.
  GHCR also lists each platform's manifest and each attestation as a version without a tag ([build-push-action#894](https://github.com/docker/build-push-action/issues/894)).
- In CI the k3s recipe runs on arm64 only and the vCluster recipe on amd64 only.
- After a scratch restarts, the API server's writes under a lease it granted fail with `etcdserver: requested lease not found` until it grants a new one, up to 60 s later; Events failed so on a Mac on 2026-12-10.
  Whether the scratch should answer such a write by granting the lease again is open.
- In CI on amd64 a stop in order of the vCluster recipe's writer was not reliably sooner than a kill, 5.2–6.1 s against 5.5–8.3 s in three runs: the first write came 1.7–2.5 s after the old pod was gone, and where that time goes (the readiness probe, the Service's endpoints, the API server's reconnect) is not measured.

## The storage tests

- Two more packages of k8s.io/apiserver reach a server only through `RunEtcd` and are not run: `pkg/reconcilers` and `pkg/util/peerproxy`.

## The robustness harness

- `dropUnpersistedTxns` in `test/robustness/filter.go` hands etcd's validator a copy of the client reports without each failed `Txn` that is unique by etcd's `isUniqueTxn` and none of whose unique operations persisted, since `validate/patch_history.go:136-180` of `go.etcd.io/etcd/tests/v3` v3.7.4 keeps a failed `Txn` as persisted, with an infinite return time, as soon as any of its operations has a persisted count (a put by its key and value, a delete by its key), before it checks that the operation is unique.
  A failed `Txn` with a unique put that never landed and a delete of a key another client deleted is kept so, and five to seven of them in one history made porcupine time out in runs of `LoseTheWritersAnswers`, `RefuseTheWritersCalls` and `StallTheWritersJournal` on `EtcdHighTraffic` with three processes.
  Undo it once etcd counts a failed `Txn` as persisted only by its unique operations: delete `filter.go`, `filter_test.go` and the `// @todo` call in `Run`, and run those three failpoints on that profile with three processes, ten scenarios each, with no timeout.
- A scenario whose cluster does not start, or does not serve within the start's timeout, fails with neither the processes' logs nor the journal's record in its report: `Run` removes the logs on its way out and saves the journal only after the traffic.
- `runScenario` in `test/robustness/scenario.go` gives etcd's watch collector a context that is never cancelled, and leaves it behind if it has not reached the traffic's last revision a minute after the traffic's end, since `watchUntilRevision` in `robustness/client/watch.go:61-100` of `go.etcd.io/etcd/tests/v3` v3.7.4 has no case for its context's end: cancelled, or with its clients closed, it opens a new watch at once, without end, 3.3 million recorded in 5 s.
  A scenario whose watch never catches up leaves that goroutine and its clients behind, and its report holds the traffic's clients only.
  Undo it once etcd's collector returns when its context ends: pass it `ctx` cancelled a minute after the traffic's end, wait for it, and delete the `// @todo` and this item.
- The nightly draw leaves out `LoseTheWritersAnswers` and `RefuseTheWritersCalls` with one process, unless `KITVA_ROBUSTNESS_FAILPOINT` names the failpoint (`filter.draws` in `test/robustness/robustness_test.go`), since on the private runner (2 vCPU, 7 GiB) PR #5's run timed out at 5 minutes validating one of them.
  A Mac validated that history as linearizable in 55 s and 12 GB: it holds 9 failed CAS deletes with no return time, which etcd's `patchOperations` cannot place.
  Undo it once etcd's validator gives a failed delete that persisted a return time, or once the runner holds such a validation: delete the `// @todo` and the exclusion in `draws`, `TestNamingAFailpointDrawsItWithOneProcessToo`, and the two `delete` calls and the 12 in `TestTheDrawReachesEveryScenario`, and this item.

## The conformance run

- `TestConformance` leaves `KIND_EXPERIMENTAL_DOCKER_NETWORK` and `KIND_EXPERIMENTAL_PROVIDER` as it finds them: on a host that sets them kind makes the cluster elsewhere than the network or the provider Kitva runs on, and the run fails.
