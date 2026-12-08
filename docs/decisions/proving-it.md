# Kitva is proved against etcd itself, with a bucket that fails on command, and by breaking it

Decided 2026-12-07, changed 2026-12-08.
The tests are built in `internal/server/*_test.go` and `internal/ledger/*_test.go`; the mutants are run by hand and are not in the repository, and what else is not built yet is under Consequences.

## Decision

- **The same answers as etcd.**
  1,800 random operations, among them puts, transactions with six kinds of compare, range deletes, ranges at old revisions with limits, leases and compactions, go to an embedded etcd 3.7.0 and to Kitva; every answer and the whole watch stream with `prev_kv` must be equal, revision for revision.
  Kitva implements `Txn`, `Range` and `Watch` as etcd defines them and does not match the shapes `kube-apiserver` sends today.
- **A bucket in memory with S3's conditional semantics**, whose tags are digests of the content and which can fail any call on command, so that a test can stop a writer at any call of its own.
  Among the tests: a kill at every call to the bucket, from the node's start through a checkpoint and a collection, after which the next instance must hold every acknowledged write and at most one more, and a third must agree; a second instance beside a living one never writes; a writer that wakes after a takeover writes nothing, its reads are refused once its window ended, and it stops; a write in flight at a takeover is not acknowledged when the new writer has already answered a read without it.
- **The ledger's interleavings in `testing/synctest` bubbles.**
  A wrapper of the bucket holds one ledger's call by operation and key, strands it to land later, or lets it land and loses its answer, while other ledgers run; the shared bucket checks on every delete that the lock's floor covers each segment, and a branch's floor `through` when its pin goes.
  Each case of a writer replaced mid-call is a test: a create that lands after a collection, a collection by a writer that was replaced, a renewal held or lost while the floor rises, a successor paused in `Begin`, a standby that read a segment put back below the floor, and a branch read while its source collects.
- **Linearizability across takeovers.**
  Six clients read and compare-and-set one key through five takeovers (two kills, two writers frozen and woken, one stop in order); porcupine checks the history, with unanswered operations allowed either outcome.
- **Mutants.**
  Each property that carries safety is checked by breaking the code, one line at a time, and the break must fail a test: no term segment, a held lock taken at once, reads outside the lock's window, an answer before the upload, a renewal that writes the same bytes, a taken index ignored, a collection past the checkpoint, a replay without `prev_kv`, a progress answer one revision ahead, a lease's keys deleted in another order.
  A mutant that survives is named, not ignored.
  Ten of eleven failed a test when run by hand.
- **The stale writer's mutants**: 24 breaks of the rules in [the lock](the-lock.md) and [checkpoints and branches](checkpoints-and-branches.md), with a variant for each place where one rule acts in more than one and for each other way to break it, each fail a test under `-race`:

| Mutant | The tests it fails |
| --- | --- |
| 1. A collected term start | `TestABranchStandbyRestoresPastARefillInItsSource`, `TestAStaleCreateCannotRecreateACollectedSegment`, `TestAStaleCreateMeetsAKeptTermStart`, `TestAStandbyRestoresPastARefillInItsFirstLoad`, `TestATermStartAtTheCheckpointsIndexIsKept`, `TestATermStartIsKeptAfterARestartFromAHeader`, `TestATermStartLearnedByFollowingIsKept` |
| 2a. A header without the term starts: not written | `TestATermStartAtTheCheckpointsIndexIsKept`, `TestATermStartIsKeptAfterARestartFromAHeader` |
| 2b. A header without the term starts: not read by `restore` | `TestATermStartAtTheCheckpointsIndexIsKept`, `TestATermStartIsKeptAfterARestartFromAHeader` |
| 2c. A header without the term starts: the one at its own index | `TestATermStartAtTheCheckpointsIndexIsKept` |
| 3a. No term start noted by `Load` | `TestATermStartLearnedByFollowingIsKept` |
| 3b. No term start noted by `Begin` | `TestABranchStandbyRestoresPastARefillInItsSource`, `TestAStaleCreateCannotRecreateACollectedSegment`, `TestAStaleCreateMeetsAKeptTermStart`, `TestAStandbyRestoresPastARefillInItsFirstLoad`, `TestATermStartAtTheCheckpointsIndexIsKept`, `TestATermStartIsKeptAfterARestartFromAHeader` |
| 4. A delete before its renewal | `TestABranchKeepsItsPinUntilItHasACheckpoint`, `TestABranchStandbyRestoresPastARefillInItsSource`, `TestACollectionWaitsForARenewalAskedAfterItsFloor`, `TestAForkRacingACollectionFails`, `TestAForkRightAfterThePinsAreListedFails`, `TestARenewalLostWhileTheFloorRisesKeepsTheFloor`, `TestASourceCollectsThePinnedCheckpointOnceTheBranchCheckpoints`, `TestAStaleCollectorDeletesNothing`, `TestAStaleCreateCannotRecreateACollectedSegment`, `TestAStaleCreateMeetsAKeptTermStart`, `TestAStandbyRestoresPastARefillBeforeAFailedRead`, `TestAStandbyRestoresPastARefillInItsFirstLoad`, `TestAStandbyRestoresPastARefillInItsLastPass`, `TestAStandbyWhoseNextIndexWasCollectedRestores`, `TestASuccessorPausedInBeginDoesNotServe`, `TestASuccessorWhoseConfirmationIsNotKnownDoesNotServe`, `TestATakeRightAfterARefusedOneRestoresInBegin`, `TestATakeRightAfterARefusedOneWithNoRefillBegins`, `TestATermStartAtTheCheckpointsIndexIsKept`, `TestATermStartIsKeptAfterARestartFromAHeader`, `TestATermStartLearnedByFollowingIsKept`, `TestEveryWriteOfTheLockCarriesTheFloor` |
| 5. `collect` going on after any renewal that succeeds once it raised the floor | `TestACollectionWaitsForARenewalAskedAfterItsFloor`, `TestARenewalLostWhileTheFloorRisesKeepsTheFloor` |
| 6. A retry of a renewal rebuilt from `l.lock` and settled by holder, term and seq | `TestARenewalLostWhileTheFloorRisesKeepsTheFloor`, `TestTheValidityCountsFromARenewalsFirstSend`, `TestTheValidityOfBeginsRenewalCountsFromItsFirstSend` |
| 7. A retry that is not byte for byte | `TestARenewalLostWhileTheFloorRisesKeepsTheFloor`, `TestTheValidityCountsFromARenewalsFirstSend`, `TestTheValidityOfBeginsRenewalCountsFromItsFirstSend` |
| 8a. A write of the lock that drops the floor: in `Acquire` | `TestATakeRightAfterARefusedOneRestoresInBegin`, `TestATakeRightAfterARefusedOneWithNoRefillBegins`, `TestEveryWriteOfTheLockCarriesTheFloor` |
| 8b. A write of the lock that drops the floor: in a renewal | `TestEveryWriteOfTheLockCarriesTheFloor` |
| 8c. A write of the lock that drops the floor: in `Release` | `TestABranchStandbyRestoresPastARefillInItsSource`, `TestAStandbyRestoresPastARefillBeforeAFailedRead`, `TestAStandbyRestoresPastARefillInItsFirstLoad`, `TestAStandbyRestoresPastARefillInItsLastPass`, `TestAStandbyWhoseNextIndexWasCollectedRestores`, `TestATakeRightAfterARefusedOneRestoresInBegin`, `TestATakeRightAfterARefusedOneWithNoRefillBegins`, `TestEveryWriteOfTheLockCarriesTheFloor` |
| 9. The pins listed before the renewal | `TestAForkRightAfterThePinsAreListedFails` |
| 10. A branch that deletes its pin before it raises its floor | `TestABranchStandbyRestoresPastARefillInItsSource`, `TestASourceCollectsThePinnedCheckpointOnceTheBranchCheckpoints` |
| 11. `Begin` serving before its renewal | `TestASuccessorPausedInBeginDoesNotServe`, `TestASuccessorWhoseConfirmationIsNotKnownDoesNotServe` |
| 11b. `Begin` serving after a renewal whose answer is not known | `TestASuccessorWhoseConfirmationIsNotKnownDoesNotServe`, `TestTheValidityOfBeginsRenewalCountsFromItsFirstSend` |
| 12. A pass kept below the floor | `TestABranchStandbyRestoresPastARefillInItsSource`, `TestAStandbyRestoresPastARefillBeforeAFailedRead`, `TestAStandbyRestoresPastARefillInItsFirstLoad`, `TestAStandbyRestoresPastARefillInItsLastPass`, `TestAStandbyWhoseNextIndexWasCollectedRestores`, `TestEveryWriteOfTheLockCarriesTheFloor` |
| 13. A check that covers only the last pass | `TestAStandbyRestoresPastARefillBeforeAFailedRead` |
| 14. A node's first `Load` left unchecked | `TestABranchStandbyRestoresPastARefillInItsSource`, `TestAStandbyRestoresPastARefillInItsFirstLoad` |
| 15. A pass that read nothing left unchecked | `TestAStandbyWhoseNextIndexWasCollectedRestores` |
| 16. A take at the read that found the floor above | `TestAStandbyWhoseNextIndexWasCollectedRestores` |
| 17. `Begin`'s check removed | `TestATakeRightAfterARefusedOneRestoresInBegin`, `TestATakeRightAfterARefusedOneWithNoRefillBegins` |
| 17b. `Begin` returning its load's error before its check | `TestATakeRightAfterARefusedOneWithNoRefillBegins` |
| 18. `Begin` comparing the `loaded` its load reached | `TestATakeRightAfterARefusedOneRestoresInBegin` |
| 19. `Fork`'s check removed | `TestAForkRacingACollectionFails`, `TestAForkRightAfterThePinsAreListedFails` |
| 20. `Fork` comparing the floor with `through` | `TestAForkRacingACollectionFails`, `TestAForkRightAfterThePinsAreListedFails` |
| 21. `Fork` going on with a source that has no lock | `TestAForkOfASourceWithoutALockFails` |
| 22. A branch's checkpoint that deletes no pin | `TestABranchSharesNothingItWrites`, `TestASourceCollectsThePinnedCheckpointOnceTheBranchCheckpoints` |
| 22b. A branch that deletes its pin before it has a checkpoint of its own | `TestABranchKeepsItsPinUntilItHasACheckpoint` |
| 23. The node exiting at a first `Load` that fails | `TestANodeWhoseFirstLoadMeetsAGapServes` |
| 24. A renewal's validity counted from its retry | `TestTheValidityCountsFromARenewalsFirstSend`, `TestTheValidityOfBeginsRenewalCountsFromItsFirstSend` |
| 24b. A renewal's validity counted from its retry: `Begin`'s own | `TestTheValidityOfBeginsRenewalCountsFromItsFirstSend` |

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
  The stale writer's mutants are patches that a script applies one at a time, kept outside the repository until they run every night.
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
- `internal/ledger/harness_test.go` — the wrapper that holds, strands or loses a ledger's call, and the shared bucket's check of the floor.
- `internal/ledger/checkpoint_test.go` — `TestAStaleCreateCannotRecreateACollectedSegment`, `TestAStaleCreateMeetsAKeptTermStart`, `TestATermStartIsKeptAfterARestartFromAHeader`, `TestATermStartAtTheCheckpointsIndexIsKept`, `TestATermStartLearnedByFollowingIsKept`, `TestAStaleCollectorDeletesNothing`, `TestACollectionWaitsForARenewalAskedAfterItsFloor`.
- `internal/ledger/lock_test.go` — `TestARenewalLostWhileTheFloorRisesKeepsTheFloor`, `TestEveryWriteOfTheLockCarriesTheFloor`, `TestTheValidityCountsFromARenewalsFirstSend`, `TestTheValidityOfBeginsRenewalCountsFromItsFirstSend`.
- `internal/ledger/log_test.go` — `TestASuccessorPausedInBeginDoesNotServe`, `TestASuccessorWhoseConfirmationIsNotKnownDoesNotServe`, `TestAStandbyRestoresPastARefillInItsLastPass`, `TestAStandbyRestoresPastARefillInItsFirstLoad`, `TestAStandbyRestoresPastARefillBeforeAFailedRead`, `TestAStandbyWhoseNextIndexWasCollectedRestores`, `TestATakeRightAfterARefusedOneRestoresInBegin`, `TestATakeRightAfterARefusedOneWithNoRefillBegins`.
- `internal/ledger/branch_test.go` — `TestABranchStandbyRestoresPastARefillInItsSource`, `TestAForkRacingACollectionFails`, `TestAForkRightAfterThePinsAreListedFails`, `TestAForkOfASourceWithoutALockFails`, `TestABranchOfASourceWithATakeoverBegins`, `TestASourceCollectsThePinnedCheckpointOnceTheBranchCheckpoints`, `TestABranchKeepsItsPinUntilItHasACheckpoint`.
- `lab/` — the scenarios against a real `kube-apiserver`, a kubelet and a bucket.
