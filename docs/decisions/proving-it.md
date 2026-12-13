# Kitva is proved against etcd itself, with a journal that fails on command, and by breaking it

Decided 2026-12-07, changed 2026-12-13.
The tests are built in `internal/server/*_test.go`, `internal/ledger/*_test.go` and beside each journal, and upstream's suites run against Kitva's binary from `test/storage`, `test/robustness` and `test/conformance`; the stale writer's mutants and the design's are patches in `test/mutants/patches` that `make mutants` runs, the journals' and the serving mutants are run by hand and are not in the repository, and what else is not built yet is under Consequences.

## Decision

- **The same answers as etcd.**
  1,800 random operations, among them puts, transactions with six kinds of compare, range deletes, ranges at old revisions with limits, streamed or not, leases and compactions, go to an embedded etcd 3.7.0 and to Kitva; every answer and the whole watch stream with `prev_kv` must be equal, revision for revision.
  Kitva implements `Txn`, `Range` and `Watch` by etcd's definitions and does not match the shapes `kube-apiserver` sends today; where it is known to differ from etcd is in [todo.md](../../todo.md), and where it differs by decision in the decisions beside this one.
- **A journal in memory with S3's conditional semantics**, `internal/journals/mem`, whose tags are digests of the content and which can fail any call on command, so that a test can stop a writer at any call of its own.
  Among the tests: a second instance beside a living one never writes; a writer that wakes after a takeover writes nothing, its reads are refused once its window ended, and it stops; a write in flight at a takeover is not acknowledged when the new writer has already answered a read without it.
- **The ledger's interleavings in `testing/synctest` bubbles.**
  A wrapper of the journal holds one ledger's call by operation and key, strands it to land later, or lets it land and loses its answer, while other ledgers run; the shared journal, `sim.Shared`, checks on every trim that the lock's floor covers each segment, on every replace that its tag is not empty, and on every delete of a pin that a branch's floor is at `through`.
  The trim's check skips the probe's own log, which has no lock.
  Each case of a writer replaced mid-call is a test: an append that lands after a collection, a collection by a writer that was replaced, a renewal held or lost while the floor rises, a successor paused in `Begin`, a standby that read a segment put back below the floor, and a branch read while its source collects.
- **Every schedule of two writers within two departures from a default one** (`TestTwoWriters`, on the harness `internal/sim`).
  Two processes, A and B, each a `Node` from `ledger.Open` to the end of `Node.Serve`, share one journal in memory, each through a gate that holds every journal call it makes but the probe's until the scheduler lets one through; a process that ends starts again 150 ms later as a new one with a new ledger.
  The lock is valid for 600 ms and renewed every 100 ms, a call that gets 2 s by default is cut after 200 ms, and a checkpoint is written every two segments.
  A client beside each process reads a counter and compares and sets it while its process is up, seven writes 30 ms apart, and where the read is refused with "no leader" it compares with the last value acknowledged to any client: A serves first, is stopped in order after three and starts again as a standby, and B takes over and writes four.
  By default the first pending call goes through, in the order of process slot, instance, operation, key and arrival, and time moves to the next timer when none is pending: 59 journal calls before the heal, with 369 other choices, in which each term writes two checkpoints and collects, A releases the lock and B takes it; the test requires that shape of the default schedule at the heal.
  A departure is one other choice at a step: another pending call goes first; the call fails before it takes effect; a write takes effect and its answer is lost; a write is stranded, its caller answered with an error at once while it stays in flight to land later, as when a client gives up on a request that its store still has; the call is held in flight, its caller waiting, to land later; the call is dropped, so that it never takes effect and is never answered, before the heal or after it, and its caller waits until its own deadline; the store stalls for 500 ms, as 5 s is to the defaults, answering nobody, and every call pending or arriving meanwhile is in flight until the time is over and they land in the fixed order, one a turn; its process is killed, or paused with every call it makes held; a held or stranded call lands; a paused process resumes.
  A stall is offered once an instant, at the first step after time moved, to keep the search small: 81 % of the schedules that offering it at every step gives, all of which passed on 2026-12-13.
  After the workload, or after 3 s, comes the heal: a stall ends, every call in flight lands, and every paused process resumes.
  Within 2 s of the heal, and 4 s where a call was dropped, every client's write in flight then is answered, a process serves a write and a read, and a collection trims the log above where it ended at the heal, which takes two checkpoints above it; every schedule within two departures did so within 1.1 s on 2026-12-13, and 3.2 s where a call was dropped.
  Then the process that serves is stopped in order and not started again, and within as long of the stop the other serves a write and a read, so a process stuck for good beside one that serves fails the run; every schedule within two departures handed over within 0.1 s, and 2.9 s where a call was dropped.
  A checkpoint's read or write, a delete or a trim that is dropped right before is cut only after 3 s there, as after half a minute by default, and what waits for it waits that long.
- **What the simulation checks on every schedule**, none of it skipped to fit the time:
  - on every call, that its context has a deadline, the probe's own among them, and that the shared journal's checks find nothing;
  - from when a process serves until it ends, that the state its server holds is what the log's first-written segments up to the last one it holds give, and that the history it would send a watch is theirs above the oldest revision it holds, the same revisions once each, in order and with the same events, `prev_kv` among them: a writer that has begun has served reads from its view, right or wrong, whatever the log holds later;
  - at every read, that the revision it answers at is the one the counter was last written at, since the counter is the only key and a client watches from the revision its read gave;
  - at every write of the lock, that each segment at or below its `collected` was trimmed, the terms' first segments excepted;
  - right after the first write that follows the heal, and at the end, that a process started on the journal holds each acknowledged write at its revision, or, of one below the oldest revision it holds, its checkpoint's, shows only that the counter was last written there or later, and besides them holds only writes whose answer never came; and that each checkpoint the journal holds is what an older one and the segments between give, where they are all there, but for one outside the two newest that landed after a newer: no start restores it, the next collection deletes it, and a stale append may land on an index trimmed above it;
  - at the end, that porcupine finds the operations of the clients and the readers linearizable, with the reads of those started processes among them, where an operation that ended before another began comes before it within one instant of the bubble too; that every checkpoint written is the state of the log's first-written segments up to its index; that a ledger was fenced only by a lock or a segment of a higher term; and that no goroutine is left blocked.
- **A reader beside each process reads as soon as a client could, and the server alone decides whether it answers**: every 20 ms while the node's gRPC server is up (`n.serving`), whether or not the lock is still valid, so a paused writer is asked after it was replaced.
  It does not read from a node that exists and has not begun: `Serve` starts gRPC only after `Begin` returned, and between `Acquire`, which makes the lock valid, and the end of `Begin` the server answers from a log it has not read to its end; a reader let in there failed correct code at `9:fail,33:fail`, with an answer no client can get.
  Reads make no journal call, so they add no step.
- **The bound is two departures**: each of the nine bugs CHESS found that were not known before "was exposed by an execution with at most 2 preempting context switches", and of the seven known ones its authors put back, six took at most two and one took three ([PLDI 2007](https://www.microsoft.com/en-us/research/publication/iterative-context-bounding-for-systematic-testing-of-multithreaded-programs-2/), table 2); each departure more multiplies the schedules by 180 to 220: 370 within one, 80,371 within two, and 14,716,366 within three, counted from the choices of the runs within two.
  The test requires at least 90 steps of the default schedule, 300 schedules within one departure, 65,000 within two and 11,000,000 within three or more, since a gate that lets calls through leaves little to search and all of it passes.
  `make test` runs one departure under `-race`, in about half a second; `make simulation` and the mutants run two.
  `make simulation` runs without `-race`, on every pull request in the job `simulation` of `ci.yml`: 98 and 100 s at two cores of a Mac (`GOMAXPROCS=2`) and 54 and 58 s at four, where a cold build adds 23 s; on a runner of two cores the 56,952 schedules of 2026-12-12 took 2 min 37 s and the job 3 min 10 s.
  `make simulation KITVA_SIM_DEPTH=3 KITVA_SIM_TIMEOUT=2h` runs three: all of it, 9,157,754 schedules before a call could be dropped or the store stall, ran on 2026-12-12 and passed, in 53 min on the 16 cores of a Mac, and peaked at 19 GB of resident memory.
  Most of that memory is about 1.5 KB a run that Go's runtime never frees, in `MemStats.OtherSys`: in a bubble each `WaitGroup` that is waited for leaves 32 bytes behind, since `synctest_disassociate` takes the group's mark off and does not free it, in Go 1.27.4 and on Go's main branch on 2026-12-12.
  `KITVA_SIM_PART=2/12` runs the second of twelve parts of the search: the default schedule, and of the schedules of one departure each twelfth in the order the search makes them, with every schedule that extends those, so that each schedule but the default is in exactly one part, which a test of the harness checks by the schedules' names.
  A part's floor is its share of the schedules the whole's asks for besides the default, rounded up, so parts that together miss the whole's floor do not all pass, and a part with no first departure left to take, which runs the default alone, fails wherever the whole has a floor above one.
  `nightly-simulation.yml` runs three departures in twelve parts, each on a runner of its own, 1,023,095 to 1,407,622 schedules.
  On 2026-12-12, with 564,532 to 963,455 each, all twelve passed on the public repository's runners, of 4 cores and 16 GB, each in 14 to 35 minutes and side by side in 35.
- **A schedule runs the same twice**, since the scheduler's order does not depend on the order the calls arrive in: every schedule within two departures, run twice with `KITVA_SIM_TWICE=1` on 2026-12-13, gave the same trace in 80,371 of 80,371 pairs, the landings of the heal and of a stall among what is compared, and a run that extends another fails when it comes to its last departure another way than that run did.
  Timers due at one instant fire in a random order in a bubble, so what the scenario does to a process otherwise than through a journal call, the two stops in order, the end of the workload and the end of the run, comes at an instant that no timer of Kitva's or of a client falls on; before it did, about 900 of 49,761 pairs differed, all after the heal.
  A failing schedule is printed as its departures, such as `16:fail,28:lose`, with the trace of every step, and `KITVA_SIM_SCHEDULE` replays it one departure at a time; `KITVA_SIM_ALL=1` goes on past a failure.
  A panic ends the search with no trace, and the runtime prints the schedule it came from beside the goroutine, `{schedule: "16:fail,28:nth=3"}`, which `KITVA_SIM_SCHEDULE` takes: every goroutine of a run carries it as a label, and Go 1.27 prints labels in a traceback.
- **The harness is broken on purpose too**: 92 ways to break it, each alone and by hand, fail a test of `internal/sim`, among them a fault not offered or not made, a kill or a pause that misses a call, a gate that lets calls through or loses an answer, a search that skips or forgets a schedule, a part that leaves one out or takes another part's, a run not compared with the one it extends or whose scenario never returned, and a difference between two runs that goes unreported.
- **The simulation replaced `TestAKillAtEveryBucketCall`**, which killed a node as it sent one of its journal calls, so that the call still took effect, at each call from its start through a checkpoint and a collection: here that is the call's answer lost, or the call held or stranded, and then the kill, two departures, which `make simulation` runs and `make test` does not.
  The schedules of one departure hold a kill at each call of A and of B, through their checkpoints and collections, with the call not sent; the processes started on the journal and porcupine check what that test checked of the next node and a third.
  That test also ran on the journal `KITVA_TEST_JOURNAL` names, in CI a directory and the SQLite provider of `examples/journal-sqlite`; the simulation runs on the memory journal only, and the proof of those two is the kit.
- **Linearizability across takeovers.**
  Six clients read and compare-and-set one key through five takeovers (two kills, two writers frozen and woken, one stop in order); porcupine checks the history, with unanswered operations allowed either outcome.
- **The conformance kit on every journal** ([journals](journals.md)): `journaltest.Run` checks a journal against the rules a client can see, and runs in `TestTheKitPassesOnTheMemoryJournal`, `TestTheKitPassesOnADirectory`, `TestTheKitPassesOnTwoClientsOfAStoreThatAnswersAConcurrentReplace409` and `TestTheKitPassesOnTwoClientsOfTheFakeAndLeavesTheTableEmpty` (the S3 and DynamoDB journals on fakes of their stores), and `TestTheKitPassesOverASocketWithTwoClientsOfOneStore`; `TestTheKitPassesOnTheJournalOfTheEnvironment` runs it on the journal `KITVA_TEST_JOURNAL` names.
  The kit's own tests break a journal in one way per row and require the check the row names to fail with the rule the row names (`TestEachBrokenJournalFailsItsCheck`), and require every check to have a row (`TestEveryCheckHasARow`).
  The S3 fake answers 409 to an `If-Match` write while another of its key is in flight, as `PutObject` documents, and the kit's counter race passes on it; the DynamoDB fake refuses a read that is not consistent and an item over 409,600 bytes, and pages a query two items at a time.
- **The probe at every start**, tested in `internal/ledger/probe_test.go` against a journal broken in each rule it checks, and against one whose own late writes explain an answer, which must pass or give no verdict and never a broken rule.
- **Kubernetes' storage tests**, the packages `pkg/storage/etcd3`, `pkg/storage/cacher`, `pkg/storage/storagebackend/factory` and `pkg/registry/generic/registry` of `k8s.io/apiserver` v0.37.4 as they are, with one file swapped so that their `RunEtcd` starts kitva built with `-race` (`TestStorage`, run by `make storage`).
  A run passes only when each package listed the number of tests pinned for its version, every test has a result, the skips are cacher's four and no test failed; a config field kitva does not follow fails the test, except the progress interval, which kitva sends every 10 s whatever the config asks, and so does any line kitva logs that is not an INFO record.
  261 tests in about 6 minutes on a Mac, on every pull request in the job `storage` of `ci.yml`.
  On Linux their data is in `/dev/shm`, as upstream runs etcd without its syncs (`UnsafeNoFsync`): `TestCompact` waits 100 ms for a write and failed once on a runner, where beside a large write to its disk a sync took up to 123 to 185 ms on each of three runners, and 0.6 ms at most in `/dev/shm`.
- **etcd's robustness tests**, the traffic, client, report, model and validate packages of `go.etcd.io/etcd/tests/v3` v3.7.4 as they are, against one or three kitva processes on one memory journal (`test/robustness`).
  Each process reaches the journal through a switch that holds its calls, fails them before they take effect, or lets them take effect and loses the answer; a front sends each new connection to the process that serves; the journal's record, mapped as etcd's WAL would hold it, gives the persisted requests.
  Nine failpoints: kill the writer, kill all, stop in order, pause the writer, stall its journal, lose its answers, refuse its calls, strand a standby, lose the new writer's start.
  Each scenario draws a profile, one or three processes, a failpoint and a checkpoint setting, and etcd's validator checks its history for linearizability, its watches and its serializable reads.
  A scenario also fails when a process panics, meets a fatal error of the runtime, dies of a signal the test did not send, or logs `stopped` with an error other than another writer's having taken the log, after the test's SIGTERM too, since a stop in order logs no error.
  With one process the draw leaves out two failpoints, losing the writer's answers and refusing its calls, unless `KITVA_ROBUSTNESS_FAILPOINT` names one: on the private runner (2 vCPU, 7 GiB) a validation of losing the writer's answers timed out at 5 minutes, on a history that a Mac validated as linearizable in 55 s and 12 GB, and refusing its calls is left out beside it because the slowest validation of an hour on the Mac, 57 s and about 5 GB, was a one-process refusal of the writer's calls ([todo.md](../../todo.md)).
  `make robustness` runs them for 30 minutes, on demand and on a pull request that changes them or the Makefile (`nightly-robustness.yml`), and every night; an hour on a Mac ran 692 scenarios with no violation.
  The harness's own tests run under `-race` on every pull request in the job `robustness-harness` of `ci.yml`.
- **Kubernetes' conformance**: hydrophone v0.8.0 on a cluster of kind v0.33.0 and its default node image, whose API server's only store is a Kitva on kind's network, on a directory in a volume (`TestConformance` in `test/conformance`, a Go module with kind and hydrophone as its tools), then checks of the saved artifacts and of Kitva's log, end state and metrics.
  Before hydrophone the control plane must hold three nodes at the version and Kitva's endpoint alone in `--etcd-servers`; after it, the specs that passed in ginkgo's JUnit report must be the conformance list's, each once, none failed, errored or skipped at run time.
  On demand and on a pull request that changes it or the Makefile (`nightly-conformance.yml`), and every night; 462 of 3206 specs pass on a Mac in 44 minutes from the run's start to its end.
  A run removes what it made, also after a first ^C; one ended before that, by a second ^C, `go test`'s 75-minute timeout or a signal it does not catch, leaves it.
  The workflow's cleanup step, `make conformance-cleanup`, before the upload, removes what bears the run's id and saves its logs when the run's process has ended, and when the run recorded no `run-pid`.
  A run whose recorded process lives is left alone, a process id that another process reused included, and no process is signalled.
  A cancel, or the step's own 80-minute timeout, ends only the step's shell, so the run lives on until the job ends and the cleanup leaves it, saving no logs of kind or Kitva, while the upload still saves the run's own output; `go test`'s timeout ends a hung run first, and the cleanup then finds its process gone.
- **Each make target fails unless its test passed**: `go test -run` exits 0 when it matches no test, as it does once a build tag or a test's name drifts, so `make storage`, `make robustness`, `make simulation`, `make mutants`, `make conformance`, `make conformance-check` and `make conformance-cleanup` keep their output in `work/<name>.log` and require the `--- PASS:` line of their test in it.
- **Mutants**, a patch for each break in `test/mutants/patches`, which `make mutants` runs: `TestMutants`, behind the build tag `mutants`, copies the module's files to a temporary directory for each patch, applies it with `git apply`, and runs each package its header names under `-race`, with `-run` set to the tests the header lists for it and `KITVA_SIM_DEPTH=2`, so that `TestTwoWriters` searches every schedule within two departures and stops at the first that fails.
  A mutant passes only when every test it names has a `--- FAIL:` line, or was running when a `panic:` or a `fatal error:` ended the run; a patch that does not apply, does not build, or leaves a named test passing, ended by a timeout or cut short by a kill from outside fails, so a test that hangs under a mutant is not named.
  A header holds one line saying what the patch breaks, then `Fails: <package> <tests>` lines and `Fails without -race: <package> <tests>` lines, whose tests run without `-race` and without a timeout of their own, and `git apply` ignores it.
  The simulation's line is one of those: where it no longer catches a mutant its search runs to its end, for minutes at one core, and is then reported as the pass it is and not as a timeout.
  Two mutants run at a time, each with half the machine's cores, `KUBECONFIG` at a path that does not exist and no `KITVA_` variable of the caller's, and `KITVA_MUTANTS=name,name` runs some.
  `make mutants` keeps its log in `work/mutants.log`.
  It runs on demand and on a pull request that changes the patches, their runner, the simulation or the Makefile (`nightly-mutants.yml`), and every night.
  A run of all 78 patches took about 200 seconds on 8 cores of a Mac with a warm build cache; the 51 of 2026-12-12 took 10 min 10 s on a runner of two cores, where the job's limit is 30 minutes.
  A mutant that a change leaves alive is fixed by a test or named here; a patch is carried to where its rule lives when the code moves.
  The journals' mutants and the serving mutants below are still run by hand.
  Each property that carries safety is checked by breaking the code, one line at a time where one line is enough, and the break must fail a test: the design's ten, `d01` to `d10`, and an eleventh, `d11`, `Begin`'s check of the highest term in the log, which every test passed until `TestAWriterReplacedBeforeItBeganDoesNotFenceItsReplacer`.
  `d12` and `d13` break what only the simulation's checks after the heal find: on 2026-12-12 each passed every other test of `internal/ledger` and `internal/server`, and the simulation as it was before it required a collection after the heal and counted its 2 s from the heal.
  `d14` leaves a writer that only its renewal finds replaced neither serving nor standing by, beside one that serves: every test and every schedule within two departures passed it until the run handed over after the heal and `TestAnIdleWriterFencedByItsRenewalEnds` came.
  `d17` breaks what only the comparison of the whole watch history finds: every other test of `internal/ledger` and `internal/server` passes it.
  `d18` breaks what only the check of `collected` finds: every other test of the two passes it, and so did every schedule within two departures before that check.
  `d15` and `d16` lose an acknowledged write, and passed every other test of `internal/ledger` and `internal/server` and every schedule within two departures before a call could be dropped or the store stall; `d16` fails one of them since.
  `d19` to `d25` break the deadlines of the ledger's calls ([the lock](the-lock.md), [checkpoints and branches](checkpoints-and-branches.md)), and only a store that does not answer, or a slow link, shows any of them.
  `d26` answers a read from a state that another writer had replaced, and the simulation does not find it: its readers ask `Range`, and no transaction of its clients under a lapsed lock came out appending nothing.
  `d27` costs no data and no answer: the node says it serves while every write waits.
  `d29` and `d30` lose an acknowledged write and passed every other test of `internal/ledger` and `internal/server`; every schedule within two departures passes `d30`, and passed `d29` before the clients wrote under a lapsed lock:

| Mutant | The patch | The tests it fails |
| --- | --- | --- |
| d01. No term segment: `Begin` appends no first segment for its term | `d01-no-term-segment` | `TestABranchReadsItsSourceOnlyThroughThrough`, `TestABranchStandbyRestoresPastARefillInItsSource`, `TestABranchTrimsNothingThroughThrough`, `TestABranchWhoseRootReadFailsOnceIsStillABranch`, `TestACallsCancellationEndsOnlyItsOwnWait`, `TestACollectionCutShortGoesOnFromItsLastWholeBatch`, `TestACollectionKeepsWhatACheckpointInFlightNeeds`, `TestACollectionThatCannotReadAPinDeletesNothing`, `TestALoadStopsAtAHoleBelowTheFloor`, `TestASourceCollectsThePinnedCheckpointOnceTheBranchCheckpoints`, `TestAStaleCreateCannotRecreateACollectedSegment`, `TestAStaleCreateMeetsAKeptTermStart`, `TestAStandbyRestoresPastARefillBeforeAFailedRead`, `TestAStandbyRestoresPastARefillBeforeAReadWithAnEmptyTag`, `TestAStandbyRestoresPastARefillInItsFirstLoad`, `TestAStandbyRestoresPastARefillInItsLastPass`, `TestAStandbyThatKeptUpTrimsOneIntervalOnceItTakesOver`, `TestATakeRightAfterARefusedOneRestoresInBegin`, `TestATakeRightAfterARefusedOneWithNoRefillBegins`, `TestATermStartAtTheCheckpointsIndexIsKept`, `TestATermStartLearnedByFollowingIsKept`, `TestAnAppendRefusedWhoseReadFailsIsNotTakenAsWritten`, `TestAnAppendWhoseAnswerWasLostAfterItLandedIsTheWritersOwn`, `TestCollectionsAskedWhileOneWaitsForItsRenewalRunAsOne`, `TestEveryCallThatJoinsTheWaitingCollectionReturns`, `TestEveryWriteOfTheLockCarriesTheFloor`, `TestALivingNodeWarnsOfACallItsJournalFails`, `TestTwoWriters` |
| d02. A held lock taken at once: `Acquire` replaces a lock it has not watched stay unrenewed for its validity | `d02-a-held-lock-taken-at-once` | `TestAStandbyRestoresPastARefillBeforeAFailedRead`, `TestAStandbyRestoresPastARefillBeforeAReadWithAnEmptyTag`, `TestAStandbyRestoresPastARefillInItsLastPass`, `TestAStandbyThatKeptUpTrimsOneIntervalOnceItTakesOver`, `TestAStandbyWhoseNextIndexWasCollectedRestores`, `TestEveryWriteOfTheLockCarriesTheFloor`, `TestTheValidityCountsFromARenewalsFirstSend`, `TestTheValidityOfBeginsRenewalCountsFromItsFirstSend`, `TestANodeWhoseFirstLoadLosesItsCheckpointServes`, `TestANodeWhoseFirstLoadMeetsAGapServes`, `TestASecondNodeBesideALivingOneNeverWrites`, `TestAStandbyFollowsACompaction`, `TestAStandbyTrimsACompactionBatchedAfterItsWrites`, `TestAWriterThatWakesAfterATakeoverWritesNothing`, `TestTwoWriters` |
| d03. Reads outside the lock's window: `serving` no longer asks whether the lock is valid | `d03-reads-outside-the-locks-window` | `TestALapsedLockRefusesWhatAppendsNothingAndTakesWrites`, `TestARangeStreamOnANodeWhoseLockRanOutAnswersNoLeader`, `TestAWriterThatWakesAfterATakeoverWritesNothing`, `TestTwoWriters` |
| d04. An answer before the upload: a batch's proposals are answered before its append, and a failure of the append answers no one again | `d04-an-answer-before-the-upload` | `TestAReadAfterAnotherWritersAcknowledgedWriteIsRefused`, `TestANodeStoppedWhileItWaitsForItsJournalReturnsNilAndWarnsOfNothing`, `TestANodeStoppedWhileItWaitsForItsJournalWarnsOfAFailure`, `TestAWriteInFlightAtATakeoverIsNotAcknowledged`, `TestAWriterThatWakesAfterATakeoverWritesNothing`, `TestTwoWriters` |
| d05. A renewal that writes the same bytes: `renewOnce` no longer counts `seq` up | `d05-a-renewal-that-writes-the-same-bytes` | `TestANodeWhoseFirstLoadLosesItsCheckpointServes`, `TestANodeWhoseFirstLoadMeetsAGapServes`, `TestASecondNodeBesideALivingOneNeverWrites`, `TestTwoWriters` |
| d06. A taken index ignored: an append refused for another writer's segment goes on as written | `d06-a-taken-index-ignored` | `TestABranchStandbyRestoresPastARefillInItsSource`, `TestAStaleCreateCannotRecreateACollectedSegment`, `TestAStaleCreateMeetsAKeptTermStart`, `TestAStandbyRestoresPastARefillBeforeAFailedRead`, `TestAStandbyRestoresPastARefillBeforeAReadWithAnEmptyTag`, `TestAStandbyRestoresPastARefillInItsFirstLoad`, `TestAStandbyRestoresPastARefillInItsLastPass`, `TestATakeRightAfterARefusedOneRestoresInBegin`, `TestATakeRightAfterARefusedOneWithNoRefillBegins`, `TestATermStartAtTheCheckpointsIndexIsKept`, `TestATermStartIsKeptAfterARestartFromAHeader`, `TestATermStartLearnedByFollowingIsKept`, `TestAnAppendRefusedWhoseReadFailsIsNotTakenAsWritten`, `TestEveryWriteOfTheLockCarriesTheFloor`, `TestAFenceThatAStopMeetsEndsTheNodeWithTheFence`, `TestTwoWriters` |
| d07. A collection past the checkpoint: a collection trims one index past the older of the two newest checkpoints | `d07-a-collection-past-the-checkpoint` | `TestABranchTrimsNothingThroughThrough`, `TestACallsCancellationEndsOnlyItsOwnWait`, `TestACollectionCutShortGoesOnFromItsLastWholeBatch`, `TestACollectionKeepsWhatACheckpointInFlightNeeds`, `TestAForkRacingACollectionFails`, `TestAForkRightAfterThePinsAreListedFails`, `TestAStandbyThatKeptUpTrimsOneIntervalOnceItTakesOver`, `TestCollectionsAskedWhileOneWaitsForItsRenewalRunAsOne` |
| d08. A replay without `prev_kv`: `Apply` leaves the `prev_kv` of each replayed event empty | `d08-a-replay-without-prev-kv` | `TestAStartFromTheBucketAlone`, `TestTwoWriters` |
| d09. A progress answer one revision ahead: the answer to a progress request names the revision after the visible one | `d09-a-progress-answer-one-revision-ahead` | `TestNoProgressReachesAWatchBelowItsStart`, `TestWhatTheAPIServerAsks` |
| d10. A lease's keys deleted in another order: a revoked lease's keys go in descending order, where etcd's go in ascending | `d10-a-leases-keys-deleted-in-another-order` | `TestTheSameAnswersAsEtcd` |
| d11. `Begin` without its check of the highest term in the log | `d11-begin-without-the-highest-term-check` | `TestAWriterReplacedBeforeItBeganDoesNotFenceItsReplacer`, `TestTwoWriters` |
| d12. A failed checkpoint is the last: `checkpoint` leaves `checkpointing` set after an error, so no later one is written and nothing more is collected | `d12-a-failed-checkpoint-is-the-last` | `TestTwoWriters` |
| d13. A write tried again after half a minute: `Append` waits 30 s between two tries once its writer has begun, while the lock is renewed | `d13-a-write-tried-again-after-half-a-minute` | `TestTwoWriters` |
| d14. A fenced writer does not end: `Run` no longer watches whether its ledger is lost | `d14-a-fenced-writer-does-not-end` | `TestAnIdleWriterFencedByItsRenewalEnds`, `TestTwoWriters` |
| d15. A refused append unread, taken as written: `Append` takes a refused segment as its own when the read that settles whose it is fails | `d15-a-refused-append-unread-taken-as-written` | `TestAnAppendRefusedWhoseReadFailsIsNotTakenAsWritten` |
| d16. An absent segment skipped: `follow` goes on past an index absent when its window was read, unless it is the window's first, and replays a later segment in its place | `d16-an-absent-segment-skipped` | `TestALoadStopsAtASegmentAppendedAfterItsRead`, `TestTwoWriters` |
| d17. A restore keeps the watch history: `Restore` leaves the revisions held before it, so a process that restores again over a gap holds some of them twice | `d17-a-restore-keeps-the-watch-history` | `TestTwoWriters` |
| d18. A release claims its floor collected: `Release` writes `collected` as the floor, so what a collection cut short left below it is never trimmed | `d18-a-release-claims-its-floor-collected` | `TestTwoWriters` |
| d19. An append that waits an hour: `Append` gives its write, and the read that settles it, an hour before it sends them again | `d19-an-append-that-waits-an-hour` | `TestACallThatFailsWithoutBeingCutKeepsItsLimit`, `TestACallThatIsCutIsSentAgainWithTwiceAsLong`, `TestTheLimitOfACallThatWasCutIsItsOwn`, `TestTwoWriters` |
| d20. A cut append keeps its limit: `Append` sends a segment whose write was cut again with as long as before, so one too large for the link never lands | `d20-a-cut-append-keeps-its-limit` | `TestACallThatIsCutIsSentAgainWithTwiceAsLong`, `TestTheLimitOfACallThatWasCutIsItsOwn` |
| d21. Cut reads of the log sent again together: `follow` has each read that was cut sent again beside the others of its window | `d21-cut-log-reads-sent-again-together` | `TestReadsOfTheLogThatWereCutAreSentAgainOneAtATime` |
| d22. A cut checkpoint does not lengthen the next: `Checkpoint` gives every write the first limit | `d22-a-cut-checkpoint-does-not-lengthen-the-next` | `TestACheckpointThatWasCutGivesTheNextTwiceAsLongUntilOneLands` |
| d23. A cut read from the error: `within` asks the call's error whether the deadline cut it | `d23-a-cut-read-from-the-error` | `TestACallThatIsCutIsSentAgainWithTwiceAsLong` |
| d24. A collection sends again past its writer's end: `uncut` checks that the writer has not ended before the first send alone | `d24-a-collection-sends-again-past-its-writers-end` | `TestACollectionWhoseCallIsCutOnceItsWriterEndedSendsNoMore` |
| d25. A collection's cut call keeps its limit: `uncut` sends it again with as long as before | `d25-a-collections-cut-call-keeps-its-limit` | `TestACallThatIsCutIsSentAgainWithTwiceAsLong` |
| d26. An empty batch answered whatever the lock says: `commit` answers what appended nothing without asking whether the lock is still valid | `d26-an-empty-batch-answered-whatever-the-lock-says` | `TestAReadAfterAnotherWritersAcknowledgedWriteIsRefused`, `TestALapsedLockRefusesWhatAppendsNothingAndTakesWrites`, `TestALockThatRunsOutWhileABatchIsEvaluatedRefusesWhatAppendsNothing` |
| d27. A writer that is never stuck: `Stuck` says no however long an append has not landed | `d27-a-writer-that-is-never-stuck` | `TestAWriterIsStuckAValidityAfterItsAppendsFirstDeadlineAndUntilItLands`, `TestAStuckWriterTakesNoNewWriteUntilItsAppendLands` |
| d28. Its own take taken for another's: `Acquire` waits out the validity of a lock that a take of its own left, and then takes it anew, so a store that takes longer than a take's deadline to write never lets it have the lock | `d28-its-own-take-taken-for-anothers` | `TestATakeWhoseAnswerDidNotComeIsSettledByTheReadThatFindsIt` |
| d29. A fenced write under a lapsed lock acknowledged: `commit` goes on past an append that failed if the lock had run out before it was sent | `d29-a-fenced-write-under-a-lapsed-lock-acknowledged` | `TestAWriteTakenUnderALapsedLockIsRefusedOnceAnotherWriterTookTheLog`, `TestTwoWriters` |
| d30. A take of its own settled below its floor: `Acquire` settles the take that a read finds before it looks whether the floor the take carries is past where the node read from | `d30-its-own-take-settled-below-its-floor` | `TestATakeFoundAfterAPassBelowItsFloorIsSettledOnlyOnceItRestored` |

- **The design's mutants name a test only when it failed the mutant in each of eight runs alone**: `TestAWriteInFlightAtATakeoverIsNotAcknowledged` failed `d01` in two and `d06` in four, and `TestLinearizableAcrossTakeovers` failed `d04` in three, hung in two and passed in three.
  `TestAFenceThatAStopMeetsEndsTheNodeWithTheFence` failed `d04` in each of eight runs alone and passed it once in six runs of all 44, two at a time, so `d04` does not name it either, and `TestAWriterThatWakesAfterATakeoverWritesNothing` passed `d06` once in six runs of all 46, with a search on every core beside them.
  `TestTwoWriters` is named where its search finds a failing schedule, and it found one in each of two runs of all 78; under `d02` the default schedule fails already: at the heal it lacks the shape required of it, and its history is not linearizable.
  `d10` puts a revoked lease's keys in descending order, since leaving them unsorted, in map order, failed `TestTheSameAnswersAsEtcd` in three of six runs.
  `d04` also keeps `fail` and the stop path of `Run` from answering a batch that was answered early again, which would panic on a closed channel.

- **The stale writer's mutants**: 24 breaks of the rules in [the lock](the-lock.md) and [checkpoints and branches](checkpoints-and-branches.md), with a variant for each place where one rule acts in more than one and for each other way to break it, each fail a test under `-race`.
  The 33 patches are in `test/mutants/patches` under their numbers, `01-collected-term-start` to `24b-begins-validity-from-its-retry`, and each test of the table below fails with its patch in each of eight runs alone, `TestTwoWriters` in each of two runs of all 78.
  14 apply as pass 1.1 wrote them; 19 (`01`, `03a`, `04`, `05`, `06`, `07`, `08a`, `08b`, `08c`, `09`, `10`, `12`, `16`, `19`, `20`, `21`, `22`, `22b`, `23`) were written again for the code as it has changed since, each the same break where its rule lives now.
  `01`'s break changed shape, since a collection no longer lists the log to delete its keys: it now trims the term starts with the other indexes of a batch.

| Mutant | The tests it fails |
| --- | --- |
| 1. A collected term start | `TestABranchStandbyRestoresPastARefillInItsSource`, `TestABranchTrimsNothingThroughThrough`, `TestACollectionCutShortGoesOnFromItsLastWholeBatch`, `TestALoadStopsAtAHoleBelowTheFloor`, `TestAStaleCreateCannotRecreateACollectedSegment`, `TestAStaleCreateMeetsAKeptTermStart`, `TestATermStartAtTheCheckpointsIndexIsKept`, `TestATermStartIsKeptAfterARestartFromAHeader`, `TestATermStartLearnedByFollowingIsKept`, `TestTwoWriters` |
| 2a. A header without the term starts: not written | `TestATermStartAtTheCheckpointsIndexIsKept`, `TestATermStartIsKeptAfterARestartFromAHeader`, `TestTwoWriters` |
| 2b. A header without the term starts: not read by `restore` | `TestATermStartAtTheCheckpointsIndexIsKept`, `TestATermStartIsKeptAfterARestartFromAHeader`, `TestTwoWriters` |
| 2c. A header without the term starts: the one at its own index | `TestATermStartAtTheCheckpointsIndexIsKept`, `TestTwoWriters` |
| 3a. No term start noted by `Load` | `TestATermStartLearnedByFollowingIsKept`, `TestTwoWriters` |
| 3b. No term start noted by `Begin` | `TestABranchStandbyRestoresPastARefillInItsSource`, `TestABranchTrimsNothingThroughThrough`, `TestACollectionCutShortGoesOnFromItsLastWholeBatch`, `TestALoadStopsAtAHoleBelowTheFloor`, `TestAStaleCreateCannotRecreateACollectedSegment`, `TestAStaleCreateMeetsAKeptTermStart`, `TestATermStartAtTheCheckpointsIndexIsKept`, `TestATermStartIsKeptAfterARestartFromAHeader`, `TestTwoWriters` |
| 4. A delete before its renewal | `TestABeginReplacedWhileItsLoadMeetsAGapDoesNotServe`, `TestABranchKeepsItsPinUntilItHasACheckpoint`, `TestABranchStandbyRestoresPastARefillInItsSource`, `TestABranchTrimsNothingThroughThrough`, `TestACollectionCutShortGoesOnFromItsLastWholeBatch`, `TestACollectionWaitsForARenewalAskedAfterItsFloor`, `TestAForkRacingACollectionFails`, `TestAForkRightAfterThePinsAreListedFails`, `TestALoadStopsAtAHoleBelowTheFloor`, `TestARenewalLostWhileTheFloorRisesKeepsTheFloor`, `TestASourceCollectsThePinnedCheckpointOnceTheBranchCheckpoints`, `TestAStaleCollectorDeletesNothing`, `TestAStaleCreateCannotRecreateACollectedSegment`, `TestAStaleCreateMeetsAKeptTermStart`, `TestAStandbyRestoresPastARefillBeforeAFailedRead`, `TestAStandbyRestoresPastARefillBeforeAReadWithAnEmptyTag`, `TestAStandbyRestoresPastARefillInItsFirstLoad`, `TestAStandbyRestoresPastARefillInItsLastPass`, `TestAStandbyThatKeptUpTrimsOneIntervalOnceItTakesOver`, `TestAStandbyWhoseNextIndexWasCollectedRestores`, `TestASuccessorPausedInBeginDoesNotServe`, `TestASuccessorWhoseConfirmationIsNotKnownDoesNotServe`, `TestATakeRightAfterARefusedOneOnABranchRestoresInBegin`, `TestATakeRightAfterARefusedOneRestoresInBegin`, `TestATakeRightAfterARefusedOneWithNoRefillBegins`, `TestATermStartAtTheCheckpointsIndexIsKept`, `TestATermStartIsKeptAfterARestartFromAHeader`, `TestATermStartLearnedByFollowingIsKept`, `TestEveryWriteOfTheLockCarriesTheFloor`, `TestTwoWriters` |
| 5. `collect` going on after any renewal that succeeds once it raised the floor | `TestACollectionWaitsForARenewalAskedAfterItsFloor`, `TestARenewalLostWhileTheFloorRisesKeepsTheFloor`, `TestTwoWriters` |
| 6. A retry of a renewal rebuilt from `l.lock` and settled by holder, term and seq | `TestARenewalLostWhileTheFloorRisesKeepsTheFloor`, `TestTheValidityCountsFromARenewalsFirstSend`, `TestTheValidityOfBeginsRenewalCountsFromItsFirstSend`, `TestTwoWriters` |
| 7. A retry that is not byte for byte | `TestARenewalLostWhileTheFloorRisesKeepsTheFloor`, `TestTheValidityCountsFromARenewalsFirstSend`, `TestTheValidityOfBeginsRenewalCountsFromItsFirstSend`, `TestTwoWriters` |
| 8a. A write of the lock that drops the floor: in `Acquire` | `TestATakeRightAfterARefusedOneOnABranchRestoresInBegin`, `TestATakeRightAfterARefusedOneRestoresInBegin`, `TestATakeRightAfterARefusedOneWithNoRefillBegins`, `TestEveryWriteOfTheLockCarriesTheFloor`, `TestTwoWriters` |
| 8b. A write of the lock that drops the floor: in a renewal | `TestEveryWriteOfTheLockCarriesTheFloor`, `TestTwoWriters` |
| 8c. A write of the lock that drops the floor: in `Release` | `TestABranchStandbyRestoresPastARefillInItsSource`, `TestAStandbyRestoresPastARefillBeforeAFailedRead`, `TestAStandbyRestoresPastARefillBeforeAReadWithAnEmptyTag`, `TestAStandbyRestoresPastARefillInItsFirstLoad`, `TestAStandbyRestoresPastARefillInItsLastPass`, `TestAStandbyWhoseNextIndexWasCollectedRestores`, `TestATakeRightAfterARefusedOneOnABranchRestoresInBegin`, `TestATakeRightAfterARefusedOneRestoresInBegin`, `TestATakeRightAfterARefusedOneWithNoRefillBegins`, `TestEveryWriteOfTheLockCarriesTheFloor`, `TestTwoWriters` |
| 9. The pins listed before the renewal | `TestAForkRightAfterThePinsAreListedFails` |
| 10. A branch that deletes its pin before it raises its floor | `TestABranchStandbyRestoresPastARefillInItsSource`, `TestABranchTrimsNothingThroughThrough`, `TestASourceCollectsThePinnedCheckpointOnceTheBranchCheckpoints`, `TestATakeRightAfterARefusedOneOnABranchRestoresInBegin` |
| 11. `Begin` serving before its renewal | `TestABeginReplacedWhileItsLoadMeetsAGapDoesNotServe`, `TestASuccessorPausedInBeginDoesNotServe`, `TestASuccessorWhoseConfirmationIsNotKnownDoesNotServe`, `TestTwoWriters` |
| 11b. `Begin` serving after a renewal whose answer is not known | `TestASuccessorWhoseConfirmationIsNotKnownDoesNotServe`, `TestTheValidityOfBeginsRenewalCountsFromItsFirstSend`, `TestTwoWriters` |
| 12. A pass kept below the floor | `TestABranchStandbyRestoresPastARefillInItsSource`, `TestAStandbyRestoresPastARefillBeforeAFailedRead`, `TestAStandbyRestoresPastARefillBeforeAReadWithAnEmptyTag`, `TestAStandbyRestoresPastARefillInItsFirstLoad`, `TestAStandbyRestoresPastARefillInItsLastPass`, `TestAStandbyWhoseNextIndexWasCollectedRestores`, `TestEveryWriteOfTheLockCarriesTheFloor` |
| 13. A check that covers only the last pass | `TestAStandbyRestoresPastARefillBeforeAFailedRead`, `TestAStandbyRestoresPastARefillBeforeAReadWithAnEmptyTag` |
| 14. A node's first `Load` left unchecked | `TestABranchStandbyRestoresPastARefillInItsSource`, `TestAStandbyRestoresPastARefillInItsFirstLoad` |
| 15. A pass that read nothing left unchecked | `TestAStandbyWhoseNextIndexWasCollectedRestores` |
| 16. A take at the read that found the floor above | `TestAStandbyWhoseNextIndexWasCollectedRestores` |
| 17. `Begin`'s check removed | `TestATakeRightAfterARefusedOneOnABranchRestoresInBegin`, `TestATakeRightAfterARefusedOneRestoresInBegin`, `TestATakeRightAfterARefusedOneWithNoRefillBegins`, `TestTwoWriters` |
| 17b. `Begin` returning its load's error before its check | `TestATakeRightAfterARefusedOneOnABranchRestoresInBegin` |
| 18. `Begin` comparing the `loaded` its load reached | `TestATakeRightAfterARefusedOneRestoresInBegin` |
| 19. `Fork`'s check removed | `TestAForkRacingACollectionFails`, `TestAForkRightAfterThePinsAreListedFails` |
| 20. `Fork` comparing the floor with `through` | `TestAForkRacingACollectionFails`, `TestAForkRightAfterThePinsAreListedFails` |
| 21. `Fork` going on with a source that has no lock | `TestAForkOfASourceWithoutALockFails` |
| 22. A branch's checkpoint that deletes no pin | `TestABranchSharesNothingItWrites`, `TestASourceCollectsThePinnedCheckpointOnceTheBranchCheckpoints` |
| 22b. A branch that deletes its pin before it has a checkpoint of its own | `TestABranchKeepsItsPinUntilItHasACheckpoint` |
| 23. The node exiting at a first `Load` that fails | `TestANodeWhoseFirstLoadLosesItsCheckpointServes` |
| 24. A renewal's validity counted from its retry | `TestTheValidityCountsFromARenewalsFirstSend`, `TestTheValidityOfBeginsRenewalCountsFromItsFirstSend` |
| 24b. A renewal's validity counted from its retry: `Begin`'s own | `TestTheValidityOfBeginsRenewalCountsFromItsFirstSend` |

- **Eleven mutants about two writers, six of the deadlines, `d20` to `d25`, `d26`, `d27`, `d28` and `d30` pass the simulation's bound** and fail only the tests of the tables above, so their patches do not name it.
  Four of the eleven fail it at three departures:

| Mutant | Three departures |
| --- | --- |
| d07 | `1:fail,18:fail,31:pause`: A takes the lock and is paused at its read of segment 4 while B takes over and trims 2 to 4, and the read then finds nothing; A puts its term start there, and `Begin`'s renewal fences it, but the trim went one index past the checkpoint kept, so A's term start stays in a log that checkpoint is still read with |
| 24 | `8:lose,17:hold,35:pause`: the answer of `Begin`'s renewal is lost, its retry is held until its context ends, and the retry that settles it counts the lock's validity 350 ms late, so A, paused, still answers after B took over |
| 24b | `8:lose,16:hold,33:pause`: the same |
| d15 | `18:pause,47:resume=A1,50:fail`: B takes over while A is paused with an append to send and puts its term start at that index; A resumes, its append is refused, the read that would show B's segment fails, and A acknowledges its write |

- **Seven others were not found at three departures**, in the 43 to 59 % of them that ran in 30 minutes on 8 cores on 2026-12-12, before a write could be stranded:
  - 15 and 16 let a standby take the lock below its floor, and `Begin`'s own check of the floor then has the node restore before it serves, as their tests log; read in the code, no client can see them at any bound.
  - 12, 13, 14 and 18 lose a write: in each one's own tests a node serves without a write that was acknowledged.
    The shape of those tests is a stale writer's append in flight at the takeover, the successor's term start stranded at the same index, the append landing between its two tries, the stranded one landing after a collection, and a standby stalled before that index, at least one departure each.
  - 17b keeps a node from beginning on a branch whose source lacks a segment; the scenario has no branch, and `follow` returns no such error on a log of its own, so no bound shows it.

- **The journals' mutants**: 18 breaks of the journal contract, of `collected` and of `Fork`'s search, 26 with their variants, six more, `x1` to `x6`, of rules that the first tests missed, 29 more, `y1` to `y28`, that passed every test until a review of the whole branch tried them, and 86, `y30` to `y88`, of what the kit finds after a write not known, of its last sweep, of its sends and of the length of a name, each fail a test under `-race`; `y15`, `y18`, `y19` and ten of `y29` to `y38` broke the kit's account of its late writes and its tries, and went with them:

| Mutant | The tests it fails |
| --- | --- |
| n1. `follow` reads past an absent index | `TestALoadStopsAtAHoleBelowTheFloor` |
| n2. `collected` moved past a batch that did not wholly succeed | `TestACollectionCutShortGoesOnFromItsLastWholeBatch` |
| n3. `collected` taken from the lock's floor | `TestACollectionCutShortGoesOnFromItsLastWholeBatch` |
| n4a. A take that drops the lock's `collected` | `TestACollectionCutShortGoesOnFromItsLastWholeBatch`, `TestAStandbyThatKeptUpTrimsOneIntervalOnceItTakesOver` |
| n4b. A branch that starts below `through` | `TestABranchTrimsNothingThroughThrough` |
| n5. A collection that trims up to the lock's floor instead of `f` | `TestABranchKeepsItsPinUntilItHasACheckpoint`, `TestAForkRacingACollectionFails`, `TestAForkRightAfterThePinsAreListedFails` |
| n6. `Fork`'s search returning one past the end | `TestABranchKeepsItsPinUntilItHasACheckpoint`, `TestABranchOfASourceWithATakeoverBegins`, `TestABranchReadsItsSourceOnlyThroughThrough`, `TestABranchStandbyRestoresPastARefillInItsSource`, `TestABranchTrimsNothingThroughThrough`, `TestASourceCollectsThePinnedCheckpointOnceTheBranchCheckpoints`, `TestATakeRightAfterARefusedOneOnABranchRestoresInBegin`, `TestForkFindsTheEndOfItsSource` |
| n7. The S3 journal mapping a 409 to a refusal | `TestEachCallMapsEachAnswerByItsStatusAndCode` |
| n8. The DynamoDB journal mapping a throttle to a refusal | `TestAnAnswerNotKnownIsNeitherRefusedNorNotFound` |
| n9a. The gRPC client mapping `UNAVAILABLE` to a refusal | `TestAJournalsErrorCrossesAsASentinelOnlyFromTheCallThatOwnsIt`, `TestAProviderRestartedOnItsOwnStoreIsServedAgainAndOnAnotherIsRefused`, `TestEachCallNamingAnotherStoreIsNotRunAndIsNotKnown`, `TestTheClientTakesACodeOnlyFromTheCallThatOwnsIt`, `TestTheStoreCheckPassesOverServeAndLeavesNothing` |
| n9b. The gRPC client mapping `DEADLINE_EXCEEDED` to a refusal | `TestACallPastItsDeadlineIsNotKnown`, `TestTheClientTakesACodeOnlyFromTheCallThatOwnsIt` |
| n10a. The directory journal replacing without the `flock` | `TestACounterRaisedByReplaceThroughTwoRootsOfOneDirectoryEndsExact`, `TestAReplaceADeleteAndATrimWaitForTheLockOnTheirKeysOwnDirectoryThroughEitherRoot`, `TestTheKitPassesOnADirectory` |
| n10b. The directory journal replacing under a `flock` on the root | `TestACounterRaisedByReplaceThroughTwoRootsOfOneDirectoryEndsExact`, `TestAReplaceADeleteAndATrimWaitForTheLockOnTheirKeysOwnDirectoryThroughEitherRoot` |
| n11. The directory journal creating with `O_EXCL` on the key instead of a link | `TestACreateIsSeenWholeOrNotAtAll`, `TestACreateOrAReplaceWhoseStagingFileAnotherOpenSweptIsNotKnown`, `TestTheKitPassesOnADirectory` |
| n12. The probe skipping the replace of a missing key | `TestTheProbeFindsEachBrokenRule` |
| n13. The S3 journal taking a 404 without `NoSuchKey` as not found | `TestEachCallMapsEachAnswerByItsStatusAndCode` |
| n14. `Serve` sending the code of a status wrapped in a journal's error | `TestAJournalsErrorCrossesAsASentinelOnlyFromTheCallThatOwnsIt` |
| n15a. `Serve` running a read that names another store | `TestAProviderRestartedOnItsOwnStoreIsServedAgainAndOnAnotherIsRefused`, `TestEachCallNamingAnotherStoreIsNotRunAndIsNotKnown`, `TestTheStoreCheckPassesOverServeAndLeavesNothing` |
| n15b. `Serve` running a write that names another store | `TestAProviderRestartedOnItsOwnStoreIsServedAgainAndOnAnotherIsRefused`, `TestEachCallNamingAnotherStoreIsNotRunAndIsNotKnown`, `TestTheStoreCheckPassesOverServeAndLeavesNothing` |
| n16a. A streamed body shorter than its length taken as whole | `TestAReadWhoseBodyIsNotWholeIsNotKnown`, `TestAWriteWhoseBodyIsNotWholeIsNotRun` |
| n16b. An `OK` read with no first message taken as whole | `TestAReadWhoseBodyIsNotWholeIsNotKnown` |
| n17a. A take under an empty tag | `TestAnEmptyTagFromATakeIsNotKnown` |
| n17b. A renewal under an empty tag | `TestAnEmptyTagFromARenewalIsNotKnown` |
| n17c. `Acquire` taking the empty tag of its read of the lock | `TestAnEmptyTagFromAStandbysReadOfTheLockTakesNothing` |
| n17d. The read that settles a renewal taking an empty tag | `TestAnEmptyTagFromTheReadThatSettlesARenewalIsNotKnown` |
| n18. A branch's window on its source that runs past `through` | `TestABranchOfASourceWithATakeoverBegins`, `TestABranchReadsItsSourceOnlyThroughThrough`, `TestABranchStandbyRestoresPastARefillInItsSource` |
| x1. An append whose answer was lost, taken as another writer's | `TestAnAppendWhoseAnswerWasLostAfterItLandedIsTheWritersOwn` |
| x2. An index at or below `through` that the branch's source lacks, taken as the end of its log | `TestABranchWhoseSourceLacksAnIndexThroughThroughDoesNotServe` |
| x3. The probe not reading again after its refused replaces | `TestTheProbeFindsEachBrokenRule` |
| x4. A collection that goes on past a pin it cannot read | `TestACollectionThatCannotReadAPinDeletesNothing` |
| x5. `Fork` taking a read that failed for the end of the log | `TestAForkThatCannotReadItsSourcesLogFails` |
| x6. The probe taking a refusal that no call can answer as not known | `TestTheProbeFindsEachBrokenRule` |
| y1. `Open` taking a read of `root` that is not known as no root | `TestABranchWhoseRootReadFailsOnceIsStillABranch` |
| y2a. `Fork` taking a read of the source's lock that is not known as a floor of 0 | `TestAForkThatCannotReadItsSourcesLockFails` |
| y2b. `Fork` going on when its pin was not written | `TestAForkWhosePinIsNotWrittenFails` |
| y3. `Fork` creating the branch's root before its floor check | `TestAForkRacingACollectionFails`, `TestAForkRightAfterThePinsAreListedFails`, `TestAForkThatCannotReadItsSourcesLockFails` |
| y4. The probe removing what it wrote only after a pass | `TestTheProbeRemovesWhatItWroteOnAWayOutWithoutAVerdict` |
| y5. `follow` reading 64 indexes at once | `TestAPollAtTheEndOfTheLogReadsOneIndex` |
| y6a. `Fork` onto a prefix that holds a lock | `TestAForkOntoAPrefixThatHoldsALockFailsAndWritesNothing`, `TestAForkThatCannotReadTheBranchsLockFailsAndWritesNothing` |
| y6b. `Fork` taking a read of the branch's lock that is not known as no lock | `TestAForkThatCannotReadTheBranchsLockFailsAndWritesNothing` |
| y6c. `Fork` taking an empty prefix for the branch | `TestAForkToAnEmptyPrefixIsRefused` |
| y7. The probe's cleanup without its bound | `TestTheProbeReturnsWithinTheLocksValidityOnceCancelledOnAJournalThatStopsAnswering` |
| y10. The client taking a `NOT_FOUND` after a read's header as not found | `TestAReadWhoseBodyIsNotWholeIsNotKnown` |
| y11. `Serve` returning before its handlers | `TestServeReturnsOnlyOnceEveryHandlerHasReturned` |
| y12. The kit's `cancelled-calls` without its second pass | `TestEachBrokenJournalFailsItsCheck` |
| y13. `remote.Test`'s cleanup without its bound | `TestTheStoreChecksCleanupEndsWithinItsBound` |
| y14. `Dial` accepting a provider that names no store | `TestDialRefusesAProviderThatNamesNoStore` |
| y16. `kitva run` waiting on a provider that names no store | `TestAgainStopsAtOnceOnAnErrorNoWaitMends` |
| y17. The kit writing a name outside the contract's | `TestTheKitSendsOnlyNamesOfTheContractAndTheLongestItAllows` |
| y20. The directory journal listing without a check of its root | `TestARootRemovedUnderAnOpenJournalAnswersEveryCallNotKnown` |
| y21. DynamoDB taking a body its bucket cannot give as not found | `TestABodyTheBucketCannotGiveIsNotKnown` |
| y22. DynamoDB writing the item of a body whose create is not known | `TestABodyWhoseCreateIsNotKnownWritesNoItem` |
| y23. `kitva run` returning the error of a wait that was stopped | `TestRunStoppedWhileItWaitsForItsJournalReturnsNil` |
| y24. `Parse` taking a prefix with a name no journal is asked to hold | `TestParseRefusesAPrefixWithANameNoJournalIsAskedToHold` |
| y25a. The probe's cleanup on its caller's context | `TestTheProbeRemovesWhatItWroteOnceItsContextHasEnded` |
| y25b. The probe's cleanup under a bound of zero | `TestTheProbeRemovesWhatItWroteOnceItsContextHasEnded` |
| y25c. The probe's cleanup of two of its five keys and no entry | `TestTheProbeRemovesWhatItWroteOnAWayOutWithoutAVerdict`, `TestTheProbeRemovesWhatItWroteOnceItsContextHasEnded` |
| y25d. The probe's cleanup without its trim | `TestTheProbeRemovesWhatItWroteOnAWayOutWithoutAVerdict`, `TestTheProbeRemovesWhatItWroteOnceItsContextHasEnded` |
| y26. The directory journal checking its root only after an empty listing | `TestARootRenamedAwayAnswersNothingAsMissingThatTheDirectoryAtItsPathHolds` |
| y27. `Parse` checking a prefix's names on `file://` only | `TestParseRefusesAPrefixWithANameNoJournalIsAskedToHold` |
| y28. The kit's `absent-deletes` reading only two of the five names it removed beside a live one | `TestEachBrokenJournalFailsItsCheck` |
| y30. What a check finds with every write answered recorded as an error | `TestEachBrokenJournalFailsItsCheck`, `TestACheckThatFailsAfterAReadNotKnownEndsWithItsRule` |
| y32. What a check finds after a write not known keeping its rule | `TestACheckThatFailsAfterAWriteNotKnownEndsWithErrorAndWhatItFound`, `TestNoCheckEndsWithARuleWhereItsWritesNotKnownLandLater` |
| y34. The kit not noting a write not known: a create, a replace, an append, a delete, a trim | `TestOutcomesEndsWithErrorWhereOneKindOfItsWritesNotKnownLandsLater`, `TestAJournalThatBreaksARuleBesideWritesNotKnownFailsItsCheck` |
| y35. The last sweep taking only the checks with a write noted not known | `TestWritesNotKnownThatLandAfterTheirChecksCleanupAreRemovedAfterTheLastCheck`, `TestACancelledWriteThatLandsAfterItsChecksCleanupIsRemovedAfterTheLastCheck` |
| y39a. `outcomes` creating nothing after its last delete | `TestEachBrokenJournalFailsItsCheck` |
| y39b. `outcomes` appending nothing after its last trim | `TestEachBrokenJournalFailsItsCheck` |
| y40a. `Parse` taking a prefix of any length | `TestParseRefusesAPrefixLongerThanASegmentMayBe` |
| y40b. `Parse` taking a prefix of 101 bytes | `TestParseRefusesAPrefixLongerThanASegmentMayBe` |
| y40c. `Parse` refusing a prefix of 100 bytes | `TestParseRefusesAPrefixLongerThanASegmentMayBe` |
| y40d. `Parse` bounding a prefix on `file://` only | `TestParseRefusesAPrefixLongerThanASegmentMayBe` |
| y41a. The kit's longest key one byte short | `TestTheKitSendsOnlyNamesOfTheContractAndTheLongestItAllows` |
| y41b. The kit's longest log's name one byte short | `TestTheKitSendsOnlyNamesOfTheContractAndTheLongestItAllows` |
| y41c. The kit's long names ending in a segment of 10 bytes | `TestEachBrokenJournalFailsItsCheck` |
| y42a. `names-of-300-bytes` writing no log | `TestEachBrokenJournalFailsItsCheck` |
| y42b. `names-of-300-bytes` writing no key | `TestEachBrokenJournalFailsItsCheck` |
| y43. The kit not running `names-of-300-bytes` | `TestEachBrokenJournalFailsItsCheck`, `TestEveryCheckHasARow` |
| y44a. A segment of 101 bytes | `TestParseRefusesAPrefixLongerThanASegmentMayBe`, `TestTheKitSendsOnlyNamesOfTheContractAndTheLongestItAllows` |
| y44b. A name of 301 bytes | `TestTheKitSendsOnlyNamesOfTheContractAndTheLongestItAllows` |
| y45a. The kit's long names without the fix for one byte left over | `TestALongNameIsExactUnderADirectoryOfAnyLength` |
| y45b. The kit's long names in lower case | `TestALongNameIsExactUnderADirectoryOfAnyLength`, `TestTheKitSendsOnlyNamesOfTheContractAndTheLongestItAllows` |
| y46. The kit's long pairs differing ten bytes before their end | `TestEachBrokenJournalFailsItsCheck` |
| y47a. `names-of-300-bytes` listing nothing | `TestEachBrokenJournalFailsItsCheck` |
| y47b. `names-of-300-bytes` replacing nothing | `TestEachBrokenJournalFailsItsCheck` |
| y47c. `names-of-300-bytes` deleting nothing | `TestEachBrokenJournalFailsItsCheck` |
| y47d. `names-of-300-bytes` trimming nothing | `TestEachBrokenJournalFailsItsCheck` |
| y48. `Parse` naming another bound in its refusal | `TestParseRefusesAPrefixLongerThanASegmentMayBe` |
| y49a. `outcomes` reading nothing after its create of a key deleted | `TestEachBrokenJournalFailsItsCheck` |
| y49b. `outcomes` reading nothing after its append at an index trimmed | `TestEachBrokenJournalFailsItsCheck` |
| y50a. The last sweep taking only the first check | `TestWritesNotKnownThatLandAfterTheirChecksCleanupAreRemovedAfterTheLastCheck`, `TestWhatTheKitCannotDeleteIsReportedOnceUnderItsCheck` |
| y50b. The last sweep taking only the last check | `TestWritesNotKnownThatLandAfterTheirChecksCleanupAreRemovedAfterTheLastCheck`, `TestACancelledWriteThatLandsAfterItsChecksCleanupIsRemovedAfterTheLastCheck` |
| y51. `Test` putting what is left under its first check | `TestWhatTheKitCannotDeleteIsReportedOnceUnderItsCheck` |
| y52. A check reporting what its own cleanup left too | `TestWhatTheKitCannotDeleteIsReportedOnceUnderItsCheck`, `TestACleanupThatStillFailsNamesTheDirectoryAndWhatMayBeLeftThere` |
| y53. A read not known noted as a write | `TestACheckThatFailsAfterAReadNotKnownEndsWithItsRule` |
| y54. An error after a write not known held in another | `TestAWriteStillNotKnownAfterItsLastSendEndsItsCheckWithThatError` |
| y55. The last sweep reporting again what a check found | `TestWhatTheKitCannotDeleteIsReportedOnceUnderItsCheck`, `TestACleanupThatStillFailsNamesTheDirectoryAndWhatMayBeLeftThere` |
| y56a. `Test` not deleting once more | `TestACancelledWriteThatLandsAfterItsChecksCleanupIsRemovedAfterTheLastCheck`, `TestWhatTheKitCannotDeleteIsReportedOnceUnderItsCheck` |
| y56b. `Run` not deleting once more | `TestACancelledWriteThatLandsAfterItsChecksCleanupIsRemovedAfterTheLastCheck` |
| y58a. `settle` noting a write not known | `TestTheRacesOfSettledWritesKeepTheirRuleAfterAWriteNotKnown` |
| y58b. `raise` noting a replace not known | `TestTheRacesOfSettledWritesKeepTheirRuleAfterAWriteNotKnown` |
| y59. `Run` logging what the last sweep left | `TestRunFailsOnItsOwnTestWithWhatTheKitCouldNotDeleteOfEachCheck` |
| y60. `Test` dropping what is left of a check that failed | `TestWhatTheKitCannotDeleteIsReportedOnceUnderItsCheck` |
| y61a. `Test` deleting each check again right after it | `TestACancelledWriteThatLandsAfterItsChecksCleanupIsRemovedAfterTheLastCheck` |
| y61b. `Run` deleting each check again right after it | `TestACancelledWriteThatLandsAfterItsChecksCleanupIsRemovedAfterTheLastCheck` |
| y62a. `outcomes` reading its create again through its writer | `TestEachBrokenJournalFailsItsCheck` |
| y62b. `outcomes` reading its append again through its writer | `TestEachBrokenJournalFailsItsCheck` |
| y63a. `Run` reporting the last sweep in its last check | `TestRunFailsOnItsOwnTestWithWhatTheKitCouldNotDeleteOfEachCheck` |
| y63b. `Run` stopping at the first line the last sweep left | `TestRunFailsOnItsOwnTestWithWhatTheKitCouldNotDeleteOfEachCheck` |
| y64. The cleanup ending with its check's context | `TestRunRemovesWhatItWroteFromAJournalThatAnswersAnEndedContextWithItsError` |
| y65. `settle` reading nothing after a write not known | `TestTheRacesOfSettledWritesPassWhereEachWriteLandsAndAnswersNotKnown` |
| y66a. `settle` sending five times | `TestACallNeverAnsweredIsSentFourTimesWithAPauseThatDoubles` |
| y66b. `raise` sending five times | `TestACallNeverAnsweredIsSentFourTimesWithAPauseThatDoubles` |
| y66c. `again` sending five times | `TestACallNeverAnsweredIsSentFourTimesWithAPauseThatDoubles` |
| y66d. `settle` reading at once after a write not known | `TestACallNeverAnsweredIsSentFourTimesWithAPauseThatDoubles` |
| y67. A call sent though its context ended | `TestEveryCheckEndsWithErrorOnceItsContextHasEnded` |
| y69a. `again` pausing 20 ms before every send | `TestACallNeverAnsweredIsSentFourTimesWithAPauseThatDoubles` |
| y69b. `settle` pausing 20 ms before every send | `TestACallNeverAnsweredIsSentFourTimesWithAPauseThatDoubles` |
| y69c. `raise` pausing 20 ms before every send | `TestACallNeverAnsweredIsSentFourTimesWithAPauseThatDoubles` |
| y70. A call whose context ended in its pause reported as not known after four sends | `TestACallWhoseContextEndsInItsPauseEndsItsCheckAtOnceWithThatEnd` |
| y71a. A check removing what it wrote after its journal's panic | `TestTestRemovesNothingAfterAJournalEndsTheGoroutineOfACheck`, `TestRunRemovesNothingAfterAJournalEndsTheGoroutineOfACheck` |
| y71b. `Test` deleting once more after a journal's panic | `TestTestRemovesNothingAfterAJournalEndsTheGoroutineOfACheck` |
| y71c. `Run` deleting once more after a journal's panic | `TestRunRemovesNothingAfterAJournalEndsTheGoroutineOfACheck` |
| y72. `readers-beside-replaces` waiting for its readers after a journal's panic | `TestReadersBesideReplacesWaitsForNoReaderAndRemovesNothingAfterAJournalEndsItsWriterUnderItsOwnLock` |
| y73. `spawn` recovering a journal's panic | `TestAJournalsPanicInAGoroutineACheckStartedEndsTheProcessAndNothingIsRemovedAfterIt` |
| y74a. A check dropping a panic of its own cleanup | `TestAJournalsPanicInACleanupReachesTheCallerAndNothingIsRemovedAfterIt` |
| y74b. The last sweep going on past a panic | `TestAJournalsPanicInACleanupReachesTheCallerAndNothingIsRemovedAfterIt` |
| y75. `Run` deleting once more only when no check failed | `TestRunFailsOnItsOwnTestWithWhatTheKitCouldNotDeleteOfEachCheck` |
| y76. `Run` deleting once more by `defer` | `TestRunRemovesNothingAfterAJournalEndsTheGoroutineOfACheck` |
| y77a. `again` tripling its pause | `TestACallNeverAnsweredIsSentFourTimesWithAPauseThatDoubles` |
| y77b. `again` pausing 40 ms first | `TestACallNeverAnsweredIsSentFourTimesWithAPauseThatDoubles` |
| y77c. `settle` tripling its pause | `TestACallNeverAnsweredIsSentFourTimesWithAPauseThatDoubles` |
| y77d. `raise` tripling its pause | `TestACallNeverAnsweredIsSentFourTimesWithAPauseThatDoubles` |
| y78. A pause outlasting its context | `TestACallWhoseContextEndsInItsPauseEndsItsCheckAtOnceWithThatEnd` |
| y79. `readers-beside-replaces` waiting for its readers after a `Goexit` | `TestReadersBesideReplacesWaitsForNoReaderAndRemovesNothingAfterAJournalEndsItsWriterUnderItsOwnLock` |
| y80. The last sweep going on past a panic and passing it on at its end | `TestAJournalsPanicInACleanupReachesTheCallerAndNothingIsRemovedAfterIt` |
| y81. A check whose cleanup panics deleting every check once more | `TestAJournalsPanicInACleanupReachesTheCallerAndNothingIsRemovedAfterIt` |
| y82. The first pause being 40 ms | `TestACallNeverAnsweredIsSentFourTimesWithAPauseThatDoubles` |
| y83. A panic in a goroutine a check started passed on in the check's own | `TestAJournalsPanicInAGoroutineACheckStartedEndsTheProcessAndNothingIsRemovedAfterIt` |
| y84. `Run`'s last sweep going on past a panic | `TestAJournalsPanicInRunsLastSweepReachesTheCallerAndNothingIsRemovedAfterIt` |
| y85. `spawn` deleting its check's keys before it passes a panic on | `TestAJournalsPanicInAGoroutineACheckStartedEndsTheProcessAndNothingIsRemovedAfterIt` |
| y86. `try` passing on an error of the kit's own for a journal's panic | `TestTestRemovesNothingAfterAJournalEndsTheGoroutineOfACheck`, `TestReadersBesideReplacesWaitsForNoReaderAndRemovesNothingAfterAJournalEndsItsWriterUnderItsOwnLock` |
| y87. `readers-beside-replaces` waiting 3 s for its readers after a journal ends its writer | `TestReadersBesideReplacesWaitsForNoReaderAndRemovesNothingAfterAJournalEndsItsWriterUnderItsOwnLock` |
| y88. `readers-beside-replaces` cleaning up before it passes a panic on | `TestReadersBesideReplacesWaitsForNoReaderAndRemovesNothingAfterAJournalEndsItsWriterUnderItsOwnLock` |

- **The stores' clients' mutants** ([journals](journals.md)): a break of each rule whose loss no answer would show, each in `test/mutants/patches` under its number:

| Mutant | The patch | The tests it fails |
| --- | --- | --- |
| a01. The idle connections kept when a call runs out of time before its answer | `a01-idle-connections-kept-after-a-call-cut-before-its-answer` | `TestOnlyACallThatRunsOutOfTimeClosesTheIdleConnections` |
| a02. The idle connections kept when a call runs out of time within its body | `a02-idle-connections-kept-after-a-call-cut-within-its-body` | `TestOnlyACallThatRunsOutOfTimeClosesTheIdleConnections` |
| a03. The idle connections closed by a call that was cancelled | `a03-idle-connections-closed-by-a-cancellation` | `TestOnlyACallThatRunsOutOfTimeClosesTheIdleConnections` |
| a04. HTTP/2 spoken to a store or a source of credentials that offers it | `a04-http2-to-a-store-that-offers-it` | `TestASourceOfCredentialsThatOffersHTTP2IsSpokenToInHTTP1`, `TestATableThatOffersHTTP2IsSpokenToInHTTP1UnderTheEnvironmentsCABundle`, `TestAStoreThatOffersHTTP2IsSpokenToInHTTP1UnderTheEnvironmentsCABundle` |
| a05. The DynamoDB journal's trims sent through the SDK's own client | `a05-the-trims-on-the-sdks-own-client` | `TestBothClientsSendTheirRequestsThroughAwsclients` |
| a06. A redirect followed | `a06-a-redirect-followed` | `TestNoRedirectIsFollowed` |
| a07. A request for credentials without a deadline | `a07-a-request-for-credentials-without-a-deadline` | `TestARequestForCredentialsThatIsNeverAnsweredIsSentAgain` |
| a08. The sources of ECS and EKS Pod Identity on a client of their own | `a08-the-container-sources-on-a-client-of-their-own` | `TestARequestForCredentialsThatIsNeverAnsweredIsSentAgain` |
| a09. S3 Express's session asked for under the call that found it ending | `a09-a-session-asked-for-under-its-call` | `TestTheCallsOfASessionsLastMinuteAskForTheNextOnceAndNoneOfThemCutsIt` |
| a10. S3 Express's session asked for without a deadline | `a10-a-session-asked-for-without-a-deadline` | `TestASessionThatIsNeverAnsweredIsAskedForAgain` |
| a11. S3 Express's session asked for by each call of its last minute | `a11-a-session-asked-for-by-each-call` | `TestTheCallsOfASessionsLastMinuteAskForTheNextOnceAndNoneOfThemCutsIt` |
| a12. A delete of a body that no item names without a deadline | `a12-a-delete-of-a-body-without-a-deadline` | `TestADeleteOfABodyOutlivesItsCallAndGivesUpOnABucketThatNeverAnswers` |
| a13. `Dial` waiting for `Info` without a deadline | `a13-info-without-a-deadline` | `TestDialWaitsForInfoHalfAMinuteAtMost` |
| a14. The DynamoDB journal's config loaded as the SDK does | `a14-the-dynamodb-journal-on-a-config-of-the-sdks-own` | `TestATableThatOffersHTTP2IsSpokenToInHTTP1UnderTheEnvironmentsCABundle` |
| a15. The S3 journal's config loaded as the SDK does | `a15-the-s3-journal-on-a-config-of-the-sdks-own` | `TestAStoreThatOffersHTTP2IsSpokenToInHTTP1UnderTheEnvironmentsCABundle` |

- **Serving `kube-apiserver` and k3s** ([serving Kubernetes](serving-kubernetes.md)): 37 breaks of TLS from files, `t1` to `t11`, of `RangeStream` and the reads it shares with `Range`, `r1` to `r15`, and of `/metrics` and `/livez`, `m1` to `m11`, each fail a test under `-race`:

| Mutant | The tests it fails |
| --- | --- |
| t1. The certificate loaded once at the start and never again | `TestRunFailsAHandshakeWhoseFilesCannotBeReadAndLogsItAtWarning`, `TestRunServesACertificateReplacedOnDiskAtTheNextHandshakeToAClientThatDialsAnIPAddress` |
| t2. `Certificates` filled at the start beside `GetCertificate` | `TestRunFailsAHandshakeWhoseFilesCannotBeReadAndLogsItAtWarning`, `TestRunServesACertificateReplacedOnDiskAtTheNextHandshakeToAClientThatDialsAnIPAddress` |
| t3. `-trusted-ca-file` given and no client certificate required | `TestRunWithTrustedCAFileRefusesAClientWithoutACertificateAndOneAnotherCASigned` |
| t4. `ClientCAs` left empty | `TestRunFailsAHandshakeWhoseFilesCannotBeReadAndLogsItAtWarning`, `TestRunOverTLSServesAClientWhoseCertificateItsCASignedReadsWritesAndWatches`, `TestRunServesACertificateReplacedOnDiskAtTheNextHandshakeToAClientThatDialsAnIPAddress`, `TestRunWithTrustedCAFileRefusesAClientWithoutACertificateAndOneAnotherCASigned` |
| t5. `-client-cert-auth` alone requiring no certificate | `TestRunWithClientCertAuthAloneRefusesAClientWithoutACertificateAndOneTheSystemDoesNotTrust` |
| t6. `-cert-file` and `-key-file` alone serving plain text | `TestRunWithCertFileAndKeyFileAloneServesTLSToAClientWithoutACertificateAndRefusesPlainText` |
| t7. A client certificate always required | `TestRunWithCertFileAndKeyFileAloneServesTLSToAClientWithoutACertificateAndRefusesPlainText` |
| t8. `-client-cert-auth` alone trusting no root | `TestRunWithClientCertAuthAloneServesAClientWhoseCertificateTheSystemsRootsVerify` |
| t9. A CA file's blocks that do not parse skipped | `TestRunRefusesTLSFlagsItCannotServeAndNamesTheFlag` |
| t10. A CA file with no certificate served | `TestRunRefusesTLSFlagsItCannotServeAndNamesTheFlag` |
| t11. The tests' `//go:debug x509usefallbackroots=1` removed | `TestRunWithClientCertAuthAloneServesAClientWhoseCertificateTheSystemsRootsVerify` |
| r1. The header on the first chunk and not the last | `TestALargeRangeStreamsInChunksUpToTheBound` |
| r2. `count` as the number of keys sent | `TestARangeStreamServesKeyOrderAscendingAsEtcdDoes`, `TestAnEmptyRangeOrACountStreamsOneChunkWithTheHeader`, `TestTheSameAnswersAsEtcd` |
| r3. `more` dropped | `TestARangeStreamServesKeyOrderAscendingAsEtcdDoes`, `TestTheSameAnswersAsEtcd` |
| r4. Each chunk read afresh at the newest revision | `TestAStreamReadSlowlyIsTheStateAtItsStart` |
| r5. An empty range answered with no chunk | `TestAnEmptyRangeOrACountStreamsOneChunkWithTheHeader`, `TestTheSameAnswersAsEtcd` |
| r6. A pinned read's header carrying the pinned revision | `TestTheSameAnswersAsEtcd` |
| r7. A custom sort served | `TestARangeStreamRefusesATargetOtherThanTheKeyWithNoOrderAsACustomSort`, `TestARangeStreamRefusesWhatEtcdRefuses` |
| r8. `serving()` not asked | `TestARangeStreamOnANodeWhoseLockRanOutAnswersNoLeader` |
| r9. The revision's check not asked | `TestTheSameAnswersAsEtcd` |
| r10. A cut before a chunk's first key when that key alone is past the bound | `TestALargeRangeStreamsInChunksUpToTheBound` |
| r11. Sort order none with a target other than the key served | `TestARangeStreamRefusesATargetOtherThanTheKeyWithNoOrderAsACustomSort` |
| r12. A negative limit taken as a limit | `TestTheSameAnswersAsEtcd` |
| r13. A negative revision answered as compacted | `TestTheSameAnswersAsEtcd` |
| r14. Sort order ascend with target key refused | `TestARangeStreamServesKeyOrderAscendingAsEtcdDoes` |
| r15. A negative revision checked as the newest but read at itself | `TestTheSameAnswersAsEtcd` |
| m1. `/livez` answering as `/readyz` | `TestAStandbyAnswersLivezButNotReadyzAndIsNotTheWriter`, `TestRunWaitsUnreadyForAProviderStartedSecondAndThenServes` |
| m2. The gRPC metrics not registered | `TestMetricsParseAndHoldEveryNameOfTheNodeTheJournalAndTheCallsMade` |
| m3. `kitva_writer` counting a standby as the writer | `TestAStandbyAnswersLivezButNotReadyzAndIsNotTheWriter` |
| m4. Stream calls not counted | `TestMetricsParseAndHoldEveryNameOfTheNodeTheJournalAndTheCallsMade` |
| m5. `/livez` answering without reading the state | `TestLivezAnswersUnavailableWhenTheStateStaysLockedUntilTheRequestEnds` |
| m6. `kitva_bucket_seconds` in milliseconds | `TestARequestIsTimedInSecondsIntoTheBucketsFromTheFirstBoundAboveItsTime` |
| m7. `kitva_revision` and `kitva_keys` swapped | `TestTheNodesGaugesHoldTheNodesOwnValues` |
| m8. `kitva_term` holding the log index | `TestTheNodesGaugesHoldTheNodesOwnValues` |
| m9. `/livez` not waiting for the state's lock | `TestLivezWaitsForTheStateAndAnswersOKOnceItIsReleased` |
| m10. `/livez` answering 200 when the request ends | `TestLivezAnswersUnavailableWhenTheStateStaysLockedUntilTheRequestEnds` |
| m11. `/livez` reading whether the node serves, which does not take the state's lock, in place of the state | `TestLivezAnswersUnavailableWhenTheStateStaysLockedUntilTheRequestEnds` |

## Why

- **The risk of Kitva is correctness and not speed.**
  Its own tests run in its test binary with a journal that fails on command, and the suites etcd and Kubernetes run on etcd drive its binary.
- **The API's shapes change between minors**: the `kubernetes` client interface and `RangeStream` are newer than kine's matcher ([kine's `pkg/server`](https://github.com/k3s-io/kine/tree/f82bd25164a393b333815f41746ef89de0d5ae20/pkg/server) answers by matching `create.go`, `update.go`, `delete.go`).
  An implementation of what etcd defines, checked against etcd, needs no list of shapes to keep current.
- **The tests found faults before any lab run did**: a stop in order that never released the lock, since handlers waited on proposals nobody would answer; a keys-only range that carried the lease and a revoked lease's keys deleted in map order where etcd sorts them; an empty instance that answered revision 0 where etcd answers 1.
- **etcd's traffic and validator found what Kitva's own tests missed**: every robustness profile failed within seconds on a watch from a revision not yet reached, which got the events below its start, and runs checked against etcd's model showed a compaction that took effect before its batch was durable, and a start that lost the compacted revision or put it at its checkpoint's; the harness then found a lease revoke answered above its own revision, and collections that queued one per checkpoint behind the renewals.

## Rejected

- **Matching request shapes**, as kine does.

## Consequences

- **Not built yet**: the lab's scenarios every night for a week at each release.
- **Upstream's suites are pinned and changed in one place each**: the storage tests change upstream only by the swapped file, whose original `test/storage/pins.go` pins by its SHA-256 beside the number of tests each package lists, and a version bump goes through `make storage-bump`, which prints the hash and the numbers to pin when they changed; the robustness tests use etcd's packages as they are; the conformance run takes kind and hydrophone at the versions of its `go.mod`, kind's default node image, whose tag a unit test requires to be the pinned Kubernetes version, and the suite's list of specs by its SHA-256.
  No suite lists a failure as expected: a failure of the storage tests, the robustness tests or the conformance run is fixed.
- **Three of etcd's harness's limits are worked around** ([todo.md](../../todo.md)): its validator keeps a failed transaction as persisted when any of its operations has a persisted count, unique or not, which made porcupine time out, so the adapter drops a failed transaction that is unique by etcd's `isUniqueTxn` and none of whose unique operations persisted; its watch collector ignores its context, so it is left behind when it has not caught up a minute after the traffic; and its patch cannot place a failed delete that persisted, so a validation of one process's history with such deletes outgrew the private runner's 7 GiB, and was not tried on the public one's 16 GB, and the draw leaves out the two failpoints that make them unless one is named.
- **The nightly suites run on demand, on a pull request that changes them, the robustness, conformance and mutants runs also on one that changes the Makefile and the mutants and simulation runs on one that changes the simulation, and every night**, never on one that changes only Kitva's code; the robustness tests' failpoints keep a lone writer's faults to 500 ms, below its lock, since longer ones made validations of up to 21 minutes, past 21 GB within their first 3 minutes, more than a runner holds.
- **The tests run on the memory journal by default**; `KITVA_TEST_JOURNAL`, a URL as `-journal` takes it, runs the server's tests and the kit on that journal instead, each server test under a prefix of its own, `test/<time>/<test name>/`.
  A run leaves those objects where they are, since the contract lists no log and so nothing can clear one.
  `KITVA_TEST_SCALE` multiplies the lock's times for a journal a network away, and `KITVA_TEST_LOG` shows the server's log.
  CI runs `make test` a second time on a directory, `file://` in the runner's temporary directory.
  The DynamoDB journal's own test runs only when `KITVA_TEST_JOURNAL` is a `dynamodb://` URL.
- **No test names a filesystem, and none reaches AWS**: the directory journal's tests run on whatever filesystem holds the temporary directory, and the S3 and DynamoDB journals are tested against fakes of their stores only.
  The kit and the server's suite on a real S3 or DynamoDB can be run with `KITVA_TEST_JOURNAL`, which no test or CI job does.

## Code

- `internal/server/differential_test.go` — `TestTheSameAnswersAsEtcd`; `internal/server/linearizable_test.go` — `TestLinearizableAcrossTakeovers`.
- `internal/server/twowriters_test.go` — `TestTwoWriters`: the two processes, their clients and readers, and the checks.
- `internal/server/takeover_test.go` — the takeover, checkpoint and branch tests; `internal/server/lapse_test.go` — what a lapsed lock and a stuck writer refuse, and the read after another writer's write, whose history porcupine checks; `internal/server/harness_test.go` — nodes that start, stop and die, the journal's faults, and `KITVA_TEST_JOURNAL`, `KITVA_TEST_SCALE` and `KITVA_TEST_LOG`.
- `internal/journals/mem/mem.go` — the journal in memory, with `Before` and `After` hooks that fail a call or lose its answer, and `internal/journals/mem/mem_test.go` with `TestTheKitPassesOnTheMemoryJournal`.
- `internal/ledger/harness_test.go` — the wrapper that holds, strands or loses a ledger's call, and fails the test on one with no deadline; `internal/sim/shared.go` — `Shared`, the shared journal's checks of the floor on every trim, of the tag on every replace and of a branch's `through` on every pin deleted.
- `internal/sim/` — the gate on every journal call of a process, the scheduler, the search of every schedule within a bound of departures, the trace and the replay; `internal/sim/sim_test.go`, `gate_test.go` and `explore_test.go` — the harness's own tests, the last of which runs `Explore` in a child process.
- `journal/journaltest/` — the kit; `journal/journaltest/journaltest_test.go` — `TestEveryCheckHasARow`, `TestEachBrokenJournalFailsItsCheck`, `TestTheKitPassesWholeOnTheMemoryJournalWithTwoClientsOfOneStore`; `internal/journals/env_test.go` — `TestTheKitPassesOnTheJournalOfTheEnvironment`.
- `test/mutants/mutants_test.go` — `TestMutants`, behind the tag `mutants`, `TestTheVerdictOfAGoTestRun` and `TestAPatchHeaderNamesWhatItBreaksAndWhatMustFail`; `test/mutants/patches/` — the patches.
- `internal/ledger/probe_test.go` — `TestTheProbeFindsEachBrokenRule`, `TestTheProbePassesWhereItsOwnWritesExplainAnAnswer`, `TestTheProbeGivesNoVerdictWhereItsOwnWritesMayExplainAnAnswer`.
- `internal/ledger/checkpoint_test.go` — `TestAStaleCreateCannotRecreateACollectedSegment`, `TestAStaleCreateMeetsAKeptTermStart`, `TestATermStartIsKeptAfterARestartFromAHeader`, `TestATermStartAtTheCheckpointsIndexIsKept`, `TestATermStartLearnedByFollowingIsKept`, `TestAStaleCollectorDeletesNothing`, `TestACollectionWaitsForARenewalAskedAfterItsFloor`.
- `internal/ledger/lock_test.go` — `TestARenewalLostWhileTheFloorRisesKeepsTheFloor`, `TestEveryWriteOfTheLockCarriesTheFloor`, `TestTheValidityCountsFromARenewalsFirstSend`, `TestTheValidityOfBeginsRenewalCountsFromItsFirstSend`.
- `internal/ledger/log_test.go` — `TestASuccessorPausedInBeginDoesNotServe`, `TestASuccessorWhoseConfirmationIsNotKnownDoesNotServe`, `TestAStandbyRestoresPastARefillInItsLastPass`, `TestAStandbyRestoresPastARefillInItsFirstLoad`, `TestAStandbyRestoresPastARefillBeforeAFailedRead`, `TestAStandbyWhoseNextIndexWasCollectedRestores`, `TestATakeRightAfterARefusedOneRestoresInBegin`, `TestATakeRightAfterARefusedOneWithNoRefillBegins`.
- `internal/ledger/branch_test.go` — `TestABranchStandbyRestoresPastARefillInItsSource`, `TestAForkRacingACollectionFails`, `TestAForkRightAfterThePinsAreListedFails`, `TestAForkOfASourceWithoutALockFails`, `TestABranchOfASourceWithATakeoverBegins`, `TestASourceCollectsThePinnedCheckpointOnceTheBranchCheckpoints`, `TestABranchKeepsItsPinUntilItHasACheckpoint`.
- `lab/` — the scenarios against a real `kube-apiserver`, a kubelet and a journal on a bucket or a volume.
- `test/storage/storage_test.go` — `TestStorage`, behind the tag `storage`; `test/storage/checks.go` — the checks of a run, `test/storage/pins.go` — what the version pins, `test/storage/bump/` — `make storage-bump`; `test/storage/testserver/test_server.go` — the swapped `RunEtcd`.
- `test/robustness/` — `store.go`, the switches and the record; `front.go`; `cluster.go`; `persisted.go`, the persisted requests; `filter.go`, the dropped transactions; `failpoint.go`; `scenario.go`, `Run`; `robustness_test.go`, `TestRobustness`.
- `test/conformance/conformance_test.go` — `TestConformance`, the run, and `TestCleanup`, what bears the id of a run that was stopped; `checks_test.go` — the checks, and `TestCheck`, the checks of a run's artifacts again; `harness_test.go` — the commands and the cleanup; `main_test.go` — `TestMain`, which fixes the kubeconfig and takes SIGPIPE; `broken_test.go` — the checks against planted failures; `commands_test.go` — the commands' arguments, and their order and the kubeconfig they see on fakes.
