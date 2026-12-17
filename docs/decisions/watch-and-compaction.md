# Each watch stream has one queue filled under the lock that makes a revision visible, and history lives in memory back to the oldest revision held

Decided 2026-12-07, changed 2026-12-10, 2026-12-14 and 2026-12-17.
Built; `internal/server/watch.go`, `internal/server/kv.go` and `internal/mvcc` hold it.

## Decision

- **History.**
  The state keeps every version of every key back to the oldest revision it holds, and the list of events of every revision after it, each event pointing at the same key-values the state holds.
  The oldest revision held is the compacted revision, or the revision of the checkpoint a start restored if that is later.
  A watch from any revision after it is answered from that list, then from the commits as they come.
- **Order.**
  Each gRPC stream has one queue.
  A commit fills it under the server's lock, in the log's order; a progress request and the periodic progress notifications put their answers on the same queue under the same lock, so a progress answer cannot overtake an event.
- **A watch keeps the revision it asked to start from**, none for a watch from now, as etcd's does.
  No event below it is sent, no periodic progress goes to it while the visible revision is below it, and a progress request, which is for the whole stream, is dropped while the visible revision is below the start of any watch of the stream: no answer comes then or later, as etcd v3.7.0 drops it.
  A watch from now has no start, so it gets progress on an idle store.
- **`prev_kv` is always known**: compaction keeps the newest version at or under the compacted revision, which is the predecessor of any later event.
- **A slow watcher.**
  A stream more than 2^20 responses behind is ended with `ResourceExhausted`; etcd's client opens another and resumes each watch after the last revision it received, which the history can serve.
- **`Compact(rev)` goes through the committer and is a record of the log**, at its place in its segment, after the writes evaluated before it ([the log and the revision](the-log-and-the-revision.md)).
  It is refused above the revision evaluated so far, and at or below the compacted revision or a compaction accepted earlier in the same segment.
  It takes effect once its segment is durable, under the lock that makes the segment visible and before any answer of the segment is sent, as a write does: it then drops the versions and events that a read at `rev` or later cannot see, and by then every revision up to `rev` is visible.
  `kube-apiserver`'s own compactor works unchanged: its transaction on `compact_rev_key` is an ordinary write.
- **Kitva compacts a history that outgrew its bound.**
  The state weighs each version as its key, its value and 256 bytes, which is what a version costs in memory beside them, and the history is what the versions that no longer live weigh.
  After each batch the writer looks at it: past its least size and past half of what lives, it proposes a compaction at the revision by which the oldest half of the history was replaced, which it finds by walking the events held for watches, and logs the history's weight and that revision at INFO.
  The least size is an eighth of the limit on the container's memory, which `kitva run` reads once as it starts, and 256 MiB at most and where nothing limits it.
  The compaction is a record of the log like a client's, so a standby, a branch and a start follow it, and a `Compact` at or below it answers "compacted", which `kube-apiserver` logs and goes on from.
  Only a writer proposes one, from its own limit, so every node of one log is given the same memory.
- **A compaction gives memory back.**
  `Compact` of the state returns the bytes of the keys and values it dropped, and the server adds them up, on a standby too, which applies each compaction as the writer does.
  Once 1 MiB was dropped since the last time, the server hands free memory back to the system, after the history, which holds what was dropped, is trimmed, and from a goroutine of its own, since collecting a large state takes tens of milliseconds.
  Go by itself would keep it for two to four minutes more, and does so with what a slow watcher's queue or a checkpoint being written still holds at that moment.
- **Go collects sooner beside a large state.**
  Go collects after a growth of 20 %, where by default it waits for the heap to double: while a start reads, and from the time a server's versions first weigh more than the history's least size until the process ends.
  A smaller state keeps Go's 100 %, and a `GOGC` in the environment is left as it is.
  The pace is the process's and not a server's, so the servers of one process, as in the tests, set it together: a start that ends leaves it at 20 % while another reads.
- **A start replays the newest checkpoint, then the segments after it**, whose events become the history again and whose compactions take effect again.
  A checkpoint's header carries the compacted revision ([checkpoints and branches](checkpoints-and-branches.md)), and a compaction at or below the compacted revision changes nothing, so a start keeps the higher of the two and every compaction acknowledged before it.
  A start holds nothing below its checkpoint's revision, which may be later than the compacted one: reads, and watches with the compacted revision of their cancel, answer by the oldest revision held, and `Compact` answers by the compacted revision, accepting any revision above it and dropping only what the node still holds.
  A watch that asks for a revision at or before the oldest revision held gets etcd's "required revision has been compacted" with that revision, and the API server's cache lists again, as after any compaction it missed.
  A standby applies each compaction as it follows the log and trims its history as the writer does; a branch replays its source up to its point and so inherits every compaction before it.
- **Four deviations from etcd.**
  Kitva compacts unasked, past the history's bound; etcd compacts only when asked or told to by its `--auto-compaction-*` flags.
  A watch that starts exactly at the oldest revision held is refused here and served by etcd; `kube-apiserver` starts a watch at a listed revision plus one, so it does not meet it.
  After a start from a checkpoint at a revision R above the compacted revision C, reads at a revision from C up to below R, and watches from C itself or from any revision between C and R, are refused here and served by etcd; etcd's robustness tests take neither as a violation, since a read that failed is not linearized and a watch cancelled as compacted resumes above the revision of its cancel.
  A `Txn` whose `Range` asks for a revision below X, after a `Compact(X)` earlier in the same segment, is served here and refused by etcd, which is a legal linearization since the compaction takes effect at the end of its segment, and neither `kube-apiserver` nor etcd's robustness traffic sends it.

## Why

- **`kube-apiserver` relies on the order.**
  It takes a progress notification's revision as "every event up to here has been sent" ([watcher.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go)), and an event that is not a creation must carry `prev_kv` or the watch ends with an error ([event.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apiserver/pkg/storage/etcd3/event.go)).
  kine can send a progress notification before the events of its revision, and the API server's cache then drops them for good ([kine#731](https://github.com/k3s-io/kine/issues/731)), whose cause is, in the issue's words, "several layers of buffered channels between the actual backend poll loop, and the GRPC watch server".
  One queue per stream, filled in one place, has no such layers.
- **Nothing polls**: a write is one conditional append, and a watch is fed from the commit itself.
- **A read or a watch behind the compacted revision must fail with etcd's own error**, which becomes HTTP 410 ([errors.go](https://github.com/kubernetes/kubernetes/blob/v1.37.0/staging/src/k8s.io/apiserver/pkg/storage/etcd3/errors.go)).
- **etcd keeps a compaction across a restart, and its robustness tests check it.**
  etcd writes the compaction's revision to its backend before it answers, and a restart reads it back and compacts again ([kvstore.go](https://github.com/etcd-io/etcd/blob/v3.7.0/server/storage/mvcc/kvstore.go)); the model of its robustness tests refuses a read below an acknowledged compaction and a `Compact` at or below it, and accepts any `Compact` above it up to its revision ([deterministic.go](https://github.com/etcd-io/etcd/blob/v3.7.4/tests/robustness/model/deterministic.go)).
  Until 2026-12-10 a start after a kill served below an acknowledged compaction and accepted a lower one, and a start from a checkpoint refused every `Compact` at or below the checkpoint's revision.
- **A compaction that takes effect before its batch is durable hides keys.**
  Compaction keeps only the newest version at or below its revision, so a key overwritten between the visible revision and that revision reads as absent until the batch lands, and a writer fenced before it lands never makes the compaction at all.
  With twelve clients putting one key, six reading it and one compacting up to five revisions ahead of its read, for 15 s against `kitva run` on a directory, 301,983 of 1,037,361 reads found no key when the compaction took effect as it was evaluated, and none of 980,308 once it took effect with its batch.
- **A history without a bound outgrows its container.**
  `kube-apiserver` compacts every five minutes, so a client that rewrites a large object in a loop has every version held until then.
  In a container of 512 MiB, 100 MiB of objects of 5.9 KB took 1.2 million rewrites once the least size was an eighth of the limit, and with 256 MiB Kitva was killed at every start.
- **Beside a large state the garbage weighs as much as the state.**
  With 1 GiB of values and a million rewrites of 500 B over 5,000 keys, the history at its bound, Go held at most 3,048 MiB at its default and 1,997 at 20 %; 3,591 and 2,441 with 384 puts of 1.4 MiB after them; 3,445 to 3,667 and 2,191 to 2,222 in a start from that log.
  The first process took 49.4 s of processor time against 38.8, and a start 3.4 to 3.6 s against 2.6 to 2.7: the values hold no pointers for the collector to follow.
- **The oldest half goes**, so the history keeps the revisions a watch that fell behind is likeliest to resume from, and the next compaction comes only after as much was written again.
- **A progress below a watch's start would bring back what the watch skips.**
  `clientv3` resumes a watch after the revision of the last response it got other than its creation, a progress included ([watch.go](https://github.com/etcd-io/etcd/blob/v3.7.0/client/v3/watch.go)), so a progress at the head to a watch from a later revision would resume it below its start after a lost stream.
  etcd sends none in that case ([watchable_store.go](https://github.com/etcd-io/etcd/blob/v3.7.0/server/storage/mvcc/watchable_store.go)), which Kubernetes' storage tests note since etcd v3.6.2 ([watcher_tests.go](https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/storage/testing/watcher_tests.go)).

## Rejected

- **A watch fed by a poll loop through buffered channels**, which is how kine's progress notification came to overtake events.

## Consequences

- **Memory bounds the state, and the history's bound follows the state.**
  The quota (`-quota-bytes`) counts the keys and values that live; after a batch the history weighs at most the larger of its bound and half of what it weighed with that batch, and a batch adds what its requests replace.
- **A standby holds what its writer allows**: a writer in a larger container lets a standby in a smaller one hold more history than its own limit would.
  One that has followed several writers that each took over before their first compaction may hold the bound once for each, since a writer counts only the history it holds itself.
- A slow watcher is cut off rather than buffered without bound.
- A watch from before the newest checkpoint's revision cannot be served after a start, which costs the API server a list.
- Each accepted `Compact` is a record, and alone in its batch one more append: `kube-apiserver`'s compactor sends one every five minutes, and Kitva's own is always alone in its batch.
- A watch from a revision above the head gets no progress until the head reaches it, as on etcd; Kubernetes' own storage test writes once more before it asks for one.

## Code

- `internal/server/watch.go` — the streams and their queues, a watch's start and its progress; `internal/server/kv.go` — `Compact`; `internal/server/server.go` — `commit`, which applies a compaction with its segment, `compaction`, a compaction's evaluation, `overgrown` and `least`, the history's bound, `compact`, which gives memory back, `Replay` and `Restore`; `internal/server/collector.go` — Go's pace; `internal/mvcc/mvcc.go` — the versions, `Weight`, `Weights`, `Compact`, `CheckRev`, `Oldest`; `cmd/kitva/main.go` — the container's limit.
- `internal/server/collector_test.go` — `TestGoCollectsSoonerWhileAStartReadsAndOnceTheVersionsOutweighTheLeastSize`, `TestStartsSideBySideKeepGoCollectingSoonerUntilTheLastEnds`, `TestAGOGCInTheEnvironmentIsLeftAsItIs`, `TestAStandbyThatFollowsALargeStateHasGoCollectSooner`, `TestAStartFromACheckpointOfALargeStateHasGoCollectSooner`.
- `internal/server/history_test.go` — `TestTheWriterCompactsTheOldestHalfOfAHistoryPastItsBoundAndAStandbyFollows`, `TestTheHistorysLeastSizeIsAnEighthOfTheMemoryAndAtMost256MiB`; `internal/mvcc/mvcc_test.go` — `TestEachVersionWeighsItsKeyItsValueAnd256Bytes`.
- `internal/mvcc/mvcc_test.go` — `TestACompactionReturnsTheBytesOfTheKeysAndValuesItDropsOfALiveKey`, `TestACompactionReturnsAllTheBytesOfADeletedKey`, `TestACompactionAtOrBelowTheLastReturnsNothing`; `internal/server/giveback_test.go` — `TestMemoryIsGivenBackOnceAMiBWasDroppedAndAgainOnlyAfterAnother`, `TestMemoryIsGivenBackAfterTheHistoryIsTrimmed`, `TestACompactionAndTheWritesAfterItAreAnsweredWhileMemoryIsBeingGivenBack`.
- `internal/server/server_test.go` — `TestWhatTheAPIServerAsks`, a watch from before a compaction and a compaction ahead of the newest revision; `internal/server/differential_test.go` — the whole watch stream with `prev_kv`, equal to etcd's.
- `internal/server/compaction_test.go` — `TestACompactionAheadOfWhatIsVisibleHidesNoKey`, `TestACompactionTakesEffectWhenItsBatchIsDurable`, `TestACompactionIsInEffectOnceItHasAnswered`, `TestASecondCompactInABatchIsCheckedAgainstTheFirst`, `TestACompactionOutlivesAKill`, `TestACompactionOutlivesACheckpoint`, `TestTheCompactedRevisionAndTheOldestHeldAnswerApartAcrossStarts`, `TestAReplayNeverLowersTheCompactedRevision`, `TestAReplayedCompactionBelowTheRestoredRevisionRaisesTheCompactedRevision`, `TestATxnsRangeBelowTheOldestHeldIsRefusedAsCompacted`, `TestATxnsRangeBelowTheCompactedRevisionIsRefused`, `TestTwoCompactionsAcceptedInOneBatchBothTakeEffect`, `TestACompactAnswersAtTheRevisionOfTheWritesBeforeIt`, `TestACompactionAtTheCheckpointsRevisionOutlivesIt`, `TestACompactOneAboveTheHeadIsAFutureRevision`, `TestAStandbyTrimsACompactionBatchedAfterItsWrites`, `TestAStandbyFollowsACompaction`, `TestABranchInheritsItsSourcesCompactions`.
- `internal/server/watch_test.go` — `TestAWatchFromARevisionNotYetReachedGetsNothingBelowIt`, `TestABatchAcrossAWatchsStartDeliversNothingBelowIt`, `TestAWatchFromAHeldRevisionGetsProgressOnAnIdleStore`, `TestAWatchCreatedWhileACompactionIsInFlightIsServed`, `TestEveryWatchOfAStreamGetsTheEventsBelowAnothersStart`, `TestNoProgressReachesAWatchBelowItsStart`, `TestNoProgressReachesAWatchBelowItsStartWhileTheBatchThatReachesItIsInFlight`, `TestNoPeriodicProgressReachesAWatchBelowItsStart`.
