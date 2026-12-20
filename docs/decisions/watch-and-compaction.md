# Each watch stream has one queue filled under the lock that makes a revision visible, and history lives in memory back to the oldest revision held

Decided 2026-12-07, changed 2026-12-10, 2026-12-14, 2026-12-17, 2026-12-18 and 2026-12-20.
Built; `internal/server/watch.go`, `internal/server/kv.go` and `internal/mvcc` hold it.

## Decision

- **History.**
  The state keeps every version of every key back to the oldest revision it holds, and the list of events of every revision after it, each event pointing at the same key-values the state holds.
  The oldest revision held is the compacted revision, or the revision of the checkpoint a start restored if that is later.
  A watch from any revision after it is answered from that list, then from the commits as they come.
- **Order.**
  Each gRPC stream has one queue, and each watch a place: the first revision it has not been given.
  A commit gives its revisions, under the server's lock and in the log's order, to every watch that is up to date while the stream's queue has room; a watch with an event in a revision that finds the queue full stays at that revision.
  Once the stream has sent its queue it reads on for such watches from the history, under the server's read lock, 1,024 revisions at most at a time; a watch from a revision the history holds starts this way, so a create replays nothing under the lock.
  Progress joins the same queue and goes only to a watch that is up to date, a requested one only when every watch of the stream is, so a progress answer cannot overtake an event.
- **A watch keeps the revision it asked to start from**, none for a watch from now, as etcd's does.
  No event below it is sent, no periodic progress goes to it while the visible revision is below it, and a progress request, which is for the whole stream, is dropped while the visible revision is below the start of any watch of the stream or while one is behind: no answer comes then or later, as etcd v3.7.0 drops it.
  A watch from now has no start, so it gets progress on an idle store.
- **`prev_kv` is always known**: compaction keeps the newest version at or under the compacted revision, which is the predecessor of any later event.
- **A stream sends one response at a time from its queue**, so a send that hangs holds that one alone.
- **A slow watch reads on.**
  A queue takes events while it holds fewer than 1,024 answers and less than 32 MiB of versions, each answer's counted, and periodic progress while it holds fewer than 1,024 answers.
  Past that nothing is added and nothing is ended: the watches read on at the client's pace.
  A stream reads no further request while 128 answers to its requests wait, as etcd's waits at 16.
- **A watch that a compaction overtook is ended.**
  A compaction leaves the streams alone.
  A watch whose place is at or below the oldest revision held when its stream reads on for it is answered as etcd answers one that a compaction overtook: canceled with that revision, no reason and a header at revision 0, after every event it was given.
  A watch created below it is such a watch from its start, and etcd's sync cancels it too; one created at it is canceled here and served by etcd, a deviation named below.
  What a queue holds is sent: it is what a healthy watch may still be receiving when a client compacts at the head, two of the largest segments with the values these replace, 0.3 s of a link of 1 Gbit/s; etcd delivers those too.
  Other watches of the stream go on.
- **A create refused because its id is taken is answered under the id -1**, as etcd does, and not under the id it asked for, where it would read as the client's own cancel of that id.
  So are a create whose range end is not above its key and one from a negative revision, which etcd refuses before it looks at the id; each refusal takes no id and carries etcd's reason.
  A create that asks for no id gets the first free one from 0 up, past the last given, as etcd's does.
- **A client that closes its sending side keeps its stream**: the server reads no further request and goes on sending, as etcd does.
- **The server pings a connection it has heard nothing from for 30 s and closes one that does not answer in 20 s**, so the streams of a client whose process hangs or whose machine is gone end within a minute.
  The enforcement of clients' pings stays as it was.
- **`Compact(rev)` goes through the committer and is a record of the log**, at its place in its segment, after the writes evaluated before it ([the log and the revision](the-log-and-the-revision.md)).
  It is refused above the revision evaluated so far, and at or below the compacted revision or a compaction accepted earlier in the same segment.
  It takes effect once its segment is durable, under the lock that makes the segment visible and before any answer of the segment is sent, as a write does: it then drops the versions and events that a read at `rev` or later cannot see, and by then every revision up to `rev` is visible.
  `kube-apiserver`'s own compactor works unchanged: its transaction on `compact_rev_key` is an ordinary write.
- **Kitva compacts a history that outgrew its bound.**
  The state weighs each version as its key, its value and 256 bytes, which is what a version costs in memory beside them, and the history is what the versions that no longer live weigh.
  After each batch the writer looks at it: past its least size and past half of what lives, it proposes a compaction at the revision by which the oldest half of the history was replaced, which it finds by walking the events held for watches, and logs the history's weight and that revision at INFO.
  The least size is an eighth of the limit on the container's memory, which `kitva run` reads once as it starts, and 256 MiB at most and where nothing limits it.
  A limit that cannot be read is logged as an error and taken as none.
  The compaction is a record of the log like a client's, so a standby and a start follow it, and a `Compact` at or below it answers "compacted", which `kube-apiserver` logs and goes on from.
  Only a writer proposes one, from its own limit, so every node of one log is given the same memory.
- **A compaction gives memory back.**
  `Compact` of the state returns the bytes of the keys and values it dropped, and the server adds them up, on a standby too, which applies each compaction as the writer does.
  Once 1 MiB was dropped since the last time, the server hands free memory back to the system, after the history, which holds what was dropped, is trimmed, and from a goroutine of its own, since collecting a large state takes tens of milliseconds.
  Go by itself would keep it for two to four minutes more, and does so with what a slow watcher's queue or a checkpoint being written still holds at that moment.
  Go's limit does not reach a small tenant, so this is what holds its memory after a compaction ([speed and cost](speed-and-cost.md)).
- **Go's memory limit is 90 % of the container's.**
  `kitva run` sets Go's soft memory limit to 90 % of the limit on its container's memory, or of the machine's memory where nothing limits it, through automemlimit, as Prometheus does; a `GOMEMLIMIT` or `AUTOMEMLIMIT` in the environment is left as it is.
  Go collects harder as the heap nears the limit; nothing is refused and nothing waits.
- **Go collects once the heap has grown by 75 %**, whatever the state's size, where its default waits for it to double.
  `kitva run` sets it unless `GOGC` is in the environment.
- **Writes wait for room before they are read.**
  The `Put`s and `Txn`s that are being read or wait for their answers take an eighth of the container's memory together, 256 MiB at most and where nothing limits it, and 12 MiB at least.
  Before one is read it takes 6 MiB of that, what the largest request takes while it is read, as it came, in one piece and decoded, and from then until its answer its own size.
  With no room it waits its turn, and nothing is refused; a stuck writer refuses it before it waits, as it does every write ([the lock](the-lock.md)).
  It keeps its room until it is here, or its client gives it up, its deadline passes or its connection is closed, however slowly it comes, so what Kitva reads is bounded whatever the link.
  This rests on grpc-go reading a unary request when its handler decodes it.
  The server's windows are set, at 64 KiB a stream and 16 MiB a connection, since windows that grpc-go grows by itself would let a request that waits send all of itself.
  Reads, watches and leases take no room, so a list never waits for a write's.
- **A quota bounds what lives.**
  `-quota-bytes` counts the versions that live as the history does, and 256 bytes for each lease that lives; it is a third of the container's limit, 2 GiB at most and where nothing limits it, and 0 is none.
  A transaction's growth is what its puts add over what they replace, in the branch that runs; its deletes are not counted.
  One that adds a key is refused with etcd's "database space exceeded" once it would pass the quota, and one that only updates once it would pass the quota and a sixteenth; one that does not grow the state is never refused.
  A grant is refused once it would pass the quota and a sixteenth; a keepalive and a revoke never are.
  A quota given above a third of the limit, 0 among them, is taken and logged at start as a warning; a node that holds more than its quota, a writer as it begins or a standby as it follows, warns once.
  `Status` answers `dbSize` and `dbSizeInUse` with what the quota counts and `dbSizeQuota` with the quota.
- **A start replays the newest checkpoint that reads whole, then the segments after it** ([checkpoints](checkpoints.md)), whose events become the history again and whose compactions take effect again.
  A checkpoint's header carries the compacted revision ([checkpoints](checkpoints.md)), and a compaction at or below the compacted revision changes nothing, so a start keeps the higher of the two and every compaction acknowledged before it.
  A start holds nothing below its checkpoint's revision, which may be later than the compacted one: reads, and watches with the compacted revision of their cancel, answer by the oldest revision held, and `Compact` answers by the compacted revision, accepting any revision above it and dropping only what the node still holds.
  A watch that asks for a revision at or before the oldest revision held gets etcd's "required revision has been compacted" with that revision, and the API server's cache lists again, as after any compaction it missed.
  A standby applies each compaction as it follows the log and trims its history as the writer does; a fork's load replays its source up to its end, and the checkpoint it writes carries the compacted revision ([forks](forks.md)).
- **Six deviations from etcd.**
  Kitva compacts unasked, past the history's bound; etcd compacts only when asked or told to by its `--auto-compaction-*` flags.
  A queue takes 1,024 answers and 32 MiB where etcd's takes 128 answers of any size, and a stream that reads on looks at each entry of the history once for each watch behind, where etcd reads its file once for up to 512 of them.
  At the quota Kitva refuses what grows the state, where etcd raises an alarm and then refuses every put and grant until an operator disarms it; etcd charges a grant 64 bytes.
  A watch that starts exactly at the oldest revision held, or falls behind to it, is canceled here as compacted and served by etcd; `kube-apiserver` starts a watch at a listed revision plus one, so it does not meet the first, and its cache lists again after the second, as after any compaction it missed.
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
  In a container of 512 MiB, 100 MiB of objects of 5.9 KB took 1.2 million rewrites once the least size was an eighth of the limit, and with 256 MiB Kitva was killed at every start until Go's limit came from the container; since then the history reaches 256 MiB, and the process held 490 to 493 MiB of the 512 in three runs, and with Go collecting at its default 506 to 509 in eleven runs of twelve, killed in the twelfth.
- **Requests that arrive together outgrow their container before anything counts them.**
  grpc-go reads a request whole, as it came, in one piece and then decoded, and gives a connection's window back as the bytes arrive and not as they are read, so nothing bounds the requests of one connection or the connections.
  In a container of 512 MiB with 100 MiB of objects of 5.9 KB, clients each writing 1.4 MiB on a connection of its own had Kitva killed 8 times in 75 s with 128 of them and 7 times in 62 s with 256; since writes wait for room it is not killed, and what the container cannot reclaim peaks at 469 and 470 MiB in two runs.
  The room and the set windows cost a write some 37 µs at the median with 32 connections that each write 1 KiB in turn, 229 µs against 192 with no journal behind them, and nothing that can be measured with one client or a thousand.
  A write of 1 MiB from each of 16 connections takes 1.8 ms at the median in place of 1.6, and 3.2 ms in the slowest hundredth in place of 7.1.
- **Beside a large state the garbage weighs up to three quarters of what lives, and a container's memory up to its limit is Kitva's whether it uses it or not.**
  With 1 GiB of values and a million rewrites of 500 B over 5,000 keys, the history at its bound, and no limit on the container, Go held up to 3,364 MiB, 3,492 with 384 puts of 1.4 MiB after them and 2,662 in a start from that log.
  In a container of 3.5 GiB, the least whose quota holds that state, Go's limit held the process at 3,225 MiB, the limit, for 57 s of processor time to the end of those puts and 2.0 s in a start, and no container was killed.
  With a log of segments that were not compressed, where that limit alone took 52 to 56 s and 1.8 to 2.0 in a start, collecting after a growth of 20 % held 2,351 and 2,369 MiB for 63 and 65 s and 2.4 and 2.6 in a start.
  So the limit spends memory the container holds anyway in place of processor time, and a pod should ask for as much memory as its limit; with no limit on the container Go's limit is 90 % of the machine's memory, and until the process nears it Go collects after each growth of 75 %, as in the first of these figures.
- **A small tenant's memory is far below any limit, so when Go collects decides it.**
  The log's writer keeps an encoder and a decoder, 3 MiB together ([the log and the revision](the-log-and-the-revision.md)), and Go lets garbage stand beside them as beside all that lives.
  In a container of four processors the benchmark's tenant on `file://` held 92 MiB after its writes, and 96 at Go's default, the means of six rounds each; a put from 32 clients took 22 µs of processor time with `-memory` and 33 on `mem://`, and 21 and 32 at Go's default, the medians of 12 rounds and of 15.
  Prometheus has Go collect at 75 % too ([config.go](https://github.com/prometheus/prometheus/blob/v3.17.0/config/config.go)).
- **A limit burns processor time only where what lives fills the container**: in a container of 320 MiB that what lived had filled, a limit took 24.8 s of processor time where none took 1.7.
  The quota keeps what lives to a third of the container's memory only where the container's cgroup limits it and `-quota-bytes` is not given above a third, since Kitva reads the limit from the cgroup alone; elsewhere, or with memory beside it that the quota does not count, the queues of streams not read, a checkpoint being written, lists, what lives can still fill the memory.
- **A queue without a bound holds the versions a compaction drops**, so a client that does not read keeps them all: 4,000 rewrites of 300 KiB left 1,344 MiB with such a stream and 153 without.
- **Pings find a client whose process hangs**: TCP's keepalive is answered by its machine, and a stream that is not read keeps its queue until its connection ends.
- **A quota in bytes of keys and values lets small values fill the memory first.**
  At values of 30 B the heap is 3.7 times their bytes and 0.85 times their weight, at 5.9 KB 1.08 and 1.03, and just over 32 KiB, where Go rounds to pages, 1.21 times their weight; the 256 bytes are what etcd v3.7 charges a put against its quota.
  A lease costs 207 bytes of heap.
- **The sixteenth keeps what an API server must write.**
  A node's heartbeat and the API server's `compact_rev_key` change by a byte or two, and one heartbeat in five is longer than the last; the API server grants a lease for its `masterleases` key every 10 s and one for Events each minute, and a limit on their number would refuse them all past it.
- **The oldest half goes**, so the history keeps the revisions a watch that fell behind is likeliest to resume from, and the next compaction comes only after as much was written again.
- **A progress below a watch's start would bring back what the watch skips.**
  `clientv3` resumes a watch after the revision of the last response it got other than its creation, a progress included ([watch.go](https://github.com/etcd-io/etcd/blob/v3.7.0/client/v3/watch.go)), so a progress at the head to a watch from a later revision would resume it below its start after a lost stream.
  etcd sends none in that case ([watchable_store.go](https://github.com/etcd-io/etcd/blob/v3.7.0/server/storage/mvcc/watchable_store.go)), which Kubernetes' storage tests note since etcd v3.6.2 ([watcher_tests.go](https://github.com/kubernetes/kubernetes/blob/v1.37.4/staging/src/k8s.io/apiserver/pkg/storage/testing/watcher_tests.go)).

## Rejected

- **A watch fed by a poll loop through buffered channels**, which is how kine's progress notification came to overtake events.
- **Ending a stream that falls behind, or the watches a compaction overtakes, at a bound**: `clientv3` opens another stream at once and resumes each watch after the last revision it received, so the backlog is at the bound again, and a watch that starts further behind than the bound, as the API server's cache after a long list, could never start.
  A watch reads on from the history, as etcd's reads on from its file.
- **Every watch reading from the history alone, with no queue that the commits fill**: a client that compacts at the head would end the healthy watches whose last events are not yet sent.
- **Refusing a write there is no room for**, as etcd refuses one past 5,000 that are not applied yet: the API server would hand its client an error for a wait of milliseconds.
- **A bound on the streams of a connection**: it counts watches too, and bounds no number of connections.
- **Giving the room of a write back when it has not arrived in a second**, so that clients that went away hold nobody up: on a slow link every write is late, so all of them are read at once, and 256 clients that shared 12 MiB a second had Kitva killed in a container of 512 MiB; where each keeps its room all their writes landed, at a peak of 467 MiB.
- **Go collecting sooner beside a large state**, after a growth of 20 %: it leaves free memory that the container holds anyway, for more processor time and a slower start.

## Consequences

- **Memory bounds the state, and the history's bound follows the state.**
  After a batch the history weighs at most the larger of its bound and half of what it weighed with that batch, and a batch adds what its requests replace.
- **An API server that starts at the quota** cannot create its `masterleases` key and leaves the `kubernetes` Service without its address, as on etcd, until something is deleted or the quota is raised; it serves otherwise.
  Kubernetes grants a lease for each thousand Event creates, refused ones included, or each minute, each living `--event-ttl` and a minute, so a cluster that stays at the quota with a long `--event-ttl` can fill the sixteenth with them.
- **A writer that begins above its quota and a sixteenth**, with the quota lowered or in a smaller container, refuses every update that grows, a heartbeat in five among them, and every grant, so each API server's `masterleases` key ends within 15 s, until something is deleted or the quota is raised.
- **A standby holds what its writer allows**: a writer in a larger container lets a standby in a smaller one hold more history than its own limit would.
  One that has followed several writers that each took over before their first compaction may hold the bound once for each, since a writer counts only the history it holds itself.
- **Clients that send slowly, or went away in the middle of a write, hold up every write once theirs take all of the room**: 10 of them in a container of 512 MiB and 42 from 2 GiB on.
  The connection of one that went away is closed within 50 s by the server's pings, and its room is free then.
- A write larger than 64 KiB takes one round trip more, since its client waits after the first 64 KiB until the server reads it.
- Writes that wait for room hold up to 64 KiB each, and nothing bounds how many wait.
- The room counts a write by its bytes as they came: a transaction of a million empty operations is 2 MiB of them and takes 70 MiB decoded, until the limit of 128 operations refuses it.
- A watch from before the newest checkpoint's revision cannot be served after a start, which costs the API server a list.
- Each accepted `Compact` is a record, and alone in its batch one more append: `kube-apiserver`'s compactor sends one every five minutes, and Kitva's own is always alone in its batch.
- A watch from a revision above the head gets no progress until the head reaches it, as on etcd; Kubernetes' own storage test writes once more before it asks for one.

## Code

- `internal/server/watch.go` — the streams, their queues and their bounds, a watch's place, its start and its progress, `deliver`, `fill` and `reads`; `internal/server/node.go` — `pings`; `internal/server/kv.go` — `Compact`; `internal/server/server.go` — `commit`, which applies a compaction with its segment, `compaction`, a compaction's evaluation, `overgrown` and `least`, the history's bound, `room` and `holdsPastTheQuota`, the quota, `compact`, which gives memory back, `Replay` and `Restore`; `internal/mvcc/mvcc.go` — the versions, `Weight`, `Weights`, `InUse`, a transaction's growth, `Compact`, `CheckRev`, `Oldest`; `cmd/kitva/main.go` — the container's limit, `containerMemory`, Go's limit, when it collects, and `quotaFor`.
- `internal/server/behind_test.go` — `TestAStreamNotReadHoldsNoMoreThan32MiBAndItsWatchesEndCompactedOnceACompactionPassesThem`, `TestAStreamNotReadHolds1024AnswersAndItsWatchReadsOnInOrder`, `TestACreateFarBehindReplaysNothingAndAReadOfTheHistoryLooksAt1024RevisionsAtMost`, `TestASlowWatchGetsEveryEventOnceAndInOrderOnOneStream`, `TestAWatchNotReadOverTheNetworkGetsWhatItsQueueTookThenCompactedAndAnotherOfItsStreamLivesOn`, `TestAWatchIDUsedAgainKeepsItsNewWatch`, `TestAWatchBehindAtTheOldestRevisionHeldEndsCompactedThere`, `TestACreateRefusedForATakenIDIsAnsweredUnderMinusOne`, `TestAStreamThatAsksAndReadsNoAnswerIsHeldAt128`, `TestAHundredWatchesThatReadOnOneStreamAreNotEndedByCompactionsAtTheHead`, `TestAWatchThatReadsBehindAGigabitIsNotEndedByCompactionsAtTheHeadAmongLargeValues`, `TestTheServerPingsAQuietConnectionAndClosesOneThatDoesNotAnswer`; `internal/server/streams_test.go` — `TestEveryWatchGetsEachOfItsRevisionsOnceWholeAndInOrderOrAPrefixAndCompacted`, four streams with small queues read with pauses, whose watches start in the past, now and ahead, with filters, `prev_kv`, both progresses, cancels and ids used again, its seed in each failure.
- `internal/server/quota_test.go` — `TestHeartbeatsDeletesAndTheCompactRevKeyGoOnAtTheQuota`, `TestACreateIsRefusedAtTheQuotaAndAcceptedAfterADelete`, `TestAnUpdateThatGrowsIsRefusedASixteenthPastTheQuota`, `TestAGrantIsRefusedASixteenthPastTheQuotaAndAKeepaliveAndARevokeAreTakenThere`, `TestACreateBesideAPutThatKeepsItsValueIsRefusedAtTheQuota`, `TestAPutOfAKeyADeleteToTheEndTookIsNoCreateAtTheQuota`, `TestValuesOf30BAreRefusedAtTheQuotasWeightNotAtTheirBytes`, `TestAWriterThatBeginsAboveItsQuotaWarns`, `TestAWriterWhoseOwnLoadAsItBeginsPassesItsQuotaWarns`, `TestAStandbyThatFollowsPastItsQuotaWarnsOnce`; `cmd/kitva/main_test.go` — `TestTheQuotaIsAThirdOfTheContainersMemoryAndAtMost2GiB`, `TestAQuotaGivenAboveAThirdOfTheMemoryOrNoneIsTakenWithAWarning`, `TestAQuotaGivenAs0IsNoneAndOneNotGivenIsTheDefault`, `TestALimitOfTheContainerThatCannotBeReadIsLoggedAsAnError`, `TestTheNodesGaugesHoldTheNodesOwnValues`.
- `test/size/size_test.go` — `TestSize`: Go's limit, read from `/metrics`, at 90 % of a container of 3.5 GiB that 1 GiB rewritten, checkpointed and started again never has killed, and the history within 128 MiB of its bound; `cmd/kitva/main_test.go` — `TestRunSetsGosLimitTo90PercentOfTheContainersMemoryOrElseTheMachines`, `TestRunLeavesGosLimitAsItIsWithGOMEMLIMITInTheEnvironment`, `TestRunWarnsOnceWhenGosLimitCannotBeSetAndServes`, `TestRunHasGoCollectOnceTheHeapHasGrownBy75Percent`, `TestRunLeavesGosCollectionAsItIsWithGOGCInTheEnvironment`.
- `internal/server/history_test.go` — `TestTheWriterCompactsTheOldestHalfOfAHistoryPastItsBoundAndAStandbyFollows`, `TestTheHistorysLeastSizeIsAnEighthOfTheMemoryAndAtMost256MiB`; `internal/mvcc/mvcc_test.go` — `TestEachVersionWeighsItsKeyItsValueAnd256Bytes`; `test/pod/pod_test.go` — `TestPod`: in a container of 512 MiB the history stays under 128 MiB, which only a least size of an eighth of the container explains.
- `internal/server/inflight.go` — the room for writes; `internal/server/inflight_test.go` — `TestLargeWritesPastTheRoomStayWithTheirClients`, `TestSmallWritesPastTheTurnsOfTheRoomAreInFlightTogether`, `TestWritesThatDoNotArriveHoldTheirRoomUntilTheyEnd`, `TestAStuckWriterRefusesAWriteThatItHasNoRoomFor`, `TestTheServerAnnouncesWindowsThatHoldARequestThatWaitsTo64KiB`; `test/pod/pod_test.go` — `TestPod`: 128 connections that each write 1.4 MiB in a container of 512 MiB.
- `internal/mvcc/mvcc_test.go` — `TestACompactionReturnsTheBytesOfTheKeysAndValuesItDropsOfALiveKey`, `TestACompactionReturnsAllTheBytesOfADeletedKey`, `TestACompactionAtOrBelowTheLastReturnsNothing`; `internal/server/giveback_test.go` — `TestMemoryIsGivenBackOnceAMiBWasDroppedAndAgainOnlyAfterAnother`, `TestMemoryIsGivenBackAfterTheHistoryIsTrimmed`, `TestACompactionAndTheWritesAfterItAreAnsweredWhileMemoryIsBeingGivenBack`.
- `internal/server/server_test.go` — `TestWhatTheAPIServerAsks`, a watch from before a compaction and a compaction ahead of the newest revision; `internal/server/differential_test.go` — the whole watch stream with `prev_kv`, equal to etcd's.
- `internal/server/compaction_test.go` — `TestACompactionAheadOfWhatIsVisibleHidesNoKey`, `TestACompactionTakesEffectWhenItsBatchIsDurable`, `TestACompactionIsInEffectOnceItHasAnswered`, `TestASecondCompactInABatchIsCheckedAgainstTheFirst`, `TestACompactionOutlivesAKill`, `TestACompactionOutlivesACheckpoint`, `TestTheCompactedRevisionAndTheOldestHeldAnswerApartAcrossStarts`, `TestAReplayNeverLowersTheCompactedRevision`, `TestAReplayedCompactionBelowTheRestoredRevisionRaisesTheCompactedRevision`, `TestATxnsRangeBelowTheOldestHeldIsRefusedAsCompacted`, `TestATxnsRangeBelowTheCompactedRevisionIsRefused`, `TestTwoCompactionsAcceptedInOneBatchBothTakeEffect`, `TestACompactAnswersAtTheRevisionOfTheWritesBeforeIt`, `TestACompactionAtTheCheckpointsRevisionOutlivesIt`, `TestACompactOneAboveTheHeadIsAFutureRevision`, `TestAStandbyTrimsACompactionBatchedAfterItsWrites`, `TestAStandbyFollowsACompaction`; `internal/server/fork_test.go` — `TestAForkIntoADirectoryHoldsItsSourcesRevisionsLeasesAndCompactions`.
- `internal/server/watch_test.go` — `TestAWatchFromARevisionNotYetReachedGetsNothingBelowIt`, `TestABatchAcrossAWatchsStartDeliversNothingBelowIt`, `TestAWatchFromAHeldRevisionGetsProgressOnAnIdleStore`, `TestAWatchCreatedWhileACompactionIsInFlightIsServed`, `TestEveryWatchOfAStreamGetsTheEventsBelowAnothersStart`, `TestNoProgressReachesAWatchBelowItsStart`, `TestNoProgressReachesAWatchBelowItsStartWhileTheBatchThatReachesItIsInFlight`, `TestNoPeriodicProgressReachesAWatchBelowItsStart`, `TestAStreamWhoseClientClosesItsSendingSideGoesOnSending`; `internal/server/differential_test.go` — `TestAWatchStreamChoosesIDsAsEtcdChoosesThem`, `TestAWatchStreamAnswersCreatesAsEtcdAnswersThem`; `internal/server/lapse_test.go` — `TestAStreamBehindReadsNoFurtherOnceItsLockHasLapsed`.
