# The log is a row of segments appended at the next index if it is absent, and one committer assigns the revisions

Decided 2026-12-07, changed 2026-12-10, 2026-12-17, 2026-12-18 and 2026-12-19.
Built; `internal/ledger` holds the log on a journal's `Append`, `Read` and `Trim` ([journals](journals.md)), `internal/server/server.go` the committer.

## Decision

- **A segment is one entry of the log**, at an index from 1: the records of a group commit or of part of one.
  A journal keeps it where it suits the store: the S3 journal as the object `<prefix>log/<20 digits>`, the directory journal as a record in one of the files `<prefix>log/<20 digits>.log`.
  A record is what a transaction did (its revision and its events, as `mvccpb.Event` without `prev_kv`), a lease granted, a lease revoked, a compaction accepted, or the start of a term.
  A batch's records keep the order in which its proposals were evaluated, a compaction's among them ([watch and compaction](watch-and-compaction.md)).
  The log is the watch stream, stored.
- **The log's entries hold its segments as one zstd stream.**
  An entry is the CRC-32C of what follows in four bytes, then an `Entry`: the format of the stream that begins there, 1 now, or 0 where it goes on; the segment's own CRC-32C and its size; and what the stream's encoder gave for the segment, flushed.
  The encoder is the checkpoints' ([checkpoints and branches](checkpoints-and-branches.md)), the fastest level of klauspost/compress' zstd with a window of 1 MiB.
  A stream begins at each term's first segment and at the segment after each checkpoint's index, so a reader starts only where one begins, and reads on one entry after another, keeping its place between two passes.
- **An entry is checked before anything of it is decoded.**
  Bytes that do not match the sum before them are an answer that is not known, as from a call that failed, and the index is read again: by a reader for five deadlines, ten seconds at the default, and by a writer that settles its append until it matches, stuck meanwhile ([the lock](the-lock.md)).
  An index is absent only where the journal answers that it is, so an entry that is there and holds no bytes is one that does not match.
  An entry that still does not match, one that goes on from an entry this node did not read, one whose segment does not come out as its size and its inner sum say, one that begins a stream of a format this node does not know and one that does not parse, itself or its segment, are refused: the pass ends with an error and applies nothing of the entry.
  The next pass restores before it reads again, once for each index, and an answer for that index that does not match is then refused at once, so damage that stays leaves a node that waits with an error at each poll, and not with a restore or ten seconds of reading at each; `Begin` may restore once more and then reads for ten seconds again, since a checkpoint written since may stand past the damage and the journal may answer right again ([the lock](the-lock.md)).
- **Segment `n+1` is appended only after segment `n` exists, and an append succeeds only if its index is absent.**
  Above the lock's floor the log has no holes and no forks, whoever writes it, and the revisions in it are one sequence.
  A writer whose next index is taken has been replaced.
  No answer, acknowledgement or start rests on any value at an index but the first one written there: an index above the lock's floor keeps its first value, and an append that lands late can put a segment back only at an index a collection trimmed, at or below the floor, where no start reads; a reader that reads it starts over before it serves, and a standby before it takes the lock ([the lock](the-lock.md)); two branches whose names flatten alike are the exception ([checkpoints and branches](checkpoints-and-branches.md)).
- **A new writer's first act is to append the next segment**, so a takeover is itself a write to the log.
- **One committer goroutine assigns revisions.**
  A transaction that changes something takes the newest revision plus one, as etcd does; one that changes nothing takes none.
  A new instance starts at revision 1, where etcd's begins.
- **Group commit.**
  The committer takes every proposal that is waiting, up to 512, and evaluates them one after another against the newest state.
  Once the records evaluated hold 6 MiB, counted as they are evaluated, it closes a segment, appends it and answers its proposals, and only then evaluates the rest of the batch into the next one; the state's lock is never held across an append.
  With one more request a segment stays under the 8 MiB that the journals' kit proves.
  One revision is still one record, so a `DeleteRange` or a lease of a great many keys, or a `Txn` that keeps many large values, makes a segment as large as it is.
  While an upload is in flight the next batch gathers; nothing waits for a timer.
- **A request is checked as etcd checks it**, in its handler before it is proposed.
  A `Txn`, `Put` or `DeleteRange` that writes and holds more than 1.5 MiB is refused with etcd's "request is too large", and gRPC takes a message of 2 MiB at most, etcd's defaults; a `Txn` that only reads is not refused for its size, as on etcd.
  A `Txn` may hold 128 operations or compares in a branch, a budget its nested transactions share, and no key written twice in a branch: etcd v3.7.5's `checkTxnRequest` and `checkIntervals`, ported as they are.
  The operations of the branch that runs are checked as etcd checks them, a put's lease before its key, against the state before the transaction, and all of them before anything changes.
  Where Kitva differs: a put that keeps the value or the lease (`ignore_value`, `ignore_lease`) of a key that a delete to the end of the keys before it took, which `checkIntervals` lets through, passes etcd v3.7.5's checks and panics it as it is applied; Kitva refuses it with etcd's "key not found" once the other operations of its branch pass their checks, so a refusal etcd gives comes first.
- **Durable before visible.**
  Evaluation appends versions past the visible revision; reads and watches see the state as of `visible`, which moves only when the journal has answered.
  A compaction takes effect at the same moment, under the same lock and before any answer of its segment, so a read at the visible revision never misses a version that a compaction not yet durable would drop ([watch and compaction](watch-and-compaction.md)).
  A transaction whose compare failed is answered after the same append, since what it saw may not be durable yet.
- **A lost answer is settled by reading.**
  If the journal's answer to an append is not known, the writer appends the same bytes again, after 20 ms and then after twice as long up to a second; a refusal is then settled by reading the entry: its own bytes mean the first attempt landed, bytes that do not match their sum are read again, and anything else means it has been replaced.
  A writer packs a segment once and goes on in its stream only after the entry landed: one that gives a segment up has stopped or is fenced, and a term start that finds its index taken begins a stream again at the next.
  Before it sends the entry it unpacks it once, with a decoder of its own that follows what a reader decodes, and ends if the segment does not come out.
  A writer keeps the stream's encoder and this decoder: the one it followed the log with goes once its term start landed, and a buffer that large segments grew past 1 MiB stays for them and goes with the next that needs a quarter of it or less.
- **A failed writer stops.**
  An instance that finds another writer's segment at its index holds state it evaluated and never wrote: it answers nothing more, what it evaluated after the last segment that landed with an error, and exits.
  A start from the journal is the only recovery, which keeps the code that rolls state back out of Kitva.

## Why

- **The fence on a write is the data's own.**
  An append that succeeds only if its index is absent is the one operation that decides who writes an index, with nothing kept apart from the entries and no request more.
  It cannot fence an append that lands after a collection trimmed its index, so the next writer's first segment is never trimmed and the lock carries the floor that the trims and the readers obey ([the lock](the-lock.md)).
- **A segment is bounded by its records, not by the requests that made them.**
  A count of the requests' own bytes let a `Txn` that keeps a value (`ignore_value`), or leases that end together, which a client sends no bytes for, make a segment of any size.
- **Without etcd's checks Kitva took a key written twice in a `Txn`**, and so a second put of one key would be counted against a value the same transaction wrote.
- **One stream for the log**, since a segment holds little that the ones before it do not: 3,270 segments of a kind cluster's work, a Deployment rolled out, scaled and replaced and four bundles installed and upgraded, left 1 in 25.7 of their bytes as one stream with a window of 1 MiB, and 1 in 4.8 each by itself, on 2026-12-16.
  Where a stream begins costs little: begun anew every 512 segments it left 1 in 24.4.
- **The writer's own unpack**, since an entry whose segment does not come out costs every entry after it up to the next stream's beginning, and no other copy exists.
- **The sum before the entry**, since zstd checks a frame's sum at its end and the stream's frame never ends: a damaged length believed would have the decoder ask for hundreds of MiB, and a damaged entry decoded would move the decoder off its place for every entry after it.
  The inner sum catches an entry that is whole and of another stream.
- **No LSM is needed under the log**, and no log of Kitva's own above one: the state is served from memory, and the journal holds only a log and checkpoints.
- **Fencing by a conditional write of the next entry of a log is SlateDB's writer protocol** ([RFC 0001](https://github.com/slatedb/slatedb/blob/8b68800252064164397ca6ce53e5883dcfbc37b9/rfcs/0001-manifest.md)), which Kitva credits.
- **The revision is the one global order.**
  `kube-apiserver` exposes it as `resourceVersion`, its caches compare it and its clients hold it across restarts, so an instance may never hand out a revision twice, never go back, and never show a revision it could still lose.
  An empty instance answers revision 1 and not 0, which `kube-apiserver` refuses.

## Rejected

- **A fence on every write in the lock object**: the conditional append already decides, and the lock fences only what it cannot, the trims, the start of a term and the readers.
- **Appending segment `n+1` while `n` is in flight**: it needs a chain, each segment naming its predecessor, and a rule for orphans.
  Not built.
- **Each segment compressed by itself**: it left five times what one stream leaves.
- **A timer for the batch**: a write alone then waits for the timer as well as the append.
- **Acknowledging a write before the journal holds it**, by quorum over followers' write-ahead logs: a write is acknowledged when the journal holds it, with or without followers.

## Consequences

- **One append at a time** bounds the write rate at the batch size over the journal's latency.
  A write alone waits for one append, and one that arrives during an append waits for up to two.
- **A writer unpacks every segment it appends**: 2.6 to 2.9 µs for one of the 3,270 above, which hold 7.3 KB on average, after 8.7 to 9.4 to pack it, on a Mac on 2026-12-19, and a decoder of 1.5 MiB.
- **A damaged entry costs the entries after it up to the next stream's beginning**, a term's first segment or the one after the next checkpoint's index, and a reader cannot start between two of them.
  A node that waits leaves the lock unread for the ten seconds that it reads such an entry at first, and so may take a dead writer's lock over that much later.
- **The journal must enforce both conditions**, an append refused where the index exists and a replace refused under a stale tag.
  A journal that ignores them would let two writers in, so a start proves them first ([journals](journals.md), [the lock](the-lock.md)).

## Code

- `internal/ledger/log.go` — `Append`, `Begin`, `Load`, `follow`; `internal/ledger/ledger.go` — `key`, which names a segment in messages, and `read`, which reads an entry again while it does not match its sum; `internal/ledger/stream.go` — `packer` and `unpacker`; `proto/kitva/v1/kitva.proto` — `Entry` and the records, `Compaction` among them.
- `internal/ledger/stream_test.go` — `TestAnEntryChangedInAnyByteEmptyOutOfOrderOrOfAnotherStreamIsRefusedWithNoLargeAllocation`, `TestAnEntryThatHoldsNoBytesIsRefusedAndIsNotTheEndOfTheLog`, `TestAnEntryAnsweredWrongOnceIsReadAgain`, `TestAnEntryRefusedAfterPatienceHasTheNextPassRestoreOnceAndIsThenRefusedAtOnce`, `TestABeginPastDamageThatANewerCheckpointCovers`, `TestABeginAfterARefusalWaitsForTheEntryToReadRight`, `TestAStreamAcrossACheckpointATakeoverAndAFailedCheckpointReadsBackAsWritten`, `TestSimilarSegmentsTakeNoMoreThanATenthOfTheirBytes`, `TestABeginWhoseTermStartFindsItsIndexTakenBeginsAStreamAtTheNext`, `TestTwoLateAppendsPutBackInARowAreReadAndRestoredPast`, `TestAWriterEndsWhenWhatItPackedDoesNotUnpackAsTheSegment`, `TestAWriterThatFollowedTheLogKeepsNoDecoderOfItsReader`, `TestABufferOfTheStreamIsKeptWhileSegmentsNeedItAndALargeOneGoesWithTheNextSmallSegment`.
- `internal/ledger/checkpoint_test.go` — `TestAStaleCreateCannotRecreateACollectedSegment`, an append sent before a takeover that lands after the next writer collected its index, and `TestAStaleCreateMeetsAKeptTermStart`, the same when the answer was lost and the append sent again.
- `internal/server/server.go` — the committer, `propose`, `commit`, `fail`; `internal/server/check.go` — etcd's checks of a request; `internal/server/kv.go` — where `Txn`, `Put` and `DeleteRange` take them; `internal/mvcc/mvcc.go` — `Txn`, which checks every operation of the branch that runs before anything changes, and `within`, a put after a delete to the end.
- `internal/server/segments_test.go` — `TestABatchOfMoreThanASegmentLandsAsSeveralEachAnsweredAfterItsOwn`, `TestAWriteEvaluatedAfterTheLastSegmentThatLandedIsNotAnsweredAsWritten`, `TestLeasesThatEndTogetherMakeSegmentsWithinTheLimit`; `internal/server/differential_test.go` — `TestTheSameAnswersAsEtcdToLargeAndMisshapenRequests`; `internal/server/server_test.go` — `TestAPutThatKeepsWhatADeleteToTheEndBeforeItTookIsRefusedAndChangesNothing`; `internal/mvcc/mvcc_test.go` — `TestARefusedTransactionLeavesTheStateAndTheRevisionAsTheyWere`.
- `internal/server/takeover_test.go` — `TestAWriteInFlightAtATakeoverIsNotAcknowledged`, `TestAWriterThatWakesAfterATakeoverWritesNothing`; `internal/server/twowriters_test.go` — `TestTwoWriters`; `internal/server/server_test.go` — `TestAStartFromTheBucketAlone`.
