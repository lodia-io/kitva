# A checkpoint is a header object and parts taken from pointers beside the writes, and a branch is a prefix that names its source and copies nothing

Decided 2026-12-07, changed 2026-12-13 and 2026-12-18.
Built, but for the gaps under Consequences; `internal/ledger/checkpoint.go` (`Checkpoint`, `Collect`) and `internal/ledger/branch.go` (`Fork`) hold it, `kitva fork` and `POST /checkpoint` call it.

## Decision

- **A checkpoint is a header object and parts**, all directly under `checkpoint/`.
  It holds one sequence: the leases, each a length-delimited `LeaseGrant` in the order of their ids, then every key that lives at that revision, each a length-delimited `mvccpb.KeyValue` in order.
  A part, `<index, 20 digits>.<its SHA-256, 64 hex digits>`, is one zstd frame cut from that sequence.
  The header object, `<index, 20 digits>`, is the CRC-32C of what follows in four bytes, then zstd frames: the first holds the length-delimited `CheckpointHeader` (the format, 1 now, the revision, the compacted revision, the term, the term starts at or below its index, the numbers of leases and of keys, and each part's SHA-256), the rest what follows the last part.
  A small state has no part, only the header object.
  A start from it answers `Compact` by the compacted revision and holds nothing below the checkpoint's revision ([watch and compaction](watch-and-compaction.md)).
  It is taken between two batches, where the state and the log's end agree, from pointers, and the write of it runs beside the writes of the log.
  `Cut` gives the index it is taken at, starts the log's count anew, so one that fails is tried again after as many segments as a checkpoint waits for, and has the next append begin a stream of the log; `Checkpoint` takes that index, so none is written where no stream begins.
  So a stream begins at the segment after each checkpoint's index, whether the checkpoint is then written or not, and every place a reader starts at begins one: the first index, a checkpoint's next and a branch's first ([the log](the-log-and-the-revision.md)).
- **Writing.**
  The encoder is klauspost/compress' zstd at its fastest level, with a window of 1 MiB, one goroutine and low memory.
  A part is cut before a lease or a key once the part's bytes and those the encoder still holds reach 6 MiB, so with a request's limit it stays under the 8 MiB that the journals' kit proves.
  Two parts are on their way while a third is filled, in three buffers, and a buffer is used again only once the first send of its part was answered with success: a call that was cut may still be reading it, and a part must hold what its name says.
  The header object is created once every part was answered.
  A key is let go once it is encoded, so a version replaced since the cut does not stay for the whole checkpoint.
  A checkpoint that fails before its header object was first sent deletes the parts it sent, with one `Delete`, since no header can name them, unless its node stops: the parts of a node that stops or is killed go with the collections of the next two checkpoints.
  No index is tried twice by one node, or a late delete could take a part of the second try: at the index of the last checkpoint it wrote `Checkpoint` answers that it is there, and at the index of one that failed with that failure.
- **Reading.**
  Both objects are checked whole before a byte of them is decoded, since a frame's own checksum stands at its end, after a damaged length was believed: the header object against its CRC-32C, a part against its name.
  Four parts are read at a time, each checked and decoded as it arrives, and the numbers of leases and keys must be the header's.
  A start and `Fork` look at header objects alone: the keys under `checkpoint/` whose last segment has no dot.
  A start, a collection and `Fork` take only the objects directly under `checkpoint/` and `pins/`, whatever deeper levels a journal lists, so a prefix placed inside one of them is not seen there.
- **A start takes the newest checkpoint that reads whole.**
  It tries each header directly under its `checkpoint/`, from the newest down to the highest floor this node has read in the lock, whether it waits for the lock or holds it, and below them, while that floor is 0, the place where the log itself begins: the empty state at revision 1, or a branch's checkpoint in its source.
  Nothing below the floor is tried: a node that restored one there would find the floor past what it read and restore it again at every read of the lock, and so never take it.
  A process's first start comes before its first read of the lock, so it may restore one below the floor, and its next read of the lock makes it restore again.
  The log after the one it takes is there, since nothing above the floor is deleted.
  A checkpoint whose bytes do not match their sum, whose object is gone or whose keys do not come to their number is damaged: it is logged as an error with its name, one that is gone as a warning, and this node does not read it again.
  One whose object the journal answers with another error for five deadlines, ten seconds at the default, is passed over too, and not remembered; a read that is cut is sent again with twice as long and without end, since a slow link is no damage.
  When none is left, a start whose every candidate was damaged ends with their errors, and one that could not read some begins again at the newest and waits twice as long before it passes one over, so that an outage ends no node.
  A node that waits for the lock goes on waiting, since the holder's next checkpoint is one it can read, and takes a lock that is released, to end with the error.
  A format it does not know ends the start: an older Kitva must not go back past what a newer one wrote.
  A checkpoint passed over is not one this node read whole, so the last good one is kept until two good ones follow.
- **When one is written.**
  Once the log after the last has 4,096 segments (`-checkpoint-segments`) and one more for each 4 KiB that the last checkpoint this node wrote or read stored, 20,000 at most or the flag if it is higher.
  Or once the segments of that log hold, before compression, 64 MiB and no less than that checkpoint held.
  And on `POST /checkpoint` on the admin port.
- **Garbage collection.**
  The two newest checkpoints that this node read whole or wrote are kept, and the log after the older of them, so a checkpoint that cannot be read still leaves a start.
  They are the prefix's own, directly under its `checkpoint/`: a branch's start that restored its source's checkpoint does not count it, wherever the source lies.
  The floor comes from those two, never from a listing, and a node that knows fewer collects nothing.
  Every object under `checkpoint/` whose index is below the floor is deleted, unless a pin names that index, by a collection that starts after the checkpoint is written.
  So the parts of a checkpoint whose header object never landed go with the next two checkpoints, with no list of orphans, and a header object whose create was cut and landed after its parts were deleted is below the floor, where a node that has read the lock tries no start, a process's first start finds its parts gone and passes it over, and the next collection deletes it.
  A part above the floor is never deleted because no header names it yet: its header may be on its way.
  An index belongs to one writer, since a term begins with an append, so two writers never share a checkpoint's objects.
  The log after the floor is kept, but each term's first segment, which an earlier writer's late append must still meet, is kept below it too; a checkpoint's header lists the term starts at or below its index, so a start from it keeps them too.
  The objects go in one `Delete`.
  The log goes by `Trim`, in ascending batches of 100 indexes, from where the last collection stopped, and no log is listed: the collector has restored or followed every index it trims, so it knows each term start among them.
  The lock's `collected` moves up past each batch that was wholly trimmed, so that a collection cut short goes on from there ([the lock](the-lock.md)).
- **Nothing is deleted or trimmed before the lock carries a floor at or above it.**
  A collection asks for the older checkpoint's index as the lock's floor, waits until a write of the lock that carries it has taken effect, unless the lock carries it already, and only then lists the pins and deletes and trims, so a writer that was replaced removes nothing above the floor its lock already carried ([the lock](the-lock.md)).
- **Collections are combined.**
  A checkpoint, once written, asks for a collection; one runs at a time, and every checkpoint written while it runs joins the one that starts after it, which lists the checkpoints only then, so it covers them all, and at most one collection waits however fast checkpoints come.
  No checkpoint waits for its collection but the one `POST /checkpoint` writes, which answers once a collection that listed it is over, with that collection's error; when that error is nil and the writer knows two checkpoints whole, the lock carries a floor at or above the older of them, and a writer that knows fewer collected nothing (below).
  A collection runs until it is over or its writer is stopped or fenced, whatever becomes of the calls that asked for it: a call's context bounds only its own wait, so a call that joined is never ended by another's.
  One that its writer's stop ends is logged at INFO, since a stop is no failure: a call whose error is a cancellation once the stop has begun ([the lock](the-lock.md)), a wait the stop ends, or a check before a write that finds the writer stopped.
  One that a fence or any other error ends is logged as a warning, a call's error other than a cancellation after the stop among them.
- **The deadlines of a checkpoint and a collection grow without an end.**
  A checkpoint's read, a delete and a trim get half a minute before they are cut ([the lock](the-lock.md)), and are sent again with twice as long until they end otherwise, a collection's within the same collection, so that no size and no link is too much for them.
  Each create of a checkpoint's object is sent four times at most, with half a minute and a second for each MiB, twice as long after a cut, and a warning for each failure.
  A create that is refused is one of its own sends that landed: a part's name is its content, and the header object's index is this writer's.
  Before each send a collection checks that its writer is neither stopped nor fenced.
- **A branch is a prefix whose `root` object names its source**: `{parent, checkpoint, through}`, the source's newest checkpoint that reads whole and the last segment of its log.
  It starts from that checkpoint and the source's segments up to `through`, read in place, and so inherits every compaction its source made up to there, and writes its own log from `through + 1` under its own prefix.
  A branch is therefore taken at the source's last write, not at its last checkpoint, without asking the source's writer for anything, and copies nothing.
  `Fork` reads the source's checkpoints from the newest down, as a start does, the header object against its sum and each part against its name, holding none of it, and passes over one that is damaged or gone; with none whole the branch starts where the source's log begins, which the check of the floor below refuses once the source has collected.
  `Fork` finds `through` by reading the source's log: the indexes `c+1`, `c+2`, `c+4` and on, `c` being the checkpoint's, until one is absent, then a binary search between the last present and that one.
  It lists no log, and a source with neither a checkpoint nor a log is refused.
- **A pin keeps what a branch reads.**
  `pins/<branch>` in the source names the checkpoint and the segments the branch reads, and collection never deletes or trims past it.
  The branch deletes the pin in the collection that raises its own floor to the older of two checkpoints of its own, after the lock carries that floor, so that its source's checkpoint stays until two of its own follow, as every node keeps its last good checkpoint, and a node of the branch still reading the source below `through` starts over from the branch's checkpoint.
  A pin that a collection listed and no longer finds is no pin.
  Two branches whose names flatten alike share one pin, which the first of them to have two checkpoints deletes for both (below).
  `Fork` writes the pin, then reads the source's lock: a floor above the pinned checkpoint means a collection may have deleted what the pin names, and a source without a lock has no floor to check, so either fails the fork and leaves the pin behind.
- **A branch's first writer takes a term above its source's**, the highest its reading of the log has seen, so a branch of a source that had a takeover begins.
- **`kitva fork -from <url> -to <url>`** makes the branch; the two URLs name one journal, as `-journal` of `kitva run` does ([journals](journals.md)).
  Before it writes anything, `Fork` refuses an empty prefix for the branch, whose pin would be `<parent>pins/`, and reads `<branch>lock`: a lock there, or an answer that is not known, fails the fork.
  A lock is never deleted ([the lock](the-lock.md)), so every prefix where a node has taken the lock holds one; a node that starts on the branch's prefix while the fork runs is not seen.

## Why

- **A checkpoint costs as much as the state is large**, so the log must have grown as much to be worth one.
  A rule of a checkpoint every 512 segments whatever the state's size made a writer holding 200 MiB hold 1.7 GiB.
  The rule counts the last checkpoint's own bytes, which the ledger knows, in place of what the state weighs: they are what the next one costs.
- **Two checkpoints are kept** because a start must survive the newest being unreadable.
- **A checkpoint that the journal answers with errors is passed over** because DynamoDB answers so for a part its bucket has lost, and a disk for a bad sector.
  The wait doubles at each new pass since a start of 171 objects at a journal that answers one read in seven, with ten seconds for each pass, had not ended after six hours of the test's clock.
- **Parts** hold a checkpoint in three buffers of 6 MiB whatever the state's size, where one object of the whole state needed as much memory again for the moment, and S3 takes at most 5 GiB in one `PUT` ([uploading objects](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UploadingObjects.html)).
- **Collections are combined** because each waits for a write of the lock, while a small state can checkpoint faster than a slow journal answers: at `-checkpoint-segments 20` under etcd's `EtcdHighTraffic`, with a collection per checkpoint and a lock written every 2 s whose next write each waited for, a writer wrote 409 checkpoints in its first 16 s, a dump then held 377 of their goroutines waiting in `Collect`, and a `POST /checkpoint` sent 15 s earlier had not answered.
- **A branch that reads its source in place** is ready as soon as its `root` exists: in the lab, registered in 0.2 s with its instance leading at 0.4 s, its prefix holding 7 objects of 765 bytes and the source never asked for anything.

## Rejected

- **A checkpoint at a fixed number of segments.**
- **A branch made by copying a checkpoint**, or taken at the source's last checkpoint, which a source that is not checkpointing would have to be made to write.

## Consequences

- **The pin's gap is closed.**
  The pin is written after the source's objects are listed, and a collection that runs between the two lists the pins only once its floor is in the lock, so either it sees the pin or `Fork` sees its floor.
  How `Fork` creates and removes its pin is not settled: a fork that fails leaves its pin, and children whose names flatten alike share one pin key, so one branch's checkpoint deletes the other's pin, and the source may then collect what that branch still reads: the branch may serve without writes the source acknowledged, and once the pinned checkpoint is collected it never starts again, so the writes it acknowledged itself are lost.
- **Each term's first segment stays for good**: a few hundred bytes per takeover.
  Nothing lists the log, so they slow no listing.
- **A checkpoint is not incremental**: each holds the whole state.
- **A writer collects nothing until it knows two checkpoints whole**: one whose start restored a checkpoint collects after its own first, and a standby that kept up by following the log knows none of the writer's and collects after two of its own.
- **A checkpoint damaged after its writer wrote it is one that writer knows whole**, so a second damage before two good ones follow can leave nothing to start from.
  One wrong answer is damage to the node that got it, which reads that checkpoint no more until it starts again.
- **The collection shares the journal with the holder's reads of the lock**, and a journal that stalls under a large delete makes them miss their window ([the lock](the-lock.md)).
  A request trims 100 indexes at most, since thousands of deletes in one request kept a store from answering a write of the lock for seconds.

## Code

- `internal/ledger/log.go` — `restore`; `internal/ledger/checkpoint.go` — `Cut`, `Checkpoint`, `parts`, `create`, `patience`, `object`, `readCheckpoint`, `openHeader`, `Collect`, `CollectSoon`, `ask`, `collectOnce`, `uncut`, `collect`; `internal/ledger/branch.go` — `Fork`, `newestWhole`, `readWhole`, `pinKey`; `internal/ledger/ledger.go` — `list`; `proto/kitva/v1/kitva.proto` — `CheckpointHeader` and `Root`.
- `internal/ledger/parts_test.go` — `TestACheckpointIsWrittenAsPartsWithTheLeasesFirstAndRestoresWhole`, `TestAPartIsCutOnceItsBytesAndThoseTheEncoderHoldsReachItsSize`, `TestEachObjectOfACheckpointIsCheckedWholeBeforeAByteOfItIsDecoded`, `TestTwoPartsAreOnTheirWayAtOnceAndABufferIsFilledAgainOnlyOnceItsFirstSendSucceeded`, `TestAKeyIsLetGoOnceItIsEncoded`, `TestTheLastCheckpointsSizesAreThoseItsNodeWroteOrRead`, `TestCutReturnsTheLastIndexAndStartsTheLogsCountAnew`, `TestNoIndexIsTriedTwice`, `TestAStoreWhoseSpaceEndsMidCheckpointHoldsNoMoreAfterTwentyTriesThanAfterOne`, `TestTheCheckpointOfANodeThatStopsSendsNothingOnceItStopped`, `TestTheStartAndAForkTakeHeadersAlone`, `TestACollectionDeletesEveryObjectOfACheckpointBelowItsFloorUnlessAPinNamesItsIndex`, `TestACollectionsFloorComesFromCheckpointsItsNodeReadWholeOrWroteAndNeverFromAList`.
- `internal/ledger/damage_test.go` — `TestAStartPassesOverADamagedNewestCheckpointToTheOlderAndLosesNothing`, `TestAStartWhoseFirstCheckpointIsDamagedStartsFromWhereItsLogBegins`, `TestANodeThatWaitsWhileEveryCheckpointAtOrAboveTheFloorIsDamagedTakesAReleasedLockAndEndsWithTheError`, `TestAnOutageOfTheJournalEndsNoStart`, `TestAWriterKeepsItsLastGoodCheckpointUntilTwoGoodOnesFollowIt`, `TestAnUnknownFormatEndsTheStart`, `TestAStartOfManyObjectsAtAJournalThatRefusesMostReadsEnds`, `TestABranchUnderItsSourcesCheckpointsIsSeenByNoneOfTheSourcesStartCollectionAndFork`, `TestAProcesssFirstStartRestoresBelowTheFloorAndTheNextReadOfTheLockRestoresAgain`; `internal/server/server_test.go` — `TestALogWithoutATransactionStartedFromWhereItBeginsAnswersRevision1`.
- `internal/ledger/checkpoint_test.go` — the term starts kept, a stale collector, a collection that waits for its write of the lock, `TestACollectionCutShortGoesOnFromItsLastWholeBatch`, `TestAStandbyThatKeptUpTrimsOneIntervalOnceItTakesOver`, `TestACollectionThatIsOverMakesTheHolderWriteNothing`, `TestCollectionsAskedWhileOneWaitsForTheLockRunAsOne`, `TestACollectionKeepsWhatACheckpointInFlightNeeds`, `TestACallsCancellationEndsOnlyItsOwnWait`, `TestACollectionStopsWithItsWriter`, `TestACollectionEndedByItsWritersStopWarnsOfNothingAndOneEndedByAFenceWarns`, `TestACollectionEndedByAFailedTrimWhileItsWriterLivesWarns`, `TestACallThatFailsOtherwiseThanByItsWritersStopWarns`, `TestACollectionWritesNothingOnceItsWriterIsStoppedOrFenced`, `TestACollectionAskedAfterItsWriterEndedWritesNothing`, `TestACollectionQueuedWhenItsWriterEndsWritesNothing`, `TestACollectionLeavesNoGoroutineBehind`, `TestEveryCallThatJoinsTheWaitingCollectionReturns`, `TestEveryCallThatAsksForACollectionIsAnswered`; `internal/ledger/branch_test.go` — a branch's standby behind its source's collection, forks racing a collection, a source without a lock, a source that had a takeover, a source whose newest checkpoint is damaged, the pin kept until the branch's second checkpoint, a pin deleted between the listing and its read, a branch's prefix that holds a lock or is empty.
- `internal/ledger/deadline_test.go` — `TestEachObjectOfACheckpointIsSentFourTimesAtMostWithTwiceAsLongAfterACutAndAWarningForEachFailure`, `TestACollectionWhoseCallIsCutOnceItsWriterEndedSendsNoMore`, `TestEachCallOfAForkGetsHalfAMinuteAndIsSentOnce`.
- `internal/server/server.go` — `checkpoint`, and `due`, the rule for when one is written; `cmd/kitva/main.go` — `fork`, `POST /checkpoint`.
- `test/size/size_test.go` — `TestSize`: a checkpoint and a start of 1 GiB in a container of 3.5 GiB, which is never killed.
- `internal/server/takeover_test.go` — `TestACheckpointBoundsTheLog`, by automatic checkpoints and then a forced one, `TestACheckpointWaitsForOneSegmentMoreForEach4KiBTheLastOneStored`, `TestACheckpointIsDueAfterSegmentsForWhatTheLastStoredOrBytesForWhatItHeld`, `TestCheckpointsWrittenWhileAWriteOfTheLockIsHeldWaitForNoCollection`, `TestAForcedCheckpointAnswersItsCollectionsError`, `TestAForcedCheckpointThatIsNotWrittenFails`, `TestABranchSharesNothingItWrites`, `TestAStartThroughRefusedReads`.
