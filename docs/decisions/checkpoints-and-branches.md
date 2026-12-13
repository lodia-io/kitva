# A checkpoint is one object taken from pointers beside the writes, and a branch is a prefix that names its source and copies nothing

Decided 2026-12-07, changed 2026-12-13.
Built, but for the gaps under Consequences; `internal/ledger/checkpoint.go` (`Checkpoint`, `Collect`) and `internal/ledger/branch.go` (`Fork`) hold it, `kitva fork` and `POST /checkpoint` call it.

## Decision

- **A checkpoint is one object**, `checkpoint/<index, 20 digits>`: a header (the revision, the compacted revision, the log's index, the term, the leases) and every key that lives at that revision, each a length-delimited `mvccpb.KeyValue`.
  A start from it answers `Compact` by the compacted revision and holds nothing below the checkpoint's revision ([watch and compaction](watch-and-compaction.md)).
  It is taken between two batches, where the state and the log's end agree, from pointers, and the write of it runs beside the writes of the log.
- **When one is written.**
  Once the log after the last has 4,096 segments (`-checkpoint-segments`), or 64 MiB (`-checkpoint-bytes`) and no less than the state holds, and on `POST /checkpoint` on the admin port.
- **Garbage collection.**
  The two newest checkpoints are kept, and the log after the older of them, so a checkpoint that cannot be read still leaves a start, but on a branch with one checkpoint of its own, which deleted its pin at that checkpoint.
  Everything older is deleted by a collection that starts after the checkpoint is written, but each term's first segment, which an earlier writer's late append must still meet; a checkpoint's header lists the term starts at or below its index, so a start from it keeps them too.
  The old checkpoints go in one `Delete`.
  The log goes by `Trim`, in ascending batches of 100 indexes, from where the last collection stopped, and no log is listed: the collector has restored or followed every index it trims, so it knows each term start among them.
  The lock's `collected` moves up past each batch that was wholly trimmed, so that a collection cut short goes on from there ([the lock](the-lock.md)).
- **Nothing is deleted or trimmed before the lock carries a floor at or above it.**
  A collection asks for the older checkpoint's index as the lock's floor, waits until a write of the lock that carries it has taken effect, unless the lock carries it already, and only then lists the pins and deletes and trims, so a writer that was replaced removes nothing above the floor its lock already carried ([the lock](the-lock.md)).
- **Collections are combined.**
  A checkpoint, once written, asks for a collection; one runs at a time, and every checkpoint written while it runs joins the one that starts after it, which lists the checkpoints only then, so it covers them all, and at most one collection waits however fast checkpoints come.
  No checkpoint waits for its collection but the one `POST /checkpoint` writes, which answers once a collection that listed it is over, with that collection's error; when that error is nil, the lock carries a floor at or above the checkpoint before it.
  A collection runs until it is over or its writer is stopped or fenced, whatever becomes of the calls that asked for it: a call's context bounds only its own wait, so a call that joined is never ended by another's.
  One that its writer's stop ends is logged at INFO, since a stop is no failure: a call whose error is a cancellation once the stop has begun ([the lock](the-lock.md)), a wait the stop ends, or a check before a write that finds the writer stopped.
  One that a fence or any other error ends is logged as a warning, a call's error other than a cancellation after the stop among them.
- **The deadlines of a checkpoint and a collection grow without an end.**
  A checkpoint's read, a delete and a trim get half a minute before they are cut ([the lock](the-lock.md)), and are sent again with twice as long until they end otherwise, a collection's within the same collection, so that no size and no link is too much for them.
  A checkpoint's write gets half a minute and a second for each MiB, and is not sent again, since the state has moved on: the next checkpoint gets twice as long, and one that lands sets that back.
  Before each send a collection checks that its writer is neither stopped nor fenced.
- **A branch is a prefix whose `root` object names its source**: `{parent, checkpoint, through}`, the source's newest checkpoint and the last segment of its log.
  It starts from that checkpoint and the source's segments up to `through`, read in place, and so inherits every compaction its source made up to there, and writes its own log from `through + 1` under its own prefix.
  A branch is therefore taken at the source's last write, not at its last checkpoint, without asking the source's writer for anything, and copies nothing.
  `Fork` finds `through` by reading the source's log: the indexes `c+1`, `c+2`, `c+4` and on, `c` being the checkpoint's, until one is absent, then a binary search between the last present and that one.
  It lists no log, and a source with neither a checkpoint nor a log is refused.
- **A pin keeps what a branch reads.**
  `pins/<branch>` in the source names the checkpoint and the segments the branch reads, and collection never deletes or trims past it.
  The branch deletes the pin once it has a checkpoint of its own, and only after it raised its own floor to `through` the same way, so that a node of the branch still reading the source below `through` starts over from the branch's checkpoint.
  Two branches whose names flatten alike share one pin, which the first of them to have a checkpoint deletes for both (below).
  `Fork` writes the pin, then reads the source's lock: a floor above the pinned checkpoint means a collection may have deleted what the pin names, and a source without a lock has no floor to check, so either fails the fork and leaves the pin behind.
- **A branch's first writer takes a term above its source's**, the highest its reading of the log has seen, so a branch of a source that had a takeover begins.
- **`kitva fork -from <url> -to <url>`** makes the branch; the two URLs name one journal, as `-journal` of `kitva run` does ([journals](journals.md)).
  Before it writes anything, `Fork` refuses an empty prefix for the branch, whose pin would be `<parent>pins/`, and reads `<branch>lock`: a lock there, or an answer that is not known, fails the fork.
  A lock is never deleted ([the lock](the-lock.md)), so every prefix where a node has taken the lock holds one; a node that starts on the branch's prefix while the fork runs is not seen.

## Why

- **A checkpoint costs as much as the state is large**, so the log must have grown as much to be worth one.
  A rule of a checkpoint every 512 segments whatever the state's size made a writer holding 200 MiB hold 1.7 GiB.
- **Two checkpoints are kept** because a start must survive the newest being unreadable.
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
- **A checkpoint is built in memory and written as one `Create`**: a state of 1 GiB needs 1 GiB more for the moment, and S3's limit for one `PUT` is 5 GiB ([uploading objects](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UploadingObjects.html)).
  A multipart upload from a stream is the fix.
- **A checkpoint is neither compressed nor incremental.**
- **The collection shares the journal with the holder's reads of the lock**, and a journal that stalls under a large delete makes them miss their window ([the lock](the-lock.md)).
  A request trims 100 indexes at most, since thousands of deletes in one request kept a store from answering a write of the lock for seconds.

## Code

- `internal/ledger/checkpoint.go` — `Checkpoint`, `Collect`, `CollectSoon`, `ask`, `collectOnce`, `uncut`, `collect`; `internal/ledger/branch.go` — `Fork`, `pinKey`; `proto/kitva/v1/kitva.proto` — `CheckpointHeader` and `Root`.
- `internal/ledger/checkpoint_test.go` — the term starts kept, a stale collector, a collection that waits for its write of the lock, `TestACollectionCutShortGoesOnFromItsLastWholeBatch`, `TestAStandbyThatKeptUpTrimsOneIntervalOnceItTakesOver`, `TestACollectionThatIsOverMakesTheHolderWriteNothing`, `TestCollectionsAskedWhileOneWaitsForTheLockRunAsOne`, `TestACollectionKeepsWhatACheckpointInFlightNeeds`, `TestACallsCancellationEndsOnlyItsOwnWait`, `TestACollectionStopsWithItsWriter`, `TestACollectionEndedByItsWritersStopWarnsOfNothingAndOneEndedByAFenceWarns`, `TestACollectionEndedByAFailedTrimWhileItsWriterLivesWarns`, `TestACallThatFailsOtherwiseThanByItsWritersStopWarns`, `TestACollectionWritesNothingOnceItsWriterIsStoppedOrFenced`, `TestACollectionAskedAfterItsWriterEndedWritesNothing`, `TestACollectionQueuedWhenItsWriterEndsWritesNothing`, `TestACollectionLeavesNoGoroutineBehind`, `TestEveryCallThatJoinsTheWaitingCollectionReturns`, `TestEveryCallThatAsksForACollectionIsAnswered`; `internal/ledger/branch_test.go` — a branch's standby behind its source's collection, forks racing a collection, a source without a lock, a source that had a takeover, the pin deleted at the branch's first checkpoint and not before, a branch's prefix that holds a lock or is empty.
- `internal/ledger/deadline_test.go` — `TestACheckpointThatWasCutGivesTheNextTwiceAsLongUntilOneLands`, `TestACollectionWhoseCallIsCutOnceItsWriterEndedSendsNoMore`, `TestEachCallOfAForkGetsHalfAMinuteAndIsSentOnce`.
- `internal/server/server.go` — `checkpoint`, the rule for when one is written; `cmd/kitva/main.go` — `fork`, `POST /checkpoint`.
- `internal/server/takeover_test.go` — `TestACheckpointBoundsTheLog`, by automatic checkpoints and then a forced one, `TestCheckpointsWrittenWhileAWriteOfTheLockIsHeldWaitForNoCollection`, `TestAForcedCheckpointAnswersItsCollectionsError`, `TestAForcedCheckpointThatIsNotWrittenFails`, `TestABranchSharesNothingItWrites`, `TestAStartThroughRefusedReads`.
