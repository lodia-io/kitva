# A fork is its source's state written anew as the child's first checkpoint

Decided 2026-12-20.
Built; `internal/ledger/fork.go` (`Fork`) holds it, `kitva fork` calls it.

## Decision

- **`kitva fork -from <url> -to <url>` makes a second cluster out of a running or stopped one**, in the same journal or in another.
  It loads the source's state as a start does, the newest checkpoint that reads whole and the log after it, and writes that state under the child's prefix as the child's first checkpoint.
  The child has no log until a node serves it, names no source, and neither of the two ever reads or keeps anything for the other.
- **Of its source a fork asks gets, lists and reads alone**, and nothing of the source's writer, which goes on writing, checkpointing and collecting.
  On S3 and DynamoDB a key that may read and list the source, and not write it, is enough.
- **The steps**, where `c` is the index of the last entry of the source's log the fork read and `T` the highest term it saw:
  1. The source has a lock, which says that a node served it or that a fork finished there.
  2. The child's prefix holds no lock, nothing under `checkpoint/` and no first entry of a log.
     A prefix that a node served keeps its lock for good ([the lock](the-lock.md)); the other two are looked at since somebody may have deleted the lock.
  3. The child's journal keeps the rules of its contract: the probe, as at a node's start ([journals](journals.md)).
     The source's journal is not probed, since the probe writes.
  4. The source is loaded up to its first absent index, and then its lock is read, also when the load failed.
     A lock that is gone, or whose term or floor is lower than at the read before, or whose term is the same with another holder, fails the fork: the source was deleted meanwhile, and its log may have ended early for that.
     A floor above where the pass began reading has the fork start over from the newest checkpoint at or above that floor, four times at most.
     An entry that is refused has it restore once more ([the log](the-log-and-the-revision.md)).
  5. The fork claims the child: it creates the child's lock with a holder of its own, the term `T` and `unfinished`.
  6. It writes the checkpoint at index `c`, with the source's revision, compacted revision, leases and keys, the term `T` and no term starts, eight parts at once ([checkpoints](checkpoints.md)).
  7. It replaces that lock with a released one of the term `T` whose `floor` and `collected` are `c`.
- **A node waits at a lock that says `unfinished`.**
  It neither takes nor challenges it, reads it every `-lock-renew`, and says once in its log what it waits for.
  Once the fork has finished it finds a released lock whose floor is above what it read, so it restores the fork's checkpoint and takes the lock.
  A node that took the prefix before step 5 has it, and the fork fails.
- **A fork that failed after its claim leaves a prefix that nobody takes**, neither a node nor another fork: fork into another one.
  Its `checkpoint/` may be deleted and its lock never, since a node that waits there would take an absent lock and serve an empty cluster.
  A fork that failed before its claim leaves nothing but what a probe may leave, and can be run again into the same prefix.
  The error says which of the two it is.
- **An answer that is not known** at step 5 or 7 is settled by a read of the lock, and the write sent again, four times at most with half a minute each.
  Any lock without `unfinished` says that step 7 landed, since nobody but the fork takes the mark away, and a node may hold the lock by then.
  A step 7 that stays unknown fails the fork, and the error says that the child may be whole.
- **A fork ends**, where a node goes on for ever.
  A read that the journal answers with errors for a minute ends it, and one that has no answer of use for five, however its tries ended.
  A checkpoint of the source that cannot be read for ten seconds is passed over for the one before it, and when none is left the fork ends with their errors.
  Each failed try is logged as it comes.
- **The command** prints the revision, the number of keys and the index `c`, and logs how long the load and the write took.
  It refuses `mem://` on either side, which no other process reaches.
  It takes Go's memory limit from its container as `kitva run` does, since it holds the whole state as a node does.
  The child's prefix may be empty, as a cluster's may.
- **Into a directory a fork runs as the directory's owner.**
  Root is refused where the nearest directory of the child's prefix that is there is another user's, since that user's server could not open root's lock and checkpoint.
  Out of a directory it needs to write there, as the owner or root: whoever reads a log's last entry begins a file of that log ([journals](journals.md#the-log-on-a-directory)).

## Why

- **What a fork holds is its source's state at `c`, with every write acknowledged before the fork began.**
  Above the lock's floor each index holds the first value written there and the log has no hole, and the floor is raised before anything is trimmed ([the lock](the-lock.md)).
  The lock is read after the load, so with its floor at or below where the pass began every entry the pass read was a first value, and `c + 1` was not written yet when it was read.
  This holds for a source that nobody deletes under its fork: where the log's entries go before its lock, or the prefix is served anew up to a higher term and the floor had never been raised, the fork cannot tell the log's end from what was deleted.
- **No node serves half a fork, or an empty cluster in its place.**
  The lock is the first object a fork creates under the child and is created only if absent, so from step 5 to step 7 every node there waits.
  After step 7 the floor is `c`: a start tries no empty state above floor 0, so a fork's checkpoint that is damaged ends the start with an error.
- **A late request of a fork harms nobody.**
  A create meets the object that is there or, once the child has collected past `c`, is below the floor, and a second step 7 names a tag that is gone.
- **The child's terms and log begin above its source's**: its first writer takes a term above `T` and appends at `c + 1`.
- **A copy shares nothing.**
  A child that reads its source in place needs the source to keep what the child reads, so a fork that fails or is forgotten holds back its source's collection, a fault between the two loses writes of both, and neither can leave the other's journal.

## Rejected

- **A child that reads its source in place.**
- **A copy of the source's objects byte for byte**, which takes the source's log with it, and its term starts for good.
- **The claim before the load**: a source that cannot be read, the likeliest failure, would burn the child's prefix.
- **Deleting the lock of a failed fork**: a create of it may land later, over what began there since.
- **A lock that the fork renews as a writer does**: a fork that is killed would lose it to a node, which would begin an empty cluster.
- **Reading back what was written**: the time of the state once more, for damage that a start finds.

## Consequences

- **A fork costs a write of the whole state**, and its time is the state's size over the two links.
- **The child stands on one checkpoint until it has written one of its own.**
- **The child answers nothing below its revision**: a read or a watch from before it is answered "compacted" ([watch and compaction](watch-and-compaction.md)), and each lease's time begins anew at the child's start, as at every start.
- **The child's revisions count on from its source's**, and whoever needs the revision it was taken at keeps what the command prints.
- **Nothing follows the source after the fork.**

## Code

- `internal/ledger/fork.go` — `Fork`, `loadInto`, `unused`, `settle`; `internal/ledger/log.go` — `loadAbove`, which a writer's `Begin` shares; `internal/ledger/ledger.go` — `retry`; `internal/ledger/lock.go` — `Acquire`; `proto/kitva/v1/kitva.proto` — `Lock.unfinished`; `internal/server/server.go` — `Contents`; `internal/journals/file/file.go` — `CheckNotRoots`; `cmd/kitva/main.go` — `fork`.
- `internal/ledger/fork_test.go` — each step and each bound: a fork that fails, is interrupted or meets a node at each of its calls, a source that collects, is deleted or is damaged under the load, answers that are lost, a child in use.
- `internal/server/forksearch_test.go` — `TestAForkBesideItsSource`, the search of the schedules of a source that writes, a fork, and a node on the child's prefix ([proving it](proving-it.md)).
- `lab/run.py` — `copy`, the lab's fork of a tenant of 100 MiB into another bucket ([proving it](proving-it.md)).
- `test/size/size_test.go` — `TestSize`'s fork of 1 GiB in 3.5 GiB of memory ([proving it](proving-it.md)).
- `internal/server/fork_test.go` — `TestAForkIntoADirectoryHoldsItsSourcesRevisionsLeasesAndCompactions`, `TestAForkAndItsSourceShareNothingTheyWrite`; `cmd/kitva/main_test.go` — `TestForkTakesAServedPrefixOfOneJournalIntoAnotherWithAnEmptyPrefix`, `TestForkRefusesAJournalInMemoryOnEitherSide`, `TestForkRefusesRootAsTheWriterIntoADirectoryThatIsAnotherUsers`.
