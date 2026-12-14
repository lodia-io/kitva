# The log is a row of segments appended at the next index if it is absent, and one committer assigns the revisions

Decided 2026-12-07, changed 2026-12-10.
Built; `internal/ledger` holds the log on a journal's `Append`, `Read` and `Trim` ([journals](journals.md)), `internal/server/server.go` the committer.

## Decision

- **A segment is one entry of the log**, at an index from 1: the records of one group commit.
  A journal keeps it where it suits the store: the S3 journal as the object `<prefix>log/<20 digits>`, the directory journal as a record in one of the files `<prefix>log/<20 digits>.log`.
  A record is what a transaction did (its revision and its events, as `mvccpb.Event` without `prev_kv`), a lease granted, a lease revoked, a compaction accepted, or the start of a term.
  A batch's records keep the order in which its proposals were evaluated, a compaction's among them ([watch and compaction](watch-and-compaction.md)).
  The log is the watch stream, stored.
- **Segment `n+1` is appended only after segment `n` exists, and an append succeeds only if its index is absent.**
  Above the lock's floor the log has no holes and no forks, whoever writes it, and the revisions in it are one sequence.
  A writer whose next index is taken has been replaced.
  No answer, acknowledgement or start rests on any value at an index but the first one written there: an index above the lock's floor keeps its first value, and an append that lands late can put a segment back only at an index a collection trimmed, at or below the floor, where no start reads; a reader that reads it starts over before it serves, and a standby before it takes the lock ([the lock](the-lock.md)); two branches whose names flatten alike are the exception ([checkpoints and branches](checkpoints-and-branches.md)).
- **A new writer's first act is to append the next segment**, so a takeover is itself a write to the log.
- **One committer goroutine assigns revisions.**
  A transaction that changes something takes the newest revision plus one, as etcd does; one that changes nothing takes none.
  A new instance starts at revision 1, where etcd's begins.
- **Group commit.**
  The committer takes every proposal that is waiting, up to 512 or 8 MiB, evaluates them one after another against the newest state, writes one segment, and only then answers all of them.
  While an upload is in flight the next batch gathers; nothing waits for a timer.
- **Durable before visible.**
  Evaluation appends versions past the visible revision; reads and watches see the state as of `visible`, which moves only when the journal has answered.
  A compaction takes effect at the same moment, under the same lock and before any answer of its batch, so a read at the visible revision never misses a version that a compaction not yet durable would drop ([watch and compaction](watch-and-compaction.md)).
  A transaction whose compare failed is answered after the same append, since what it saw may not be durable yet.
- **A lost answer is settled by reading.**
  If the journal's answer to an append is not known, the writer appends the same bytes again, after 20 ms and then after twice as long up to a second; a refusal is then settled by reading the entry: its own bytes mean the first attempt landed, anything else means it has been replaced.
- **A failed writer stops.**
  An instance that finds another writer's segment at its index holds state it evaluated and never wrote: it answers nothing more and exits.
  A start from the journal is the only recovery, which keeps the code that rolls state back out of Kitva.

## Why

- **The fence on a write is the data's own.**
  An append that succeeds only if its index is absent is the one operation that decides who writes an index, with nothing kept apart from the entries and no request more.
  It cannot fence an append that lands after a collection trimmed its index, so the next writer's first segment is never trimmed and the lock carries the floor that the trims and the readers obey ([the lock](the-lock.md)).
- **No LSM is needed under the log**, and no log of Kitva's own above one: the state is served from memory, and the journal holds only a log and checkpoints.
- **Fencing by a conditional write of the next entry of a log is SlateDB's writer protocol** ([RFC 0001](https://github.com/slatedb/slatedb/blob/8b68800252064164397ca6ce53e5883dcfbc37b9/rfcs/0001-manifest.md)), which Kitva credits.
- **The revision is the one global order.**
  `kube-apiserver` exposes it as `resourceVersion`, its caches compare it and its clients hold it across restarts, so an instance may never hand out a revision twice, never go back, and never show a revision it could still lose.
  An empty instance answers revision 1 and not 0, which `kube-apiserver` refuses.

## Rejected

- **A fence on every write in the lock object**: the conditional append already decides, and the lock fences only what it cannot, the trims, the start of a term and the readers.
- **Appending segment `n+1` while `n` is in flight**: it needs a chain, each segment naming its predecessor, and a rule for orphans.
  Not built.
- **A timer for the batch**: a write alone then waits for the timer as well as the append.
- **Acknowledging a write before the journal holds it**, by quorum over followers' write-ahead logs: a write is acknowledged when the journal holds it, with or without followers.

## Consequences

- **One append at a time** bounds the write rate at the batch size over the journal's latency.
  A write alone waits for one append, and one that arrives during an append waits for up to two.
- **The journal must enforce both conditions**, an append refused where the index exists and a replace refused under a stale tag.
  A journal that ignores them would let two writers in, so a start proves them first ([journals](journals.md), [the lock](the-lock.md)).

## Code

- `internal/ledger/log.go` — `Append`, `Begin`, `Load`, `follow`; `internal/ledger/ledger.go` — `key`, which names a segment in messages; `proto/kitva/v1/kitva.proto` — the records, `Compaction` among them.
- `internal/ledger/checkpoint_test.go` — `TestAStaleCreateCannotRecreateACollectedSegment`, an append sent before a takeover that lands after the next writer collected its index, and `TestAStaleCreateMeetsAKeptTermStart`, the same when the answer was lost and the append sent again.
- `internal/server/server.go` — the committer, `propose`, `fail`.
- `internal/server/takeover_test.go` — `TestAWriteInFlightAtATakeoverIsNotAcknowledged`, `TestAWriterThatWakesAfterATakeoverWritesNothing`; `internal/server/twowriters_test.go` — `TestTwoWriters`; `internal/server/server_test.go` — `TestAStartFromTheBucketAlone`.
