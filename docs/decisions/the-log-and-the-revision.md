# The log is a row of segments created with `If-None-Match: *` at the next index, and one committer assigns the revisions

Decided 2026-12-07, changed 2026-12-08.
Built; `internal/ledger` holds the log, `internal/server/server.go` the committer.

## Decision

- **A segment is one object**, `log/<index, 20 digits>`: the records of one group commit.
  A record is what a transaction did (its revision and its events, as `mvccpb.Event` without `prev_kv`), a lease granted, a lease revoked, or the start of a term.
  The log is the watch stream, stored.
- **Segment `n+1` is created only after segment `n` exists, with `If-None-Match: *`.**
  Above the lock's floor the log has no holes and no forks, whoever writes it, and the revisions in it are one sequence.
  A writer whose next index is taken has been replaced.
  No answer, acknowledgement or start rests on any value at an index but the first one written there: an index above the lock's floor keeps its first value, and a create that lands late can put a segment back only at an index a collection deleted, at or below the floor, where no start reads; a reader that reads it starts over before it serves, and a standby before it takes the lock ([the lock](the-lock.md)); two branches whose names flatten alike are the exception ([checkpoints and branches](checkpoints-and-branches.md)).
- **A new writer's first act is to create the next segment**, so a takeover is itself a write to the log.
- **One committer goroutine assigns revisions.**
  A transaction that changes something takes the newest revision plus one, as etcd does; one that changes nothing takes none.
  A new instance starts at revision 1, where etcd's begins.
- **Group commit.**
  The committer takes every proposal that is waiting, up to 512 or 8 MiB, evaluates them one after another against the newest state, writes one segment, and only then answers all of them.
  While an upload is in flight the next batch gathers; nothing waits for a timer.
- **Durable before visible.**
  Evaluation appends versions past the visible revision; reads and watches see the state as of `visible`, which moves only when the bucket has answered.
  A transaction whose compare failed is answered after the same upload, since what it saw may not be durable yet.
- **A lost answer is settled by reading.**
  If the bucket's answer to a create is lost, the writer creates the same bytes again; a refusal is then settled by reading the object: its own bytes mean the first attempt landed, anything else means it has been replaced.
- **A failed writer stops.**
  An instance that finds another writer's segment at its index holds state it evaluated and never wrote: it answers nothing more and exits.
  A start from the bucket is the only recovery, which keeps the code that rolls state back out of Kitva.

## Why

- **The fence on a write is the data's own.**
  A conditional create is the one operation that decides who writes an index, with nothing kept apart from the objects and no request more.
  It cannot fence a create that lands after a collection deleted its index, so the next writer's first segment is never collected and the lock carries the floor that the deletes and the readers obey ([the lock](the-lock.md)).
- **No LSM is needed under the log**, and no log of Kitva's own above one: the state is served from memory, and the bucket holds only a log and checkpoints.
- **Fencing by a conditional create of the next object of a log is SlateDB's writer protocol** ([RFC 0001](https://github.com/slatedb/slatedb/blob/8b68800252064164397ca6ce53e5883dcfbc37b9/rfcs/0001-manifest.md)), which Kitva credits.
- **The revision is the one global order.**
  `kube-apiserver` exposes it as `resourceVersion`, its caches compare it and its clients hold it across restarts, so an instance may never hand out a revision twice, never go back, and never show a revision it could still lose.
  An empty instance answers revision 1 and not 0, which `kube-apiserver` refuses.

## Rejected

- **A fence on every write in the lock object**: the conditional create already decides, and the lock fences only what it cannot, the deletes, the start of a term and the readers.
- **Uploading segment `n+1` while `n` is in flight**: it needs a chain, each segment naming its predecessor, and a rule for orphans.
  Not built.
- **A timer for the batch**: a write alone then waits for the timer as well as the upload.
- **Acknowledging a write before the bucket holds it**, by quorum over followers' write-ahead logs: a write is acknowledged when the bucket holds it, with or without followers.

## Consequences

- **One upload at a time** bounds the write rate at the batch size over the bucket's latency.
  A write alone waits for one `PUT`, and one that arrives during an upload waits for up to two.
- **The bucket must enforce both conditions.**
  A bucket that ignores them would let two writers in, so a start proves them first ([the lock](the-lock.md)).

## Code

- `internal/ledger/log.go` — `Append`, `Begin`, `Load`; `internal/ledger/ledger.go` — the key of a segment; `proto/kitva/v1/kitva.proto` — the records.
- `internal/ledger/checkpoint_test.go` — a create sent before a takeover that lands after the next writer collected its index, also when the answer was lost and the create sent again.
- `internal/server/server.go` — the committer, `propose`, `fail`.
- `internal/server/takeover_test.go` — `TestAWriteInFlightAtATakeoverIsNotAcknowledged`, `TestAWriterThatWakesAfterATakeoverWritesNothing`, `TestAKillAtEveryBucketCall`; `internal/server/server_test.go` — `TestAStartFromTheBucketAlone`.
