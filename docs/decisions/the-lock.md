# A lock renewed with `If-Match` keeps a second writer from trying, and is not the fence

Decided 2026-12-07.
Built; `internal/ledger/ledger.go` holds it (`Acquire`, `Begin`, `renew`, `Release`).

## Decision

- **`lock` is one JSON object**: `holder` (a random id made at each start), `term`, `ttlMs`, `released` and `seq`, which every renewal counts up.
  An object store's tag is a digest of the content, so a renewal that wrote the same bytes would leave the tag as it was and a waiting instance would take a living writer's lock; `seq` prevents it.
- **Taking it.**
  Absent: create it with `If-None-Match: *`.
  Released: replace it with `If-Match: <tag>`.
  Held: read it every twelfth of its validity; once the same tag has been seen for the whole `ttlMs`, replace it with `If-Match: <that tag>`.
  A renewal in between changes the tag, and the wait starts again.
  An instance that waits follows the log meanwhile, so that it is at the log's end when the lock runs out.
- **Holding it.**
  The holder replaces its lock every `-lock-renew` (2 s by default) with `If-Match`, valid for `-lock-ttl` (6 s).
  It counts its lock as valid until the moment it sent the last successful renewal plus the validity minus a sixth, and refuses every request outside that window with etcd's "no leader".
  A refused renewal is settled by reading the lock: its own content means the answer was lost, another holder means it stops.
- **No clock is shared.**
  The holder counts from the moment it sent a renewal, a waiting instance from the moment it first saw that renewal's tag, which is later; each uses its own monotonic clock, and no time is written into the lock.
- **The fence on every write is not the lock** but the conditional create of the next segment ([the log](the-log-and-the-revision.md)).
  `Begin` creates the term's first segment before the instance serves, so that an earlier writer's next create fails; if that index is taken, the new writer reads the segment, applies it, and tries the next, and one of a higher term means it has been replaced itself and stops.
- **A stop in order** ends the renewals and writes the lock once more with `released`, and the next writer takes it at once.
- **The bucket's answers**: 412 is the refusal, and everything else, 409 included, is "not known", which is retried and then settled by reading ([conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)).
  At every start Kitva proves that the bucket enforces both conditions before it trusts it: it creates a probe object twice and replaces it under a wrong tag, and refuses to start unless both are refused.

## Why

- **With the fence in the log, the lock only decides who tries**, so a mistake in it costs time and never data.
- **Wall-clock times in a lock need a margin for the skew between machines.**
  Kitva compares each side's own monotonic durations, so the holder's window ends before the taker's wait does, by the margin, whatever the wall clocks say.
- **One renewal is one request**: 30 a minute at the defaults, where a renewal that reads and then writes is twice that.

## Rejected

- **Wall-clock times in the lock**, for the reason above.

## Consequences

- **A takeover after a kill waits for the lock's validity** and little more; at the defaults, 6 s.
  A longer validity cuts an idle instance's 30 renewals a minute and lengthens the wait; it is the operator's trade.
- **Reads depend on two assumptions that writes do not**: that the two clocks run at about the same rate, and that a holder does not stall between checking its window and sending an answer for longer than the margin, a sixth of the validity.
- **`kube-apiserver` outlives a Kitva that was replaced**: it answers reads from its cache and renews a kubelet's Lease in its own scratch.
  Kitva refuses and exits; whatever runs both must stop `kube-apiserver` with it.
- **A bucket that stalls takes Kitva's answers with it**, since the renewal waits behind the same bucket as a checkpoint or a collection of old objects: a renewal that misses its window leaves Kitva refusing with "no leader" until the next one lands.
  Not solved.
- **An instance that loses the bucket stays up and refuses**, and resumes if the bucket returns before anyone took the lock.

## Code

- `internal/ledger/ledger.go` — the lock, `probe`, `Begin`; `proto/kitva/v1/kitva.proto` — `Lock`.
- `internal/server/takeover_test.go` — `TestASecondNodeBesideALivingOneNeverWrites`, which fails on a renewal that writes the same bytes since `internal/bucket/memory.go` tags objects by digest as S3 does, `TestAWriterThatWakesAfterATakeoverWritesNothing`, `TestAStopInOrderHandsOverAtOnce`.
- `internal/server/linearizable_test.go` — `TestLinearizableAcrossTakeovers`: five takeovers, checked by porcupine.
