# A lock renewed with `If-Match` decides who tries to write and carries the floor that bounds every delete

Decided 2026-12-07, changed 2026-12-08.
Built; `internal/ledger/lock.go` holds it (`Acquire`, `renewOnce`, `renew`, `Release`) and the check of a reader's passes in `Acquire`; `internal/ledger/log.go` holds `Load`, which notes where each pass starts, and `Begin`'s check and confirmation.

## Decision

- **`lock` is one JSON object**: `holder` (a random id made at each start), `term`, `ttlMs`, `released`, `seq`, which every renewal counts up, and `floor`.
  An object store's tag is a digest of the content, so a renewal that wrote the same bytes would leave the tag as it was and a waiting instance would take a living writer's lock; `seq` prevents it.
- **The floor is at or above every index of the log that a collection has deleted.**
  A collection raises it before it deletes ([checkpoints and branches](checkpoints-and-branches.md)), and it never falls: every write of the lock is conditional on the version it replaces and carries that version's floor, a take, a renewal and a release alike.
  A lock created afresh starts at floor 0, which is right only at a prefix's or a branch's first start.
- **Taking it.**
  Absent: create it with `If-None-Match: *`.
  Released: replace it with `If-Match: <tag>`.
  Held: read it every twelfth of its validity; once the same tag has been seen for the whole `ttlMs`, replace it with `If-Match: <that tag>`.
  A renewal in between changes the tag, and the wait starts again.
  An instance that waits follows the log meanwhile, so that it is at the log's end when the lock runs out.
  The taker's term is above both the lock's and the highest its reading of the log has seen, so a branch's first writer starts above its source's terms.
- **A reader starts over once the floor passes it.**
  The ledger keeps the lowest index any pass over the log started from since the last read of the lock that succeeded, a node's first pass before it waits for the lock included.
  At every read of the lock that succeeds, an absent lock being a read with floor 0 and the read that would take it included, a floor above that index means the pass may have read a segment that a late create put back at a collected index, or stopped at a gap: the instance drops its state, restores from the newest checkpoint at its next pass, and takes the lock only at a later read.
  A read that fails clears nothing.
- **`Begin` checks, creates, then confirms.**
  Before it creates the term's first segment, it compares the index its own pass started from with the floor of the lock it holds, and restores and reads again under that lock if the floor is above; that check alone covers a take right after one that was refused or not known, where no pass ran between the two reads of the lock.
  Once the term's first segment lands, it renews the lock itself and returns only when that renewal has taken effect, so a term start that landed on an index a later holder collected stops the writer before it serves.
- **Holding it.**
  The holder replaces its lock every `-lock-renew` (2 s by default) with `If-Match`, valid for `-lock-ttl` (6 s).
  It counts its lock as valid until the moment it first sent the renewal that took effect plus the validity minus a sixth, and refuses every request outside that window with etcd's "no leader".
  A renewal whose answer is not known is sent again with the same bytes under the same tag until it settles, and a floor asked for meanwhile waits for the next one.
  A refusal is settled by reading the lock: the renewal's own bytes mean the answer was lost and the lock is as read, anything else means it stops.
- **No clock is shared.**
  The holder counts from the moment it first sent a renewal, a waiting instance from the moment it first saw that renewal's tag, which is later; each uses its own monotonic clock, and no time is written into the lock.
- **The fence on every write is the conditional create of the next segment** ([the log](the-log-and-the-revision.md)), and the lock fences what the log cannot: a collection deletes only up to a floor the lock carries, a new term serves only once the lock confirms it, and every reader trusts the lock's floor.
  `Begin` creates the term's first segment before the instance serves, so that an earlier writer's next create fails; if that index is taken, the new writer reads the segment, applies it, and tries the next, and one of a higher term means it has been replaced itself and stops.
- **A stop in order** ends the renewals and writes the lock once more with `released`, and the next writer takes it at once.
- **Never delete or rewrite the lock by hand.**
  After a deletion, a create of the lock that a node prepared before it, paused or held in the network, can land later with a floor below one written meanwhile, so the floor no longer bounds what was deleted and a late create of a segment can cost data.
  And the next node takes an absent lock at once while the old holder still answers reads.
- **The bucket's answers**: 412 is the refusal, and everything else, 409 included, is "not known", which is retried and then settled by reading ([conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)).
  At every start Kitva proves that the bucket enforces both conditions before it trusts it: it creates a probe object twice and replaces it under a wrong tag, and refuses to start unless both are refused.

## Why

- **The log alone does not fence a writer that was replaced.**
  A create sent before a takeover can land after the next writer collected that index, and so put a segment back where no start reads it, or acknowledge a write there.
  Four rules close it: a term's first segment is never collected, nothing is deleted before the lock carries a floor at or above it, `Begin` confirms its term start, and a reader starts over once the floor passes it.
  So the lock is part of the fence, and a write of it that lost the floor can cost data: "a mistake in it costs time and never data" no longer holds.
- **Wall-clock times in a lock need a margin for the skew between machines.**
  Kitva compares each side's own monotonic durations, so the holder's window ends before the taker's wait does, by the margin, whatever the wall clocks say.
- **A renewal's validity counts from its first send**, since a waiting instance may have seen its tag from then; counting from a retry that a read settled would let the old holder answer reads past the moment the new one takes the lock.
- **One renewal is one request**: 30 a minute at the defaults, where a renewal that reads and then writes is twice that.
  The floor adds nothing to that, and nothing to a write or to a standby's poll: a collection waits for the next renewal instead, unless the lock carries its floor already.

## Rejected

- **Wall-clock times in the lock**, for the reason above.
- **A guard on the clock in `Append`**: it is not enough without the readers' restart, and fails where the machine's clock stops.
- **A grace period before a delete**: a writer cut off from the bucket keeps sending fresh creates for as long as it is cut off, so no period is long enough.
- **A read of the lock after every create**: one more request on every write, where the floor costs none.

## Consequences

- **A takeover after a kill waits for the lock's validity** and little more; at the defaults, 6 s, plus one renewal's round trip for `Begin`'s confirmation.
  A longer validity cuts an idle instance's 30 renewals a minute and lengthens the wait; it is the operator's trade.
- **A collection waits for the next renewal**, at most `-lock-renew`, unless the lock carries its floor already.
- **A standby that fell behind the floor restores the newest checkpoint** instead of failing at the gap; a restore after a take right after a refused one runs in `Begin`, under the new lock, so one slower than the lock's validity loses that takeover to another node and nothing else.
- **Reads depend on assumptions that writes do not**: that the two clocks run at about the same rate, and that a holder does not stall between checking its window and sending an answer for longer than the margin, a sixth of the validity.
  A pause of the whole machine breaks them, since Go's monotonic clock does not count it: suspend, hibernation, a QEMU/KVM stop of a guest that keeps time on kvm-clock, a CRIU restore; the reader can then serve past its window by the length of the pause.
- **`kube-apiserver` outlives a Kitva that was replaced**: it answers reads from its cache and renews a kubelet's Lease in its own scratch.
  Kitva refuses and exits; whatever runs both must stop `kube-apiserver` with it.
- **A bucket that stalls takes Kitva's answers with it**, since the renewal waits behind the same bucket as a checkpoint or a collection of old objects: a renewal that misses its window leaves Kitva refusing with "no leader" until the next one lands.
  Not solved.
- **An instance that loses the bucket stays up and refuses**, and resumes if the bucket returns before anyone took the lock.

## Code

- `internal/ledger/lock.go` — the lock, `Acquire`, `renewOnce`, `Release`; `internal/ledger/log.go` — `Load`, `Begin`; `internal/ledger/ledger.go` — `probe`; `proto/kitva/v1/kitva.proto` — `Lock`.
- `internal/ledger/lock_test.go`, `internal/ledger/log_test.go` — the floor through every write of the lock, a renewal whose answer is lost, the validity, `Begin`'s confirmation and the readers' restart, each in a `testing/synctest` bubble.
- `internal/server/takeover_test.go` — `TestASecondNodeBesideALivingOneNeverWrites`, which fails on a renewal that writes the same bytes since `internal/bucket/memory.go` tags objects by digest as S3 does, `TestAWriterThatWakesAfterATakeoverWritesNothing`, `TestAStopInOrderHandsOverAtOnce`, `TestANodeWhoseFirstLoadMeetsAGapServes`.
- `internal/server/linearizable_test.go` — `TestLinearizableAcrossTakeovers`: five takeovers, checked by porcupine.
