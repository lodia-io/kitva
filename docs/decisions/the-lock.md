# A lock replaced under its tag decides who tries to write and carries the floor that bounds every trim

Decided 2026-12-07, changed 2026-12-13.
Built; `internal/ledger/lock.go` holds it (`Acquire`, `renewOnce`, `renew`, `Release`) and the check of a reader's passes in `Acquire`; `internal/ledger/log.go` holds `Load`, which notes where each pass starts, and `Begin`'s check and confirmation.

## Decision

- **`lock` is one JSON object**: `holder` (a random id made at each start), `term`, `ttlMs`, `released`, `seq`, which every renewal counts up, `floor` and `collected`.
  An object store's tag is a digest of the content, so a renewal that wrote the same bytes would leave the tag as it was and a waiting instance would take a living writer's lock; `seq` prevents it.
- **The floor is at or above every index of the log that a collection has trimmed.**
  A collection raises it before it trims ([checkpoints and branches](checkpoints-and-branches.md)), and it never falls: every write of the lock is conditional on the version it replaces and carries that version's floor, a take, a renewal and a release alike.
  A lock created afresh starts at floor 0, which is right only at a prefix's or a branch's first start.
- **`collected` says how far collections finished**: every index of the log at or below it has been trimmed, the terms' first segments excepted.
  It is what lets a collection start where the last one stopped and list no log; the floor cannot do that, since it is raised before the trims and bounds them from above.
  A take copies it with the floor from the lock it replaces, and on a branch the higher of it and `through`; a collection moves the ledger's own value, the next renewal writes it, and a release carries the lock's last written value with the rest.
  Nothing waits for that renewal, and a value that is too low only costs trims, since a trim of an index already gone succeeds.
- **Taking it.**
  Absent: create it.
  Released: replace it under the tag read.
  Held: read it every twelfth of its validity; once the same tag has been seen for the whole `ttlMs`, replace it under that tag.
  A renewal in between changes the tag, and the wait starts again.
  The instance's own: the read has found a take of this instance whose answer did not come, and settles it as a read settles an append, once the instance has restored if the floor it carries asks for it.
  The instance holds that lock, and counts it as valid only once `Begin` has renewed it, since when the take that landed was sent is not known.
  An instance that waits follows the log meanwhile, so that it is at the log's end when the lock runs out.
  The taker's term is above both the lock's and the highest its reading of the log has seen, so a branch's first writer starts above its source's terms.
- **A reader starts over once the floor passes it.**
  The ledger keeps the lowest index any pass over the log started from since the last read of the lock that succeeded, a node's first pass before it waits for the lock included.
  At every read of the lock that succeeds, an absent lock being a read with floor 0 and the read that would take it included, a floor above that index means the pass may have read a segment that a late append put back at a collected index, or stopped at a gap: the instance drops its state, restores from the newest checkpoint at its next pass, and takes the lock only at a later read.
  A read that fails clears nothing.
- **`Begin` checks, appends, then confirms.**
  Before it appends the term's first segment, it compares the index its own pass started from with the floor of the lock it holds, and restores and reads again under that lock if the floor is above; that check alone covers a take right after one that was refused or not known, where no pass ran between the two reads of the lock.
  Once the term's first segment lands, it renews the lock itself and returns only when that renewal has taken effect, so a term start that landed on an index a later holder collected stops the writer before it serves.
- **Holding it.**
  The holder replaces its lock every `-lock-renew` (2 s by default) under its tag, valid for `-lock-ttl` (6 s).
  `kitva run` refuses a period of zero or less and one of which two do not fit in five sixths of the validity: one answer that fails to come would let the lock lapse.
  It counts its lock as valid until the moment it first sent the renewal that took effect plus the validity minus a sixth.
  Outside that window it refuses every read with etcd's "no leader", and `/readyz` fails.
  It goes on taking writes, since a write is fenced by its append, whatever the lock says.
  What goes through the log's batches is a write only if its batch appends something: a batch that appended nothing, of transactions that only read, compares that failed and requests that the state refused, is answered only if the lock is valid once it was evaluated, and refused with "no leader" otherwise, its errors too.
  A renewal whose answer is not known is sent again with the same bytes under the same tag until it settles, and a floor asked for meanwhile waits for the next one.
  A refusal is settled by reading the lock: the renewal's own bytes mean the answer was lost and the lock is as read, anything else means it stops.
- **A stuck writer says so.**
  A writer is stuck once its append has not landed a whole validity after the append's first deadline, 8 s after the send for a small one at the defaults, and until it lands.
  It refuses new writes with "no leader" then, and `/readyz` fails, instead of letting each write wait behind the append.
  Its renewals go on, and it answers reads while its lock is valid, so a writer whose appends alone fail keeps the lock.
- **No clock is shared.**
  The holder counts from the moment it first sent a renewal, a waiting instance from the moment it first saw that renewal's tag, which is later; each uses its own monotonic clock, and no time is written into the lock.
- **The fence on every write is the append of the next segment at the next index, which succeeds only if the index is absent** ([the log](the-log-and-the-revision.md)), and the lock fences what the log cannot: a collection trims only up to a floor the lock carries, a new term serves only once the lock confirms it, and every reader trusts the lock's floor.
  `Begin` appends the term's first segment before the instance serves, so that an earlier writer's next append fails; if that index is taken, the new writer reads the segment, applies it, and tries the next, and one of a higher term means it has been replaced itself and stops.
- **A stop in order** ends the renewals and writes the lock once more with `released`, and the next writer takes it at once.
  What it cuts short is no failure: a read, a take of the lock, an append, a checkpoint or a collection it ends logs nothing above INFO, a batch whose append it ends is answered `kitva: stopped`, and `Serve` returns nil, so `kitva run` exits 0.
  A call is cut short by the stop only when the stop has begun and the call's error is a cancellation (`ledger.Canceled`): `context.Canceled`, which the ledger returns at its waits and the AWS SDK wraps, or gRPC's `Canceled`, which a provider's socket answers.
  Any other error is a failure, before the stop or after it, a cancellation in a shape `ledger.Canceled` does not know among them: it warns as it would without the stop, and one that ends `Serve`, a fence, a lock or a segment that does not parse among them, ends it with that error, so `kitva run` logs `ERROR msg=stopped` and exits 1.
  A kill ends `Serve` with an error too.
- **Never delete or rewrite the lock by hand.**
  After a deletion, a create of the lock that a node prepared before it, paused or held in the network, can land later with a floor below one written meanwhile, so the floor no longer bounds what was trimmed and a late append of a segment can cost data.
  And the next node takes an absent lock at once while the old holder still answers reads.
- **The journal's answers** are the contract's three outcomes ([journals](journals.md)): done, a refusal or not found that the store stated, and not known, which is every other answer.
  A refusal is a fact only after reading: a renewal or an append that is refused is settled by reading what is there, and its own bytes mean that its answer was lost.
  Anything else, a 409 on S3 among it ([conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)), is not known, and is sent again and then settled by reading.
  An answer with an empty tag, from a write or from a read of the lock, is not known as well: the renewals chain on the tag, and some stores take an empty one as no condition at all.
  `Acquire` counts an empty tag from its own read as a read that failed, and no replace of the lock is ever sent under an empty tag.
- **No call waits for its answer for good.**
  Each call the ledger makes has a deadline, 2 s and a second for each MiB it sends, and one that it cuts is not known, as above, and is sent again with twice as long, since the link may be too slow for the first.
  An append, the read that settles one, a standby's read of the lock and a take stop growing at four times the first, so that a small one lands soon after the journal answers again; every other call stops at a minute, but for those of [a checkpoint and a collection](checkpoints-and-branches.md).
  Reads of the log are in flight 16 at a time, and one that was cut is sent again only once every earlier one of its window is in: those cut together, since they share a slow link, would all be cut again, while alone 24 MiB pass in a minute at 3.4 Mbit/s.
  A start never ends over a link that cannot bring one segment in a minute.
  A renewal has half the lock's validity; a release has 5 s and is sent once; each call of `kitva fork` has half a minute and is sent once; the probe keeps its four sends.
  A longer deadline belongs to the one call that was cut, and whether it was is read from the call's own context, never from the error, which every journal words its own way; a call that fails otherwise keeps its deadline.
  The directory journal looks at no context, so a disk that hangs still holds its call.
- **The probe** runs at every start, before Kitva trusts the journal, on objects and a log of its own under `<prefix>probe/<id>/` ([journals](journals.md) lists its requests).
  It proves the conditions the lock and the log lean on: a create and an append are refused when their key or index exists, a replace is refused under an old tag, under `"0"` and for a missing key, a tag changes with the bytes and is never empty, and what was written is read back.
  A call whose answer is not known is sent again, four sends at most, and a refusal where success was due is settled by reading, since it may be the probe's own write whose answer was lost.
  Only an answer that no late write of the probe's own can explain breaks a rule, which Kitva does not wait out; any other failure ends the try, and the next one runs under a new id.

## Why

- **The log alone does not fence a writer that was replaced.**
  An append sent before a takeover can land after the next writer collected that index, and so put a segment back where no start reads it, or acknowledge a write there.
  Four rules close it: a term's first segment is never trimmed, nothing is trimmed before the lock carries a floor at or above it, `Begin` confirms its term start, and a reader starts over once the floor passes it.
  So the lock is part of the fence, and a write of it that lost the floor can cost data: "a mistake in it costs time and never data" no longer holds.
- **Wall-clock times in a lock need a margin for the skew between machines.**
  Kitva compares each side's own monotonic durations, so the holder's window ends before the taker's wait does, by the margin, whatever the wall clocks say.
- **A renewal's validity counts from its first send**, since a waiting instance may have seen its tag from then; counting from a retry that a read settled would let the old holder answer reads past the moment the new one takes the lock.
- **One renewal is one request**: 30 a minute at the defaults, where a renewal that reads and then writes is twice that.
  The floor adds nothing to that, and nothing to a write or to a standby's poll: a collection waits for the next renewal instead, unless the lock carries its floor already.
- **A store may never answer a request**: S3's guide has a client send a small one again after 2 s and then after 4 s ([timeouts and retries](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-design-patterns.html#optimizing-performance-timeouts-retries)).
  Without a deadline one such request held a start, a writer or its collections for good.
- **A read is checked after its batch was evaluated** and not only when it comes in: a lapsed lock lets writes in, so a transaction that only reads comes in with them, and its answer would be of a state that the next writer has replaced.
- **A writer is not stuck before a whole validity has passed**: a stall of 5 s that begins as a small append is sent never makes it one at the defaults, since the third send of the append goes out about 6 s after the first.

## Rejected

- **Wall-clock times in the lock**, for the reason above.
- **A guard on the clock in `Append`**: it is not enough without the readers' restart, and fails where the machine's clock stops.
- **A grace period before a delete**: a writer cut off from the journal keeps sending fresh appends for as long as it is cut off, so no period is long enough.
- **A read of the lock after every append**: one more request on every write, where the floor costs none.

## Consequences

- **A takeover after a kill waits for the lock's validity** and little more; at the defaults, 6 s, plus one renewal's round trip for `Begin`'s confirmation.
  A longer validity cuts an idle instance's 30 renewals a minute and lengthens the wait; it is the operator's trade.
- **A collection waits for the next renewal**, at most `-lock-renew`, unless the lock carries its floor already.
- **A standby that fell behind the floor restores the newest checkpoint** instead of failing at the gap; a restore after a take right after a refused one runs in `Begin`, under the new lock, so one slower than the lock's validity loses that takeover to another node and nothing else.
- **Reads depend on assumptions that writes do not**: that the two clocks run at about the same rate, and that a holder does not stall between checking its window and sending an answer for longer than the margin, a sixth of the validity.
  A pause of the whole machine breaks them, since Go's monotonic clock does not count it: suspend, hibernation, a QEMU/KVM stop of a guest that keeps time on kvm-clock, a CRIU restore; the reader can then serve past its window by the length of the pause.
- **`kube-apiserver` outlives a Kitva that was replaced**: it answers reads from its cache and renews a kubelet's Lease in its own scratch.
  Kitva refuses and exits; whatever runs both must stop `kube-apiserver` with it.
- **A journal that stalls takes Kitva's reads with it**, since the renewal waits behind the same journal as a checkpoint or a collection of old objects: a renewal that misses its window leaves Kitva refusing reads with "no leader" until the next one lands, and its writes waiting for their append until it is stuck.
  Not solved.
- **An instance that loses the journal stays up and refuses reads, and new writes once it is stuck**, and resumes if the journal returns before anyone took the lock.

## Code

- `internal/ledger/lock.go` — the lock, `Acquire`, `renewOnce`, `Release`; `internal/ledger/log.go` — `Load`, `Begin`; `internal/ledger/ledger.go` — `within`, a call under its deadline, `retry`, and `Canceled`, with `internal/ledger/canceled_test.go` — `TestOnlyACancellationAfterTheEndOfCtxIsWhatTheEndMadeOfACall`; `internal/ledger/probe.go` — the probe; `proto/kitva/v1/kitva.proto` — `Lock`.
- `internal/ledger/lock_test.go`, `internal/ledger/log_test.go` — the floor through every write of the lock, a renewal whose answer is lost, the validity, `Begin`'s confirmation, the readers' restart and an empty tag from a take, a renewal, a standby's read and the read that settles a renewal, each in a `testing/synctest` bubble.
- `internal/ledger/deadline_test.go` — the deadline of each call, what it gets after a cut, and that a stop in order is none.
- `internal/ledger/probe_test.go` — `TestTheProbeFindsEachBrokenRule`, `TestTheProbePassesWhereItsOwnWritesExplainAnAnswer`, `TestTheProbeGivesNoVerdictWhereItsOwnWritesMayExplainAnAnswer`.
- `internal/server/takeover_test.go` — `TestASecondNodeBesideALivingOneNeverWrites`, which fails on a renewal that writes the same bytes since `internal/journals/mem/mem.go` tags objects by digest as S3 does, `TestAWriterThatWakesAfterATakeoverWritesNothing`, `TestAStopInOrderHandsOverAtOnce`, `TestANodeStoppedWhileItWaitsForItsJournalReturnsNilAndWarnsOfNothing`, `TestANodeStoppedWhileItWaitsForItsJournalWarnsOfAFailure`, `TestAFenceThatAStopMeetsEndsTheNodeWithTheFence`, `TestAFailureThatAStopMeetsEndsTheNodeWithTheFailure`, `TestANodeThatEndsOtherwiseThanByAStopReturnsAnError`, `TestALivingNodeWarnsOfACallItsJournalFails`, `TestANodeWhoseFirstLoadMeetsAGapServes`.
- `internal/server/lapse_test.go` — `TestALapsedLockRefusesWhatAppendsNothingAndTakesWrites`, `TestALockThatRunsOutWhileABatchIsEvaluatedRefusesWhatAppendsNothing`, `TestABatchThatAppendsIsAnsweredWholeWhateverTheLockSays`, `TestAReadAfterAnotherWritersAcknowledgedWriteIsRefused`, `TestAStuckWriterTakesNoNewWriteUntilItsAppendLands`; `internal/ledger/stuck_test.go` — when a writer is stuck, for a small append and a large one, and that a stall of 5 s is too short for it.
- `internal/server/linearizable_test.go` — `TestLinearizableAcrossTakeovers`: five takeovers, checked by porcupine.
