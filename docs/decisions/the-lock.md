# A lock replaced under its tag decides who tries to write, is kept by reading it, and carries the floor that bounds every trim

Decided 2026-12-07, changed 2026-12-13.
Built; `internal/ledger/lock.go` holds it (`Acquire`, `keep`, `Release`) and the check of a reader's passes in `Acquire`; `internal/ledger/log.go` holds `Load`, which notes where each pass starts, and `Begin`'s check and confirmation.

## Decision

- **`lock` is one JSON object**: `holder` (a random id made at each start), `term`, `ttlMs`, `released`, `seq`, `floor`, `collected`, `challenger`, the id of an instance that asks whether the holder lives, and `awaited`, which says that the holder has answered a challenge in this term.
  Every write of its holder counts `seq` up and carries no challenger; a challenge changes the challenger alone.
  An object store's tag is a digest of the content, so an answer to a challenge that brought back the bytes of before it would let a write sent before the challenge land after the answer; `seq` prevents it.
- **The floor is at or above every index of the log that a collection has trimmed.**
  A collection raises it before it trims ([checkpoints and branches](checkpoints-and-branches.md)), and it never falls: every write of the lock is conditional on the version it replaces and carries that version's floor, a take, a challenge, its answer and a release alike.
  A lock created afresh starts at floor 0, which is right only at a prefix's or a branch's first start.
- **`collected` says how far collections finished**: every index of the log at or below it has been trimmed, the terms' first segments excepted.
  It is what lets a collection start where the last one stopped and list no log; the floor cannot do that, since it is raised before the trims and bounds them from above.
  A take copies it with the floor from the lock it replaces, and on a branch the higher of it and `through`; a collection moves the ledger's own value, and the next write of the lock carries it, whatever that write is for, a release among them.
  Nothing waits for that write, and a value that is too low only costs trims, since a trim of an index already gone succeeds.
- **Taking it.**
  Absent: create it.
  Released: replace it under the tag read.
  Held: challenge it, watch the challenge, and once it has stood unanswered for the whole `ttlMs`, replace the lock under the challenged version's tag.
  The instance's own: the read has found a take of this instance whose answer did not come, and settles it as a read settles an append, once the instance has restored if the floor it carries asks for it.
  The lock is valid from the send of that read if no challenge stands on it; one that does is answered first, and the lock is valid from the answer.
  A take that failed otherwise than by its deadline or by a refusal waits one read of the watch before the next.
  An instance that waits follows the log meanwhile, so that it is at the log's end when it takes the lock.
  The taker's term is above both the lock's and the highest its reading of the log has seen, so a branch's first writer starts above its source's terms.
- **A challenge** is the lock as it stands with the instance's id in `challenger`, written under its tag.
  An instance challenges a holder and a term that it has not challenged before at once, and then once every five validities, 30 s at the defaults; `ledger.Config.Challenge` sets that, and no flag does.
  It never challenges a lock that carries a challenge, and watches another instance's as its own.
  A challenge counts once a read of the lock has shown it, or a higher `seq` in the same term; until then it is sent again, at once where its deadline cut it or the store refused it, and one `-lock-renew` later where it failed otherwise.
  The watch reads the lock every twelfth of the validity, half a second at the defaults, at most half a `-lock-renew` apart, and for the last time when the validity is full.
  It counts from the answer of the read that showed the challenged version; a version that changed starts it anew, and the time between two answered reads counts for one `-lock-renew` at most.
  Between its challenges an instance reads the lock and the log's next index every `-lock-renew`.
- **An instance that was just started lets one that has waited go first.**
  The answer to a challenge marks the lock `awaited`, and every later write of its holder keeps the mark; a take makes a lock without it.
  An instance whose own challenge no holder has answered yet watches a challenge on an awaited lock for one `-lock-renew` and one read of the watch longer than the validity, 8.5 s at the defaults.
  A writer that crashes and is started again at once challenges its own old lock, and a standby sees that challenge up to one `-lock-renew` later.
  With equal watches the writer took its lock back after every crash, and nobody served while it waited.
  A lock that no other instance ever challenged carries no mark, so a lone node starts again as fast as the validity lets it.
  No rule of safety rests on the mark: it only makes a watch longer.
- **A reader starts over once the floor passes it.**
  The ledger keeps the lowest index any pass over the log started from since the last read of the lock that succeeded, a node's first pass before it waits for the lock included.
  At every read of the lock that succeeds, an absent lock being a read with floor 0 and the read that would take it included, a floor above that index means the pass may have read a segment that a late append put back at a collected index, or stopped at a gap: the instance drops its state, restores from the newest checkpoint at its next pass, and takes the lock only at a later read.
  A read that fails clears nothing.
- **`Begin` checks, appends, then confirms.**
  Before it appends the term's first segment, it compares the index its own pass started from with the floor of the lock it holds, and restores and reads again under that lock if the floor is above; that check alone covers a take right after one that was refused or not known, where no pass ran between the two reads of the lock.
  Once the term's first segment lands, it starts keeping the lock with a write of it, and returns only when that write is known to have landed, so a term start that landed on an index a later holder collected stops the writer before it serves.
- **Holding it.**
  The holder reads its lock every `-lock-renew` (2 s by default), whatever became of the reads before, and a read that failed is sent again after a quarter of that.
  A read that shows its id and its term, not released and with no challenger, makes the lock valid from the moment that read was sent, for `-lock-ttl` (6 s) minus a sixth.
  A read that shows anything else in the lock's place, or no lock, means that it stops.
  `kitva run` refuses a period of zero or less and one of which two do not fit in five sixths of the validity: one answer that fails to come would let the lock lapse.
  Outside that window it refuses every read with etcd's "no leader", and `/readyz` fails.
  It goes on taking writes, since a write is fenced by its append, whatever the lock says.
  What goes through the log's batches is a write only if its batch appends something: a batch that appended nothing, of transactions that only read, compares that failed and requests that the state refused, is answered only if the lock is valid once it was evaluated, and refused with "no leader" otherwise, its errors too.
- **The holder writes its lock for a reason**: to answer a challenge, to raise the floor for a collection, to confirm its term, and to release it.
  So a writer at rest writes nothing, and two writes of the lock a challenge are all that one standby adds.
  One version is written at a time, and a copy with the same bytes under the same tag follows every quarter of the validity until one is answered, so at most one of them lands; it makes the lock valid from the first one's send.
  A refusal is settled by a read of the lock: the version itself means that its answer was lost, the version it was to replace that it has not landed yet, and another holder or term that the writer was replaced.
- **A challenge is answered at once**, also while another version is on its way.
  It stands on the version which that one was to replace, so that one can land no more, and the answer takes its place with the floor it carried.
  A challenge is one answered already only if it stands on a version older than the last one known to have been in the lock, never than the last one sent.
- **A stuck writer says so.**
  A writer is stuck once its append has not landed a whole validity after the append's first deadline, 8 s after the send for a small one at the defaults, and until it lands.
  It refuses new writes with "no leader" then, and `/readyz` fails, instead of letting each write wait behind the append.
  It goes on keeping its lock, and it answers reads while its lock is valid, so a writer whose appends alone fail keeps the lock.
- **No clock is shared.**
  The holder counts from the moment it sent a read that showed no challenge, a waiting instance from the answer of the read that showed it one, which is later; each uses its own monotonic clock, and no time is written into the lock.
- **The fence on every write is the append of the next segment at the next index, which succeeds only if the index is absent** ([the log](the-log-and-the-revision.md)), and the lock fences what the log cannot: a collection trims only up to a floor the lock carries, a new term serves only once the lock confirms it, and every reader trusts the lock's floor.
  `Begin` appends the term's first segment before the instance serves, so that an earlier writer's next append fails; if that index is taken, the new writer reads the segment, applies it, and tries the next, and one of a higher term means it has been replaced itself and stops.
- **A stop in order** stops keeping the lock and writes it once more with `released`, and the next writer takes it at once.
  A `Begin` that fails after the take, and a stop that meets one, release the lock the same way.
  A release that is refused or whose answer is not known is followed by a read of the lock, which tells whether it is released, still this instance's under another tag, since a write that the stop cut short has landed or a challenge has, or another's.
  It is sent again until the lock is known to be released or another's, for 5 s, and drops a challenge it meets.
  A stop that meets a take which no read has settled writes the lock the take would have made, released, under the tag the take named: at most one of the two lands, and where the release is refused the read tells whether the lock is this instance's to release.
  What it cuts short is no failure: a read, a take of the lock, an append, a checkpoint or a collection it ends logs nothing above INFO, a batch whose append it ends is answered `kitva: stopped`, and `Serve` returns nil, so `kitva run` exits 0.
  A call is cut short by the stop only when the stop has begun and the call's error is a cancellation (`ledger.Canceled`): `context.Canceled`, which the ledger returns at its waits and the AWS SDK wraps, or gRPC's `Canceled`, which a provider's socket answers.
  Any other error is a failure, before the stop or after it, a cancellation in a shape `ledger.Canceled` does not know among them: it warns as it would without the stop, and one that ends `Serve`, a fence, a lock or a segment that does not parse among them, ends it with that error, so `kitva run` logs `ERROR msg=stopped` and exits 1.
  A kill ends `Serve` with an error too.
- **Never delete or rewrite the lock by hand.**
  After a deletion, a create of the lock that a node prepared before it, paused or held in the network, can land later with a floor below one written meanwhile, so the floor no longer bounds what was trimmed and a late append of a segment can cost data.
  And the next node takes an absent lock at once while the old holder still answers reads.
- **The journal's answers** are the contract's three outcomes ([journals](journals.md)): done, a refusal or not found that the store stated, and not known, which is every other answer.
  A refusal is a fact only after reading: a write of the lock or an append that is refused is settled by reading what is there, and its own bytes mean that its answer was lost.
  Anything else, a 409 on S3 among it ([conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)), is not known, and is sent again and then settled by reading.
  An answer with an empty tag, from a write or from a read of the lock, is not known as well: the writes of the lock chain on the tag, and some stores take an empty one as no condition at all.
  `Acquire` counts an empty tag from its own read as a read that failed, and no replace of the lock is ever sent under an empty tag.
- **No call waits for its answer for good.**
  Each call the ledger makes has a deadline, 2 s and a second for each MiB it sends, and one that it cuts is not known, as above, and is sent again with twice as long, since the link may be too slow for the first.
  An append, the read that settles one, a standby's read of the lock and a take stop growing at four times the first, so that a small one lands soon after the journal answers again; every other call stops at a minute, but for those of [a checkpoint and a collection](checkpoints-and-branches.md).
  Reads of the log are in flight 16 at a time, and one that was cut is sent again only once every earlier one of its window is in: those cut together, since they share a slow link, would all be cut again, while alone 24 MiB pass in a minute at 3.4 Mbit/s.
  A start never ends over a link that cannot bring one segment in a minute.
  The holder's read of its lock gets 2 s too, twice as long after a cut and twice what the last one answered took, four times the first at most, since the next is sent before it ends.
  A write of the lock by its holder has five sixths of the validity, as long as it could make the lock valid; a release has 5 s in all, where a write has 3 s and the read that says what became of it 2 s; each call of `kitva fork` has half a minute and is sent once; the probe keeps its four sends.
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
- **A lock kept by writing it costs a write every period**, for as long as the cluster exists and whether anybody waits for it or not: at S3 Standard's prices of 2026-12-06 in eu-central-1, $5.40 a million writes and $0.43 a million reads, the defaults' 30 a minute are $7.00 a month in writes and $0.56 in reads.
  What the periodic write told a waiting instance, a challenge tells it when it asks.
- **The holder's window ends before the watch does.**
  A read that showed no challenge was sent before any challenge that followed it landed, so before another instance could see that challenge; the holder counts five sixths of the validity from the one moment, the other all of it from the later one.
  So a read that shows a challenge makes nothing valid, and neither do the moment an answer arrives nor the send of a later copy of a write.
- **The gap rule keeps a stall of the journal from handing the lock over**: a stall that holds up the instance's reads holds up the holder's answer too, and once it ends the holder has had no time to answer.
  Counted as they are, the seconds of a stall would fill the watch.
- **One challenge at a time**: two instances that replaced each other's challenge would each start its watch anew, and a dead holder's lock would never be taken.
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

- **A takeover after a kill waits for the next challenge and then for the lock's validity**: 6 s at the defaults for a Kitva that starts after the kill, since it challenges at once, and up to 36 s for one that waited beside the writer, since its next challenge may be 30 s away.
- **The lock's validity rests on rule 9 of [the journals' contract](journals.md)**: once a read returned a new lock, no later read returns the old one.
  A journal that breaks it shows a holder its lock unchallenged after another instance has taken it, and the holder answers reads from a state that is no longer the last; `journaltest`'s `readers-beside-replaces` checks it, and the probe, which runs alone, cannot.
- **A collection waits for one write of the lock**, unless the lock carries its floor already.
- **A holder that can read its lock and not write it keeps it** while nobody challenges it; once an append waits it is stuck and says so, and a challenge it cannot answer ends with a takeover.
- **A standby that fell behind the floor restores the newest checkpoint** instead of failing at the gap; a restore after a take right after a refused one runs in `Begin`, under the new lock, so one slower than the lock's validity loses that takeover to another node and nothing else.
- **Reads depend on assumptions that writes do not**: that the two clocks run at about the same rate, and that a holder does not stall between checking its window and sending an answer for longer than the margin, a sixth of the validity.
  A pause of the whole machine breaks them, since Go's monotonic clock does not count it: suspend, hibernation, a QEMU/KVM stop of a guest that keeps time on kvm-clock, a CRIU restore; the reader can then serve past its window by the length of the pause.
- **`kube-apiserver` outlives a Kitva that was replaced**: it answers reads from its cache and renews a kubelet's Lease in its own scratch.
  Kitva refuses and exits; whatever runs both must stop `kube-apiserver` with it.
- **A journal that stalls takes Kitva's reads with it**, since the read of the lock waits behind the same journal as a checkpoint or a collection of old objects: once the last one answered is older than five sixths of the validity, Kitva refuses reads with "no leader" until the next one is, and its writes waiting for their append until it is stuck.
  Not solved.
- **An instance that loses the journal stays up and refuses reads, and new writes once it is stuck**, and resumes if the journal returns before anyone took the lock.

## Code

- `internal/ledger/lock.go` — the lock, `Acquire`, `keep`, `Release`; `internal/ledger/log.go` — `Load`, `Begin`; `internal/ledger/ledger.go` — `within`, a call under its deadline, `retry`, and `Canceled`, with `internal/ledger/canceled_test.go` — `TestOnlyACancellationAfterTheEndOfCtxIsWhatTheEndMadeOfACall`; `internal/ledger/probe.go` — the probe; `proto/kitva/v1/kitva.proto` — `Lock`.
- `internal/ledger/lock_test.go`, `internal/ledger/log_test.go` — the floor through every write of the lock, one whose answer is lost, `Begin`'s confirmation, the readers' restart and an empty tag from a take, a write of the lock by its holder, the read that settles it and a standby's read, each in a `testing/synctest` bubble.
- `internal/ledger/keep_test.go`, `internal/ledger/challenge_test.go` — how the holder keeps its lock and answers a challenge, how an instance that waits challenges it and takes it, and what a stall of 5 s, a kill, a slow store and one that loses the answers of its writes make of both.
- `internal/ledger/release_test.go` — a release that is refused, lost or never answered, a lock that is not this instance's to release, and a stop that meets a take.
- `internal/ledger/deadline_test.go` — the deadline of each call, what it gets after a cut, and that a stop in order is none.
- `internal/ledger/probe_test.go` — `TestTheProbeFindsEachBrokenRule`, `TestTheProbePassesWhereItsOwnWritesExplainAnAnswer`, `TestTheProbeGivesNoVerdictWhereItsOwnWritesMayExplainAnAnswer`.
- `internal/server/takeover_test.go` — `TestASecondNodeBesideALivingOneNeverWrites`, which requires a whole validity between the last read that showed the first node its lock unchallenged and the second node's takeover, `TestAWriterThatWakesAfterATakeoverWritesNothing`, `TestAStopInOrderHandsOverAtOnce`, `TestANodeStoppedWhileItWaitsForItsJournalReturnsNilAndWarnsOfNothing`, `TestANodeStoppedWhileItWaitsForItsJournalWarnsOfAFailure`, `TestAFenceThatAStopMeetsEndsTheNodeWithTheFence`, `TestAFailureThatAStopMeetsEndsTheNodeWithTheFailure`, `TestANodeThatEndsOtherwiseThanByAStopReturnsAnError`, `TestANodeThatEndsBeforeItServesLeavesNoLockHeld`, `TestALivingNodeWarnsOfACallItsJournalFails`, `TestANodeWhoseFirstLoadMeetsAGapServes`.
- `internal/server/lapse_test.go` — `TestALapsedLockRefusesWhatAppendsNothingAndTakesWrites`, `TestALockThatRunsOutWhileABatchIsEvaluatedRefusesWhatAppendsNothing`, `TestABatchThatAppendsIsAnsweredWholeWhateverTheLockSays`, `TestAReadAfterAnotherWritersAcknowledgedWriteIsRefused`, `TestAStuckWriterTakesNoNewWriteUntilItsAppendLands`; `internal/ledger/stuck_test.go` — when a writer is stuck, for a small append and a large one, and that a stall of 5 s is too short for it.
- `internal/server/linearizable_test.go` — `TestLinearizableAcrossTakeovers`: five takeovers, checked by porcupine.
