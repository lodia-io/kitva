# A lock replaced under its tag decides who tries to write, is kept by reading it, and carries the floor that bounds every trim

Decided 2026-12-07, changed 2026-12-13, 2026-12-17, 2026-12-18 and 2026-12-20.
Built; `internal/ledger/lock.go` holds it (`Acquire`, `keep`, `Release`) and the check of a reader's passes in `Acquire`; `internal/ledger/log.go` holds `Load`, which notes where each pass starts, and `Begin`'s check and confirmation.

## Decision

- **`lock` is one JSON object**: `holder`, a random id made at each start, `term`, `ttlMs`, `released`, `seq`, `floor`, `collected`, `challenger`, the id of an instance that asks whether the holder lives, `address`, where the holder's admin port is reached, as its `-advertise` says, `awaited`, set once the holder has answered a challenge in this term, and `unfinished`, which a fork sets while it writes under the prefix ([forks](forks.md)).
  A write of its holder counts `seq` up and carries no challenger; a challenge changes the challenger alone.
  On an object store a tag is a digest of the content: without `seq` an answer could bring back the tag of before the challenge, and a write sent before it could land after the answer.
- **The floor is at or above every index of the log that a collection has trimmed.**
  A collection raises it before it trims ([checkpoints](checkpoints.md)), and it never falls: every write of the lock is conditional on the version it replaces and carries that version's floor, a take, a challenge, its answer and a release alike.
  A lock created afresh starts at floor 0, which is right only at a prefix's first start.
- **`collected` says how far collections finished**: every index of the log at or below it has been trimmed, the terms' first segments excepted.
  It is what lets a collection start where the last one stopped and list no log; the floor cannot do that, since it is raised before the trims and bounds them from above.
  A take copies it with the floor from the lock it replaces; a collection moves the ledger's own value, and the next write of the lock carries it, whatever that write is for, a release among them.
  Nothing waits for that write, and a value that is too low only costs trims, since a trim of an index already gone succeeds.
- **Taking it.**
  An absent lock is created, and a released one is replaced under the tag read.
  A held one is challenged, and replaced once the challenge has stood unanswered for the whole `ttlMs`.
  One that says `unfinished` is neither taken nor challenged: the instance goes on reading it until the fork that wrote it has replaced it, for ever if that fork failed.
  One that is the instance's own already is a take whose answer did not come: the read that finds it settles it, and the lock is valid from that read's send.
  First the instance answers a challenge that stands on it, and then the lock is valid from the answer's send, and it restores if the floor it carries asks for that.
  A take that failed otherwise than by its deadline or by a refusal waits one read of the watch before the next.
  An instance that waits follows the log, so that it is at the log's end when it takes the lock.
  The taker's term is above the lock's and the highest it has seen in the log, so that an instance whose lock somebody deleted is not fenced by its own log.
- **A challenge** is the lock as it stands with the instance's id in `challenger`, written under its tag.
  An instance challenges a holder or a term new to it at once, again after one validity, then after two and after four, and then every five, 30 s at the defaults (`ledger.Config.Challenge`, and no flag).
  In between it reads the lock and the log's next index every `-lock-renew`.
  It never challenges a lock that carries a challenge, and watches another instance's as its own.
  A challenge is answered once a read shows the lock of the same holder and term with a higher `seq` and marked `awaited`.
  A higher `seq` alone may be the write that confirmed the term or raised the floor, sent before the holder saw any challenge.
  Until then it is sent again, at once where its deadline cut it or the store refused it, and one `-lock-renew` later where it failed otherwise.
  For one validity after a question that got no answer, that wait is a twelfth of the validity.
  The watch begins with the answer of the read that showed the challenge, and anew when the version changes.
  It reads the lock every twelfth of the validity, half a second at the defaults, at most half a `-lock-renew` apart, and last when the validity is full.
  The time between two answered reads counts for one `-lock-renew` at most.
- **An instance that was just started lets one that has waited go first.**
  The answer to a challenge marks the lock `awaited` for the rest of the term; a take makes a lock without the mark.
  An instance whose own challenge no holder has answered yet watches one on an awaited lock for a `-lock-renew` and a read of the watch longer, 8.5 s at the defaults.
  Otherwise a writer that crashes and is started again at once would take its lock back every time: it challenges its own old lock, and a standby sees that challenge up to one `-lock-renew` later.
  A lone node finds no mark and waits no longer, unless another waited beside it in that term.
  The mark only makes a watch longer, so no rule of safety rests on it.
- **An instance that waits asks the holder itself, where it can.**
  `kitva run -advertise host:port` says where an instance's admin port is reached, and the lock it takes carries that as `address`.
  `/alive` there answers the writer's id, its term and the index of the log's end while it serves, its lock is valid and it is not stuck, and 503 otherwise.
  Once the holder has answered its first challenge, the instance asks there every twelfth of the validity, half a second at the defaults, and gives the answer as long.
  While the id and the term it knows answer, and the log ends where its own state does, it sends the journal nothing.
  When the log has grown it reads the new segments and then the lock, until a read of the lock succeeds: the floor may have passed what it has just read.
  It does so a `-lock-renew` after its last read of the lock at the soonest, so beside a busy writer it goes to the journal no more often than one that cannot ask.
  When the answers stop, or another id or term gives one, it reads the lock and challenges at once.
  It asks again once the holder has answered a challenge, its own or another instance's.
  A question that was answered also starts the waits between challenges over at one validity.
  For one validity after the first answer that did not come it reads the lock every twelfth of it, so it takes a lock released in order within half a second at the defaults.
  Where the lock has no address, or no answer has come from there since the last challenge, it challenges as above, and tries the address once after each challenge that is answered.
  No answer takes a lock or keeps it: every take waits out a challenge in the journal.
- **A reader starts over once the floor passes it.**
  The ledger keeps the lowest index any pass over the log started from since the last read of the lock that succeeded, a node's first pass before it waits for the lock included.
  At every read of the lock that succeeds, an absent lock being a read with floor 0 and the read that would take it included, a floor above that index means the pass may have read a segment that a late append put back at a collected index, or stopped at a gap: the instance drops its state, restores from the newest checkpoint at or above that floor that reads whole at its next pass ([checkpoints](checkpoints.md)), and takes the lock only at a later read.
  A read that fails clears nothing.
- **`Begin` checks, appends, then confirms.**
  Before it appends the term's first segment, it compares the index its own pass started from with the floor of the lock it holds, and restores and reads again under that lock if the floor is above.
  That check alone covers a take right after one that was refused or not known, or right after a question that got no answer, where no pass ran between the two reads of the lock.
  A pass that ends on an entry it refuses has it restore and read again once more, whatever the passes before it did, since a checkpoint written since may stand past the damage ([the log](the-log-and-the-revision.md)).
  Once the segment landed, it starts keeping the lock with a write of it, and returns only when that write is known to have landed, so a term start at an index that a later holder collected stops the writer before it serves.
- **Holding it.**
  The holder reads its lock every `-lock-renew`, 2 s by default, whatever became of the reads before, and a read that failed is sent again after a quarter of that.
  A read that shows the lock its own, of its term and unchallenged makes it valid for five sixths of `-lock-ttl`, 6 s by default, from that read's send.
  A read that shows it released, another's, or no lock stops the writer.
  `kitva run` refuses a period of zero or less and one of which two do not fit in those five sixths, since one answer that fails to come would let the lock lapse.
  With two that just fit it still lapses then, for about as long as a call takes.
  While its lock is not valid the writer refuses every read with etcd's "no leader", and `/readyz` fails.
  It goes on taking writes, since each is fenced by its append.
  A segment that appended nothing, which only the last of a batch can be, of transactions that only read, compares that failed and requests that the state refused, is answered, its errors too, only if the lock is valid once it was evaluated.
- **The holder writes its lock for a reason**: to answer a challenge, to raise the floor for a collection, to confirm its term, and to release it.
  So a writer at rest writes nothing, and one standby adds two writes a challenge.
  One version is written at a time, and once it landed it makes the lock valid from its first send.
  Until it is answered, a copy with the same bytes under the same tag follows every quarter of the validity, and after a quarter of `-lock-renew` where a send failed at once, so at most one of them lands.
  A refusal is settled by a read, which shows that the version landed and its answer was lost, that the one it was to replace still stands, or that the writer was replaced.
- **A challenge is answered at once**, also while another version is on its way.
  It stands on the version which that one was to replace, so that one can land no more, and the answer takes its place and its floor.
  A challenge has been answered already only if it stands on a version older than the last one known to have been in the lock, whatever was sent since.
- **A stuck writer says so.**
  A writer is stuck once its append has not landed for a whole validity past the append's first deadline, 8 s after the send for a small one at the defaults, and until it lands.
  It refuses new writes with "no leader" then, and `/readyz` fails, instead of letting each write wait behind the append.
  It keeps its lock and answers reads while that is valid, also where its appends alone fail.
- **No clock is shared.**
  The holder counts from the moment it sent a read that showed no challenge, a waiting instance from the answer of the read that showed it one, which is later; each uses its own monotonic clock, and no time is written into the lock.
- **The fence on every write is the append of the next segment at the next index, which succeeds only if the index is absent** ([the log](the-log-and-the-revision.md)), and the lock fences what the log cannot: a collection trims only up to a floor the lock carries, a new term serves only once the lock confirms it, and every reader trusts the lock's floor.
  `Begin` appends the term's first segment before the instance serves, so that an earlier writer's next append fails; if that index is taken, the new writer reads the segment, applies it, and tries the next, and one of a higher term means it has been replaced itself and stops.
- **A stop in order** stops keeping the lock, waits up to 2 s for its clients' streams to end, and writes the lock once more with `released`.
  The streams are sent nothing from the state by then, so nothing needs the lock.
  A challenge that comes meanwhile stands until the release drops it, so a stop that is killed before its release costs an instance that waits no more than a kill.
  An instance that starts then takes it at once, one that asks the writer within half a second, and one that cannot ask up to one `-lock-renew` later.
  A `Begin` that fails after the take, and a stop that meets one, release the lock the same way.
  A release that is refused or whose answer is not known is followed by a read, which shows the lock released, another's, or still this instance's under another tag, where a write that the stop cut short has landed or a challenge has.
  It is sent again until the lock is known to be released or another's, for 5 s, and drops a challenge it meets.
  A stop that meets a take which no read has settled writes the lock that take would have made, released, under the tag it named, so at most one of the two lands; where the release is refused, the read tells whose the lock is.
- **What a stop cuts short is no failure**: a call that it ends logs nothing above INFO, a segment whose append it ends is answered `kitva: stopped`, and so is the rest of its batch, and `Serve` returns nil, so `kitva run` exits 0.
  The stop cut a call short only if it had begun and the call's error is a cancellation (`ledger.Canceled`): `context.Canceled`, which the ledger returns at its waits and the AWS SDK wraps, or gRPC's `Canceled`, which a provider's socket answers.
  Any other error is a failure, before the stop or after it, a cancellation in another shape among them.
  It warns, and one that ends `Serve`, such as a fence or a lock that does not parse, has `kitva run` log `ERROR msg=stopped` and exit 1.
  A kill ends `Serve` with an error too.
- **Never delete or rewrite the lock by hand.**
  After a deletion, a create of the lock that a node prepared before it, paused or held in the network, can land later with a floor below one written meanwhile, so the floor no longer bounds what was trimmed and a late append of a segment can cost data.
  And the next node takes an absent lock at once while the old holder still answers reads.
- **The journal's answers** are the contract's three outcomes ([journals](journals.md)): done, a refusal or not found that the store stated, and not known, which is every other answer.
  A refusal is a fact only after reading: a write of the lock or an append that is refused is settled by reading what is there, and its own bytes mean that its answer was lost.
  Anything else, a 409 on S3 among it ([conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)), is not known, and is sent again and then settled by reading.
  An answer with an empty tag, to a write or a read of the lock, is not known as well, and no replace is ever sent under one: the writes of the lock chain on the tag, and some stores take an empty one as no condition at all.
- **No call waits for its answer for good.**
  Each call the ledger makes has a deadline, 2 s and a second for each MiB it sends.
  One that it cuts is not known, as above, and is sent again with twice as long, since the link may be too slow for the first; a call that fails otherwise keeps its deadline.
  Whether the deadline cut a call is read from the call's own context, never from the error, which every journal words its own way.
  An append, the read that settles one, a standby's read of the lock and a take stop growing at four times the first, so that a small one lands soon after the journal answers again; every other call stops at a minute, but for those of [a checkpoint and a collection](checkpoints.md).
  A start reads the log in windows that double up to 64 entries, every read of a window at once, and a window holds no more than 64 MiB at the size of the last window's largest entry: the window after one of large entries is bounded, and a window of large entries after one of small ones may hold 512 MiB, 64 entries of 8 MiB.
  A read that was cut is sent again only once every earlier one of its window is in: together they would all be cut again by the slow link they share, while alone 24 MiB pass in a minute at 3.4 Mbit/s.
  A start never ends over a link that cannot bring one segment in a minute.
  The holder's read of its lock has twice as long as the last one answered or cut took, 2 s at least and 8 s at most, since the next is sent before it ends.
  Its write of the lock has five sixths of the validity, as long as it could make the lock valid, and a release 5 s in all.
  A read of `kitva fork` goes on like a node's and ends at a minute of errors or five without an answer, and its writes of the child's lock have half a minute and are sent four times at most ([forks](forks.md)).
  A call of the probe is sent four times at most.
  The directory journal looks at a context only until a call has its turn on the log, so a disk that hangs still holds the call it has, and a stop waits for an append that it holds before it ends its clients' streams.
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
- **An instance that waits and asks over the network costs the journal nothing at rest**, and misses a dead writer within a second, at the defaults, instead of at its next challenge:

  | at rest and at the defaults, 30 days at the same prices | requests an hour | cost | takes over after a kill |
  |---|---|---|---|
  | the writer | 1,800 reads | $0.56 | |
  | an instance that asks it | none | $0 | 6 to 7 s later, 7.5 s at most where the host hangs |
  | an instance that cannot | 4,300 reads, 118 challenges and their answers | $2.25 | 4 to 38 s later |

- **The holder's window ends before the watch does.**
  A read that showed no challenge was sent before any challenge that followed it landed, so before another instance could see that challenge; the holder counts five sixths of the validity from the one moment, the other all of it from the later one.
  So a read that shows a challenge makes nothing valid, and neither do the moment an answer arrives nor the send of a later copy of a write.
- **The gap rule keeps a stall of the journal from handing the lock over**: a stall that holds up the instance's reads holds up the holder's answer too, and once it ends the holder has had no time to answer.
  Counted as they are, the seconds of a stall would fill the watch.
- **The waits between challenges start short**, since a writer is likeliest to die soon after it failed to answer or took over, and the three more challenges cost six writes a term.
- **One challenge at a time**: two instances that replaced each other's challenge would each start its watch anew, and a dead holder's lock would never be taken.
- **A store may never answer a request**: S3's guide has a client send a small one again after 2 s and then after 4 s ([timeouts and retries](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-design-patterns.html#optimizing-performance-timeouts-retries)).
  Without a deadline one such request held a start, a writer or its collections for good.
- **A read is checked after its segment was evaluated** and not only when it comes in: a lapsed lock lets writes in, so a transaction that only reads comes in with them, and its answer would be of a state that the next writer has replaced.
- **A writer is not stuck before a whole validity has passed**: a stall of 5 s that begins as a small append is sent never makes it one at the defaults, since the third send of the append goes out about 6 s after the first.

## Rejected

- **Wall-clock times in the lock**, for the reason above.
- **A guard on the clock in `Append`**: it is not enough without the readers' restart, and fails where the machine's clock stops.
- **An answer over the network that keeps or takes the lock**: the journal would no longer be the only judge, and two instances that reach it and not each other would each be right.
- **A grace period before a delete**: a writer cut off from the journal keeps sending fresh appends for as long as it is cut off, so no period is long enough.
- **A read of the lock after every append**: one more request on every write, where the floor costs none.

## Consequences

- **A takeover after a kill waits until a challenge has stood for the validity**, 6 s at the defaults, which the times below are for.
  A Kitva that starts after the kill challenges at once, and takes the lock after 6 s, 8.5 s where the lock is awaited.
  One that asked the writer takes it 6 to 7 s after the kill, 7.5 s at most where the host hangs.
  One that could not ask takes it 4 to 38 s after the kill: its challenge may stand already, or the next may be 30 s away.
  Where the writer had just begun, a question had got no answer shortly before the kill, or a last write of the lock landed as the writer died, the next challenge may be 14 s away, and the lock is taken about 20 s after the kill at most.
  The longer no question had got an answer, the closer this comes to the 38 s above.
- **An instance that is answered learns that it lost the journal only once the log grows** or the writer falls silent, since it sends the journal nothing before.
- **A path that loses questions costs writes of the lock**: each answer that fails to come after one that did makes a challenge and its answer.
  Where one question in ten is lost at random, at the defaults, that is 1,000 writes an hour, and for over a third of the time nobody is asked.
  A living writer that answers no question for a minute is challenged four times in it and once after, which is ten writes.
- **`/alive` asks nobody who they are**, like the rest of the admin port, and its answer is not signed.
  Whoever can answer at the address of a dead writer keeps an instance waiting, and can take no lock and change no data.
- **The lock's validity rests on rule 9 of [the journals' contract](journals.md)**: once a read returned a new lock, no later read returns the old one, also while the answer of the write that made it is still to come.
  A journal that breaks it shows a holder its lock unchallenged after another instance has taken it, and the holder answers reads from a state that is no longer the last.
  AWS documents it for reads that follow an answered write only, on S3 ([consistency](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel)) and on DynamoDB ([read consistency](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.ReadConsistency.html)).
  `journaltest`'s `readers-beside-replaces` checks it, and the probe, which runs alone, cannot.
- **A collection waits for one write of the lock**, unless the lock carries its floor already.
- **A holder that can read its lock and not write it keeps it** while nobody challenges it; once an append waits it is stuck and says so, and a challenge it cannot answer ends with a takeover.
- **A holder that can write its lock and not read it refuses reads**, but for the five sixths of the validity that each write of the lock gives, until a standby takes over, and for good where it is alone.
- **A standby that cannot write the lock never takes over**: it sends its challenge again every `-lock-renew`, 1,800 times an hour at the defaults, and warns each time.
- **A standby that fell behind the floor restores the newest checkpoint that reads whole** instead of failing at the gap; a restore after a take right after a refused one runs in `Begin`, under the new lock, so one slower than the lock's validity loses that takeover to another node and nothing else.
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
- `internal/ledger/keep_test.go`, `internal/ledger/challenge_test.go` — how the holder keeps its lock and answers a challenge, how an instance that waits challenges it and takes it, and what a stall, a kill, a writer that crashes over and over, a slow store and one that loses the answers of its writes make of both.
- `internal/ledger/release_test.go` — a release that is refused, lost or never answered, a lock that is not this instance's to release, and a stop that meets a take.
- `internal/ledger/deadline_test.go` — the deadline of each call, what it gets after a cut, and that a stop in order is none; `internal/ledger/log_test.go` — `TestAWindowOfTheLogIsReadAtOnceAndTheOneAfterALargeEntryHoldsNoMoreThanWindowBytes`.
- `internal/ledger/probe_test.go` — `TestTheProbeFindsEachBrokenRule`, `TestTheProbePassesWhereItsOwnWritesExplainAnAnswer`, `TestTheProbeGivesNoVerdictWhereItsOwnWritesMayExplainAnAnswer`.
- `internal/server/takeover_test.go` — `TestASecondNodeBesideALivingOneNeverWritesTheLog`, which requires a whole validity between the last read that showed the first node its lock unchallenged and the second node's takeover, `TestAWriterThatWakesAfterATakeoverWritesNothing`, `TestAStopInOrderHandsOverAtOnce`, `TestANodeStoppedWhileItWaitsForItsJournalReturnsNilAndWarnsOfNothing`, `TestANodeStoppedWhileItWaitsForItsJournalWarnsOfAFailure`, `TestAFenceThatAStopMeetsEndsTheNodeWithTheFence`, `TestAFailureThatAStopMeetsEndsTheNodeWithTheFailure`, `TestANodeThatEndsOtherwiseThanByAStopReturnsAnError`, `TestANodeThatEndsBeforeItServesLeavesNoLockHeld`, `TestALivingNodeWarnsOfACallItsJournalFails`, `TestANodeWhoseFirstLoadMeetsAGapServes`.
- `internal/server/lapse_test.go` — `TestALapsedLockRefusesWhatAppendsNothingAndTakesWrites`, `TestALockThatRunsOutWhileABatchIsEvaluatedRefusesWhatAppendsNothing`, `TestABatchThatAppendsIsAnsweredWholeWhateverTheLockSays`, `TestAReadAfterAnotherWritersAcknowledgedWriteIsRefused`, `TestAStuckWriterTakesNoNewWriteUntilItsAppendLands`; `internal/ledger/stuck_test.go` — when a writer is stuck, for a small append and a large one, and that a stall of 5 s is too short for it.
- `internal/server/linearizable_test.go` — `TestLinearizableAcrossTakeovers`: five takeovers, checked by porcupine.
- `internal/server/node.go` — `Alive`, with `internal/server/alive_test.go`, and the end of a stop, with `internal/server/drain_test.go`; `internal/ledger/ask.go` — `Sign`, what it answers, and `listen`, how an instance that waits asks; `cmd/kitva/main.go` — `-advertise` and `asker`, the question over HTTP, with `cmd/kitva/ask_test.go`.
- `internal/ledger/ask_test.go` — what an instance that asks sends the journal, when it challenges, and how long it takes after a kill and a stop.
