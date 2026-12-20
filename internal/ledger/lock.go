package ledger

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

// Valid says whether what this ledger last read or wrote of its lock still covers this moment.
func (l *Ledger) Valid() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return time.Now().Before(l.validUntil)
}

var (
	// errEmptyTag is an answer with an empty tag, which is not known: a write of the lock names the tag it replaces, and
	// some stores take an empty one as no condition at all.
	errEmptyTag = errors.New("ledger: the journal answered with an empty tag")
	errNoLock   = errors.New("ledger: the lock cannot be read as a lock")
)

// getLock reads the lock, an empty one with an empty tag if it is absent.
func (l *Ledger) getLock(ctx context.Context) (*kitvapb.Lock, string, error) {
	lock := &kitvapb.Lock{}
	data, tag, err := l.Journal.Get(ctx, l.Prefix+"lock")
	switch {
	case errors.Is(err, journal.ErrNotFound):
		return lock, "", nil
	case err != nil:
		return lock, tag, err
	case tag == "":
		return lock, "", errEmptyTag
	}
	if err := protojson.Unmarshal(data, lock); err != nil {
		return &kitvapb.Lock{}, tag, fmt.Errorf("%w: %w", errNoLock, err)
	}
	l.mu.Lock()
	l.floor = max(l.floor, lock.Floor)
	l.mu.Unlock()
	return lock, tag, nil
}

// readLock reads the lock as getLock does, within limit.
func (l *Ledger) readLock(ctx context.Context, limit time.Duration) (lock *kitvapb.Lock, tag string, cut bool, err error) {
	cut, err = within(ctx, limit, func(ctx context.Context) (err error) {
		lock, tag, err = l.getLock(ctx)
		return err
	})
	return lock, tag, cut, err
}

// writeLock writes lock in place of the version whose tag is given, or of none if it is empty.
func (l *Ledger) writeLock(ctx context.Context, limit time.Duration, lock *kitvapb.Lock, tag string) (newTag string, cut bool, err error) {
	data, err := protojson.Marshal(lock)
	if err != nil {
		return "", false, err
	}
	cut, err = within(ctx, limit, func(ctx context.Context) (err error) {
		if tag == "" {
			newTag, err = l.Journal.Create(ctx, l.Prefix+"lock", data)
		} else {
			newTag, err = l.Journal.Replace(ctx, l.Prefix+"lock", data, tag)
		}
		return err
	})
	if err == nil && newTag == "" {
		err = errEmptyTag
	}
	return newTag, cut, err
}

// rewritten is what the holder of lock writes next: the same with a higher seq and no challenge. One that answers a
// challenge says from then on that the lock is awaited.
func rewritten(lock *kitvapb.Lock) *kitvapb.Lock {
	next := proto.Clone(lock).(*kitvapb.Lock)
	next.Awaited = lock.Awaited || lock.Challenger != ""
	next.Challenger = ""
	next.Seq++
	return next
}

// Acquire returns once this ledger holds the lock. It takes a lock that is absent or released at once, and one that is
// held only under a challenge, its own or another node's, that it has watched unanswered for as long as the lock says it
// is valid. A version that changes starts the watch anew, and the time between two answered reads counts for one Renew at
// most, so that a stall which holds up the holder's calls too hands nothing over. It challenges a holder it has not seen
// before at once, again a TTL later, and then after twice as long each time, a Challenge at most, but never a lock that
// carries a challenge. A challenge is answered once the holder has written the lock since and the lock is awaited, and is
// sent again until then: the write that confirms the term may land before it, and is no answer.
//
// Once a challenge is answered it asks the holder over the network, if it can. For as long as that answers it challenges
// nobody, and reads the lock only after a pass over a log that has grown, so that no pass below a floor goes unnoticed. A
// holder that falls silent is challenged at once, and for a TTL the lock is read every twelfth of that, since the holder
// may be about to release it. One that gave no answer since its last challenge is left to the journal until it answers the
// next one there.
//
// A node that no holder has answered yet watches a challenge on an awaited lock for a Renew and a poll longer. A writer
// that crashed and was started again challenges its own old lock before a node that waits has seen that challenge, and
// would take the lock back every time.
//
// A lock that says a fork is unfinished it neither takes nor challenges: it waits until the fork has finished, for ever if
// the fork failed.
//
// It takes a term above both the lock's and the highest its Load has seen, and the floor and how far collections finished
// from the lock it replaces. A read that finds this ledger's own
// lock finds a take whose answer did not come, and settles it, once a challenge on it is answered. While it waits it calls
// waiting, which may bring the state closer to the log's end. A read of the lock whose floor is past where a call of Load
// started reading since the last read that succeeded makes the next Load restore, and takes nothing. A read and a write
// that were cut get twice as long the next time, four times the first limit at most. A write that was cut is sent again at
// once; a read that failed, and a write that failed otherwise, wait for a poll. A challenge that failed otherwise waits for
// a Renew, and for a twelfth of a TTL within a TTL of a question missed.
func (l *Ledger) Acquire(ctx context.Context, waiting func()) error {
	step := min(l.TTL/12, l.Renew/2)
	reading, writing := l.Deadline, l.Deadline
	var seen, waitingFor string
	var watched time.Duration
	var last, challenged time.Time
	var again time.Duration
	var asked *kitvapb.Lock
	answered := false
	var voice voice
	note := func(lock *kitvapb.Lock, tag string) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.lock, l.lockTag = lock, tag
	}
	for {
		sent := time.Now()
		held, tag, cut, err := l.readLock(ctx, reading)
		if errors.Is(err, errNoLock) {
			return err
		}
		behind := false
		if err == nil {
			reading = l.Deadline
			watched += min(time.Since(last), l.Renew)
			last = time.Now()
			if tag != seen {
				seen, watched, writing = tag, 0, l.Deadline
			}
			behind = held.Floor > l.from
			l.from = math.MaxUint64
			l.again = l.again || behind
		}
		own := held.Holder == l.id && !held.Released
		if own {
			note(held, tag)
		} else if err == nil && tag != l.lockTag {
			note(nil, "")
		}
		same := held.Holder == asked.GetHolder() && held.Term == asked.GetTerm()
		replied := same && held.Seq > asked.GetSeq() && held.Awaited
		answered = answered || replied
		watch := time.Duration(held.TtlMs) * time.Millisecond
		if held.Awaited && !answered {
			watch += l.Renew + step
		}
		var next *kitvapb.Lock
		poll := l.Renew
		if time.Since(voice.missed) < l.TTL {
			poll = min(poll, l.TTL/12)
		}
		switch {
		case err != nil:
			if !Canceled(ctx, err) {
				l.Log.WarnContext(ctx, "the lock cannot be read", "err", err)
			}
			if cut {
				reading = min(2*reading, 4*l.Deadline)
			}
			poll = step
		case held.Unfinished:
			if held.Holder != waitingFor {
				waitingFor = held.Holder
				l.Log.WarnContext(ctx, "a fork is being written under this prefix, and this node waits until it has finished, for ever if the fork failed: "+abandoned, "prefix", l.Prefix, "fork", held.Holder)
			}
		case own && held.Challenger != "":
			next = rewritten(held)
		case behind:
			l.Log.InfoContext(ctx, "the lock's floor is past where this node read from; it restores before it takes the lock", "floor", held.Floor)
			poll = step
		case own:
			l.hold(held, tag, sent)
			l.Log.InfoContext(ctx, "the lock is taken", "term", held.Term, "settled", true)
			return nil
		case tag == "" || held.Released || held.Challenger != "" && watched >= watch:
			next = &kitvapb.Lock{Holder: l.id, Term: max(held.Term, l.seen) + 1, TtlMs: l.TTL.Milliseconds(), Floor: held.Floor, Collected: held.Collected, Address: l.Address}
		case held.Challenger != "":
			voice.silent = false
			poll = min(step, watch-watched)
		case !replied || voice.heard && voice.silent || !voice.heard && time.Since(challenged) >= again:
			next = proto.Clone(held).(*kitvapb.Lock)
			next.Challenger = l.id
			if !same || voice.heard {
				again = min(l.TTL, l.Challenge)
			} else if replied {
				again = min(2*again, l.Challenge)
			}
			asked, challenged = held, time.Now()
			voice.heard, voice.silent = false, false
		case l.Ask != nil && held.Address != "" && !voice.silent:
			if !l.listen(ctx, held, last, &voice) {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				continue
			}
			poll = 0
		}
		if err == nil && tag != "" && !own && !held.Released && held.Holder != waitingFor {
			waitingFor = held.Holder
			l.Log.InfoContext(ctx, "the lock is held; standing by", "holder", held.Holder, "term", held.Term)
		}
		if next != nil {
			if next.Holder == l.id {
				note(next, tag)
			}
			sent := time.Now()
			newTag, cut, err := l.writeLock(ctx, writing, next, tag)
			switch {
			case err == nil && next.Holder == l.id:
				l.hold(next, newTag, sent)
				l.Log.InfoContext(ctx, "the lock is taken", "term", next.Term, "after", held.Holder, "released", held.Released)
				return nil
			case err == nil || errors.Is(err, journal.ErrRefused):
				continue
			}
			if !Canceled(ctx, err) {
				l.Log.WarnContext(ctx, "the lock cannot be written", "err", err)
			}
			if cut {
				writing = min(2*writing, 4*l.Deadline)
				continue
			}
			if next.Holder == l.id {
				poll = step
			}
		}
		waiting()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(poll):
		}
	}
}

// hold takes note of the lock this ledger has just been found to hold, by a call sent at sent.
func (l *Ledger) hold(lock *kitvapb.Lock, tag string, sent time.Time) {
	l.mu.Lock()
	l.lock, l.lockTag, l.validUntil = lock, tag, sent.Add(l.window())
	l.collected = lock.Collected
	l.mu.Unlock()
	l.term.Store(lock.Term)
}

// window is how long the holder counts its lock valid from the moment it sent the call that showed it so: a sixth less
// than another node watches a challenge for.
func (l *Ledger) window() time.Duration { return l.TTL - l.TTL/6 }

// replacement is a version of the lock on its way to the journal. However often it is sent, it is the same lock under the
// same tag, so that one copy lands at most; what it makes valid counts from the first.
type replacement struct {
	lock  *kitvapb.Lock
	tag   string
	first time.Time
}

// keep holds the lock until ctx ends or the ledger is fenced. It reads the lock every Renew, whatever became of the reads
// before, and a read that shows it this ledger's and unchallenged makes it valid from when the read was sent. It writes
// the lock to confirm the term at the start, to answer a challenge and to raise the floor, one version at a time, but for
// a challenge: that takes the place of the version it stands on, so what was to replace that version can land no more and
// the answer goes out at once. A challenge on a version older than the last one known to have been in the lock is one
// answered already, that a read shows late.
func (l *Ledger) keep(ctx context.Context) {
	defer close(l.done)
	var calls sync.WaitGroup
	defer calls.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	answers := make(chan func())
	call := func(send func() (hear func())) {
		calls.Go(func() {
			select {
			case answers <- send():
			case <-ctx.Done():
			}
		})
	}

	var next *replacement
	valid := func(sent time.Time) {
		if until := sent.Add(l.window()); until.After(l.validUntil) {
			l.validUntil = until
		}
	}
	held := func(lock *kitvapb.Lock, tag string) {
		if next != nil && next.lock.Seq == lock.Seq {
			valid(next.first)
		}
		l.lock, l.lockTag, next = lock, tag, nil
		close(l.written)
		l.written = make(chan struct{})
	}

	reading := l.Deadline
	var readAgain, writeAgain <-chan time.Time
	read := func() {
		sent, limit := time.Now(), reading
		call(func() func() {
			lock, tag, cut, err := l.readLock(ctx, limit)
			failed := err != nil && !errors.Is(err, errNoLock)
			if failed && !Canceled(ctx, err) {
				l.Log.WarnContext(ctx, "the lock cannot be read", "err", err)
			}
			return func() {
				if cut || !failed {
					reading = min(max(2*time.Since(sent), l.Deadline), 4*l.Deadline)
				}
				if failed {
					readAgain = time.After(l.Renew / 4)
					return
				}
				if lock.Holder != l.id || lock.Term != l.term.Load() || lock.Released {
					l.fenced("the lock is " + lock.Holder + "'s, term " + strconv.FormatUint(lock.Term, 10))
					return
				}
				l.mu.Lock()
				defer l.mu.Unlock()
				if lock.Challenger == "" {
					valid(sent)
				}
				if lock.Seq > l.lock.Seq || lock.Seq == l.lock.Seq && lock.Challenger != "" && l.lock.Challenger == "" {
					held(lock, tag)
				}
			}
		})
	}
	write := func() {
		writeAgain = time.After(l.TTL / 4)
		sent := next
		call(func() func() {
			tag, cut, err := l.writeLock(ctx, l.window(), sent.lock, sent.tag)
			refused := errors.Is(err, journal.ErrRefused)
			if err != nil && !refused && !Canceled(ctx, err) {
				l.Log.WarnContext(ctx, "the lock cannot be written", "err", err)
			}
			return func() {
				switch {
				case sent != next:
				case err == nil:
					l.mu.Lock()
					held(sent.lock, tag)
					l.mu.Unlock()
				case refused:
					read()
				case !cut:
					writeAgain = time.After(l.Renew / 4)
				}
			}
		})
	}

	period := time.NewTicker(l.Renew)
	defer period.Stop()
	taken := l.lock.Seq
	for l.ended(nil) == nil {
		l.mu.Lock()
		if next == nil && (l.lock.Seq == taken || l.lock.Challenger != "" || l.lock.Floor < l.want) {
			lock := rewritten(l.lock)
			lock.Floor, lock.Collected = max(lock.Floor, l.want), l.collected
			next = &replacement{lock: lock, tag: l.lockTag, first: time.Now()}
			write()
		}
		l.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-l.raised:
		case <-period.C:
			read()
		case <-readAgain:
			read()
		case <-writeAgain:
			if next != nil {
				write()
			}
		case hear := <-answers:
			hear()
		}
	}
}

// Abandon stops keeping the lock and leaves it to run out, as a crash would.
func (l *Ledger) Abandon() {
	if l.stop != nil {
		l.stop()
		<-l.done
	}
}

// Release stops keeping the lock and writes it released, so that the next writer need not wait. A take that no read has
// settled is closed the same way: what it would write goes out released under the tag it named, so one of the two lands at
// most. After an answer other than success a read says whether the lock is released, this ledger's under another tag, as
// where a write that was cut short has landed or a challenge has, or another's; and it is written again until it is known
// to be released, for 5 s at the default Deadline, 3 s for a write and 2 s for the read that says what became of it.
func (l *Ledger) Release(ctx context.Context) {
	l.Abandon()
	l.mu.Lock()
	l.validUntil = time.Time{}
	lock, tag, collected := l.lock, l.lockTag, l.collected
	l.mu.Unlock()
	if lock == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 5*l.Deadline/2)
	defer cancel()
	for wait := 20 * time.Millisecond; ; wait = min(2*wait, time.Second) {
		last := rewritten(lock)
		last.Released, last.Collected = true, max(last.Collected, collected)
		_, _, err := l.writeLock(ctx, 3*l.Deadline/2, last, tag)
		if err != nil {
			held, heldTag, _, unread := l.readLock(ctx, l.Deadline)
			switch {
			case unread != nil && !errors.Is(unread, errNoLock) || unread == nil && heldTag == tag:
			case held.Holder != l.id:
				return
			case held.Released:
				err = nil
			default:
				lock, tag = held, heldTag
			}
		}
		if err == nil {
			l.Log.InfoContext(ctx, "the lock is released")
			return
		}
		select {
		case <-ctx.Done():
			l.Log.WarnContext(ctx, "the lock was not released", "err", err)
			return
		case <-time.After(wait):
		}
	}
}
