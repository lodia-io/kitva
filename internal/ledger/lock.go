package ledger

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

// Valid says whether the lock's last renewal still covers this moment.
func (l *Ledger) Valid() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return time.Now().Before(l.validUntil)
}

func (l *Ledger) writeLock(ctx context.Context, lock *kitvapb.Lock, tag string) (string, error) {
	data, err := protojson.Marshal(lock)
	if err != nil {
		return "", err
	}
	if tag == "" {
		return l.Journal.Create(ctx, l.Prefix+"lock", data)
	}
	return l.Journal.Replace(ctx, l.Prefix+"lock", data, tag)
}

// errEmptyTag is an answer with an empty tag, which is not known: the renewals chain on the tag, and some stores
// take an empty one as no condition at all.
var errEmptyTag = errors.New("ledger: the journal answered with an empty tag")

// Acquire returns once this ledger holds the lock. It takes a lock that is absent or released at once, and one
// that is held only after it has watched it stay unrenewed for as long as the lock says it is valid. It takes a
// term above both the lock's and the highest its Load has seen, since a branch's lock starts below its source's
// terms, and the floor and how far collections finished from the lock it replaces. A read that finds this ledger's own
// lock finds a take whose answer did not come, and settles it: the ledger holds that lock, which is valid only once Begin
// has renewed it. While it waits it calls waiting, which may bring the state closer to the log's end. A read of the lock
// whose floor is past where a call of Load started reading since the last read that succeeded makes the next Load
// restore, and takes nothing; a read that answers an empty tag is one that failed. A read and a take that were cut are
// sent again with twice as long, four times the first limit at most.
func (l *Ledger) Acquire(ctx context.Context, waiting func()) error {
	var seen, waitingFor string
	var since time.Time
	reading, writing := l.Deadline, l.Deadline
	for {
		var data []byte
		var tag string
		cut, err := within(ctx, reading, func(ctx context.Context) (err error) {
			data, tag, err = l.Journal.Get(ctx, l.Prefix+"lock")
			return err
		})
		if err == nil && tag == "" {
			err = errEmptyTag
		}
		held := &kitvapb.Lock{}
		switch {
		case errors.Is(err, journal.ErrNotFound):
			tag, reading = "", l.Deadline
		case err != nil:
			if !Canceled(ctx, err) {
				l.Log.WarnContext(ctx, "the lock cannot be read", "err", err)
			}
			tag = "?"
			if cut {
				reading = min(2*reading, 4*l.Deadline)
			}
		default:
			reading = l.Deadline
			if err := protojson.Unmarshal(data, held); err != nil {
				return fmt.Errorf("ledger: lock: %w", err)
			}
			if tag != seen {
				seen, since, writing = tag, time.Now(), l.Deadline
				if !held.Released && held.Holder != waitingFor && held.Holder != l.id {
					waitingFor = held.Holder
					l.Log.InfoContext(ctx, "the lock is held; standing by", "holder", held.Holder, "term", held.Term)
				}
			}
		}
		behind := false
		if tag != "?" {
			behind = held.Floor > l.from
			l.from = math.MaxUint64
		}
		switch {
		case behind:
			l.again = true
			l.Log.InfoContext(ctx, "the lock's floor is past where this node read from; it restores before it takes the lock", "floor", held.Floor)
		case held.Holder == l.id && !held.Released:
			l.hold(held, tag, time.Time{})
			l.Log.InfoContext(ctx, "the lock is taken", "term", held.Term, "settled", true)
			return nil
		case tag == "" || tag != "?" && (held.Released || time.Since(since) >= time.Duration(held.TtlMs)*time.Millisecond):
			sent := time.Now()
			mine := &kitvapb.Lock{Holder: l.id, Term: max(held.Term, l.seen) + 1, TtlMs: l.TTL.Milliseconds(), Floor: held.Floor, Collected: held.Collected}
			var newTag string
			cut, err := within(ctx, writing, func(ctx context.Context) (err error) {
				newTag, err = l.writeLock(ctx, mine, tag)
				return err
			})
			if err == nil && newTag == "" {
				err = errEmptyTag
			}
			if err == nil {
				l.hold(mine, newTag, sent.Add(l.TTL-l.margin()))
				l.Log.InfoContext(ctx, "the lock is taken", "term", mine.Term, "after", held.Holder, "released", held.Released)
				return nil
			}
			if cut {
				writing = min(2*writing, 4*l.Deadline)
			}
			if !errors.Is(err, journal.ErrRefused) && !Canceled(ctx, err) {
				l.Log.WarnContext(ctx, "the lock cannot be written", "err", err)
			}
			continue
		}
		waiting()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(l.TTL / 12):
		}
	}
}

func (l *Ledger) hold(lock *kitvapb.Lock, tag string, until time.Time) {
	l.mu.Lock()
	l.lock, l.lockTag, l.validUntil = lock, tag, until
	l.collected = lock.Collected
	if l.root != nil {
		l.collected = max(l.collected, l.root.Through)
	}
	l.mu.Unlock()
	l.term.Store(lock.Term)
}

func (l *Ledger) margin() time.Duration { return l.TTL / 6 }

// renewal is one write of the lock by its holder. While its answer is not known it is sent again with the same
// bytes under the same tag, so a floor asked for and a collection finished meanwhile wait for the next renewal, and
// the lock it writes is valid from its first send, since a standby may have seen its tag from then.
type renewal struct {
	lock  *kitvapb.Lock
	data  []byte
	tag   string
	first time.Time
}

// renewOnce sends r, or a new renewal built from the lock as last written, the floor asked for and how far
// collections finished when r is empty. It returns true once the renewal has taken effect and false while its
// answer is not known, an empty tag among them, which keeps it in r; a lock that is now another's fences the
// ledger.
func (l *Ledger) renewOnce(ctx context.Context, r *renewal) (bool, error) {
	if r.data == nil {
		l.mu.Lock()
		next := proto.Clone(l.lock).(*kitvapb.Lock)
		next.Floor = max(next.Floor, l.want)
		next.Collected = l.collected
		tag := l.lockTag
		l.mu.Unlock()
		next.Seq++
		data, err := protojson.Marshal(next)
		if err != nil {
			l.Log.WarnContext(ctx, "the lock cannot be renewed", "err", err)
			return false, nil
		}
		*r = renewal{lock: next, data: data, tag: tag, first: time.Now()}
	}
	rctx, cancel := context.WithTimeout(ctx, l.TTL/2)
	defer cancel()
	written := r.lock
	newTag, err := l.Journal.Replace(rctx, l.Prefix+"lock", r.data, r.tag)
	if err == nil && newTag == "" {
		err = errEmptyTag
	}
	if errors.Is(err, journal.ErrRefused) {
		var data []byte
		if data, newTag, err = l.Journal.Get(rctx, l.Prefix+"lock"); err == nil && newTag == "" {
			err = errEmptyTag
		}
		if err == nil {
			written = &kitvapb.Lock{}
			if protojson.Unmarshal(data, written) != nil || !proto.Equal(written, r.lock) {
				l.fenced("the lock is " + written.Holder + "'s, term " + strconv.FormatUint(written.Term, 10))
				return false, ErrFenced
			}
		}
	}
	if err != nil {
		if !Canceled(ctx, err) {
			l.Log.WarnContext(ctx, "the lock cannot be renewed", "err", err)
		}
		return false, nil
	}
	l.mu.Lock()
	l.lock, l.lockTag, l.validUntil = written, newTag, r.first.Add(l.TTL-l.margin())
	close(l.renewed)
	l.renewed = make(chan struct{})
	l.mu.Unlock()
	*r = renewal{}
	return true, nil
}

func (l *Ledger) renew(ctx context.Context) {
	defer close(l.done)
	var r renewal
	wait := l.Renew
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.lost:
			return
		case <-time.After(wait):
		}
		ok, err := l.renewOnce(ctx, &r)
		switch {
		case err != nil:
			return
		case ok:
			wait = l.Renew
		default:
			wait = l.Renew / 4
		}
	}
}

// Abandon stops the renewal and leaves the lock to run out, as a crash would.
func (l *Ledger) Abandon() {
	if l.stop != nil {
		l.stop()
		<-l.done
	}
}

// Release stops the renewal and marks the lock released, so that the next writer need not wait. It gives the write
// 5 s at the default Deadline and sends it once.
func (l *Ledger) Release(ctx context.Context) {
	if l.stop == nil {
		return
	}
	l.stop()
	<-l.done
	select {
	case <-l.lost:
		return
	default:
	}
	l.mu.Lock()
	l.validUntil = time.Time{}
	last := proto.Clone(l.lock).(*kitvapb.Lock)
	tag := l.lockTag
	l.mu.Unlock()
	last.Released = true
	last.Seq++
	ctx, cancel := context.WithTimeout(ctx, 5*l.Deadline/2)
	defer cancel()
	if _, err := l.writeLock(ctx, last, tag); err != nil {
		l.Log.WarnContext(ctx, "the lock was not released", "err", err)
		return
	}
	l.Log.InfoContext(ctx, "the lock is released")
}
