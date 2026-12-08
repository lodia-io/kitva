package ledger

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/bucket"
	"go.kitva.io/kitva/internal/kitvapb"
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
		return l.Bucket.PutIfAbsent(ctx, l.Prefix+"lock", data)
	}
	return l.Bucket.PutIfMatch(ctx, l.Prefix+"lock", data, tag)
}

// Acquire returns once this ledger holds the lock. It takes a lock that is absent or released at once, and one
// that is held only after it has watched it stay unrenewed for as long as the lock says it is valid. While it
// waits it calls waiting, which may bring the state closer to the log's end.
func (l *Ledger) Acquire(ctx context.Context, waiting func()) error {
	var seen, waitingFor string
	var since time.Time
	for {
		data, tag, err := l.Bucket.Get(ctx, l.Prefix+"lock")
		held := &kitvapb.Lock{}
		switch {
		case errors.Is(err, bucket.ErrNotFound):
			tag = ""
		case err != nil:
			l.Log.WarnContext(ctx, "the lock cannot be read", "err", err)
			tag = "?"
		default:
			if err := protojson.Unmarshal(data, held); err != nil {
				return fmt.Errorf("ledger: lock: %w", err)
			}
			if tag != seen {
				seen, since = tag, time.Now()
				if !held.Released && held.Holder != waitingFor {
					waitingFor = held.Holder
					l.Log.InfoContext(ctx, "the lock is held; standing by", "holder", held.Holder, "term", held.Term)
				}
			}
		}
		if tag == "" || tag != "?" && (held.Released || time.Since(since) >= time.Duration(held.TtlMs)*time.Millisecond) {
			sent := time.Now()
			mine := &kitvapb.Lock{Holder: l.id, Term: held.Term + 1, TtlMs: l.TTL.Milliseconds()}
			newTag, err := l.writeLock(ctx, mine, tag)
			if err == nil {
				l.mu.Lock()
				l.lock, l.lockTag, l.validUntil = mine, newTag, sent.Add(l.TTL-l.margin())
				l.mu.Unlock()
				l.term.Store(mine.Term)
				l.Log.InfoContext(ctx, "the lock is taken", "term", mine.Term, "after", held.Holder, "released", held.Released)
				return nil
			}
			if !errors.Is(err, bucket.ErrPrecondition) {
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

func (l *Ledger) margin() time.Duration { return l.TTL / 6 }

func (l *Ledger) renew(ctx context.Context) {
	defer close(l.done)
	wait := l.Renew
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.lost:
			return
		case <-time.After(wait):
		}
		l.mu.Lock()
		next := proto.Clone(l.lock).(*kitvapb.Lock)
		tag := l.lockTag
		l.mu.Unlock()
		next.Seq++
		sent := time.Now()
		rctx, cancel := context.WithTimeout(ctx, l.TTL/2)
		newTag, err := l.writeLock(rctx, next, tag)
		if errors.Is(err, bucket.ErrPrecondition) {
			var data []byte
			if data, newTag, err = l.Bucket.Get(rctx, l.Prefix+"lock"); err == nil {
				now := &kitvapb.Lock{}
				if protojson.Unmarshal(data, now) != nil || !proto.Equal(now, next) {
					cancel()
					l.fenced("the lock is " + now.Holder + "'s, term " + strconv.FormatUint(now.Term, 10))
					return
				}
			}
		}
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				l.Log.WarnContext(ctx, "the lock cannot be renewed", "err", err)
			}
			wait = l.Renew / 4
			continue
		}
		l.mu.Lock()
		l.lock, l.lockTag, l.validUntil = next, newTag, sent.Add(l.TTL-l.margin())
		l.mu.Unlock()
		wait = l.Renew
	}
}

// Abandon stops the renewal and leaves the lock to run out, as a crash would.
func (l *Ledger) Abandon() {
	if l.stop != nil {
		l.stop()
		<-l.done
	}
}

// Release stops the renewal and marks the lock released, so that the next writer need not wait.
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
	if _, err := l.writeLock(ctx, last, tag); err != nil {
		l.Log.WarnContext(ctx, "the lock was not released", "err", err)
		return
	}
	l.Log.InfoContext(ctx, "the lock is released")
}
