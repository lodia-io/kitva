package ledger

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

// ForkState is a State that gives what it holds, as a checkpoint of it does.
type ForkState interface {
	State
	Contents() (header *kitvapb.CheckpointHeader, leases []*kitvapb.LeaseGrant, kvs []*mvccpb.KeyValue)
}

// Forked is the checkpoint that a fork begins with: the index it stands at, its source's revision there, and its keys.
type Forked struct {
	Index          uint64
	Revision, Keys int64
}

const (
	runAgain  = "nothing but what a probe may leave was written there, so the fork can be run again into the same prefix"
	elsewhere = "fork into another prefix"
	abandoned = "no node and no fork takes a prefix whose fork failed: its checkpoint/ may be deleted and its lock never; " + elsewhere
)

var (
	errInUse     = errors.New("ledger: the child's prefix is in use")
	errUnclaimed = errors.New("ledger: the lock that claimed the child for this fork is gone")
)

// Fork writes the state of from's prefix, as its journal holds it now, as the first checkpoint of to's, in the same journal
// or another, and leaves beside it a released lock whose floor is that checkpoint. Of the source it asks gets, lists and
// reads alone. It loads the source as a start does and then reads its lock, as Begin compares with the floor: a pass that
// read from below it begins again, four times at most. Only then does it claim the child, by a lock that says the fork is
// unfinished, which nobody but this fork replaces, so that no node begins an empty cluster under a checkpoint on its way; a
// node that starts there before that has the prefix, and the fork fails. Once the checkpoint stands it replaces that lock.
//
// Every read of it ends: where a node asks for ever, a fork gives up once the journal has answered with errors for a minute
// or has not answered for five, and after one pass over the checkpoints. Its error says what may become of the child's
// prefix. Of from and to it takes the journal, the prefix, the deadline, the log and where a part is cut.
func Fork(ctx context.Context, from, to Config, state ForkState) (*Forked, error) {
	to.TTL = 3 * cmp.Or(to.Deadline, deadline)
	source, err := unproved(from)
	if err != nil {
		return nil, err
	}
	child, err := unproved(to)
	if err != nil {
		return nil, err
	}
	source.ends, child.ends, child.atOnce = true, true, 8

	started := time.Now()
	switch err := source.loadInto(ctx, child, state); {
	case errors.Is(err, errInUse):
		return nil, fmt.Errorf("%w; %s", err, elsewhere)
	case err != nil:
		return nil, fmt.Errorf("%w; %s", err, runAgain)
	}
	loaded, term := time.Now(), source.seen
	f := &Forked{Index: source.loaded.Load()}

	tag, err := child.settle(ctx, &kitvapb.Lock{Holder: child.id, Term: term, Unfinished: true}, "", func(held *kitvapb.Lock, tag string) (bool, error) {
		if tag != "" && held.Holder != child.id {
			return false, fmt.Errorf("%w: %s took its lock while the source was read", errInUse, held.Holder)
		}
		return tag != "", nil
	})
	switch {
	case errors.Is(err, errInUse):
		return nil, fmt.Errorf("%w; %s", err, elsewhere)
	case err != nil:
		return nil, fmt.Errorf("%w; the child may be claimed: %s", err, abandoned)
	}

	header, leases, kvs := state.Contents()
	f.Revision, f.Keys = header.Revision, int64(len(kvs))
	child.term.Store(term)
	if err := child.Checkpoint(ctx, f.Index, header, leases, kvs); err != nil {
		return nil, fmt.Errorf("%w; %s", err, abandoned)
	}

	_, err = child.settle(ctx, &kitvapb.Lock{Holder: child.id, Term: term, Seq: 1, Released: true, Floor: f.Index, Collected: f.Index}, tag, func(held *kitvapb.Lock, tag string) (bool, error) {
		if tag == "" || held.Unfinished && held.Holder != child.id {
			return false, errUnclaimed
		}
		// Nobody but this fork takes the mark away, and a node that waited may hold the lock by now.
		return !held.Unfinished, nil
	})
	switch {
	case errors.Is(err, errUnclaimed):
		return nil, fmt.Errorf("%w; %s", err, abandoned)
	case err != nil:
		return nil, fmt.Errorf("%w; the child may be whole, and is once its lock says unfinished no more; until then %s", err, abandoned)
	}
	child.Log.InfoContext(ctx, "forked", "index", f.Index, "revision", f.Revision, "keys", f.Keys, "loaded in", loaded.Sub(started).Round(time.Millisecond), "written in", time.Since(loaded).Round(time.Millisecond))
	return f, nil
}

// loadInto checks that this ledger's prefix is a source and child's is unused, and that child's journal keeps the rules,
// and then loads the source into state. Only the probe writes.
func (l *Ledger) loadInto(ctx context.Context, child *Ledger, state State) error {
	var was *kitvapb.Lock
	floor := func() (uint64, error) {
		lock, tag, err := l.lockNow(ctx)
		switch {
		case err != nil:
			return 0, err
		case tag == "":
			return 0, fmt.Errorf("ledger: the source %q has no lock: no node has served it, or it was deleted", l.Prefix)
		case lock.Unfinished:
			return 0, fmt.Errorf("ledger: the source %q is a fork that has not finished", l.Prefix)
		case was != nil && (lock.Term < was.Term || lock.Floor < was.Floor || lock.Term == was.Term && lock.Holder != was.Holder):
			// No writer of one log makes such a lock, so the pass may have read an index that another log has not reached.
			return 0, fmt.Errorf("ledger: the source %q was deleted while it was read, and its prefix is another log's now", l.Prefix)
		}
		was = lock
		return lock.Floor, nil
	}
	if _, err := floor(); err != nil {
		return err
	}
	if err := child.unused(ctx); err != nil {
		return err
	}
	if err := child.probe(ctx); err != nil {
		return err
	}
	more := true
	if err := l.loadAbove(ctx, state, &more, floor); err != nil {
		return err
	}
	if l.loaded.Load() == 0 {
		return fmt.Errorf("ledger: the source %q has no log", l.Prefix)
	}
	return nil
}

// unused returns errInUse where the prefix holds a lock, which a prefix that a node served keeps for good, or a checkpoint
// or a first entry of a log, one of which stands where somebody deleted the lock.
func (l *Ledger) unused(ctx context.Context) error {
	_, tag, err := l.lockNow(ctx)
	if err != nil {
		return err
	}
	if tag != "" {
		return fmt.Errorf("%w: %q holds a lock", errInUse, l.Prefix)
	}
	keys, err := l.list(ctx, l.Prefix+"checkpoint/")
	if err != nil {
		return err
	}
	if len(keys) > 0 {
		return fmt.Errorf("%w: %q holds no lock and %s", errInUse, l.Prefix, keys[0])
	}
	switch _, err := l.read(ctx, 1, nil); {
	case err == nil:
		return fmt.Errorf("%w: %q holds no lock and %s", errInUse, l.Prefix, key(l.Prefix, "log", 1))
	case !errors.Is(err, journal.ErrNotFound):
		return err
	}
	return nil
}

func (l *Ledger) lockNow(ctx context.Context) (lock *kitvapb.Lock, tag string, err error) {
	lock, err = retry(ctx, l, l.Prefix+"lock", l.Deadline, minute*l.Deadline, nil, func(ctx context.Context) (lock *kitvapb.Lock, err error) {
		lock, tag, err = l.getLock(ctx)
		return lock, err
	})
	return lock, tag, err
}

// settle writes lock in place of the version whose tag is given, or of none if it is empty, and returns its tag. It sends
// it four times at most and has a read of the lock settle each answer that is not known: landed says whether the lock that
// is there tells that this one has landed, or returns the error that ends the fork.
func (l *Ledger) settle(ctx context.Context, lock *kitvapb.Lock, tag string, landed func(held *kitvapb.Lock, tag string) (bool, error)) (string, error) {
	for send, wait := 1, 20*time.Millisecond; ; send, wait = send+1, 2*wait {
		newTag, _, err := l.writeLock(ctx, halfMinute*l.Deadline, lock, tag)
		if err == nil {
			return newTag, nil
		}
		if Canceled(ctx, err) {
			return "", err
		}
		l.Log.WarnContext(ctx, "the lock cannot be written", "key", l.Prefix+"lock", "send", send, "err", err)
		held, there, unread := l.lockNow(ctx)
		if unread != nil {
			return "", unread
		}
		if is, broken := landed(held, there); is || broken != nil {
			return there, broken
		}
		if send == sends {
			return "", fmt.Errorf("ledger: %slock: %w", l.Prefix, err)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(wait):
		}
	}
}
