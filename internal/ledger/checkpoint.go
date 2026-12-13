package ledger

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

// giveBack counts size, the bytes of a checkpoint just read or written, and returns free memory to the system once 1 MiB
// of checkpoints and segments went through memory since it last did. The count starts anew from size, since the state as
// of this checkpoint may be gone by the next; what a later compaction drops is not counted, and Go returns it by itself
// within minutes. FreeOSMemory collects the whole heap, too much for less.
func (l *Ledger) giveBack(size int) {
	l.mu.Lock()
	l.passed += size
	due := l.passed >= 1<<20
	if due {
		l.passed = size
	}
	l.mu.Unlock()
	if due {
		debug.FreeOSMemory()
	}
}

// SinceCheckpoint returns how many segments and bytes of log a start would replay now.
func (l *Ledger) SinceCheckpoint() (segments, size int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sinceCkptN, l.sinceCkptB
}

// Checkpoint writes the state as of the segment at index. The write is sent once, with half a minute and a second for
// each MiB; after one that was cut the next checkpoint gets twice as long, until one lands.
func (l *Ledger) Checkpoint(ctx context.Context, at uint64, header *kitvapb.CheckpointHeader, kvs []*mvccpb.KeyValue, segments, size int) error {
	header.LogIndex, header.Term, header.Keys = at, l.term.Load(), int64(len(kvs))
	var starts []uint64
	l.mu.Lock()
	for n := range l.starts {
		if n <= at {
			starts = append(starts, n)
		}
	}
	l.mu.Unlock()
	slices.Sort(starts)
	header.TermStarts = starts
	need := proto.Size(header) + binary.MaxVarintLen64
	for _, kv := range kvs {
		need += proto.Size(kv) + binary.MaxVarintLen64
	}
	var buf bytes.Buffer
	buf.Grow(need)
	if _, err := protodelim.MarshalTo(&buf, header); err != nil {
		return err
	}
	for _, kv := range kvs {
		if _, err := protodelim.MarshalTo(&buf, kv); err != nil {
			return err
		}
	}
	cut, err := within(ctx, (halfMinute*l.Deadline+sending(buf.Len()))<<l.cuts, func(ctx context.Context) error {
		_, err := l.Journal.Create(ctx, key(l.Prefix, "checkpoint", at), buf.Bytes())
		return err
	})
	if err != nil && !errors.Is(err, journal.ErrRefused) {
		if cut {
			l.cuts++
		}
		return err
	}
	l.cuts = 0
	l.mu.Lock()
	l.sinceCkptN -= segments
	l.sinceCkptB -= size
	l.mu.Unlock()
	l.Log.InfoContext(ctx, "checkpoint written", "index", at, "revision", header.Revision, "keys", len(kvs), "bytes", buf.Len())
	buf = bytes.Buffer{}
	l.giveBack(need)
	return nil
}

var (
	errNotWriter = errors.New("ledger: only the log's writer collects")
	errStopped   = errors.New("ledger: the lock is no longer kept")
)

// Collect asks for a collection and returns once it is over, with its error. A collection deletes what no start needs
// any more: all but the two newest checkpoints, and trims the log up to the older of them, except what a branch has
// pinned and the terms' first segments. It deletes and trims only once the lock carries a floor at or above what it
// trims, so it waits for a write of the lock unless the lock carries it already; a branch that has a checkpoint of its own
// raises its floor to through the same way before it deletes the pin at its key in the source, which a branch whose
// name flattens alike shares. A collection ends once it is over or the ledger is fenced or stopped, whatever becomes
// of the ctx of any call that asked for it: ctx bounds only this call's wait, so once ctx ends Collect returns its
// error and the collection goes on.
func (l *Ledger) Collect(ctx context.Context) error {
	c := l.ask(ctx)
	select {
	case <-c.done:
		return c.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// CollectSoon asks for a collection, as Collect does, and returns at once; the collection's error goes to the log.
func (l *Ledger) CollectSoon(ctx context.Context) { l.ask(ctx) }

// collection is one run of collectOnce, which every call that asks for a collection before it starts joins.
type collection struct {
	done chan struct{}
	err  error
}

// ask returns the collection that starts next. One collection runs at a time, and a call made while one runs joins
// the one that starts after it, which lists the checkpoints only then: so a collection covers every checkpoint
// written before a call it answers, and at most one runs and one waits however often calls come. The goroutine that
// runs them is started by the call that finds none running, with its ctx's values but not its end, which the calls
// that join later do not share.
func (l *Ledger) ask(ctx context.Context) *collection {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.next == nil {
		l.next = &collection{done: make(chan struct{})}
	}
	if !l.running {
		l.running = true
		go l.collections(context.WithoutCancel(ctx))
	}
	return l.next
}

func (l *Ledger) collections(ctx context.Context) {
	for {
		l.mu.Lock()
		c := l.next
		l.next, l.running = nil, c != nil
		l.mu.Unlock()
		if c == nil {
			return
		}
		switch c.err = l.collectOnce(ctx); {
		case errors.Is(c.err, errStopped):
			l.Log.InfoContext(ctx, "the collection stopped with its writer")
		case c.err != nil:
			l.Log.WarnContext(ctx, "the collection failed", "err", c.err)
		}
		close(c.done)
	}
}

func (l *Ledger) collectOnce(ctx context.Context) (err error) {
	l.mu.Lock()
	stopped := l.done
	l.mu.Unlock()
	if stopped == nil {
		return errNotWriter
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer func() {
		if Canceled(ctx, err) {
			err = l.ended(stopped)
		}
	}()
	go func() {
		select {
		case <-l.lost:
		case <-stopped:
		case <-ctx.Done():
		}
		cancel()
	}()
	checkpoints, err := l.listUncut(ctx, stopped, l.Prefix+"checkpoint/")
	if err != nil {
		return err
	}
	if l.root != nil && len(checkpoints) > 0 {
		if err := l.raise(ctx, stopped, l.root.Through); err != nil {
			return err
		}
		if err := l.deleteUncut(ctx, stopped, pinKey(l.root.Parent, l.Prefix)); err != nil {
			return err
		}
	}
	return l.collect(ctx, stopped, checkpoints)
}

// ended returns ErrFenced once the ledger is fenced, else errStopped once stopped is closed.
func (l *Ledger) ended(stopped <-chan struct{}) error {
	select {
	case <-l.lost:
		return ErrFenced
	default:
	}
	select {
	case <-stopped:
		return errStopped
	default:
		return nil
	}
}

// uncut makes a collection's call, and for as long as it is cut makes it again with twice as long, most at most; a call
// that fails otherwise fails the collection. A journal may ignore ctx, and the goroutine that cancels it may not have
// run yet, so before each send it checks that the writer has not ended: a collection whose writer is fenced or stopped
// deletes and trims nothing more.
func (l *Ledger) uncut(ctx context.Context, stopped <-chan struct{}, what string, limit, most time.Duration, call func(context.Context) error) error {
	for ; ; limit = min(2*limit, most) {
		if err := l.ended(stopped); err != nil {
			return err
		}
		cut, err := within(ctx, limit, call)
		if !cut {
			return err
		}
		l.Log.WarnContext(ctx, "a collection's call was cut", "call", what, "after", limit, "err", err)
	}
}

func (l *Ledger) listUncut(ctx context.Context, stopped <-chan struct{}, dir string) (keys []string, err error) {
	err = l.uncut(ctx, stopped, "list "+dir, l.Deadline, minute*l.Deadline, func(ctx context.Context) (err error) {
		keys, err = list(ctx, l.Journal, dir)
		return err
	})
	return keys, err
}

func (l *Ledger) deleteUncut(ctx context.Context, stopped <-chan struct{}, keys ...string) error {
	return l.uncut(ctx, stopped, "delete "+keys[0], halfMinute*l.Deadline, endless, func(ctx context.Context) error {
		return l.Journal.Delete(ctx, keys...)
	})
}

// raise asks for floor in the lock and returns once a version of the lock that carries it is known to have been in the
// journal: one on its way since before the floor was asked for does not.
func (l *Ledger) raise(ctx context.Context, stopped <-chan struct{}, floor uint64) error {
	l.mu.Lock()
	l.want = max(l.want, floor)
	l.mu.Unlock()
	select {
	case l.raised <- struct{}{}:
	default:
	}
	return l.await(ctx, stopped, func() bool { return l.lock.Floor >= floor })
}

// await returns once the last known version of the lock is as asked, or ErrFenced or errStopped if the ledger is fenced
// or stopped before that is seen, or ctx's error if ctx ends while it waits.
func (l *Ledger) await(ctx context.Context, stopped <-chan struct{}, asked func() bool) error {
	for {
		if err := l.ended(stopped); err != nil {
			return err
		}
		l.mu.Lock()
		is, written := asked(), l.written
		l.mu.Unlock()
		if is {
			return nil
		}
		select {
		case <-written:
		case <-stopped:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// collect trims the log from where collections finished up to the older of the two newest checkpoints, lowered to
// the lowest pinned one, in ascending batches, and moves collected past each batch that was wholly trimmed, so a
// collection cut short goes on from there. No log is listed: the collector has restored or followed every index it
// trims, so it knows each term start among them.
func (l *Ledger) collect(ctx context.Context, stopped <-chan struct{}, checkpoints []string) error {
	if len(checkpoints) < 2 {
		return nil
	}
	floor, _ := index(checkpoints[len(checkpoints)-2])
	if err := l.raise(ctx, stopped, floor); err != nil {
		return err
	}
	pinned := map[uint64]bool{}
	pins, err := l.listUncut(ctx, stopped, l.Prefix+"pins/")
	if err != nil {
		return err
	}
	for _, k := range pins {
		var data []byte
		if err := l.uncut(ctx, stopped, "get "+k, l.Deadline, minute*l.Deadline, func(ctx context.Context) (err error) {
			data, _, err = l.Journal.Get(ctx, k)
			return err
		}); err != nil {
			return err
		}
		pin := &kitvapb.Root{}
		if err := protojson.Unmarshal(data, pin); err != nil {
			return fmt.Errorf("ledger: %s: %w", k, err)
		}
		pinned[pin.Checkpoint] = true
		floor = min(floor, pin.Checkpoint)
	}
	var drop []string
	for _, k := range checkpoints[:len(checkpoints)-2] {
		if n, _ := index(k); !pinned[n] {
			drop = append(drop, k)
		}
	}
	if len(drop) > 0 {
		if err := l.deleteUncut(ctx, stopped, drop...); err != nil {
			return err
		}
	}
	l.mu.Lock()
	from := l.collected
	l.mu.Unlock()
	if floor <= from {
		return nil
	}
	l.Log.InfoContext(ctx, "collecting", "checkpoints", len(drop), "log from", from, "log floor", floor)
	// Thousands of deletes in one request kept RustFS from answering a write of the lock for seconds.
	for lo := from; lo < floor; {
		hi := min(lo+100, floor)
		var trim []uint64
		l.mu.Lock()
		for n := lo + 1; n <= hi; n++ {
			if !l.starts[n] {
				trim = append(trim, n)
			}
		}
		l.mu.Unlock()
		if len(trim) > 0 {
			if err := l.uncut(ctx, stopped, "trim "+key(l.Prefix, "log", trim[0]), halfMinute*l.Deadline, endless, func(ctx context.Context) error {
				return l.Journal.Trim(ctx, l.Prefix, trim...)
			}); err != nil {
				return err
			}
		}
		l.mu.Lock()
		l.collected = hi
		l.mu.Unlock()
		lo = hi
	}
	return nil
}
