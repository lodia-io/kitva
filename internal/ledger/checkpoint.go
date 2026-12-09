package ledger

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

// SinceCheckpoint returns how many segments and bytes of log a start would replay now.
func (l *Ledger) SinceCheckpoint() (segments, size int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sinceCkptN, l.sinceCkptB
}

// Checkpoint writes the state as of the segment at index.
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
	if _, err := l.Journal.Create(ctx, key(l.Prefix, "checkpoint", at), buf.Bytes()); err != nil && !errors.Is(err, journal.ErrRefused) {
		return err
	}
	l.mu.Lock()
	l.sinceCkptN -= segments
	l.sinceCkptB -= size
	l.mu.Unlock()
	l.Log.InfoContext(ctx, "checkpoint written", "index", at, "revision", header.Revision, "keys", len(kvs), "bytes", buf.Len())
	buf = bytes.Buffer{}
	debug.FreeOSMemory()
	return nil
}

var (
	errNotWriter = errors.New("ledger: only the log's writer collects")
	errStopped   = errors.New("ledger: the lock is no longer renewed")
)

// Collect deletes what no start needs any more: all but the two newest checkpoints, and trims the log up to the
// older of them, except what a branch has pinned and the terms' first segments. It deletes and trims only once the
// lock carries a floor at or above what it trims, so it waits for a renewal unless the lock carries it already; a
// branch that has a checkpoint of its own raises its floor to through the same way before it deletes the pin at its
// key in the source, which a branch whose name flattens alike shares. One collection runs at a time; while it waits
// for a renewal, it returns once the ledger is fenced or stopped or ctx ends.
func (l *Ledger) Collect(ctx context.Context) error {
	l.mu.Lock()
	begun := l.done != nil
	l.mu.Unlock()
	if !begun {
		return errNotWriter
	}
	l.collecting.Lock()
	defer l.collecting.Unlock()
	checkpoints, err := list(ctx, l.Journal, l.Prefix+"checkpoint/")
	if err != nil {
		return err
	}
	if l.root != nil && len(checkpoints) > 0 {
		if err := l.raise(ctx, l.root.Through); err != nil {
			return err
		}
		if err := l.Journal.Delete(ctx, pinKey(l.root.Parent, l.Prefix)); err != nil {
			return err
		}
	}
	return l.collect(ctx, checkpoints)
}

// raise asks the renewals for floor and returns once the lock as last written carries it: a renewal sent before
// the floor was asked for does not.
func (l *Ledger) raise(ctx context.Context, floor uint64) error {
	l.mu.Lock()
	l.want = max(l.want, floor)
	l.mu.Unlock()
	for {
		l.mu.Lock()
		have, renewed, done := l.lock.Floor, l.renewed, l.done
		l.mu.Unlock()
		if have >= floor {
			return nil
		}
		select {
		case <-renewed:
		case <-ctx.Done():
			return ctx.Err()
		case <-l.lost:
			return ErrFenced
		case <-done:
			return errStopped
		}
	}
}

// collect trims the log from where collections finished up to the older of the two newest checkpoints, lowered to
// the lowest pinned one, in ascending batches, and moves collected past each batch that was wholly trimmed, so a
// collection cut short goes on from there. No log is listed: the collector has restored or followed every index it
// trims, so it knows each term start among them.
func (l *Ledger) collect(ctx context.Context, checkpoints []string) error {
	if len(checkpoints) < 2 {
		return nil
	}
	floor, _ := index(checkpoints[len(checkpoints)-2])
	if err := l.raise(ctx, floor); err != nil {
		return err
	}
	pinned := map[uint64]bool{}
	pins, err := list(ctx, l.Journal, l.Prefix+"pins/")
	if err != nil {
		return err
	}
	for _, k := range pins {
		data, _, err := l.Journal.Get(ctx, k)
		if err != nil {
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
		if err := l.Journal.Delete(ctx, drop...); err != nil {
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
	// Thousands of deletes in one request kept RustFS from answering the lock's renewal for seconds.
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
			if err := l.Journal.Trim(ctx, l.Prefix, trim...); err != nil {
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
