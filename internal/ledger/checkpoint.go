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

	"go.kitva.io/kitva/internal/bucket"
	"go.kitva.io/kitva/internal/kitvapb"
)

// SinceCheckpoint returns how many segments and bytes of log a start would replay now.
func (l *Ledger) SinceCheckpoint() (segments, size int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sinceCkptN, l.sinceCkptB
}

// Checkpoint writes the state as of the segment at index, then deletes what no start needs any more: all but
// the two newest checkpoints, and the log up to the older of them, except what a branch has pinned and the terms'
// first segments.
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
	if _, err := l.Bucket.PutIfAbsent(ctx, key(l.Prefix, "checkpoint", at), buf.Bytes()); err != nil && !errors.Is(err, bucket.ErrPrecondition) {
		return err
	}
	l.mu.Lock()
	l.sinceCkptN -= segments
	l.sinceCkptB -= size
	l.mu.Unlock()
	l.Log.InfoContext(ctx, "checkpoint written", "index", at, "revision", header.Revision, "keys", len(kvs), "bytes", buf.Len())
	buf = bytes.Buffer{}
	debug.FreeOSMemory()
	if l.root != nil {
		if err := l.Bucket.Delete(ctx, pinKey(l.root.Parent, l.Prefix)); err != nil {
			return err
		}
	}
	return l.collect(ctx)
}

func (l *Ledger) collect(ctx context.Context) error {
	checkpoints, err := l.Bucket.List(ctx, l.Prefix+"checkpoint/", "")
	if err != nil {
		return err
	}
	if len(checkpoints) < 2 {
		return nil
	}
	floor, _ := index(checkpoints[len(checkpoints)-2])
	pinned := map[uint64]bool{}
	pins, err := l.Bucket.List(ctx, l.Prefix+"pins/", "")
	if err != nil {
		return err
	}
	for _, k := range pins {
		data, _, err := l.Bucket.Get(ctx, k)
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
	segments, err := l.Bucket.List(ctx, l.Prefix+"log/", "")
	if err != nil {
		return err
	}
	l.mu.Lock()
	for _, k := range segments {
		n, _ := index(k)
		if n > floor {
			break
		}
		if !l.starts[n] {
			drop = append(drop, k)
		}
	}
	l.mu.Unlock()
	if len(drop) == 0 {
		return nil
	}
	l.Log.InfoContext(ctx, "collecting", "objects", len(drop), "log floor", floor)
	// Thousands of deletes in one request kept RustFS from answering the lock's renewal for seconds.
	for len(drop) > 0 {
		n := min(len(drop), 100)
		if err := l.Bucket.Delete(ctx, drop[:n]...); err != nil {
			return err
		}
		drop = drop[n:]
	}
	return nil
}
