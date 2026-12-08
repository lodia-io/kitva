package ledger

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"strconv"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/bucket"
	"go.kitva.io/kitva/internal/kitvapb"
)

// Load brings the state up to the end of the log as the bucket holds it now: the newest checkpoint on the
// first call, and again once the lock's floor has passed where a call started reading, then every segment after
// it.
func (l *Ledger) Load(ctx context.Context, state State) error {
	if err := l.start(ctx, state); err != nil {
		return err
	}
	return l.follow(ctx, state)
}

// start restores the newest checkpoint if Load must, and notes where this call starts reading, which the next
// read of the lock that succeeds, or Begin, checks against the lock's floor.
func (l *Ledger) start(ctx context.Context, state State) error {
	if !l.restored || l.again {
		if err := l.restore(ctx, state); err != nil {
			return err
		}
		l.restored, l.again = true, false
	}
	l.from = min(l.from, l.loaded.Load())
	return nil
}

func (l *Ledger) follow(ctx context.Context, state State) error {
	for {
		prefix := l.Prefix
		if l.root != nil && l.loaded.Load() < l.root.Through {
			prefix = l.root.Parent
		}
		keys, err := l.list(ctx, prefix+"log/", key(prefix, "log", l.loaded.Load()))
		if err != nil {
			return err
		}
		if prefix != l.Prefix {
			for i, k := range keys {
				if n, _ := index(k); n > l.root.Through {
					keys = keys[:i]
					break
				}
			}
			if len(keys) == 0 {
				return fmt.Errorf("ledger: the branch's source lacks segments after %d", l.loaded.Load())
			}
		}
		if len(keys) == 0 {
			return nil
		}
		for len(keys) > 0 {
			n := min(len(keys), 64)
			segments := make([]*kitvapb.Segment, n)
			sizes := make([]int, n)
			g, gctx := errgroup.WithContext(ctx)
			g.SetLimit(16)
			for i, k := range keys[:n] {
				g.Go(func() error {
					data, err := l.get(gctx, k)
					if err != nil {
						return fmt.Errorf("ledger: %s: %w", k, err)
					}
					segments[i], sizes[i] = &kitvapb.Segment{}, len(data)
					return proto.Unmarshal(data, segments[i])
				})
			}
			if err := g.Wait(); err != nil {
				return err
			}
			for i, segment := range segments {
				if n, err := index(keys[i]); err != nil || n != l.loaded.Load()+1 {
					return fmt.Errorf("ledger: the log has %s where segment %d should be", keys[i], l.loaded.Load()+1)
				}
				state.Replay(segment)
				l.seen = max(l.seen, segment.Term)
				l.loaded.Add(1)
				if records := segment.Records; len(records) > 0 && records[0].GetTermStart() != nil {
					l.mu.Lock()
					l.starts[l.loaded.Load()] = true
					l.mu.Unlock()
				}
				l.sinceCkptN++
				l.sinceCkptB += sizes[i]
			}
			keys = keys[n:]
		}
	}
}

func (l *Ledger) restore(ctx context.Context, state State) error {
	if l.restored {
		state.Restore(&kitvapb.CheckpointHeader{}, nil)
		l.loaded.Store(0)
		l.seen = 0
		l.mu.Lock()
		l.starts, l.sinceCkptN, l.sinceCkptB = map[uint64]bool{}, 0, 0
		l.mu.Unlock()
		l.Log.InfoContext(ctx, "the lock's floor passed what this node read; it drops its state and restores again")
	}
	keys, err := l.list(ctx, l.Prefix+"checkpoint/", "")
	if err != nil {
		return err
	}
	var k string
	switch {
	case len(keys) > 0:
		k = keys[len(keys)-1]
	case l.root != nil && l.root.Checkpoint > 0:
		k = key(l.root.Parent, "checkpoint", l.root.Checkpoint)
	default:
		return nil
	}
	data, err := l.get(ctx, k)
	if err != nil {
		return fmt.Errorf("ledger: %s: %w", k, err)
	}
	in := bufio.NewReader(bytes.NewReader(data))
	opts := protodelim.UnmarshalOptions{MaxSize: -1}
	header := &kitvapb.CheckpointHeader{}
	if err := opts.UnmarshalFrom(in, header); err != nil {
		return fmt.Errorf("ledger: %s: %w", k, err)
	}
	kvs := make([]*mvccpb.KeyValue, header.Keys)
	for i := range kvs {
		kvs[i] = &mvccpb.KeyValue{}
		if err := opts.UnmarshalFrom(in, kvs[i]); err != nil {
			return fmt.Errorf("ledger: %s: key %d: %w", k, i, err)
		}
	}
	state.Restore(header, kvs)
	debug.FreeOSMemory()
	l.loaded.Store(header.LogIndex)
	l.seen = header.Term
	l.mu.Lock()
	l.starts = map[uint64]bool{}
	for _, n := range header.TermStarts {
		l.starts[n] = true
	}
	l.mu.Unlock()
	l.Log.InfoContext(ctx, "checkpoint restored", "key", k, "revision", header.Revision, "keys", header.Keys)
	return nil
}

// Begin makes this ledger the log's writer: it loads what is left of the log, creates the term's first
// segment, which bars every earlier writer from the log, renews the lock once to prove that no later writer has
// taken it, and starts renewing it.
func (l *Ledger) Begin(ctx context.Context, state State) error {
	for {
		if err := l.start(ctx, state); err != nil {
			return err
		}
		from := l.loaded.Load()
		err := l.follow(ctx, state)
		l.mu.Lock()
		floor := l.lock.Floor
		l.mu.Unlock()
		if from < floor {
			l.again = true
			l.Log.InfoContext(ctx, "the lock's floor is past where this writer read from; it restores before its term starts", "floor", floor, "from", from)
			continue
		}
		if err != nil {
			return err
		}
		if l.seen > l.term.Load() {
			l.fenced("the log holds term " + strconv.FormatUint(l.seen, 10))
			return ErrFenced
		}
		err = l.Append(ctx, []*kitvapb.Record{{Kind: &kitvapb.Record_TermStart{TermStart: &kitvapb.TermStart{}}}})
		if err == nil {
			l.mu.Lock()
			l.starts[l.loaded.Load()] = true
			l.mu.Unlock()
			break
		}
		if !errors.Is(err, errTaken) {
			return err
		}
	}
	var r renewal
	for {
		ok, err := l.renewOnce(ctx, &r)
		if err != nil {
			return err
		}
		if ok {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(l.Renew / 4):
		}
	}
	rctx, stop := context.WithCancel(context.WithoutCancel(ctx))
	l.mu.Lock()
	l.stop, l.done = stop, make(chan struct{})
	l.mu.Unlock()
	go l.renew(rctx)
	return nil
}

var errTaken = errors.New("ledger: the index is taken")

// Append writes the next segment and returns once the bucket holds it. ErrFenced means another writer's
// segment is there instead, and this ledger must not be used again.
func (l *Ledger) Append(ctx context.Context, records []*kitvapb.Record) error {
	data, err := proto.Marshal(&kitvapb.Segment{Term: l.term.Load(), Writer: l.id, Records: records})
	if err != nil {
		return err
	}
	k := key(l.Prefix, "log", l.loaded.Load()+1)
	for wait := 20 * time.Millisecond; ; wait = min(2*wait, time.Second) {
		_, err := l.Bucket.PutIfAbsent(ctx, k, data)
		if errors.Is(err, bucket.ErrPrecondition) {
			var got []byte
			if got, _, err = l.Bucket.Get(ctx, k); err == nil {
				if !bytes.Equal(got, data) {
					if l.done == nil {
						return errTaken
					}
					l.fenced("segment " + k + " is another writer's")
					return ErrFenced
				}
			}
		}
		if err == nil {
			l.loaded.Add(1)
			l.mu.Lock()
			l.sinceCkptN++
			l.sinceCkptB += len(data)
			l.mu.Unlock()
			return nil
		}
		l.Log.WarnContext(ctx, "a segment cannot be written", "key", k, "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-l.lost:
			return ErrFenced
		case <-time.After(wait):
		}
	}
}
