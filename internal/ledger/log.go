package ledger

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

// Load brings the state up to the end of the log as the journal holds it now: the newest checkpoint on the
// first call, and again once the lock's floor has passed where a call started reading, then every segment after
// it up to the first index that is absent.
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

// follow reads the log by index: the next one alone, then windows that double up to 64, 16 reads in flight, each
// applied in order up to its first absent index. A read that was cut is sent again only once every earlier one of its
// window is in, so one at a time: those cut together, since they share a slow link, would all be cut again. A branch
// reads its source's log up to through, in windows that end there, since the source writes on past it.
func (l *Ledger) follow(ctx context.Context, state State) error {
	for n := uint64(1); ; n = min(2*n, 64) {
		next := l.loaded.Load() + 1
		log, count := l.Prefix, n
		if l.root != nil && next <= l.root.Through {
			log, count = l.root.Parent, min(n, l.root.Through-next+1)
		}
		segments := make([]*kitvapb.Segment, count)
		sizes := make([]int, count)
		done := make([]chan struct{}, count)
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(16)
		for i := range segments {
			done[i] = make(chan struct{})
			g.Go(func() error {
				defer close(done[i])
				data, err := l.read(gctx, log, next+uint64(i), done[:i])
				if errors.Is(err, journal.ErrNotFound) {
					return nil
				}
				if err != nil {
					return fmt.Errorf("ledger: %s: %w", key(log, "log", next+uint64(i)), err)
				}
				segments[i], sizes[i] = &kitvapb.Segment{}, len(data)
				return proto.Unmarshal(data, segments[i])
			})
		}
		if err := g.Wait(); err != nil {
			return err
		}
		for i, segment := range segments {
			if segment == nil {
				if log != l.Prefix {
					return fmt.Errorf("ledger: the branch's source lacks segments after %d", l.loaded.Load())
				}
				return nil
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
			l.passed += sizes[i]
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
	keys, err := l.list(ctx, l.Prefix+"checkpoint/")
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
	data, err := l.get(ctx, k, halfMinute*l.Deadline, endless)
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
	l.giveBack(len(data))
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

// Stuck says whether an append in flight has not landed for a whole validity past its first deadline. The renewals go
// on meanwhile, and the append that lands ends it.
func (l *Ledger) Stuck() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.stuckAt.IsZero() && !time.Now().Before(l.stuckAt)
}

func (l *Ledger) stuckFrom(at time.Time) {
	l.mu.Lock()
	l.stuckAt = at
	l.mu.Unlock()
}

// Append writes the next segment and returns once the journal holds it. ErrFenced means another writer's
// segment is there instead, and this ledger must not be used again. An append that was cut, and a read that was as it
// settled whose segment is there, are sent again with twice as long, four times the first limit at most.
func (l *Ledger) Append(ctx context.Context, records []*kitvapb.Record) error {
	data, err := proto.Marshal(&kitvapb.Segment{Term: l.term.Load(), Writer: l.id, Records: records})
	if err != nil {
		return err
	}
	n := l.loaded.Load() + 1
	k := key(l.Prefix, "log", n)
	first := l.Deadline + sending(len(data))
	l.stuckFrom(time.Now().Add(first + l.TTL))
	defer l.stuckFrom(time.Time{})
	writing, reading := first, first
	for wait := 20 * time.Millisecond; ; wait = min(2*wait, time.Second) {
		cut, err := within(ctx, writing, func(ctx context.Context) error { return l.Journal.Append(ctx, l.Prefix, n, data) })
		if cut {
			writing = min(2*writing, 4*first)
		}
		if errors.Is(err, journal.ErrRefused) {
			var got []byte
			cut, err = within(ctx, reading, func(ctx context.Context) (err error) {
				got, err = l.Journal.Read(ctx, l.Prefix, n)
				return err
			})
			if cut {
				reading = min(2*reading, 4*first)
			}
			if err == nil {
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
			l.passed += len(data)
			l.mu.Unlock()
			return nil
		}
		if !Canceled(ctx, err) {
			l.Log.WarnContext(ctx, "a segment cannot be written", "key", k, "err", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-l.lost:
			return ErrFenced
		case <-time.After(wait):
		}
	}
}
