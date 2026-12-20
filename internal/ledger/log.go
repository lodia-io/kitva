package ledger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

// Load brings the state up to the end of the log as the journal holds it now: a checkpoint on the first call, and again
// once the lock's floor has passed where a call started reading, then every segment after it up to the first index that
// is absent.
func (l *Ledger) Load(ctx context.Context, state State) error {
	if err := l.start(ctx, state); err != nil {
		return err
	}
	return l.follow(ctx, state)
}

// start restores a checkpoint if Load must, and notes where this call starts reading, which the next read of the lock
// that succeeds, or Begin, checks against the lock's floor.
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

// follow reads the log by index: the next one alone, then windows that double up to 64, every read of a window at once,
// each unpacked and applied in order up to its first absent index. A window holds no more than windowBytes at the size of
// the last window's largest entry, so a window of large entries after one of small ones is the last that may hold more.
// A read that was cut is sent again only once every earlier one of its window is in, so one at a time: those cut
// together, since they share a slow link, would all be cut again. An entry that is refused ends the pass with an error,
// and the first time at its index has the next pass restore.
func (l *Ledger) follow(ctx context.Context, state State) error {
	var largest int
	for n := uint64(1); ; n = min(2*n, 64, uint64(max(1, windowBytes/largest))) {
		next := l.loaded.Load() + 1
		entries := make([][]byte, n)
		absent := make([]bool, n)
		done := make([]chan struct{}, n)
		g, gctx := errgroup.WithContext(ctx)
		for i := range entries {
			done[i] = make(chan struct{})
			g.Go(func() error {
				defer close(done[i])
				data, err := l.read(gctx, next+uint64(i), done[:i])
				if absent[i] = errors.Is(err, journal.ErrNotFound); absent[i] {
					return nil
				}
				if err != nil {
					return fmt.Errorf("ledger: %s: %w", key(l.Prefix, "log", next+uint64(i)), err)
				}
				entries[i] = data
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			return err
		}
		largest = 1
		for _, data := range entries {
			largest = max(largest, len(data))
		}
		for i, data := range entries {
			if absent[i] {
				return nil
			}
			segment, size, err := l.unpack(data)
			if err != nil {
				k := key(l.Prefix, "log", next+uint64(i))
				if l.refused != next+uint64(i) {
					l.refused, l.again = next+uint64(i), true
					l.Log.WarnContext(ctx, "an entry of the log is refused", "key", k, "err", err)
				}
				return fmt.Errorf("%w: %s: %w", errEntry, k, err)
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
			l.sinceCkptB += size
		}
	}
}

const windowBytes = 64 << 20

func (l *Ledger) unpack(data []byte) (*kitvapb.Segment, int, error) {
	raw, err := l.in.unpack(data)
	if err != nil {
		return nil, 0, err
	}
	segment := &kitvapb.Segment{}
	if err := proto.Unmarshal(raw, segment); err != nil {
		return nil, 0, err
	}
	return segment, len(raw), nil
}

// restore brings the state to the newest checkpoint that reads whole, from the newest down to the highest floor this
// node has read, and below them, while that floor is 0, to where the log begins: the empty state at revision 1. A damaged
// or gone checkpoint is not read again by this node; one it could not read for patience is tried again in a pass that
// waits twice as long, so that an outage ends no start, but where the ledger's reads end there is one pass. A format it
// does not know ends the start: an older Kitva must not go back past what a newer one wrote.
func (l *Ledger) restore(ctx context.Context, state State) error {
	if l.restored {
		state.Restore(&kitvapb.CheckpointHeader{Revision: 1}, nil, nil)
		l.loaded.Store(0)
		l.seen = 0
		l.mu.Lock()
		l.starts, l.sinceCkptN, l.sinceCkptB = map[uint64]bool{}, 0, 0
		l.mu.Unlock()
		l.restored = false
		l.Log.InfoContext(ctx, "this node drops its state and restores again")
	}
	for patience := l.patience(); ; patience *= 2 {
		keys, err := l.list(ctx, l.Prefix+"checkpoint/")
		if err != nil {
			return err
		}
		l.mu.Lock()
		floor := l.floor
		l.mu.Unlock()
		var errs []error
		unread := false
		for _, k := range slices.Backward(headers(keys)) {
			at, err := index(k)
			if err != nil || at < floor {
				continue
			}
			if err := l.damaged[k]; err != nil {
				errs = append(errs, err)
				continue
			}
			c, err := l.readCheckpoint(ctx, k, patience)
			if err == nil {
				l.restoreFrom(ctx, state, k, at, c)
				l.knowWhole(at)
				return nil
			}
			err = fmt.Errorf("ledger: %s: %w", k, err)
			switch {
			case Canceled(ctx, err), errors.Is(err, errFormat), errors.Is(err, errUnanswered):
				return err
			case errors.Is(err, errUnread):
				l.Log.WarnContext(ctx, "a checkpoint cannot be read now; the one before it is tried", "key", k, "err", err)
				unread = true
			case errors.Is(err, journal.ErrNotFound):
				l.Log.WarnContext(ctx, "a checkpoint is gone; the one before it is tried", "key", k, "err", err)
				l.damaged[k] = err
			default:
				l.Log.ErrorContext(ctx, "a checkpoint is damaged; the one before it is tried", "key", k, "err", err)
				l.damaged[k] = err
			}
			errs = append(errs, err)
		}
		if floor == 0 {
			return nil
		}
		if !unread || l.ends {
			return errors.Join(append([]error{fmt.Errorf("ledger: no checkpoint of %s at or above %d reads whole", l.Prefix, floor)}, errs...)...)
		}
		l.Log.WarnContext(ctx, "no checkpoint could be read whole; the start begins again at the newest", "patience", 2*patience)
	}
}

func (l *Ledger) restoreFrom(ctx context.Context, state State, k string, at uint64, c *checkpoint) {
	state.Restore(c.header, c.leases, c.kvs)
	l.loaded.Store(at)
	l.seen = c.header.Term
	l.mu.Lock()
	l.starts = map[uint64]bool{}
	for _, n := range c.header.TermStarts {
		l.starts[n] = true
	}
	l.lastStored, l.lastRaw = c.stored, c.raw
	l.mu.Unlock()
	l.Log.InfoContext(ctx, "checkpoint restored", "key", k, "revision", c.header.Revision, "leases", len(c.leases), "keys", len(c.kvs), "parts", len(c.header.Parts), "bytes", c.stored)
}

var errOvertaken = errors.New("ledger: the log is collected faster than it can be read")

// overtakings is how many times loadAbove begins again past a floor. Only a fork can need more than one: the floor of a
// writer that has not begun stands still.
const overtakings = 4

// loadAbove loads the state up to the first absent index of the log in one pass that read nothing below the lock's floor,
// which floor gives after each pass: below it an index may hold a later value than its first, or none. So a pass that read
// from below the floor restores and begins again, whatever it ended with, since a collection takes a checkpoint away
// under its reader too. An entry refused has it restore once more while more says so, and read for patience anew, whatever
// the passes before did: a checkpoint written since may stand past it, and the journal may answer right again.
func (l *Ledger) loadAbove(ctx context.Context, state State, more *bool, floor func() (uint64, error)) error {
	for overtaken := 0; ; {
		l.mu.Lock()
		from := l.floor
		l.mu.Unlock()
		err := l.start(ctx, state)
		if err == nil {
			from = l.loaded.Load()
			err = l.follow(ctx, state)
		}
		floor, unknown := floor()
		switch {
		case unknown != nil:
			return errors.Join(err, unknown)
		case from < floor:
			if overtaken++; overtaken > overtakings {
				return errors.Join(errOvertaken, err)
			}
			l.again = true
			l.Log.InfoContext(ctx, "the lock's floor is past where this ledger read from; it restores and reads again", "floor", floor, "from", from)
			continue
		case err == nil || !*more || !errors.Is(err, errEntry):
			return err
		}
		*more, l.again, l.refused = false, true, 0
		l.Log.WarnContext(ctx, "the log cannot be read on; this ledger restores and reads again", "err", err)
	}
}

// Begin makes this ledger the log's writer: it loads what is left of the log, creates the term's first
// segment, which bars every earlier writer from the log, starts keeping the lock, and returns once it has written the
// lock, which proves that no later writer has taken it. The term's first segment begins a stream, since no entry of this
// ledger landed before it.
func (l *Ledger) Begin(ctx context.Context, state State) error {
	for more := true; ; {
		if err := l.loadAbove(ctx, state, &more, func() (uint64, error) {
			l.mu.Lock()
			defer l.mu.Unlock()
			return l.lock.Floor, nil
		}); err != nil {
			return err
		}
		if l.seen > l.term.Load() {
			l.fenced("the log holds term " + strconv.FormatUint(l.seen, 10))
			return ErrFenced
		}
		err := l.Append(ctx, []*kitvapb.Record{{Kind: &kitvapb.Record_TermStart{TermStart: &kitvapb.TermStart{}}}})
		if err == nil {
			l.mu.Lock()
			l.starts[l.loaded.Load()] = true
			l.mu.Unlock()
			l.in = unpacker{}
			break
		}
		if !errors.Is(err, errTaken) {
			return err
		}
	}
	rctx, stop := context.WithCancel(context.WithoutCancel(ctx))
	l.mu.Lock()
	l.stop, l.done = stop, make(chan struct{})
	taken := l.lock.Seq
	l.mu.Unlock()
	go l.keep(rctx)
	return l.await(ctx, l.done, func() bool { return l.lock.Seq > taken })
}

var errTaken = errors.New("ledger: the index is taken")

// Stuck says whether an append in flight has not landed for a whole validity past its first deadline. The lock is
// kept meanwhile, and the append that lands ends it.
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

// Append writes the next segment and returns once the journal holds it. ErrFenced means another writer's segment is
// there instead. After any error but a term start's taken index this ledger is not used again: its stream goes on only
// from an entry that landed. The segment is packed once and unpacked once before it is sent, with a decoder of this
// writer's own, which ends the writer if the segment does not come out: an entry that does not would cost every entry
// after it up to the next stream's beginning, and no other copy exists. An append that was cut, and a read that was as it
// settled whose segment is there, are sent again with twice as long, four times the first limit at most; an answer of the
// read that does not match its sum is no answer, and does not settle it.
func (l *Ledger) Append(ctx context.Context, records []*kitvapb.Record) error {
	raw, err := proto.Marshal(&kitvapb.Segment{Term: l.term.Load(), Writer: l.id, Records: records})
	if err != nil {
		return err
	}
	l.mu.Lock()
	begins := !l.goes
	l.mu.Unlock()
	data, err := l.out.pack(raw, begins)
	if err != nil {
		return err
	}
	if _, err := l.own.unpack(data); err != nil {
		return fmt.Errorf("ledger: what this writer packed does not unpack: %w", err)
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
				if err == nil && !whole(got) {
					err = errSum
				}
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
			l.goes = true
			l.sinceCkptN++
			l.sinceCkptB += len(raw)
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
