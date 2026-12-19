// Package ledger keeps Kitva's state in a journal: a log of segments, checkpoints, and the lock that says who
// may try to write and carries the floor of what has been collected. The log's entries hold its segments as one zstd
// stream, which begins anew at each term's first segment and after each checkpoint's index, where a reader starts.
//
// Safety rests on the log and the lock's floor. A segment is the journal's entry at its index, every segment is
// appended only if its index is absent, and a writer appends them strictly one after another, so a writer whose
// next index is taken has been replaced. An append that lands late can still put a segment back at an index a
// collection trimmed, so a collection first raises the lock's floor to what it trims, a term's first segment is
// never collected, a new writer confirms its first segment with a write of the lock before it serves, and a reader whose
// pass started below the floor starts over. So no answer, acknowledgement or start rests on any value at an index
// but the first one written there, except on two branches whose names flatten alike, which share one pin. The lock
// also keeps a second writer from trying while the first is alive, and bounds how long the first may answer reads
// once it no longer reads that the lock is its own.
package ledger

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"

	"go.kitva.io/kitva/internal/kitvapb"
	"go.kitva.io/kitva/journal"
)

var ErrFenced = errors.New("ledger: another writer has taken the log")

// ErrRoot is Open's error for a prefix whose root is not a root, which no wait mends.
var ErrRoot = errors.New("ledger: the root cannot be read as a root")

// State is what a ledger loads a journal's content into.
type State interface {
	// Restore replaces the state with a checkpoint's.
	Restore(header *kitvapb.CheckpointHeader, leases []*kitvapb.LeaseGrant, kvs []*mvccpb.KeyValue)
	// Replay applies one segment of the log.
	Replay(segment *kitvapb.Segment)
}

type Config struct {
	Journal journal.Journal
	// Prefix ends with a slash; it names the ledger's log, and its objects start with it.
	Prefix string
	// TTL is how long another node watches this ledger's lock under a challenge before it takes it; Renew is how often
	// the holder reads its lock, and a node that waits reads another's between its challenges.
	TTL, Renew time.Duration
	// Challenge is the longest that a node which waits leaves between two challenges of a holder that answers them, five
	// times TTL if zero.
	Challenge time.Duration
	// Deadline is how long a small call of the journal may go unanswered before it is cut, 2 s if zero; how long the
	// others may are multiples of it.
	Deadline time.Duration
	// PartBytes is where a checkpoint's part is cut, 6 MiB if zero.
	PartBytes int
	// Address is where this node's admin port is reached, which its lock carries for the nodes that wait; empty if nobody
	// told.
	Address string
	// Ask asks the node at an address for its sign of life, nil where this node only challenges it in the lock.
	Ask func(ctx context.Context, address string) (Sign, error)
	Log *slog.Logger
}

type Ledger struct {
	Config
	id   string
	root *kitvapb.Root

	// loaded is the index of the last segment the state holds; restored says a checkpoint was looked for since the state
	// was fresh, which a dropped state is again, and damaged holds the checkpoints this node found damaged or gone, which
	// it does not read again.
	loaded   atomic.Uint64
	restored bool
	damaged  map[string]error
	term     atomic.Uint64
	// seen is the highest term among the checkpoint and the segments loaded.
	seen uint64
	// from is the lowest loaded a call of Load started reading from since the last read of the lock that
	// succeeded, MaxUint64 for none; again makes the next call restore the newest checkpoint.
	from  uint64
	again bool
	// in unpacks what this ledger reads, until its term start landed, after which it reads no entry of another's; refused
	// is the last index whose refusal made a pass restore.
	in      unpacker
	refused uint64
	// out packs what this ledger appends, and own unpacks it before it is sent, as a reader will.
	out packer
	own unpacker

	mu sync.Mutex
	// lock is the last version of the lock known to have been in the journal while this ledger held it, under lockTag.
	// Until it holds it, they are a take that no read has settled, and the tag it named, which Release closes.
	lock       *kitvapb.Lock
	lockTag    string
	validUntil time.Time
	// goes says that the next entry goes on with the stream of the last, which landed, until a Cut.
	goes       bool
	sinceCkptN int
	sinceCkptB int
	// lastStored and lastRaw are the bytes of the last checkpoint this node wrote or read, in the journal and before
	// compression.
	lastStored, lastRaw int
	// starts holds the indexes of the terms' first segments, which a collection keeps.
	starts map[uint64]bool
	// want is the floor a collection asks the lock for, and raised says that it has asked; written is closed and
	// replaced each time lock takes another version.
	want    uint64
	raised  chan struct{}
	written chan struct{}
	// collected is how far collections finished, from the lock this ledger took and its own collections since, and
	// at least through on a branch; the next write of the lock, whatever it is for, carries it.
	collected uint64
	// next is the collection that starts once the one running is over, which every call that asks for one joins
	// meanwhile; running says a goroutine runs them.
	next    *collection
	running bool

	// stuckAt is when the append in flight makes the writer stuck, zero while none is.
	stuckAt time.Time

	// floor is the highest floor of the lock this node has read, below which a start tries no checkpoint.
	floor uint64
	// whole holds the indexes of the two newest checkpoints of this prefix that this node read whole or wrote, the
	// newest last; tried is the index of the last checkpoint it began, and failed what became of it.
	whole  []uint64
	tried  uint64
	failed error

	lost     chan struct{}
	lostOnce sync.Once
	stop     context.CancelFunc
	done     chan struct{}
}

func key(prefix, kind string, index uint64) string {
	return fmt.Sprintf("%s%s/%020d", prefix, kind, index)
}

// index is the index in the key of a segment, a checkpoint or a checkpoint's part.
func index(key string) (uint64, error) {
	digits, _, _ := strings.Cut(key[strings.LastIndexByte(key, '/')+1:], ".")
	return strconv.ParseUint(digits, 10, 64)
}

// headers returns the keys of checkpoints' header objects among keys under checkpoint/: those whose last segment has no
// dot, which a part's has and a prefix may have elsewhere.
func headers(keys []string) []string {
	return slices.DeleteFunc(slices.Clone(keys), func(k string) bool { return strings.Contains(k[strings.LastIndexByte(k, '/')+1:], ".") })
}

// Open checks that the journal keeps the rules of its contract and reads the prefix's root, if it is a branch.
func Open(ctx context.Context, cfg Config) (*Ledger, error) {
	raw := make([]byte, 8)
	if _, err := rand.Read(raw); err != nil {
		return nil, err
	}
	cfg.Deadline, cfg.Challenge = cmp.Or(cfg.Deadline, deadline), cmp.Or(cfg.Challenge, 5*cfg.TTL)
	cfg.PartBytes = cmp.Or(cfg.PartBytes, partBytes)
	l := &Ledger{Config: cfg, id: hex.EncodeToString(raw), from: math.MaxUint64, damaged: map[string]error{}, starts: map[uint64]bool{}, raised: make(chan struct{}, 1), written: make(chan struct{}), lost: make(chan struct{})}
	if err := l.probe(ctx); err != nil {
		return nil, err
	}
	data, err := l.get(ctx, cfg.Prefix+"root", l.Deadline, minute*l.Deadline)
	switch {
	case err == nil:
		l.root = &kitvapb.Root{}
		if err := protojson.Unmarshal(data, l.root); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrRoot, err)
		}
	case !errors.Is(err, journal.ErrNotFound):
		return nil, err
	}
	return l, nil
}

func (l *Ledger) Term() uint64   { return l.term.Load() }
func (l *Ledger) Loaded() uint64 { return l.loaded.Load() }

// Lost is closed once another writer has taken the log or the lock.
func (l *Ledger) Lost() <-chan struct{} { return l.lost }

func (l *Ledger) fenced(why string) {
	l.lostOnce.Do(func() {
		l.Log.Error("superseded", "why", why)
		close(l.lost)
	})
}

// Canceled says whether err is what the end of ctx made of a call: ctx is done and err is a cancellation,
// context.Canceled, which the ledger returns at its waits and the AWS SDK wraps, or gRPC's Canceled, which a
// provider's socket answers. Any other error is a failure, met before the end of ctx or after it.
func Canceled(ctx context.Context, err error) bool {
	return ctx.Err() != nil && (errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled)
}

// deadline is Config.Deadline's default. Half a minute and a minute are counted in deadlines, and a call with no bound
// on how long it may take once it was cut again and again has endless.
const (
	deadline   = 2 * time.Second
	halfMinute = 15
	minute     = 30
	endless    = time.Duration(math.MaxInt64)
)

// sending is how much longer a write of size bytes may go unanswered: a second for each MiB.
func sending(size int) time.Duration { return time.Duration(size>>10) * time.Second >> 10 }

// within makes one call of the journal, whose context ends after limit, and says whether that cut it, where the end of
// ctx did not. The context says so and never the error, which every journal words its own way.
func within(ctx context.Context, limit time.Duration, call func(context.Context) error) (cut bool, err error) {
	own, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	err = call(own)
	return err != nil && errors.Is(own.Err(), context.DeadlineExceeded) && ctx.Err() == nil, err
}

// retry reads until a read succeeds, finds nothing or gives up with errUnread, as Append writes: a read changes
// nothing, and one refused, as a table refuses reads past its throughput, may pass a moment later. A read that was cut
// is sent again with twice as long, most at most, and only once every channel of before is closed.
func retry[T any](ctx context.Context, l *Ledger, key string, limit, most time.Duration, before []chan struct{}, read func(context.Context) (T, error)) (v T, err error) {
	for wait := 20 * time.Millisecond; ; wait = min(2*wait, time.Second) {
		cut, err := within(ctx, limit, func(ctx context.Context) (err error) {
			v, err = read(ctx)
			return err
		})
		if err == nil || errors.Is(err, journal.ErrNotFound) || errors.Is(err, errUnread) {
			return v, err
		}
		if !Canceled(ctx, err) {
			l.Log.WarnContext(ctx, "the journal cannot be read", "key", key, "err", err)
		}
		select {
		case <-ctx.Done():
			return v, ctx.Err()
		case <-time.After(wait):
		}
		if !cut {
			continue
		}
		limit = min(2*limit, most)
		for _, done := range before {
			select {
			case <-ctx.Done():
				return v, ctx.Err()
			case <-done:
			}
		}
	}
}

func (l *Ledger) get(ctx context.Context, key string, limit, most time.Duration) ([]byte, error) {
	return retry(ctx, l, key, limit, most, nil, func(ctx context.Context) ([]byte, error) {
		data, _, err := l.Journal.Get(ctx, key)
		return data, err
	})
}

// read reads an entry of a log. An answer that does not match its sum is read again for patience, but for an index that was
// refused before, and then returned for the reader to refuse.
func (l *Ledger) read(ctx context.Context, log string, index uint64, before []chan struct{}) ([]byte, error) {
	var wrong time.Time
	return retry(ctx, l, key(log, "log", index), l.Deadline, minute*l.Deadline, before, func(ctx context.Context) ([]byte, error) {
		data, err := l.Journal.Read(ctx, log, index)
		if err != nil || whole(data) {
			return data, err
		}
		if wrong.IsZero() {
			wrong = time.Now()
		}
		if index == l.refused || time.Since(wrong) >= l.patience() {
			return data, nil
		}
		return nil, errSum
	})
}

func (l *Ledger) list(ctx context.Context, dir string) ([]string, error) {
	return retry(ctx, l, dir, l.Deadline, minute*l.Deadline, nil, func(ctx context.Context) ([]string, error) {
		return list(ctx, l.Journal, dir)
	})
}

// list returns the keys directly under dir in order: a journal lists them in any, and may list deeper levels too, where
// a prefix placed inside dir keeps its own objects.
func list(ctx context.Context, j journal.Journal, dir string) ([]string, error) {
	keys, err := j.List(ctx, dir)
	keys = slices.DeleteFunc(keys, func(k string) bool { return strings.Contains(strings.TrimPrefix(k, dir), "/") })
	slices.Sort(keys)
	return keys, err
}
