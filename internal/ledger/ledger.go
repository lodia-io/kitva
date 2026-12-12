// Package ledger keeps Kitva's state in a journal: a log of segments, checkpoints, and the lock that says who
// may try to write and carries the floor of what has been collected.
//
// Safety rests on the log and the lock's floor. A segment is the journal's entry at its index, every segment is
// appended only if its index is absent, and a writer appends them strictly one after another, so a writer whose
// next index is taken has been replaced. An append that lands late can still put a segment back at an index a
// collection trimmed, so a collection first raises the lock's floor to what it trims, a term's first segment is
// never collected, a new writer confirms its first segment with a renewal before it serves, and a reader whose
// pass started below the floor starts over. So no answer, acknowledgement or start rests on any value at an index
// but the first one written there, except on two branches whose names flatten alike, which share one pin. The lock
// also keeps a second writer from trying while the first is alive, and bounds how long the first may answer reads
// after it has stopped renewing.
package ledger

import (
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
	Restore(header *kitvapb.CheckpointHeader, kvs []*mvccpb.KeyValue)
	// Replay applies one segment of the log.
	Replay(segment *kitvapb.Segment)
}

type Config struct {
	Journal journal.Journal
	// Prefix ends with a slash; it names the ledger's log, and its objects start with it.
	Prefix string
	// TTL is how long a lock stays valid after its last renewal; Renew is how often it is renewed.
	TTL, Renew time.Duration
	Log        *slog.Logger
}

type Ledger struct {
	Config
	id   string
	root *kitvapb.Root

	// loaded is the index of the last segment the state holds; restored says a checkpoint was looked for.
	loaded   atomic.Uint64
	restored bool
	term     atomic.Uint64
	// seen is the highest term among the checkpoint and the segments loaded.
	seen uint64
	// from is the lowest loaded a call of Load started reading from since the last read of the lock that
	// succeeded, MaxUint64 for none; again makes the next call restore the newest checkpoint.
	from  uint64
	again bool

	mu         sync.Mutex
	lock       *kitvapb.Lock
	lockTag    string
	validUntil time.Time
	sinceCkptN int
	sinceCkptB int
	// passed is how many bytes of checkpoints and segments went through memory since it was last given back, with the
	// checkpoint it was given back at.
	passed int
	// starts holds the indexes of the terms' first segments, which a collection keeps.
	starts map[uint64]bool
	// want is the floor a collection asks the renewals for; renewed is closed and replaced at each renewal.
	want    uint64
	renewed chan struct{}
	// collected is how far collections finished, from the lock this ledger took and its own collections since, and
	// at least through on a branch; the next renewal writes it into the lock.
	collected uint64
	// next is the collection that starts once the one running is over, which every call that asks for one joins
	// meanwhile; running says a goroutine runs them.
	next    *collection
	running bool

	lost     chan struct{}
	lostOnce sync.Once
	stop     context.CancelFunc
	done     chan struct{}
}

func key(prefix, kind string, index uint64) string {
	return fmt.Sprintf("%s%s/%020d", prefix, kind, index)
}

func index(key string) (uint64, error) {
	return strconv.ParseUint(key[strings.LastIndexByte(key, '/')+1:], 10, 64)
}

// Open checks that the journal keeps the rules of its contract and reads the prefix's root, if it is a branch.
func Open(ctx context.Context, cfg Config) (*Ledger, error) {
	raw := make([]byte, 8)
	if _, err := rand.Read(raw); err != nil {
		return nil, err
	}
	l := &Ledger{Config: cfg, id: hex.EncodeToString(raw), from: math.MaxUint64, starts: map[uint64]bool{}, renewed: make(chan struct{}), lost: make(chan struct{})}
	if err := l.probe(ctx); err != nil {
		return nil, err
	}
	data, err := l.get(ctx, cfg.Prefix+"root")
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

func (l *Ledger) ID() string     { return l.id }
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

// retry reads until a read succeeds or finds nothing, as Append writes: a read changes nothing, and one refused,
// as a table refuses reads past its throughput, may pass a moment later.
func retry[T any](ctx context.Context, l *Ledger, key string, read func() (T, error)) (T, error) {
	for wait := 20 * time.Millisecond; ; wait = min(2*wait, time.Second) {
		v, err := read()
		if err == nil || errors.Is(err, journal.ErrNotFound) {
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
	}
}

func (l *Ledger) get(ctx context.Context, key string) ([]byte, error) {
	return retry(ctx, l, key, func() ([]byte, error) {
		data, _, err := l.Journal.Get(ctx, key)
		return data, err
	})
}

func (l *Ledger) read(ctx context.Context, log string, index uint64) ([]byte, error) {
	return retry(ctx, l, key(log, "log", index), func() ([]byte, error) { return l.Journal.Read(ctx, log, index) })
}

func (l *Ledger) list(ctx context.Context, dir string) ([]string, error) {
	return retry(ctx, l, dir, func() ([]string, error) { return list(ctx, l.Journal, dir) })
}

// list returns the keys under dir in order: a journal lists them in any.
func list(ctx context.Context, j journal.Journal, dir string) ([]string, error) {
	keys, err := j.List(ctx, dir)
	slices.Sort(keys)
	return keys, err
}
